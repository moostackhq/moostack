package clusterdir

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"

	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/model"
)

const builtinLocalStorage = "local"

// StorageProviderConfig configures one storage provider under
// storage.providers.<provider> in cluster.yaml.
type StorageProviderConfig struct {
	Version  string
	Values   map[string]string
	Backends map[string]map[string]string
}

// Clone returns a deep copy of p.
func (p StorageProviderConfig) Clone() StorageProviderConfig {
	out := StorageProviderConfig{
		Version: p.Version,
		Values:  maps.Clone(p.Values),
	}
	if p.Backends != nil {
		out.Backends = make(map[string]map[string]string, len(p.Backends))
		for k, v := range p.Backends {
			if v == nil {
				out.Backends[k] = map[string]string{}
			} else {
				out.Backends[k] = maps.Clone(v)
			}
		}
	}
	return out
}

func (p StorageProviderConfig) Equal(other StorageProviderConfig) bool {
	if p.Version != other.Version || !maps.Equal(p.Values, other.Values) {
		return false
	}
	if (p.Backends == nil) != (other.Backends == nil) || len(p.Backends) != len(other.Backends) {
		return false
	}
	for k, v := range p.Backends {
		ov, ok := other.Backends[k]
		if !ok || !maps.Equal(v, ov) {
			return false
		}
	}
	return true
}

// BackendNames returns the configured backend names for provider in sorted order.
// When Backends is omitted, a single implicit backend named provider is returned.
func (p StorageProviderConfig) BackendNames(provider string) []string {
	if len(p.Backends) == 0 {
		if provider == "" {
			return nil
		}
		return []string{provider}
	}
	return slices.Sorted(maps.Keys(p.Backends))
}

// SecretNames returns the sorted, deduplicated secret names referenced by p.
func (p StorageProviderConfig) SecretNames() []string {
	used := map[string]struct{}{}
	collectSecretRefs(p.Values, used)
	for _, opts := range p.Backends {
		collectSecretRefs(opts, used)
	}
	if len(used) == 0 {
		return nil
	}
	return slices.Sorted(maps.Keys(used))
}

// Storage holds the cluster file's storage section.
type Storage struct {
	Default   string
	Providers map[string]StorageProviderConfig
}

// Clone returns a deep copy of s.
func (s Storage) Clone() Storage {
	out := Storage{Default: s.Default}
	if len(s.Providers) > 0 {
		out.Providers = make(map[string]StorageProviderConfig, len(s.Providers))
		for k, p := range s.Providers {
			out.Providers[k] = p.Clone()
		}
	}
	return out
}

// IsZero reports whether no non-default storage settings are configured.
func (s Storage) IsZero() bool {
	return (s.Default == "" || s.Default == builtinLocalStorage) && len(s.Providers) == 0
}

// EffectiveDefault returns the configured default storage backend, or "local"
// when storage.default is omitted.
func (s Storage) EffectiveDefault() string {
	if s.Default == "" {
		return builtinLocalStorage
	}
	return s.Default
}

// EnabledBackends returns "local" followed by all configured backend names
// across all providers in sorted order.
func (s Storage) EnabledBackends() []string {
	if len(s.Providers) == 0 {
		return []string{builtinLocalStorage}
	}
	seen := map[string]struct{}{builtinLocalStorage: {}}
	var extra []string
	for _, prov := range slices.Sorted(maps.Keys(s.Providers)) {
		for _, bn := range s.Providers[prov].BackendNames(prov) {
			if _, dup := seen[bn]; dup {
				continue
			}
			seen[bn] = struct{}{}
			extra = append(extra, bn)
		}
	}
	slices.Sort(extra)
	return append([]string{builtinLocalStorage}, extra...)
}

// BackendProvider returns the storage provider that backs backend name.
// For "local" it returns ("local", true).
func (s Storage) BackendProvider(name string) (string, bool) {
	if name == builtinLocalStorage {
		return builtinLocalStorage, true
	}
	for _, prov := range slices.Sorted(maps.Keys(s.Providers)) {
		p := s.Providers[prov]
		if len(p.Backends) == 0 {
			if prov == name {
				return prov, true
			}
			continue
		}
		if _, ok := p.Backends[name]; ok {
			return prov, true
		}
	}
	return "", false
}

// SecretNames returns the sorted, deduplicated secret names referenced across
// all configured storage providers.
func (s Storage) SecretNames() []string {
	used := map[string]struct{}{}
	for _, p := range s.Providers {
		collectSecretRefs(p.Values, used)
		for _, opts := range p.Backends {
			collectSecretRefs(opts, used)
		}
	}
	if len(used) == 0 {
		return nil
	}
	return slices.Sorted(maps.Keys(used))
}

func (s Storage) HasSecrets() bool {
	return len(s.SecretNames()) > 0
}

func (s Storage) Equal(other Storage) bool {
	if s.EffectiveDefault() != other.EffectiveDefault() || len(s.Providers) != len(other.Providers) {
		return false
	}
	for k, p := range s.Providers {
		op, ok := other.Providers[k]
		if !ok || !p.Equal(op) {
			return false
		}
	}
	return true
}

func collectSecretRefs(vals map[string]string, dst map[string]struct{}) {
	for _, v := range vals {
		tpl, err := ParseTemplate(v)
		if err != nil {
			continue
		}
		for _, name := range tpl.Secrets() {
			dst[name] = struct{}{}
		}
	}
}

func containsSecretTemplate(v string) bool {
	tpl, err := ParseTemplate(v)
	if err == nil {
		return tpl.HasSecrets()
	}
	return strings.Contains(v, "${secrets.")
}

func checkStringMapKeys(n *yaml.Node, seen map[*yaml.Node]struct{}) error {
	v := aliased(n)
	if v == nil || v.Kind != yaml.MappingNode {
		return nil
	}
	if _, ok := seen[v]; ok {
		return nil
	}
	seen[v] = struct{}{}
	for i := 0; i+1 < len(v.Content); i += 2 {
		k := aliased(v.Content[i])
		if k == nil {
			return yamlLineError(v.Content[i].Line, "invalid mapping key")
		}
		if k.Kind == yaml.ScalarNode && (k.Tag == "!!merge" || k.Value == "<<") {
			mv := aliased(v.Content[i+1])
			if mv != nil {
				switch mv.Kind {
				case yaml.MappingNode:
					if err := checkStringMapKeys(mv, seen); err != nil {
						return err
					}
				case yaml.SequenceNode:
					for _, item := range mv.Content {
						if err := checkStringMapKeys(item, seen); err != nil {
							return err
						}
					}
				}
			}
			continue
		}
		if k.Kind != yaml.ScalarNode || k.Tag != "!!str" {
			return yamlLineError(k.Line, fmt.Sprintf("cannot unmarshal %s into a string key", safeTag(k.Tag)))
		}
	}
	return nil
}

type storageProviderFile struct {
	Version  strictString
	Values   map[string]string
	Backends map[string]map[string]string
}

func (p *storageProviderFile) UnmarshalYAML(value *yaml.Node) error {
	v := aliased(value)
	if v == nil || v.Kind != yaml.MappingNode {
		return yamlLineError(value.Line, "expected a YAML mapping")
	}
	if err := checkStringMapKeys(value, map[*yaml.Node]struct{}{}); err != nil {
		return err
	}
	var raw map[string]yaml.Node
	if err := value.Decode(&raw); err != nil {
		return err
	}
	var out storageProviderFile
	for _, k := range slices.Sorted(maps.Keys(raw)) {
		node := raw[k]
		switch k {
		case "version":
			if err := out.Version.UnmarshalYAML(&node); err != nil {
				return fmt.Errorf("version: %w", err)
			}
			if out.Version.set && out.Version.value == "" {
				return errors.New("version: must not be empty")
			}
		case "backends":
			bv := aliased(&node)
			if bv == nil || bv.Kind != yaml.MappingNode {
				return yamlLineError(node.Line, "backends: expected a non-empty YAML mapping")
			}
			if err := checkStringMapKeys(&node, map[*yaml.Node]struct{}{}); err != nil {
				return fmt.Errorf("backends: %w", err)
			}
			var rawBackends map[string]yaml.Node
			if err := node.Decode(&rawBackends); err != nil {
				return fmt.Errorf("backends: %w", err)
			}
			if len(rawBackends) == 0 {
				return errors.New("backends: must not be empty")
			}
			out.Backends = make(map[string]map[string]string, len(rawBackends))
			for _, bn := range slices.Sorted(maps.Keys(rawBackends)) {
				bnode := rawBackends[bn]
				bnv := aliased(&bnode)
				if bnv == nil || (bnv.Kind == yaml.ScalarNode && bnv.Tag == "!!null") {
					out.Backends[bn] = map[string]string{}
					continue
				}
				if bnv.Kind != yaml.MappingNode {
					return yamlLineError(bnode.Line, fmt.Sprintf("backends: %s: expected a YAML mapping", bn))
				}
				if err := checkStringMapKeys(&bnode, map[*yaml.Node]struct{}{}); err != nil {
					return fmt.Errorf("backends: %s: %w", bn, err)
				}
				var rawOpts map[string]yaml.Node
				if err := bnode.Decode(&rawOpts); err != nil {
					return fmt.Errorf("backends: %s: %w", bn, err)
				}
				opts := make(map[string]string, len(rawOpts))
				for _, ok := range slices.Sorted(maps.Keys(rawOpts)) {
					onode := rawOpts[ok]
					var sv strictString
					if err := sv.UnmarshalYAML(&onode); err != nil {
						return fmt.Errorf("backends: %s: %s: %w", bn, ok, err)
					}
					if sv.set {
						if sv.value == "" {
							return fmt.Errorf("backends: %s: %s: must not be empty", bn, ok)
						}
						opts[ok] = sv.value
					}
				}
				out.Backends[bn] = opts
			}
		default:
			var sv strictString
			if err := sv.UnmarshalYAML(&node); err != nil {
				return fmt.Errorf("%s: %w", k, err)
			}
			if sv.set {
				if sv.value == "" {
					return fmt.Errorf("%s: must not be empty", k)
				}
				if out.Values == nil {
					out.Values = map[string]string{}
				}
				out.Values[k] = sv.value
			}
		}
	}
	*p = out
	return nil
}

type storageProvidersMap map[string]*storageProviderFile

func (m *storageProvidersMap) UnmarshalYAML(value *yaml.Node) error {
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		*m = nil
		return nil
	}
	if v.Kind != yaml.MappingNode {
		return yamlLineError(value.Line, "expected a YAML mapping")
	}
	if err := checkStringMapKeys(value, map[*yaml.Node]struct{}{}); err != nil {
		return err
	}
	var raw map[string]*storageProviderFile
	if err := value.Decode(&raw); err != nil {
		return err
	}
	*m = raw
	return nil
}

type storageFile struct {
	Default   strictString        `yaml:"default"`
	Providers storageProvidersMap `yaml:"providers"`
}

func parseStorage(f *storageFile) (Storage, error) {
	if f == nil {
		return Storage{}, nil
	}
	if f.Default.set && f.Default.value == "" {
		return Storage{}, errors.New("storage: default: must not be empty")
	}
	s := Storage{Default: f.Default.value}
	if len(f.Providers) > 0 {
		s.Providers = make(map[string]StorageProviderConfig, len(f.Providers))
		for _, prov := range slices.Sorted(maps.Keys(f.Providers)) {
			pf := f.Providers[prov]
			if pf == nil {
				return Storage{}, fmt.Errorf("storage: providers: %s: give a mapping", prov)
			}
			s.Providers[prov] = StorageProviderConfig{
				Version:  pf.Version.value,
				Values:   pf.Values,
				Backends: pf.Backends,
			}
		}
	}
	return s, nil
}

func checkStorage(s Storage) (Storage, error) {
	out := Storage{Default: s.Default}
	backendOwner := map[string]string{builtinLocalStorage: builtinLocalStorage}

	if len(s.Providers) > 0 {
		out.Providers = make(map[string]StorageProviderConfig, len(s.Providers))
		for _, prov := range slices.Sorted(maps.Keys(s.Providers)) {
			if prov == builtinLocalStorage {
				return Storage{}, fmt.Errorf("storage: providers: %q is reserved for built-in local storage", builtinLocalStorage)
			}
			if err := CheckName(prov); err != nil {
				return Storage{}, fmt.Errorf("storage: providers: %w", err)
			}
			p := s.Providers[prov]
			if p.Version != "" && !defaults.IsValidVersion(p.Version) {
				return Storage{}, fmt.Errorf("storage: providers: %s: version: %q is not a valid version", prov, clipVersionForError(p.Version))
			}
			var vals map[string]string
			if len(p.Values) > 0 {
				vals = make(map[string]string, len(p.Values))
				for _, k := range slices.Sorted(maps.Keys(p.Values)) {
					if k == "" || k == "version" || k == "backends" {
						return Storage{}, fmt.Errorf("storage: providers: %s: %q is a reserved key", prov, k)
					}
					v := p.Values[k]
					if v == "" {
						return Storage{}, fmt.Errorf("storage: providers: %s: %s: must not be empty", prov, k)
					}
					if !utf8.ValidString(v) {
						return Storage{}, fmt.Errorf("storage: providers: %s: %s: must be valid UTF-8", prov, k)
					}
					vals[k] = v
				}
			}
			var backends map[string]map[string]string
			if p.Backends != nil {
				if len(p.Backends) == 0 {
					return Storage{}, fmt.Errorf("storage: providers: %s: backends: must not be empty", prov)
				}
				backends = make(map[string]map[string]string, len(p.Backends))
				for _, bn := range slices.Sorted(maps.Keys(p.Backends)) {
					if bn == builtinLocalStorage {
						return Storage{}, fmt.Errorf("storage: providers: %s: backends: %q is reserved for built-in local storage", prov, builtinLocalStorage)
					}
					if err := CheckName(bn); err != nil {
						return Storage{}, fmt.Errorf("storage: providers: %s: backends: %w", prov, err)
					}
					if owner, dup := backendOwner[bn]; dup {
						return Storage{}, fmt.Errorf("storage: backend %q is declared by both %s and %s", bn, owner, prov)
					}
					backendOwner[bn] = prov
					rawOpts := p.Backends[bn]
					opts := make(map[string]string, len(rawOpts))
					for _, ok := range slices.Sorted(maps.Keys(rawOpts)) {
						if ok == "" {
							return Storage{}, fmt.Errorf("storage: providers: %s: backends: %s: option name must not be empty", prov, bn)
						}
						ov := rawOpts[ok]
						if ov == "" {
							return Storage{}, fmt.Errorf("storage: providers: %s: backends: %s: %s: must not be empty", prov, bn, ok)
						}
						if !utf8.ValidString(ov) {
							return Storage{}, fmt.Errorf("storage: providers: %s: backends: %s: %s: must be valid UTF-8", prov, bn, ok)
						}
						opts[ok] = ov
					}
					backends[bn] = opts
				}
			} else {
				if owner, dup := backendOwner[prov]; dup {
					return Storage{}, fmt.Errorf("storage: backend %q is declared by both %s and %s", prov, owner, prov)
				}
				backendOwner[prov] = prov
			}
			out.Providers[prov] = StorageProviderConfig{
				Version:  p.Version,
				Values:   vals,
				Backends: backends,
			}
		}
	}

	if out.Default != "" {
		if _, ok := backendOwner[out.Default]; !ok {
			return Storage{}, fmt.Errorf("storage: default: unknown storage backend %q (enabled: %s)", out.Default, strings.Join(out.EnabledBackends(), ", "))
		}
	}
	return out, nil
}

func ValidateStorage(s Storage, specs []model.StorageProviderSpec) error {
	checked, err := checkStorage(s)
	if err != nil {
		return err
	}
	specByName := make(map[string]model.StorageProviderSpec, len(specs))
	var supported []string
	for _, sp := range specs {
		specByName[sp.Name] = sp
		if !sp.BuiltIn && sp.Name != "" {
			supported = append(supported, sp.Name)
		}
	}
	slices.Sort(supported)

	for _, prov := range slices.Sorted(maps.Keys(checked.Providers)) {
		spec, ok := specByName[prov]
		if !ok || spec.BuiltIn {
			if len(supported) > 0 {
				return fmt.Errorf("storage: providers: unknown storage provider %q (supported: %s)", prov, strings.Join(supported, ", "))
			}
			return fmt.Errorf("storage: providers: unknown storage provider %q", prov)
		}
		if err := validateProviderWithSpec(prov, checked.Providers[prov], spec); err != nil {
			return err
		}
	}
	return nil
}

func validateOptionValue(scope string, opt model.StorageOptionSpec, val string) error {
	if val != "" && containsSecretTemplate(val) {
		return fmt.Errorf("%s: %s: non-secret option must not reference ${secrets.*}", scope, opt.Name)
	}
	if err := opt.ValidateValue(val); err != nil {
		return fmt.Errorf("%s: %s: %w", scope, opt.Name, err)
	}
	if val != "" && opt.Kind == model.StorageOptionPEM {
		if _, err := ParseACMECA(val); err != nil {
			return fmt.Errorf("%s: %s: %w", scope, opt.Name, err)
		}
	}
	return nil
}

func validateBackendOptionsWithSpec(scope string, rawOpts map[string]string, provEff map[string]string, spec model.StorageProviderSpec) error {
	backOptSpecs := make(map[string]model.StorageOptionSpec, len(spec.BackendOptions))
	for _, opt := range spec.BackendOptions {
		backOptSpecs[opt.Name] = opt
	}
	for _, k := range slices.Sorted(maps.Keys(rawOpts)) {
		if _, ok := backOptSpecs[k]; !ok {
			return fmt.Errorf("%s: unknown backend option %q", scope, k)
		}
	}
	eff := make(map[string]string, len(spec.BackendOptions))
	for _, opt := range spec.BackendOptions {
		val := rawOpts[opt.Name]
		if val == "" && opt.Default != "" {
			val = opt.Default
		}
		if err := validateOptionValue(scope, opt, val); err != nil {
			return err
		}
		if val != "" {
			eff[opt.Name] = val
		}
	}
	for _, opt := range spec.BackendOptions {
		if opt.RequiresOption != "" && eff[opt.Name] != "" && eff[opt.RequiresOption] == "" && provEff[opt.RequiresOption] == "" {
			return fmt.Errorf("%s: %s requires %s", scope, opt.Name, opt.RequiresOption)
		}
	}
	return nil
}

func validateProviderWithSpec(provName string, p StorageProviderConfig, spec model.StorageProviderSpec) error {
	scope := fmt.Sprintf("storage: providers: %s", provName)
	if p.Version != "" && !spec.Versioned {
		return fmt.Errorf("%s: version is not supported by provider %s", scope, provName)
	}
	credSpecs := make(map[string]model.StorageCredentialSpec, len(spec.Credentials))
	for _, c := range spec.Credentials {
		credSpecs[c.Name] = c
	}
	provOptSpecs := make(map[string]model.StorageOptionSpec, len(spec.ProviderOptions))
	for _, o := range spec.ProviderOptions {
		provOptSpecs[o.Name] = o
	}
	backOptSpecs := make(map[string]model.StorageOptionSpec, len(spec.BackendOptions))
	for _, o := range spec.BackendOptions {
		backOptSpecs[o.Name] = o
	}

	shorthandBackendOpts := map[string]string{}
	for _, k := range slices.Sorted(maps.Keys(p.Values)) {
		v := p.Values[k]
		switch {
		case isKnownCred(credSpecs, k):
			tpl, err := ParseTemplate(v)
			if err != nil {
				return fmt.Errorf("%s: %s: must be a single ${secrets.<NAME>} reference; raw credentials are not allowed in cluster.yaml", scope, k)
			}
			if _, ok := tpl.IsSingleSecretRef(); !ok {
				return fmt.Errorf("%s: %s: must be a single ${secrets.<NAME>} reference; raw credentials are not allowed in cluster.yaml", scope, k)
			}
		case isKnownOpt(provOptSpecs, k):
			if containsSecretTemplate(v) {
				return fmt.Errorf("%s: %s: non-secret option must not reference ${secrets.*}", scope, k)
			}
		case isKnownOpt(backOptSpecs, k):
			if len(p.Backends) > 0 {
				return fmt.Errorf("%s: %s: backend option cannot be set at provider root when backends is present", scope, k)
			}
			shorthandBackendOpts[k] = v
		default:
			return fmt.Errorf("%s: unknown option %q", scope, k)
		}
	}

	for _, c := range spec.Credentials {
		if c.Required && p.Values[c.Name] == "" {
			return fmt.Errorf("%s: %s: required (${secrets.<NAME>})", scope, c.Name)
		}
	}

	provEff := make(map[string]string, len(spec.ProviderOptions))
	for _, opt := range spec.ProviderOptions {
		val := p.Values[opt.Name]
		if val == "" && opt.Default != "" {
			val = opt.Default
		}
		if err := validateOptionValue(scope, opt, val); err != nil {
			return err
		}
		if val != "" {
			provEff[opt.Name] = val
		}
	}
	for _, opt := range spec.ProviderOptions {
		if opt.RequiresOption != "" && provEff[opt.Name] != "" && provEff[opt.RequiresOption] == "" {
			return fmt.Errorf("%s: %s requires %s", scope, opt.Name, opt.RequiresOption)
		}
	}

	if len(p.Backends) == 0 {
		return validateBackendOptionsWithSpec(scope, shorthandBackendOpts, provEff, spec)
	}
	for _, bn := range slices.Sorted(maps.Keys(p.Backends)) {
		bScope := fmt.Sprintf("%s: backends: %s", scope, bn)
		if err := validateBackendOptionsWithSpec(bScope, p.Backends[bn], provEff, spec); err != nil {
			return err
		}
	}
	return nil
}

func isKnownCred(m map[string]model.StorageCredentialSpec, k string) bool {
	_, ok := m[k]
	return ok
}

func isKnownOpt(m map[string]model.StorageOptionSpec, k string) bool {
	_, ok := m[k]
	return ok
}

func storageProviderNode(p StorageProviderConfig) *yaml.Node {
	m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	if p.Version != "" {
		mapAppend(m, "version", stringNode(p.Version))
	}
	for _, k := range slices.Sorted(maps.Keys(p.Values)) {
		mapAppend(m, k, stringNode(p.Values[k]))
	}
	if len(p.Backends) > 0 {
		bm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		for _, bn := range slices.Sorted(maps.Keys(p.Backends)) {
			om := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			opts := p.Backends[bn]
			for _, ok := range slices.Sorted(maps.Keys(opts)) {
				mapAppend(om, ok, stringNode(opts[ok]))
			}
			mapAppend(bm, bn, om)
		}
		mapAppend(m, "backends", bm)
	}
	return m
}

func storageNode(s Storage) *yaml.Node {
	sm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	if s.Default != "" && s.Default != builtinLocalStorage {
		mapAppend(sm, "default", stringNode(s.Default))
	}
	if len(s.Providers) > 0 {
		pm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		for _, prov := range slices.Sorted(maps.Keys(s.Providers)) {
			mapAppend(pm, prov, storageProviderNode(s.Providers[prov]))
		}
		mapAppend(sm, "providers", pm)
	}
	return sm
}
