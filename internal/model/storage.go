package model

import (
	"bytes"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

const maxStoragePEMBytes = 64 << 10

type StorageOptionKind int

const (
	StorageOptionString StorageOptionKind = iota
	StorageOptionEnum
	StorageOptionURL
	StorageOptionPEM
)

type StorageOptionSpec struct {
	Name           string
	Kind           StorageOptionKind
	Required       bool
	Default        string
	Allowed        []string
	RequiresOption string
	Description    string
}

func (o StorageOptionSpec) Clone() StorageOptionSpec {
	o.Allowed = slices.Clone(o.Allowed)
	return o
}

func (o StorageOptionSpec) ValidateValue(val string) error {
	if val == "" {
		if o.Required {
			return fmt.Errorf("option %q is required", o.Name)
		}
		return nil
	}
	switch o.Kind {
	case StorageOptionString:
		return nil
	case StorageOptionEnum:
		if !slices.Contains(o.Allowed, val) {
			return fmt.Errorf("option %q value %.300q isn't supported (expected one of: %s)", o.Name, val, strings.Join(o.Allowed, ", "))
		}
		return nil
	case StorageOptionURL:
		if len(val) > 2048 || strings.ContainsAny(val, "@?#") || !strings.HasPrefix(val, "https://") {
			return fmt.Errorf("option %q must be a valid https:// URL without credentials, query, or fragment", o.Name)
		}
		for _, r := range val {
			if r < 0x21 || r > 0x7e {
				return fmt.Errorf("option %q must be a valid https:// URL without credentials, query, or fragment", o.Name)
			}
		}
		u, err := url.Parse(val)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("option %q must be a valid https:// URL without credentials, query, or fragment", o.Name)
		}
		return nil
	case StorageOptionPEM:
		return validateStoragePEM(o.Name, val)
	default:
		return errors.New("unknown storage option kind")
	}
}

func validateStoragePEM(name, val string) error {
	if len(val) > 4*maxStoragePEMBytes {
		return fmt.Errorf("option %q exceeds maximum PEM size", name)
	}
	var total int
	blocks := 0
	for rest := bytes.TrimSpace([]byte(val)); len(rest) > 0; rest = bytes.TrimSpace(rest) {
		if !bytes.HasPrefix(rest, []byte("-----BEGIN ")) {
			return fmt.Errorf("option %q contains non-PEM text", name)
		}
		var block *pem.Block
		if block, rest = pem.Decode(rest); block == nil {
			return fmt.Errorf("option %q contains a malformed PEM block", name)
		}
		if block.Type != "CERTIFICATE" {
			return fmt.Errorf("option %q must contain only CERTIFICATE PEM blocks", name)
		}
		if len(block.Headers) > 0 {
			return fmt.Errorf("option %q must not contain PEM headers", name)
		}
		if _, err := x509.ParseCertificate(block.Bytes); err != nil {
			return fmt.Errorf("option %q contains an invalid certificate: %w", name, err)
		}
		total += len(pem.EncodeToMemory(&pem.Block{Type: block.Type, Bytes: block.Bytes}))
		blocks++
	}
	if blocks == 0 {
		return fmt.Errorf("option %q contains no valid PEM certificates", name)
	}
	if strings.Count(val, "-----BEGIN ") != blocks {
		return fmt.Errorf("option %q contains a malformed PEM block", name)
	}
	if total > maxStoragePEMBytes {
		return fmt.Errorf("option %q exceeds maximum PEM certificate size", name)
	}
	return nil
}

type StorageCredentialSpec struct {
	Name             string
	DefaultSecretKey string
	Required         bool
	Prompt           string
}

type ResizeMode int

const (
	ResizeNone ResizeMode = iota
	ResizeOnline
	ResizeOffline
)

type SizeUnitRule int

const (
	SizeUnitAny SizeUnitRule = iota
	SizeUnitGBOrGiB
	SizeUnitGiB
	SizeUnitGB
)

type VolumeSizeBounds struct {
	DefaultSize string
	MinUnits    int64
	MaxUnits    int64
	UnitRule    SizeUnitRule
}

type VolumeOptionOverride struct {
	Option string
	Value  string
	Bounds VolumeSizeBounds
}

type VolumeCapabilities struct {
	Movable         bool
	Resize          ResizeMode
	Bounds          VolumeSizeBounds
	OptionOverrides []VolumeOptionOverride
}

func (v VolumeCapabilities) Clone() VolumeCapabilities {
	v.OptionOverrides = slices.Clone(v.OptionOverrides)
	return v
}

func formatGroupedInt(n int64) string {
	s := strconv.FormatInt(n, 10)
	if len(s) <= 3 {
		return s
	}
	var b strings.Builder
	rem := len(s) % 3
	if rem > 0 {
		b.WriteString(s[:rem])
		if len(s) > rem {
			b.WriteByte(',')
		}
	}
	for i := rem; i < len(s); i += 3 {
		if i > rem {
			b.WriteByte(',')
		}
		b.WriteString(s[i : i+3])
	}
	return b.String()
}

func formatSizeBoundsRange(b VolumeSizeBounds, unitLabel string) string {
	switch {
	case b.MinUnits > 0 && b.MaxUnits > 0:
		return fmt.Sprintf("%s %s to %s %s", formatGroupedInt(b.MinUnits), unitLabel, formatGroupedInt(b.MaxUnits), unitLabel)
	case b.MinUnits > 0:
		return fmt.Sprintf("at least %s %s", formatGroupedInt(b.MinUnits), unitLabel)
	case b.MaxUnits > 0:
		return fmt.Sprintf("at most %s %s", formatGroupedInt(b.MaxUnits), unitLabel)
	default:
		return unitLabel
	}
}

func (v VolumeCapabilities) CheckSize(volumeName, backendName, sizeRaw string, sizeBytes int64) error {
	b := v.Bounds
	disp := sizeRaw
	if disp == "" {
		disp = FormatVolumeSize(sizeBytes)
	}
	if b.UnitRule == SizeUnitAny {
		if sizeBytes <= 0 {
			return &ValidationError{
				Field:   FieldVolumeSize,
				Target:  volumeName,
				Message: fmt.Sprintf("%s volume size %s must be greater than zero", backendName, disp),
			}
		}
		return nil
	}
	isBinarySuffix := strings.HasSuffix(sizeRaw, "Mi") || strings.HasSuffix(sizeRaw, "Gi") || strings.HasSuffix(sizeRaw, "Ti")
	isDecimalSuffix := strings.HasSuffix(sizeRaw, "M") || strings.HasSuffix(sizeRaw, "G") || strings.HasSuffix(sizeRaw, "T")

	var unit int64
	var incDesc, rangeLabel string
	switch b.UnitRule {
	case SizeUnitGBOrGiB:
		unit = 1_000_000_000
		if isBinarySuffix || (sizeRaw == "" && sizeBytes%(1<<30) == 0) {
			unit = 1 << 30
		}
		incDesc = "whole-GB or whole-GiB increments"
		rangeLabel = formatSizeBoundsRange(b, "GB")
	case SizeUnitGiB:
		unit = 1 << 30
		incDesc = "whole-GiB increments"
		rangeLabel = formatSizeBoundsRange(b, "GiB")
		if isDecimalSuffix {
			return &ValidationError{
				Field:   FieldVolumeSize,
				Target:  volumeName,
				Message: fmt.Sprintf("%s volume size %s must be in %s (%s)", backendName, disp, incDesc, rangeLabel),
			}
		}
	case SizeUnitGB:
		unit = 1_000_000_000
		incDesc = "whole-GB increments"
		rangeLabel = formatSizeBoundsRange(b, "GB")
		if isBinarySuffix {
			return &ValidationError{
				Field:   FieldVolumeSize,
				Target:  volumeName,
				Message: fmt.Sprintf("%s volume size %s must be in %s (%s)", backendName, disp, incDesc, rangeLabel),
			}
		}
	default:
		return &ValidationError{
			Field:   FieldVolumeSize,
			Target:  volumeName,
			Message: fmt.Sprintf("%s volume size %s cannot be validated against an unknown size unit rule", backendName, disp),
		}
	}

	if sizeBytes <= 0 || sizeBytes%unit != 0 {
		return &ValidationError{
			Field:   FieldVolumeSize,
			Target:  volumeName,
			Message: fmt.Sprintf("%s volume size %s must be in %s (%s)", backendName, disp, incDesc, rangeLabel),
		}
	}
	count := sizeBytes / unit
	if (b.MinUnits > 0 && count < b.MinUnits) || (b.MaxUnits > 0 && count > b.MaxUnits) {
		return &ValidationError{
			Field:   FieldVolumeSize,
			Target:  volumeName,
			Message: fmt.Sprintf("%s volume size %s is outside the supported range of %s", backendName, disp, rangeLabel),
		}
	}
	return nil
}

type StorageProviderSpec struct {
	Name            string
	BuiltIn         bool
	Versioned       bool
	ProviderOptions []StorageOptionSpec
	BackendOptions  []StorageOptionSpec
	Credentials     []StorageCredentialSpec
	Volume          VolumeCapabilities
}

func (s StorageProviderSpec) Clone() StorageProviderSpec {
	if s.ProviderOptions != nil {
		opts := make([]StorageOptionSpec, len(s.ProviderOptions))
		for i, o := range s.ProviderOptions {
			opts[i] = o.Clone()
		}
		s.ProviderOptions = opts
	}
	if s.BackendOptions != nil {
		opts := make([]StorageOptionSpec, len(s.BackendOptions))
		for i, o := range s.BackendOptions {
			opts[i] = o.Clone()
		}
		s.BackendOptions = opts
	}
	s.Credentials = slices.Clone(s.Credentials)
	s.Volume = s.Volume.Clone()
	return s
}

func effectiveOptions(specs []StorageOptionSpec, raw map[string]string) map[string]string {
	var out map[string]string
	for k, v := range raw {
		if v == "" {
			continue
		}
		if out == nil {
			out = map[string]string{}
		}
		out[k] = v
	}
	for _, opt := range specs {
		if opt.Default == "" {
			continue
		}
		if out == nil {
			out = map[string]string{}
		}
		if out[opt.Name] == "" {
			out[opt.Name] = opt.Default
		}
	}
	return out
}

func (s StorageProviderSpec) EffectiveProviderOptions(raw map[string]string) map[string]string {
	return effectiveOptions(s.ProviderOptions, raw)
}

func (s StorageProviderSpec) EffectiveBackendOptions(raw map[string]string) map[string]string {
	return effectiveOptions(s.BackendOptions, raw)
}

func (s StorageProviderSpec) VolumeCapabilitiesFor(backendOpts map[string]string) VolumeCapabilities {
	eff := s.EffectiveBackendOptions(backendOpts)
	caps := s.Volume.Clone()
	for _, ov := range caps.OptionOverrides {
		if eff[ov.Option] == ov.Value {
			caps.Bounds = ov.Bounds
		}
	}
	return caps
}

func summarizeOptionValue(v string) string {
	if strings.Contains(v, "-----BEGIN ") {
		return fmt.Sprintf("<PEM %d B>", len(v))
	}
	return v
}

func formatOptionsString(opts map[string]string) string {
	if len(opts) == 0 {
		return "map[]"
	}
	parts := make([]string, 0, len(opts))
	for _, k := range slices.Sorted(maps.Keys(opts)) {
		parts = append(parts, k+":"+summarizeOptionValue(opts[k]))
	}
	return "map[" + strings.Join(parts, " ") + "]"
}

func formatOptionsGoString(opts map[string]string) string {
	if opts == nil {
		return "nil"
	}
	if len(opts) == 0 {
		return "map[string]string{}"
	}
	parts := make([]string, 0, len(opts))
	for _, k := range slices.Sorted(maps.Keys(opts)) {
		parts = append(parts, fmt.Sprintf("%q:%q", k, summarizeOptionValue(opts[k])))
	}
	return "map[string]string{" + strings.Join(parts, ", ") + "}"
}

func optionsLogAttrs(opts map[string]string) []slog.Attr {
	if len(opts) == 0 {
		return nil
	}
	attrs := make([]slog.Attr, 0, len(opts))
	for _, k := range slices.Sorted(maps.Keys(opts)) {
		attrs = append(attrs, slog.String(k, summarizeOptionValue(opts[k])))
	}
	return attrs
}

type StorageBackend struct {
	Name    string
	Options map[string]string
}

func (b StorageBackend) Clone() StorageBackend {
	b.Options = maps.Clone(b.Options)
	return b
}

func (b StorageBackend) String() string {
	return fmt.Sprintf("{Name:%s Options:%s}", b.Name, formatOptionsString(b.Options))
}

func (b StorageBackend) GoString() string {
	return fmt.Sprintf("model.StorageBackend{Name:%q, Options:%s}", b.Name, formatOptionsGoString(b.Options))
}

func (b StorageBackend) LogValue() slog.Value {
	attrs := []slog.Attr{slog.String("name", b.Name)}
	if optAttrs := optionsLogAttrs(b.Options); len(optAttrs) > 0 {
		attrs = append(attrs, slog.Attr{Key: "options", Value: slog.GroupValue(optAttrs...)})
	}
	return slog.GroupValue(attrs...)
}

type StorageProvider struct {
	Name        string
	Version     string
	Options     map[string]string
	SecretHash  string
	Credentials map[string]string `json:"-" yaml:"-"`
	Backends    []StorageBackend
}

func (p StorageProvider) Clone() StorageProvider {
	p.Options = maps.Clone(p.Options)
	p.Credentials = maps.Clone(p.Credentials)
	if p.Backends != nil {
		backends := make([]StorageBackend, len(p.Backends))
		for i, b := range p.Backends {
			backends[i] = b.Clone()
		}
		p.Backends = backends
	}
	return p
}

func (p StorageProvider) String() string {
	creds := "<none>"
	if len(p.Credentials) > 0 {
		creds = "<redacted>"
	}
	return fmt.Sprintf("{Name:%s Version:%s Options:%s SecretHash:%s Credentials:%s Backends:%v}",
		p.Name, p.Version, formatOptionsString(p.Options), p.SecretHash, creds, p.Backends)
}

func (p StorageProvider) GoString() string {
	creds := "nil"
	switch {
	case len(p.Credentials) > 0:
		creds = "map[string]string{/* redacted */}"
	case p.Credentials != nil:
		creds = "map[string]string{}"
	}
	backends := "nil"
	if p.Backends != nil {
		parts := make([]string, len(p.Backends))
		for i, b := range p.Backends {
			parts[i] = b.GoString()
		}
		backends = "[]model.StorageBackend{" + strings.Join(parts, ", ") + "}"
	}
	return fmt.Sprintf("model.StorageProvider{Name:%q, Version:%q, Options:%s, SecretHash:%q, Credentials:%s, Backends:%s}",
		p.Name, p.Version, formatOptionsGoString(p.Options), p.SecretHash, creds, backends)
}

func (p StorageProvider) LogValue() slog.Value {
	attrs := []slog.Attr{
		slog.String("name", p.Name),
		slog.String("version", p.Version),
		slog.String("secret_hash", p.SecretHash),
	}
	if optAttrs := optionsLogAttrs(p.Options); len(optAttrs) > 0 {
		attrs = append(attrs, slog.Attr{Key: "options", Value: slog.GroupValue(optAttrs...)})
	}
	if len(p.Credentials) > 0 {
		attrs = append(attrs, slog.String("credentials", "<redacted>"))
	}
	if len(p.Backends) > 0 {
		names := make([]string, len(p.Backends))
		for i, b := range p.Backends {
			names[i] = b.Name
		}
		attrs = append(attrs, slog.Any("backends", names))
	}
	return slog.GroupValue(attrs...)
}

func StorageSecretHash(creds map[string]string) string {
	if len(creds) == 0 {
		return ""
	}
	h := sha256.New()
	for _, k := range slices.Sorted(maps.Keys(creds)) {
		v := creds[k]
		fmt.Fprintf(h, "%d:%s=%d:%s\n", len(k), k, len(v), v)
	}
	sum := h.Sum(nil)
	return hex.EncodeToString(sum[:8])
}

type StorageConfig struct {
	Default   string
	Providers []StorageProvider
}

func (c StorageConfig) String() string {
	return fmt.Sprintf("{Default:%s Providers:%v}", c.Default, c.Providers)
}

func (c StorageConfig) GoString() string {
	providers := "nil"
	if c.Providers != nil {
		parts := make([]string, len(c.Providers))
		for i, p := range c.Providers {
			parts[i] = p.GoString()
		}
		providers = "[]model.StorageProvider{" + strings.Join(parts, ", ") + "}"
	}
	return fmt.Sprintf("model.StorageConfig{Default:%q, Providers:%s}", c.Default, providers)
}

func (c StorageConfig) LogValue() slog.Value {
	attrs := []slog.Attr{slog.String("default", c.Default)}
	if len(c.Providers) > 0 {
		providers := make([]slog.Attr, len(c.Providers))
		for i, p := range c.Providers {
			providers[i] = slog.Attr{Key: p.Name, Value: p.LogValue()}
		}
		attrs = append(attrs, slog.Attr{Key: "providers", Value: slog.GroupValue(providers...)})
	}
	return slog.GroupValue(attrs...)
}

type StorageBackendState struct {
	Name    string
	Options map[string]string
	Ready   bool
	InUseBy []string
}

func (s StorageBackendState) Clone() StorageBackendState {
	s.Options = maps.Clone(s.Options)
	s.InUseBy = slices.Clone(s.InUseBy)
	return s
}

type StorageProviderState struct {
	Name       string
	Version    string
	Options    map[string]string
	SecretHash string
	Ready      bool
	InUseBy    []string
	Backends   []StorageBackendState
}

func (s StorageProviderState) Clone() StorageProviderState {
	s.Options = maps.Clone(s.Options)
	s.InUseBy = slices.Clone(s.InUseBy)
	if s.Backends != nil {
		backends := make([]StorageBackendState, len(s.Backends))
		for i, b := range s.Backends {
			backends[i] = b.Clone()
		}
		s.Backends = backends
	}
	return s
}
