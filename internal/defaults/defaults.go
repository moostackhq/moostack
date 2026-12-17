package defaults

import (
	_ "embed"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/strictyaml"
)

//go:embed defaults.yaml
var embeddedYAML []byte

type Engine struct {
	Type    string `yaml:"type"`
	Version string `yaml:"version"`
}

type Components struct {
	Console       string `yaml:"console"`
	Zot           string `yaml:"zot"`
	CertManager   string `yaml:"cert_manager"`
	MetricsServer string `yaml:"metrics_server"`
}

type Defaults struct {
	Engine     Engine                       `yaml:"engine"`
	Components Components                   `yaml:"components"`
	Storage    map[string]map[string]string `yaml:"storage"`
}

var (
	loadOnce     sync.Once
	loadDefaults Defaults
	loadErr      error
)

func cloneStorageDefaults(in map[string]map[string]string) map[string]map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]map[string]string, len(in))
	for eng, providers := range in {
		out[eng] = maps.Clone(providers)
	}
	return out
}

func Load() Defaults {
	loadOnce.Do(func() {
		loadDefaults, loadErr = parse(embeddedYAML)
	})
	if loadErr != nil {
		panic(fmt.Sprintf("embedded defaults.yaml: %v", loadErr))
	}
	d := loadDefaults
	d.Storage = cloneStorageDefaults(loadDefaults.Storage)
	return d
}

func parse(data []byte) (Defaults, error) {
	var d Defaults
	if err := strictyaml.Unmarshal(data, &d); err != nil {
		return Defaults{}, err
	}
	if !IsOCITag(d.Engine.Type) {
		return Defaults{}, fmt.Errorf("engine.type: invalid value %q", d.Engine.Type)
	}
	for _, c := range []struct {
		name, value string
		oci         bool
	}{
		{"engine.version", d.Engine.Version, false},
		{"components.console", d.Components.Console, true},
		{"components.zot", d.Components.Zot, false},
		{"components.cert_manager", d.Components.CertManager, false},
		{"components.metrics_server", d.Components.MetricsServer, true},
	} {
		ok := IsValidVersion(c.value)
		if c.oci {
			ok = IsOCITag(c.value)
		}
		if !ok {
			return Defaults{}, fmt.Errorf("%s: invalid version %q", c.name, c.value)
		}
	}
	for _, eng := range slices.Sorted(maps.Keys(d.Storage)) {
		if err := model.CheckName(eng); err != nil {
			return Defaults{}, fmt.Errorf("storage.%s: invalid engine name: %w", eng, err)
		}
		providers := d.Storage[eng]
		if len(providers) == 0 {
			return Defaults{}, fmt.Errorf("storage.%s: must define at least one storage provider", eng)
		}
		for _, prov := range slices.Sorted(maps.Keys(providers)) {
			if err := model.CheckName(prov); err != nil {
				return Defaults{}, fmt.Errorf("storage.%s.%s: invalid provider name: %w", eng, prov, err)
			}
			ver := providers[prov]
			if !IsValidVersion(ver) {
				return Defaults{}, fmt.Errorf("storage.%s.%s: invalid version %q", eng, prov, ver)
			}
		}
	}
	return d, nil
}

func IsValidVersion(s string) bool {
	return model.IsValidVersion(s)
}

func IsOCITag(s string) bool {
	return model.IsOCITag(s)
}

type parsedSemver struct {
	major, minor, patch string
	prerelease          []string
	build               string
	ok                  bool
}

func parseSemver(v string) parsedSemver {
	s := strings.TrimPrefix(v, "v")
	if s == "" {
		return parsedSemver{}
	}
	var build string
	if core, b, hasBuild := strings.Cut(s, "+"); hasBuild {
		if !isValidBuildMetadata(b) {
			return parsedSemver{}
		}
		s, build = core, b
	}
	var pre []string
	if core, p, hasPre := strings.Cut(s, "-"); hasPre {
		ids, ok := parsePrerelease(p)
		if !ok {
			return parsedSemver{}
		}
		s, pre = core, ids
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return parsedSemver{}
	}
	for _, p := range parts {
		if !isSemverNumericID(p) {
			return parsedSemver{}
		}
	}
	return parsedSemver{
		major:      parts[0],
		minor:      parts[1],
		patch:      parts[2],
		prerelease: pre,
		build:      build,
		ok:         true,
	}
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isSemverNumericID(s string) bool {
	if !isAllDigits(s) {
		return false
	}
	return len(s) == 1 || s[0] != '0'
}

func isSemverIdentChars(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '-'
		if !ok {
			return false
		}
	}
	return true
}

func parsePrerelease(p string) ([]string, bool) {
	if p == "" {
		return nil, false
	}
	ids := strings.Split(p, ".")
	for _, id := range ids {
		if !isSemverIdentChars(id) {
			return nil, false
		}
		if isAllDigits(id) && len(id) > 1 && id[0] == '0' {
			return nil, false
		}
	}
	return ids, true
}

func isValidBuildMetadata(b string) bool {
	if b == "" {
		return false
	}
	for _, id := range strings.Split(b, ".") {
		if !isSemverIdentChars(id) {
			return false
		}
	}
	return true
}

func compareDecimalStrings(a, b string) int {
	a = strings.TrimLeft(a, "0")
	b = strings.TrimLeft(b, "0")
	if len(a) != len(b) {
		if len(a) > len(b) {
			return 1
		}
		return -1
	}
	switch {
	case a > b:
		return 1
	case a < b:
		return -1
	default:
		return 0
	}
}

func IsNewerVersion(candidate, current string) bool {
	if candidate == "" || current == "" || candidate == current {
		return false
	}
	a := parseSemver(candidate)
	b := parseSemver(current)
	if !a.ok || !b.ok {
		return false
	}
	if cmp := compareDecimalStrings(a.major, b.major); cmp != 0 {
		return cmp > 0
	}
	if cmp := compareDecimalStrings(a.minor, b.minor); cmp != 0 {
		return cmp > 0
	}
	if cmp := compareDecimalStrings(a.patch, b.patch); cmp != 0 {
		return cmp > 0
	}
	if len(a.prerelease) > 0 || len(b.prerelease) > 0 {
		if len(a.prerelease) == 0 {
			return true
		}
		if len(b.prerelease) == 0 {
			return false
		}
		if cmp := comparePrerelease(a.prerelease, b.prerelease); cmp != 0 {
			return cmp > 0
		}
	}
	if a.build != b.build {
		return compareBuildSuffix(a.build, b.build) > 0
	}
	return false
}

func comparePrerelease(pa, pb []string) int {
	for i := 0; i < len(pa) && i < len(pb); i++ {
		if pa[i] == pb[i] {
			continue
		}
		na := isAllDigits(pa[i])
		nb := isAllDigits(pb[i])
		switch {
		case na && nb:
			if cmp := compareDecimalStrings(pa[i], pb[i]); cmp != 0 {
				return cmp
			}
		case na:
			return -1
		case nb:
			return 1
		default:
			if pa[i] > pb[i] {
				return 1
			}
			return -1
		}
	}
	switch {
	case len(pa) > len(pb):
		return 1
	case len(pa) < len(pb):
		return -1
	default:
		return 0
	}
}

func compareBuildSuffix(a, b string) int {
	pa, na, oka := splitBuildCounter(a)
	pb, nb, okb := splitBuildCounter(b)
	if oka && okb && pa == pb {
		return compareDecimalStrings(na, nb)
	}
	return 0
}

func splitBuildCounter(b string) (string, string, bool) {
	if b == "" {
		return "", "", false
	}
	i := len(b)
	for i > 0 && b[i-1] >= '0' && b[i-1] <= '9' {
		i--
	}
	if i == len(b) {
		return "", "", false
	}
	return b[:i], b[i:], true
}
