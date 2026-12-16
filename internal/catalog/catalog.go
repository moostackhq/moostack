package catalog

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
)

var ErrVersionNotFound = errors.New("version not found in component catalog")

type IncompatibleError struct {
	Component               string
	Version                 string
	MinMooctl               string
	CurrentMooctl           string
	ManifestSchema          int
	SupportedManifestSchema int
	SchemaMismatch          bool
}

func (e *IncompatibleError) Error() string {
	if e.SchemaMismatch || (e.ManifestSchema != 0 && e.ManifestSchema != e.SupportedManifestSchema) {
		return fmt.Sprintf("component %s version %s requires manifest schema %d (this mooctl supports schema %d); upgrade mooctl",
			e.Component, e.Version, e.ManifestSchema, e.SupportedManifestSchema)
	}
	return fmt.Sprintf("component %s version %s requires mooctl >= %s (current: %s); upgrade mooctl",
		e.Component, e.Version, e.MinMooctl, e.CurrentMooctl)
}

func (c Compat) compat() Compat {
	return c
}

type hasCompat interface {
	compat() Compat
}

func CheckCompat(component, version string, compat Compat, mooctlVersion string) error {
	if compat.ManifestSchema != SupportedManifestSchema {
		return &IncompatibleError{
			Component:               component,
			Version:                 version,
			ManifestSchema:          compat.ManifestSchema,
			SupportedManifestSchema: SupportedManifestSchema,
			SchemaMismatch:          true,
		}
	}
	req, err := parseSemver(compat.MinMooctl)
	if err != nil {
		return fmt.Errorf("component %s version %s has invalid min_mooctl %q: %w", component, version, compat.MinMooctl, err)
	}
	v := strings.TrimSpace(mooctlVersion)
	core, meta, hasMeta := strings.Cut(v, "+")
	if hasMeta && !isValidBuildMetadata(meta) {
		return &IncompatibleError{
			Component:     component,
			Version:       version,
			MinMooctl:     compat.MinMooctl,
			CurrentMooctl: v,
		}
	}
	if core == "dev" || core == "edge" || strings.HasPrefix(core, "edge-") {
		return nil
	}
	cur, err := parseSemver(core)
	if err != nil {
		return &IncompatibleError{
			Component:     component,
			Version:       version,
			MinMooctl:     compat.MinMooctl,
			CurrentMooctl: v,
		}
	}
	if compareSemver(cur, req) < 0 {
		return &IncompatibleError{
			Component:     component,
			Version:       version,
			MinMooctl:     compat.MinMooctl,
			CurrentMooctl: v,
		}
	}
	return nil
}

func lookupComponent[T hasCompat](name string, comp Component[T], version, mooctlVersion string) (T, error) {
	var zero T
	entry, ok := comp.Versions[version]
	if !ok {
		return zero, fmt.Errorf("%w: %s %s", ErrVersionNotFound, name, version)
	}
	if err := CheckCompat(name, version, entry.compat(), mooctlVersion); err != nil {
		return zero, err
	}
	return entry, nil
}

func (c Catalog) K3s(version, mooctlVersion string) (K3sVersion, error) {
	v, err := lookupComponent("k3s", c.Components.K3s, version, mooctlVersion)
	if err == nil {
		v.SHA256 = maps.Clone(v.SHA256)
	}
	return v, err
}

func (c Catalog) Zot(version, mooctlVersion string) (ZotVersion, error) {
	v, err := lookupComponent("zot", c.Components.Zot, version, mooctlVersion)
	if err == nil {
		v.SHA256 = maps.Clone(v.SHA256)
	}
	return v, err
}

func (c Catalog) Console(version, mooctlVersion string) (ImageVersion, error) {
	return lookupComponent("console", c.Components.Console, version, mooctlVersion)
}

func (c Catalog) CertManager(version, mooctlVersion string) (CertManagerVersion, error) {
	return lookupComponent("cert_manager", c.Components.CertManager, version, mooctlVersion)
}

func (c Catalog) MetricsServer(version, mooctlVersion string) (ImageVersion, error) {
	return lookupComponent("metrics_server", c.Components.MetricsServer, version, mooctlVersion)
}

func (c Catalog) HetznerCSI(version, mooctlVersion string) (HetznerCSIVersion, error) {
	return lookupComponent("hetzner_csi", c.Components.HetznerCSI, version, mooctlVersion)
}

func (c Catalog) RailpackFrontend(version, mooctlVersion string) (string, error) {
	entry, err := lookupComponent("railpack_frontend", c.Components.RailpackFrontend, version, mooctlVersion)
	if err != nil {
		return "", err
	}
	return entry.Image, nil
}

func (c Catalog) CompatibleRailpackVersions(mooctlVersion string) []string {
	var out []string
	for _, ver := range slices.Sorted(maps.Keys(c.Components.RailpackFrontend.Versions)) {
		if CheckCompat("railpack_frontend", ver, c.Components.RailpackFrontend.Versions[ver].Compat, mooctlVersion) == nil {
			out = append(out, ver)
		}
	}
	return out
}

type ComponentSummary struct {
	Name                 string   `json:"name"`
	Default              string   `json:"default,omitempty"`
	DefaultCompatible    *bool    `json:"default_compatible,omitempty"`
	DefaultReason        string   `json:"default_incompatible_reason,omitempty"`
	CompatibleVersions   []string `json:"compatible_versions"`
	IncompatibleVersions []string `json:"incompatible_versions,omitempty"`
}

func (c Catalog) ComponentSummaries(mooctlVersion string) []ComponentSummary {
	return []ComponentSummary{
		summarizeComponent("k3s", c.Components.K3s, mooctlVersion),
		summarizeComponent("zot", c.Components.Zot, mooctlVersion),
		summarizeComponent("console", c.Components.Console, mooctlVersion),
		summarizeComponent("cert_manager", c.Components.CertManager, mooctlVersion),
		summarizeComponent("metrics_server", c.Components.MetricsServer, mooctlVersion),
		summarizeComponent("hetzner_csi", c.Components.HetznerCSI, mooctlVersion),
		summarizeComponent("railpack_frontend", c.Components.RailpackFrontend, mooctlVersion),
	}
}

func summarizeComponent[T hasCompat](name string, comp Component[T], mooctlVersion string) ComponentSummary {
	s := ComponentSummary{
		Name:               name,
		Default:            comp.Default,
		CompatibleVersions: []string{},
	}
	for _, ver := range slices.Sorted(maps.Keys(comp.Versions)) {
		err := CheckCompat(name, ver, comp.Versions[ver].compat(), mooctlVersion)
		if err == nil {
			s.CompatibleVersions = append(s.CompatibleVersions, ver)
			if ver == comp.Default {
				ok := true
				s.DefaultCompatible = &ok
			}
		} else {
			s.IncompatibleVersions = append(s.IncompatibleVersions, ver)
			if ver == comp.Default {
				ok := false
				s.DefaultCompatible = &ok
				s.DefaultReason = err.Error()
			}
		}
	}
	return s
}

type Change struct {
	Component string
	Detail    string
}

func Diff(before, after Catalog) []Change {
	var out []Change
	out = append(out, diffComponent("k3s", before.Components.K3s, after.Components.K3s)...)
	out = append(out, diffComponent("zot", before.Components.Zot, after.Components.Zot)...)
	out = append(out, diffComponent("console", before.Components.Console, after.Components.Console)...)
	out = append(out, diffComponent("cert_manager", before.Components.CertManager, after.Components.CertManager)...)
	out = append(out, diffComponent("metrics_server", before.Components.MetricsServer, after.Components.MetricsServer)...)
	out = append(out, diffComponent("hetzner_csi", before.Components.HetznerCSI, after.Components.HetznerCSI)...)
	out = append(out, diffComponent("railpack_frontend", before.Components.RailpackFrontend, after.Components.RailpackFrontend)...)
	return out
}

func diffComponent[T any](name string, before, after Component[T]) []Change {
	var out []Change
	if before.Default != after.Default {
		detail := fmt.Sprintf("default %s -> %s", before.Default, after.Default)
		switch {
		case before.Default == "":
			detail = "default -> " + after.Default
		case after.Default == "":
			detail = "default " + before.Default + " removed"
		}
		out = append(out, Change{
			Component: name,
			Detail:    detail,
		})
	}
	all := map[string]struct{}{}
	for k := range before.Versions {
		all[k] = struct{}{}
	}
	for k := range after.Versions {
		all[k] = struct{}{}
	}
	for _, ver := range slices.Sorted(maps.Keys(all)) {
		bv, inBefore := before.Versions[ver]
		av, inAfter := after.Versions[ver]
		switch {
		case !inBefore && inAfter:
			out = append(out, Change{Component: name, Detail: "added " + ver})
		case inBefore && !inAfter:
			out = append(out, Change{Component: name, Detail: "removed " + ver})
		case !reflect.DeepEqual(bv, av):
			out = append(out, Change{Component: name, Detail: "updated " + ver})
		}
	}
	return out
}
