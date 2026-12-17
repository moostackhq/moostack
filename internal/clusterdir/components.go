package clusterdir

import (
	"errors"
	"fmt"

	"go.yaml.in/yaml/v3"

	"github.com/moostackhq/moostack/internal/defaults"
)

type Components struct {
	Console       string `yaml:"console,omitempty"`
	Zot           string `yaml:"zot,omitempty"`
	CertManager   string `yaml:"cert_manager,omitempty"`
	MetricsServer string `yaml:"metrics_server,omitempty"`
	HetznerCSI    string `yaml:"hetzner_csi,omitempty"`
}

func (c Components) IsZero() bool {
	return c == (Components{})
}

type componentsFile struct {
	Console       strictString `yaml:"console"`
	Zot           strictString `yaml:"zot"`
	CertManager   strictString `yaml:"cert_manager"`
	MetricsServer strictString `yaml:"metrics_server"`
	HetznerCSI    strictString `yaml:"hetzner_csi"`
}

func parseComponents(f *componentsFile) (Components, error) {
	if f == nil {
		return Components{}, nil
	}
	fields := []struct {
		name string
		val  strictString
	}{
		{"console", f.Console},
		{"zot", f.Zot},
		{"cert_manager", f.CertManager},
		{"metrics_server", f.MetricsServer},
		{"hetzner_csi", f.HetznerCSI},
	}
	for _, field := range fields {
		if field.val.set && field.val.value == "" {
			return Components{}, fmt.Errorf("components: %s: must not be empty", field.name)
		}
	}
	return Components{
		Console:       f.Console.value,
		Zot:           f.Zot.value,
		CertManager:   f.CertManager.value,
		MetricsServer: f.MetricsServer.value,
		HetznerCSI:    f.HetznerCSI.value,
	}, nil
}

func clipVersionForError(s string) string {
	const limit = 128
	if len(s) <= limit {
		return s
	}
	return s[:limit] + "..."
}

func checkComponentVersions(c Components) error {
	for _, oci := range []struct{ name, version string }{
		{"console", c.Console},
		{"metrics_server", c.MetricsServer},
		{"hetzner_csi", c.HetznerCSI},
	} {
		if oci.version != "" && !defaults.IsOCITag(oci.version) {
			return fmt.Errorf("components: %s: %q is not a valid version tag", oci.name, clipVersionForError(oci.version))
		}
	}
	for _, ver := range []struct{ name, version string }{
		{"zot", c.Zot},
		{"cert_manager", c.CertManager},
	} {
		if ver.version != "" && !defaults.IsValidVersion(ver.version) {
			return fmt.Errorf("components: %s: %q is not a valid version", ver.name, clipVersionForError(ver.version))
		}
	}
	return nil
}

func checkClusterComponents(c Components, features Features, storage Storage) (Components, error) {
	if c.MetricsServer != "" && !features.MetricsServer {
		return Components{}, errors.New("components: metrics_server cannot be set while features.metrics_server is false")
	}
	if c.HetznerCSI != "" && storage.Hetzner == nil {
		return Components{}, errors.New("components: hetzner_csi cannot be set while storage.hetzner is unset")
	}
	if err := checkComponentVersions(c); err != nil {
		return Components{}, err
	}
	return c, nil
}

func checkStateComponents(c Components) (Components, error) {
	if err := checkComponentVersions(c); err != nil {
		return Components{}, err
	}
	return c, nil
}

func componentsNode(c Components) *yaml.Node {
	m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	if c.Console != "" {
		mapAppend(m, "console", stringNode(c.Console))
	}
	if c.Zot != "" {
		mapAppend(m, "zot", stringNode(c.Zot))
	}
	if c.CertManager != "" {
		mapAppend(m, "cert_manager", stringNode(c.CertManager))
	}
	if c.MetricsServer != "" {
		mapAppend(m, "metrics_server", stringNode(c.MetricsServer))
	}
	if c.HetznerCSI != "" {
		mapAppend(m, "hetzner_csi", stringNode(c.HetznerCSI))
	}
	return m
}
