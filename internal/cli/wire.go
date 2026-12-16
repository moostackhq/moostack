package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/netip"
	"strings"

	"github.com/moostackhq/moostack/internal/catalog"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/sshclient"
)

func defaultEngine() clusterdir.Engine {
	return clusterdir.Engine{Type: "k3s", Version: k3s.DefaultVersion}
}

func checkEngineType(engineType string) error {
	if engineType != "k3s" {
		return fmt.Errorf("unsupported cluster engine %q; supported engines: k3s", engineType)
	}
	return nil
}

func lookupEngineCatalogEntry(cat catalog.Catalog, engineType, version, mooctlVer string) (clusterdir.Engine, error) {
	if err := checkEngineType(engineType); err != nil {
		return clusterdir.Engine{}, err
	}
	entry, err := cat.K3s(version, mooctlVer)
	if err != nil {
		if errors.Is(err, catalog.ErrVersionNotFound) {
			return clusterdir.Engine{}, fmt.Errorf("%s %s is not in the active component catalog; pick a catalog version, run mooctl catalog update, or set engine.install_script_sha256 and engine.sha256 in cluster.yaml", engineType, version)
		}
		return clusterdir.Engine{}, err
	}
	return clusterdir.Engine{
		Type:                engineType,
		Version:             version,
		InstallScriptSHA256: entry.InstallScriptSHA256,
		SHA256:              maps.Clone(entry.SHA256),
	}, nil
}

func engineCatalogDefault(cat catalog.Catalog, engineType, mooctlVer string) (string, error) {
	if err := checkEngineType(engineType); err != nil {
		return "", err
	}
	def := cat.Components.K3s.Default
	if _, err := cat.K3s(def, mooctlVer); err != nil {
		return "", err
	}
	return def, nil
}

func defaultEngineFor(env Env) (clusterdir.Engine, error) {
	loaded, err := loadActiveCatalog(env)
	if err != nil {
		return clusterdir.Engine{}, fmt.Errorf("loading component catalog: %w", err)
	}
	mooctlVer := env.buildInfo().Version
	cat := loaded.Catalog
	if def := cat.Components.K3s.Default; def != "" {
		if _, err := cat.K3s(def, mooctlVer); err == nil {
			return clusterdir.Engine{Type: "k3s", Version: def}, nil
		}
	}
	var best string
	for ver := range cat.Components.K3s.Versions {
		if _, err := cat.K3s(ver, mooctlVer); err != nil {
			continue
		}
		if best == "" || catalog.IsNewerVersion(ver, best) {
			best = ver
		}
	}
	if best != "" {
		return clusterdir.Engine{Type: "k3s", Version: best}, nil
	}
	return defaultEngine(), nil
}

func orchestratorForCheck(env Env) orchestrator.Orchestrator {
	if env.Orchestrator != nil {
		return env.Orchestrator(nil)
	}
	return k3s.Through(nil, k3s.Cluster{Version: k3s.DefaultVersion})
}

func orchestratorThrough(env Env, c clusterdir.Cluster, cp remote) (orchestrator.Orchestrator, error) {
	return orchestratorOf(env, c, netip.Addr{}, cp)
}

func k3sClusterFromPins(c clusterdir.Cluster, pins resolvedClusterPins, at netip.Addr) k3s.Cluster {
	return k3s.Cluster{
		Version:             pins.Engine.Version,
		InstallScriptSHA256: pins.Engine.InstallScriptSHA256,
		BinarySHA256:        maps.Clone(pins.Engine.SHA256),
		CertManager: k3s.CertManagerPin{
			Version:         pins.CertManager.Version,
			Chart:           pins.CertManager.Chart,
			Controller:      pins.CertManager.Images.Controller,
			Webhook:         pins.CertManager.Images.Webhook,
			CAInjector:      pins.CertManager.Images.CAInjector,
			ACMESolver:      pins.CertManager.Images.ACMESolver,
			StartupAPICheck: pins.CertManager.Images.StartupAPICheck,
		},
		Email:        c.ACME.Email,
		ACMEServer:   c.ACME.Server,
		ACMECA:       c.ACME.CA,
		Registry:     registry.Name,
		RegistryPort: registry.Port,
		ControlPlane: at,
	}
}

func orchestratorOf(env Env, c clusterdir.Cluster, at netip.Addr, cp remote) (orchestrator.Orchestrator, error) {
	if err := checkEngineType(c.Engine.Type); err != nil {
		return nil, err
	}
	var host orchestrator.Host
	if cp != nil {
		host = orchestratorHost{cp}
	}
	if env.Orchestrator != nil {
		return env.Orchestrator(host), nil
	}
	if loaded, err := loadActiveCatalog(env); err == nil {
		if pins, err := resolveClusterPins(env, loaded.Catalog, c, clusterdir.State{}, false); err == nil {
			return k3s.Through(host, k3sClusterFromPins(c, pins, at)), nil
		}
	}
	return k3s.Through(host, k3s.Cluster{
		Version:             c.Engine.Version,
		InstallScriptSHA256: c.Engine.InstallScriptSHA256,
		BinarySHA256:        maps.Clone(c.Engine.SHA256),
		Email:               c.ACME.Email,
		ACMEServer:          c.ACME.Server,
		ACMECA:              c.ACME.CA,
		Registry:            registry.Name,
		RegistryPort:        registry.Port,
		ControlPlane:        at,
	}), nil
}

func orchestratorWithPins(env Env, c clusterdir.Cluster, pins resolvedClusterPins, at netip.Addr, cp remote) (orchestrator.Orchestrator, error) {
	if err := checkEngineType(c.Engine.Type); err != nil {
		return nil, err
	}
	var host orchestrator.Host
	if cp != nil {
		host = orchestratorHost{cp}
	}
	if env.Orchestrator != nil {
		return env.Orchestrator(host), nil
	}
	return k3s.Through(host, k3sClusterFromPins(c, pins, at)), nil
}

type orchestratorHost struct{ r remote }

func (h orchestratorHost) Run(ctx context.Context, cmd string, stdin io.Reader) (string, error) {
	res, err := h.r.Run(ctx, cmd, stdin)
	return hostResult(ctx, res, err)
}

func (h orchestratorHost) RunStoppable(ctx context.Context, cmd string) (string, error) {
	res, err := h.r.RunStoppable(ctx, cmd)
	return hostResult(ctx, res, err)
}

func hostResult(ctx context.Context, res sshclient.Result, err error) (string, error) {
	if err == nil && res.ExitCode != 0 {
		if msg := strings.TrimSpace(string(res.Stderr)); msg != "" {
			return "", fmt.Errorf("exit %d: %s", res.ExitCode, msg)
		}
		return "", fmt.Errorf("exit %d", res.ExitCode)
	}
	return result(ctx, res, err)
}

func (h orchestratorHost) Upload(ctx context.Context, file string, r io.Reader, mode fs.FileMode) error {
	return h.r.Upload(ctx, file, r, mode, "root:root")
}

func (h orchestratorHost) DialTCP(ctx context.Context, addr string) (net.Conn, error) {
	return h.r.DialTCP(ctx, addr)
}
