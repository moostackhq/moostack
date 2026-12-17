package cli

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/netip"
	"strings"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/sshclient"
)

func defaultEngine() clusterdir.Engine {
	d := defaults.Load().Engine
	return clusterdir.Engine{Type: d.Type, Version: d.Version}
}

func checkEngineType(engineType string) error {
	if engineType != "k3s" {
		return fmt.Errorf("unsupported cluster engine %q; supported engines: k3s", engineType)
	}
	return nil
}

func orchestratorForCheck(env Env) orchestrator.Orchestrator {
	if env.Orchestrator != nil {
		return env.Orchestrator(nil)
	}
	return k3s.Through(nil, k3s.Cluster{Version: defaults.Load().Engine.Version})
}

func orchestratorThrough(env Env, c clusterdir.Cluster, cp remote) (orchestrator.Orchestrator, error) {
	return orchestratorOf(env, c, netip.Addr{}, cp)
}

func k3sClusterFromVersions(c clusterdir.Cluster, versions resolvedClusterVersions, at netip.Addr) k3s.Cluster {
	return k3s.Cluster{
		Version:            versions.Engine.Version,
		CertManagerVersion: versions.CertManager,
		Email:              c.ACME.Email,
		ACMEServer:         c.ACME.Server,
		ACMECA:             c.ACME.CA,
		Registry:           registry.Name,
		RegistryPort:       registry.Port,
		ControlPlane:       at,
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
	return k3s.Through(host, k3s.Cluster{
		Version:            c.Engine.Version,
		CertManagerVersion: cmp.Or(c.Components.CertManager, defaults.Load().Components.CertManager),
		Email:              c.ACME.Email,
		ACMEServer:         c.ACME.Server,
		ACMECA:             c.ACME.CA,
		Registry:           registry.Name,
		RegistryPort:       registry.Port,
		ControlPlane:       at,
	}), nil
}

func orchestratorWithVersions(env Env, c clusterdir.Cluster, versions resolvedClusterVersions, at netip.Addr, cp remote) (orchestrator.Orchestrator, error) {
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
	return k3s.Through(host, k3sClusterFromVersions(c, versions, at)), nil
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
