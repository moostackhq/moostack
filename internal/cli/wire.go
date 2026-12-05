package cli

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/netip"
	"strings"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/sshclient"
)

func orchestratorThrough(env Env, cp remote) orchestrator.Orchestrator {
	return orchestratorOf(env, clusterdir.Cluster{}, netip.Addr{}, cp)
}

func orchestratorOf(env Env, c clusterdir.Cluster, at netip.Addr, cp remote) orchestrator.Orchestrator {
	var host orchestrator.Host
	if cp != nil {
		host = orchestratorHost{cp}
	}
	if env.Orchestrator != nil {
		return env.Orchestrator(host)
	}
	return k3s.Through(host, k3s.Cluster{Version: c.K3s, Email: c.Email, ACMEServer: c.ACMEServer, ACMECA: c.ACMECA, Registry: registry.Name, RegistryPort: registry.Port, ControlPlane: at})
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
	return h.r.Upload(ctx, file, r, mode, "root")
}

func (h orchestratorHost) DialTCP(ctx context.Context, addr string) (net.Conn, error) {
	return h.r.DialTCP(ctx, addr)
}
