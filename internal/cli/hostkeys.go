package cli

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/hostkeys"
	"github.com/moostackhq/moostack/internal/sshclient"
	"github.com/moostackhq/moostack/internal/sshconfig"
	"github.com/moostackhq/moostack/internal/terminal"
	"github.com/moostackhq/moostack/internal/tui"
)

var errControlPlaneNotProvisioned = errors.New("control plane has no running cluster yet")

type cliHostKeyStore struct {
	env Env
}

func (s cliHostKeyStore) Lookup(ref string) (hostkeys.ControlPlanePin, bool, error) {
	dir, err := s.env.moostackConfigDir()
	if err != nil {
		return hostkeys.ControlPlanePin{}, false, err
	}
	st, err := hostkeys.Load(dir)
	if err != nil {
		return hostkeys.ControlPlanePin{}, false, err
	}
	pin, ok := st.Lookup(ref)
	return pin, ok, nil
}

func (s cliHostKeyStore) Save(pin hostkeys.ControlPlanePin) error {
	dir, err := s.env.moostackConfigDir()
	if err != nil {
		return err
	}
	return hostkeys.Update(dir, func(st *hostkeys.Store) error {
		return st.Set(pin)
	})
}

func (s cliHostKeyStore) Remove(ref string) error {
	dir, err := s.env.moostackConfigDir()
	if err != nil {
		return err
	}
	if _, err := os.Lstat(filepath.Join(dir, hostkeys.FileName)); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return hostkeys.Update(dir, func(st *hostkeys.Store) error {
		st.Remove(ref)
		return nil
	})
}

func lookupControlPlanePin(env Env, ref string) (hostkeys.ControlPlanePin, bool, error) {
	return cliHostKeyStore{env: env}.Lookup(ref)
}

func fetchSSHHostKey(ctx context.Context, env Env, target string) (ssh.PublicKey, error) {
	if env.Connect != nil {
		r, key, err := env.Connect(ctx, target, nil)
		if r != nil {
			_ = r.Close()
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", target, err)
		}
		return key, nil
	}
	opts := sshclient.Options{
		SSH: sshconfig.Options{
			UserConfig:   filepath.Join(env.Home, ".ssh", "config"),
			SystemConfig: "/etc/ssh/ssh_config",
			LocalUser:    env.LocalUser,
			Home:         env.Home,
		},
	}
	key, err := sshclient.FetchHostKey(ctx, target, opts)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", target, err)
	}
	return key, nil
}

func promptAndPinControlPlane(
	ctx context.Context,
	env Env,
	t terminal.Terminal,
	cl clusterdir.Cluster,
	cpName string,
	decl clusterdir.DeclaredNode,
) (cluster.Node, error) {
	rep := newReport(env)
	fetchStep := rep.Step("Connecting to " + decl.Target)
	key, err := fetchSSHHostKey(ctx, env, decl.Target)
	if err != nil {
		fetchStep.Fail()
		rep.Close()
		return cluster.Node{}, err
	}
	fetchStep.Done()
	rep.Close()

	fp := ssh.FingerprintSHA256(key)
	fmt.Fprintf(t, "Control plane %s (%s) of %s has no local SSH host-key pin.\n", tui.Clean(cpName), tui.Clean(decl.Target), tui.Clean(cl.Ref))
	fmt.Fprintf(t, "Host key fingerprint: %s\n", fp)
	fmt.Fprint(t, "Trust and pin this SSH host key? [y/N]: ")
	line, err := readConfirmLine(ctx, t)
	if err != nil {
		return cluster.Node{}, err
	}
	switch strings.ToLower(strings.TrimSpace(line)) {
	case "y", "yes":
	default:
		return cluster.Node{}, errAborted
	}

	priv := decl.PrivateAddress
	var (
		pub    netip.Addr
		arch   string
		memMiB int
		found  bool
	)
	rep2 := newReport(env)
	verifyStep := rep2.Step("Connecting to " + decl.Target)
	conn, _, derr := connect(ctx, env, decl.Target, key)
	if derr != nil {
		verifyStep.Fail()
		rep2.Close()
		if ctx.Err() != nil {
			return cluster.Node{}, context.Cause(ctx)
		}
		return cluster.Node{}, fmt.Errorf("%s: %w", decl.Target, derr)
	}
	defer conn.Close()
	orch, oerr := orchestratorThrough(env, cl, conn)
	if oerr != nil {
		verifyStep.Fail()
		rep2.Close()
		return cluster.Node{}, oerr
	}
	nodes, nerr := orch.Nodes(ctx)
	if nerr != nil || len(nodes) == 0 {
		verifyStep.Fail()
		rep2.Close()
		if ctx.Err() != nil {
			return cluster.Node{}, context.Cause(ctx)
		}
		return cluster.Node{}, fmt.Errorf(
			"%w: %s (%s) of %s; run mooctl -c %s cluster apply to provision it",
			errControlPlaneNotProvisioned, cpName, decl.Target, cl.Ref, cl.Ref,
		)
	}
	for _, n := range nodes {
		if n.Name == cpName || n.ControlPlane {
			found = true
			if !priv.IsValid() {
				if a, aerr := netip.ParseAddr(strings.TrimSpace(n.Address)); aerr == nil {
					priv = a.Unmap()
				}
			}
			if a, aerr := netip.ParseAddr(strings.TrimSpace(n.PublicAddress)); aerr == nil {
				pub = a.Unmap()
			}
			arch = n.Architecture
			memMiB = n.MemoryMiB
			break
		}
	}
	if !found || !priv.IsValid() {
		verifyStep.Fail()
		rep2.Close()
		return cluster.Node{}, fmt.Errorf(
			"%w: %s (%s) of %s has no active control plane address; run mooctl -c %s cluster apply",
			errControlPlaneNotProvisioned, cpName, decl.Target, cl.Ref, cl.Ref,
		)
	}
	verifyStep.Done()
	rep2.Close()

	pin := hostkeys.ControlPlanePin{
		Ref:            cl.Ref,
		NodeName:       cpName,
		Target:         decl.Target,
		HostKey:        hostkeys.MarshalPublicKey(key),
		PrivateAddress: priv,
		PublicAddress:  pub,
		Architecture:   arch,
		MemoryMiB:      memMiB,
	}
	if err := (cliHostKeyStore{env: env}).Save(pin); err != nil {
		return cluster.Node{}, err
	}
	return cluster.NodeFromControlPlanePin(pin)
}

func resolveControlPlaneSSH(ctx context.Context, env Env, d *clusterdir.Dir, requirePin bool) (cluster.Node, bool, error) {
	pin, ok, err := lookupControlPlanePin(env, d.Cluster.Ref)
	if err != nil {
		return cluster.Node{}, false, err
	}
	if ok {
		cp, err := cluster.NodeFromControlPlanePin(pin)
		if err != nil {
			return cluster.Node{}, false, err
		}
		return cp, true, nil
	}

	cpName, decl, hasDecl := d.Cluster.ControlPlane()
	if !hasDecl || decl.Target == "" {
		return cluster.Node{}, false, nil
	}

	t, closeTerm := openTerminal(env)
	defer closeTerm()
	if t == nil {
		if !requirePin {
			return cluster.Node{}, false, nil
		}
		return cluster.Node{}, false, fmt.Errorf(
			"no pinned SSH host key for control plane %s (%s) of %s; run interactively on a terminal to verify and trust its SSH host key, or connect with --server / mooctl login",
			cpName, decl.Target, d.Cluster.Ref,
		)
	}
	cp, err := promptAndPinControlPlane(ctx, env, t, d.Cluster, cpName, decl)
	if err != nil {
		return cluster.Node{}, false, err
	}
	return cp, true, nil
}
