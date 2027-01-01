//go:build !release

package cli

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/tui"
)

func init() {
	devCommands = func(env Env) []*cli.Command {
		return []*cli.Command{{
			Name:   "dev",
			Usage:  "develop Moostack",
			Hidden: true,
			Commands: []*cli.Command{{
				Name:  "console",
				Usage: "develop the console",
				Commands: []*cli.Command{{
					Name:      "deploy",
					Usage:     "build the console of a Moostack checkout, the current directory's without one, and run it on the cluster",
					ArgsUsage: "[checkout]",
					Action:    func(ctx context.Context, cmd *cli.Command) error { return devConsoleDeploy(ctx, env, cmd) },
				}},
			}},
		}}
	}
}

func devConsoleDeploy(ctx context.Context, env Env, cmd *cli.Command) error {
	checkout := "."
	switch cmd.NArg() {
	case 0:
	case 1:
		checkout = cmd.Args().First()
	default:
		return fmt.Errorf("%s takes at most 1 argument, not %d; see --help", cmd.FullName(), cmd.NArg())
	}
	dockerfile := filepath.Join(checkout, "cmd", "server", "Dockerfile")
	if _, err := os.Stat(dockerfile); err != nil {
		return fmt.Errorf("%s is no Moostack checkout: it has no cmd/server/Dockerfile", checkout)
	}
	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()
	d, err := openCluster(env, cmd)
	if err != nil {
		return err
	}
	r.Say("Deploying the console of %s to %s", checkout, d.Cluster.Ref)
	if _, hasPin, perr := lookupControlPlanePin(env, d.Cluster.Ref); perr != nil {
		return perr
	} else if !hasPin {
		if _, declCP, hasDecl := d.Cluster.ControlPlane(); hasDecl && declCP.Target != "" {
			if _, _, rerr := resolveControlPlaneSSH(ctx, env, d, true); rerr != nil {
				return rerr
			}
		}
	}
	connecting := r.Step("Connecting to " + d.Cluster.Ref)
	defer connecting.Fail()
	if err := updateFromRemote(ctx, d.Path); err != nil {
		return err
	}
	if d, err = clusterdir.Open(d.Path); err != nil {
		return err
	}
	var cp cluster.Node
	if pinNow, okNow, perr := lookupControlPlanePin(env, d.Cluster.Ref); perr != nil {
		return perr
	} else if !okNow {
		return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	} else if cpNow, perr := cluster.NodeFromControlPlanePin(pinNow); perr != nil {
		return perr
	} else {
		cp = cpNow
	}
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		return err
	}
	defer cpClient.Close()
	orch, err := orchestratorThrough(env, d.Cluster, cpClient)
	if err != nil {
		return err
	}
	if liveNodes, nerr := orch.Nodes(ctx); nerr == nil {
		for _, ln := range liveNodes {
			if ln.Name == cp.Name || ln.ControlPlane {
				if ln.Architecture != "" {
					cp.Architecture = ln.Architecture
				}
				break
			}
		}
	}
	if cp.Architecture != "amd64" && cp.Architecture != "arm64" {
		return fmt.Errorf("control plane %s has unsupported architecture %q", cp.Name, cp.Architecture)
	}
	connecting.Done()

	build, err := os.MkdirTemp("", buildDirPrefix+strconv.Itoa(os.Getpid())+"-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(build)
	consoleBin := filepath.Join(build, "server-"+cp.Architecture)
	compiling := r.Step("Compiling the console for linux/" + cp.Architecture)
	compile := exec.CommandContext(ctx, cmp.Or(env.Go, "go"), "build", "-trimpath", "-ldflags=-s", "-o", consoleBin, "./cmd/server")
	compile.Dir = checkout
	compile.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+cp.Architecture, "CGO_ENABLED=0")
	compile.Stdout, compile.Stderr = compiling.Output(), compiling.Output()
	if err := compile.Run(); err != nil {
		if ctx.Err() != nil {
			compiling.Interrupt()
			return context.Cause(ctx)
		}
		compiling.Fail()
		return fmt.Errorf("compiling the console: %w", err)
	}
	compiling.Done()
	if err := os.Chmod(consoleBin, 0o755); err != nil {
		return err
	}
	for name, from := range map[string]string{"Dockerfile": dockerfile, "LICENSE": filepath.Join(checkout, "LICENSE")} {
		content, err := os.ReadFile(from)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(build, name), content, 0o644); err != nil {
			return err
		}
	}

	var building *tui.Step
	layouts, cleanup, err := (cliImageBuilder{env: env}).Build(ctx, deploy.BuildRequest{
		Repo:   consoleRepository,
		Label:  "the console",
		Build:  appfile.Build{Dockerfile: build},
		Arches: []string{cp.Architecture},
	}, deploy.BuildCallbacks{
		OnArchStart: func(arch string) io.Writer {
			building = r.Step("Building the console for linux/" + arch)
			return building.Output()
		},
		OnArchDone: func(string) {
			if building != nil {
				building.Done()
				building = nil
			}
		},
		OnArchFail: func(string) {
			if building != nil {
				building.Fail()
				building = nil
			}
		},
		OnArchInterrupt: func(string) {
			if building != nil {
				building.Interrupt()
				building = nil
			}
		},
	})
	if cleanup != nil {
		defer cleanup()
	}
	if err != nil {
		return err
	}

	pushing := r.Step("Pushing the console")
	failPushing := func(err error) error {
		if orchestrator.IsLockLost(ctx, err) {
			pushing.Fail()
			return orchestrator.ErrLockLost
		}
		if ctx.Err() != nil {
			pushing.Interrupt()
			return context.Cause(ctx)
		}
		pushing.Fail()
		return err
	}
	if err := updateFromRemote(ctx, d.Path); err != nil {
		return failPushing(err)
	}
	if d, err = clusterdir.Open(d.Path); err != nil {
		return failPushing(err)
	}
	if !sameDeclaredControlPlane(d.Cluster, cp) {
		return failPushing(fmt.Errorf("the cluster's control plane changed in the remote meanwhile; run again"))
	}
	adminTLS, err := readRegistryAdminTLS(ctx, cpClient)
	if err != nil {
		return failPushing(err)
	}

	digest, err := registry.Push(ctx, layouts, registryAddr(cp), consoleRepository, cpClient.DialTCP, adminTLS, pushing.Progress)
	if err != nil {
		return failPushing(err)
	}
	pushing.Done()
	image := registry.Image(consoleRepository, digest)

	if err := runConsole(ctx, r, orch, cpClient, cp, buildinfo.ChannelDev, digest, adminTLS); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Deployed the console to %s\nImage: %s\n", d.Cluster.Ref, image)
	return nil
}
