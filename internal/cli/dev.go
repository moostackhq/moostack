//go:build !release

package cli

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/interrupt"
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
	dockerfile := filepath.Join(checkout, "cmd", "console", "Dockerfile")
	if _, err := os.Stat(dockerfile); err != nil {
		return fmt.Errorf("%s is no Moostack checkout: it has no cmd/console/Dockerfile", checkout)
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
	connecting := r.Step("Connecting to " + d.Cluster.Ref)
	defer connecting.Fail()
	if err := updateFromRemote(ctx, d.Path); err != nil {
		return err
	}
	if d, err = clusterdir.Open(d.Path); err != nil {
		return err
	}
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	}
	if cp.Architecture != "amd64" && cp.Architecture != "arm64" {
		return fmt.Errorf("control plane %s has unsupported architecture %q", cp.Name, cp.Architecture)
	}
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		return err
	}
	defer cpClient.Close()
	ctx, release, err := hold(ctx, cpClient)
	if err != nil {
		return err
	}
	defer release()
	adminTLS, err := readRegistryAdminTLS(ctx, cpClient)
	if err != nil {
		return err
	}
	connecting.Done()

	build, err := os.MkdirTemp("", buildDirPrefix+strconv.Itoa(os.Getpid())+"-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(build)
	consoleBin := filepath.Join(build, "console-"+cp.Architecture)
	compiling := r.Step("Compiling the console for linux/" + cp.Architecture)
	compile := exec.CommandContext(ctx, cmp.Or(env.Go, "go"), "build", "-trimpath", "-ldflags=-s", "-o", consoleBin, "./cmd/console")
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
	image, err := buildAndPush(ctx, env, r, consoleRepository, "the console", appfile.Build{Dockerfile: build}, []string{cp.Architecture}, cp, cpClient, adminTLS)
	if err != nil {
		return err
	}
	_, digest, _ := strings.Cut(image, "@sha256:")
	orch, err := orchestratorThrough(env, d.Cluster, cpClient)
	if err != nil {
		return err
	}
	if err := runConsole(ctx, r, orch, cpClient, cp, buildinfo.ChannelDev, digest, adminTLS); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Deployed the console to %s\nImage: %s\n", d.Cluster.Ref, image)
	return nil
}
