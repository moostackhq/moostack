package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func logsCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:      "logs",
		Usage:     "print the logs of the pods of the app in the current directory, as its app.yaml names it; with an environment, app.<environment>.yaml is merged onto it first",
		ArgsUsage: "[environment]",
		Flags: []cli.Flag{
			&cli.BoolFlag{Name: "follow", Aliases: []string{"f"}, Usage: "keep printing new lines"},
			&cli.IntFlag{Name: "tail", Value: 100, Usage: "lines of each container's log to start with; -1 for all"},
		},
		Action: func(ctx context.Context, cmd *cli.Command) error { return logs(ctx, env, cmd) },
	}
}

func logs(ctx context.Context, env Env, cmd *cli.Command) error {
	if cmd.NArg() > 1 {
		return wantArgs(cmd, 1)
	}
	environment, err := environmentOf(cmd)
	if err != nil {
		return err
	}
	ref, err := appfile.ReadRef(env.dir(), environment)
	if err != nil {
		return notHere(err, env.dir(), "logs", environment, "")
	}
	app := ref.Name
	tail := cmd.Int("tail")
	if tail < -1 {
		return fmt.Errorf("--tail %d: it is a number of lines, or -1 for all", tail)
	}
	appRef := model.AppRef{Project: ref.Project, Environment: ref.Environment, Name: ref.Name}
	logOpts := orchestrator.LogOptions{Tail: tail, Follow: cmd.Bool("follow")}

	if directClient, targetURL, ok, err := resolveDirectAPIClient(env, cmd, false); err != nil {
		return err
	} else if ok {
		ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
		defer stop()
		return finishLogs(ctx, env, cmd, app, targetURL, true, directClient.Logs(ctx, appRef, logOpts, env.Stdout))
	}

	d, err := openCluster(env, cmd)
	if err != nil {
		if errors.Is(err, errNoActiveCluster) {
			directClient, targetURL, ok, derr := resolveDirectAPIClient(env, cmd, true)
			if derr != nil {
				return derr
			}
			if ok {
				ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
				defer stop()
				return finishLogs(ctx, env, cmd, app, targetURL, true, directClient.Logs(ctx, appRef, logOpts, env.Stdout))
			}
		}
		return err
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
	cp, ok, err := resolveControlPlaneSSH(ctx, env, d, true)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes", d.Cluster.Ref)
	}
	c, err := dialNode(ctx, env, cp)
	if err != nil {
		if ctx.Err() != nil {
			return err
		}
		return fmt.Errorf("connecting to %s: %w", d.Cluster.Ref, err)
	}
	defer c.Close()
	orch, err := orchestratorThrough(env, d.Cluster, c)
	if err != nil {
		return err
	}
	apiClient, cleanupAPI, err := sshAPIClient(ctx, env, d.Cluster, cp, c, orch)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	defer cleanupAPI()
	return finishLogs(ctx, env, cmd, app, d.Cluster.Ref, false, apiClient.Logs(ctx, appRef, logOpts, env.Stdout))
}

func finishLogs(ctx context.Context, env Env, cmd *cli.Command, app, target string, direct bool, err error) error {
	switch {
	case ctx.Err() != nil:
		return nil
	case errors.Is(err, orchestrator.ErrNoApp):
		return fmt.Errorf("there is no app %s on %s", app, target)
	case errors.Is(err, orchestrator.ErrNoReplicas):
		return fmt.Errorf("%s on %s has no pods", app, target)
	case direct && isUnauthenticatedAPIError(err):
		return directAuthError(target, err)
	case err != nil:
		return err
	}
	if cmd.Bool("follow") {
		fmt.Fprintln(env.Stderr, "Stopped: the pods followed have ended.")
	}
	return nil
}
