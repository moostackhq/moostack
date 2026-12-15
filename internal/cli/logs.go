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
	d, err := openCluster(env, cmd)
	if err != nil {
		return err
	}
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes", d.Cluster.Ref)
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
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
	err = orch.Logs(ctx, model.AppRef{Project: ref.Project, Environment: ref.Environment, Name: ref.Name}, orchestrator.LogOptions{Tail: tail, Follow: cmd.Bool("follow")}, env.Stdout)
	switch {
	case ctx.Err() != nil:
		return nil
	case errors.Is(err, orchestrator.ErrNoApp):
		return fmt.Errorf("there is no app %s on %s", app, d.Cluster.Ref)
	case errors.Is(err, orchestrator.ErrNoReplicas):
		return fmt.Errorf("%s on %s has no pods", app, d.Cluster.Ref)
	case err != nil:
		return err
	}
	if cmd.Bool("follow") {
		fmt.Fprintln(env.Stderr, "Stopped: the pods followed have ended.")
	}
	return nil
}
