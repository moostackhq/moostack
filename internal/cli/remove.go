package cli

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/deployfile"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
)

func removeApp(ctx context.Context, env Env, cmd *cli.Command) error {
	if cmd.NArg() > 1 {
		return wantArgs(cmd, 1)
	}
	environment, err := environmentOf(cmd)
	if err != nil {
		return err
	}
	ref, err := deployfile.ReadRef(".", environment)
	if err != nil {
		return notHere(err, "deploy --remove", environment)
	}
	name, app := ref.Name, model.AppRef{Project: ref.Project, Environment: ref.Environment, Name: ref.Name}
	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()
	d, err := openClusterOf(env, cmd, ref.Cluster)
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
	connecting := r.Step("Connecting to " + d.Cluster.Ref)
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		connecting.Fail()
		return err
	}
	defer cpClient.Close()
	ctx, release, err := hold(ctx, cpClient)
	if err != nil {
		connecting.Fail()
		return err
	}
	defer release()
	orch := orchestratorThrough(env, cpClient)
	apps, err := orch.Apps(ctx)
	if err != nil {
		connecting.Fail()
		return fmt.Errorf("looking for %s: %w", name, err)
	}
	connecting.Done()
	noApp := fmt.Errorf("there is no app %s on %s", name, d.Cluster.Ref)
	if !slices.ContainsFunc(apps, func(a model.AppState) bool { return a.Ref() == app }) {
		return noApp
	}
	removing := r.Step(fmt.Sprintf("Removing %s from %s", name, d.Cluster.Ref))
	if err := registry.Remove(ctx, registryAddr(cp), repository(app.Project, app.Environment, app.Name), cpClient.DialTCP); err != nil {
		removing.Fail()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}
	if err := orch.Remove(ctx, app, tellingOn(removing)); errors.Is(err, orchestrator.ErrNoApp) {
		removing.Fail()
		return noApp
	} else if err != nil {
		removing.Fail()
		return err
	}
	removing.Done()
	fmt.Fprintf(env.Stdout, "Removed %s from %s\n", name, d.Cluster.Ref)
	return nil
}
