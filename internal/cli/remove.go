package cli

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/clusterdir"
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
	ref, err := appfile.ReadRef(env.dir(), environment)
	if err != nil {
		return notHere(err, env.dir(), "deploy --remove", environment, "")
	}
	name, app := ref.Name, model.AppRef{Project: ref.Project, Environment: ref.Environment, Name: ref.Name}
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
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes", d.Cluster.Ref)
	}
	connecting := r.Step("Connecting to " + d.Cluster.Ref)
	if err := updateFromRemote(ctx, d.Path); err != nil {
		connecting.Fail()
		return err
	}
	if d, err = clusterdir.Open(d.Path); err != nil {
		connecting.Fail()
		return err
	}
	cp, ok, err = d.ControlPlane()
	if err != nil {
		connecting.Fail()
		return err
	}
	if !ok {
		connecting.Fail()
		return fmt.Errorf("cluster %s has no nodes", d.Cluster.Ref)
	}
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		connecting.Fail()
		return err
	}
	defer cpClient.Close()
	orch, err := orchestratorThrough(env, d.Cluster, cpClient)
	if err != nil {
		connecting.Fail()
		return err
	}
	apps, err := orch.Apps(ctx)
	if err != nil {
		connecting.Fail()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("looking for %s: %w", name, err)
	}
	noApp := fmt.Errorf("there is no app %s on %s", name, d.Cluster.Ref)
	idx := slices.IndexFunc(apps, func(a model.AppState) bool { return a.Ref() == app })
	if idx < 0 {
		connecting.Done()
		return noApp
	}
	plannedApp := apps[idx]
	adminTLS, err := readRegistryAdminTLS(ctx, cpClient)
	if err != nil {
		connecting.Fail()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}
	pushed, err := registry.PushedUnder(ctx, registryAddr(cp), repository(app.Project, app.Environment, app.Name), cpClient.DialTCP, adminTLS)
	if err != nil {
		connecting.Fail()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}
	connecting.Done()

	if err := confirmPlan(ctx, env, cmd, formatRemoveAppPlan(d.Cluster.Ref, plannedApp, pushed)); err != nil {
		return err
	}

	checking := r.Step("Checking " + d.Cluster.Ref)
	ctx, release, err := hold(ctx, cpClient)
	if err != nil {
		checking.Fail()
		return err
	}
	defer release()
	if err := updateFromRemote(ctx, d.Path); err != nil {
		checking.Fail()
		return err
	}
	if d, err = clusterdir.Open(d.Path); err != nil {
		checking.Fail()
		return err
	}
	if err := sameControlPlane(d, cp); err != nil {
		checking.Fail()
		return err
	}
	apps, err = orch.Apps(ctx)
	if err != nil {
		checking.Fail()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("looking for %s: %w", name, err)
	}
	idx = slices.IndexFunc(apps, func(a model.AppState) bool { return a.Ref() == app })
	if idx < 0 {
		checking.Fail()
		return noApp
	}
	if !slices.Equal(apps[idx].Containers, plannedApp.Containers) || !slices.Equal(apps[idx].Cron, plannedApp.Cron) || !slices.Equal(apps[idx].Volumes, plannedApp.Volumes) {
		checking.Fail()
		return fmt.Errorf("app %s on %s changed meanwhile; run again", app, d.Cluster.Ref)
	}
	nowPushed, err := registry.PushedUnder(ctx, registryAddr(cp), repository(app.Project, app.Environment, app.Name), cpClient.DialTCP, adminTLS)
	if err != nil {
		checking.Fail()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}
	if !slices.Equal(nowPushed, pushed) {
		checking.Fail()
		return fmt.Errorf("images of %s on %s changed meanwhile; run again", app, d.Cluster.Ref)
	}
	checking.Done()
	removing := r.Step(fmt.Sprintf("Removing %s from %s", name, d.Cluster.Ref))
	if err := registry.RemovePushed(ctx, registryAddr(cp), pushed, cpClient.DialTCP, adminTLS); err != nil {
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
