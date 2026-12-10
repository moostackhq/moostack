package cli

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/clusterdir"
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
	ref, err := deployfile.ReadRef(env.dir(), environment)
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
	orch := orchestratorThrough(env, cpClient)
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
	pushed, err := registry.PushedUnder(ctx, registryAddr(cp), repository(app.Project, app.Environment, app.Name), cpClient.DialTCP)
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
	if !slices.Equal(apps[idx].Containers, plannedApp.Containers) || !slices.Equal(apps[idx].Volumes, plannedApp.Volumes) {
		checking.Fail()
		return fmt.Errorf("app %s on %s changed meanwhile; run again", app, d.Cluster.Ref)
	}
	nowPushed, err := registry.PushedUnder(ctx, registryAddr(cp), repository(app.Project, app.Environment, app.Name), cpClient.DialTCP)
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
	if err := registry.RemovePushed(ctx, registryAddr(cp), pushed, cpClient.DialTCP); err != nil {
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

func removeEnvironment(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 1); err != nil {
		return err
	}
	named := cmd.Args().First()
	project, environment, err := environmentNamed(named)
	if err != nil {
		return err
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
	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()
	t, closeTerminal := openTerminal(env)
	defer closeTerminal()
	if t == nil {
		return errors.New("cluster environment remove asks for the environment's name on a terminal, and there is none")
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
	noEnvironment := fmt.Errorf("there is no environment %s on %s", named, d.Cluster.Ref)
	asked, err := orch.Environment(ctx, project, environment)
	if errors.Is(err, orchestrator.ErrNoEnvironment) {
		connecting.Done()
		return noEnvironment
	}
	if err != nil {
		connecting.Fail()
		return err
	}
	images, err := registry.PushedUnder(ctx, registryAddr(cp), named, cpClient.DialTCP)
	if err != nil {
		connecting.Fail()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}
	connecting.Done()

	fmt.Fprintf(t, "Removing environment %s from %s:\n", named, d.Cluster.Ref)
	for _, app := range asked.Apps {
		fmt.Fprintf(t, "- the app %s stops, and its images and volumes are deleted\n", app.Name)
	}
	if len(asked.Apps) > 0 {
		fmt.Fprintln(t, "- everything else in the environment is deleted")
	} else {
		fmt.Fprintln(t, "- everything in the environment is deleted")
	}
	fmt.Fprintf(t, "This can't be undone. Type %s to remove it: ", named)
	typed, err := readName(ctx, t, "environment")
	if err != nil {
		return err
	}
	if typed != named {
		return fmt.Errorf("that isn't %s; nothing was removed", named)
	}

	checking := r.Step("Checking " + named)
	now, err := orch.Environment(ctx, project, environment)
	switch {
	case errors.Is(err, orchestrator.ErrNoEnvironment):
		checking.Fail()
		return noEnvironment
	case err != nil:
		checking.Fail()
		return err
	case now.ID != asked.ID || !slices.Equal(now.Apps, asked.Apps):
		checking.Fail()
		return fmt.Errorf("%s on %s changed since the question; nothing was removed", named, d.Cluster.Ref)
	}
	checking.Done()

	removing := r.Step(fmt.Sprintf("Removing the images of %s from %s", named, d.Cluster.Ref))
	if err := registry.RemovePushed(ctx, registryAddr(cp), images, cpClient.DialTCP); err != nil {
		removing.Fail()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}
	removing.Done()
	removing = r.Step(fmt.Sprintf("Removing %s from %s", named, d.Cluster.Ref))
	if err := orch.RemoveEnvironment(ctx, asked, tellingOn(removing)); err != nil {
		removing.Fail()
		switch {
		case errors.Is(err, orchestrator.ErrNoEnvironment):
			return noEnvironment
		case errors.Is(err, orchestrator.ErrEnvironmentChanged):
			return fmt.Errorf("%s on %s changed while it was removed; run mooctl -c %s cluster environment remove %s again", named, d.Cluster.Ref, d.Cluster.Ref, named)
		}
		return err
	}
	removing.Done()
	fmt.Fprintf(env.Stdout, "Removed %s from %s\n", named, d.Cluster.Ref)
	return nil
}

func environmentNamed(named string) (project, environment string, err error) {
	project, environment, ok := strings.Cut(named, "/")
	if !ok || project == "" || environment == "" || strings.Contains(environment, "/") {
		return "", "", fmt.Errorf("%.300q isn't <project>/<environment>", named)
	}
	for _, part := range []struct{ key, name string }{{"project", project}, {"environment", environment}} {
		if err := deployfile.CheckName(part.name); err != nil {
			return "", "", fmt.Errorf("%s: %s", part.key, strings.Replace(err.Error(), strconv.Quote(part.name), fmt.Sprintf("%.300q", part.name), 1))
		}
	}
	return project, environment, nil
}
