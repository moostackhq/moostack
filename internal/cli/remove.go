package cli

import (
	"context"
	"fmt"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/interrupt"
)

func removeApp(ctx context.Context, env Env, cmd *cli.Command) error {
	if cmd.NArg() > 1 {
		return wantArgs(cmd, 1)
	}
	environment, err := environmentOf(cmd)
	if err != nil {
		return err
	}
	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()

	dep, err := newAppDeployer(env, cmd)
	if err != nil {
		return err
	}
	tell := deployEventAdapter(r)
	plan, err := dep.PlanRemove(ctx, deploy.RemoveRequest{
		AppDir:      env.dir(),
		Environment: environment,
		ResolveClusterDir: func() (string, error) {
			d, err := openCluster(env, cmd)
			if err != nil {
				return "", err
			}
			return d.Path, nil
		},
	}, tell)
	if err != nil {
		return formatDeployError(err, env.dir(), "deploy --remove", environment)
	}
	defer plan.Close()

	if err := confirmPlan(ctx, env, cmd, formatRemoveAppPlan(plan)); err != nil {
		return err
	}

	out, err := dep.Remove(ctx, plan, tell)
	if err != nil {
		return formatDeployError(err, env.dir(), "deploy --remove", environment)
	}
	fmt.Fprintf(env.Stdout, "Removed %s from %s\n", out.App.Name, out.ClusterRef)
	return nil
}
