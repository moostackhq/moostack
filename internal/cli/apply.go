package cli

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
)

func toModelFeatures(f clusterdir.Features, msVersion string) model.ClusterFeatures {
	out := model.ClusterFeatures{
		MetricsServer: f.MetricsServer,
	}
	if f.MetricsServer {
		out.MetricsServerVersion = msVersion
	}
	return out
}

func clusterApply(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 0); err != nil {
		return err
	}
	if directClient, targetLabel, ok, err := resolveDirectAPIClient(env, cmd, false); err != nil {
		return err
	} else if ok {
		return runDirectClusterApply(ctx, env, cmd, directClient, targetLabel)
	}
	if cmd.IsSet("file") {
		if hasExplicitClusterTarget(cmd) {
			return errors.New("--file cannot be combined with --cluster or --dir; pass --server or rely on your saved mooctl login")
		}
		directClient, targetLabel, ok, err := resolveDirectAPIClient(env, cmd, true)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("--file requires --server (or a saved mooctl login)")
		}
		return runDirectClusterApply(ctx, env, cmd, directClient, targetLabel)
	}
	if !hasExplicitClusterTarget(cmd) && hasStandaloneClusterFile(env.dir()) {
		if activeRef, aerr := activeCluster(env); aerr == nil && activeRef == "" {
			if directClient, targetLabel, ok, err := resolveDirectAPIClient(env, cmd, true); err != nil {
				return err
			} else if ok {
				return runDirectClusterApply(ctx, env, cmd, directClient, targetLabel)
			}
		}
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
	pin, hasPin, err := lookupControlPlanePin(env, d.Cluster.Ref)
	if err != nil {
		return err
	}
	if hasPin && !cmd.Bool("unreachable") && !cmd.Bool("lose-volumes") {
		handled, err := trySSHServerClusterApply(ctx, env, cmd, r, d, pin)
		if handled {
			return err
		}
	}

	rec, err := newClusterReconciler(env, newCLIClusterSecretStore(env, cmd, nil, nil))
	if err != nil {
		return err
	}
	dryRun := cmd.Bool("dry-run")
	tell := tuiEventAdapter(r)
	plan, err := rec.Plan(
		ctx,
		d.Path,
		tell,
		cluster.DryRun(dryRun),
		cluster.Unreachable(cmd.Bool("unreachable")),
		cluster.LoseVolumes(cmd.Bool("lose-volumes")),
	)
	if err != nil {
		if !hasPin && strings.Contains(err.Error(), "already") {
			if _, declCP, hasDecl := d.Cluster.ControlPlane(); hasDecl && declCP.Target != "" {
				if _, ok, pinErr := resolveControlPlaneSSH(ctx, env, d, true); pinErr != nil {
					return pinErr
				} else if ok {
					pin, hasPin, err = lookupControlPlanePin(env, d.Cluster.Ref)
					if err != nil {
						return err
					}
					if hasPin && !cmd.Bool("unreachable") && !cmd.Bool("lose-volumes") {
						handled, serr := trySSHServerClusterApply(ctx, env, cmd, r, d, pin)
						if handled {
							return serr
						}
					}
					plan, err = rec.Plan(
						ctx,
						d.Path,
						tell,
						cluster.DryRun(dryRun),
						cluster.Unreachable(cmd.Bool("unreachable")),
						cluster.LoseVolumes(cmd.Bool("lose-volumes")),
					)
				}
			}
		}
		if err != nil {
			return formatClusterError(err)
		}
	}
	if plan.IsNoOp() {
		for _, w := range plan.Warnings {
			r.Warn("%s", w)
		}
		fmt.Fprintf(env.Stdout, "Cluster %s is up to date\n", plan.Ref)
		return nil
	}
	formatted := formatClusterPlan(plan)
	if dryRun {
		fmt.Fprint(env.Stderr, cleanPlan(formatted))
		return nil
	}
	if err := confirmPlan(ctx, env, cmd, formatted); err != nil {
		return err
	}
	out, err := rec.Apply(ctx, plan, tell)
	if err != nil {
		return formatApplyError(out, err)
	}
	fmt.Fprintf(env.Stdout, "Applied cluster %s\n", out.Ref)
	for _, msg := range out.Warnings {
		r.Warn("%s", msg)
	}
	return nil
}

func expectedClusterRef(ctx context.Context, env Env, dir string, repo gitrepo.Repo) string {
	if r, err := root(env); err == nil {
		absRoot, errR := filepath.Abs(r)
		absDir, errD := filepath.Abs(dir)
		if errR == nil && errD == nil {
			if rel, err := filepath.Rel(absRoot, absDir); err == nil {
				parts := strings.Split(filepath.ToSlash(rel), "/")
				if len(parts) == 2 && parts[0] != ".." && parts[0] != "." && parts[1] != ".." && parts[1] != "." {
					if ref, err := clusterdir.ParseRef(parts[0] + "/" + parts[1]); err == nil {
						return ref.String()
					}
				}
			}
		}
	}
	for _, name := range []string{"cluster.yaml", "cluster.yml"} {
		data, ok, err := repo.ShowFile(ctx, "HEAD", name)
		if err != nil || !ok {
			continue
		}
		if c, err := clusterdir.ParseCluster(data); err == nil {
			return c.Ref
		}
	}
	return ""
}
