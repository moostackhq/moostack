package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/gitrepo"
)

func clusterCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:  "cluster",
		Usage: "set up and inspect a cluster",
		Commands: []*cli.Command{
			{
				Name:      "init",
				Usage:     "create a cluster directory",
				ArgsUsage: "<cluster ref>",
				Flags: []cli.Flag{
					&cli.StringFlag{Name: "email", Usage: "the email of the ACME account that apps' certificates are issued to"},
					&cli.StringFlag{Name: "acme-server", Usage: "the directory URL of the ACME server that certificates are asked of, instead of Let's Encrypt's"},
					&cli.StringFlag{Name: "acme-ca", Usage: "a file of the certificates, in PEM, of the authority that signs the ACME server's own certificate"},
				},
				Action: func(ctx context.Context, cmd *cli.Command) error { return clusterInit(ctx, env, cmd) },
			},
			{
				Name:   "status",
				Usage:  "show what is on the cluster, and where it differs from the cluster directory",
				Action: func(ctx context.Context, cmd *cli.Command) error { return clusterStatus(ctx, env, cmd) },
			},
			{
				Name:  "apply",
				Usage: "reconcile the cluster with its cluster file",
				Flags: []cli.Flag{
					yesFlag(),
					&cli.StringFlag{Name: "file", Aliases: []string{"f"}, Usage: "path to cluster.yaml when applying directly against a server"},
					&cli.BoolFlag{Name: "dry-run", Usage: "print the plan and exit without locking, prompting, or changing the cluster"},
					&cli.BoolFlag{Name: "unreachable", Usage: "remove deleted nodes even if they, or the control plane, can't be reached"},
					&cli.BoolFlag{Name: "lose-volumes", Usage: "remove deleted nodes even if they hold volumes, which go with them"},
				},
				Action: func(ctx context.Context, cmd *cli.Command) error { return clusterApply(ctx, env, cmd) },
			},
			{
				Name:  "export",
				Usage: "export server-side cluster state as cluster.yaml",
				Flags: []cli.Flag{
					&cli.StringFlag{
						Name:    "output",
						Aliases: []string{"o"},
						Usage:   "write the exported cluster.yaml to a file instead of stdout",
					},
				},
				Action: func(ctx context.Context, cmd *cli.Command) error { return runClusterExport(ctx, env, cmd) },
			},
			{
				Name:      "node-add",
				Usage:     "install k3s on a host: the first becomes the control plane, the others join it",
				ArgsUsage: "<ssh target>",
				Flags: []cli.Flag{
					&cli.StringFlag{Name: "name", Usage: "the node's name; the first free of node1, node2 and so on without it"},
					&cli.StringFlag{Name: "private-address", Usage: "the host's address on the private network its nodes share, if mooctl can't tell"},
					yesFlag(),
				},
				Action: func(ctx context.Context, cmd *cli.Command) error { return nodeAdd(ctx, env, cmd) },
			},
			{
				Name:      "node-remove",
				Usage:     "drain a node and remove k3s from it; the control plane goes last",
				ArgsUsage: "<node>",
				Flags: []cli.Flag{
					&cli.BoolFlag{Name: "unreachable", Usage: "remove the node even if it, or the control plane, can't be reached"},
					&cli.BoolFlag{Name: "lose-volumes", Usage: "remove the node even if it holds volumes, which go with it"},
					yesFlag(),
				},
				Action: func(ctx context.Context, cmd *cli.Command) error { return nodeRemove(ctx, env, cmd) },
			},
			{
				Name:      "domain",
				Usage:     "give the cluster its domain, at which its console is served as console.<domain> and each route that asks at its default host, or print the domain",
				ArgsUsage: "[domain]",
				Flags: []cli.Flag{
					&cli.BoolFlag{Name: "remove", Usage: "remove the cluster's domain, and with it the console's name and every default host"},
					yesFlag(),
				},
				Action: func(ctx context.Context, cmd *cli.Command) error { return clusterDomain(ctx, env, cmd) },
			},
			storageCommand(env),
			{
				Name:   "list",
				Usage:  "list the clusters, with the active one marked",
				Action: func(ctx context.Context, cmd *cli.Command) error { return clusterList(env, cmd) },
			},
			{
				Name:      "remove",
				Usage:     "remove k3s from every node of a cluster and delete its cluster directory, after asking for the cluster's name",
				ArgsUsage: "<cluster ref>",
				Flags: []cli.Flag{
					&cli.BoolFlag{Name: "unreachable", Usage: "remove the cluster even if some of its nodes can't be reached, leaving k3s on them"},
				},
				Action: func(ctx context.Context, cmd *cli.Command) error { return clusterRemove(ctx, env, cmd) },
			},
			{
				Name:      "use",
				Usage:     "set the active cluster, or print it",
				ArgsUsage: "[cluster ref]",
				Action:    func(ctx context.Context, cmd *cli.Command) error { return clusterUse(env, cmd) },
			},
			{
				Name:      "remote",
				Usage:     "set the git remote that the cluster directory is pushed to after each operation, and push it",
				ArgsUsage: "<url>",
				Action:    func(ctx context.Context, cmd *cli.Command) error { return clusterRemote(ctx, env, cmd) },
			},
			{
				Name:      "clone",
				Usage:     "clone a cluster directory from its remote",
				ArgsUsage: "<cluster ref> <url>",
				Action:    func(ctx context.Context, cmd *cli.Command) error { return clusterClone(ctx, env, cmd) },
			},
		},
	}
}

func clusterInit(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 1); err != nil {
		return err
	}
	ref, dir, err := refDir(env, cmd, cmd.Args().First())
	if err != nil {
		return err
	}
	eng, comps := defaultClusterInit(env)
	cluster := clusterdir.Cluster{
		Ref:        ref.String(),
		Engine:     eng,
		Components: comps,
		ACME: clusterdir.ACME{
			Email:  cmd.String("email"),
			Server: cmd.String("acme-server"),
		},
	}
	if cmd.IsSet("acme-server") {
		if cluster.ACME.Server == "" {
			return errors.New("--acme-server is empty")
		}
		if err := clusterdir.CheckACMEServer(cluster.ACME.Server); err != nil {
			return fmt.Errorf("--acme-server: %w", err)
		}
	}
	if cmd.IsSet("acme-ca") {
		file := cmd.String("acme-ca")
		if file == "" {
			return errors.New("--acme-ca is empty")
		}
		if cluster.ACME.Server == "" {
			return errors.New("--acme-ca needs --acme-server")
		}
		f, err := os.Open(file)
		if err != nil {
			return fmt.Errorf("--acme-ca: %w", err)
		}
		text, err := io.ReadAll(io.LimitReader(f, 4*clusterdir.MaxACMECA+1))
		f.Close()
		if err != nil {
			return fmt.Errorf("--acme-ca: %w", err)
		}
		if cluster.ACME.CA, err = clusterdir.ParseACMECA(string(text)); err != nil {
			return fmt.Errorf("--acme-ca: %s: %w", file, err)
		}
	}
	if _, err := os.Lstat(dir); err == nil {
		return existsError(ctx, dir)
	}
	if err := (gitrepo.Repo{Dir: env.Home}).CheckIdentity(ctx); err != nil {
		return err
	}

	if _, err := clusterdir.Init(dir, cluster); err != nil {
		if errors.Is(err, clusterdir.ErrExists) {
			return existsError(ctx, dir)
		}
		return err
	}
	created := false
	defer func() {
		if !created {
			os.RemoveAll(dir)
		}
	}()
	if err := ignoreTemporaryFiles(dir); err != nil {
		return err
	}
	repo, err := gitrepo.Init(ctx, dir)
	if err != nil {
		return err
	}
	if _, err := repo.Commit(ctx, "cluster init "+ref.String()); err != nil {
		return err
	}
	created = true
	fmt.Fprintf(env.Stdout, "Created cluster %s\n", ref)
	if d, err := dirFlag(cmd); err == nil && d == "" {
		if err := setActiveCluster(env, ref); err != nil {
			return err
		}
		fmt.Fprintf(env.Stdout, "Active cluster: %s\n", ref)
	}
	return nil
}

func clusterUse(env Env, cmd *cli.Command) error {
	switch cmd.NArg() {
	case 0:
		active, err := activeCluster(env)
		if err != nil {
			return err
		}
		if active == "" {
			return errors.New("no active cluster; set one with mooctl cluster use <cluster ref>")
		}
		fmt.Fprintln(env.Stdout, active)
		return nil
	case 1:
	default:
		return wantArgs(cmd, 1)
	}
	ref, err := clusterdir.ParseRef(cmd.Args().First())
	if err != nil {
		return err
	}
	r, err := root(env)
	if err != nil {
		return err
	}
	if _, err := clusterdir.Open(ref.Dir(r)); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("there is no cluster %s in %s; create it with mooctl cluster init, or get it with mooctl cluster clone", ref, r)
		}
		return err
	}
	if err := setActiveCluster(env, ref); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Active cluster: %s\n", ref)
	return nil
}

const temporaryPatterns = "*.tmp\n.*.enc.yaml.*\n.*.enc.yml.*\n"

func ignoreTemporaryFiles(dir string) error {
	f, err := os.OpenFile(filepath.Join(dir, ".gitignore"), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	_, err = f.WriteString(temporaryPatterns)
	return errors.Join(err, f.Close())
}

func existsError(ctx context.Context, dir string) error {
	err := fmt.Errorf("%s %w", dir, clusterdir.ErrExists)
	if repo, oerr := gitrepo.Open(ctx, dir); oerr != nil {
		return fmt.Errorf("%w, without a commit; if a cluster init was cut off, remove it", err)
	} else if _, herr := repo.Head(ctx); herr != nil {
		return fmt.Errorf("%w, without a commit; if a cluster init was cut off, remove it", err)
	}
	return err
}

func clusterRemote(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 1); err != nil {
		return err
	}
	d, err := openCluster(env, cmd)
	if err != nil {
		return err
	}
	repo, err := gitrepo.Open(ctx, d.Path)
	if err != nil {
		return err
	}
	if err := repo.SetRemote(ctx, cmd.Args().First()); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Pushed to %s\n", gitrepo.Redact(cmd.Args().First()))
	return nil
}

func clusterClone(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 2); err != nil {
		return err
	}
	ref, dir, err := refDir(env, cmd, cmd.Args().Get(0))
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("%s %w", dir, clusterdir.ErrExists)
		}
		return err
	}
	if _, err := gitrepo.Clone(ctx, cmd.Args().Get(1), dir); err != nil {
		os.RemoveAll(dir)
		return err
	}
	d, err := clusterdir.Open(dir)
	if err == nil {
		if got, _ := clusterdir.ParseRef(d.Cluster.Ref); got != ref {
			err = fmt.Errorf("it is the cluster directory of %s, not of %s", d.Cluster.Ref, ref)
		}
	}
	if err == nil {
		_, _, err = d.State()
	}
	if err != nil {
		os.RemoveAll(dir)
		return fmt.Errorf("%s: %w", gitrepo.Redact(cmd.Args().Get(1)), errors.Join(errors.New("not a cluster directory"), err))
	}
	fmt.Fprintf(env.Stdout, "Cloned cluster %s into %s\n", ref, dir)
	if d, err := dirFlag(cmd); err == nil && d == "" {
		if err := setActiveCluster(env, ref); err != nil {
			return err
		}
		fmt.Fprintf(env.Stdout, "Active cluster: %s\n", ref)
	}
	return nil
}
