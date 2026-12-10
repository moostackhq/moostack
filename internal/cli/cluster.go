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
	"github.com/moostackhq/moostack/internal/secretstore"
)

func clusterCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:  "cluster",
		Usage: "set up and inspect a cluster",
		Commands: []*cli.Command{
			{
				Name:      "init",
				Usage:     "create a cluster directory, with its secret store",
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
				Name:      "node-add",
				Usage:     "install k3s on a host: the first becomes the control plane, the others join it",
				ArgsUsage: "<ssh target>",
				Flags: []cli.Flag{
					&cli.StringFlag{Name: "name", Usage: "the node's name; the first free of node1, node2 and so on without it"},
					&cli.StringFlag{Name: "private-address", Usage: "the host's address on the private network its nodes share, if mooctl can't tell"},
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
					&cli.BoolFlag{Name: "yes", Usage: "remove the cluster's last node"},
				},
				Action: func(ctx context.Context, cmd *cli.Command) error { return nodeRemove(ctx, env, cmd) },
			},
			{
				Name:      "domain",
				Usage:     "give the cluster its domain, at which its console is served as console.<domain> and each container that asks at its default host, or print the domain",
				ArgsUsage: "[domain]",
				Flags: []cli.Flag{
					&cli.BoolFlag{Name: "remove", Usage: "remove the cluster's domain, and with it the console's name and every default host"},
					&cli.BoolFlag{Name: "yes", Usage: "change the cluster's domain, or remove it"},
				},
				Action: func(ctx context.Context, cmd *cli.Command) error { return clusterDomain(ctx, env, cmd) },
			},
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
				Name:  "environment",
				Usage: "work on an environment of a project on the cluster",
				Commands: []*cli.Command{
					{
						Name:      "remove",
						Usage:     "remove an environment from the cluster, with every app in it and their images, after asking for the environment's name",
						ArgsUsage: "<project>/<environment>",
						Action:    func(ctx context.Context, cmd *cli.Command) error { return removeEnvironment(ctx, env, cmd) },
					},
				},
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
	cluster := clusterdir.Cluster{Ref: ref.String(), K3s: K3sVersion, Email: cmd.String("email"), ACMEServer: cmd.String("acme-server")}
	if cmd.IsSet("acme-server") {
		if cluster.ACMEServer == "" {
			return errors.New("--acme-server is empty")
		}
		if err := clusterdir.CheckACMEServer(cluster.ACMEServer); err != nil {
			return fmt.Errorf("--acme-server: %w", err)
		}
	}
	if cmd.IsSet("acme-ca") {
		file := cmd.String("acme-ca")
		if file == "" {
			return errors.New("--acme-ca is empty")
		}
		if cluster.ACMEServer == "" {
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
		if cluster.ACMECA, err = clusterdir.ParseACMECA(string(text)); err != nil {
			return fmt.Errorf("--acme-ca: %s: %w", file, err)
		}
	}
	if _, err := os.Lstat(dir); err == nil {
		return existsError(ctx, dir)
	}
	if err := (gitrepo.Repo{Dir: env.Home}).CheckIdentity(ctx); err != nil {
		return err
	}
	t, closeTerminal := openTerminal(env)
	defer closeTerminal()
	storePath := filepath.Join(dir, secretstore.FileName)
	recipient, err := secretstore.ChooseKey(storePath, keyOptions(env, cmd, t))
	if err != nil {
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
	if _, err := secretstore.Init(storePath, recipient); err != nil {
		return err
	}
	if _, err := secretstore.IgnoreLockFile(dir); err != nil {
		return err
	}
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
		return fmt.Errorf("there is no cluster %s in %s; create it with mooctl cluster init, or get it with mooctl cluster clone", ref, r)
	}
	if err := setActiveCluster(env, ref); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Active cluster: %s\n", ref)
	return nil
}

const temporaryPatterns = "*.tmp\n." + secretstore.FileName + ".*\n"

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
