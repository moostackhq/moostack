package cli

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"text/tabwriter"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/secretedit"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/terminal"
)

func secretCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:  "secret",
		Usage: "keep secrets in the cluster directory's secret store",
		Commands: []*cli.Command{
			{
				Name:   "init",
				Usage:  "create the secret store, encrypted to one of your SSH keys",
				Action: secretAction(env, 0, true, secretInit),
			},
			{
				Name:   "edit",
				Usage:  "edit the secrets in $VISUAL or $EDITOR",
				Action: secretAction(env, 0, true, secretEdit),
			},
			{
				Name:   "view",
				Usage:  "print the decrypted secrets",
				Action: secretAction(env, 0, false, secretView),
			},
			{
				Name:      "rotate",
				Usage:     "generate new values for the named secrets, or for every secret marked rotate",
				ArgsUsage: "[name...]",
				Action:    secretAction(env, anyArgs, true, secretRotate),
			},
			{
				Name:  "recipients",
				Usage: "manage who can read the secret store",
				Commands: []*cli.Command{
					{
						Name:   "ls",
						Usage:  "list the recipients",
						Action: secretAction(env, 0, false, recipientsLs),
					},
					{
						Name:      "add",
						Usage:     "add a recipient",
						ArgsUsage: `<key.pub | "ssh-ed25519 AAAA...">`,
						Action:    secretAction(env, 1, true, recipientsAdd),
					},
					{
						Name:      "rm",
						Usage:     "remove a recipient, and mark generated secrets for rotation",
						ArgsUsage: "<fingerprint | comment>",
						Action:    secretAction(env, 1, true, recipientsRm),
					},
				},
			},
		},
	}
}

type secretSession struct {
	env      Env
	cmd      *cli.Command
	cluster  string
	path     string
	terminal terminal.Terminal
	args     []string
	changed  bool
}

const anyArgs = -1

func secretAction(env Env, nargs int, changes bool, run func(*secretSession) error) cli.ActionFunc {
	return func(ctx context.Context, cmd *cli.Command) error {
		if nargs != anyArgs {
			if err := wantArgs(cmd, nargs); err != nil {
				return err
			}
		}
		d, err := openCluster(env, cmd)
		if err != nil {
			return err
		}
		if changes {
			repo, err := gitrepo.Open(ctx, d.Path)
			if err != nil {
				return err
			}
			if err := repo.CheckIdentity(ctx); err != nil {
				return err
			}
			if err := updateFromRemote(ctx, d.Path); err != nil {
				return err
			}
		}
		t, closeTerminal := openTerminal(env)
		defer closeTerminal()
		s := &secretSession{
			env:      env,
			cmd:      cmd,
			cluster:  d.Cluster.Ref,
			path:     filepath.Join(d.Path, secretstore.FileName),
			terminal: t,
			args:     cmd.Args().Slice(),
		}
		if err := run(s); err != nil {
			return err
		}
		if !s.changed {
			return nil
		}
		return commitSecrets(ctx, env, d.Path, strings.TrimPrefix(cmd.FullName(), cmd.Root().Name+" "))
	}
}

func commitSecrets(ctx context.Context, env Env, dir, message string) error {
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return err
	}
	if err := repo.CheckIdentity(ctx); err != nil {
		return err
	}
	if _, err := repo.Commit(ctx, message); err != nil {
		return fmt.Errorf("the secret store changed, but committing it failed: %w; commit %s yourself", err, dir)
	}
	remote, err := repo.HasRemote(ctx)
	if err != nil || !remote {
		return err
	}
	if err := repo.Push(ctx); err != nil {
		fmt.Fprintf(env.Stderr, "Warning: pushing the cluster directory failed: %v\nPush %s before anyone else deploys.\n", err, dir)
	}
	return nil
}

func (s *secretSession) open() (*secretstore.Store, error) {
	store, err := secretstore.Unlock(s.path, keyOptions(s.env, s.cmd, s.terminal))
	if errors.Is(err, secretstore.ErrNoStore) {
		return nil, fmt.Errorf("%w on %s; create one with mooctl -c %s secret init", err, s.cluster, s.cluster)
	}
	return store, err
}

const runAgain = "run the command again"

func (s *secretSession) save(store *secretstore.Store, again string) error {
	err := store.Save()
	if errors.Is(err, secretstore.ErrChanged) {
		return fmt.Errorf("%w; %s", err, again)
	}
	if err == nil {
		s.changed = true
	}
	return err
}

func secretInit(s *secretSession) error {
	r, err := secretstore.ChooseKey(s.path, keyOptions(s.env, s.cmd, s.terminal))
	if err != nil {
		return err
	}
	if _, err := secretstore.Init(s.path, r); err != nil {
		return err
	}
	fmt.Fprintf(s.env.Stdout, "Created %s for %s %s\n", s.path, r.Fingerprint(), r.Comment)
	changed, err := secretstore.IgnoreLockFile(filepath.Dir(s.path))
	if err != nil {
		return fmt.Errorf("adding %s to .gitignore: %w", secretstore.LockFileName, err)
	}
	if changed {
		fmt.Fprintf(s.env.Stdout, "Added %s to .gitignore\n", secretstore.LockFileName)
	}
	s.changed = true
	return nil
}

func secretEdit(s *secretSession) error {
	store, err := s.open()
	if err != nil {
		return err
	}
	result, err := secretedit.Edit(store, secretedit.Options{Terminal: s.terminal, Errors: s.env.Stderr, Exit: s.env.Exit})
	if err != nil || result.Declined {
		return err
	}
	if !result.Changed {
		fmt.Fprintln(s.env.Stdout, "No changes.")
		return nil
	}
	if err := s.save(store, "your edit is lost, so make it again"); err != nil {
		return err
	}
	if len(result.Generated) > 0 {
		fmt.Fprintf(s.env.Stdout, "Generated %s\n", strings.Join(result.Generated, ", "))
	}
	fmt.Fprintf(s.env.Stdout, "Saved %s\n", s.path)
	return nil
}

func secretView(s *secretSession) error {
	store, err := s.open()
	if err != nil {
		return err
	}
	data, err := secretedit.View(store)
	if errors.Is(err, secretedit.ErrUnreadable) {
		return fmt.Errorf("%w on %s with mooctl -c %s secret edit", err, s.cluster, s.cluster)
	}
	if err != nil {
		return err
	}
	_, err = s.env.Stdout.Write(data)
	return err
}

func secretRotate(s *secretSession) error {
	store, err := s.open()
	if err != nil {
		return err
	}
	rotated, byHand, err := store.Rotate(s.args...)
	if err != nil {
		return err
	}
	for _, name := range byHand {
		fmt.Fprintf(s.env.Stderr, "secret %q is marked for rotation, but %v\n", name, secretstore.ErrNoGenerate)
	}
	if len(rotated) == 0 {
		fmt.Fprintln(s.env.Stdout, "Nothing to rotate.")
		return nil
	}
	if err := s.save(store, runAgain); err != nil {
		return err
	}
	fmt.Fprintf(s.env.Stdout, "Rotated %s\n", strings.Join(rotated, ", "))
	return nil
}

func recipientsLs(s *secretSession) error {
	store, err := s.open()
	if err != nil {
		return err
	}
	w := tabwriter.NewWriter(s.env.Stdout, 0, 0, 2, ' ', 0)
	for _, r := range store.Recipients() {
		fmt.Fprintf(w, "%s\t%s\t%s\n", r.Fingerprint(), r.Key.Type(), r.Comment)
	}
	return w.Flush()
}

func recipientsAdd(s *secretSession) error {
	r, err := secretstore.ReadRecipient(s.args[0])
	if err != nil {
		return err
	}
	store, err := s.open()
	if err != nil {
		return err
	}
	if err := store.AddRecipient(r); err != nil {
		return err
	}
	if err := s.save(store, runAgain); err != nil {
		return err
	}
	fmt.Fprintf(s.env.Stdout, "Added %s\n", r)
	return nil
}

func recipientsRm(s *secretSession) error {
	store, err := s.open()
	if err != nil {
		return err
	}
	r, err := store.FindRecipient(s.args[0])
	if err != nil {
		return err
	}
	marked, err := store.RemoveRecipient(r.Key)
	if err != nil {
		return err
	}
	if err := s.save(store, runAgain); err != nil {
		return err
	}
	fmt.Fprintf(s.env.Stdout, "Removed %s %s\n", r.Fingerprint(), r.Comment)
	total := len(store.MarkedForRotation())
	fmt.Fprintf(s.env.Stdout, "Marked %s for rotation; %d now marked.\n", plural(len(marked), "secret"), total)
	fmt.Fprintln(s.env.Stderr, "Warning: the removed recipient may have copies of every current value.")
	return nil
}
