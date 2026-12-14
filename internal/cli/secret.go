package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/urfave/cli/v3"
	"golang.org/x/term"

	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/secretedit"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/terminal"
	"github.com/moostackhq/moostack/internal/tui"
)

func secretCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:  "secret",
		Usage: "manage encrypted secret stores (local files or cluster directory)",
		Commands: []*cli.Command{
			{
				Name:  "keygen",
				Usage: "generate a native age X25519 key pair",
				Flags: []cli.Flag{
					&cli.BoolFlag{Name: "save", Usage: "append the key to ~/.config/moostack/keys.txt and print only the public key"},
					&cli.StringFlag{Name: "output", Aliases: []string{"o"}, Usage: "write the key to a new file (mode 0600) and print only the public key"},
					&cli.StringFlag{Name: "comment", Usage: "attach a comment to the generated public key"},
				},
				Action: func(ctx context.Context, cmd *cli.Command) error { return secretKeygen(env, cmd) },
			},
			{
				Name:      "init",
				Usage:     "create a new secret store",
				ArgsUsage: "<store>",
				Flags: []cli.Flag{
					&cli.StringFlag{Name: "from", Usage: "copy recipients from an existing secret store (<store> target)"},
					&cli.BoolFlag{Name: "unverified", Usage: "skip decrypting --from store (does not verify sealed recipients)"},
					&cli.StringSliceFlag{Name: "recipient", Usage: "add a recipient (SSH .pub, age1... public key, or key file); repeatable"},
				},
				Action: secretStoreAction(env, 1, 1, storeCreate, initAllowsClusterFlagsOnLocal, validateSecretInit, secretInit),
			},
			{
				Name:      "ls",
				Usage:     "list secret names and metadata without decrypting values",
				ArgsUsage: "<store>",
				Action:    secretStoreAction(env, 1, 1, storeRead, nil, nil, secretLs),
			},
			{
				Name:      "get",
				Usage:     "print the raw decrypted value of one secret",
				ArgsUsage: "<store> <name>",
				Action:    secretStoreAction(env, 2, 2, storeRead, nil, nil, secretGet),
			},
			{
				Name:      "set",
				Usage:     "set or generate one secret value (reads from TTY prompt or stdin, never argv)",
				ArgsUsage: "<store> <name>",
				Flags: []cli.Flag{
					&cli.BoolFlag{Name: "raw", Usage: "keep piped stdin bytes verbatim without stripping a trailing newline"},
					&cli.StringFlag{Name: "generate", Usage: "generate a value (" + secretstore.GeneratorTypes() + ")"},
					&cli.IntFlag{Name: "length", Usage: "generated value length (with --generate)"},
					&cli.StringFlag{Name: "charset", Usage: "generated password character set (with --generate password)"},
				},
				Action: secretSetAction(env),
			},
			{
				Name:      "unset",
				Usage:     "remove one secret from a store",
				ArgsUsage: "<store> <name>",
				Action:    secretStoreAction(env, 2, 2, storeMutate, nil, nil, secretUnset),
			},
			{
				Name:      "edit",
				Usage:     "edit secrets in $VISUAL or $EDITOR",
				ArgsUsage: "<store>",
				Action:    secretStoreAction(env, 1, 1, storeMutate, nil, nil, secretEdit),
			},
			{
				Name:      "view",
				Usage:     "print decrypted secrets as YAML",
				ArgsUsage: "<store>",
				Action:    secretStoreAction(env, 1, 1, storeRead, nil, nil, secretView),
			},
			{
				Name:      "rotate",
				Usage:     "generate new values for the named secrets, or for every secret marked rotate",
				ArgsUsage: "<store> [name...]",
				Action:    secretStoreAction(env, 1, anyArgs, storeMutate, nil, nil, secretRotate),
			},
			{
				Name:  "recipients",
				Usage: "manage who can read a secret store",
				Commands: []*cli.Command{
					{
						Name:      "ls",
						Usage:     "list the recipients of a secret store",
						ArgsUsage: "<store>",
						Flags: []cli.Flag{
							&cli.BoolFlag{Name: "unverified", Usage: "list plaintext recipients without decrypting or verifying the sealed data key"},
						},
						Action: secretStoreAction(env, 1, 1, storeRead, nil, nil, recipientsLs),
					},
					{
						Name:      "add",
						Usage:     "add a recipient to a secret store",
						ArgsUsage: `<store> <key-or-file>`,
						Action:    secretStoreAction(env, 2, 2, storeMutate, nil, validateRecipientAdd, recipientsAdd),
					},
					{
						Name:      "rm",
						Usage:     "remove a recipient and mark generated secrets for rotation",
						ArgsUsage: "<store> <fingerprint | pubkey | comment>",
						Action:    secretStoreAction(env, 2, 2, storeMutate, nil, nil, recipientsRm),
					},
					{
						Name:      "replace",
						Usage:     "atomically replace a recipient (including on a 1-recipient store)",
						ArgsUsage: "<store> <old> <new>",
						Flags: []cli.Flag{
							&cli.BoolFlag{Name: "mark-rotate", Usage: "mark generated secrets for rotation"},
						},
						Action: secretStoreAction(env, 3, 3, storeMutate, nil, validateRecipientReplace, recipientsReplace),
					},
				},
			},
		},
	}
}

type secretSession struct {
	env      Env
	cmd      *cli.Command
	store    resolvedStore
	terminal terminal.Terminal
	cache    *secretstore.KeyCache
	args     []string
	changed  bool
	result   bytes.Buffer
}

const anyArgs = -1

func wantArgRange(cmd *cli.Command, minArgs, maxArgs int) error {
	n := cmd.NArg()
	if minArgs == maxArgs {
		return wantArgs(cmd, minArgs)
	}
	if n < minArgs {
		return fmt.Errorf("%s needs at least %s, got %d; see --help", cmd.FullName(), plural(minArgs, "argument"), n)
	}
	if maxArgs != anyArgs && n > maxArgs {
		return fmt.Errorf("%s takes at most %s, got %d; see --help", cmd.FullName(), plural(maxArgs, "argument"), n)
	}
	return nil
}

type storeAccess int

const (
	storeRead storeAccess = iota
	storeMutate
	storeCreate
)

func secretStoreAction(env Env, minArgs, maxArgs int, access storeAccess, allowClusterOnLocal func(*cli.Command) bool, validate func(Env, *cli.Command, []string) error, run func(*secretSession) error) cli.ActionFunc {
	return func(ctx context.Context, cmd *cli.Command) error {
		if err := wantArgRange(cmd, minArgs, maxArgs); err != nil {
			return err
		}
		target, err := parseStoreTarget(cmd.Args().First())
		if err != nil {
			return err
		}
		allowCluster := allowClusterOnLocal != nil && allowClusterOnLocal(cmd)
		forInit := access == storeCreate
		resolved, err := resolveStoreTarget(env, cmd, target, allowCluster, forInit)
		if err != nil {
			return err
		}
		args := cmd.Args().Slice()[1:]
		if validate != nil {
			if err := validate(env, cmd, args); err != nil {
				return err
			}
		}
		if access != storeRead && resolved.isCluster() {
			pullCtx, stopPull := interrupt.Context(ctx, env.Exit)
			repo, err := gitrepo.Open(pullCtx, resolved.clusterDir)
			if err != nil {
				stopPull()
				return err
			}
			if err := repo.CheckIdentity(pullCtx); err != nil {
				stopPull()
				return err
			}
			if err := pullClusterWithStep(pullCtx, env, resolved.clusterDir, resolved.clusterRef); err != nil {
				stopPull()
				return err
			}
			stopPull()
			resolved, err = reResolveClusterStore(resolved.clusterDir, target, forInit)
			if err != nil {
				return err
			}
		}
		t, closeTerminal := openTerminal(env)
		defer closeTerminal()
		s := &secretSession{
			env:      env,
			cmd:      cmd,
			store:    resolved,
			terminal: t,
			cache:    secretstore.NewKeyCache(),
			args:     args,
		}
		if err := run(s); err != nil {
			return err
		}
		if !s.changed {
			if s.result.Len() > 0 {
				_, err := env.Stdout.Write(s.result.Bytes())
				return err
			}
			return nil
		}
		if !resolved.isCluster() {
			s.result.WriteString("Not committed; commit with git when ready.\n")
			_, err := env.Stdout.Write(s.result.Bytes())
			return err
		}
		msg := strings.TrimPrefix(cmd.FullName(), cmd.Root().Name+" ")
		pushCtx, stopPush := interrupt.Context(ctx, env.Exit)
		defer stopPush()
		outcome, err := commitSecrets(pushCtx, env, resolved.clusterDir, resolved.clusterRef, msg)
		if err != nil {
			return err
		}
		if outcome != "" {
			s.result.WriteString(outcome + "\n")
		}
		_, err = env.Stdout.Write(s.result.Bytes())
		return err
	}
}

func pullClusterWithStep(ctx context.Context, env Env, dir, clusterRef string) error {
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return err
	}
	remote, err := repo.HasRemote(ctx)
	if err != nil || !remote {
		return err
	}
	r := newReport(env)
	defer r.Close()
	step := r.Step("Updating " + clusterRef)
	if err := repo.Update(ctx); err != nil {
		step.Fail()
		if errors.Is(err, gitrepo.ErrDiverged) {
			return fmt.Errorf("%w; merge the remote's commits into %s with git pull --no-rebase, then run again", err, dir)
		}
		return err
	}
	step.Done()
	return nil
}

func commitSecrets(ctx context.Context, env Env, dir, clusterRef, message string) (string, error) {
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return "", err
	}
	if err := repo.CheckIdentity(ctx); err != nil {
		return "", err
	}
	hash, err := repo.Commit(ctx, message)
	if err != nil {
		return "", fmt.Errorf("the secret store changed, but committing it failed: %w; commit %s yourself", err, dir)
	}
	if hash == "" {
		return "No changes.", nil
	}
	remote, err := repo.HasRemote(ctx)
	if err != nil {
		return "", err
	}
	if !remote {
		return "Committed locally (no remote configured).", nil
	}
	r := newReport(env)
	step := r.Step("Pushing " + clusterRef)
	pushErr := repo.Push(ctx)
	if pushErr != nil {
		step.Fail()
		r.Close()
		fmt.Fprintf(env.Stderr, "Warning: pushing the cluster directory failed: %v\nPush %s before anyone else deploys.\n", pushErr, dir)
		return "Committed locally (push failed).", nil
	}
	step.Done()
	r.Close()
	return fmt.Sprintf("Committed and pushed to %s.", clusterRef), nil
}

func (s *secretSession) keyOpts() secretstore.KeyOptions {
	return keyOptions(s.env, s.cmd, s.terminal, s.cache)
}

func (s *secretSession) open() (*secretstore.Store, error) {
	store, err := secretstore.Unlock(s.store.path, s.keyOpts())
	if errors.Is(err, secretstore.ErrNoStore) {
		return nil, fmt.Errorf("%w at %s; create one with %s", err, s.store.label, s.store.secretCmd("init"))
	}
	return store, err
}

const runAgain = "run the command again"

func (s *secretSession) save(store *secretstore.Store, again string) error {
	if s.store.isCluster() {
		after, err := reResolveClusterStore(s.store.clusterDir, s.store.target, false)
		if err != nil {
			return err
		}
		if after.path != s.store.path {
			return fmt.Errorf("%s changed meanwhile; %s", s.store.label, again)
		}
	}
	err := store.Save()
	if errors.Is(err, secretstore.ErrChanged) {
		return fmt.Errorf("%w; %s", err, again)
	}
	if err == nil {
		s.changed = true
	}
	return err
}

func secretKeygen(env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 0); err != nil {
		return err
	}
	if cmd.IsSet("cluster") || cmd.IsSet("dir") {
		return errors.New("mooctl secret keygen does not take -c/--cluster or -C/--dir")
	}
	save := cmd.Bool("save")
	outSet := cmd.IsSet("output")
	outPath := cmd.String("output")
	if save && outSet {
		return errors.New("--save and -o/--output cannot be combined")
	}
	if outSet && strings.TrimSpace(outPath) == "" {
		return errors.New("-o/--output is empty; give a file path")
	}
	gen, err := secretstore.GenerateAgeKey(cmd.String("comment"))
	if err != nil {
		return err
	}
	block := gen.FormatBlock()
	switch {
	case save:
		keysPath, err := secretstore.DefaultKeysFile(env.ConfigDir)
		if err != nil {
			return err
		}
		if err := secretstore.AppendKeyFile(keysPath, block); err != nil {
			return err
		}
		_, err = fmt.Fprintln(env.Stdout, gen.Recipient.String())
		return err
	case outSet:
		target := outPath
		if !filepath.IsAbs(target) {
			target = filepath.Join(env.dir(), target)
		}
		if err := secretstore.WriteKeyFileExclusive(target, block); err != nil {
			return err
		}
		_, err = fmt.Fprintln(env.Stdout, gen.Recipient.String())
		return err
	default:
		_, err = fmt.Fprint(env.Stdout, block)
		return err
	}
}

func initAllowsClusterFlagsOnLocal(cmd *cli.Command) bool {
	if !cmd.IsSet("from") {
		return false
	}
	from := cmd.String("from")
	return from == "cluster" || strings.HasPrefix(from, "cluster:")
}

func validateSecretInit(env Env, cmd *cli.Command, _ []string) error {
	fromSet := cmd.IsSet("from")
	fromArg := cmd.String("from")
	if cmd.Bool("unverified") && !fromSet {
		return errors.New("--unverified requires --from")
	}
	if fromSet {
		if strings.TrimSpace(fromArg) == "" {
			return errors.New("--from is empty; give a source secret store")
		}
		if _, err := parseStoreTarget(fromArg); err != nil {
			return err
		}
	}
	if err := keyOptions(env, cmd, nil, nil).Validate(); err != nil {
		return err
	}
	for _, raw := range cmd.StringSlice("recipient") {
		if _, err := readRecipientFromEnv(env, raw); err != nil {
			return err
		}
	}
	return nil
}

func validateSecretSet(_ Env, cmd *cli.Command, args []string) error {
	if len(args) > 0 && args[0] == "" {
		return errors.New("secret name cannot be empty")
	}
	_, err := parseSecretSetGenerate(cmd)
	return err
}

func parseSecretSetGenerate(cmd *cli.Command) (*secretstore.Generate, error) {
	genSet := cmd.IsSet("generate")
	lengthSet := cmd.IsSet("length")
	charsetSet := cmd.IsSet("charset")
	rawFlag := cmd.Bool("raw")

	if (lengthSet || charsetSet) && !genSet {
		return nil, errors.New("--length and --charset require --generate")
	}
	if rawFlag && genSet {
		return nil, errors.New("--raw cannot be combined with --generate")
	}
	if !genSet {
		return nil, nil
	}
	genType := cmd.String("generate")
	length := cmd.Int("length")
	charset := cmd.String("charset")
	if err := (secretstore.Generate{Type: genType}).Check(); err != nil {
		return nil, err
	}
	if lengthSet {
		if genType == "uuid" {
			return nil, errors.New("generate: a uuid takes no length")
		}
		if length <= 0 {
			return nil, errors.New("generate: length must be positive")
		}
	}
	if charsetSet {
		if genType != "password" {
			return nil, fmt.Errorf("generate: charset works only with type password, not %s", genType)
		}
		if charset == "" {
			return nil, errors.New("generate: charset cannot be empty")
		}
	}
	gen := &secretstore.Generate{
		Type:    genType,
		Length:  length,
		Charset: charset,
	}
	if err := gen.Check(); err != nil {
		return nil, err
	}
	return gen, nil
}

func validateRecipientAdd(env Env, _ *cli.Command, args []string) error {
	_, err := readRecipientFromEnv(env, args[0])
	return err
}

func validateRecipientReplace(env Env, _ *cli.Command, args []string) error {
	_, err := readRecipientFromEnv(env, args[1])
	return err
}

func readRecipientFromEnv(env Env, arg string) (secretstore.Recipient, error) {
	if arg != "" && !filepath.IsAbs(arg) {
		joined := filepath.Join(env.dir(), arg)
		if _, err := os.Stat(joined); err == nil {
			return secretstore.ReadRecipient(joined)
		}
	}
	return secretstore.ReadRecipient(arg)
}

func operatorCanDecrypt(opts secretstore.KeyOptions, recipients []secretstore.Recipient) (known, can bool) {
	ownKeys, err := secretstore.DiscoverRecipients(opts)
	if err != nil {
		return false, false
	}
	return true, slices.ContainsFunc(ownKeys, func(own secretstore.Recipient) bool {
		return slices.ContainsFunc(recipients, func(r secretstore.Recipient) bool { return r.SameKey(own) })
	})
}

func formatRecipientBrief(r secretstore.Recipient) string {
	if r.Comment != "" {
		return r.ID() + " " + r.Comment
	}
	return r.ID()
}

func secretInit(s *secretSession) error {
	fromSet := s.cmd.IsSet("from")
	fromArg := s.cmd.String("from")
	unverified := s.cmd.Bool("unverified")
	if unverified && !fromSet {
		return errors.New("--unverified requires --from")
	}
	if fromSet && strings.TrimSpace(fromArg) == "" {
		return errors.New("--from is empty; give a source secret store")
	}

	if _, err := os.Lstat(s.store.path); err == nil {
		return fmt.Errorf("%s: %w", s.store.path, os.ErrExist)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if !s.store.isCluster() {
		parent := filepath.Dir(s.store.path)
		info, err := os.Stat(parent)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return fmt.Errorf("parent directory %s does not exist", parent)
			}
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("parent path %s is not a directory", parent)
		}
	}

	var recipients []secretstore.Recipient
	addUnique := func(r secretstore.Recipient) {
		if !slices.ContainsFunc(recipients, func(existing secretstore.Recipient) bool { return existing.SameKey(r) }) {
			recipients = append(recipients, r)
		}
	}

	opts := s.keyOpts()
	if fromSet {
		srcTarget, err := parseStoreTarget(fromArg)
		if err != nil {
			return fmt.Errorf("--from: %w", err)
		}
		var srcResolved resolvedStore
		if srcTarget.isCluster() && s.store.isCluster() {
			srcResolved, err = reResolveClusterStore(s.store.clusterDir, srcTarget, false)
		} else {
			srcResolved, err = resolveStoreTarget(s.env, s.cmd, srcTarget, true, false)
		}
		if err != nil {
			return fmt.Errorf("--from: %w", err)
		}
		if unverified {
			meta, err := secretstore.Inspect(srcResolved.path)
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					return fmt.Errorf("--from: %w at %s", secretstore.ErrNoStore, srcResolved.label)
				}
				return fmt.Errorf("--from: %w", err)
			}
			fmt.Fprintf(s.env.Stderr, "Warning: copying unverified recipient list from %s (not checked against sealed data key)\n", fromArg)
			for _, r := range meta.Recipients {
				addUnique(r)
			}
		} else {
			srcStore, err := secretstore.Unlock(srcResolved.path, opts)
			if err != nil {
				if errors.Is(err, secretstore.ErrNoStore) {
					return fmt.Errorf("--from: %w at %s", err, srcResolved.label)
				}
				return fmt.Errorf("--from: %w", err)
			}
			for _, r := range srcStore.Recipients() {
				addUnique(r)
			}
		}
	}

	recArgs := s.cmd.StringSlice("recipient")
	for _, arg := range recArgs {
		r, err := readRecipientFromEnv(s.env, arg)
		if err != nil {
			return err
		}
		addUnique(r)
	}

	if len(recipients) == 0 {
		sel, err := secretstore.SelectKey(opts)
		if err != nil {
			return err
		}
		if sel.AutoSelected {
			fmt.Fprintf(&s.result, "Using key %s (%s)\n", formatRecipientBrief(sel.Recipient), sel.Source)
		}
		addUnique(sel.Recipient)
	}

	var createdDirs []string
	if s.store.isCluster() {
		if _, err := reResolveClusterStore(s.store.clusterDir, s.store.target, true); err != nil {
			return err
		}
		var err error
		createdDirs, err = createClusterSecretDirs(s.store.clusterDir, s.store.path, nil)
		if err != nil {
			return err
		}
	}
	if _, err := secretstore.Init(s.store.path, recipients...); err != nil {
		pruneCreatedDirs(createdDirs)
		return err
	}

	if len(recipients) == 1 {
		fmt.Fprint(s.env.Stderr, secretstore.LossWarning)
	}
	if known, can := operatorCanDecrypt(opts, recipients); known && !can {
		fmt.Fprintln(s.env.Stderr, "Warning: none of your local or configured keys is a recipient; you will not be able to decrypt this store.")
	}

	var names []string
	for _, r := range recipients {
		names = append(names, formatRecipientBrief(r))
	}
	fmt.Fprintf(&s.result, "Created %s for %s\n", s.store.label, strings.Join(names, ", "))
	s.changed = true
	return nil
}

const maxSecretStdinBytes = 1 << 20

func isTerminal(v any) bool {
	f, ok := v.(*os.File)
	if !ok || f == nil {
		return false
	}
	return term.IsTerminal(int(f.Fd()))
}

func secretLs(s *secretSession) error {
	meta, err := secretstore.Inspect(s.store.path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("%w at %s; create one with %s", secretstore.ErrNoStore, s.store.label, s.store.secretCmd("init"))
		}
		return err
	}
	if len(meta.Secrets) == 0 {
		return nil
	}
	w := tabwriter.NewWriter(s.env.Stdout, 0, 0, 2, ' ', 0)
	for _, sec := range meta.Secrets {
		gen := "-"
		if sec.Generate != nil {
			if sum := tui.Clean(sec.Generate.Summary()); sum != "" {
				gen = sum
			}
		}
		name := tui.Clean(sec.Name)
		if sec.Rotate {
			fmt.Fprintf(w, "%s\t%s\trotate\n", name, gen)
		} else {
			fmt.Fprintf(w, "%s\t%s\n", name, gen)
		}
	}
	return w.Flush()
}

func secretGet(s *secretSession) error {
	store, err := s.open()
	if err != nil {
		return err
	}
	sec, err := store.Get(s.args[0])
	if err != nil {
		return err
	}
	if _, err := io.WriteString(s.env.Stdout, sec.Value); err != nil {
		return err
	}
	if isTerminal(s.env.Stdout) && !strings.HasSuffix(sec.Value, "\n") {
		_, err = io.WriteString(s.env.Stdout, "\n")
	}
	return err
}

func secretSetAction(env Env) cli.ActionFunc {
	base := secretStoreAction(env, 2, 2, storeMutate, nil, validateSecretSet, secretSet)
	return func(ctx context.Context, cmd *cli.Command) error {
		if cmd.NArg() > 2 {
			return errors.New("secret values are never passed on the command line; run mooctl secret set <store> <name> to enter it interactively or pipe it on stdin")
		}
		return base(ctx, cmd)
	}
}

func secretSet(s *secretSession) error {
	name := s.args[0]
	if name == "" {
		return errors.New("secret name cannot be empty")
	}
	gen, err := parseSecretSetGenerate(s.cmd)
	if err != nil {
		return err
	}
	rawFlag := s.cmd.Bool("raw")

	store, err := s.open()
	if err != nil {
		return err
	}
	prevGen, _, prevErr := store.Settings(name)

	var sec secretstore.Secret
	if gen != nil {
		val, err := gen.NewValue()
		if err != nil {
			return err
		}
		sec = secretstore.Secret{Value: val, Generate: gen, Rotate: false}
	} else {
		val, err := readSecretValue(s.env, s.terminal, name, rawFlag)
		if err != nil {
			return err
		}
		if val == "" {
			return errors.New("secret value cannot be empty")
		}
		sec = secretstore.Secret{Value: val}
	}

	if err := store.Put(name, sec); err != nil {
		return err
	}
	if err := s.save(store, runAgain); err != nil {
		return err
	}
	if gen == nil && prevErr == nil && prevGen != nil {
		fmt.Fprintf(s.env.Stderr, "Note: cleared generate settings and rotate mark on %s\n", name)
	}
	if gen != nil {
		fmt.Fprintf(&s.result, "Generated and set %s in %s\n", name, s.store.label)
	} else {
		fmt.Fprintf(&s.result, "Set %s in %s\n", name, s.store.label)
	}
	return nil
}

func readSecretValue(env Env, t terminal.Terminal, name string, raw bool) (string, error) {
	interactive := false
	switch {
	case env.Stdin == nil:
		interactive = t != nil
	case isTerminal(env.Stdin):
		interactive = true
	}
	if interactive {
		if t == nil {
			return "", errors.New("no terminal to read secret value interactively; pipe it on stdin")
		}
		fmt.Fprintf(t, "Value for %s: ", name)
		pass, err := t.ReadPassword()
		fmt.Fprintln(t)
		if err != nil {
			return "", fmt.Errorf("reading value for %s: %w", name, err)
		}
		return string(pass), nil
	}
	if env.Stdin == nil {
		return "", errors.New("no stdin or terminal to read secret value")
	}
	data, err := io.ReadAll(io.LimitReader(env.Stdin, maxSecretStdinBytes+1))
	if err != nil {
		return "", fmt.Errorf("reading secret value from stdin: %w", err)
	}
	if len(data) > maxSecretStdinBytes {
		return "", fmt.Errorf("secret value exceeds maximum size of 1 MiB (%d bytes)", maxSecretStdinBytes)
	}
	if !raw {
		if stripped, ok := bytes.CutSuffix(data, []byte("\r\n")); ok {
			data = stripped
		} else {
			data, _ = bytes.CutSuffix(data, []byte("\n"))
		}
	}
	return string(data), nil
}

func secretUnset(s *secretSession) error {
	name := s.args[0]
	store, err := s.open()
	if err != nil {
		return err
	}
	if err := store.Delete(name); err != nil {
		return err
	}
	if err := s.save(store, runAgain); err != nil {
		return err
	}
	fmt.Fprintf(&s.result, "Removed %s from %s\n", name, s.store.label)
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
		fmt.Fprintln(&s.result, "No changes.")
		return nil
	}
	if err := s.save(store, "your edit is lost, so make it again"); err != nil {
		return err
	}
	if len(result.Generated) > 0 {
		fmt.Fprintf(&s.result, "Generated %s\n", strings.Join(result.Generated, ", "))
	}
	fmt.Fprintf(&s.result, "Saved %s\n", s.store.label)
	return nil
}

func secretView(s *secretSession) error {
	store, err := s.open()
	if err != nil {
		return err
	}
	data, err := secretedit.View(store)
	if errors.Is(err, secretedit.ErrUnreadable) {
		return fmt.Errorf("%w in %s; fix with %s", err, s.store.label, s.store.secretCmd("edit"))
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
		fmt.Fprintln(&s.result, "Nothing to rotate.")
		return nil
	}
	if err := s.save(store, runAgain); err != nil {
		return err
	}
	fmt.Fprintf(&s.result, "Rotated %s in %s\n", strings.Join(rotated, ", "), s.store.label)
	return nil
}

func recipientsLs(s *secretSession) error {
	var recs []secretstore.Recipient
	if s.cmd.Bool("unverified") {
		meta, err := secretstore.Inspect(s.store.path)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return fmt.Errorf("%w at %s; create one with %s", secretstore.ErrNoStore, s.store.label, s.store.secretCmd("init"))
			}
			return err
		}
		fmt.Fprintln(s.env.Stderr, "Warning: unverified recipient list (not checked against sealed data key)")
		recs = meta.Recipients
	} else {
		store, err := s.open()
		if err != nil {
			if errors.Is(err, secretstore.ErrNotRecipient) {
				return fmt.Errorf("%w\nTo inspect the plaintext recipient list without unlocking, pass --unverified", err)
			}
			return err
		}
		recs = store.Recipients()
	}
	w := tabwriter.NewWriter(s.env.Stdout, 0, 0, 2, ' ', 0)
	for _, r := range recs {
		if r.Comment != "" {
			fmt.Fprintf(w, "%s\t%s\t%s\n", r.ID(), r.Type(), tui.Clean(r.Comment))
		} else {
			fmt.Fprintf(w, "%s\t%s\n", r.ID(), r.Type())
		}
	}
	return w.Flush()
}

func recipientsAdd(s *secretSession) error {
	r, err := readRecipientFromEnv(s.env, s.args[0])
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
	fmt.Fprintf(&s.result, "Added %s to %s\n", r, s.store.label)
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
	marked, err := store.RemoveRecipient(r)
	if err != nil {
		return err
	}
	if err := s.save(store, runAgain); err != nil {
		return err
	}
	fmt.Fprintf(&s.result, "Removed %s from %s\n", formatRecipientBrief(r), s.store.label)
	total := len(store.MarkedForRotation())
	fmt.Fprintf(&s.result, "Marked %s for rotation; %d now marked.\n", plural(len(marked), "secret"), total)
	fmt.Fprintln(s.env.Stderr, "Warning: the removed recipient may have copies of every current value.")
	if known, can := operatorCanDecrypt(s.keyOpts(), store.Recipients()); known && !can {
		fmt.Fprintln(s.env.Stderr, "Note: your current key can no longer read this store.")
	}
	return nil
}

func recipientsReplace(s *secretSession) error {
	newRec, err := readRecipientFromEnv(s.env, s.args[1])
	if err != nil {
		return err
	}
	store, err := s.open()
	if err != nil {
		return err
	}
	oldRec, err := store.FindRecipient(s.args[0])
	if err != nil {
		return err
	}
	markRotate := s.cmd.Bool("mark-rotate")
	marked, err := store.ReplaceRecipient(oldRec, newRec, markRotate)
	if err != nil {
		return err
	}
	if err := s.save(store, runAgain); err != nil {
		return err
	}
	fmt.Fprintf(&s.result, "Replaced %s with %s in %s\n", formatRecipientBrief(oldRec), formatRecipientBrief(newRec), s.store.label)
	if markRotate {
		total := len(store.MarkedForRotation())
		fmt.Fprintf(&s.result, "Marked %s for rotation; %d now marked.\n", plural(len(marked), "secret"), total)
		fmt.Fprintln(s.env.Stderr, "Warning: the replaced recipient may have copies of every current value.")
	}
	if known, can := operatorCanDecrypt(s.keyOpts(), store.Recipients()); known && !can {
		fmt.Fprintln(s.env.Stderr, "Note: your current key can no longer read this store.")
	}
	return nil
}
