package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/netip"
	"os"
	"os/user"
	"path/filepath"
	"strings"
	"sync"

	"github.com/urfave/cli/v3"
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/filelock"
	"github.com/moostackhq/moostack/internal/oplock"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/terminal"
	"github.com/moostackhq/moostack/internal/tui"
)

type Env struct {
	Home             string
	ConfigDir        string
	CacheDir         string
	Dir              string
	LocalUser        string
	Stdin            io.Reader
	Stdout           io.Writer
	Stderr           io.Writer
	Terminal         func(exit func(code int)) (terminal.Terminal, io.Closer)
	Exit             func(code int)
	Docker, Railpack string
	Go               string
	Browser          func(url string) error
	Lookup           func(ctx context.Context, host string) ([]netip.Addr, error)
	Root         string
	Release      string
	ReleaseSet   bool
	BuildInfo    *buildinfo.Info
	Connect      func(ctx context.Context, target string, hostKey ssh.PublicKey) (remote, ssh.PublicKey, error)
	Orchestrator func(host orchestrator.Host) orchestrator.Orchestrator
	APIClient    func(ctx context.Context, cp remote, c clusterdir.Cluster, orch orchestrator.Orchestrator) (*apiclient.Client, func(), error)
	envErr       error
}

func OSEnv() (Env, error) {
	home, homeErr := os.UserHomeDir()
	var username string
	var userErr error
	if u, err := user.Current(); err == nil {
		username = u.Username
	} else {
		userErr = err
	}
	releaseURL, releaseSet := os.LookupEnv("MOOCTL_RELEASE_URL")
	return Env{
		Home:       home,
		LocalUser:  username,
		Stdin:      os.Stdin,
		Stdout:     os.Stdout,
		Stderr:     os.Stderr,
		Terminal:   terminal.Open,
		Exit:       os.Exit,
		Release:    releaseURL,
		ReleaseSet: releaseSet,
		Browser:    openBrowser,
		envErr:     cmp.Or(homeErr, userErr),
	}, nil
}

func New(env Env) *cli.Command {
	var root *cli.Command
	root = &cli.Command{
		Name:        "mooctl",
		Usage:       "operate a Moostack cluster",
		HideVersion: true,
		Writer:      env.Stdout,
		ErrWriter:   env.Stderr,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:    "cluster",
				Aliases: []string{"c"},
				Usage:   "the cluster ref, name or prefix/name; without it, the active cluster",
			},
			&cli.StringFlag{
				Name:    "dir",
				Aliases: []string{"C"},
				Usage:   "the cluster directory, instead of the one the cluster ref names (env: MOOCTL_DIR)",
			},
			&cli.StringFlag{
				Name:  "key",
				Usage: "the private key file to read the secret store with, instead of ~/.config/moostack/keys.txt and ~/.ssh (env: MOOCTL_KEY_FILE; inline key: MOOCTL_KEY)",
			},
			&cli.StringFlag{
				Name:  "server",
				Usage: "the Moostack server URL for direct HTTPS access (env: MOOCTL_SERVER; token: MOOCTL_TOKEN or mooctl login)",
			},
		},
		Before: func(ctx context.Context, cmd *cli.Command) (context.Context, error) {
			if env.envErr != nil {
				if arg := cmd.Args().First(); arg != "" && arg != "version" && arg != "help" && arg != "h" && cmd.Command(arg) != nil {
					return ctx, env.envErr
				}
			}
			return ctx, nil
		},
		Action: func(ctx context.Context, cmd *cli.Command) error {
			if cmd.Bool("version") {
				_, err := fmt.Fprintln(env.Stdout, env.buildInfo().Line("mooctl"))
				return err
			}
			if arg := cmd.Args().First(); arg != "" {
				return fmt.Errorf("unknown command %q; see --help", arg)
			}
			return cli.ShowRootCommandHelp(cmd)
		},
		Commands: append([]*cli.Command{
			clusterCommand(env),
			secretCommand(env),
			deployCommand(env),
			appCommand(env),
			logsCommand(env),
			execCommand(env),
			consoleCommand(env),
			loginCommand(env),
			versionCommand(env),
		}, devCommands(env)...),
	}
	root.Flags = append(root.Flags, &versionFlag{
		BoolFlag: &cli.BoolFlag{
			Name:        "version",
			Usage:       "print the version",
			HideDefault: true,
			Local:       true,
		},
		root: root,
	})
	setUsageErrorHandler(root)
	return root
}

type versionFlag struct {
	*cli.BoolFlag
	root *cli.Command
}

func (f *versionFlag) PostParse() error {
	if err := f.BoolFlag.PostParse(); err != nil {
		return err
	}
	if f.root.Bool("version") && f.root.NArg() > 0 {
		return errors.New("--version cannot be used with a command or arguments; run mooctl --version")
	}
	return nil
}

func setUsageErrorHandler(cmd *cli.Command) {
	if cmd.OnUsageError == nil {
		cmd.OnUsageError = func(_ context.Context, _ *cli.Command, err error, _ bool) error {
			return err
		}
	}
	if cmd.Action == nil && len(cmd.Commands) > 0 {
		cmd.Action = func(_ context.Context, c *cli.Command) error {
			if arg := c.Args().First(); arg != "" {
				return fmt.Errorf("unknown command %q; see --help", arg)
			}
			return cli.ShowSubcommandHelp(c)
		}
	}
	for _, sub := range cmd.Commands {
		setUsageErrorHandler(sub)
	}
}

func (e Env) buildInfo() buildinfo.Info {
	if e.BuildInfo != nil {
		return *e.BuildInfo
	}
	return buildinfo.Current()
}

var devCommands = func(Env) []*cli.Command { return nil }

func wantArgs(cmd *cli.Command, n int) error {
	if cmd.NArg() != n {
		return fmt.Errorf("%s takes %s, not %d; see --help", cmd.FullName(), plural(n, "argument"), cmd.NArg())
	}
	return nil
}

func plural(n int, item string) string {
	if n == 1 {
		return "1 " + item
	}
	return fmt.Sprintf("%d %ss", n, item)
}

func (e Env) dir() string {
	if e.Dir != "" {
		return e.Dir
	}
	return "."
}

func root(env Env) (string, error) {
	if env.Root != "" {
		return env.Root, nil
	}
	return clusterdir.Root()
}

func refDir(env Env, cmd *cli.Command, s string) (clusterdir.Ref, string, error) {
	ref, err := clusterdir.ParseRef(s)
	if err != nil {
		return clusterdir.Ref{}, "", err
	}
	d, err := dirFlag(cmd)
	if err != nil {
		return clusterdir.Ref{}, "", err
	}
	if d != "" {
		return ref, d, nil
	}
	r, err := root(env)
	if err != nil {
		return clusterdir.Ref{}, "", err
	}
	return ref, ref.Dir(r), nil
}

func dirFlag(cmd *cli.Command) (string, error) {
	if cmd.IsSet("dir") {
		d := cmd.String("dir")
		if d == "" {
			return "", errors.New("-C is empty; give a cluster directory")
		}
		return filepath.Clean(d), nil
	}
	if v, ok := os.LookupEnv("MOOCTL_DIR"); ok {
		if v == "" {
			return "", errors.New("MOOCTL_DIR is set to nothing; unset it, or give a cluster directory")
		}
		return filepath.Clean(v), nil
	}
	return "", nil
}

func environmentOf(cmd *cli.Command) (string, error) {
	if cmd.NArg() > 0 && cmd.Args().First() == "" {
		return "", errors.New("the environment named is empty")
	}
	return cmd.Args().First(), nil
}

func notHere(err error, dir, command, environment, envHint string) error {
	missing, ok := err.(*fs.PathError)
	if !ok || !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	switch {
	case samePath(missing.Path, filepath.Join(dir, appfile.FileName)):
		return fmt.Errorf("there is no %s here; run mooctl %s in the app's directory", appfile.FileName, command)
	case environment != "" && samePath(missing.Path, filepath.Join(dir, appfile.EnvironmentFileName(environment))):
		if envHint != "" {
			return fmt.Errorf("there is no %s here (%s)", appfile.EnvironmentFileName(environment), envHint)
		}
		return fmt.Errorf("there is no %s here", appfile.EnvironmentFileName(environment))
	}
	return err
}

var errNoActiveCluster = errors.New("which cluster? pass -c <cluster ref>, or set an active cluster with mooctl cluster use <cluster ref>")

func clusterPath(env Env, cmd *cli.Command) (string, error) {
	if cmd.IsSet("server") {
		return "", errors.New("--server is not supported by this command; use -c <cluster ref> or -C <dir>")
	}
	d, err := dirFlag(cmd)
	if err != nil {
		return "", err
	}
	if d != "" {
		return d, nil
	}
	ref := cmd.String("cluster")
	if cmd.IsSet("cluster") && ref == "" {
		return "", errors.New("-c is empty; give a cluster ref")
	}
	if ref == "" {
		active, err := activeCluster(env)
		if err != nil {
			return "", err
		}
		if active == "" {
			return "", errNoActiveCluster
		}
		ref = active
	}
	_, dir, err := refDir(env, cmd, ref)
	return dir, err
}

func activeFile(env Env) (string, error) {
	r, err := root(env)
	if err != nil {
		return "", err
	}
	return filepath.Join(filepath.Dir(r), "active-cluster"), nil
}

func activeCluster(env Env) (string, error) {
	path, err := activeFile(env)
	if err != nil {
		return "", err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	ref := strings.TrimSpace(string(data))
	parsed, err := clusterdir.ParseRef(ref)
	if err != nil {
		return "", fmt.Errorf("%s: %w; set one with mooctl cluster use <cluster ref>", path, err)
	}
	return parsed.String(), nil
}

func setActiveCluster(env Env, ref clusterdir.Ref) error {
	path, err := activeFile(env)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	unlock, err := filelock.Lock(path + ".lock")
	if err != nil {
		return err
	}
	defer unlock()
	return clusterdir.WriteFile(path, []byte(ref.String()+"\n"))
}

func clearActiveCluster(env Env, ref clusterdir.Ref) (bool, error) {
	if active, err := activeCluster(env); err == nil && active != ref.String() {
		return false, nil
	}
	path, err := activeFile(env)
	if err != nil {
		return false, err
	}
	if _, err := os.Stat(filepath.Dir(path)); errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	unlock, err := filelock.Lock(path + ".lock")
	if err != nil {
		return false, err
	}
	defer unlock()
	active, err := activeCluster(env)
	if err != nil || active != ref.String() {
		return false, nil
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	return true, nil
}

func openCluster(env Env, cmd *cli.Command) (*clusterdir.Dir, error) {
	path, err := clusterPath(env, cmd)
	if err != nil {
		return nil, err
	}
	d, err := clusterdir.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("there is no cluster directory at %s; create one with mooctl cluster init, or get one with mooctl cluster clone", path)
	}
	return d, err
}

func updateFromRemote(ctx context.Context, dir string) error {
	return oplock.Sync(ctx, dir)
}

func openTerminal(env Env) (terminal.Terminal, func()) {
	if env.Terminal == nil {
		return nil, func() {}
	}
	t, closer := env.Terminal(env.Exit)
	if t == nil {
		return nil, func() {}
	}
	return t, func() { closer.Close() }
}

func keyOptions(env Env, cmd *cli.Command, t terminal.Terminal, cache *secretstore.KeyCache) secretstore.KeyOptions {
	opts := secretstore.KeyOptions{
		Home:      env.Home,
		ConfigDir: env.ConfigDir,
		CacheDir:  env.CacheDir,
		Terminal:  t,
		Out:       env.Stderr,
		Cache:     cache,
	}
	if cmd.IsSet("key") {
		opts.KeyFile = cmd.String("key")
		opts.KeyFileSet = true
		return opts
	}
	keyFile, hasFile := os.LookupEnv("MOOCTL_KEY_FILE")
	keyInline, hasInline := os.LookupEnv("MOOCTL_KEY")
	switch {
	case hasFile && hasInline:
		opts.KeyConflict = true
	case hasFile:
		opts.KeyFile = keyFile
		opts.KeyFileSet = true
	case hasInline:
		opts.KeyInline = keyInline
		opts.KeyInlineSet = true
	}
	return opts
}

func newReport(env Env) *tui.Report {
	if f, ok := env.Stderr.(*os.File); ok {
		return tui.New(f, tui.Detect(f, os.Getenv))
	}
	return tui.New(env.Stderr, tui.Options{})
}

func telling(r *tui.Report, label func(orchestrator.Step) string) (tell func(orchestrator.Progress), end func(err error)) {
	var mu sync.Mutex
	var running *tui.Step
	var on func(orchestrator.Progress)
	tell = func(p orchestrator.Progress) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case p.Item == "" && p.State == "":
			switch p.Outcome {
			case orchestrator.Done:
				if running != nil {
					running.Done()
					running, on = nil, nil
				}
			case orchestrator.Failed:
				if running != nil {
					running.Fail()
					running, on = nil, nil
				}
			default:
				if running != nil {
					if p.Step == orchestrator.RollingBack {
						running.Fail()
					} else {
						running.Done()
					}
				}
				running = r.Step(label(p.Step))
				on = tellingOn(running)
			}
		case running != nil:
			on(p)
		}
	}
	end = func(err error) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case running == nil:
		case err != nil:
			running.Fail()
		default:
			running.Done()
		}
		running = nil
	}
	return tell, end
}

func tellingOn(step *tui.Step) func(orchestrator.Progress) {
	var mu sync.Mutex
	items := map[string]*tui.Item{}
	return func(p orchestrator.Progress) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case p.Item == "" && p.State == "":
		case p.Item == "":
			step.State("%s", p.State)
		default:
			name := p.Item
			item := items[name]
			if item == nil {
				item = step.Item(name)
				items[name] = item
			}
			switch p.Outcome {
			case orchestrator.Done:
				item.Done("%s", p.State)
			case orchestrator.Failed:
				item.Fail("%s", p.State)
			default:
				item.State("%s", p.State)
			}
		}
	}
}
