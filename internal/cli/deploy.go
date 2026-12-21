package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/deploy"
)

func deployCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:      "deploy",
		Usage:     "build the app in the current directory, as its app.yaml says, and deploy it; with an environment, app.<environment>.yaml is merged onto it first",
		ArgsUsage: "[environment]",
		Flags: []cli.Flag{
			&cli.BoolFlag{Name: "remove", Usage: "remove the app in the current directory from its cluster instead"},
			&cli.StringFlag{Name: "secrets", Usage: "secret store for app secrets (<path> or cluster:<project>/<environment>/<app>) (env: MOOCTL_SECRETS)"},
			&cli.StringFlag{Name: "git", Usage: "deploy from a Git repository URL using an ephemeral in-cluster builder"},
			&cli.StringFlag{Name: "ref", Usage: "Git branch, tag, or commit to build (with --git)"},
			&cli.StringFlag{Name: "subpath", Usage: "subdirectory within the Git repository (with --git)"},
			&cli.StringFlag{Name: "build", Usage: "build mode with --git: appfile, dockerfile, or railpack", Value: "appfile"},
			&cli.StringFlag{Name: "dockerfile", Usage: "relative Dockerfile path when --build dockerfile"},
			&cli.StringFlag{Name: "git-token", Usage: "HTTPS access token for private Git repos (env: MOOCTL_GIT_TOKEN)"},
			&cli.StringFlag{Name: "git-user", Usage: "HTTPS username for private Git repos (with --git-token)"},
			&cli.StringFlag{Name: "git-ssh-key", Usage: "path to SSH private key file for private Git repos (with --git)"},
			&cli.StringFlag{Name: "git-known-hosts", Usage: "path to SSH known_hosts file for SSH Git repos (with --git)"},
			&cli.BoolFlag{Name: "no-cache", Usage: "disable persistent build cache volume for this in-cluster build"},
			&cli.StringFlag{Name: "project", Usage: "app project name (with --git and --build dockerfile|railpack)"},
			&cli.StringFlag{Name: "name", Usage: "app name (with --git and --build dockerfile|railpack)"},
			&cli.IntFlag{Name: "port", Usage: "container HTTP port (with --git and --build dockerfile|railpack)"},
			&cli.BoolFlag{Name: "default-host", Usage: "expose on the cluster default host (with --git and --build dockerfile|railpack)"},
			yesFlag(),
		},
		Action: func(ctx context.Context, cmd *cli.Command) error { return runDeploy(ctx, env, cmd) },
	}
}

func runDeploy(ctx context.Context, env Env, cmd *cli.Command) error {
	if cmd.IsSet("git") {
		if strings.TrimSpace(cmd.String("git")) == "" {
			return errors.New("--git repository URL cannot be empty")
		}
		if cmd.Bool("remove") {
			return errors.New("--git cannot be combined with --remove")
		}
		return runGitDeploy(ctx, env, cmd)
	}
	for _, gf := range []string{"ref", "subpath", "build", "dockerfile", "git-user", "git-token", "git-ssh-key", "git-known-hosts", "no-cache", "project", "name", "port", "default-host"} {
		if cmd.IsSet(gf) {
			return fmt.Errorf("--%s requires --git <repo-url>", gf)
		}
	}
	if cmd.Bool("remove") {
		if cmd.IsSet("secrets") {
			return errors.New("--secrets cannot be combined with --remove")
		}
		return removeApp(ctx, env, cmd)
	}
	return runServerDeploy(ctx, env, cmd)
}

func parseDeploySecretsOverride(cmd *cli.Command) (*deploy.SecretStoreTarget, error) {
	var raw string
	switch {
	case cmd.IsSet("secrets"):
		raw = cmd.String("secrets")
		if strings.TrimSpace(raw) == "" {
			return nil, errors.New("--secrets is empty; pass a secret store path or cluster:<project>/<environment>/<app>")
		}
	default:
		v, ok := os.LookupEnv("MOOCTL_SECRETS")
		if !ok {
			return nil, nil
		}
		if strings.TrimSpace(v) == "" {
			return nil, errors.New("MOOCTL_SECRETS is empty; set it to a secret store or unset it")
		}
		raw = v
	}
	t, err := deploy.ParseSecretStoreTarget(raw)
	if err != nil {
		return nil, err
	}
	if err := deploy.ValidateDeploySecretTarget(t); err != nil {
		return nil, err
	}
	return &t, nil
}
