package cli

import (
	"context"
	"errors"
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
			yesFlag(),
		},
		Action: func(ctx context.Context, cmd *cli.Command) error { return runDeploy(ctx, env, cmd) },
	}
}

func runDeploy(ctx context.Context, env Env, cmd *cli.Command) error {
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
