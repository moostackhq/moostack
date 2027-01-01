package cli

import (
	"context"

	"github.com/urfave/cli/v3"
)

func removeApp(ctx context.Context, env Env, cmd *cli.Command) error {
	return runServerRemove(ctx, env, cmd)
}
