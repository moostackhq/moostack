package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func appCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:  "app",
		Usage: "export apps managed by Moostack server",
		Commands: []*cli.Command{
			{
				Name:      "export",
				Usage:     "export an app's canonical app.yaml from Moostack server",
				ArgsUsage: "<project>/<environment>/<app>",
				Flags: []cli.Flag{
					&cli.StringFlag{
						Name:    "output",
						Aliases: []string{"o"},
						Usage:   "write the exported app.yaml to a file instead of stdout",
					},
				},
				Action: func(ctx context.Context, cmd *cli.Command) error {
					return runAppExport(ctx, env, cmd)
				},
			},
		},
	}
}

func parseAppRefArg(raw string) (model.AppRef, error) {
	parts := strings.Split(strings.TrimSpace(raw), "/")
	if len(parts) != 3 {
		return model.AppRef{}, fmt.Errorf("invalid app %q: expected <project>/<environment>/<app>", raw)
	}
	ref := model.AppRef{
		Project:     parts[0],
		Environment: parts[1],
		Name:        parts[2],
	}
	if err := model.CheckName(ref.Project); err != nil {
		return model.AppRef{}, fmt.Errorf("project %w", err)
	}
	if err := model.CheckName(ref.Environment); err != nil {
		return model.AppRef{}, fmt.Errorf("environment %w", err)
	}
	if err := model.CheckName(ref.Name); err != nil {
		return model.AppRef{}, fmt.Errorf("app %w", err)
	}
	return ref, nil
}

func runAppExport(ctx context.Context, env Env, cmd *cli.Command) error {
	if cmd.NArg() != 1 {
		return wantArgs(cmd, 1)
	}
	ref, err := parseAppRefArg(cmd.Args().First())
	if err != nil {
		return err
	}
	outputPath := cmd.String("output")
	if cmd.IsSet("output") && strings.TrimSpace(outputPath) == "" {
		return errors.New("--output is empty; give a file path")
	}

	target, err := resolveAppTarget(ctx, env, cmd, false)
	if err != nil {
		return err
	}
	client, cleanup, err := target.connect(ctx, env, false)
	if err != nil {
		return err
	}
	defer cleanup()

	data, err := client.ExportApp(ctx, ref)
	if err != nil {
		switch {
		case errors.Is(err, orchestrator.ErrNoApp):
			return fmt.Errorf("there is no app %s on %s", ref.String(), target.label)
		case target.direct && isUnauthenticatedAPIError(err):
			return directAuthError(target.label, err)
		default:
			return err
		}
	}

	if outputPath != "" {
		dest := outputPath
		if !filepath.IsAbs(dest) {
			dest = filepath.Join(env.dir(), dest)
		}
		if err := writeFileAtomic(dest, data, 0o644); err != nil {
			return fmt.Errorf("writing %s: %w", outputPath, err)
		}
		return nil
	}
	_, err = env.Stdout.Write(data)
	return err
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".app-export-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpName) }
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		cleanup()
		return err
	}
	return nil
}
