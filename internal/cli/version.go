package cli

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/buildinfo"
)

func versionCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:  "version",
		Usage: "print build and version metadata",
		Flags: []cli.Flag{
			&cli.BoolFlag{
				Name:        "short",
				Usage:       "print only the bare version string",
				HideDefault: true,
			},
			&cli.BoolFlag{
				Name:        "json",
				Usage:       "print version metadata as JSON",
				HideDefault: true,
			},
		},
		Action: func(_ context.Context, cmd *cli.Command) error {
			return runVersionCommand(env, cmd)
		},
	}
}

func runVersionCommand(env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 0); err != nil {
		return err
	}
	short := cmd.Bool("short")
	asJSON := cmd.Bool("json")
	if short && asJSON {
		return errors.New("--short and --json cannot be used together; pick one")
	}
	info := env.buildInfo()
	switch {
	case short:
		_, err := fmt.Fprintln(env.Stdout, info.Short())
		return err
	case asJSON:
		return writeVersionJSON(env.Stdout, info)
	default:
		return writeVersion(env.Stdout, info)
	}
}

func writeVersion(w io.Writer, info buildinfo.Info) error {
	commit := cmp.Or(info.Commit, "unknown")
	if info.Dirty {
		commit += " (dirty)"
	}
	_, err := fmt.Fprintf(w,
		"version:  %s\nchannel:  %s\ncommit:   %s\ndate:     %s\ngo:       %s\nplatform: %s\n",
		cmp.Or(info.Version, buildinfo.ChannelDev),
		cmp.Or(info.Channel, buildinfo.ChannelDev),
		commit,
		cmp.Or(info.CommitTime, "unknown"),
		cmp.Or(info.GoVersion, "unknown"),
		cmp.Or(info.Platform, "unknown"),
	)
	return err
}

func writeVersionJSON(w io.Writer, info buildinfo.Info) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	return enc.Encode(info)
}
