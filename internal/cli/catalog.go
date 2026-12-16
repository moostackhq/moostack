package cli

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/catalog"
	"github.com/moostackhq/moostack/internal/interrupt"
)

func catalogCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:   "catalog",
		Usage:  "inspect or update the signed component catalog",
		Hidden: true,
		Flags: []cli.Flag{
			&cli.BoolFlag{
				Name:        "json",
				Usage:       "print active catalog summary as JSON",
				HideDefault: true,
			},
		},
		Action: func(_ context.Context, cmd *cli.Command) error {
			if arg := cmd.Args().First(); arg != "" {
				return fmt.Errorf("unknown command %q; see --help", arg)
			}
			return runCatalogShow(env, cmd)
		},
		Commands: []*cli.Command{
			{
				Name:  "show",
				Usage: "print the active component catalog and compatible versions",
				Action: func(_ context.Context, cmd *cli.Command) error {
					if err := wantArgs(cmd, 0); err != nil {
						return err
					}
					return runCatalogShow(env, cmd)
				},
			},
			{
				Name:  "update",
				Usage: "fetch, verify, and cache the latest signed component catalog (env: MOOCTL_CATALOG_URL)",
				Action: func(ctx context.Context, cmd *cli.Command) error {
					if cmd.Bool("json") {
						return errors.New("--json cannot be used with catalog update")
					}
					if err := wantArgs(cmd, 0); err != nil {
						return err
					}
					return runCatalogUpdate(ctx, env)
				},
			},
		},
	}
}

func loadActiveCatalog(env Env) (catalog.Loaded, error) {
	return catalog.Load(catalog.LoadOptions{
		CacheDir:    env.CacheDir,
		TrustedKeys: env.CatalogKeys,
	})
}

type catalogShowJSON struct {
	Source      catalog.Source             `json:"source"`
	Serial      int64                      `json:"serial"`
	PublishedAt string                     `json:"published_at"`
	KeyID       string                     `json:"key_id,omitempty"`
	Components  []catalog.ComponentSummary `json:"components"`
}

func runCatalogShow(env Env, cmd *cli.Command) error {
	loaded, err := loadActiveCatalog(env)
	if err != nil {
		return err
	}
	summaries := loaded.Catalog.ComponentSummaries(env.buildInfo().Version)
	if cmd.Bool("json") {
		payload := catalogShowJSON{
			Source:      loaded.Source,
			Serial:      loaded.Catalog.Serial,
			PublishedAt: loaded.Catalog.PublishedAt,
			KeyID:       loaded.KeyID,
			Components:  summaries,
		}
		enc := json.NewEncoder(env.Stdout)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", "  ")
		return enc.Encode(payload)
	}
	return writeCatalogShow(env.Stdout, loaded, summaries)
}

func writeCatalogShow(w io.Writer, loaded catalog.Loaded, summaries []catalog.ComponentSummary) error {
	if _, err := fmt.Fprintf(w, "source:     %s\nserial:     %d\npublished:  %s\n",
		loaded.Source, loaded.Catalog.Serial, loaded.Catalog.PublishedAt); err != nil {
		return err
	}
	if loaded.KeyID != "" {
		if _, err := fmt.Fprintf(w, "key_id:     %s\n", loaded.KeyID); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintln(w, "\ncomponents:"); err != nil {
		return err
	}
	nameWidth := 0
	for _, s := range summaries {
		if len(s.Name) > nameWidth {
			nameWidth = len(s.Name)
		}
	}
	hasIncompat := false
	for _, s := range summaries {
		if len(s.IncompatibleVersions) > 0 {
			hasIncompat = true
		}
		versions := "none"
		if len(s.CompatibleVersions) > 0 {
			versions = strings.Join(s.CompatibleVersions, ", ")
		}
		var detail string
		if s.Default != "" {
			def := s.Default
			if s.DefaultCompatible != nil && !*s.DefaultCompatible {
				def += " (upgrade mooctl)"
			}
			detail = fmt.Sprintf("default: %-14s versions: %s", def, versions)
		} else {
			detail = fmt.Sprintf("versions: %s", versions)
		}
		if _, err := fmt.Fprintf(w, "  %-*s  %s\n", nameWidth, s.Name, detail); err != nil {
			return err
		}
	}
	if hasIncompat {
		if _, err := fmt.Fprintln(w, "\nNote: some newer catalog versions require a newer mooctl; upgrade mooctl to use them."); err != nil {
			return err
		}
	}
	return nil
}

func runCatalogUpdate(ctx context.Context, env Env) error {
	if env.CatalogURLSet && env.CatalogURL == "" {
		return errors.New("MOOCTL_CATALOG_URL is set to nothing; unset it, or give a catalog URL")
	}
	if _, err := catalog.ValidateBaseURL(cmp.Or(env.CatalogURL, catalog.DefaultCatalogURL)); err != nil {
		return err
	}
	if _, err := catalog.CacheDir(env.CacheDir); err != nil {
		return err
	}
	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()

	step := r.Step("Updating component catalog")
	res, err := catalog.Update(ctx, catalog.UpdateOptions{
		BaseURL:     env.CatalogURL,
		CacheDir:    env.CacheDir,
		TrustedKeys: env.CatalogKeys,
	})
	if err != nil {
		if ctx.Err() != nil {
			step.Interrupt()
			return context.Cause(ctx)
		}
		step.Fail()
		return err
	}
	step.Done()

	if !res.Updated {
		_, err := fmt.Fprintf(env.Stdout, "Component catalog is already up to date (serial %d, published %s).\n",
			res.Catalog.Serial, res.Catalog.PublishedAt)
		return err
	}
	if _, err := fmt.Fprintf(env.Stdout, "Updated component catalog to serial %d (published %s).\n",
		res.Catalog.Serial, res.Catalog.PublishedAt); err != nil {
		return err
	}
	if len(res.Changes) == 0 {
		_, err := fmt.Fprintln(env.Stdout, "No component version changes.")
		return err
	}
	if _, err := fmt.Fprintln(env.Stdout, "Changes:"); err != nil {
		return err
	}
	for _, ch := range res.Changes {
		if _, err := fmt.Fprintf(env.Stdout, "  %s: %s\n", ch.Component, ch.Detail); err != nil {
			return err
		}
	}
	return nil
}
