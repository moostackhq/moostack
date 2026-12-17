package cli

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/terminal"
	"github.com/moostackhq/moostack/internal/tui"
)

func kebabName(s string) string {
	return strings.ReplaceAll(s, "_", "-")
}

func credPromptLabel(c model.StorageCredentialSpec) string {
	return cmp.Or(c.Prompt, c.Name)
}

func optionFlagUsage(opt model.StorageOptionSpec) string {
	var parts []string
	if opt.Description != "" {
		parts = append(parts, opt.Description)
	}
	var meta []string
	switch opt.Kind {
	case model.StorageOptionEnum:
		if len(opt.Allowed) > 0 {
			meta = append(meta, strings.Join(opt.Allowed, "|"))
		}
	case model.StorageOptionURL:
		meta = append(meta, "https:// URL")
	case model.StorageOptionPEM:
		meta = append(meta, "PEM file path")
	}
	if opt.Required {
		meta = append(meta, "required")
	}
	if opt.Default != "" {
		meta = append(meta, "default: "+opt.Default)
	}
	if opt.RequiresOption != "" {
		meta = append(meta, "requires --"+kebabName(opt.RequiresOption))
	}
	if len(parts) == 0 && len(meta) == 0 {
		return opt.Name
	}
	if len(parts) == 0 {
		return strings.Join(meta, ", ")
	}
	if len(meta) == 0 {
		return parts[0]
	}
	return fmt.Sprintf("%s (%s)", parts[0], strings.Join(meta, ", "))
}

func storageProviderSpecsForEnv(env Env, orch orchestrator.Orchestrator) []model.StorageProviderSpec {
	if orch != nil {
		return orch.Capabilities().StorageProviders
	}
	return orchestratorForCheck(env).Capabilities().StorageProviders
}

func storageProviderSpecIndex(specs []model.StorageProviderSpec) map[string]model.StorageProviderSpec {
	byName := make(map[string]model.StorageProviderSpec, len(specs))
	for _, sp := range specs {
		byName[sp.Name] = sp
	}
	return byName
}

func isBuiltInStorageProvider(name string, specByName map[string]model.StorageProviderSpec) bool {
	if name == "" || name == "local" {
		return true
	}
	sp, ok := specByName[name]
	return ok && sp.BuiltIn
}

func nonBuiltInStorageProviders(specs []model.StorageProviderSpec) []model.StorageProviderSpec {
	var out []model.StorageProviderSpec
	for _, sp := range specs {
		if !sp.BuiltIn && sp.Name != "" {
			out = append(out, sp)
		}
	}
	slices.SortFunc(out, func(a, b model.StorageProviderSpec) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return out
}

func storageCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:  "storage",
		Usage: "list or manage cluster storage backends",
		Action: func(ctx context.Context, cmd *cli.Command) error {
			return clusterStorageList(env, cmd)
		},
		Commands: []*cli.Command{
			{
				Name:  "list",
				Usage: "list configured cluster storage backends",
				Action: func(ctx context.Context, cmd *cli.Command) error {
					return clusterStorageList(env, cmd)
				},
			},
			{
				Name:  "providers",
				Usage: "list storage providers supported by the cluster engine",
				Action: func(ctx context.Context, cmd *cli.Command) error {
					return clusterStorageProviders(env, cmd)
				},
			},
			{
				Name:            "set",
				Usage:           "configure or update a cluster storage provider or backend",
				ArgsUsage:       "<provider>",
				SkipFlagParsing: true,
				HideHelp:        true,
				HideHelpCommand: true,
				Action: func(ctx context.Context, cmd *cli.Command) error {
					dispatch := storageSetDispatchCommand(env, cmd)
					dispatchCtx, cancel := context.WithCancelCause(context.Background())
					stop := context.AfterFunc(ctx, func() {
						cancel(context.Cause(ctx))
					})
					defer func() {
						stop()
						cancel(nil)
					}()
					return dispatch.Run(dispatchCtx, append([]string{cmd.FullName()}, cmd.Args().Slice()...))
				},
			},
			{
				Name:      "default",
				Usage:     "set the default cluster storage backend",
				ArgsUsage: "<backend>",
				Flags: []cli.Flag{
					yesFlag(),
				},
				Action: func(ctx context.Context, cmd *cli.Command) error {
					return clusterStorageDefault(ctx, env, cmd)
				},
			},
			{
				Name:      "remove",
				Usage:     "remove a cluster storage backend or provider",
				ArgsUsage: "<name>",
				Flags: []cli.Flag{
					&cli.BoolFlag{Name: "provider", Usage: "remove the entire storage provider and all of its backends"},
					yesFlag(),
				},
				Action: func(ctx context.Context, cmd *cli.Command) error {
					return clusterStorageRemove(ctx, env, cmd)
				},
			},
		},
	}
}

func storageSetDispatchCommand(env Env, parentCmd *cli.Command) *cli.Command {
	specs := nonBuiltInStorageProviders(orchestratorForCheck(env).Capabilities().StorageProviders)
	setSubcmds := make([]*cli.Command, 0, len(specs))
	provNames := make([]string, 0, len(specs))
	for _, sp := range specs {
		provNames = append(provNames, sp.Name)
		setSubcmds = append(setSubcmds, storageSetProviderCommand(env, parentCmd, sp))
	}
	name := "mooctl cluster storage set"
	if parentCmd != nil && parentCmd.FullName() != "" {
		name = parentCmd.FullName()
	}
	dispatch := &cli.Command{
		Name:            name,
		Usage:           "configure or update a cluster storage provider or backend",
		ArgsUsage:       "<provider>",
		HideVersion:     true,
		Writer:          env.Stdout,
		ErrWriter:       env.Stderr,
		SkipFlagParsing: true,
		Commands:        setSubcmds,
		Action: func(ctx context.Context, cmd *cli.Command) error {
			if cmd.NArg() == 0 {
				if len(provNames) > 0 {
					return fmt.Errorf("%s needs a storage provider (supported: %s); see --help", name, strings.Join(provNames, ", "))
				}
				return fmt.Errorf("%s needs a storage provider; this cluster engine supports no configurable storage providers", name)
			}
			first := cmd.Args().First()
			if first == "-h" || first == "--help" {
				return cli.ShowSubcommandHelp(cmd)
			}
			if strings.HasPrefix(first, "-") {
				return fmt.Errorf("flag provided but not defined: %s", first)
			}
			if first == "local" {
				return errors.New("the local storage backend is always enabled and needs no configuration")
			}
			if len(provNames) > 0 {
				return fmt.Errorf("storage provider %q isn't supported (supported: %s); run mooctl cluster storage providers", first, strings.Join(provNames, ", "))
			}
			return fmt.Errorf("storage provider %q isn't supported; run mooctl cluster storage providers", first)
		},
	}
	setUsageErrorHandler(dispatch)
	return dispatch
}

func storageSetProviderCommand(env Env, parentCmd *cli.Command, sp model.StorageProviderSpec) *cli.Command {
	seenFlags := map[string]bool{
		"backend": true,
		"default": true,
		"yes":     true,
		"y":       true,
	}
	var flags []cli.Flag
	addOptFlag := func(opt model.StorageOptionSpec) {
		name := kebabName(opt.Name)
		if name == "" || seenFlags[name] {
			return
		}
		seenFlags[name] = true
		flags = append(flags, &cli.StringFlag{
			Name:  name,
			Usage: optionFlagUsage(opt),
		})
	}
	for _, opt := range sp.ProviderOptions {
		addOptFlag(opt)
	}
	for _, opt := range sp.BackendOptions {
		addOptFlag(opt)
	}
	for _, cred := range sp.Credentials {
		k := kebabName(cred.Name)
		secFlag := k + "-secret"
		stdinFlag := k + "-stdin"
		if !seenFlags[secFlag] {
			seenFlags[secFlag] = true
			flags = append(flags, &cli.StringFlag{
				Name:  secFlag,
				Usage: fmt.Sprintf("secret key name in secrets/cluster.enc.yaml (default: %s)", cred.DefaultSecretKey),
			})
		}
		if !seenFlags[stdinFlag] {
			seenFlags[stdinFlag] = true
			flags = append(flags, &cli.BoolFlag{
				Name:  stdinFlag,
				Usage: fmt.Sprintf("read %s from stdin", credPromptLabel(cred)),
			})
		}
	}
	flags = append(flags,
		&cli.StringFlag{Name: "backend", Usage: fmt.Sprintf("named storage backend under %s", sp.Name)},
		&cli.BoolFlag{Name: "default", Usage: "make the configured storage backend the cluster default"},
		yesFlag(),
	)
	specCopy := sp.Clone()
	return &cli.Command{
		Name:  sp.Name,
		Usage: fmt.Sprintf("configure or update the %s storage provider", sp.Name),
		Flags: flags,
		Action: func(ctx context.Context, cmd *cli.Command) error {
			rootCmd := parentCmd
			if rootCmd == nil {
				rootCmd = cmd
			}
			return clusterStorageSetProvider(ctx, env, rootCmd, cmd, specCopy)
		},
	}
}

func storageProviderSpecByName(specs []model.StorageProviderSpec, name string) (model.StorageProviderSpec, bool) {
	for _, sp := range specs {
		if sp.Name == name {
			return sp, true
		}
	}
	return model.StorageProviderSpec{}, false
}

func rawProviderOptions(p clusterdir.StorageProviderConfig, sp model.StorageProviderSpec) map[string]string {
	if len(sp.ProviderOptions) == 0 {
		return nil
	}
	var out map[string]string
	for _, opt := range sp.ProviderOptions {
		if v := p.Values[opt.Name]; v != "" {
			if out == nil {
				out = map[string]string{}
			}
			out[opt.Name] = v
		}
	}
	return out
}

func rawBackendOptions(p clusterdir.StorageProviderConfig, backend string, sp model.StorageProviderSpec) map[string]string {
	var src map[string]string
	if len(p.Backends) > 0 {
		src = p.Backends[backend]
	} else {
		src = p.Values
	}
	if len(src) == 0 {
		return nil
	}
	if len(sp.BackendOptions) == 0 {
		if len(p.Backends) > 0 {
			return maps.Clone(src)
		}
		return nil
	}
	var out map[string]string
	for _, opt := range sp.BackendOptions {
		if v := src[opt.Name]; v != "" {
			if out == nil {
				out = map[string]string{}
			}
			out[opt.Name] = v
		}
	}
	return out
}

func nonEmptyMap(in map[string]string) map[string]string {
	var out map[string]string
	for k, v := range in {
		if v == "" {
			continue
		}
		if out == nil {
			out = map[string]string{}
		}
		out[k] = v
	}
	return out
}

func volumeCapabilitiesForBackend(storage clusterdir.Storage, specs []model.StorageProviderSpec, backend string) (model.VolumeCapabilities, bool) {
	provName, ok := storage.BackendProvider(backend)
	if !ok {
		if sp, found := storageProviderSpecByName(specs, backend); found {
			return sp.VolumeCapabilitiesFor(nil), true
		}
		return model.VolumeCapabilities{}, false
	}
	sp, found := storageProviderSpecByName(specs, provName)
	if !found {
		return model.VolumeCapabilities{}, false
	}
	if sp.BuiltIn {
		return sp.VolumeCapabilitiesFor(nil), true
	}
	p := storage.Providers[provName]
	return sp.VolumeCapabilitiesFor(rawBackendOptions(p, backend, sp)), true
}

func defaultVolumeSizeFunc(storage clusterdir.Storage, specs []model.StorageProviderSpec) func(backend string) string {
	return func(backend string) string {
		if caps, ok := volumeCapabilitiesForBackend(storage, specs, backend); ok {
			return caps.Bounds.DefaultSize
		}
		return ""
	}
}

func volumeResizeModeFunc(storage clusterdir.Storage, specs []model.StorageProviderSpec) func(backend string) model.ResizeMode {
	return func(backend string) model.ResizeMode {
		if caps, ok := volumeCapabilitiesForBackend(storage, specs, backend); ok {
			return caps.Resize
		}
		return model.ResizeNone
	}
}

func checkDeclaredVolumeBackends(storage clusterdir.Storage, specs []model.StorageProviderSpec, volumes []model.VolumeSpec) error {
	if len(volumes) == 0 {
		return nil
	}
	enabled := storage.EnabledBackends()
	for _, vs := range volumes {
		backend := cmp.Or(vs.Storage, "local")
		if _, ok := storage.BackendProvider(backend); ok {
			continue
		}
		if sp, isProv := storageProviderSpecByName(specs, backend); isProv && !sp.BuiltIn {
			return appfile.FormatError(&model.ValidationError{
				Field:   model.FieldVolumeStorage,
				Target:  vs.Name,
				Message: fmt.Sprintf("storage backend %q is not enabled on this cluster (enabled: %s); enable it with mooctl cluster storage set %s", backend, strings.Join(enabled, ", "), backend),
			})
		}
		return appfile.FormatError(&model.ValidationError{
			Field:   model.FieldVolumeStorage,
			Target:  vs.Name,
			Message: fmt.Sprintf("storage backend %q is not configured on this cluster (enabled: %s)", backend, strings.Join(enabled, ", ")),
		})
	}
	return nil
}

func singleSecretRef(raw string) (string, bool) {
	if raw == "" {
		return "", false
	}
	tpl, err := clusterdir.ParseTemplate(raw)
	if err != nil {
		return "", false
	}
	return tpl.IsSingleSecretRef()
}

func isPEMOptionValue(opt *model.StorageOptionSpec, val string) bool {
	if opt != nil && opt.Kind == model.StorageOptionPEM {
		return true
	}
	return strings.Contains(val, "-----BEGIN ")
}

func formatOptionDisplay(opt *model.StorageOptionSpec, key, val string) string {
	if isPEMOptionValue(opt, val) {
		return tui.Clean(key) + "=configured"
	}
	return tui.Clean(key) + "=" + tui.Clean(val)
}

func clusterStorageList(env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 0); err != nil {
		return err
	}
	d, err := openCluster(env, cmd)
	if err != nil {
		return err
	}
	specs := orchestratorForCheck(env).Capabilities().StorageProviders
	def := d.Cluster.Storage.EffectiveDefault()
	localLine := "local"
	if def == "local" {
		localLine += " (default)"
	}
	fmt.Fprintln(env.Stdout, localLine)

	for _, bn := range d.Cluster.Storage.EnabledBackends() {
		if bn == "local" {
			continue
		}
		provName, ok := d.Cluster.Storage.BackendProvider(bn)
		if !ok {
			continue
		}
		pCfg := d.Cluster.Storage.Providers[provName]
		sp, hasSpec := storageProviderSpecByName(specs, provName)

		name := tui.Clean(bn)
		if def == bn {
			name += " (default)"
		}
		parts := []string{name}
		if bn != provName {
			parts = append(parts, "provider="+tui.Clean(provName))
		}

		if hasSpec {
			effBack := sp.EffectiveBackendOptions(rawBackendOptions(pCfg, bn, sp))
			for _, opt := range sp.BackendOptions {
				v := effBack[opt.Name]
				if v != "" && v != opt.Default {
					o := opt
					parts = append(parts, formatOptionDisplay(&o, opt.Name, v))
				}
			}
			for _, cred := range sp.Credentials {
				if ref := pCfg.Values[cred.Name]; ref != "" {
					parts = append(parts, tui.Clean(cred.Name)+"="+tui.Clean(ref))
				}
			}
			effProv := sp.EffectiveProviderOptions(rawProviderOptions(pCfg, sp))
			for _, opt := range sp.ProviderOptions {
				v := effProv[opt.Name]
				if v != "" && v != opt.Default {
					o := opt
					parts = append(parts, formatOptionDisplay(&o, opt.Name, v))
				}
			}
		} else {
			if len(pCfg.Backends) > 0 {
				bOpts := pCfg.Backends[bn]
				for _, k := range slices.Sorted(maps.Keys(bOpts)) {
					parts = append(parts, formatOptionDisplay(nil, k, bOpts[k]))
				}
			}
			for _, k := range slices.Sorted(maps.Keys(pCfg.Values)) {
				parts = append(parts, formatOptionDisplay(nil, k, pCfg.Values[k]))
			}
		}
		fmt.Fprintln(env.Stdout, strings.Join(parts, "  "))
	}
	return nil
}

func clusterStorageProviders(env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 0); err != nil {
		return err
	}
	specs := nonBuiltInStorageProviders(orchestratorForCheck(env).Capabilities().StorageProviders)
	if len(specs) == 0 {
		fmt.Fprintln(env.Stdout, "No configurable storage providers supported by this cluster engine.")
		return nil
	}
	for i, sp := range specs {
		if i > 0 {
			fmt.Fprintln(env.Stdout)
		}
		fmt.Fprintln(env.Stdout, tui.Clean(sp.Name))
		if len(sp.Credentials) > 0 {
			fmt.Fprintln(env.Stdout, "  Credentials:")
			for _, cred := range sp.Credentials {
				req := "optional"
				if cred.Required {
					req = "required"
				}
				fmt.Fprintf(env.Stdout, "    %s (%s, default secret: %s)\n",
					tui.Clean(cred.Name), req, tui.Clean(cred.DefaultSecretKey))
			}
		}
		if len(sp.ProviderOptions) > 0 {
			fmt.Fprintln(env.Stdout, "  Provider options:")
			for _, opt := range sp.ProviderOptions {
				fmt.Fprintf(env.Stdout, "    --%s: %s\n", tui.Clean(kebabName(opt.Name)), tui.Clean(optionFlagUsage(opt)))
			}
		}
		if len(sp.BackendOptions) > 0 {
			fmt.Fprintln(env.Stdout, "  Backend options:")
			for _, opt := range sp.BackendOptions {
				fmt.Fprintf(env.Stdout, "    --%s: %s\n", tui.Clean(kebabName(opt.Name)), tui.Clean(optionFlagUsage(opt)))
			}
		}
	}
	return nil
}

func clusterSecretStorePath(d *clusterdir.Dir) (resolvedStore, bool, error) {
	target := storeTarget{kind: storeCluster, raw: "cluster"}
	rel, exists, err := resolveClusterStoreRel(d.Path, target, false)
	if err != nil {
		return resolvedStore{}, false, err
	}
	return resolvedStore{
		target:     target,
		path:       filepath.Join(d.Path, rel),
		relPath:    filepath.ToSlash(rel),
		clusterDir: d.Path,
		clusterRef: d.Cluster.Ref,
		label:      fmt.Sprintf("cluster %s: %s", d.Cluster.Ref, filepath.ToSlash(rel)),
	}, exists, nil
}

func checkStorageCapabilities(orch orchestrator.Orchestrator, storage clusterdir.Storage) error {
	if orch == nil {
		return nil
	}
	specs := orch.Capabilities().StorageProviders
	supported := make([]string, 0, len(specs))
	for _, sp := range specs {
		supported = append(supported, sp.Name)
	}
	for _, prov := range slices.Sorted(maps.Keys(storage.Providers)) {
		if !slices.Contains(supported, prov) {
			return fmt.Errorf("storage provider %q isn't supported by this cluster engine", prov)
		}
	}
	if def := storage.EffectiveDefault(); def != "local" {
		prov, ok := storage.BackendProvider(def)
		if !ok || !slices.Contains(supported, prov) {
			return fmt.Errorf("storage backend %q isn't supported by this cluster engine", def)
		}
	}
	return clusterdir.ValidateStorage(storage, specs)
}

func checkResolvedStorageVersions(storage clusterdir.Storage, storageVersions map[string]string, specs []model.StorageProviderSpec) error {
	specByName := storageProviderSpecIndex(specs)
	for _, prov := range slices.Sorted(maps.Keys(storage.Providers)) {
		sp, ok := specByName[prov]
		if !ok || !sp.Versioned {
			continue
		}
		if storageVersions[prov] == "" {
			return fmt.Errorf("storage provider %s requires a version, but none is set in cluster.yaml, cluster.state.yaml, or defaults.yaml; set storage.providers.%s.version in cluster.yaml", prov, prov)
		}
	}
	return nil
}

func buildDesiredStorageConfig(
	d *clusterdir.Dir,
	storage clusterdir.Storage,
	storageVersions map[string]string,
	specs []model.StorageProviderSpec,
	store *secretstore.Store,
	storeRel string,
	overrideCreds map[string]map[string]string,
) (model.StorageConfig, error) {
	cfg := model.StorageConfig{
		Default: storage.EffectiveDefault(),
		Providers: []model.StorageProvider{
			{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
		},
	}
	for _, provName := range slices.Sorted(maps.Keys(storage.Providers)) {
		pCfg := storage.Providers[provName]
		sp, ok := storageProviderSpecByName(specs, provName)
		if !ok || sp.BuiltIn {
			return model.StorageConfig{}, fmt.Errorf("storage provider %q isn't supported by this cluster engine", provName)
		}
		var creds map[string]string
		if pre, hasPre := overrideCreds[provName]; hasPre {
			creds = maps.Clone(pre)
		} else if len(sp.Credentials) > 0 {
			creds = make(map[string]string, len(sp.Credentials))
			for _, cred := range sp.Credentials {
				rawRef := pCfg.Values[cred.Name]
				if rawRef == "" {
					if cred.Required {
						return model.StorageConfig{}, fmt.Errorf("storage: providers: %s: %s: required (${secrets.<NAME>})", provName, cred.Name)
					}
					continue
				}
				secretKey, ok := singleSecretRef(rawRef)
				if !ok {
					return model.StorageConfig{}, fmt.Errorf("storage: providers: %s: %s: must be a ${secrets.<NAME>} reference", provName, cred.Name)
				}
				if store == nil {
					return model.StorageConfig{}, fmt.Errorf(
						"cluster.yaml references ${secrets.%s}, but %s does not exist; create it with mooctl -c %s secret init cluster",
						secretKey, storeRel, d.Cluster.Ref,
					)
				}
				sec, err := store.Get(secretKey)
				if err != nil {
					if errors.Is(err, secretstore.ErrNotFound) {
						return model.StorageConfig{}, fmt.Errorf(
							"secret %q not found in %s; set it with mooctl -c %s secret set cluster %s",
							secretKey, storeRel, d.Cluster.Ref, secretKey,
						)
					}
					return model.StorageConfig{}, err
				}
				if sec.Value == "" {
					return model.StorageConfig{}, fmt.Errorf("secret %q in %s is empty", secretKey, storeRel)
				}
				creds[cred.Name] = sec.Value
			}
			if len(creds) == 0 {
				creds = nil
			}
		}

		pOpts := nonEmptyMap(sp.EffectiveProviderOptions(rawProviderOptions(pCfg, sp)))
		bNames := pCfg.BackendNames(provName)
		backends := make([]model.StorageBackend, 0, len(bNames))
		for _, bn := range bNames {
			bOpts := nonEmptyMap(sp.EffectiveBackendOptions(rawBackendOptions(pCfg, bn, sp)))
			backends = append(backends, model.StorageBackend{
				Name:    bn,
				Options: bOpts,
			})
		}

		if sp.Versioned && storageVersions[provName] == "" {
			return model.StorageConfig{}, fmt.Errorf("storage provider %s requires a version, but none is set in cluster.yaml, cluster.state.yaml, or defaults.yaml; set storage.providers.%s.version in cluster.yaml", provName, provName)
		}
		cfg.Providers = append(cfg.Providers, model.StorageProvider{
			Name:        provName,
			Version:     storageVersions[provName],
			Options:     pOpts,
			SecretHash:  model.StorageSecretHash(creds),
			Credentials: creds,
			Backends:    backends,
		})
	}
	return cfg, nil
}

func resolveClusterStorageSecrets(
	env Env,
	cmd *cli.Command,
	d *clusterdir.Dir,
	storage clusterdir.Storage,
	storageVersions map[string]string,
	specs []model.StorageProviderSpec,
) (cfg model.StorageConfig, secretRel, secretPath string, rawBefore []byte, hadFile bool, err error) {
	if len(storage.Providers) == 0 {
		return model.StorageConfig{
			Default: storage.EffectiveDefault(),
			Providers: []model.StorageProvider{
				{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
			},
		}, "", "", nil, false, nil
	}

	secretNames := storage.SecretNames()
	var store *secretstore.Store
	if len(secretNames) > 0 {
		resolved, exists, err := clusterSecretStorePath(d)
		if err != nil {
			return model.StorageConfig{}, "", "", nil, false, err
		}
		secretRel = resolved.relPath
		secretPath = resolved.path
		if !exists {
			return model.StorageConfig{}, "", "", nil, false, fmt.Errorf(
				"cluster.yaml references ${secrets.%s}, but %s does not exist; create it with mooctl -c %s secret init cluster",
				secretNames[0], resolved.relPath, d.Cluster.Ref,
			)
		}
		rawBefore, err = os.ReadFile(resolved.path)
		if err != nil {
			return model.StorageConfig{}, "", "", nil, false, err
		}
		hadFile = true
		t, closeTerm := openTerminal(env)
		defer closeTerm()
		opts := keyOptions(env, cmd, t, secretstore.NewKeyCache())
		store, err = secretstore.Unlock(resolved.path, opts)
		if err != nil {
			return model.StorageConfig{}, "", "", nil, false, fmt.Errorf("unlocking %s: %w", resolved.relPath, err)
		}
	}

	cfg, err = buildDesiredStorageConfig(d, storage, storageVersions, specs, store, secretRel, nil)
	if err != nil {
		return model.StorageConfig{}, "", "", nil, false, err
	}
	return cfg, secretRel, secretPath, rawBefore, hadFile, nil
}

func findStorageState(storage []model.StorageProviderState, name string) (model.StorageProviderState, bool) {
	for _, s := range storage {
		if s.Name == name {
			return s, true
		}
	}
	return model.StorageProviderState{}, false
}

func findStorageBackendState(p model.StorageProviderState, backend string) (model.StorageBackendState, bool) {
	for _, b := range p.Backends {
		if b.Name == backend {
			return b, true
		}
	}
	return model.StorageBackendState{}, false
}

func providerInUseRefs(p model.StorageProviderState) []string {
	seen := map[string]struct{}{}
	var out []string
	add := func(list []string) {
		for _, item := range list {
			if item == "" {
				continue
			}
			if _, ok := seen[item]; ok {
				continue
			}
			seen[item] = struct{}{}
			out = append(out, item)
		}
	}
	add(p.InUseBy)
	for _, b := range p.Backends {
		add(b.InUseBy)
	}
	slices.Sort(out)
	return out
}

func formatOptionsList(opts map[string]string, specs []model.StorageOptionSpec, includeDefaults bool) []string {
	var parts []string
	seen := map[string]bool{}
	for _, opt := range specs {
		seen[opt.Name] = true
		v := opts[opt.Name]
		if v == "" {
			continue
		}
		if !includeDefaults && v == opt.Default {
			continue
		}
		o := opt
		parts = append(parts, formatOptionDisplay(&o, opt.Name, v))
	}
	for _, k := range slices.Sorted(maps.Keys(opts)) {
		if seen[k] || opts[k] == "" {
			continue
		}
		parts = append(parts, formatOptionDisplay(nil, k, opts[k]))
	}
	return parts
}

func diffOptionLines(prefix string, liveOpts, wantOpts map[string]string, specs []model.StorageOptionSpec, unknownWhenEmpty bool) []string {
	var lines []string
	specByName := make(map[string]model.StorageOptionSpec, len(specs))
	order := make([]string, 0, len(specs))
	for _, opt := range specs {
		specByName[opt.Name] = opt
		order = append(order, opt.Name)
	}
	extras := map[string]struct{}{}
	for k := range liveOpts {
		if _, ok := specByName[k]; !ok {
			extras[k] = struct{}{}
		}
	}
	for k := range wantOpts {
		if _, ok := specByName[k]; !ok {
			extras[k] = struct{}{}
		}
	}
	order = append(order, slices.Sorted(maps.Keys(extras))...)

	for _, k := range order {
		liveVal := liveOpts[k]
		wantVal := wantOpts[k]
		if liveVal == wantVal {
			continue
		}
		opt, hasOpt := specByName[k]
		var optPtr *model.StorageOptionSpec
		if hasOpt {
			optPtr = &opt
		}
		if isPEMOptionValue(optPtr, liveVal) || isPEMOptionValue(optPtr, wantVal) {
			switch {
			case liveVal == "":
				lines = append(lines, fmt.Sprintf("+ %s: %s configured", prefix, k))
			case wantVal == "":
				lines = append(lines, fmt.Sprintf("- %s: %s removed", prefix, k))
			default:
				lines = append(lines, fmt.Sprintf("~ %s: %s updated", prefix, k))
			}
			continue
		}
		fromLabel := liveVal
		if fromLabel == "" {
			if unknownWhenEmpty {
				fromLabel = "unknown"
			} else {
				fromLabel = "default"
			}
		}
		toLabel := cmp.Or(wantVal, "default")
		lines = append(lines, fmt.Sprintf("~ %s: %s %s -> %s", prefix, k, fromLabel, toLabel))
	}
	return lines
}

func buildStoragePlan(
	desired clusterdir.Storage,
	desiredCfg model.StorageConfig,
	specs []model.StorageProviderSpec,
	fromDefault string,
	liveState model.ClusterState,
	hasLive bool,
	secretNotices []string,
) (*plannedStorageChange, error) {
	specByName := storageProviderSpecIndex(specs)

	liveByName := map[string]model.StorageProviderState{}
	if hasLive {
		for _, ls := range liveState.Storage {
			if isBuiltInStorageProvider(ls.Name, specByName) {
				continue
			}
			liveByName[ls.Name] = ls
		}
	}
	wantByName := map[string]model.StorageProvider{}
	for _, wp := range desiredCfg.Providers {
		if isBuiltInStorageProvider(wp.Name, specByName) {
			continue
		}
		wantByName[wp.Name] = wp
	}

	allNamesSet := map[string]struct{}{}
	for k := range liveByName {
		allNamesSet[k] = struct{}{}
	}
	for k := range wantByName {
		allNamesSet[k] = struct{}{}
	}
	allNames := slices.Sorted(maps.Keys(allNamesSet))

	for _, provName := range allNames {
		liveProv, hasLiveProv := liveByName[provName]
		wantProv, hasWantProv := wantByName[provName]
		if !hasWantProv && hasLiveProv {
			if inUse := providerInUseRefs(liveProv); len(inUse) > 0 {
				return nil, fmt.Errorf("storage provider %s is in use by %s; remove those volumes first", provName, strings.Join(inUse, ", "))
			}
			continue
		}
		if hasWantProv && hasLiveProv {
			wantBack := make(map[string]model.StorageBackend, len(wantProv.Backends))
			for _, b := range wantProv.Backends {
				wantBack[b.Name] = b
			}
			liveBacks := slices.Clone(liveProv.Backends)
			slices.SortFunc(liveBacks, func(a, b model.StorageBackendState) int {
				return cmp.Compare(a.Name, b.Name)
			})
			for _, lb := range liveBacks {
				if _, kept := wantBack[lb.Name]; !kept && len(lb.InUseBy) > 0 {
					return nil, fmt.Errorf("storage backend %s is in use by %s; remove those volumes first", lb.Name, strings.Join(lb.InUseBy, ", "))
				}
			}
		}
	}

	var lines []string
	needsReconcile := false

	if fromDefault == "" {
		fromDefault = "local"
	}
	if toDefault := desired.EffectiveDefault(); fromDefault != toDefault {
		lines = append(lines, fmt.Sprintf("~ default: %s -> %s", fromDefault, toDefault))
	}

	for _, provName := range allNames {
		liveProv, hasLiveProv := liveByName[provName]
		wantProv, hasWantProv := wantByName[provName]
		sp := specByName[provName]

		switch {
		case hasWantProv && !hasLiveProv:
			needsReconcile = true
			if len(wantProv.Backends) == 1 && wantProv.Backends[0].Name == provName {
				details := formatOptionsList(wantProv.Backends[0].Options, sp.BackendOptions, true)
				details = append(details, formatOptionsList(wantProv.Options, sp.ProviderOptions, false)...)
				if len(details) > 0 {
					lines = append(lines, fmt.Sprintf("+ %s: enabled (%s)", provName, strings.Join(details, ", ")))
				} else {
					lines = append(lines, fmt.Sprintf("+ %s: enabled", provName))
				}
			} else {
				provDetails := formatOptionsList(wantProv.Options, sp.ProviderOptions, false)
				if len(provDetails) > 0 {
					lines = append(lines, fmt.Sprintf("+ %s: enabled (%s)", provName, strings.Join(provDetails, ", ")))
				} else {
					lines = append(lines, fmt.Sprintf("+ %s: enabled", provName))
				}
				backs := slices.Clone(wantProv.Backends)
				slices.SortFunc(backs, func(a, b model.StorageBackend) int {
					return cmp.Compare(a.Name, b.Name)
				})
				for _, b := range backs {
					bDetails := formatOptionsList(b.Options, sp.BackendOptions, true)
					if len(bDetails) > 0 {
						lines = append(lines, fmt.Sprintf("+ %s/%s: added (%s)", provName, b.Name, strings.Join(bDetails, ", ")))
					} else {
						lines = append(lines, fmt.Sprintf("+ %s/%s: added", provName, b.Name))
					}
				}
			}

		case !hasWantProv && hasLiveProv:
			needsReconcile = true
			lines = append(lines, fmt.Sprintf("- %s: removed", provName))

		case hasWantProv && hasLiveProv:
			if !liveProv.Ready {
				needsReconcile = true
				lines = append(lines, fmt.Sprintf("~ %s: reconcile (not ready)", provName))
			}

			liveBackByName := make(map[string]model.StorageBackendState, len(liveProv.Backends))
			for _, b := range liveProv.Backends {
				liveBackByName[b.Name] = b
			}
			wantBackByName := make(map[string]model.StorageBackend, len(wantProv.Backends))
			for _, b := range wantProv.Backends {
				wantBackByName[b.Name] = b
			}
			isSingleShorthand := len(liveBackByName) == 1 && len(wantBackByName) == 1 &&
				liveBackByName[provName].Name == provName && wantBackByName[provName].Name == provName

			if isSingleShorthand {
				lb := liveBackByName[provName]
				wb := wantBackByName[provName]
				if liveProv.Ready && !lb.Ready {
					needsReconcile = true
					lines = append(lines, fmt.Sprintf("~ %s: reconcile (not ready)", provName))
				}
				if bDiffs := diffOptionLines(provName, nonEmptyMap(lb.Options), nonEmptyMap(wb.Options), sp.BackendOptions, true); len(bDiffs) > 0 {
					needsReconcile = true
					lines = append(lines, bDiffs...)
				}
			}

			liveProvEff := nonEmptyMap(sp.EffectiveProviderOptions(liveProv.Options))
			wantProvEff := nonEmptyMap(sp.EffectiveProviderOptions(wantProv.Options))
			if pDiffs := diffOptionLines(provName, liveProvEff, wantProvEff, sp.ProviderOptions, false); len(pDiffs) > 0 {
				needsReconcile = true
				lines = append(lines, pDiffs...)
			}

			if liveProv.SecretHash != wantProv.SecretHash {
				needsReconcile = true
				if len(sp.Credentials) == 1 {
					lines = append(lines, fmt.Sprintf("~ %s: %s updated", provName, sp.Credentials[0].Name))
				} else {
					lines = append(lines, fmt.Sprintf("~ %s: credentials updated", provName))
				}
			}
			if wantProv.Version != "" && liveProv.Version != wantProv.Version {
				needsReconcile = true
				lines = append(lines, fmt.Sprintf("~ %s version: %s -> %s", provName, cmp.Or(liveProv.Version, "unknown"), wantProv.Version))
			}

			if !isSingleShorthand {
				bNamesSet := map[string]struct{}{}
				for bn := range liveBackByName {
					bNamesSet[bn] = struct{}{}
				}
				for bn := range wantBackByName {
					bNamesSet[bn] = struct{}{}
				}
				for _, bn := range slices.Sorted(maps.Keys(bNamesSet)) {
					lb, hasLB := liveBackByName[bn]
					wb, hasWB := wantBackByName[bn]
					switch {
					case hasWB && !hasLB:
						needsReconcile = true
						bDetails := formatOptionsList(wb.Options, sp.BackendOptions, true)
						if len(bDetails) > 0 {
							lines = append(lines, fmt.Sprintf("+ %s/%s: added (%s)", provName, bn, strings.Join(bDetails, ", ")))
						} else {
							lines = append(lines, fmt.Sprintf("+ %s/%s: added", provName, bn))
						}
					case !hasWB && hasLB:
						needsReconcile = true
						lines = append(lines, fmt.Sprintf("- %s/%s: removed", provName, bn))
					case hasWB && hasLB:
						if liveProv.Ready && !lb.Ready {
							needsReconcile = true
							lines = append(lines, fmt.Sprintf("~ %s/%s: reconcile (not ready)", provName, bn))
						}
						if bDiffs := diffOptionLines(provName+"/"+bn, nonEmptyMap(lb.Options), nonEmptyMap(wb.Options), sp.BackendOptions, true); len(bDiffs) > 0 {
							needsReconcile = true
							lines = append(lines, bDiffs...)
						}
					}
				}
			}
		}
	}

	if needsReconcile || len(lines) > 0 {
		for _, notice := range secretNotices {
			if notice != "" {
				lines = append(lines, notice)
			}
		}
	}

	if len(lines) == 0 && !needsReconcile {
		return nil, nil
	}
	return &plannedStorageChange{
		Lines:          lines,
		Config:         desiredCfg,
		NeedsReconcile: needsReconcile,
	}, nil
}

func readStorageCredentialInput(
	ctx context.Context,
	env Env,
	t terminal.Terminal,
	cred model.StorageCredentialSpec,
	secretKey string,
	clusterRef string,
	fromStdin bool,
	hasExistingInStore bool,
	explicitSecret bool,
	storeRel string,
) (value string, keepExisting bool, err error) {
	if ctx.Err() != nil {
		return "", false, context.Cause(ctx)
	}
	label := credPromptLabel(cred)
	stdinFlag := "--" + kebabName(cred.Name) + "-stdin"
	storePathLabel := cmp.Or(storeRel, "secrets/cluster.enc.yaml")

	if fromStdin {
		if env.Stdin == nil {
			return "", false, fmt.Errorf("%s requires stdin", stdinFlag)
		}
		type readResult struct {
			data []byte
			err  error
		}
		done := make(chan readResult, 1)
		go func() {
			data, err := io.ReadAll(io.LimitReader(env.Stdin, maxSecretStdinBytes+1))
			done <- readResult{data, err}
		}()
		var data []byte
		select {
		case res := <-done:
			if ctx.Err() != nil {
				return "", false, context.Cause(ctx)
			}
			if res.err != nil {
				return "", false, fmt.Errorf("reading %s from stdin: %w", label, res.err)
			}
			data = res.data
		case <-ctx.Done():
			return "", false, context.Cause(ctx)
		}
		if len(data) > maxSecretStdinBytes {
			return "", false, fmt.Errorf("%s exceeds maximum size of 1 MiB (%d bytes)", label, maxSecretStdinBytes)
		}
		if stripped, ok := bytes.CutSuffix(data, []byte("\r\n")); ok {
			data = stripped
		} else {
			data, _ = bytes.CutSuffix(data, []byte("\n"))
		}
		val := string(data)
		if val == "" {
			return "", false, fmt.Errorf("%s from stdin is empty", label)
		}
		return val, false, nil
	}

	interactive := false
	switch {
	case env.Stdin == nil:
		interactive = t != nil
	case isTerminal(env.Stdin):
		interactive = true
	}
	if !interactive || t == nil {
		if hasExistingInStore {
			return "", true, nil
		}
		if explicitSecret {
			return "", false, fmt.Errorf("secret %q not found in %s; pass %s or set it with mooctl -c %s secret set cluster %s",
				secretKey, storePathLabel, stdinFlag, clusterRef, secretKey)
		}
		if !cred.Required {
			return "", false, nil
		}
		return "", false, fmt.Errorf("no terminal to prompt for %s; pass %s or set %s with mooctl -c %s secret set cluster %s",
			label, stdinFlag, secretKey, clusterRef, secretKey)
	}

	switch {
	case hasExistingInStore:
		fmt.Fprintf(t, "%s (press Enter to keep existing): ", label)
	case !cred.Required && !explicitSecret:
		fmt.Fprintf(t, "%s (optional, press Enter to skip): ", label)
	default:
		fmt.Fprintf(t, "%s: ", label)
	}
	type passResult struct {
		pass []byte
		err  error
	}
	answered := make(chan passResult, 1)
	go func() {
		pass, err := t.ReadPassword()
		answered <- passResult{pass, err}
	}()
	var pass []byte
	select {
	case res := <-answered:
		fmt.Fprintln(t)
		if ctx.Err() != nil {
			return "", false, context.Cause(ctx)
		}
		if res.err != nil {
			return "", false, fmt.Errorf("reading %s: %w", label, res.err)
		}
		pass = res.pass
	case <-ctx.Done():
		fmt.Fprintln(t)
		return "", false, context.Cause(ctx)
	}
	val := string(pass)
	if val == "" {
		if hasExistingInStore {
			return "", true, nil
		}
		if explicitSecret {
			return "", false, fmt.Errorf("secret %q not found in %s and %s cannot be empty", secretKey, storePathLabel, label)
		}
		if !cred.Required {
			return "", false, nil
		}
		return "", false, fmt.Errorf("%s cannot be empty", label)
	}
	return val, false, nil
}

func readPEMOptionFile(flagName, file string) (string, error) {
	f, err := os.Open(file)
	if err != nil {
		return "", fmt.Errorf("--%s: %w", flagName, err)
	}
	text, err := io.ReadAll(io.LimitReader(f, 4*clusterdir.MaxACMECA+1))
	f.Close()
	if err != nil {
		return "", fmt.Errorf("--%s: %w", flagName, err)
	}
	parsed, err := clusterdir.ParseACMECA(string(text))
	if err != nil {
		return "", fmt.Errorf("--%s: %s: %w", flagName, file, err)
	}
	return parsed, nil
}

func normalizePEMValue(opt model.StorageOptionSpec, val string) string {
	if val != "" && opt.Kind == model.StorageOptionPEM {
		if parsed, err := clusterdir.ParseACMECA(val); err == nil {
			return parsed
		}
	}
	return val
}

func parseOptionFlags(cmd *cli.Command, specs []model.StorageOptionSpec, existing map[string]string) (map[string]string, error) {
	out := map[string]string{}
	for _, opt := range specs {
		flagName := kebabName(opt.Name)
		val := existing[opt.Name]
		if cmd.IsSet(flagName) {
			raw := cmd.String(flagName)
			if raw == "" {
				if opt.Required {
					return nil, fmt.Errorf("--%s is required and cannot be empty", flagName)
				}
				val = ""
			} else if opt.Kind == model.StorageOptionPEM {
				parsed, err := readPEMOptionFile(flagName, raw)
				if err != nil {
					return nil, err
				}
				val = parsed
			} else {
				if err := opt.ValidateValue(raw); err != nil {
					return nil, fmt.Errorf("--%s: %w", flagName, err)
				}
				val = raw
			}
		} else {
			val = normalizePEMValue(opt, val)
		}
		if val != "" {
			out[opt.Name] = val
		}
	}
	return out, nil
}

func prepareStorageShortcut(ctx context.Context, env Env, cmd *cli.Command, r *tui.Report) (*clusterdir.Dir, clusterdir.State, bool, error) {
	d, err := openCluster(env, cmd)
	if err != nil {
		return nil, clusterdir.State{}, false, err
	}
	if _, err := checkApplyGitTree(ctx, d.Path, d.Cluster.Ref, false); err != nil {
		return nil, clusterdir.State{}, false, err
	}
	repo, err := gitrepo.Open(ctx, d.Path)
	if err != nil {
		return nil, clusterdir.State{}, false, err
	}
	hasRemote, err := repo.HasRemote(ctx)
	if err != nil {
		return nil, clusterdir.State{}, false, err
	}
	if hasRemote {
		syncing := r.Step("Updating " + d.Cluster.Ref)
		if err := updateFromRemote(ctx, d.Path); err != nil {
			syncing.Fail()
			return nil, clusterdir.State{}, false, err
		}
		syncing.Done()
		if d, err = clusterdir.Open(d.Path); err != nil {
			return nil, clusterdir.State{}, false, err
		}
		if _, err := checkApplyGitTree(ctx, d.Path, d.Cluster.Ref, false); err != nil {
			return nil, clusterdir.State{}, false, err
		}
	}
	if expectedRef := expectedClusterRef(ctx, env, d.Path, repo); expectedRef != "" && d.Cluster.Ref != expectedRef {
		return nil, clusterdir.State{}, false, fmt.Errorf("cluster.yaml ref %q cannot be changed away from the cluster directory's ref %q", d.Cluster.Ref, expectedRef)
	}
	state, hasState, err := d.State()
	if err != nil {
		return nil, clusterdir.State{}, false, err
	}
	if err := checkClusterVsStateDrift(d, state, hasState); err != nil {
		return nil, clusterdir.State{}, false, err
	}
	return d, state, hasState, nil
}

func clusterStorageSetProvider(ctx context.Context, env Env, rootCmd, cmd *cli.Command, sp model.StorageProviderSpec) error {
	if err := wantArgs(cmd, 0); err != nil {
		return err
	}
	stdinCount := 0
	for _, cred := range sp.Credentials {
		if cmd.Bool(kebabName(cred.Name) + "-stdin") {
			stdinCount++
		}
	}
	if stdinCount > 1 {
		return errors.New("at most one --*-stdin flag may be passed at a time; store multiple credentials with mooctl secret set cluster")
	}

	backendFlagSet := cmd.IsSet("backend")
	backendFlag := cmd.String("backend")
	if backendFlagSet {
		if backendFlag == "" {
			return errors.New("--backend is empty")
		}
		if backendFlag == "local" {
			return errors.New(`--backend: "local" is reserved for built-in local storage`)
		}
		if err := clusterdir.CheckName(backendFlag); err != nil {
			return fmt.Errorf("--backend: %w", err)
		}
	}

	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()

	d, state, hasState, err := prepareStorageShortcut(ctx, env, rootCmd, r)
	if err != nil {
		return err
	}
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	}

	existing, hasExisting := d.Cluster.Storage.Providers[sp.Name]
	providerOnlyUpdate := hasExisting && len(existing.Backends) > 0 && !backendFlagSet

	if backendFlagSet {
		if owner, ok := d.Cluster.Storage.BackendProvider(backendFlag); ok && owner != sp.Name {
			return fmt.Errorf("storage backend %q is already configured under provider %s", backendFlag, owner)
		}
	}

	if providerOnlyUpdate {
		for _, opt := range sp.BackendOptions {
			flagName := kebabName(opt.Name)
			if cmd.IsSet(flagName) {
				return fmt.Errorf("--%s is a backend option and provider %s has explicit backends (%s); pass --backend <name>",
					flagName, sp.Name, strings.Join(existing.BackendNames(sp.Name), ", "))
			}
		}
		if cmd.Bool("default") && len(existing.Backends) > 1 {
			return fmt.Errorf("--default needs --backend <name> when provider %s has multiple backends (%s)",
				sp.Name, strings.Join(existing.BackendNames(sp.Name), ", "))
		}
	}

	targetBackend := sp.Name
	switch {
	case backendFlagSet:
		targetBackend = backendFlag
	case providerOnlyUpdate && len(existing.Backends) == 1:
		targetBackend = existing.BackendNames(sp.Name)[0]
	}

	existingProvOpts := rawProviderOptions(existing, sp)
	provOpts, err := parseOptionFlags(cmd, sp.ProviderOptions, existingProvOpts)
	if err != nil {
		return err
	}
	provEff := sp.EffectiveProviderOptions(provOpts)
	for _, opt := range sp.ProviderOptions {
		if opt.Required && provEff[opt.Name] == "" {
			return fmt.Errorf("--%s is required", kebabName(opt.Name))
		}
		if opt.RequiresOption != "" && provEff[opt.Name] != "" && provEff[opt.RequiresOption] == "" {
			return fmt.Errorf("--%s requires --%s", kebabName(opt.Name), kebabName(opt.RequiresOption))
		}
	}

	var backOpts map[string]string
	if !providerOnlyUpdate {
		var existingBackOpts map[string]string
		if hasExisting {
			if len(existing.Backends) > 0 {
				existingBackOpts = rawBackendOptions(existing, targetBackend, sp)
			} else if targetBackend == sp.Name {
				existingBackOpts = rawBackendOptions(existing, sp.Name, sp)
			}
		}
		backOpts, err = parseOptionFlags(cmd, sp.BackendOptions, existingBackOpts)
		if err != nil {
			return err
		}
		backEff := sp.EffectiveBackendOptions(backOpts)
		for _, opt := range sp.BackendOptions {
			if opt.Required && backEff[opt.Name] == "" {
				return fmt.Errorf("--%s is required", kebabName(opt.Name))
			}
			if opt.RequiresOption != "" && backEff[opt.Name] != "" && backEff[opt.RequiresOption] == "" && provEff[opt.RequiresOption] == "" {
				return fmt.Errorf("--%s requires --%s", kebabName(opt.Name), kebabName(opt.RequiresOption))
			}
		}
	}

	credKeys := make(map[string]string, len(sp.Credentials))
	for _, cred := range sp.Credentials {
		secretKey := cred.DefaultSecretKey
		if hasExisting {
			if existingKey, ok := singleSecretRef(existing.Values[cred.Name]); ok {
				secretKey = existingKey
			}
		}
		secFlag := kebabName(cred.Name) + "-secret"
		if cmd.IsSet(secFlag) {
			secretKey = cmd.String(secFlag)
			if err := model.CheckEnvName(secretKey); err != nil {
				return fmt.Errorf("--%s: %w", secFlag, err)
			}
		}
		credKeys[cred.Name] = secretKey
	}

	wantValues := map[string]string{}
	for _, opt := range sp.ProviderOptions {
		if v := provOpts[opt.Name]; v != "" && v != opt.Default {
			wantValues[opt.Name] = v
		}
	}
	for _, cred := range sp.Credentials {
		if cred.Required || existing.Values[cred.Name] != "" || cmd.IsSet(kebabName(cred.Name)+"-secret") || cmd.Bool(kebabName(cred.Name)+"-stdin") {
			wantValues[cred.Name] = "${secrets." + credKeys[cred.Name] + "}"
		}
	}

	wantProv := clusterdir.StorageProviderConfig{
		Version: existing.Version,
		Values:  wantValues,
	}
	trimmedBackOpts := map[string]string{}
	if !providerOnlyUpdate {
		for _, opt := range sp.BackendOptions {
			if v := backOpts[opt.Name]; v != "" && v != opt.Default {
				trimmedBackOpts[opt.Name] = v
			}
		}
	}
	switch {
	case !hasExisting && !backendFlagSet:
		for k, v := range trimmedBackOpts {
			wantProv.Values[k] = v
		}
	case !hasExisting && backendFlagSet:
		wantProv.Backends = map[string]map[string]string{
			targetBackend: trimmedBackOpts,
		}
	case hasExisting && len(existing.Backends) == 0 && !backendFlagSet:
		for k, v := range trimmedBackOpts {
			wantProv.Values[k] = v
		}
	case hasExisting && len(existing.Backends) == 0 && backendFlagSet && targetBackend == sp.Name:
		for k, v := range trimmedBackOpts {
			wantProv.Values[k] = v
		}
	case hasExisting && len(existing.Backends) == 0 && backendFlagSet && targetBackend != sp.Name:
		origBack := map[string]string{}
		for _, opt := range sp.BackendOptions {
			if v := normalizePEMValue(opt, existing.Values[opt.Name]); v != "" && v != opt.Default {
				origBack[opt.Name] = v
			}
		}
		wantProv.Backends = map[string]map[string]string{
			sp.Name:       origBack,
			targetBackend: trimmedBackOpts,
		}
	case hasExisting && len(existing.Backends) > 0:
		wantProv.Backends = make(map[string]map[string]string, len(existing.Backends)+1)
		for bn, opts := range existing.Backends {
			wantProv.Backends[bn] = maps.Clone(opts)
		}
		if !providerOnlyUpdate {
			wantProv.Backends[targetBackend] = trimmedBackOpts
		}
	}

	makeDefault := cmd.Bool("default")
	wantStorage := d.Cluster.Storage.Clone()
	if wantStorage.Providers == nil {
		wantStorage.Providers = map[string]clusterdir.StorageProviderConfig{}
	}
	wantStorage.Providers[sp.Name] = wantProv
	if makeDefault {
		wantStorage.Default = targetBackend
	}

	connecting := r.Step("Connecting to " + d.Cluster.Ref)
	cpPlanConn, err := dialNode(ctx, env, cp)
	if err != nil {
		connecting.Fail()
		return err
	}
	orchPlan, err := orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpPlanConn)
	if err != nil {
		cpPlanConn.Close()
		connecting.Fail()
		return err
	}
	if err := checkStorageCapabilities(orchPlan, wantStorage); err != nil {
		cpPlanConn.Close()
		connecting.Fail()
		return err
	}
	liveSpecs := orchPlan.Capabilities().StorageProviders
	liveState, err := orchPlan.ClusterState(ctx)
	cpPlanConn.Close()
	if err != nil {
		connecting.Fail()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("reading cluster state: %w", err)
	}
	if err := checkLiveNonStorageDrift(d, state, liveState); err != nil {
		connecting.Fail()
		return err
	}
	if err := checkLiveOtherStorageDrift(d, state, liveState, liveSpecs, sp.Name); err != nil {
		connecting.Fail()
		return err
	}
	connecting.Done()

	wantCluster := d.Cluster
	wantCluster.Storage = wantStorage
	wantVersions, err := loadAndResolveClusterVersions(env, wantCluster, state, hasState)
	if err != nil {
		return err
	}
	if err := checkResolvedStorageVersions(wantStorage, wantVersions.Storage, liveSpecs); err != nil {
		return err
	}
	beforeStateStorage := maps.Clone(state.Storage)

	storeResolved, storeExists, err := clusterSecretStorePath(d)
	if err != nil {
		return err
	}
	t, closeTerm := openTerminal(env)
	termClosed := false
	finishTerm := func() {
		if !termClosed {
			closeTerm()
			termClosed = true
		}
	}
	defer finishTerm()
	kCache := secretstore.NewKeyCache()
	kOpts := keyOptions(env, rootCmd, t, kCache)

	var rawBefore []byte
	var existingStore *secretstore.Store
	var selectedKey secretstore.SelectedKey
	if storeExists && wantStorage.HasSecrets() {
		rawBefore, err = os.ReadFile(storeResolved.path)
		if err != nil {
			return err
		}
		existingStore, err = secretstore.Unlock(storeResolved.path, kOpts)
		if err != nil {
			return fmt.Errorf("unlocking %s: %w", storeResolved.relPath, err)
		}
	}

	resolvedCreds := map[string]string{}
	credRefs := map[string]string{}
	toWrite := map[string]string{}
	var refKeys []string
	for _, cred := range sp.Credentials {
		secretKey := credKeys[cred.Name]
		var existingVal string
		hasInStore := false
		if existingStore != nil {
			if sec, gerr := existingStore.Get(secretKey); gerr == nil && sec.Value != "" {
				existingVal = sec.Value
				hasInStore = true
			}
		}
		val, keepExisting, rerr := readStorageCredentialInput(
			ctx, env, t, cred, secretKey, d.Cluster.Ref,
			cmd.Bool(kebabName(cred.Name)+"-stdin"), hasInStore,
			cmd.IsSet(kebabName(cred.Name)+"-secret"), storeResolved.relPath,
		)
		if rerr != nil {
			finishTerm()
			return rerr
		}
		if keepExisting || (hasInStore && val == existingVal) {
			val = existingVal
		} else if val != "" {
			toWrite[secretKey] = val
		}
		if val != "" {
			resolvedCreds[cred.Name] = val
			credRefs[cred.Name] = "${secrets." + secretKey + "}"
			wantProv.Values[cred.Name] = "${secrets." + secretKey + "}"
			if !slices.Contains(refKeys, secretKey) {
				refKeys = append(refKeys, secretKey)
			}
		} else {
			delete(wantProv.Values, cred.Name)
		}
	}
	if len(toWrite) > 0 {
		if !storeExists {
			selectedKey, err = secretstore.SelectKey(kOpts)
			if err != nil {
				finishTerm()
				return err
			}
		} else if existingStore == nil {
			rawBefore, err = os.ReadFile(storeResolved.path)
			if err != nil {
				finishTerm()
				return err
			}
			existingStore, err = secretstore.Unlock(storeResolved.path, kOpts)
			if err != nil {
				finishTerm()
				return fmt.Errorf("unlocking %s: %w", storeResolved.relPath, err)
			}
		}
	}
	finishTerm()
	wantStorage.Providers[sp.Name] = wantProv
	needSecretStore := len(toWrite) > 0 || wantStorage.HasSecrets()

	var secretNotices []string
	if len(refKeys) > 0 {
		if !storeExists && len(toWrite) > 0 {
			secretNotices = append(secretNotices, fmt.Sprintf("Secret store: %s (%s, will create store)", storeResolved.relPath, strings.Join(refKeys, ", ")))
		} else {
			secretNotices = append(secretNotices, fmt.Sprintf("Secret store: %s (%s)", storeResolved.relPath, strings.Join(refKeys, ", ")))
		}
	}

	desiredCfg, err := buildDesiredStorageConfig(
		d, wantStorage, wantVersions.Storage, liveSpecs,
		existingStore, storeResolved.relPath,
		map[string]map[string]string{sp.Name: resolvedCreds},
	)
	if err != nil {
		return err
	}

	storagePlan, err := buildStoragePlan(wantStorage, desiredCfg, liveSpecs, d.Cluster.Storage.EffectiveDefault(), liveState, true, secretNotices)
	if err != nil {
		return err
	}
	wantVer := ""
	if sp.Versioned {
		wantVer = wantVersions.Storage[sp.Name]
	}
	needsStateCheckpoint := sp.Versioned && wantVer != "" && state.Storage[sp.Name] != wantVer
	if storagePlan == nil && d.Cluster.Storage.Equal(wantStorage) && len(toWrite) == 0 && !needsStateCheckpoint {
		if providerOnlyUpdate {
			fmt.Fprintf(env.Stdout, "Storage provider %s on %s is already up to date\n", sp.Name, d.Cluster.Ref)
		} else {
			fmt.Fprintf(env.Stdout, "Storage backend %s on %s is already up to date\n", targetBackend, d.Cluster.Ref)
		}
		return nil
	}
	if storagePlan == nil {
		var refLines []string
		for _, cred := range sp.Credentials {
			if credRefs[cred.Name] != existing.Values[cred.Name] {
				refLines = append(refLines, fmt.Sprintf("~ %s: %s secret -> %s", sp.Name, cred.Name, credRefs[cred.Name]))
			}
		}
		if len(refLines) == 0 {
			refLines = append(refLines, fmt.Sprintf("~ %s: configuration updated", sp.Name))
		}
		refLines = append(refLines, secretNotices...)
		storagePlan = &plannedStorageChange{
			Lines:          refLines,
			Config:         desiredCfg,
			NeedsReconcile: false,
		}
	}

	beforeStorage := d.Cluster.Storage
	plan := clusterPlan{
		Ref:     d.Cluster.Ref,
		Engine:  d.Cluster.Engine,
		Storage: storagePlan,
	}
	if err := confirmPlan(ctx, env, cmd, formatClusterPlan(plan)); err != nil {
		return err
	}

	checking := r.Step("Checking " + d.Cluster.Ref)
	checkingEnded := false
	failChecking := func() {
		if !checkingEnded {
			checking.Fail()
			checkingEnded = true
		}
	}
	doneChecking := func() {
		if !checkingEnded {
			checking.Done()
			checkingEnded = true
		}
	}
	defer failChecking()

	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		return err
	}
	defer cpClient.Close()
	op, ctx, err := begin(ctx, env, d.Path, remoteHost{cpClient}, true)
	if err != nil {
		return err
	}
	defer op.release()

	if d, err = clusterdir.Open(d.Path); err != nil {
		return err
	}
	if _, err := checkApplyGitTree(ctx, d.Path, d.Cluster.Ref, false); err != nil {
		return err
	}
	if repo, rerr := gitrepo.Open(ctx, d.Path); rerr == nil {
		if expectedRef := expectedClusterRef(ctx, env, d.Path, repo); expectedRef != "" && d.Cluster.Ref != expectedRef {
			return fmt.Errorf("cluster.yaml ref %q cannot be changed away from the cluster directory's ref %q", d.Cluster.Ref, expectedRef)
		}
	}
	if err := sameControlPlane(d, cp); err != nil {
		return err
	}
	stateNow, hasStateNow, err := d.State()
	if err != nil {
		return err
	}
	if err := checkClusterVsStateDrift(d, stateNow, hasStateNow); err != nil {
		return err
	}
	if !d.Cluster.Storage.Equal(beforeStorage) || !maps.Equal(stateNow.Storage, beforeStateStorage) {
		return fmt.Errorf("%s's storage configuration changed in the remote meanwhile; run again", d.Cluster.Ref)
	}
	if needSecretStore {
		afterStoreResolved, afterStoreExists, err := clusterSecretStorePath(d)
		if err != nil {
			return err
		}
		if afterStoreExists != storeExists || afterStoreResolved.path != storeResolved.path {
			return fmt.Errorf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref)
		}
		if storeExists {
			rawAfter, err := os.ReadFile(afterStoreResolved.path)
			if err != nil {
				return err
			}
			if !bytes.Equal(rawBefore, rawAfter) {
				return fmt.Errorf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref)
			}
		}
	}

	orch, err := orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpClient)
	if err != nil {
		return err
	}
	if err := checkStorageCapabilities(orch, wantStorage); err != nil {
		return err
	}
	liveNow, err := orch.ClusterState(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("reading cluster state: %w", err)
	}
	if err := checkLiveNonStorageDrift(d, stateNow, liveNow); err != nil {
		return err
	}
	if err := checkLiveOtherStorageDrift(d, stateNow, liveNow, orch.Capabilities().StorageProviders, sp.Name); err != nil {
		return err
	}
	doneChecking()

	if storagePlan.NeedsReconcile {
		if err := reconcileStorageStage(ctx, r, orch, storagePlan.Config); err != nil {
			return err
		}
	}
	if sp.Versioned && wantVer != "" && stateNow.Storage[sp.Name] != wantVer {
		if err := d.UpdateState(func(s *clusterdir.State) error {
			if s.Storage == nil {
				s.Storage = map[string]string{}
			}
			s.Storage[sp.Name] = wantVer
			return nil
		}); err != nil {
			return err
		}
	}

	commitPaths := slices.Clone(clusterCommitPaths)
	if len(toWrite) > 0 {
		if !storeExists {
			createdDirs, err := createClusterSecretDirs(d.Path, storeResolved.path, nil)
			if err != nil {
				return err
			}
			newStore, err := secretstore.Init(storeResolved.path, selectedKey.Recipient)
			if err != nil {
				pruneCreatedDirs(createdDirs)
				return err
			}
			newStore.SetCacheDir(env.CacheDir)
			for _, sk := range slices.Sorted(maps.Keys(toWrite)) {
				if err := newStore.Put(sk, secretstore.Secret{Value: toWrite[sk]}); err != nil {
					os.Remove(storeResolved.path)
					pruneCreatedDirs(createdDirs)
					return err
				}
			}
			if err := newStore.Save(); err != nil {
				if !errors.Is(err, secretstore.ErrChanged) {
					os.Remove(storeResolved.path)
					pruneCreatedDirs(createdDirs)
				}
				return err
			}
			fmt.Fprint(env.Stderr, secretstore.LossWarning)
		} else {
			for _, sk := range slices.Sorted(maps.Keys(toWrite)) {
				if err := existingStore.Put(sk, secretstore.Secret{Value: toWrite[sk]}); err != nil {
					return err
				}
			}
			if err := existingStore.Save(); err != nil {
				return err
			}
		}
		commitPaths = append(commitPaths, storeResolved.relPath)
	}

	liveSpec, ok := storageProviderSpecByName(orch.Capabilities().StorageProviders, sp.Name)
	if !ok {
		return fmt.Errorf("storage provider %q isn't supported by this cluster engine", sp.Name)
	}
	defaultBackend := ""
	if makeDefault {
		defaultBackend = targetBackend
	}

	switch {
	case !hasExisting && !backendFlagSet:
		if err := d.SetStorageProvider(sp.Name, clusterdir.StorageProviderEdit{
			Credentials:     credRefs,
			ProviderOptions: provOpts,
			BackendOptions:  backOpts,
		}, liveSpec, defaultBackend); err != nil {
			return err
		}
	case !hasExisting && backendFlagSet:
		if err := d.SetStorageProvider(sp.Name, clusterdir.StorageProviderEdit{
			Credentials:     credRefs,
			ProviderOptions: provOpts,
			Backends:        map[string]map[string]string{targetBackend: backOpts},
		}, liveSpec, defaultBackend); err != nil {
			return err
		}
	case hasExisting && !backendFlagSet && len(existing.Backends) == 0:
		if err := d.SetStorageProvider(sp.Name, clusterdir.StorageProviderEdit{
			Credentials:     credRefs,
			ProviderOptions: provOpts,
			BackendOptions:  backOpts,
		}, liveSpec, defaultBackend); err != nil {
			return err
		}
	case hasExisting && !backendFlagSet && len(existing.Backends) > 0:
		if err := d.SetStorageProvider(sp.Name, clusterdir.StorageProviderEdit{
			Credentials:     credRefs,
			ProviderOptions: provOpts,
		}, liveSpec, defaultBackend); err != nil {
			return err
		}
	case hasExisting && backendFlagSet:
		edit := clusterdir.StorageProviderEdit{
			Credentials:     credRefs,
			ProviderOptions: provOpts,
		}
		if len(existing.Backends) == 0 {
			edit.BackendOptions = rawBackendOptions(existing, sp.Name, liveSpec)
		}
		if err := d.SetStorageProvider(sp.Name, edit, liveSpec, ""); err != nil {
			return err
		}
		if err := d.SetStorageBackend(sp.Name, targetBackend, backOpts, liveSpec, makeDefault); err != nil {
			return err
		}
	}

	commitMsg := "cluster storage set " + sp.Name
	if backendFlagSet {
		commitMsg += " " + targetBackend
	}
	if err := op.finishFiles(ctx, commitMsg, remoteHost{cpClient}, commitPaths...); err != nil {
		return err
	}
	if providerOnlyUpdate {
		fmt.Fprintf(env.Stdout, "Configured %s storage provider on %s\n", sp.Name, d.Cluster.Ref)
	} else {
		fmt.Fprintf(env.Stdout, "Configured %s storage backend on %s\n", targetBackend, d.Cluster.Ref)
	}
	return nil
}

func clusterStorageDefault(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 1); err != nil {
		return err
	}
	backend := cmd.Args().First()
	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()

	d, state, _, err := prepareStorageShortcut(ctx, env, cmd, r)
	if err != nil {
		return err
	}
	if backend != "local" {
		if _, ok := d.Cluster.Storage.BackendProvider(backend); !ok {
			if sp, found := storageProviderSpecByName(orchestratorForCheck(env).Capabilities().StorageProviders, backend); found && !sp.BuiltIn {
				return fmt.Errorf("storage backend %s is not configured on %s; run mooctl -c %s cluster storage set %s first", backend, d.Cluster.Ref, d.Cluster.Ref, backend)
			}
			return fmt.Errorf("unknown storage backend %q (enabled: %s)", backend, strings.Join(d.Cluster.Storage.EnabledBackends(), ", "))
		}
	}

	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	}

	connecting := r.Step("Connecting to " + d.Cluster.Ref)
	cpPlanConn, err := dialNode(ctx, env, cp)
	if err != nil {
		connecting.Fail()
		return err
	}
	orchPlan, err := orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpPlanConn)
	if err != nil {
		cpPlanConn.Close()
		connecting.Fail()
		return err
	}
	wantStorage := d.Cluster.Storage
	wantStorage.Default = backend
	if err := checkStorageCapabilities(orchPlan, wantStorage); err != nil {
		cpPlanConn.Close()
		connecting.Fail()
		return err
	}
	specs := orchPlan.Capabilities().StorageProviders
	liveState, err := orchPlan.ClusterState(ctx)
	cpPlanConn.Close()
	if err != nil {
		connecting.Fail()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("reading cluster state: %w", err)
	}
	if err := checkLiveNonStorageDrift(d, state, liveState); err != nil {
		connecting.Fail()
		return err
	}
	if err := checkLiveStorageDrift(d, state, liveState, specs, backend == "local"); err != nil {
		connecting.Fail()
		return err
	}
	connecting.Done()

	if d.Cluster.Storage.EffectiveDefault() == backend {
		fmt.Fprintf(env.Stdout, "Default storage backend for %s is already %s\n", d.Cluster.Ref, backend)
		return nil
	}

	beforeStorage := d.Cluster.Storage
	beforeStateStorage := maps.Clone(state.Storage)
	plan := clusterPlan{
		Ref:    d.Cluster.Ref,
		Engine: d.Cluster.Engine,
		Storage: &plannedStorageChange{
			Lines: []string{fmt.Sprintf("~ default: %s -> %s", d.Cluster.Storage.EffectiveDefault(), backend)},
		},
	}
	if err := confirmPlan(ctx, env, cmd, formatClusterPlan(plan)); err != nil {
		return err
	}

	checking := r.Step("Checking " + d.Cluster.Ref)
	checkingEnded := false
	failChecking := func() {
		if !checkingEnded {
			checking.Fail()
			checkingEnded = true
		}
	}
	doneChecking := func() {
		if !checkingEnded {
			checking.Done()
			checkingEnded = true
		}
	}
	defer failChecking()
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		return err
	}
	defer cpClient.Close()
	op, ctx, err := begin(ctx, env, d.Path, remoteHost{cpClient}, true)
	if err != nil {
		return err
	}
	defer op.release()
	if d, err = clusterdir.Open(d.Path); err != nil {
		return err
	}
	if _, err := checkApplyGitTree(ctx, d.Path, d.Cluster.Ref, false); err != nil {
		return err
	}
	if repo, rerr := gitrepo.Open(ctx, d.Path); rerr == nil {
		if expectedRef := expectedClusterRef(ctx, env, d.Path, repo); expectedRef != "" && d.Cluster.Ref != expectedRef {
			return fmt.Errorf("cluster.yaml ref %q cannot be changed away from the cluster directory's ref %q", d.Cluster.Ref, expectedRef)
		}
	}
	if err := sameControlPlane(d, cp); err != nil {
		return err
	}
	stateNow, hasStateNow, err := d.State()
	if err != nil {
		return err
	}
	if err := checkClusterVsStateDrift(d, stateNow, hasStateNow); err != nil {
		return err
	}
	if !d.Cluster.Storage.Equal(beforeStorage) || !maps.Equal(stateNow.Storage, beforeStateStorage) {
		return fmt.Errorf("%s's storage configuration changed in the remote meanwhile; run again", d.Cluster.Ref)
	}
	orch, err := orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpClient)
	if err != nil {
		return err
	}
	liveNow, err := orch.ClusterState(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("reading cluster state: %w", err)
	}
	if err := checkLiveNonStorageDrift(d, stateNow, liveNow); err != nil {
		return err
	}
	if err := checkLiveStorageDrift(d, stateNow, liveNow, orch.Capabilities().StorageProviders, backend == "local"); err != nil {
		return err
	}
	doneChecking()

	if err := d.SetStorageDefault(backend); err != nil {
		return err
	}
	if err := op.finishFiles(ctx, "cluster storage default "+backend, remoteHost{cpClient}, clusterCommitPaths...); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Default storage backend for %s: %s\n", d.Cluster.Ref, backend)
	return nil
}

func clusterStorageRemove(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 1); err != nil {
		return err
	}
	name := cmd.Args().First()
	if name == "local" {
		return errors.New("the local storage backend cannot be removed")
	}
	forceProvider := cmd.Bool("provider")

	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()

	d, state, hasState, err := prepareStorageShortcut(ctx, env, cmd, r)
	if err != nil {
		return err
	}

	_, isProvider := d.Cluster.Storage.Providers[name]
	ownerProv, isBackend := d.Cluster.Storage.BackendProvider(name)

	removeSingleBackend := false
	targetProv := ""
	switch {
	case forceProvider:
		if !isProvider {
			if isBackend {
				return fmt.Errorf("%q is a storage backend of provider %s, not a storage provider; omit --provider to remove the backend or pass %s", name, ownerProv, ownerProv)
			}
			return fmt.Errorf("cluster %s has no %s storage provider", d.Cluster.Ref, name)
		}
		targetProv = name
	case isBackend:
		pCfg := d.Cluster.Storage.Providers[ownerProv]
		if len(pCfg.BackendNames(ownerProv)) > 1 {
			removeSingleBackend = true
			targetProv = ownerProv
		} else {
			targetProv = ownerProv
		}
	case isProvider:
		targetProv = name
	default:
		return fmt.Errorf("cluster %s has no %s storage backend or provider", d.Cluster.Ref, name)
	}

	def := d.Cluster.Storage.EffectiveDefault()
	if removeSingleBackend {
		if def == name {
			return fmt.Errorf("cannot remove %s while it is the default storage backend; run mooctl -c %s cluster storage default local first", name, d.Cluster.Ref)
		}
	} else {
		if defOwner, ok := d.Cluster.Storage.BackendProvider(def); ok && defOwner == targetProv {
			if def == targetProv {
				return fmt.Errorf("cannot remove %s while it is the default storage backend; run mooctl -c %s cluster storage default local first", targetProv, d.Cluster.Ref)
			}
			return fmt.Errorf("cannot remove %s while its backend %s is the default storage backend; run mooctl -c %s cluster storage default local first", targetProv, def, d.Cluster.Ref)
		}
	}

	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	}

	removedProvCfg := d.Cluster.Storage.Providers[targetProv]
	wantStorage := d.Cluster.Storage.Clone()
	if removeSingleBackend {
		p := wantStorage.Providers[targetProv]
		delete(p.Backends, name)
		wantStorage.Providers[targetProv] = p
	} else {
		delete(wantStorage.Providers, targetProv)
	}

	connecting := r.Step("Connecting to " + d.Cluster.Ref)
	cpPlanConn, err := dialNode(ctx, env, cp)
	if err != nil {
		connecting.Fail()
		return err
	}
	orchPlan, err := orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpPlanConn)
	if err != nil {
		cpPlanConn.Close()
		connecting.Fail()
		return err
	}
	liveSpecs := orchPlan.Capabilities().StorageProviders
	liveState, err := orchPlan.ClusterState(ctx)
	cpPlanConn.Close()
	if err != nil {
		connecting.Fail()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("reading cluster state: %w", err)
	}
	if err := checkLiveNonStorageDrift(d, state, liveState); err != nil {
		connecting.Fail()
		return err
	}
	if err := checkLiveStorageDriftWithPolicy(d, state, liveState, liveSpecs, "", false, targetProv); err != nil {
		connecting.Fail()
		return err
	}
	connecting.Done()

	if liveProv, ok := findStorageState(liveState.Storage, targetProv); ok {
		if removeSingleBackend {
			if lb, found := findStorageBackendState(liveProv, name); found && len(lb.InUseBy) > 0 {
				return fmt.Errorf("storage backend %s is in use by %s; remove those volumes first", name, strings.Join(lb.InUseBy, ", "))
			}
		} else if inUse := providerInUseRefs(liveProv); len(inUse) > 0 {
			return fmt.Errorf("storage provider %s is in use by %s; remove those volumes first", targetProv, strings.Join(inUse, ", "))
		}
	}

	wantCluster := d.Cluster
	wantCluster.Storage = wantStorage
	wantVersions, err := loadAndResolveClusterVersions(env, wantCluster, state, hasState)
	if err != nil {
		return err
	}
	desiredCfg, _, secretPath, secretsBefore, hadSecretFile, err := resolveClusterStorageSecrets(env, cmd, d, wantStorage, wantVersions.Storage, liveSpecs)
	if err != nil {
		return err
	}

	storagePlan, err := buildStoragePlan(wantStorage, desiredCfg, liveSpecs, d.Cluster.Storage.EffectiveDefault(), liveState, true, nil)
	if err != nil {
		return err
	}
	if storagePlan == nil {
		planLine := fmt.Sprintf("- %s: removed", targetProv)
		if removeSingleBackend {
			planLine = fmt.Sprintf("- %s/%s: removed", targetProv, name)
		}
		storagePlan = &plannedStorageChange{
			Lines:          []string{planLine},
			Config:         desiredCfg,
			NeedsReconcile: false,
		}
	}
	beforeStorage := d.Cluster.Storage
	beforeStateStorage := maps.Clone(state.Storage)
	plan := clusterPlan{
		Ref:     d.Cluster.Ref,
		Engine:  d.Cluster.Engine,
		Storage: storagePlan,
	}
	if err := confirmPlan(ctx, env, cmd, formatClusterPlan(plan)); err != nil {
		return err
	}

	checking := r.Step("Checking " + d.Cluster.Ref)
	checkingEnded := false
	failChecking := func() {
		if !checkingEnded {
			checking.Fail()
			checkingEnded = true
		}
	}
	doneChecking := func() {
		if !checkingEnded {
			checking.Done()
			checkingEnded = true
		}
	}
	defer failChecking()

	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		return err
	}
	defer cpClient.Close()
	op, ctx, err := begin(ctx, env, d.Path, remoteHost{cpClient}, true)
	if err != nil {
		return err
	}
	defer op.release()
	if d, err = clusterdir.Open(d.Path); err != nil {
		return err
	}
	if _, err := checkApplyGitTree(ctx, d.Path, d.Cluster.Ref, false); err != nil {
		return err
	}
	if repo, rerr := gitrepo.Open(ctx, d.Path); rerr == nil {
		if expectedRef := expectedClusterRef(ctx, env, d.Path, repo); expectedRef != "" && d.Cluster.Ref != expectedRef {
			return fmt.Errorf("cluster.yaml ref %q cannot be changed away from the cluster directory's ref %q", d.Cluster.Ref, expectedRef)
		}
	}
	if err := sameControlPlane(d, cp); err != nil {
		return err
	}
	stateNow, hasStateNow, err := d.State()
	if err != nil {
		return err
	}
	if err := checkClusterVsStateDrift(d, stateNow, hasStateNow); err != nil {
		return err
	}
	if !d.Cluster.Storage.Equal(beforeStorage) || !maps.Equal(stateNow.Storage, beforeStateStorage) {
		return fmt.Errorf("%s's storage configuration changed in the remote meanwhile; run again", d.Cluster.Ref)
	}
	if secretPath != "" {
		afterResolved, afterExists, err := clusterSecretStorePath(d)
		if err != nil {
			return err
		}
		if afterExists != hadSecretFile || afterResolved.path != secretPath {
			return fmt.Errorf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref)
		}
		if hadSecretFile {
			rawAfter, err := os.ReadFile(afterResolved.path)
			if err != nil {
				return err
			}
			if !bytes.Equal(secretsBefore, rawAfter) {
				return fmt.Errorf("%s's secrets changed in the remote meanwhile; run again", d.Cluster.Ref)
			}
		}
	}
	orch, err := orchestratorOf(env, d.Cluster, cp.PrivateAddress, cpClient)
	if err != nil {
		return err
	}
	liveNow, err := orch.ClusterState(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("reading cluster state: %w", err)
	}
	if err := checkLiveNonStorageDrift(d, stateNow, liveNow); err != nil {
		return err
	}
	if err := checkLiveStorageDriftWithPolicy(d, stateNow, liveNow, orch.Capabilities().StorageProviders, "", false, targetProv); err != nil {
		return err
	}
	doneChecking()

	if storagePlan.NeedsReconcile {
		if err := reconcileStorageStage(ctx, r, orch, storagePlan.Config); err != nil {
			return err
		}
	}

	storeRel := "secrets/cluster.enc.yaml"
	if resolved, _, rerr := clusterSecretStorePath(d); rerr == nil && resolved.relPath != "" {
		storeRel = resolved.relPath
	}

	if removeSingleBackend {
		if err := d.RemoveStorageBackend(targetProv, name); err != nil {
			return err
		}
	} else {
		if err := d.RemoveStorageProvider(targetProv); err != nil {
			return err
		}
		if err := d.UpdateState(func(s *clusterdir.State) error {
			delete(s.Storage, targetProv)
			return nil
		}); err != nil {
			return err
		}
	}
	if err := op.finishFiles(ctx, "cluster storage remove "+name, remoteHost{cpClient}, clusterCommitPaths...); err != nil {
		return err
	}

	if removeSingleBackend {
		fmt.Fprintf(env.Stdout, "Removed %s storage backend from %s\n", name, d.Cluster.Ref)
		return nil
	}
	if !forceProvider && len(removedProvCfg.Backends) == 0 {
		fmt.Fprintf(env.Stdout, "Removed %s storage backend from %s\n", targetProv, d.Cluster.Ref)
	} else {
		fmt.Fprintf(env.Stdout, "Removed %s storage provider from %s\n", targetProv, d.Cluster.Ref)
	}
	remainingSecrets := wantStorage.SecretNames()
	for _, sk := range removedProvCfg.SecretNames() {
		if slices.Contains(remainingSecrets, sk) {
			continue
		}
		fmt.Fprintf(env.Stdout, "Secret %s was left in %s; remove it with: mooctl -c %s secret unset cluster %s\n",
			tui.Clean(sk), tui.Clean(storeRel), tui.Clean(d.Cluster.Ref), tui.Clean(sk))
	}
	return nil
}

func reconcileStorageStage(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, cfg model.StorageConfig) error {
	tell, end := telling(r, func(s orchestrator.Step) string {
		switch s {
		case orchestrator.Applying:
			return "Applying storage"
		case orchestrator.WaitingForReady:
			return "Waiting for storage to be ready"
		case orchestrator.Removing:
			return "Removing storage"
		}
		return "Reconciling storage"
	})
	err := orch.ReconcileStorage(ctx, cfg, tell)
	end(err)
	return err
}

func checkLiveStorageDrift(d *clusterdir.Dir, state clusterdir.State, live model.ClusterState, specs []model.StorageProviderSpec, allowNotReady bool) error {
	return checkLiveStorageDriftWithPolicy(d, state, live, specs, "", allowNotReady, "")
}

func checkLiveOtherStorageDrift(d *clusterdir.Dir, state clusterdir.State, live model.ClusterState, specs []model.StorageProviderSpec, excludeProv string) error {
	return checkLiveStorageDriftWithPolicy(d, state, live, specs, excludeProv, false, "")
}

func checkLiveStorageDriftWithPolicy(
	d *clusterdir.Dir,
	state clusterdir.State,
	live model.ClusterState,
	specs []model.StorageProviderSpec,
	excludeProv string,
	allowNotReadyAll bool,
	allowNotReadyProv string,
) error {
	driftErr := fmt.Errorf("cluster.yaml has unapplied storage drift; run mooctl -c %s cluster apply first", d.Cluster.Ref)
	specByName := storageProviderSpecIndex(specs)

	liveByName := map[string]model.StorageProviderState{}
	for _, ls := range live.Storage {
		if isBuiltInStorageProvider(ls.Name, specByName) || ls.Name == excludeProv {
			continue
		}
		liveByName[ls.Name] = ls
	}
	wantProvCount := 0
	for prov := range d.Cluster.Storage.Providers {
		if prov == excludeProv {
			continue
		}
		wantProvCount++
	}
	if len(liveByName) != wantProvCount {
		return driftErr
	}
	for prov, ver := range state.Storage {
		if ver == "" || prov == excludeProv {
			continue
		}
		if _, ok := d.Cluster.Storage.Providers[prov]; !ok {
			return driftErr
		}
	}
	defs := defaults.Load()
	for _, provName := range slices.Sorted(maps.Keys(d.Cluster.Storage.Providers)) {
		if provName == excludeProv {
			continue
		}
		want := d.Cluster.Storage.Providers[provName]
		liveProv, ok := liveByName[provName]
		if !ok {
			return driftErr
		}
		allowNotReady := allowNotReadyAll || provName == allowNotReadyProv
		if !allowNotReady && !liveProv.Ready {
			return driftErr
		}
		sp := specByName[provName]
		wantVer := state.Storage[provName]
		if sp.Versioned {
			wantVer = cmp.Or(want.Version, state.Storage[provName], defs.Storage[d.Cluster.Engine.Type][provName])
		}
		if wantVer != "" && liveProv.Version != wantVer {
			return driftErr
		}
		wantProvOpts := nonEmptyMap(sp.EffectiveProviderOptions(rawProviderOptions(want, sp)))
		liveProvOpts := nonEmptyMap(sp.EffectiveProviderOptions(liveProv.Options))
		if !maps.Equal(wantProvOpts, liveProvOpts) {
			return driftErr
		}

		wantBackNames := want.BackendNames(provName)
		liveBacks := make(map[string]model.StorageBackendState, len(liveProv.Backends))
		for _, lb := range liveProv.Backends {
			liveBacks[lb.Name] = lb
		}
		if len(wantBackNames) != len(liveBacks) {
			return driftErr
		}
		for _, bn := range wantBackNames {
			lb, ok := liveBacks[bn]
			if !ok {
				return driftErr
			}
			if !allowNotReady && !lb.Ready {
				return driftErr
			}
			wantBackOpts := nonEmptyMap(sp.EffectiveBackendOptions(rawBackendOptions(want, bn, sp)))
			liveBackOpts := nonEmptyMap(lb.Options)
			if !maps.Equal(wantBackOpts, liveBackOpts) {
				return driftErr
			}
		}
	}
	return nil
}

func declaredStorageStates(s clusterdir.Storage) []model.StorageProviderState {
	out := []model.StorageProviderState{{
		Name:     "local",
		Ready:    true,
		Backends: []model.StorageBackendState{{Name: "local", Ready: true}},
	}}
	for _, prov := range slices.Sorted(maps.Keys(s.Providers)) {
		p := s.Providers[prov]
		var backends []model.StorageBackendState
		for _, bn := range p.BackendNames(prov) {
			var opts map[string]string
			if len(p.Backends) > 0 {
				opts = maps.Clone(p.Backends[bn])
			}
			backends = append(backends, model.StorageBackendState{
				Name:    bn,
				Options: opts,
				Ready:   true,
			})
		}
		out = append(out, model.StorageProviderState{
			Name:     prov,
			Version:  p.Version,
			Options:  maps.Clone(p.Values),
			Ready:    true,
			Backends: backends,
		})
	}
	return out
}
