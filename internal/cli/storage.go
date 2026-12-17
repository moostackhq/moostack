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
	"slices"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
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

func formatOptionDisplay(opt *model.StorageOptionSpec, key, val string) string {
	if cluster.IsPEMOptionValue(opt, val) {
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

func collectOptionFlagOverrides(cmd *cli.Command, specs []model.StorageOptionSpec) (vals map[string]string, isSet map[string]bool, err error) {
	vals = map[string]string{}
	isSet = map[string]bool{}
	for _, opt := range specs {
		flagName := kebabName(opt.Name)
		if !cmd.IsSet(flagName) {
			continue
		}
		isSet[opt.Name] = true
		raw := cmd.String(flagName)
		if raw == "" {
			if opt.Required {
				return nil, nil, fmt.Errorf("--%s is required and cannot be empty", flagName)
			}
			vals[opt.Name] = ""
			continue
		}
		if opt.Kind == model.StorageOptionPEM {
			parsed, err := readPEMOptionFile(flagName, raw)
			if err != nil {
				return nil, nil, err
			}
			vals[opt.Name] = parsed
			continue
		}
		if err := opt.ValidateValue(raw); err != nil {
			return nil, nil, fmt.Errorf("--%s: %w", flagName, err)
		}
		vals[opt.Name] = raw
	}
	return vals, isSet, nil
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

	provVals, provSet, err := collectOptionFlagOverrides(cmd, sp.ProviderOptions)
	if err != nil {
		return err
	}
	backVals, backSet, err := collectOptionFlagOverrides(cmd, sp.BackendOptions)
	if err != nil {
		return err
	}
	creds := make(map[string]cluster.CredentialInput, len(sp.Credentials))
	for _, cred := range sp.Credentials {
		secFlag := kebabName(cred.Name) + "-secret"
		stdinFlag := kebabName(cred.Name) + "-stdin"
		ci := cluster.CredentialInput{
			ExplicitKey: cmd.IsSet(secFlag),
			FromStdin:   cmd.Bool(stdinFlag),
		}
		if ci.ExplicitKey {
			ci.SecretKey = cmd.String(secFlag)
			if err := model.CheckEnvName(ci.SecretKey); err != nil {
				return fmt.Errorf("--%s: %w", secFlag, err)
			}
		}
		creds[cred.Name] = ci
	}

	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()

	d, err := openCluster(env, rootCmd)
	if err != nil {
		return err
	}

	var term terminal.Terminal
	var closeTerm func()
	termTried := false
	ensureTerm := func() terminal.Terminal {
		if !termTried {
			termTried = true
			term, closeTerm = openTerminal(env)
		}
		return term
	}
	finishTerm := func() {
		if closeTerm != nil {
			closeTerm()
			closeTerm = nil
			term = nil
		}
		termTried = false
	}
	defer finishTerm()

	kCache := secretstore.NewKeyCache()
	secretAdapter := &lazyTermSecretStore{
		env:        env,
		cmd:        rootCmd,
		kCache:     kCache,
		ensureTerm: ensureTerm,
	}
	rec, err := newClusterReconciler(env, secretAdapter)
	if err != nil {
		return err
	}
	tell := tuiEventAdapter(r)
	plan, err := rec.PlanChange(ctx, d.Path, cluster.StorageSet{
		Provider:           sp.Name,
		Backend:            backendFlag,
		BackendSet:         backendFlagSet,
		ProviderOptions:    provVals,
		ProviderOptionsSet: provSet,
		BackendOptions:     backVals,
		BackendOptionsSet:  backSet,
		MakeDefault:        cmd.Bool("default"),
		Credentials:        creds,
		ResolveCredential: func(ctx context.Context, q cluster.CredentialQuery) (string, bool, error) {
			var promptTerm terminal.Terminal
			if !q.FromStdin && (env.Stdin == nil || isTerminal(env.Stdin)) {
				promptTerm = ensureTerm()
			}
			return readStorageCredentialInput(
				ctx, env, promptTerm, q.Spec, q.SecretKey, q.ClusterRef,
				q.FromStdin, q.HasExisting, q.ExplicitKey, q.StoreRel,
			)
		},
	}, tell)
	finishTerm()
	if err != nil {
		return formatClusterError(err)
	}
	if plan.IsNoOp() {
		out, err := rec.Apply(ctx, plan, tell)
		if err != nil {
			return formatApplyError(out, err)
		}
		if out.ProviderOnlyUpdate {
			fmt.Fprintf(env.Stdout, "Storage provider %s on %s is already up to date\n", out.TargetProvider, out.Ref)
		} else {
			fmt.Fprintf(env.Stdout, "Storage backend %s on %s is already up to date\n", out.TargetBackend, out.Ref)
		}
		return nil
	}
	if err := confirmPlan(ctx, env, cmd, formatClusterPlan(plan)); err != nil {
		return err
	}
	out, err := rec.Apply(ctx, plan, tell)
	if out.CreatedSecretStore {
		fmt.Fprint(env.Stderr, secretstore.LossWarning)
	}
	if err != nil {
		return formatApplyError(out, err)
	}
	if out.ProviderOnlyUpdate {
		fmt.Fprintf(env.Stdout, "Configured %s storage provider on %s\n", out.TargetProvider, out.Ref)
	} else {
		fmt.Fprintf(env.Stdout, "Configured %s storage backend on %s\n", out.TargetBackend, out.Ref)
	}
	return nil
}

type lazyTermSecretStore struct {
	env        Env
	cmd        *cli.Command
	kCache     *secretstore.KeyCache
	ensureTerm func() terminal.Terminal
}

func (s *lazyTermSecretStore) Snapshot(dir, ref string) (cluster.SecretSnapshot, error) {
	return newCLIClusterSecretStore(s.env, s.cmd, nil, s.kCache).Snapshot(dir, ref)
}

func (s *lazyTermSecretStore) Unlock(dir, ref string) (cluster.UnlockedSecretStore, error) {
	return newCLIClusterSecretStoreWithTerm(s.env, s.cmd, s.ensureTerm(), s.kCache).Unlock(dir, ref)
}

func (s *lazyTermSecretStore) PrepareCreate(dir, ref string) (cluster.SecretStoreCreator, error) {
	return newCLIClusterSecretStoreWithTerm(s.env, s.cmd, s.ensureTerm(), s.kCache).PrepareCreate(dir, ref)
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

	d, err := openCluster(env, cmd)
	if err != nil {
		return err
	}
	rec, err := newClusterReconciler(env, nil)
	if err != nil {
		return err
	}
	tell := tuiEventAdapter(r)
	plan, err := rec.PlanChange(ctx, d.Path, cluster.StorageDefault{Backend: backend}, tell)
	if err != nil {
		return formatClusterError(err)
	}
	if plan.IsNoOp() {
		fmt.Fprintf(env.Stdout, "Default storage backend for %s is already %s\n", plan.Ref, backend)
		return nil
	}
	if err := confirmPlan(ctx, env, cmd, formatClusterPlan(plan)); err != nil {
		return err
	}
	out, err := rec.Apply(ctx, plan, tell)
	if err != nil {
		return formatApplyError(out, err)
	}
	fmt.Fprintf(env.Stdout, "Default storage backend for %s: %s\n", out.Ref, backend)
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

	d, err := openCluster(env, cmd)
	if err != nil {
		return err
	}
	rec, err := newClusterReconciler(env, newCLIClusterSecretStore(env, cmd, nil, nil))
	if err != nil {
		return err
	}
	tell := tuiEventAdapter(r)
	plan, err := rec.PlanChange(ctx, d.Path, cluster.StorageRemove{
		Name:          name,
		ForceProvider: forceProvider,
	}, tell)
	if err != nil {
		return formatClusterError(err)
	}
	if err := confirmPlan(ctx, env, cmd, formatClusterPlan(plan)); err != nil {
		return err
	}
	out, err := rec.Apply(ctx, plan, tell)
	if err != nil {
		return formatApplyError(out, err)
	}
	if out.RemovedBackendOnly {
		fmt.Fprintf(env.Stdout, "Removed %s storage backend from %s\n", out.TargetBackend, out.Ref)
		return nil
	}
	if out.RemovedShorthand {
		fmt.Fprintf(env.Stdout, "Removed %s storage backend from %s\n", out.TargetProvider, out.Ref)
	} else {
		fmt.Fprintf(env.Stdout, "Removed %s storage provider from %s\n", out.TargetProvider, out.Ref)
	}
	for _, sk := range out.LeftoverSecrets {
		fmt.Fprintf(env.Stdout, "Secret %s was left in %s; remove it with: mooctl -c %s secret unset cluster %s\n",
			tui.Clean(sk), tui.Clean(out.SecretStoreRel), tui.Clean(out.Ref), tui.Clean(sk))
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
