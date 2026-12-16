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

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/terminal"
	"github.com/moostackhq/moostack/internal/tui"
)

const defaultHetznerTokenKey = "HCLOUD_TOKEN"

func storageCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:  "storage",
		Usage: "list or manage cluster storage backends",
		Action: func(ctx context.Context, cmd *cli.Command) error {
			return clusterStorageList(env, cmd)
		},
		Commands: []*cli.Command{
			{
				Name:      "set",
				Usage:     "configure or update a cluster storage backend",
				ArgsUsage: "<backend>",
				Action: func(ctx context.Context, cmd *cli.Command) error {
					if cmd.NArg() == 0 {
						return fmt.Errorf("%s needs a storage backend (e.g. hetzner); see --help", cmd.FullName())
					}
					if cmd.Args().First() == "local" {
						return errors.New("the local storage backend is always enabled and needs no configuration")
					}
					return fmt.Errorf("storage backend %q isn't supported", cmd.Args().First())
				},
				Commands: []*cli.Command{
					{
						Name:  "hetzner",
						Usage: "configure or update the Hetzner Cloud storage backend",
						Flags: []cli.Flag{
							&cli.StringFlag{Name: "fs", Usage: "filesystem type for new volumes (ext4 or xfs)"},
							&cli.BoolFlag{Name: "default", Usage: "make hetzner the default storage backend"},
							&cli.BoolFlag{Name: "token-stdin", Usage: "read the Hetzner Cloud API token from stdin"},
							&cli.StringFlag{Name: "token-key", Usage: "secret key name in secrets/cluster.enc.yaml (default: HCLOUD_TOKEN)"},
							&cli.StringFlag{Name: "endpoint", Usage: "custom https:// Hetzner Cloud API URL"},
							&cli.StringFlag{Name: "ca", Usage: "file of PEM CA certificate(s) for --endpoint"},
							yesFlag(),
						},
						Action: func(ctx context.Context, cmd *cli.Command) error {
							return clusterStorageSetHetzner(ctx, env, cmd)
						},
					},
				},
			},
			{
				Name:      "default",
				Usage:     "set the default cluster storage backend",
				ArgsUsage: "<local|hetzner>",
				Flags: []cli.Flag{
					yesFlag(),
				},
				Action: func(ctx context.Context, cmd *cli.Command) error {
					return clusterStorageDefault(ctx, env, cmd)
				},
			},
			{
				Name:      "remove",
				Usage:     "remove a cluster storage backend",
				ArgsUsage: "<backend>",
				Flags: []cli.Flag{
					yesFlag(),
				},
				Action: func(ctx context.Context, cmd *cli.Command) error {
					return clusterStorageRemove(ctx, env, cmd)
				},
			},
		},
	}
}

func clusterStorageList(env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 0); err != nil {
		return err
	}
	d, err := openCluster(env, cmd)
	if err != nil {
		return err
	}
	def := d.Cluster.Storage.EffectiveDefault()
	localLine := "local"
	if def == "local" {
		localLine += " (default)"
	}
	fmt.Fprintln(env.Stdout, localLine)
	if h := d.Cluster.Storage.Hetzner; h != nil {
		name := "hetzner"
		if def == "hetzner" {
			name += " (default)"
		}
		parts := []string{name, "fs=" + tui.Clean(h.EffectiveFS()), "token=" + tui.Clean(h.Token)}
		if h.Endpoint != "" {
			parts = append(parts, "endpoint="+tui.Clean(h.Endpoint))
		}
		if h.CA != "" {
			parts = append(parts, "ca=configured")
		}
		fmt.Fprintln(env.Stdout, strings.Join(parts, "  "))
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
	supported := orch.Capabilities().StorageBackends
	for _, name := range storage.EnabledBackends() {
		if !slices.Contains(supported, name) {
			return fmt.Errorf("storage backend %q isn't supported by this cluster engine", name)
		}
	}
	if def := storage.EffectiveDefault(); !slices.Contains(supported, def) {
		return fmt.Errorf("storage backend %q isn't supported by this cluster engine", def)
	}
	return nil
}

func resolveClusterStorageSecrets(
	env Env,
	cmd *cli.Command,
	d *clusterdir.Dir,
	storage clusterdir.Storage,
	hcPin *clusterdir.HetznerCSIState,
) (cfg model.StorageConfig, secretRel, secretPath string, rawBefore []byte, hadFile bool, err error) {
	cfg = model.StorageConfig{
		Default:  storage.EffectiveDefault(),
		Backends: []model.StorageBackend{{Name: "local"}},
	}
	if storage.Hetzner == nil {
		return cfg, "", "", nil, false, nil
	}
	secretKey, ok := storage.HetznerTokenSecret()
	if !ok {
		return model.StorageConfig{}, "", "", nil, false, errors.New("storage: hetzner: token must be a ${secrets.<NAME>} reference")
	}
	resolved, exists, err := clusterSecretStorePath(d)
	if err != nil {
		return model.StorageConfig{}, "", "", nil, false, err
	}
	if !exists {
		return model.StorageConfig{}, "", "", nil, false, fmt.Errorf(
			"cluster.yaml references ${secrets.%s}, but %s does not exist; create it with mooctl -c %s secret init cluster",
			secretKey, resolved.relPath, d.Cluster.Ref,
		)
	}
	rawBefore, err = os.ReadFile(resolved.path)
	if err != nil {
		return model.StorageConfig{}, "", "", nil, false, err
	}
	t, closeTerm := openTerminal(env)
	defer closeTerm()
	opts := keyOptions(env, cmd, t, secretstore.NewKeyCache())
	store, err := secretstore.Unlock(resolved.path, opts)
	if err != nil {
		return model.StorageConfig{}, "", "", nil, false, fmt.Errorf("unlocking %s: %w", resolved.relPath, err)
	}
	sec, err := store.Get(secretKey)
	if err != nil {
		if errors.Is(err, secretstore.ErrNotFound) {
			return model.StorageConfig{}, "", "", nil, false, fmt.Errorf(
				"secret %q not found in %s; set it with mooctl -c %s secret set cluster %s",
				secretKey, resolved.relPath, d.Cluster.Ref, secretKey,
			)
		}
		return model.StorageConfig{}, "", "", nil, false, err
	}
	if sec.Value == "" {
		return model.StorageConfig{}, "", "", nil, false, fmt.Errorf("secret %q in %s is empty", secretKey, resolved.relPath)
	}
	hb := model.StorageBackend{
		Name:        "hetzner",
		FS:          storage.Hetzner.EffectiveFS(),
		Endpoint:    storage.Hetzner.Endpoint,
		CA:          storage.Hetzner.CA,
		SecretHash:  model.StorageSecretHash(sec.Value),
		Credentials: map[string]string{"token": sec.Value},
	}
	if hcPin != nil {
		hb.Version = hcPin.Version
		hb.Images = hcPin.Images.ToMap()
	}
	cfg.Backends = append(cfg.Backends, hb)
	return cfg, resolved.relPath, resolved.path, rawBefore, true, nil
}

func findStorageState(storage []model.StorageState, name string) (model.StorageState, bool) {
	for _, s := range storage {
		if s.Name == name {
			return s, true
		}
	}
	return model.StorageState{}, false
}

func buildStoragePlan(
	desired clusterdir.Storage,
	desiredCfg model.StorageConfig,
	fromDefault string,
	liveState model.ClusterState,
	hasLive bool,
	secretNotice string,
	forcePinReconcile bool,
) (*plannedStorageChange, error) {
	liveHetzner, hasLiveHetzner := model.StorageState{}, false
	if hasLive {
		liveHetzner, hasLiveHetzner = findStorageState(liveState.Storage, "hetzner")
	}

	if desired.Hetzner == nil && hasLiveHetzner && len(liveHetzner.InUseBy) > 0 {
		return nil, fmt.Errorf(
			"storage backend hetzner is in use by %s; remove those volumes first",
			strings.Join(liveHetzner.InUseBy, ", "),
		)
	}

	var lines []string
	needsReconcile := false

	if fromDefault == "" {
		fromDefault = "local"
	}
	if toDefault := desired.EffectiveDefault(); fromDefault != toDefault {
		lines = append(lines, fmt.Sprintf("~ default: %s -> %s", fromDefault, toDefault))
	}

	switch {
	case desired.Hetzner != nil && !hasLiveHetzner:
		needsReconcile = true
		details := []string{"fs=" + desired.Hetzner.EffectiveFS()}
		if desired.Hetzner.Endpoint != "" {
			details = append(details, "endpoint="+desired.Hetzner.Endpoint)
		}
		if desired.Hetzner.CA != "" {
			details = append(details, "ca=configured")
		}
		lines = append(lines, fmt.Sprintf("+ hetzner: enabled (%s)", strings.Join(details, ", ")))
		if secretNotice != "" {
			lines = append(lines, secretNotice)
		}

	case desired.Hetzner == nil && hasLiveHetzner:
		needsReconcile = true
		lines = append(lines, "- hetzner: removed")

	case desired.Hetzner != nil && hasLiveHetzner:
		var hb model.StorageBackend
		for _, b := range desiredCfg.Backends {
			if b.Name == "hetzner" {
				hb = b
				break
			}
		}
		if !liveHetzner.Ready {
			needsReconcile = true
			lines = append(lines, "~ hetzner: reconcile (not ready)")
		}
		if liveHetzner.FS != hb.FS {
			needsReconcile = true
			fromFS := liveHetzner.FS
			if fromFS == "" {
				fromFS = "unknown"
			}
			lines = append(lines, fmt.Sprintf("~ hetzner: fs %s -> %s", fromFS, hb.FS))
		}
		if liveHetzner.Endpoint != hb.Endpoint {
			needsReconcile = true
			fromEP, toEP := liveHetzner.Endpoint, hb.Endpoint
			if fromEP == "" {
				fromEP = "default"
			}
			if toEP == "" {
				toEP = "default"
			}
			lines = append(lines, fmt.Sprintf("~ hetzner: endpoint %s -> %s", fromEP, toEP))
		}
		if liveHetzner.CA != hb.CA {
			needsReconcile = true
			switch {
			case liveHetzner.CA == "":
				lines = append(lines, "+ hetzner: ca configured")
			case hb.CA == "":
				lines = append(lines, "- hetzner: ca removed")
			default:
				lines = append(lines, "~ hetzner: ca updated")
			}
		}
		if liveHetzner.SecretHash != hb.SecretHash {
			needsReconcile = true
			lines = append(lines, "~ hetzner: token updated")
		}
		liveHasPins := liveHetzner.Version != "" || len(liveHetzner.Images) > 0
		if hb.Version != "" && (liveHasPins || forcePinReconcile) {
			if !sameLiveComponentVersion(liveHetzner.Version, hb.Version) {
				needsReconcile = true
				lines = append(lines, fmt.Sprintf("~ hetzner_csi: %s -> %s", cmp.Or(liveHetzner.Version, "unknown"), hb.Version))
			} else if len(hb.Images) > 0 && !maps.Equal(liveHetzner.Images, hb.Images) {
				needsReconcile = true
				lines = append(lines, fmt.Sprintf("~ hetzner_csi: %s (images updated)", hb.Version))
			}
		}
		if secretNotice != "" && (needsReconcile || len(lines) > 0) {
			lines = append(lines, secretNotice)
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

func readHetznerTokenInput(ctx context.Context, env Env, t terminal.Terminal, fromStdin, allowKeepExisting bool) (token string, keepExisting bool, err error) {
	if ctx.Err() != nil {
		return "", false, context.Cause(ctx)
	}
	if fromStdin {
		if env.Stdin == nil {
			return "", false, errors.New("--token-stdin requires stdin")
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
				return "", false, fmt.Errorf("reading token from stdin: %w", res.err)
			}
			data = res.data
		case <-ctx.Done():
			return "", false, context.Cause(ctx)
		}
		if len(data) > maxSecretStdinBytes {
			return "", false, fmt.Errorf("token exceeds maximum size of 1 MiB (%d bytes)", maxSecretStdinBytes)
		}
		if stripped, ok := bytes.CutSuffix(data, []byte("\r\n")); ok {
			data = stripped
		} else {
			data, _ = bytes.CutSuffix(data, []byte("\n"))
		}
		tok := string(data)
		if tok == "" {
			return "", false, errors.New("Hetzner API token from stdin is empty")
		}
		return tok, false, nil
	}

	interactive := false
	switch {
	case env.Stdin == nil:
		interactive = t != nil
	case isTerminal(env.Stdin):
		interactive = true
	}
	if !interactive || t == nil {
		if allowKeepExisting {
			return "", true, nil
		}
		return "", false, errors.New("no terminal to prompt for Hetzner API token; pass --token-stdin")
	}
	if allowKeepExisting {
		fmt.Fprint(t, "Hetzner API token (press Enter to keep existing): ")
	} else {
		fmt.Fprint(t, "Hetzner API token: ")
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
			return "", false, fmt.Errorf("reading Hetzner API token: %w", res.err)
		}
		pass = res.pass
	case <-ctx.Done():
		fmt.Fprintln(t)
		return "", false, context.Cause(ctx)
	}
	tok := string(pass)
	if tok == "" {
		if allowKeepExisting {
			return "", true, nil
		}
		return "", false, errors.New("Hetzner API token cannot be empty")
	}
	return tok, false, nil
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

func clusterStorageSetHetzner(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 0); err != nil {
		return err
	}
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
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	}

	existing := d.Cluster.Storage.Hetzner
	fsType := "ext4"
	if existing != nil && existing.FS != "" {
		fsType = existing.FS
	}
	if cmd.IsSet("fs") {
		fsType = cmd.String("fs")
		if err := clusterdir.CheckStorageFS(fsType); err != nil {
			return fmt.Errorf("--fs: %w", err)
		}
	}

	tokenKey := defaultHetznerTokenKey
	if existingKey, ok := d.Cluster.Storage.HetznerTokenSecret(); ok {
		tokenKey = existingKey
	}
	if cmd.IsSet("token-key") {
		tokenKey = cmd.String("token-key")
		if err := model.CheckEnvName(tokenKey); err != nil {
			return fmt.Errorf("--token-key: %w", err)
		}
	}

	endpoint := ""
	if existing != nil {
		endpoint = existing.Endpoint
	}
	if cmd.IsSet("endpoint") {
		endpoint = cmd.String("endpoint")
		if endpoint == "" {
			return errors.New("--endpoint is empty")
		}
		if err := clusterdir.CheckStorageEndpoint(endpoint); err != nil {
			return fmt.Errorf("--endpoint: %w", err)
		}
	}

	ca := ""
	if existing != nil {
		ca = existing.CA
	}
	if cmd.IsSet("ca") {
		file := cmd.String("ca")
		if file == "" {
			return errors.New("--ca is empty")
		}
		if endpoint == "" {
			return errors.New("--ca needs --endpoint")
		}
		f, err := os.Open(file)
		if err != nil {
			return fmt.Errorf("--ca: %w", err)
		}
		text, err := io.ReadAll(io.LimitReader(f, 4*clusterdir.MaxACMECA+1))
		f.Close()
		if err != nil {
			return fmt.Errorf("--ca: %w", err)
		}
		if ca, err = clusterdir.ParseACMECA(string(text)); err != nil {
			return fmt.Errorf("--ca: %s: %w", file, err)
		}
	}

	makeDefault := cmd.Bool("default") || d.Cluster.Storage.EffectiveDefault() == "hetzner"
	wantHetzner := clusterdir.HetznerStorage{
		Token:    "${secrets." + tokenKey + "}",
		FS:       fsType,
		Endpoint: endpoint,
		CA:       ca,
	}
	wantStorage := d.Cluster.Storage
	wantStorage.Hetzner = &wantHetzner
	if makeDefault {
		wantStorage.Default = "hetzner"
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
	connecting.Done()

	wantCluster := d.Cluster
	wantCluster.Storage = wantStorage
	wantPins, err := loadAndResolveClusterPins(env, wantCluster, state, hasState)
	if err != nil {
		return err
	}
	beforeHetznerCSI := d.Cluster.Components.HetznerCSI.Clone()
	beforeStateHetznerCSI := state.Components.HetznerCSI.Clone()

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
	kOpts := keyOptions(env, cmd, t, kCache)

	var rawBefore []byte
	var existingStore *secretstore.Store
	var existingToken string
	var hasExistingToken bool
	var selectedKey secretstore.SelectedKey

	if storeExists {
		rawBefore, err = os.ReadFile(storeResolved.path)
		if err != nil {
			return err
		}
		existingStore, err = secretstore.Unlock(storeResolved.path, kOpts)
		if err != nil {
			return fmt.Errorf("unlocking %s: %w", storeResolved.relPath, err)
		}
		if sec, gerr := existingStore.Get(tokenKey); gerr == nil && sec.Value != "" {
			existingToken = sec.Value
			hasExistingToken = true
		}
	} else {
		selectedKey, err = secretstore.SelectKey(kOpts)
		if err != nil {
			return err
		}
	}

	allowKeep := existing != nil && hasExistingToken
	tokenValue, keepExisting, err := readHetznerTokenInput(ctx, env, t, cmd.Bool("token-stdin"), allowKeep)
	finishTerm()
	if err != nil {
		return err
	}
	writeSecret := !keepExisting
	if keepExisting {
		tokenValue = existingToken
	}

	secretNotice := fmt.Sprintf("Secret store: %s (%s)", storeResolved.relPath, tokenKey)
	if !storeExists {
		secretNotice = fmt.Sprintf("Secret store: %s (%s, will create store)", storeResolved.relPath, tokenKey)
	}

	hb := model.StorageBackend{
		Name:        "hetzner",
		FS:          wantHetzner.FS,
		Endpoint:    wantHetzner.Endpoint,
		CA:          wantHetzner.CA,
		SecretHash:  model.StorageSecretHash(tokenValue),
		Credentials: map[string]string{"token": tokenValue},
	}
	if wantPins.HetznerCSI != nil {
		hb.Version = wantPins.HetznerCSI.Version
		hb.Images = wantPins.HetznerCSI.Images.ToMap()
	}
	desiredCfg := model.StorageConfig{
		Default:  wantStorage.EffectiveDefault(),
		Backends: []model.StorageBackend{{Name: "local"}, hb},
	}

	storagePlan, err := buildStoragePlan(wantStorage, desiredCfg, d.Cluster.Storage.EffectiveDefault(), liveState, true, secretNotice, false)
	if err != nil {
		return err
	}
	if storagePlan == nil && d.Cluster.Storage.Equal(wantStorage) {
		fmt.Fprintf(env.Stdout, "Storage backend hetzner on %s is already up to date\n", d.Cluster.Ref)
		return nil
	}
	if storagePlan == nil {
		storagePlan = &plannedStorageChange{
			Lines:          []string{fmt.Sprintf("~ hetzner: token key -> ${secrets.%s}", tokenKey), secretNotice},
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
	if !d.Cluster.Storage.Equal(beforeStorage) || !d.Cluster.Components.HetznerCSI.Equal(beforeHetznerCSI) || !stateNow.Components.HetznerCSI.Equal(beforeStateHetznerCSI) {
		return fmt.Errorf("%s's storage configuration changed in the remote meanwhile; run again", d.Cluster.Ref)
	}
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
	doneChecking()

	if storagePlan.NeedsReconcile {
		if err := reconcileStorageStage(ctx, r, orch, storagePlan.Config); err != nil {
			return err
		}
		if wantPins.HetznerCSI != nil {
			if err := d.UpdateState(func(s *clusterdir.State) error {
				s.Components.HetznerCSI = wantPins.HetznerCSI.Clone()
				return nil
			}); err != nil {
				return err
			}
		}
	}

	commitPaths := slices.Clone(clusterCommitPaths)
	if writeSecret {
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
			if err := newStore.Put(tokenKey, secretstore.Secret{Value: tokenValue}); err != nil {
				os.Remove(storeResolved.path)
				pruneCreatedDirs(createdDirs)
				return err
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
			if err := existingStore.Put(tokenKey, secretstore.Secret{Value: tokenValue}); err != nil {
				return err
			}
			if err := existingStore.Save(); err != nil {
				return err
			}
		}
		commitPaths = append(commitPaths, storeResolved.relPath)
	}

	if err := d.SetStorageHetzner(wantHetzner, makeDefault); err != nil {
		return err
	}
	if err := op.finishFiles(ctx, "cluster storage set hetzner", remoteHost{cpClient}, commitPaths...); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Configured hetzner storage backend on %s\n", d.Cluster.Ref)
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
	switch backend {
	case "local":
	case "hetzner":
		if d.Cluster.Storage.Hetzner == nil {
			return fmt.Errorf("storage backend hetzner is not configured on %s; run mooctl -c %s cluster storage set hetzner first", d.Cluster.Ref, d.Cluster.Ref)
		}
	default:
		return fmt.Errorf("unknown storage backend %q (enabled: %s)", backend, strings.Join(d.Cluster.Storage.EnabledBackends(), ", "))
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
	if err := checkLiveStorageDrift(d, liveState, backend == "local"); err != nil {
		connecting.Fail()
		return err
	}
	connecting.Done()

	if d.Cluster.Storage.EffectiveDefault() == backend {
		fmt.Fprintf(env.Stdout, "Default storage backend for %s is already %s\n", d.Cluster.Ref, backend)
		return nil
	}

	beforeStorage := d.Cluster.Storage
	beforeHetznerCSI := d.Cluster.Components.HetznerCSI.Clone()
	beforeStateHetznerCSI := state.Components.HetznerCSI.Clone()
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
	if !d.Cluster.Storage.Equal(beforeStorage) || !d.Cluster.Components.HetznerCSI.Equal(beforeHetznerCSI) || !stateNow.Components.HetznerCSI.Equal(beforeStateHetznerCSI) {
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
	if err := checkLiveStorageDrift(d, liveNow, backend == "local"); err != nil {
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
	backend := cmd.Args().First()
	switch backend {
	case "local":
		return errors.New("the local storage backend cannot be removed")
	case "hetzner":
	default:
		return fmt.Errorf("unknown storage backend %q", backend)
	}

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
	if d.Cluster.Storage.Hetzner == nil {
		return fmt.Errorf("cluster %s has no hetzner storage backend", d.Cluster.Ref)
	}
	if d.Cluster.Storage.EffectiveDefault() == "hetzner" {
		return fmt.Errorf("cannot remove hetzner while it is the default storage backend; run mooctl -c %s cluster storage default local first", d.Cluster.Ref)
	}
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	}

	secretKey, _ := d.Cluster.Storage.HetznerTokenSecret()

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
	connecting.Done()

	if liveHetzner, ok := findStorageState(liveState.Storage, "hetzner"); ok && len(liveHetzner.InUseBy) > 0 {
		return fmt.Errorf("storage backend hetzner is in use by %s; remove those volumes first", strings.Join(liveHetzner.InUseBy, ", "))
	}

	beforeStorage := d.Cluster.Storage
	beforeHetznerCSI := d.Cluster.Components.HetznerCSI.Clone()
	beforeStateHetznerCSI := state.Components.HetznerCSI.Clone()
	plan := clusterPlan{
		Ref:    d.Cluster.Ref,
		Engine: d.Cluster.Engine,
		Storage: &plannedStorageChange{
			Lines: []string{"- hetzner: removed"},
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
	if !d.Cluster.Storage.Equal(beforeStorage) || !d.Cluster.Components.HetznerCSI.Equal(beforeHetznerCSI) || !stateNow.Components.HetznerCSI.Equal(beforeStateHetznerCSI) {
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
	doneChecking()

	if err := reconcileStorageStage(ctx, r, orch, model.StorageConfig{
		Default:  "local",
		Backends: []model.StorageBackend{{Name: "local"}},
	}); err != nil {
		return err
	}

	storeRel := "secrets/cluster.enc.yaml"
	if resolved, _, rerr := clusterSecretStorePath(d); rerr == nil && resolved.relPath != "" {
		storeRel = resolved.relPath
	}

	if err := d.RemoveStorageHetzner(); err != nil {
		return err
	}
	if err := d.UpdateState(func(s *clusterdir.State) error {
		s.Components.HetznerCSI = nil
		return nil
	}); err != nil {
		return err
	}
	if err := op.finishFiles(ctx, "cluster storage remove hetzner", remoteHost{cpClient}, clusterCommitPaths...); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Removed hetzner storage backend from %s\n", d.Cluster.Ref)
	if secretKey != "" {
		fmt.Fprintf(env.Stdout, "Secret %s was left in %s; remove it with: mooctl -c %s secret unset cluster %s\n",
			tui.Clean(secretKey), tui.Clean(storeRel), tui.Clean(d.Cluster.Ref), tui.Clean(secretKey))
	}
	return nil
}

func reconcileStorageStage(ctx context.Context, r *tui.Report, orch orchestrator.Orchestrator, cfg model.StorageConfig) error {
	tell, end := telling(r, func(s orchestrator.Step) string {
		switch s {
		case orchestrator.Applying:
			return "Applying storage backends"
		case orchestrator.WaitingForReady:
			return "Waiting for storage backends to be ready"
		case orchestrator.Removing:
			return "Removing storage backends"
		}
		return "Reconciling storage backends"
	})
	err := orch.ReconcileStorage(ctx, cfg, tell)
	end(err)
	return err
}

func checkLiveStorageDrift(d *clusterdir.Dir, live model.ClusterState, allowNotReady bool) error {
	liveHetzner, hasLive := findStorageState(live.Storage, "hetzner")
	want := d.Cluster.Storage.Hetzner
	if (want != nil) != hasLive {
		return fmt.Errorf("cluster.yaml has unapplied storage drift; run mooctl -c %s cluster apply first", d.Cluster.Ref)
	}
	if want != nil && hasLive {
		if (!allowNotReady && !liveHetzner.Ready) || liveHetzner.FS != want.EffectiveFS() || liveHetzner.Endpoint != want.Endpoint || liveHetzner.CA != want.CA {
			return fmt.Errorf("cluster.yaml has unapplied storage drift; run mooctl -c %s cluster apply first", d.Cluster.Ref)
		}
	}
	return nil
}

func declaredStorageStates(s clusterdir.Storage) []model.StorageState {
	out := []model.StorageState{{Name: "local", Ready: true}}
	if s.Hetzner != nil {
		out = append(out, model.StorageState{Name: "hetzner", FS: s.Hetzner.EffectiveFS(), Endpoint: s.Hetzner.Endpoint, CA: s.Hetzner.CA, Ready: true})
	}
	return out
}
