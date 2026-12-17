package cluster

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
)

func storageProviderSpecIndex(specs []model.StorageProviderSpec) map[string]model.StorageProviderSpec {
	byName := make(map[string]model.StorageProviderSpec, len(specs))
	for _, sp := range specs {
		byName[sp.Name] = sp
	}
	return byName
}

func storageProviderSpecByName(specs []model.StorageProviderSpec, name string) (model.StorageProviderSpec, bool) {
	for _, sp := range specs {
		if sp.Name == name {
			return sp, true
		}
	}
	return model.StorageProviderSpec{}, false
}

func isBuiltInStorageProvider(name string, specByName map[string]model.StorageProviderSpec) bool {
	if name == "" || name == "local" {
		return true
	}
	sp, ok := specByName[name]
	return ok && sp.BuiltIn
}

func singleSecretRef(raw string) (string, bool) {
	tpl, err := clusterdir.ParseTemplate(raw)
	if err != nil {
		return "", false
	}
	return tpl.IsSingleSecretRef()
}

func nonEmptyMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		if v != "" {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func normalizePEMValue(opt model.StorageOptionSpec, val string) string {
	if val != "" && opt.Kind == model.StorageOptionPEM {
		if parsed, err := clusterdir.ParseACMECA(val); err == nil {
			return parsed
		}
	}
	return val
}

func rawProviderOptions(p clusterdir.StorageProviderConfig, sp model.StorageProviderSpec) map[string]string {
	out := make(map[string]string, len(sp.ProviderOptions))
	for _, opt := range sp.ProviderOptions {
		if v := normalizePEMValue(opt, p.Values[opt.Name]); v != "" {
			out[opt.Name] = v
		}
	}
	return out
}

func rawBackendOptions(p clusterdir.StorageProviderConfig, backend string, sp model.StorageProviderSpec) map[string]string {
	out := make(map[string]string, len(sp.BackendOptions))
	var src map[string]string
	if len(p.Backends) > 0 {
		src = p.Backends[backend]
	} else {
		src = p.Values
	}
	for _, opt := range sp.BackendOptions {
		if v := normalizePEMValue(opt, src[opt.Name]); v != "" {
			out[opt.Name] = v
		}
	}
	return out
}

func checkStorageCapabilities(specs []model.StorageProviderSpec, storage clusterdir.Storage) error {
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
	ref string,
	storage clusterdir.Storage,
	storageVersions map[string]string,
	specs []model.StorageProviderSpec,
	store UnlockedSecretStore,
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
			for _, cred := range sp.Credentials {
				if cred.Required && creds[cred.Name] == "" {
					return model.StorageConfig{}, fmt.Errorf("storage: providers: %s: %s: required", provName, cred.Name)
				}
			}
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
						secretKey, storeRel, ref,
					)
				}
				val, found, err := store.Get(secretKey)
				if err != nil {
					return model.StorageConfig{}, err
				}
				if !found {
					return model.StorageConfig{}, fmt.Errorf(
						"secret %q not found in %s; set it with mooctl -c %s secret set cluster %s",
						secretKey, storeRel, ref, secretKey,
					)
				}
				if val == "" {
					return model.StorageConfig{}, fmt.Errorf("secret %q in %s is empty", secretKey, storeRel)
				}
				creds[cred.Name] = val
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
	secrets SecretStore,
	dir, ref string,
	storage clusterdir.Storage,
	storageVersions map[string]string,
	specs []model.StorageProviderSpec,
) (cfg model.StorageConfig, snap SecretSnapshot, err error) {
	if len(storage.Providers) == 0 {
		return model.StorageConfig{
			Default: storage.EffectiveDefault(),
			Providers: []model.StorageProvider{
				{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
			},
		}, SecretSnapshot{}, nil
	}

	secretNames := storage.SecretNames()
	var store UnlockedSecretStore
	if len(secretNames) > 0 {
		if secrets == nil {
			return model.StorageConfig{}, SecretSnapshot{}, fmt.Errorf("cluster.yaml references ${secrets.%s}, but no secret store adapter is configured", secretNames[0])
		}
		snap, err = secrets.Snapshot(dir, ref)
		if err != nil {
			return model.StorageConfig{}, SecretSnapshot{}, err
		}
		if !snap.Exists {
			return model.StorageConfig{}, SecretSnapshot{}, fmt.Errorf(
				"cluster.yaml references ${secrets.%s}, but %s does not exist; create it with mooctl -c %s secret init cluster",
				secretNames[0], snap.RelPath, ref,
			)
		}
		store, err = secrets.Unlock(dir, ref)
		if err != nil {
			return model.StorageConfig{}, SecretSnapshot{}, fmt.Errorf("unlocking %s: %w", snap.RelPath, err)
		}
	}

	cfg, err = buildDesiredStorageConfig(ref, storage, storageVersions, specs, store, snap.RelPath, nil)
	if err != nil {
		return model.StorageConfig{}, SecretSnapshot{}, err
	}
	return cfg, snap, nil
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

func backendInUseRefs(b model.StorageBackendState) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, item := range b.InUseBy {
		if item == "" {
			continue
		}
		if _, ok := seen[item]; ok {
			continue
		}
		seen[item] = struct{}{}
		out = append(out, item)
	}
	slices.Sort(out)
	return out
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

func diffOptionSpecs(liveOpts, wantOpts map[string]string, specs []model.StorageOptionSpec, unknownWhenEmpty bool) []StorageOptionDiff {
	var diffs []StorageOptionDiff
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
		diffs = append(diffs, StorageOptionDiff{
			Name:        k,
			From:        liveVal,
			To:          wantVal,
			IsPEM:       IsPEMOptionValue(optPtr, liveVal) || IsPEMOptionValue(optPtr, wantVal),
			FromUnknown: unknownWhenEmpty,
		})
	}
	return diffs
}

func buildStoragePlan(
	desired clusterdir.Storage,
	desiredCfg model.StorageConfig,
	specs []model.StorageProviderSpec,
	fromDefault string,
	liveState model.ClusterState,
	hasLive bool,
) (*PlannedStorageChange, error) {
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
				return nil, &StorageInUseError{Kind: "provider", Name: provName, InUseBy: inUse}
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
				if _, kept := wantBack[lb.Name]; !kept {
					if inUse := backendInUseRefs(lb); len(inUse) > 0 {
						return nil, &StorageInUseError{Kind: "backend", Name: lb.Name, InUseBy: inUse}
					}
				}
			}
		}
	}

	if fromDefault == "" {
		fromDefault = "local"
	}
	toDefault := desired.EffectiveDefault()
	var providers []PlannedStorageProvider
	needsReconcile := false

	for _, provName := range allNames {
		liveProv, hasLiveProv := liveByName[provName]
		wantProv, hasWantProv := wantByName[provName]
		sp := specByName[provName]

		switch {
		case hasWantProv && !hasLiveProv:
			needsReconcile = true
			shorthand := len(wantProv.Backends) == 1 && wantProv.Backends[0].Name == provName
			pp := PlannedStorageProvider{
				Name:               provName,
				Kind:               StorageChangeAdd,
				SingleShorthand:    shorthand,
				Options:            maps.Clone(wantProv.Options),
				OptionSpecs:        slices.Clone(sp.ProviderOptions),
				BackendOptionSpecs: slices.Clone(sp.BackendOptions),
			}
			backs := slices.Clone(wantProv.Backends)
			slices.SortFunc(backs, func(a, b model.StorageBackend) int {
				return cmp.Compare(a.Name, b.Name)
			})
			for _, b := range backs {
				pp.Backends = append(pp.Backends, PlannedStorageBackend{
					Name:        b.Name,
					Kind:        StorageChangeAdd,
					Options:     maps.Clone(b.Options),
					OptionSpecs: slices.Clone(sp.BackendOptions),
				})
			}
			providers = append(providers, pp)

		case !hasWantProv && hasLiveProv:
			needsReconcile = true
			providers = append(providers, PlannedStorageProvider{
				Name: provName,
				Kind: StorageChangeRemove,
			})

		case hasWantProv && hasLiveProv:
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

			pp := PlannedStorageProvider{
				Name:               provName,
				Kind:               StorageChangeUpdate,
				SingleShorthand:    isSingleShorthand,
				OptionSpecs:        slices.Clone(sp.ProviderOptions),
				BackendOptionSpecs: slices.Clone(sp.BackendOptions),
			}
			changed := false

			if !liveProv.Ready {
				pp.NotReady = true
				changed = true
			}

			if isSingleShorthand {
				lb := liveBackByName[provName]
				wb := wantBackByName[provName]
				bNotReady := liveProv.Ready && !lb.Ready
				bDiffs := diffOptionSpecs(nonEmptyMap(lb.Options), nonEmptyMap(wb.Options), sp.BackendOptions, true)
				if bNotReady || len(bDiffs) > 0 {
					changed = true
					pp.Backends = append(pp.Backends, PlannedStorageBackend{
						Name:        provName,
						Kind:        StorageChangeUpdate,
						NotReady:    bNotReady,
						OptionSpecs: slices.Clone(sp.BackendOptions),
						OptionDiffs: bDiffs,
					})
				}
			}

			liveProvEff := nonEmptyMap(sp.EffectiveProviderOptions(liveProv.Options))
			wantProvEff := nonEmptyMap(sp.EffectiveProviderOptions(wantProv.Options))
			if pDiffs := diffOptionSpecs(liveProvEff, wantProvEff, sp.ProviderOptions, false); len(pDiffs) > 0 {
				pp.OptionDiffs = pDiffs
				changed = true
			}

			if liveProv.SecretHash != wantProv.SecretHash {
				pp.CredentialsUpdated = true
				if len(sp.Credentials) == 1 {
					pp.SingleCredName = sp.Credentials[0].Name
				}
				changed = true
			}
			if wantProv.Version != "" && liveProv.Version != wantProv.Version {
				pp.VersionFrom = cmp.Or(liveProv.Version, "unknown")
				pp.VersionTo = wantProv.Version
				changed = true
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
						changed = true
						pp.Backends = append(pp.Backends, PlannedStorageBackend{
							Name:        bn,
							Kind:        StorageChangeAdd,
							Options:     maps.Clone(wb.Options),
							OptionSpecs: slices.Clone(sp.BackendOptions),
						})
					case !hasWB && hasLB:
						changed = true
						pp.Backends = append(pp.Backends, PlannedStorageBackend{
							Name: bn,
							Kind: StorageChangeRemove,
						})
					case hasWB && hasLB:
						bNotReady := liveProv.Ready && !lb.Ready
						bDiffs := diffOptionSpecs(nonEmptyMap(lb.Options), nonEmptyMap(wb.Options), sp.BackendOptions, true)
						if bNotReady || len(bDiffs) > 0 {
							changed = true
							pp.Backends = append(pp.Backends, PlannedStorageBackend{
								Name:        bn,
								Kind:        StorageChangeUpdate,
								NotReady:    bNotReady,
								OptionSpecs: slices.Clone(sp.BackendOptions),
								OptionDiffs: bDiffs,
							})
						}
					}
				}
			}

			if changed {
				needsReconcile = true
				providers = append(providers, pp)
			}
		}
	}

	defaultChanged := fromDefault != toDefault
	if !defaultChanged && len(providers) == 0 && !needsReconcile {
		return nil, nil
	}
	sc := &PlannedStorageChange{
		Providers:      providers,
		Config:         desiredCfg,
		NeedsReconcile: needsReconcile,
	}
	if defaultChanged {
		sc.DefaultFrom = fromDefault
		sc.DefaultTo = toDefault
	}
	return sc, nil
}
