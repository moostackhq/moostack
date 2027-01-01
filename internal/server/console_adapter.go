package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/console"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/store"
)

type consoleAppManager struct {
	svc *Service
}

var (
	_ console.ClusterManager    = (*consoleAppManager)(nil)
	_ console.NodeManager       = (*consoleAppManager)(nil)
	_ console.GitBuilderManager = (*consoleAppManager)(nil)
)

func (m *consoleAppManager) ClusterRuntime(ctx context.Context) (console.ClusterRuntimeInfo, error) {
	info, err := m.svc.readClusterRuntime(ctx)
	if err != nil {
		return console.ClusterRuntimeInfo{}, err
	}
	return console.ClusterRuntimeInfo{
		ClusterRevision: info.clusterRevision,
		Domain:          info.domain,
		DefaultStorage:  info.defaultStorage,
		StorageBackends: info.storageBackends,
	}, nil
}

func (m *consoleAppManager) GetAppRecord(ctx context.Context, ref model.AppRef) (store.AppRecord, error) {
	return m.svc.GetAppRecord(ctx, ref)
}

func (m *consoleAppManager) PlanApp(ctx context.Context, spec model.AppSpec, secretHashes map[string]string, deleteSecrets []string) (console.PlanAppResult, error) {
	plan, err := m.svc.PlanApp(ctx, AppPlanRequest{
		Spec:                  spec,
		SecretHashes:          secretHashes,
		DeleteSecrets:         deleteSecrets,
		PreserveUnusedSecrets: true,
	})
	if err != nil {
		return console.PlanAppResult{}, err
	}
	return console.PlanAppResult{
		Action:          plan.Action,
		AppRevision:     plan.AppRevision,
		ClusterRevision: plan.ClusterRevision,
		MissingSecrets:  plan.MissingSecrets,
	}, nil
}

func (m *consoleAppManager) ApplyApp(ctx context.Context, spec model.AppSpec, expectedClusterRev, expectedAppRev int64, secrets map[string]string, deleteSecrets []string, plannedAction string) (store.Operation, error) {
	info, err := m.svc.readClusterRuntime(ctx)
	if err != nil {
		return store.Operation{}, err
	}
	plannedDomain := info.domain
	op, _, err := m.svc.ApplyApp(ctx, AppApplyRequest{
		Spec:                    spec,
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: expectedClusterRev,
		ExpectedAppRevision:     expectedAppRev,
		Secrets:                 secrets,
		DeleteSecrets:           deleteSecrets,
		PreserveUnusedSecrets:   true,
		PlannedDomain:           &plannedDomain,
		PlannedStorageBackends:  info.storageBackends,
		PlannedAction:           plannedAction,
	})
	return op, err
}

func (m *consoleAppManager) PlanRemoveApp(ctx context.Context, ref model.AppRef) (console.RemoveAppPlan, error) {
	plan, err := m.svc.PlanRemoveApp(ctx, ref)
	if err != nil {
		return console.RemoveAppPlan{}, err
	}
	return console.RemoveAppPlan{
		ClusterRevision: plan.ClusterRevision,
		AppRevision:     plan.AppRevision,
		App:             plan.App,
		Pushed:          plan.Pushed,
		Record:          plan.Record,
	}, nil
}

func (m *consoleAppManager) RemoveApp(ctx context.Context, ref model.AppRef, expectedClusterRev, expectedAppRev int64, plannedApp *model.AppState, plannedPushed []registry.Pushed, hasPlannedPushed bool) (store.Operation, error) {
	op, _, err := m.svc.RemoveApp(ctx, ref, AppRemoveRequest{
		ExpectedClusterRevision: expectedClusterRev,
		ExpectedAppRevision:     expectedAppRev,
		PlannedApp:              plannedApp,
		PlannedPushed:           plannedPushed,
		HasPlannedPushed:        hasPlannedPushed,
	})
	return op, err
}

func (m *consoleAppManager) ExportApp(ctx context.Context, ref model.AppRef) ([]byte, error) {
	return m.svc.ExportApp(ctx, ref)
}

func (m *consoleAppManager) GetOperation(ctx context.Context, id string) (store.Operation, error) {
	return m.svc.GetOperation(ctx, id)
}

func (m *consoleAppManager) SubscribeOperation(ctx context.Context, id string, afterSeq int64) (<-chan store.OperationEvent, func(), error) {
	return m.svc.SubscribeOperation(ctx, id, afterSeq)
}

func (m *consoleAppManager) ListRecentOperationEvents(ctx context.Context, id, eventType string, limit int) ([]store.OperationEvent, error) {
	return m.svc.ListRecentOperationEvents(ctx, id, eventType, limit)
}

func (m *consoleAppManager) GitDeploy(ctx context.Context, in console.GitDeployInput) (store.Operation, error) {
	op, _, err := m.svc.GitDeploy(ctx, GitDeployRequest{
		Git:                     in.Git,
		GitSecret:               in.GitSecret,
		GitKnownHosts:           in.GitKnownHosts,
		Spec:                    in.Spec,
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: in.ClusterRevision,
		Secrets:                 in.Secrets,
		PreserveUnusedSecrets:   true,
		PlannedAction:           in.PlannedAction,
	})
	return op, err
}

func (m *consoleAppManager) RebuildApp(ctx context.Context, ref model.AppRef, gitRef, gitSecret string, clusterRev, appRev *int64) (store.Operation, error) {
	op, _, err := m.svc.RebuildApp(ctx, ref, RebuildAppRequest{
		Ref:                     gitRef,
		GitSecret:               gitSecret,
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: clusterRev,
		ExpectedAppRevision:     appRev,
	})
	return op, err
}

func (m *consoleAppManager) ClusterSnapshot(ctx context.Context) (console.ClusterSnapshotView, error) {
	cfg, err := m.svc.ClusterConfig(ctx)
	if err != nil {
		return console.ClusterSnapshotView{}, err
	}
	specByName := make(map[string]model.StorageProviderSpec, len(cfg.StorageProviderSpecs))
	for _, sp := range cfg.StorageProviderSpecs {
		specByName[sp.Name] = sp
	}
	provs := map[string]console.ClusterStorageProviderForm{}
	for name, p := range cfg.Storage.Providers {
		sp := specByName[name]
		opts := map[string]string{}
		for _, opt := range sp.ProviderOptions {
			if v := p.Values[opt.Name]; v != "" {
				opts[opt.Name] = v
			}
		}
		secRefs := map[string]string{}
		for _, cs := range sp.Credentials {
			key := cs.DefaultSecretKey
			if raw := p.Values[cs.Name]; raw != "" {
				if tpl, terr := clusterdir.ParseTemplate(raw); terr == nil {
					if sk, ok := tpl.IsSingleSecretRef(); ok {
						key = sk
					}
				}
			}
			if key != "" {
				secRefs[cs.Name] = key
			}
		}
		backends := map[string]map[string]string{}
		if len(p.Backends) > 0 {
			for bn, bo := range p.Backends {
				backends[bn] = maps.Clone(bo)
			}
		} else {
			bOpts := map[string]string{}
			for _, opt := range sp.BackendOptions {
				if v := p.Values[opt.Name]; v != "" {
					bOpts[opt.Name] = v
				}
			}
			backends[name] = bOpts
		}
		provs[name] = console.ClusterStorageProviderForm{
			Name:       name,
			Enabled:    true,
			Version:    p.Version,
			Options:    opts,
			SecretRefs: secRefs,
			Backends:   backends,
		}
	}
	return console.ClusterSnapshotView{
		Ref:                  cfg.Ref,
		ClusterRevision:      cfg.ClusterRevision,
		EngineType:           cfg.Engine.Type,
		EngineVersion:        cfg.Engine.Version,
		ServerVersion:        cfg.Components.Server,
		ZotVersion:           cfg.Components.Zot,
		CertManagerVersion:   cfg.Components.CertManager,
		Domain:               cfg.Domain,
		ACME:                 cfg.ACME,
		MetricsServer:        cfg.Features.MetricsServer,
		MetricsServerVersion: cfg.Features.MetricsServerVersion,
		StorageDefault:       cmp.Or(cfg.Storage.Default, "local"),
		StorageProviders:     provs,
		ProviderSpecs:        cfg.StorageProviderSpecs,
		SecretPresent:        cfg.StorageSecretPresent,
		MetricsSupported:     cfg.MetricsSupported,
		HasPublicNode:        cfg.HasPublicNode,
	}, nil
}

func (m *consoleAppManager) formToClusterSpec(ctx context.Context, form console.ClusterConfigForm) (ClusterDesiredSpec, map[string]string, map[string]map[string]string, error) {
	caps := m.svc.cluster.Capabilities()
	specByName := make(map[string]model.StorageProviderSpec, len(caps.StorageProviders))
	for _, sp := range caps.StorageProviders {
		specByName[sp.Name] = sp
	}

	storageSpec := ClusterStorageSpec{
		Default: cmp.Or(form.StorageDefault, "local"),
	}
	var (
		hashes map[string]string
		creds  map[string]map[string]string
	)
	for provName, pf := range form.StorageProviders {
		if !pf.Enabled {
			continue
		}
		sp, ok := specByName[provName]
		if !ok || sp.BuiltIn {
			continue
		}
		if storageSpec.Providers == nil {
			storageSpec.Providers = map[string]ClusterStorageProviderSpec{}
		}
		values := map[string]string{}
		for _, opt := range sp.ProviderOptions {
			if v := pf.Options[opt.Name]; v != "" && v != opt.Default {
				values[opt.Name] = v
			}
		}
		for _, cs := range sp.Credentials {
			key := cmp.Or(pf.SecretRefs[cs.Name], cs.DefaultSecretKey)
			if key != "" {
				values[cs.Name] = "${secrets." + key + "}"
			}
		}
		ps := ClusterStorageProviderSpec{
			Version: pf.Version,
			Values:  values,
		}
		if len(pf.Backends) == 1 && pf.Backends[provName] != nil {
			defaultByOpt := map[string]string{}
			for _, opt := range sp.BackendOptions {
				defaultByOpt[opt.Name] = opt.Default
			}
			for k, v := range pf.Backends[provName] {
				if v != "" && v != defaultByOpt[k] {
					ps.Values[k] = v
				}
			}
		} else if len(pf.Backends) > 0 {
			ps.Backends = make(map[string]map[string]string, len(pf.Backends))
			for bn, bo := range pf.Backends {
				clean := map[string]string{}
				for k, v := range bo {
					if v != "" {
						clean[k] = v
					}
				}
				ps.Backends[bn] = clean
			}
		}
		storageSpec.Providers[provName] = ps

		if len(pf.Credentials) > 0 {
			if creds == nil {
				creds = map[string]map[string]string{}
			}
			creds[provName] = maps.Clone(pf.Credentials)

			merged := map[string]string{}
			if existing, cerr := m.svc.cluster.StorageCredentials(ctx, provName); cerr == nil {
				maps.Copy(merged, existing)
			}
			for k, v := range pf.Credentials {
				if v != "" {
					merged[k] = v
				}
			}
			if hasAllRequiredCreds(sp, merged) {
				if hashes == nil {
					hashes = map[string]string{}
				}
				hashes[provName] = model.StorageSecretHash(merged)
			}
		}
	}

	spec := ClusterDesiredSpec{
		Ref:    form.Ref,
		Domain: form.Domain,
		ACME: model.ACMEConfig{
			Email:  form.ACMEEmail,
			Server: form.ACMEServer,
			CA:     form.ACMECA,
		},
		Features: model.ClusterFeatures{
			MetricsServer: form.MetricsServer,
		},
		Storage: storageSpec,
		Components: ClusterComponentsSpec{
			MetricsServer: form.MetricsServerVersion,
		},
	}
	return spec, hashes, creds, nil
}

func (m *consoleAppManager) PlanCluster(ctx context.Context, form console.ClusterConfigForm) (console.ClusterPlanView, error) {
	spec, hashes, _, err := m.formToClusterSpec(ctx, form)
	if err != nil {
		return console.ClusterPlanView{}, err
	}
	plan, err := m.svc.PlanCluster(ctx, ClusterPlanRequest{
		Spec:                spec,
		StorageSecretHashes: hashes,
	})
	if err != nil {
		return console.ClusterPlanView{}, err
	}
	changes := make([]console.ClusterChangeView, len(plan.Changes))
	for i, ch := range plan.Changes {
		changes[i] = console.ClusterChangeView{
			Kind:    ch.Kind,
			Section: ch.Section,
			Target:  ch.Target,
			Detail:  ch.Detail,
		}
	}
	return console.ClusterPlanView{
		Ref:             plan.Ref,
		ClusterRevision: plan.ClusterRevision,
		Empty:           plan.Empty,
		RequiresSSH:     plan.RequiresSSH,
		SSHReasons:      plan.SSHReasons,
		Changes:         changes,
		MissingSecrets:  plan.MissingSecrets,
		Warnings:        plan.Warnings,
	}, nil
}

func (m *consoleAppManager) ApplyCluster(ctx context.Context, form console.ClusterConfigForm) (store.Operation, error) {
	spec, _, creds, err := m.formToClusterSpec(ctx, form)
	if err != nil {
		return store.Operation{}, err
	}
	op, _, err := m.svc.ApplyCluster(ctx, ClusterApplyRequest{
		Spec:                    spec,
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: form.ClusterRevision,
		StorageCredentials:      creds,
	})
	return op, err
}

func (m *consoleAppManager) ExportCluster(ctx context.Context) ([]byte, error) {
	return m.svc.ExportCluster(ctx)
}

func (m *consoleAppManager) NodesOverview(ctx context.Context) (console.NodesOverviewView, error) {
	ov, err := m.svc.NodesOverview(ctx)
	if err != nil {
		return console.NodesOverviewView{}, err
	}
	nodes := make([]console.NodeItemView, len(ov.Nodes))
	for i, n := range ov.Nodes {
		nodes[i] = console.NodeItemView{
			Name:             n.Name,
			ControlPlane:     n.ControlPlane,
			Address:          n.Address,
			PublicAddress:    n.PublicAddress,
			Architecture:     n.Architecture,
			Version:          n.Version,
			MemoryMiB:        n.MemoryMiB,
			Readiness:        n.Readiness,
			Cordoned:         n.Cordoned,
			Status:           n.Status,
			LocalVolumes:     n.LocalVolumes,
			UninstallCommand: n.UninstallCommand,
		}
	}
	tokens := make([]console.JoinTokenItemView, len(ov.JoinTokens))
	for i, t := range ov.JoinTokens {
		tokens[i] = console.JoinTokenItemView{
			ID:             t.ID,
			NodeName:       t.NodeName,
			PrivateAddress: t.PrivateAddress,
			Status:         t.Status,
			Error:          t.Error,
			CreatedAt:      t.CreatedAt,
			ExpiresAt:      t.ExpiresAt,
		}
	}
	return console.NodesOverviewView{
		ClusterRevision:  ov.ClusterRevision,
		Nodes:            nodes,
		JoinTokens:       tokens,
		UninstallCommand: ov.UninstallCommand,
	}, nil
}

func mapConsoleNodeErr(err error) error {
	if errors.Is(err, ErrInvalidNodeRequest) {
		return fmt.Errorf("%w: %w", console.ErrInvalidInput, err)
	}
	return err
}

func (m *consoleAppManager) CreateJoinToken(ctx context.Context, name, privateAddress string, usePrivateLink bool) (console.CreatedJoinTokenView, error) {
	resp, err := m.svc.CreateJoinToken(ctx, CreateJoinTokenRequest{
		Name:           name,
		PrivateAddress: privateAddress,
		UsePrivateLink: usePrivateLink,
	})
	if err != nil {
		return console.CreatedJoinTokenView{}, mapConsoleNodeErr(err)
	}
	return console.CreatedJoinTokenView{
		ID:          resp.ID,
		NodeName:    resp.NodeName,
		ExpiresAt:   resp.ExpiresAt,
		JoinCommand: resp.JoinCommand,
	}, nil
}

func (m *consoleAppManager) RevokeJoinToken(ctx context.Context, id string) error {
	return mapConsoleNodeErr(m.svc.RevokeJoinToken(ctx, id))
}

func (m *consoleAppManager) DrainNode(ctx context.Context, name string, expectedRev int64, loseVolumes bool) (store.Operation, error) {
	op, _, err := m.svc.DrainNode(ctx, name, DrainNodeRequest{
		ExpectedClusterRevision: expectedRev,
		LoseVolumes:             loseVolumes,
	})
	return op, mapConsoleNodeErr(err)
}

func (m *consoleAppManager) CancelNodeRemove(ctx context.Context, name string, expectedRev int64) error {
	_, err := m.svc.CancelNodeRemove(ctx, name, CancelNodeRemoveRequest{
		ExpectedClusterRevision: expectedRev,
	})
	return mapConsoleNodeErr(err)
}

func (m *consoleAppManager) RemoveNode(ctx context.Context, name string, expectedRev int64, force, loseVolumes bool) (store.Operation, error) {
	op, _, err := m.svc.RemoveNode(ctx, name, RemoveNodeRequest{
		ExpectedClusterRevision: expectedRev,
		Force:                   force,
		LoseVolumes:             loseVolumes,
	})
	return op, mapConsoleNodeErr(err)
}
