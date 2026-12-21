package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/operations"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/store"
)

type SecretAction string

const (
	SecretActionAdded     SecretAction = "added"
	SecretActionChanged   SecretAction = "changed"
	SecretActionUnchanged SecretAction = "unchanged"
	SecretActionRetained  SecretAction = "retained"
	SecretActionRemoved   SecretAction = "removed"
)

type SecretChange struct {
	Key    string       `json:"key"`
	Action SecretAction `json:"action"`
}

type AppChange struct {
	Kind    string `json:"kind"` // "add", "update", "remove"
	Section string `json:"section"`
	Target  string `json:"target"`
	Detail  string `json:"detail"`
}

type AppPlanRequest struct {
	Spec                  model.AppSpec     `json:"spec"`
	SecretHashes          map[string]string `json:"secret_hashes,omitempty"`
	DeleteSecrets         []string          `json:"delete_secrets,omitempty"`
	NeedsBuilds           bool              `json:"needs_builds,omitempty"`
	PreserveUnusedSecrets bool              `json:"preserve_unused_secrets,omitempty"`
}

type AppPlanResponse struct {
	ClusterRevision   int64                       `json:"cluster_revision"`
	AppRevision       int64                       `json:"app_revision"`
	Action            string                      `json:"action"`
	ExistingSource    model.AppSource             `json:"existing_source,omitempty"`
	Spec              model.AppSpec               `json:"spec"`
	App               model.App                   `json:"app"`
	Domain            string                      `json:"domain,omitempty"`
	DefaultStorage    string                      `json:"default_storage"`
	StorageBackends   []string                    `json:"storage_backends,omitempty"`
	VolumeResizeModes map[string]model.ResizeMode `json:"volume_resize_modes,omitempty"`
	ExistingVolumes   []model.VolumeSpec          `json:"existing_volumes,omitempty"`
	NodeArchitectures []string                    `json:"node_architectures,omitempty"`
	Changes           []AppChange                 `json:"changes,omitempty"`
	SecretChanges     []SecretChange              `json:"secret_changes,omitempty"`
	MissingSecrets    []string                    `json:"missing_secrets,omitempty"`
	LiveDrift         []string                    `json:"live_drift,omitempty"`
}

type AppApplyRequest struct {
	Spec                    model.AppSpec     `json:"spec"`
	Source                  model.AppSource   `json:"source"`
	ExpectedClusterRevision int64             `json:"expected_cluster_revision"`
	ExpectedAppRevision     int64             `json:"expected_app_revision"`
	IdempotencyKey          string            `json:"idempotency_key,omitempty"`
	Secrets                   map[string]string  `json:"secrets,omitempty"`
	DeleteSecrets             []string           `json:"delete_secrets,omitempty"`
	PreserveUnusedSecrets     bool               `json:"preserve_unused_secrets,omitempty"`
	PlannedDomain             *string            `json:"planned_domain,omitempty"`
	PlannedStorageBackends    []string           `json:"planned_storage_backends,omitempty"`
	PlannedArches             []string           `json:"planned_arches,omitempty"`
	PlannedAction             string             `json:"planned_action,omitempty"`
	PlannedExistingVolumes    []model.VolumeSpec `json:"planned_existing_volumes,omitempty"`
	HasPlannedExistingVolumes bool               `json:"has_planned_existing_volumes,omitempty"`
}

type CertificateWarning struct {
	Host   string `json:"host"`
	Reason string `json:"reason"`
}

type AppApplyResult struct {
	App                 model.AppRef         `json:"app"`
	AppRevision         int64                `json:"app_revision"`
	ClusterRevision     int64                `json:"cluster_revision"`
	Images              []string             `json:"images,omitempty"`
	Hosts               []string             `json:"hosts,omitempty"`
	CertificateWarnings []CertificateWarning `json:"certificate_warnings,omitempty"`
}

type AppRemovePlanResponse struct {
	ClusterRevision int64             `json:"cluster_revision"`
	AppRevision     int64             `json:"app_revision"`
	App             model.AppState    `json:"app"`
	Pushed          []registry.Pushed `json:"pushed,omitempty"`
	Record          *store.AppRecord  `json:"-"`
}

type AppRemoveRequest struct {
	ExpectedClusterRevision int64             `json:"expected_cluster_revision"`
	ExpectedAppRevision     int64             `json:"expected_app_revision"`
	IdempotencyKey          string            `json:"idempotency_key,omitempty"`
	PlannedApp              *model.AppState   `json:"planned_app,omitempty"`
	PlannedPushed           []registry.Pushed `json:"planned_pushed,omitempty"`
	HasPlannedPushed        bool              `json:"has_planned_pushed,omitempty"`
}

type AppRemoveResult struct {
	App model.AppRef `json:"app"`
}

type ProgressEventPayload struct {
	Phase   string               `json:"phase"`
	Step    orchestrator.Step    `json:"step"`
	Item    string               `json:"item,omitempty"`
	State   string               `json:"state,omitempty"`
	Outcome orchestrator.Outcome `json:"outcome"`
}

var (
	ErrInvalidAppRequest = errors.New("invalid app request")
	ErrStoreUnavailable  = errors.New("state store unavailable")
)

type validationRequestError struct{ err error }

func (e validationRequestError) Error() string { return e.err.Error() }
func (e validationRequestError) Unwrap() error { return e.err }
func (e validationRequestError) Is(target error) bool {
	return target == ErrInvalidAppRequest
}

type clusterRuntimeInfo struct {
	clusterRevision int64
	domain          string
	defaultStorage  string
	storageBackends []string
	storageSpecs    []model.StorageProviderSpec
	liveStorage     []model.StorageProviderState
}

func (s *Service) readClusterRuntime(ctx context.Context) (clusterRuntimeInfo, error) {
	live, err := s.cluster.ClusterState(ctx)
	if err != nil {
		return clusterRuntimeInfo{}, fmt.Errorf("reading cluster state: %w", err)
	}
	var (
		clusterRev int64
		stored     store.ClusterRecord
		hasStored  bool
	)
	if s.store != nil {
		rec, err := s.store.GetClusterState(ctx)
		if err == nil {
			clusterRev = rec.Revision
			stored = rec
			hasStored = true
		} else if !errors.Is(err, store.ErrNotFound) {
			return clusterRuntimeInfo{}, fmt.Errorf("reading persisted cluster state: %w", err)
		}
	}

	domain := live.Domain
	if hasStored && stored.Domain != "" && domain == "" {
		domain = stored.Domain
	}
	defaultStorage := "local"
	if hasStored && stored.Storage.Default != "" {
		defaultStorage = stored.Storage.Default
	}

	var backends []string
	backends = append(backends, "local")
	for _, p := range live.Storage {
		if !p.Ready {
			continue
		}
		for _, b := range p.Backends {
			if b.Ready && b.Name != "" && !slices.Contains(backends, b.Name) {
				backends = append(backends, b.Name)
			}
		}
	}
	slices.Sort(backends)

	return clusterRuntimeInfo{
		clusterRevision: clusterRev,
		domain:          domain,
		defaultStorage:  defaultStorage,
		storageBackends: backends,
		storageSpecs:    s.cluster.Capabilities().StorageProviders,
		liveStorage:     live.Storage,
	}, nil
}

func defaultVolumeSizeFn(info clusterRuntimeInfo) func(string) string {
	specByProvider := make(map[string]model.StorageProviderSpec, len(info.storageSpecs))
	for _, sp := range info.storageSpecs {
		specByProvider[sp.Name] = sp
	}
	backendOpts := map[string]map[string]string{}
	backendProv := map[string]string{"local": "local"}
	for _, pst := range info.liveStorage {
		for _, bst := range pst.Backends {
			backendProv[bst.Name] = pst.Name
			backendOpts[bst.Name] = bst.Options
		}
	}
	return func(backend string) string {
		if backend == "" {
			backend = cmp.Or(info.defaultStorage, "local")
		}
		prov := cmp.Or(backendProv[backend], backend)
		if sp, ok := specByProvider[prov]; ok {
			vc := sp.VolumeCapabilitiesFor(backendOpts[backend])
			if vc.Bounds.DefaultSize != "" {
				return vc.Bounds.DefaultSize
			}
		}
		return "1Gi"
	}
}

func volumeResizeModes(info clusterRuntimeInfo, app model.App) map[string]model.ResizeMode {
	if len(app.VolumeSpecs) == 0 {
		return nil
	}
	specByProvider := make(map[string]model.StorageProviderSpec, len(info.storageSpecs))
	for _, sp := range info.storageSpecs {
		specByProvider[sp.Name] = sp
	}
	backendOpts := map[string]map[string]string{}
	backendProv := map[string]string{"local": "local"}
	for _, pst := range info.liveStorage {
		for _, bst := range pst.Backends {
			backendProv[bst.Name] = pst.Name
			backendOpts[bst.Name] = bst.Options
		}
	}
	out := make(map[string]model.ResizeMode)
	for _, vs := range app.VolumeSpecs {
		b := cmp.Or(vs.Storage, "local")
		prov := cmp.Or(backendProv[b], b)
		if sp, ok := specByProvider[prov]; ok {
			out[b] = sp.VolumeCapabilitiesFor(backendOpts[b]).Resize
		} else {
			out[b] = model.ResizeNone
		}
	}
	return out
}

func (s *Service) liveNodeArchitectures(ctx context.Context) ([]string, error) {
	nodes, err := s.cluster.Nodes(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing cluster nodes: %w", err)
	}
	var arches []string
	for _, n := range nodes {
		if n.Architecture != "" {
			arches = append(arches, n.Architecture)
		}
	}
	slices.Sort(arches)
	arches = slices.Compact(arches)
	if len(arches) == 0 {
		return nil, errors.New("cluster has no nodes with a known architecture")
	}
	return arches, nil
}

func (s *Service) GetAppRecord(ctx context.Context, ref model.AppRef) (store.AppRecord, error) {
	if s.store == nil {
		return store.AppRecord{}, store.ErrNotFound
	}
	return s.store.GetApp(ctx, ref)
}

func (s *Service) ListAppRecords(ctx context.Context) ([]store.AppRecord, error) {
	if s.store == nil {
		return nil, nil
	}
	return s.store.ListApps(ctx)
}

func (s *Service) PlanApp(ctx context.Context, req AppPlanRequest) (AppPlanResponse, error) {
	if req.NeedsBuilds && s.registry == nil {
		return AppPlanResponse{}, errors.New("cluster image registry is not configured on Moostack server")
	}
	info, err := s.readClusterRuntime(ctx)
	if err != nil {
		return AppPlanResponse{}, err
	}
	normSpec := req.Spec.Normalize()
	ref := normSpec.Ref()
	stateUncertain := false
	if s.store != nil {
		if _, ierr := s.store.GetAppIntent(ctx, ref); ierr == nil {
			if rerr := s.reconcilePendingAppIntent(ctx, ref); rerr != nil {
				stateUncertain = true
			}
		} else if !errors.Is(ierr, store.ErrNotFound) {
			return AppPlanResponse{}, fmt.Errorf("checking pending deployment intent for %s: %w", ref, ierr)
		}
	}
	var (
		hasStored  bool
		storedRec  store.AppRecord
		appRev     int64
		existingBy model.AppSource
	)
	if s.store != nil {
		rec, err := s.store.GetApp(ctx, ref)
		if err == nil {
			hasStored = true
			storedRec = rec
			appRev = rec.Revision
			existingBy = rec.Source
		} else if !errors.Is(err, store.ErrNotFound) {
			return AppPlanResponse{}, fmt.Errorf("reading persisted app %s: %w", ref, err)
		}
	}
	if !req.PreserveUnusedSecrets && hasStored {
		normSpec = carryForwardPullCredentials(normSpec, &storedRec.Spec, req.DeleteSecrets)
	}
	resolved, referencedKeys, err := appfile.ResolveSpec(normSpec, appfile.ResolveInput{
		Domain:            info.domain,
		DefaultStorage:    info.defaultStorage,
		DefaultVolumeSize: defaultVolumeSizeFn(info),
	})
	if err != nil {
		return AppPlanResponse{}, validationRequestError{err: err}
	}
	for _, vs := range resolved.VolumeSpecs {
		backend := cmp.Or(vs.Storage, info.defaultStorage, "local")
		if !slices.Contains(info.storageBackends, backend) {
			return AppPlanResponse{}, validationRequestError{
				err: fmt.Errorf("volumes: %s: storage: storage backend %q is not enabled on this cluster (configured: %s)", vs.Name, backend, strings.Join(info.storageBackends, ", ")),
			}
		}
	}
	if err := s.cluster.Check(resolved); err != nil {
		return AppPlanResponse{}, validationRequestError{err: appfile.FormatError(err)}
	}
	if err := s.cluster.CheckOnCluster(ctx, resolved); err != nil {
		return AppPlanResponse{}, validationRequestError{err: appfile.FormatError(err)}
	}

	var (
		hasLive         bool
		liveApp         model.AppState
		existingVolumes []model.VolumeSpec
	)
	if stApp, err := s.cluster.App(ctx, ref); err == nil {
		hasLive = true
		liveApp = stApp
		existingVolumes = slices.Clone(stApp.VolumeSpecs)
	} else if !errors.Is(err, orchestrator.ErrNoApp) {
		return AppPlanResponse{}, fmt.Errorf("reading live app %s: %w", ref, err)
	}

	serverHashes := map[string]string{}
	if hasStored && hasLive && !stateUncertain {
		maps.Copy(serverHashes, storedRec.SecretHashes)
	} else if hasLive {
		liveSecs, err := s.cluster.AppSecrets(ctx, ref)
		if err != nil {
			return AppPlanResponse{}, fmt.Errorf("reading live app secrets for %s: %w", ref, err)
		}
		for k, v := range liveSecs {
			serverHashes[k] = model.SecretValueHash(v)
		}
	}

	gitCredKey := ""
	if normSpec.Git != nil && normSpec.Git.AuthKind != model.GitAuthNone {
		gitCredKey = cmp.Or(normSpec.Git.AuthSecretKey, model.GitCredentialSecretKey)
	}
	secretChanges, missingSecrets := computeAppSecretChanges(
		referencedKeys,
		serverHashes,
		req.SecretHashes,
		req.DeleteSecrets,
		gitCredKey,
		req.PreserveUnusedSecrets,
	)

	var changes []AppChange
	if hasStored {
		changes = diffAppSpecs(storedRec.Spec, normSpec)
	}
	var liveDrift []string
	if hasStored && hasLive {
		liveDrift = detectLiveAppDrift(storedRec.Spec, liveApp)
	} else if !hasStored && hasLive {
		liveDrift = []string{"live app exists on cluster without persisted canonical spec"}
	}

	var arches []string
	if req.NeedsBuilds {
		arches, err = s.liveNodeArchitectures(ctx)
		if err != nil {
			return AppPlanResponse{}, err
		}
	}

	action := "create"
	if hasStored || hasLive {
		action = "update"
	}

	return AppPlanResponse{
		ClusterRevision:   info.clusterRevision,
		AppRevision:       appRev,
		Action:            action,
		ExistingSource:    existingBy,
		Spec:              normSpec,
		App:               resolved,
		Domain:            info.domain,
		DefaultStorage:    info.defaultStorage,
		StorageBackends:   info.storageBackends,
		VolumeResizeModes: volumeResizeModes(info, resolved),
		ExistingVolumes:   existingVolumes,
		NodeArchitectures: arches,
		Changes:           changes,
		SecretChanges:     secretChanges,
		MissingSecrets:    missingSecrets,
		LiveDrift:         liveDrift,
	}, nil
}

func (s *Service) ApplyApp(ctx context.Context, req AppApplyRequest) (store.Operation, bool, error) {
	if s.store == nil || s.ops == nil {
		return store.Operation{}, false, ErrStoreUnavailable
	}
	if !req.Source.Valid() {
		return store.Operation{}, false, validationRequestError{err: fmt.Errorf("invalid app source %q (expected cli or console)", req.Source)}
	}
	normSpec := req.Spec.Normalize()
	ref := normSpec.Ref()
	if err := model.CheckName(ref.Project); err != nil {
		return store.Operation{}, false, validationRequestError{err: fmt.Errorf("project: %w", err)}
	}
	if err := model.CheckName(ref.Environment); err != nil {
		return store.Operation{}, false, validationRequestError{err: fmt.Errorf("environment: %w", err)}
	}
	if err := model.CheckName(ref.Name); err != nil {
		return store.Operation{}, false, validationRequestError{err: fmt.Errorf("name: %w", err)}
	}
	switch req.PlannedAction {
	case "", "create", "update":
	default:
		return store.Operation{}, false, validationRequestError{err: fmt.Errorf("invalid planned_action %q (expected create or update)", req.PlannedAction)}
	}

	if err := s.reconcilePendingAppIntent(ctx, ref); err != nil && !errors.Is(err, store.ErrLockHeld) {
		return store.Operation{}, false, err
	}
	expectedClusterRev := req.ExpectedClusterRevision
	expectedAppRev := req.ExpectedAppRevision
	submittedSecrets := maps.Clone(req.Secrets)
	submittedSecretHashes := make(map[string]string, len(submittedSecrets))
	for k, v := range submittedSecrets {
		submittedSecretHashes[k] = model.SecretValueHash(v)
	}
	deleteSecrets := slices.Clone(req.DeleteSecrets)
	slices.Sort(deleteSecrets)
	plannedArches := slices.Clone(req.PlannedArches)
	slices.Sort(plannedArches)
	plannedArches = slices.Compact(plannedArches)
	plannedBackends := slices.Clone(req.PlannedStorageBackends)
	slices.Sort(plannedBackends)
	plannedBackends = slices.Compact(plannedBackends)
	var plannedDomain *string
	if req.PlannedDomain != nil {
		d := *req.PlannedDomain
		plannedDomain = &d
	}
	reqHash := idempotencyRequestHash(struct {
		Ref                     model.AppRef       `json:"ref"`
		Spec                    model.AppSpec      `json:"spec"`
		Source                  model.AppSource    `json:"source"`
		SecretHashes            map[string]string  `json:"secret_hashes,omitempty"`
		DeleteSecrets           []string           `json:"delete_secrets,omitempty"`
		PreserveUnusedSecrets   bool               `json:"preserve_unused_secrets,omitempty"`
		PlannedAction           string             `json:"planned_action,omitempty"`
		PlannedDomain           *string            `json:"planned_domain,omitempty"`
		PlannedStorageBackends  []string           `json:"planned_storage_backends,omitempty"`
		PlannedArches           []string           `json:"planned_arches,omitempty"`
		PlannedExistingVolumes  []model.VolumeSpec `json:"planned_existing_volumes,omitempty"`
		ExpectedClusterRevision int64              `json:"expected_cluster_revision"`
		ExpectedAppRevision     int64              `json:"expected_app_revision"`
	}{
		Ref:                     ref,
		Spec:                    normSpec,
		Source:                  req.Source,
		SecretHashes:            submittedSecretHashes,
		DeleteSecrets:           deleteSecrets,
		PreserveUnusedSecrets:   req.PreserveUnusedSecrets,
		PlannedAction:           req.PlannedAction,
		PlannedDomain:           plannedDomain,
		PlannedStorageBackends:  plannedBackends,
		PlannedArches:           plannedArches,
		PlannedExistingVolumes:  req.PlannedExistingVolumes,
		ExpectedClusterRevision: expectedClusterRev,
		ExpectedAppRevision:     expectedAppRev,
	})

	return s.ops.Start(ctx, operations.StartRequest{
		Kind:                "app.apply",
		Target:              ref.String(),
		RequestHash:         reqHash,
		IdempotencyKey:      req.IdempotencyKey,
		ExpectedRevision:    &expectedClusterRev,
		AppRef:              &ref,
		ExpectedAppRevision: &expectedAppRev,
	}, func(opCtx context.Context, h *operations.Handle) error {
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "running"})

		if req.PlannedAction != "" || req.HasPlannedExistingVolumes {
			liveApp, liveAppErr := s.cluster.App(opCtx, ref)
			hasLiveNow := liveAppErr == nil
			if liveAppErr != nil && !errors.Is(liveAppErr, orchestrator.ErrNoApp) {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
				return liveAppErr
			}
			hasStoredNow := false
			if _, storedErr := s.store.GetApp(opCtx, ref); storedErr == nil {
				hasStoredNow = true
			} else if !errors.Is(storedErr, store.ErrNotFound) {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
				return storedErr
			}
			existsNow := hasStoredNow || hasLiveNow
			if req.PlannedAction != "" && ((req.PlannedAction == "create" && existsNow) || (req.PlannedAction == "update" && !existsNow)) {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
				return fmt.Errorf("app %s changed meanwhile; run again", ref)
			}
			if req.HasPlannedExistingVolumes {
				var curVols []model.VolumeSpec
				if hasLiveNow {
					curVols = liveApp.VolumeSpecs
				}
				if !sameVolumeSpecs(curVols, req.PlannedExistingVolumes) {
					_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
					return fmt.Errorf("app %s volumes changed meanwhile; run again", ref)
				}
			}
		}

		info, err := s.readClusterRuntime(opCtx)
		if err != nil {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
			return err
		}
		if plannedDomain != nil && *plannedDomain != info.domain {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
			return fmt.Errorf("cluster domain changed meanwhile (%q -> %q); plan and apply again", *plannedDomain, info.domain)
		}
		if len(plannedBackends) > 0 && !slices.Equal(plannedBackends, info.storageBackends) {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
			return fmt.Errorf("cluster storage backends changed meanwhile; plan and apply again")
		}
		if len(plannedArches) > 0 {
			liveArches, err := s.liveNodeArchitectures(opCtx)
			if err != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
				return err
			}
			if !slices.Equal(liveArches, plannedArches) {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
				return fmt.Errorf("cluster node architectures changed meanwhile (%v -> %v); rebuild and apply again", plannedArches, liveArches)
			}
		}

		existingSecrets, err := s.cluster.AppSecrets(opCtx, ref)
		if err != nil {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
			return err
		}
		mergedSecrets := make(map[string]string, len(existingSecrets)+len(submittedSecrets))
		maps.Copy(mergedSecrets, existingSecrets)
		for _, delKey := range deleteSecrets {
			delete(mergedSecrets, delKey)
		}
		maps.Copy(mergedSecrets, submittedSecrets)

		effectiveSpec := normSpec
		if req.Source == model.AppSourceCLI && len(effectiveSpec.PullCredentials) == 0 {
			if prevRec, prevErr := s.store.GetApp(opCtx, ref); prevErr == nil {
				effectiveSpec = carryForwardPullCredentials(effectiveSpec, &prevRec.Spec, deleteSecrets)
			}
		}

		preserveUnused := req.PreserveUnusedSecrets || req.Source == model.AppSourceConsole
		return s.deployAndRecordApp(opCtx, h, info, effectiveSpec, existingSecrets, mergedSecrets, preserveUnused, req.Source, expectedAppRev, true)
	})
}

func carryForwardPullCredentials(spec model.AppSpec, prev *model.AppSpec, deleteSecrets []string) model.AppSpec {
	if len(spec.PullCredentials) > 0 || prev == nil || len(prev.PullCredentials) == 0 {
		return spec
	}
	deleted := make(map[string]bool, len(deleteSecrets))
	for _, k := range deleteSecrets {
		deleted[k] = true
	}
	referenced := make(map[string]bool)
	for _, c := range spec.Containers {
		if host := imageRegistryHost(c.Image); host != "" {
			referenced[host] = true
		}
	}
	for _, cr := range spec.Cron {
		if host := imageRegistryHost(cr.Image); host != "" {
			referenced[host] = true
		}
	}
	if len(referenced) == 0 {
		return spec
	}
	var kept []model.PullCredentialSpec
	for _, cred := range prev.PullCredentials {
		if deleted[cred.PasswordSecret] {
			continue
		}
		if referenced[normalizeRegistryHost(cred.Server)] {
			kept = append(kept, cred)
		}
	}
	if len(kept) == 0 {
		return spec
	}
	spec.PullCredentials = kept
	return spec.Normalize()
}

func imageRegistryHost(image string) string {
	ref := strings.TrimSpace(image)
	if ref == "" {
		return ""
	}
	if idx := strings.IndexByte(ref, '@'); idx >= 0 {
		ref = ref[:idx]
	}
	first, _, hasSlash := strings.Cut(ref, "/")
	if !hasSlash {
		return "docker.io"
	}
	if first == registry.Name {
		return ""
	}
	if strings.ContainsAny(first, ".:") || first == "localhost" {
		return normalizeRegistryHost(first)
	}
	return "docker.io"
}

func normalizeRegistryHost(server string) string {
	s := strings.ToLower(strings.TrimSpace(server))
	s = strings.TrimPrefix(s, "https://")
	s = strings.TrimPrefix(s, "http://")
	if host, _, ok := strings.Cut(s, "/"); ok {
		s = host
	}
	s = strings.TrimSpace(s)
	switch s {
	case "index.docker.io", "registry-1.docker.io", "docker.io":
		return "docker.io"
	default:
		return s
	}
}

func (s *Service) deployAndRecordApp(
	opCtx context.Context,
	h *operations.Handle,
	info clusterRuntimeInfo,
	effectiveSpec model.AppSpec,
	existingSecrets map[string]string,
	mergedSecrets map[string]string,
	preserveUnused bool,
	source model.AppSource,
	expectedAppRev int64,
	checkpointCheck bool,
) error {
	ref := effectiveSpec.Ref()
	failCheck := func() {
		if checkpointCheck {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
		}
	}

	resolvedApp, referencedKeys, err := appfile.ResolveSpec(effectiveSpec, appfile.ResolveInput{
		Domain:            info.domain,
		DefaultStorage:    info.defaultStorage,
		DefaultVolumeSize: defaultVolumeSizeFn(info),
		Secrets:           mergedSecrets,
	})
	if err != nil {
		failCheck()
		return err
	}
	for _, vs := range resolvedApp.VolumeSpecs {
		backend := cmp.Or(vs.Storage, info.defaultStorage, "local")
		if !slices.Contains(info.storageBackends, backend) {
			failCheck()
			return fmt.Errorf("volumes: %s: storage: storage backend %q is not enabled on this cluster (configured: %s)", vs.Name, backend, strings.Join(info.storageBackends, ", "))
		}
	}
	builtImages := collectClusterRegistryImages(ref, resolvedApp)
	if len(builtImages) > 0 && s.registry == nil {
		failCheck()
		return errors.New("cluster image registry is not configured on Moostack server")
	}
	if err := s.cluster.Check(resolvedApp); err != nil {
		failCheck()
		return appfile.FormatError(err)
	}
	if err := s.cluster.CheckOnCluster(opCtx, resolvedApp); err != nil {
		failCheck()
		return appfile.FormatError(err)
	}
	finalSecrets := make(map[string]string, max(len(referencedKeys), len(mergedSecrets))+1)
	finalHashes := make(map[string]string, max(len(referencedKeys), len(mergedSecrets))+1)
	if preserveUnused {
		for k, v := range mergedSecrets {
			finalSecrets[k] = v
			finalHashes[k] = model.SecretValueHash(v)
		}
	} else {
		for _, k := range referencedKeys {
			v := mergedSecrets[k]
			finalSecrets[k] = v
			finalHashes[k] = model.SecretValueHash(v)
		}
		if effectiveSpec.Git != nil && effectiveSpec.Git.AuthKind != model.GitAuthNone {
			credKey := cmp.Or(effectiveSpec.Git.AuthSecretKey, model.GitCredentialSecretKey)
			if v, ok := mergedSecrets[credKey]; ok && v != "" {
				finalSecrets[credKey] = v
				finalHashes[credKey] = model.SecretValueHash(v)
			}
		}
	}

	pendingNodes, err := s.activePendingNodes(opCtx, "", "")
	if err != nil {
		failCheck()
		return err
	}
	intentNow := time.Now().UTC()
	intent := store.AppIntent{
		Ref:                  ref,
		OperationID:          h.ID(),
		ExpectedRevision:     expectedAppRev,
		Spec:                 effectiveSpec,
		ExpectedSecretHashes: finalHashes,
		Source:               source,
		Stage:                store.AppIntentDeploying,
		CreatedAt:            intentNow,
		UpdatedAt:            intentNow,
	}
	if err := s.store.PutAppIntent(opCtx, intent); err != nil {
		failCheck()
		return fmt.Errorf("recording deployment intent for %s: %w", ref, err)
	}
	deployCtx := orchestrator.WithDeployID(orchestrator.WithPendingNodes(opCtx, pendingNodes), h.ID())
	if checkpointCheck {
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "done", Checkpointed: true})
	}

	_ = h.Checkpoint(opCtx, store.OperationStage{Name: "deploy", Target: ref.String(), Status: "running"})
	err = s.cluster.Deploy(deployCtx, resolvedApp, func(p orchestrator.Progress) {
		_ = h.Emit(opCtx, "progress", ProgressEventPayload{
			Phase:   "deploy",
			Step:    p.Step,
			Item:    p.Item,
			State:   p.State,
			Outcome: p.Outcome,
		})
	})
	if err != nil {
		if opCtx.Err() == nil {
			_ = s.store.DeleteAppIntent(opCtx, ref, h.ID())
		}
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "deploy", Target: ref.String(), Status: "failed"})
		return appfile.FormatError(err)
	}
	checkpointStatus(opCtx, h, store.OperationStage{Name: "deploy", Target: ref.String(), Status: "done", Checkpointed: true})

	_ = h.Checkpoint(opCtx, store.OperationStage{Name: "secrets", Target: ref.String(), Status: "running"})
	if err := s.cluster.PutAppSecrets(opCtx, ref, finalSecrets); err != nil {
		var persistErr error
		if !orchestrator.IsLockLost(opCtx, err) {
			persistCtx, cancelPersist := lockAwareRollbackContext(opCtx, 5*time.Second)
			liveSecs, lerr := s.cluster.AppSecrets(persistCtx, ref)
			if lerr != nil {
				slog.WarnContext(persistCtx, "reading live app secrets after secret write failure", "app", ref.String(), "err", lerr)
				persistErr = fmt.Errorf("reading live app secrets after secret write failure: %w", lerr)
			} else {
				actualHashes := make(map[string]string, len(liveSecs))
				for k, v := range liveSecs {
					actualHashes[k] = model.SecretValueHash(v)
				}
				now := time.Now().UTC()
				if _, perr := s.store.CommitAppIntent(persistCtx, store.AppRecord{
					Ref:          ref,
					Spec:         effectiveSpec,
					SecretHashes: actualHashes,
					Source:       source,
					CreatedAt:    now,
					UpdatedAt:    now,
				}, expectedAppRev, h.ID()); perr != nil {
					slog.WarnContext(persistCtx, "persisting deployed spec after secret write failure", "app", ref.String(), "err", perr)
					persistErr = fmt.Errorf("persisting deployed spec after secret write failure: %w", perr)
				}
			}
			cancelPersist()
		}
		checkpointStatus(opCtx, h, store.OperationStage{Name: "secrets", Target: ref.String(), Status: "failed"})
		if persistErr != nil {
			return errors.Join(err, persistErr)
		}
		return err
	}
	intent.Stage = store.AppIntentSecretsWritten
	intent.UpdatedAt = time.Now().UTC()
	_ = s.store.PutAppIntent(opCtx, intent)
	_ = h.Checkpoint(opCtx, store.OperationStage{Name: "secrets", Target: ref.String(), Status: "done", Checkpointed: true})

	_ = h.Checkpoint(opCtx, store.OperationStage{Name: "save", Target: ref.String(), Status: "running"})
	if orchestrator.IsLockLost(opCtx, nil) {
		checkpointStatus(opCtx, h, store.OperationStage{Name: "save", Target: ref.String(), Status: "failed"})
		return orchestrator.ErrLockLost
	}
	saveCtx, cancelSave := lockAwareRollbackContext(opCtx, 5*time.Second)
	now := time.Now().UTC()
	saved, err := s.store.CommitAppIntent(saveCtx, store.AppRecord{
		Ref:          ref,
		Spec:         effectiveSpec,
		SecretHashes: finalHashes,
		Source:       source,
		CreatedAt:    now,
		UpdatedAt:    now,
	}, expectedAppRev, h.ID())
	cancelSave()
	if err != nil {
		checkpointStatus(opCtx, h, store.OperationStage{Name: "save", Target: ref.String(), Status: "failed"})
		return err
	}
	checkpointStatus(opCtx, h, store.OperationStage{Name: "save", Target: ref.String(), Status: "done", Checkpointed: true})

	if len(builtImages) > 0 {
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "tag", Target: ref.String(), Status: "running"})
		for _, img := range builtImages {
			repo, digest, ok := strings.Cut(strings.TrimPrefix(img, registry.Name+"/"), "@sha256:")
			if !ok {
				continue
			}
			if err := s.registry.TagLive(opCtx, repo, digest); err != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "tag", Target: ref.String(), Status: "failed"})
				return err
			}
		}
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "tag", Target: ref.String(), Status: "done", Checkpointed: true})
	}

	var certWarnings []CertificateWarning
	hosts := resolvedApp.Hosts()
	if len(hosts) > 0 {
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "certificates", Target: ref.String(), Status: "running"})
		certErr := s.cluster.Certificate(opCtx, ref, hosts, func(p orchestrator.Progress) {
			_ = h.Emit(opCtx, "progress", ProgressEventPayload{
				Phase:   "certificates",
				Step:    p.Step,
				Item:    p.Item,
				State:   p.State,
				Outcome: p.Outcome,
			})
		})
		if certErr != nil && opCtx.Err() != nil {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "certificates", Target: ref.String(), Status: "failed"})
			return context.Cause(opCtx)
		}
		why := map[string]string{}
		var noCert *orchestrator.NoCertificateError
		if errors.As(certErr, &noCert) {
			why = noCert.Why
		} else if certErr != nil {
			for _, host := range hosts {
				why[host] = certErr.Error()
			}
		}
		for _, host := range hosts {
			if reason, bad := why[host]; bad {
				w := CertificateWarning{Host: host, Reason: reason}
				certWarnings = append(certWarnings, w)
				_ = h.Emit(opCtx, "warning", w)
			}
		}
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "certificates", Target: ref.String(), Status: "done", Checkpointed: true})
	}

	return h.Emit(opCtx, "result", AppApplyResult{
		App:                 ref,
		AppRevision:         saved.Revision,
		ClusterRevision:     info.clusterRevision,
		Images:              builtImages,
		Hosts:               hosts,
		CertificateWarnings: certWarnings,
	})
}

func (s *Service) PlanRemoveApp(ctx context.Context, ref model.AppRef) (AppRemovePlanResponse, error) {
	info, err := s.readClusterRuntime(ctx)
	if err != nil {
		return AppRemovePlanResponse{}, err
	}
	var (
		appRev    int64
		hasStored bool
		storedRec *store.AppRecord
	)
	if s.store != nil {
		if err := s.reconcilePendingAppIntent(ctx, ref); err != nil && !errors.Is(err, store.ErrLockHeld) {
			return AppRemovePlanResponse{}, err
		}
		rec, err := s.store.GetApp(ctx, ref)
		if err == nil {
			appRev = rec.Revision
			hasStored = true
			recCopy := rec
			storedRec = &recCopy
		} else if !errors.Is(err, store.ErrNotFound) {
			return AppRemovePlanResponse{}, err
		}
	}
	liveApp, err := s.cluster.App(ctx, ref)
	if err != nil {
		if errors.Is(err, orchestrator.ErrNoApp) {
			if !hasStored {
				return AppRemovePlanResponse{}, orchestrator.ErrNoApp
			}
			liveApp = model.AppState{Project: ref.Project, Environment: ref.Environment, Name: ref.Name}
		} else {
			return AppRemovePlanResponse{}, err
		}
	}

	var pushed []registry.Pushed
	if s.registry != nil {
		prefix := ref.Project + "/" + ref.Environment + "/" + ref.Name
		pushed, err = s.registry.PushedUnder(ctx, prefix)
		if err != nil {
			return AppRemovePlanResponse{}, err
		}
	} else {
		for _, img := range liveApp.Images {
			if strings.HasPrefix(img, registry.Name+"/") {
				return AppRemovePlanResponse{}, errors.New("cluster image registry is not configured on Moostack server")
			}
		}
	}
	return AppRemovePlanResponse{
		ClusterRevision: info.clusterRevision,
		AppRevision:     appRev,
		App:             liveApp,
		Pushed:          pushed,
		Record:          storedRec,
	}, nil
}

// ReconcilePendingAppIntents reconciles all incomplete deployment intents against live cluster state.
func (s *Service) ReconcilePendingAppIntents(ctx context.Context) error {
	if s.store == nil || s.ops == nil {
		return nil
	}
	intents, err := s.store.ListAppIntents(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, intent := range intents {
		if rerr := s.reconcilePendingAppIntent(ctx, intent.Ref); rerr != nil && !errors.Is(rerr, store.ErrLockHeld) {
			errs = append(errs, rerr)
		}
	}
	return errors.Join(errs...)
}

func (s *Service) reconcilePendingAppIntent(ctx context.Context, ref model.AppRef) error {
	if s.store == nil || s.ops == nil {
		return nil
	}
	if _, err := s.store.GetAppIntent(ctx, ref); errors.Is(err, store.ErrNotFound) {
		return nil
	} else if err != nil {
		return err
	}
	return s.ops.RunSync(ctx, "app.reconcile-intent", func(opCtx context.Context) error {
		curIntent, gerr := s.store.GetAppIntent(opCtx, ref)
		if errors.Is(gerr, store.ErrNotFound) {
			return nil
		}
		if gerr != nil {
			return gerr
		}
		op, oerr := s.store.GetOperation(opCtx, curIntent.OperationID)
		if oerr != nil && !errors.Is(oerr, store.ErrNotFound) {
			return oerr
		}
		if oerr == nil && op.Status == store.OpRunning {
			return store.ErrLockHeld
		}
		liveApp, liveErr := s.cluster.App(opCtx, ref)
		if errors.Is(liveErr, orchestrator.ErrNoApp) {
			return s.store.DeleteAppIntent(opCtx, ref, curIntent.OperationID)
		}
		if liveErr != nil {
			return liveErr
		}
		existing, aerr := s.store.GetApp(opCtx, ref)
		hasExisting := aerr == nil
		if aerr != nil && !errors.Is(aerr, store.ErrNotFound) {
			return aerr
		}
		deployConfirmed := curIntent.Stage == store.AppIntentSecretsWritten ||
			(oerr == nil && operationStageDone(op, "deploy")) ||
			(curIntent.OperationID != "" && liveApp.DeployID == curIntent.OperationID)
		if !deployConfirmed {
			info, rerr := s.readClusterRuntime(opCtx)
			if rerr != nil {
				return rerr
			}
			if !liveAppMatchesSpec(liveApp, curIntent.Spec, info) {
				return s.store.DeleteAppIntent(opCtx, ref, curIntent.OperationID)
			}
			if hasExisting && liveAppMatchesSpec(liveApp, existing.Spec, info) {
				return s.store.DeleteAppIntent(opCtx, ref, curIntent.OperationID)
			}
			if !hasExisting && curIntent.OperationID != "" && liveApp.DeployID != "" && liveApp.DeployID != curIntent.OperationID {
				return s.store.DeleteAppIntent(opCtx, ref, curIntent.OperationID)
			}
		}
		liveSecs, serr := s.cluster.AppSecrets(opCtx, ref)
		if serr != nil {
			return serr
		}
		liveHashes := make(map[string]string, len(liveSecs))
		for k, v := range liveSecs {
			liveHashes[k] = model.SecretValueHash(v)
		}
		var curRev int64
		if hasExisting {
			curRev = existing.Revision
		}
		now := time.Now().UTC()
		_, cerr := s.store.CommitAppIntent(opCtx, store.AppRecord{
			Ref:          ref,
			Spec:         curIntent.Spec,
			SecretHashes: liveHashes,
			Source:       curIntent.Source,
			CreatedAt:    now,
			UpdatedAt:    now,
		}, curRev, curIntent.OperationID)
		return cerr
	})
}

func computeAppSecretChanges(
	referencedKeys []string,
	serverHashes map[string]string,
	submittedHashes map[string]string,
	deleteSecrets []string,
	gitCredKey string,
	preserveUnused bool,
) ([]SecretChange, []string) {
	deleteSet := make(map[string]bool, len(deleteSecrets))
	for _, k := range deleteSecrets {
		deleteSet[k] = true
	}

	var (
		secretChanges  []SecretChange
		missingSecrets []string
	)
	referencedSet := make(map[string]bool, len(referencedKeys))
	for _, k := range referencedKeys {
		referencedSet[k] = true
		submittedHash, hasSubmitted := submittedHashes[k]
		serverHash, hasServer := serverHashes[k]
		switch {
		case hasSubmitted && !hasServer:
			secretChanges = append(secretChanges, SecretChange{Key: k, Action: SecretActionAdded})
		case hasSubmitted && hasServer && submittedHash != serverHash:
			secretChanges = append(secretChanges, SecretChange{Key: k, Action: SecretActionChanged})
		case hasSubmitted && hasServer:
			secretChanges = append(secretChanges, SecretChange{Key: k, Action: SecretActionUnchanged})
		case !hasSubmitted && hasServer && !deleteSet[k]:
			secretChanges = append(secretChanges, SecretChange{Key: k, Action: SecretActionRetained})
		default:
			missingSecrets = append(missingSecrets, k)
		}
	}
	if preserveUnused {
		for _, k := range slices.Sorted(maps.Keys(submittedHashes)) {
			if referencedSet[k] {
				continue
			}
			submittedHash := submittedHashes[k]
			serverHash, hasServer := serverHashes[k]
			switch {
			case !hasServer:
				secretChanges = append(secretChanges, SecretChange{Key: k, Action: SecretActionAdded})
			case submittedHash != serverHash:
				secretChanges = append(secretChanges, SecretChange{Key: k, Action: SecretActionChanged})
			default:
				secretChanges = append(secretChanges, SecretChange{Key: k, Action: SecretActionUnchanged})
			}
		}
	}
	for _, k := range slices.Sorted(maps.Keys(serverHashes)) {
		if k == gitCredKey && !deleteSet[k] {
			continue
		}
		if preserveUnused {
			if deleteSet[k] && submittedHashes[k] == "" {
				secretChanges = append(secretChanges, SecretChange{Key: k, Action: SecretActionRemoved})
			}
			continue
		}
		if !referencedSet[k] || (deleteSet[k] && submittedHashes[k] == "") {
			secretChanges = append(secretChanges, SecretChange{Key: k, Action: SecretActionRemoved})
		}
	}
	return secretChanges, missingSecrets
}

func operationStageDone(op store.Operation, name string) bool {
	for _, st := range op.Stages {
		if st.Name == name && st.Status == "done" {
			return true
		}
	}
	return false
}

func liveAppMatchesSpec(live model.AppState, spec model.AppSpec, info clusterRuntimeInfo) bool {
	var want int
	containers := make([]string, 0, len(spec.Containers))
	images := make([]string, 0, len(spec.Containers)+len(spec.Cron))
	volSeen := make(map[string]struct{}, len(spec.VolumeSpecs))
	volumes := make([]string, 0, len(spec.VolumeSpecs))
	for _, vs := range spec.VolumeSpecs {
		if _, ok := volSeen[vs.Name]; !ok {
			volSeen[vs.Name] = struct{}{}
			volumes = append(volumes, vs.Name)
		}
	}
	for _, c := range spec.Containers {
		reps := c.Replicas
		if reps <= 0 {
			reps = 1
		}
		want += reps
		if !slices.Contains(containers, c.Name) {
			containers = append(containers, c.Name)
		}
		if c.Image != "" && !slices.Contains(images, c.Image) {
			images = append(images, c.Image)
		}
		for _, v := range c.Volumes {
			if _, ok := volSeen[v.Name]; !ok {
				volSeen[v.Name] = struct{}{}
				volumes = append(volumes, v.Name)
			}
		}
	}
	crons := make([]string, 0, len(spec.Cron))
	for _, cr := range spec.Cron {
		if !slices.Contains(crons, cr.Name) {
			crons = append(crons, cr.Name)
		}
		if cr.Image != "" && !slices.Contains(images, cr.Image) {
			images = append(images, cr.Image)
		}
		for _, v := range cr.Volumes {
			if _, ok := volSeen[v.Name]; !ok {
				volSeen[v.Name] = struct{}{}
				volumes = append(volumes, v.Name)
			}
		}
	}
	if live.Want != want {
		return false
	}
	if !equalStringSets(live.Containers, containers) ||
		!equalStringSets(live.Cron, crons) ||
		!equalStringSets(live.Volumes, volumes) ||
		!equalStringSets(live.Images, images) ||
		!equalStringSets(live.Hosts, specHosts(spec, info.domain)) {
		return false
	}
	return liveVolumeSpecsMatch(live.VolumeSpecs, volumes, spec.VolumeSpecs, info)
}

func specHosts(spec model.AppSpec, clusterDomain string) []string {
	if len(spec.Routes) == 0 {
		return nil
	}
	hosts := make([]string, 0, len(spec.Routes))
	for _, r := range spec.Routes {
		host := r.Host
		if r.DefaultHost {
			if clusterDomain == "" {
				host = ""
			} else {
				host = model.DefaultHostLabel(spec.Name, r.Name) + "." + clusterDomain
			}
		}
		if host != "" && !slices.Contains(hosts, host) {
			hosts = append(hosts, host)
		}
	}
	return hosts
}

func liveVolumeSpecsMatch(liveSpecs []model.VolumeSpec, volumes []string, specSpecs []model.VolumeSpec, info clusterRuntimeInfo) bool {
	if len(liveSpecs) == 0 {
		return true
	}
	liveByName := make(map[string]model.VolumeSpec, len(liveSpecs))
	for _, lv := range liveSpecs {
		liveByName[lv.Name] = lv
	}
	specByName := make(map[string]model.VolumeSpec, len(specSpecs))
	for _, sv := range specSpecs {
		specByName[sv.Name] = sv
	}
	defaultSize := defaultVolumeSizeFn(info)
	for _, name := range volumes {
		lv, ok := liveByName[name]
		if !ok {
			return false
		}
		sv := specByName[name]
		storage := cmp.Or(sv.Storage, info.defaultStorage, "local")
		if lv.Storage != "" && storage != "" && storage != lv.Storage {
			return false
		}
		sBytes := sv.SizeBytes
		if sBytes <= 0 {
			sizeRaw := sv.SizeRaw
			if sizeRaw == "" {
				sizeRaw = defaultSize(storage)
			}
			if parsed, err := model.ParseVolumeSize(sizeRaw); err == nil {
				sBytes = parsed
			}
		}
		lBytes := lv.SizeBytes
		if lBytes <= 0 && lv.SizeRaw != "" {
			if parsed, err := model.ParseVolumeSize(lv.SizeRaw); err == nil {
				lBytes = parsed
			}
		}
		if sBytes > 0 && lBytes > 0 && sBytes != lBytes {
			return false
		}
	}
	return true
}

func equalStringSets(a, b []string) bool {
	sa := slices.Clone(a)
	sb := slices.Clone(b)
	slices.Sort(sa)
	slices.Sort(sb)
	sa = slices.Compact(sa)
	sb = slices.Compact(sb)
	return slices.Equal(sa, sb)
}

func (s *Service) RemoveApp(ctx context.Context, ref model.AppRef, req AppRemoveRequest) (store.Operation, bool, error) {
	if s.store == nil || s.ops == nil {
		return store.Operation{}, false, ErrStoreUnavailable
	}
	if err := model.CheckName(ref.Project); err != nil {
		return store.Operation{}, false, validationRequestError{err: fmt.Errorf("project: %w", err)}
	}
	if err := model.CheckName(ref.Environment); err != nil {
		return store.Operation{}, false, validationRequestError{err: fmt.Errorf("environment: %w", err)}
	}
	if err := model.CheckName(ref.Name); err != nil {
		return store.Operation{}, false, validationRequestError{err: fmt.Errorf("name: %w", err)}
	}
	if err := s.reconcilePendingAppIntent(ctx, ref); err != nil && !errors.Is(err, store.ErrLockHeld) {
		return store.Operation{}, false, err
	}
	expectedClusterRev := req.ExpectedClusterRevision
	expectedAppRev := req.ExpectedAppRevision
	reqHash := idempotencyRequestHash(struct {
		Ref                     model.AppRef    `json:"ref"`
		ExpectedClusterRevision int64           `json:"expected_cluster_revision"`
		ExpectedAppRevision     int64           `json:"expected_app_revision"`
		PlannedApp              *model.AppState   `json:"planned_app,omitempty"`
		PlannedPushed           []registry.Pushed `json:"planned_pushed,omitempty"`
		HasPlannedPushed        bool            `json:"has_planned_pushed,omitempty"`
	}{
		Ref:                     ref,
		ExpectedClusterRevision: expectedClusterRev,
		ExpectedAppRevision:     expectedAppRev,
		PlannedApp:              req.PlannedApp,
		PlannedPushed:           req.PlannedPushed,
		HasPlannedPushed:        req.HasPlannedPushed,
	})

	return s.ops.Start(ctx, operations.StartRequest{
		Kind:                "app.remove",
		Target:              ref.String(),
		RequestHash:         reqHash,
		IdempotencyKey:      req.IdempotencyKey,
		ExpectedRevision:    &expectedClusterRev,
		AppRef:              &ref,
		ExpectedAppRevision: &expectedAppRev,
	}, func(opCtx context.Context, h *operations.Handle) error {
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "running"})

		liveNow, liveErr := s.cluster.App(opCtx, ref)
		hasLiveNow := liveErr == nil
		if liveErr != nil && !errors.Is(liveErr, orchestrator.ErrNoApp) {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
			return liveErr
		}
		if !hasLiveNow && expectedAppRev == 0 {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
			return orchestrator.ErrNoApp
		}
		if req.PlannedApp != nil {
			plannedHadLive := len(req.PlannedApp.Containers) > 0 || len(req.PlannedApp.Cron) > 0 || len(req.PlannedApp.Volumes) > 0 || len(req.PlannedApp.Images) > 0 || len(req.PlannedApp.Hosts) > 0 || len(req.PlannedApp.VolumeSpecs) > 0 || req.PlannedApp.Want > 0
			if !hasLiveNow {
				if plannedHadLive {
					_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
					return orchestrator.ErrNoApp
				}
			} else if !sameSortedStrings(liveNow.Containers, req.PlannedApp.Containers) ||
				!sameSortedStrings(liveNow.Cron, req.PlannedApp.Cron) ||
				!sameSortedStrings(liveNow.Volumes, req.PlannedApp.Volumes) ||
				!sameSortedStrings(liveNow.Images, req.PlannedApp.Images) ||
				!sameSortedStrings(liveNow.Hosts, req.PlannedApp.Hosts) ||
				!sameVolumeSpecs(liveNow.VolumeSpecs, req.PlannedApp.VolumeSpecs) ||
				liveNow.Want != req.PlannedApp.Want {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
				return fmt.Errorf("app %s changed meanwhile; run again", ref)
			}
		}

		var pushed []registry.Pushed
		if s.registry != nil {
			prefix := ref.Project + "/" + ref.Environment + "/" + ref.Name
			var err error
			pushed, err = s.registry.PushedUnder(opCtx, prefix)
			if err != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
				return err
			}
			if req.HasPlannedPushed && !slices.Equal(pushed, req.PlannedPushed) {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
				return fmt.Errorf("registry images for %s changed meanwhile; run again", ref)
			}
		} else if hasLiveNow {
			for _, img := range liveNow.Images {
				if strings.HasPrefix(img, registry.Name+"/") {
					_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "failed"})
					return errors.New("cluster image registry is not configured on Moostack server")
				}
			}
		}
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: ref.String(), Status: "done", Checkpointed: true})

		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "remove", Target: ref.String(), Status: "running"})
		err := s.cluster.Remove(opCtx, ref, func(p orchestrator.Progress) {
			_ = h.Emit(opCtx, "progress", ProgressEventPayload{
				Phase:   "remove",
				Step:    p.Step,
				Item:    p.Item,
				State:   p.State,
				Outcome: p.Outcome,
			})
		})
		if err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "remove", Target: ref.String(), Status: "failed"})
			return err
		}
		if errors.Is(err, orchestrator.ErrNoApp) && expectedAppRev == 0 {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "remove", Target: ref.String(), Status: "failed"})
			return orchestrator.ErrNoApp
		}
		if s.registry != nil && len(pushed) > 0 {
			if rmRegErr := s.registry.RemovePushed(opCtx, pushed); rmRegErr != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "remove", Target: ref.String(), Status: "failed"})
				return rmRegErr
			}
		}
		if expectedAppRev > 0 {
			if delErr := s.store.DeleteApp(opCtx, ref, expectedAppRev); delErr != nil && !errors.Is(delErr, store.ErrNotFound) {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "remove", Target: ref.String(), Status: "failed"})
				return delErr
			}
		}

		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "remove", Target: ref.String(), Status: "done", Checkpointed: true})
		return h.Emit(opCtx, "result", AppRemoveResult{App: ref})
	})
}

func (s *Service) ExportApp(ctx context.Context, ref model.AppRef) ([]byte, error) {
	if s.store == nil {
		return nil, store.ErrNotFound
	}
	rec, err := s.store.GetApp(ctx, ref)
	if err != nil {
		return nil, err
	}
	return appfile.ExportYAML(rec.Spec)
}

func collectClusterRegistryImages(ref model.AppRef, app model.App) []string {
	prefix := registry.Name + "/" + ref.Project + "/" + ref.Environment + "/" + ref.Name + "/"
	var out []string
	add := func(img string) {
		if strings.HasPrefix(img, prefix) && strings.Contains(img, "@sha256:") && !slices.Contains(out, img) {
			out = append(out, img)
		}
	}
	for _, c := range app.Containers {
		add(c.Image)
	}
	for _, cr := range app.Cron {
		add(cr.Image)
	}
	return out
}

func diffAppSpecs(oldSpec, newSpec model.AppSpec) []AppChange {
	a := oldSpec.Normalize()
	b := newSpec.Normalize()
	var changes []AppChange

	oldC := make(map[string]model.ContainerSpec, len(a.Containers))
	for _, c := range a.Containers {
		oldC[c.Name] = c
	}
	newC := make(map[string]model.ContainerSpec, len(b.Containers))
	for _, c := range b.Containers {
		newC[c.Name] = c
	}
	for _, name := range sortedUnionKeys(oldC, newC) {
		oc, hasOld := oldC[name]
		nc, hasNew := newC[name]
		switch {
		case !hasOld:
			changes = append(changes, AppChange{Kind: "add", Section: "container", Target: name, Detail: fmt.Sprintf("image %s, %d replicas", nc.Image, nc.Replicas)})
		case !hasNew:
			changes = append(changes, AppChange{Kind: "remove", Section: "container", Target: name, Detail: "removed"})
		default:
			var diffs []string
			if oc.Image != nc.Image {
				diffs = append(diffs, fmt.Sprintf("image %s -> %s", model.ShortImage(oc.Image), model.ShortImage(nc.Image)))
			}
			if oc.Replicas != nc.Replicas {
				diffs = append(diffs, fmt.Sprintf("replicas %d -> %d", oc.Replicas, nc.Replicas))
			}
			if oc.Port != nc.Port {
				diffs = append(diffs, fmt.Sprintf("port %d -> %d", oc.Port, nc.Port))
			}
			if !reflect.DeepEqual(oc.Env, nc.Env) {
				diffs = append(diffs, "env updated")
			}
			if !reflect.DeepEqual(oc.Command, nc.Command) || !reflect.DeepEqual(oc.Entrypoint, nc.Entrypoint) || oc.User != nc.User {
				diffs = append(diffs, "command/user updated")
			}
			if !reflect.DeepEqual(oc.Volumes, nc.Volumes) {
				diffs = append(diffs, "volumes updated")
			}
			if !reflect.DeepEqual(oc.Healthcheck, nc.Healthcheck) || !reflect.DeepEqual(oc.PreStart, nc.PreStart) || oc.Strategy != nc.Strategy || oc.StopDelay != nc.StopDelay {
				diffs = append(diffs, "runtime config updated")
			}
			if len(diffs) > 0 {
				changes = append(changes, AppChange{Kind: "update", Section: "container", Target: name, Detail: strings.Join(diffs, ", ")})
			}
		}
	}

	oldCr := make(map[string]model.CronSpec, len(a.Cron))
	for _, cr := range a.Cron {
		oldCr[cr.Name] = cr
	}
	newCr := make(map[string]model.CronSpec, len(b.Cron))
	for _, cr := range b.Cron {
		newCr[cr.Name] = cr
	}
	for _, name := range sortedUnionKeys(oldCr, newCr) {
		ocr, hasOld := oldCr[name]
		ncr, hasNew := newCr[name]
		switch {
		case !hasOld:
			changes = append(changes, AppChange{Kind: "add", Section: "cron", Target: name, Detail: fmt.Sprintf("schedule %q", ncr.Schedule)})
		case !hasNew:
			changes = append(changes, AppChange{Kind: "remove", Section: "cron", Target: name, Detail: "removed"})
		case !reflect.DeepEqual(ocr, ncr):
			changes = append(changes, AppChange{Kind: "update", Section: "cron", Target: name, Detail: "updated"})
		}
	}

	oldR := make(map[string]model.Route, len(a.Routes))
	for _, r := range a.Routes {
		oldR[r.Name] = r
	}
	newR := make(map[string]model.Route, len(b.Routes))
	for _, r := range b.Routes {
		newR[r.Name] = r
	}
	for _, name := range sortedUnionKeys(oldR, newR) {
		or, hasOld := oldR[name]
		nr, hasNew := newR[name]
		switch {
		case !hasOld:
			changes = append(changes, AppChange{Kind: "add", Section: "route", Target: name, Detail: "added"})
		case !hasNew:
			changes = append(changes, AppChange{Kind: "remove", Section: "route", Target: name, Detail: "removed"})
		case !reflect.DeepEqual(or, nr):
			changes = append(changes, AppChange{Kind: "update", Section: "route", Target: name, Detail: "updated"})
		}
	}

	if !reflect.DeepEqual(a.VolumeSpecs, b.VolumeSpecs) {
		changes = append(changes, AppChange{Kind: "update", Section: "volumes", Target: a.Name, Detail: "volume specs updated"})
	}
	if !reflect.DeepEqual(a.PullCredentials, b.PullCredentials) {
		changes = append(changes, AppChange{Kind: "update", Section: "pull_credentials", Target: a.Name, Detail: "registry pull credentials updated"})
	}
	return changes
}

func detectLiveAppDrift(spec model.AppSpec, live model.AppState) []string {
	var drift []string
	var wantContainers []string
	wantImages := map[string]bool{}
	for _, c := range spec.Containers {
		wantContainers = append(wantContainers, c.Name)
		if c.Image != "" {
			wantImages[c.Image] = true
		}
	}
	slices.Sort(wantContainers)
	liveContainers := slices.Clone(live.Containers)
	slices.Sort(liveContainers)
	if !slices.Equal(wantContainers, liveContainers) {
		drift = append(drift, fmt.Sprintf("live containers %v differ from persisted spec %v", liveContainers, wantContainers))
	}

	var wantCron []string
	for _, cr := range spec.Cron {
		wantCron = append(wantCron, cr.Name)
		if cr.Image != "" {
			wantImages[cr.Image] = true
		}
	}
	slices.Sort(wantCron)
	liveCron := slices.Clone(live.Cron)
	slices.Sort(liveCron)
	if !slices.Equal(wantCron, liveCron) {
		drift = append(drift, fmt.Sprintf("live cron jobs %v differ from persisted spec %v", liveCron, wantCron))
	}

	if len(live.Images) > 0 {
		var unexpectedImages []string
		for _, img := range live.Images {
			if !wantImages[img] {
				unexpectedImages = append(unexpectedImages, img)
			}
		}
		if len(unexpectedImages) > 0 {
			slices.Sort(unexpectedImages)
			drift = append(drift, fmt.Sprintf("live images %v differ from persisted spec", unexpectedImages))
		}
	}

	var wantVols []string
	for _, v := range spec.VolumeSpecs {
		if v.Name != "" {
			wantVols = append(wantVols, v.Name)
		}
	}
	for _, c := range spec.Containers {
		for _, vm := range c.Volumes {
			if vm.Name != "" && !slices.Contains(wantVols, vm.Name) {
				wantVols = append(wantVols, vm.Name)
			}
		}
	}
	for _, cr := range spec.Cron {
		for _, vm := range cr.Volumes {
			if vm.Name != "" && !slices.Contains(wantVols, vm.Name) {
				wantVols = append(wantVols, vm.Name)
			}
		}
	}
	slices.Sort(wantVols)
	var liveVols []string
	for _, v := range live.VolumeSpecs {
		if v.Name != "" {
			liveVols = append(liveVols, v.Name)
		}
	}
	slices.Sort(liveVols)
	if !slices.Equal(wantVols, liveVols) {
		drift = append(drift, fmt.Sprintf("live volumes %v differ from persisted spec %v", liveVols, wantVols))
	}

	if len(spec.Routes) == 0 && len(live.Hosts) > 0 {
		drift = append(drift, fmt.Sprintf("live routes %v exist outside persisted spec", live.Hosts))
	} else if len(spec.Routes) > 0 && len(live.Hosts) == 0 {
		drift = append(drift, "persisted spec routes are missing from live cluster")
	}
	return drift
}

func sameVolumeSpecs(a, b []model.VolumeSpec) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return reflect.DeepEqual(a, b)
}

func sameSortedStrings(a, b []string) bool {
	sa := slices.Clone(a)
	sb := slices.Clone(b)
	slices.Sort(sa)
	slices.Sort(sb)
	return slices.Equal(sa, sb)
}

func sortedUnionKeys[V any](a, b map[string]V) []string {
	set := make(map[string]struct{}, len(a)+len(b))
	for k := range a {
		set[k] = struct{}{}
	}
	for k := range b {
		set[k] = struct{}{}
	}
	return slices.Sorted(maps.Keys(set))
}
