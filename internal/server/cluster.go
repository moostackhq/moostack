package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/operations"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/store"
)

var ErrInvalidClusterRequest = errors.New("invalid cluster request")

type clusterValidationError struct{ err error }

func (e clusterValidationError) Error() string { return e.err.Error() }
func (e clusterValidationError) Unwrap() error { return e.err }
func (e clusterValidationError) Is(target error) bool {
	return target == ErrInvalidClusterRequest
}

type ClusterNodeSpec struct {
	Target         string `json:"target,omitempty"`
	ControlPlane   bool   `json:"control_plane,omitempty"`
	PrivateAddress string `json:"private_address,omitempty"`
}

type ClusterStorageProviderSpec struct {
	Version  string                       `json:"version,omitempty"`
	Values   map[string]string            `json:"values,omitempty"`
	Backends map[string]map[string]string `json:"backends,omitempty"`
}

type ClusterStorageSpec struct {
	Default   string                                `json:"default,omitempty"`
	Providers map[string]ClusterStorageProviderSpec `json:"providers,omitempty"`
}

type ClusterComponentsSpec struct {
	Server        string `json:"server,omitempty"`
	Zot           string `json:"zot,omitempty"`
	CertManager   string `json:"cert_manager,omitempty"`
	MetricsServer string `json:"metrics_server,omitempty"`
}

type ClusterDesiredSpec struct {
	Ref        string                     `json:"ref,omitempty"`
	Engine     store.EngineSpec           `json:"engine,omitempty"`
	Domain     string                     `json:"domain,omitempty"`
	ACME       model.ACMEConfig           `json:"acme,omitempty"`
	Nodes      map[string]ClusterNodeSpec `json:"nodes,omitempty"`
	Features   model.ClusterFeatures      `json:"features,omitempty"`
	Storage    ClusterStorageSpec         `json:"storage,omitempty"`
	Components ClusterComponentsSpec      `json:"components,omitempty"`
}

type ClusterPlanRequest struct {
	Spec                ClusterDesiredSpec `json:"spec"`
	StorageSecretHashes map[string]string  `json:"storage_secret_hashes,omitempty"`
}

type ClusterChange struct {
	Kind    string `json:"kind"`    // "add", "update", "remove"
	Section string `json:"section"` // "nodes", "components", "acme", "storage", "features", "domain"
	Target  string `json:"target"`
	Detail  string `json:"detail"`
}

type PlannedClusterDomain struct {
	From string `json:"from,omitempty"`
	To   string `json:"to,omitempty"`
}

type PlannedClusterACME struct {
	From        model.ACMEConfig `json:"from"`
	To          model.ACMEConfig `json:"to"`
	PrivateOnly bool             `json:"private_only,omitempty"`
}

type PlannedClusterFeatures struct {
	From model.ClusterFeatures `json:"from"`
	To   model.ClusterFeatures `json:"to"`
}

type PlannedClusterStorageBackend struct {
	Name    string            `json:"name"`
	Action  string            `json:"action"` // "add", "update", "remove"
	Options map[string]string `json:"options,omitempty"`
	Detail  string            `json:"detail,omitempty"`
}

type PlannedClusterStorageProvider struct {
	Name               string                         `json:"name"`
	Action             string                         `json:"action"` // "add", "update", "remove"
	VersionFrom        string                         `json:"version_from,omitempty"`
	VersionTo          string                         `json:"version_to,omitempty"`
	CredentialsAction  SecretAction                   `json:"credentials_action,omitempty"`
	CredentialsChanged bool                           `json:"credentials_changed,omitempty"`
	Backends           []PlannedClusterStorageBackend `json:"backends,omitempty"`
	Detail             string                         `json:"detail,omitempty"`
}

type PlannedClusterStorage struct {
	DefaultFrom    string                          `json:"default_from,omitempty"`
	DefaultTo      string                          `json:"default_to,omitempty"`
	NeedsReconcile bool                            `json:"needs_reconcile"`
	Providers      []PlannedClusterStorageProvider `json:"providers,omitempty"`
}

type ClusterConfigSnapshot struct {
	Ref                   string                      `json:"ref"`
	ClusterRevision       int64                       `json:"cluster_revision"`
	Source                model.AppSource             `json:"source,omitempty"`
	Engine                store.EngineSpec            `json:"engine"`
	Domain                string                      `json:"domain,omitempty"`
	ACME                  model.ACMEConfig            `json:"acme"`
	Features              model.ClusterFeatures       `json:"features"`
	Storage               ClusterStorageSpec          `json:"storage"`
	Components            ClusterComponentsSpec       `json:"components"`
	StorageProviderSpecs  []model.StorageProviderSpec `json:"storage_provider_specs,omitempty"`
	StorageSecretPresent  map[string]bool             `json:"storage_secret_present,omitempty"`
	LiveStorage           []model.StorageProviderState `json:"live_storage,omitempty"`
	MetricsSupported      bool                        `json:"metrics_supported"`
	HasPublicNode         bool                        `json:"has_public_node"`
}

type ClusterPlanResponse struct {
	Ref             string                  `json:"ref"`
	ClusterRevision int64                   `json:"cluster_revision"`
	ExistingSource  model.AppSource         `json:"existing_source,omitempty"`
	Empty           bool                    `json:"empty"`
	RequiresSSH     bool                    `json:"requires_ssh,omitempty"`
	SSHReasons      []string                `json:"ssh_reasons,omitempty"`
	Changes         []ClusterChange         `json:"changes,omitempty"`
	Domain          *PlannedClusterDomain   `json:"domain,omitempty"`
	ACME            *PlannedClusterACME     `json:"acme,omitempty"`
	Features        *PlannedClusterFeatures `json:"features,omitempty"`
	Storage         *PlannedClusterStorage  `json:"storage,omitempty"`
	MissingSecrets  []string                `json:"missing_secrets,omitempty"`
	Warnings        []string                `json:"warnings,omitempty"`
}

type ClusterApplyRequest struct {
	Spec                    ClusterDesiredSpec           `json:"spec"`
	Source                  model.AppSource              `json:"source"`
	ExpectedClusterRevision int64                        `json:"expected_cluster_revision"`
	IdempotencyKey          string                       `json:"idempotency_key,omitempty"`
	StorageCredentials      map[string]map[string]string `json:"storage_credentials,omitempty"`
	WaitForDomainProbe      bool                         `json:"wait_for_domain_probe,omitempty"`
}

type DomainReadyRequest struct {
	Ready bool   `json:"ready"`
	Error string `json:"error,omitempty"`
}

type ClusterApplyResult struct {
	Ref             string   `json:"ref"`
	ClusterRevision int64    `json:"cluster_revision"`
	StagesApplied   []string `json:"stages_applied,omitempty"`
	Warnings        []string `json:"warnings,omitempty"`
}

func ClusterDesiredSpecFromCluster(c clusterdir.Cluster) ClusterDesiredSpec {
	spec := ClusterDesiredSpec{
		Ref:    c.Ref,
		Engine: store.EngineSpec{Type: c.Engine.Type, Version: c.Engine.Version},
		Domain: c.Domain,
		ACME: model.ACMEConfig{
			Email:  c.ACME.Email,
			Server: c.ACME.Server,
			CA:     c.ACME.CA,
		},
		Features: model.ClusterFeatures{
			MetricsServer: c.Features.MetricsServer,
		},
		Storage: ClusterStorageSpec{
			Default: c.Storage.Default,
		},
		Components: ClusterComponentsSpec{
			Server:        c.Components.Server,
			Zot:           c.Components.Zot,
			CertManager:   c.Components.CertManager,
			MetricsServer: c.Components.MetricsServer,
		},
	}
	if len(c.Nodes) > 0 {
		spec.Nodes = make(map[string]ClusterNodeSpec, len(c.Nodes))
		for name, n := range c.Nodes {
			var priv string
			if n.PrivateAddress.IsValid() {
				priv = n.PrivateAddress.String()
			}
			spec.Nodes[name] = ClusterNodeSpec{
				Target:         n.Target,
				ControlPlane:   n.ControlPlane,
				PrivateAddress: priv,
			}
		}
	}
	if len(c.Storage.Providers) > 0 {
		spec.Storage.Providers = make(map[string]ClusterStorageProviderSpec, len(c.Storage.Providers))
		for prov, p := range c.Storage.Providers {
			cp := p.Clone()
			spec.Storage.Providers[prov] = ClusterStorageProviderSpec{
				Version:  cp.Version,
				Values:   cp.Values,
				Backends: cp.Backends,
			}
		}
	}
	return spec
}

type clusterBaseline struct {
	stored         store.ClusterRecord
	hasStored      bool
	live           model.ClusterState
	liveNodes      []model.NodeState
	storedNodes    []store.NodeRecord
	caps           orchestrator.Capabilities
	ref            string
	engine         store.EngineSpec
	components     map[string]string
	hasPublicNode  bool
	storageCreds   map[string]map[string]string
	storageSecrets map[string]bool
}

const maxClusterBaselineAttempts = 4

func (s *Service) readClusterStoreSnapshot(ctx context.Context) (store.ClusterRecord, bool, []store.NodeRecord, string, string, error) {
	if s.store == nil {
		return store.ClusterRecord{}, false, nil, "", "", nil
	}
	var (
		stored      store.ClusterRecord
		hasStored   bool
		storedNodes []store.NodeRecord
		metaRef     string
		lockOpID    string
	)
	rec, err := s.store.GetClusterState(ctx)
	if err == nil {
		stored = rec
		hasStored = true
	} else if !errors.Is(err, store.ErrNotFound) {
		return store.ClusterRecord{}, false, nil, "", "", fmt.Errorf("reading persisted cluster state: %w", err)
	}
	nodes, nerr := s.store.ListNodes(ctx)
	if nerr != nil {
		return store.ClusterRecord{}, false, nil, "", "", fmt.Errorf("reading persisted nodes: %w", nerr)
	}
	storedNodes = nodes
	if m, merr := s.store.GetClusterMeta(ctx, "cluster_ref"); merr == nil && m.Value != "" {
		metaRef = m.Value
	}
	lk, lerr := s.store.GetOperationLock(ctx)
	if lerr == nil {
		lockOpID = lk.OperationID
	} else if !errors.Is(lerr, store.ErrNotFound) {
		return store.ClusterRecord{}, false, nil, "", "", fmt.Errorf("reading operation lock: %w", lerr)
	}
	return stored, hasStored, storedNodes, metaRef, lockOpID, nil
}

func nodeSnapshotsEqual(a, b []store.NodeRecord) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name ||
			a[i].Status != b[i].Status ||
			a[i].ControlPlane != b[i].ControlPlane ||
			a[i].Target != b[i].Target ||
			a[i].HostKey != b[i].HostKey ||
			a[i].PrivateAddress != b[i].PrivateAddress ||
			a[i].PublicAddress != b[i].PublicAddress {
			return false
		}
	}
	return true
}

func (s *Service) readClusterBaseline(ctx context.Context) (clusterBaseline, error) {
	return s.readClusterBaselineMode(ctx, false)
}

func (s *Service) readClusterBaselineRejectLocked(ctx context.Context) (clusterBaseline, error) {
	return s.readClusterBaselineMode(ctx, true)
}

func (s *Service) readClusterBaselineMode(ctx context.Context, rejectLocked bool) (clusterBaseline, error) {
	var (
		live           model.ClusterState
		liveNodes      []model.NodeState
		stored         store.ClusterRecord
		hasStored      bool
		storedNodes    []store.NodeRecord
		metaRef        string
		caps           orchestrator.Capabilities
		storageCreds   map[string]map[string]string
		storageSecrets map[string]bool
	)

	attempts := 1
	if s.store != nil {
		attempts = maxClusterBaselineAttempts
	}
	consistent := false
	for attempt := 0; attempt < attempts; attempt++ {
		beforeRec, hasBefore, beforeNodes, _, beforeLockOp, err := s.readClusterStoreSnapshot(ctx)
		if err != nil {
			return clusterBaseline{}, err
		}
		if rejectLocked && beforeLockOp != "" {
			return clusterBaseline{}, store.ErrLockHeld
		}

		live, err = s.cluster.ClusterState(ctx)
		if err != nil {
			return clusterBaseline{}, fmt.Errorf("reading cluster state: %w", err)
		}
		liveNodes, err = s.cluster.Nodes(ctx)
		if err != nil {
			return clusterBaseline{}, fmt.Errorf("reading cluster nodes: %w", err)
		}

		caps = s.cluster.Capabilities()
		storageCreds = map[string]map[string]string{}
		storageSecrets = map[string]bool{}
		for _, sp := range caps.StorageProviders {
			if sp.BuiltIn || len(sp.Credentials) == 0 {
				continue
			}
			creds, cerr := s.cluster.StorageCredentials(ctx, sp.Name)
			if cerr != nil {
				return clusterBaseline{}, fmt.Errorf("reading %s storage credentials: %w", sp.Name, cerr)
			}
			if len(creds) > 0 {
				storageCreds[sp.Name] = creds
				storageSecrets[sp.Name] = hasAllRequiredCreds(sp, creds)
			}
		}

		if s.store == nil {
			consistent = true
			break
		}
		var afterLockOp string
		stored, hasStored, storedNodes, metaRef, afterLockOp, err = s.readClusterStoreSnapshot(ctx)
		if err != nil {
			return clusterBaseline{}, err
		}
		if rejectLocked && afterLockOp != "" {
			return clusterBaseline{}, store.ErrLockHeld
		}
		if hasBefore == hasStored &&
			beforeRec.Revision == stored.Revision &&
			beforeLockOp == afterLockOp &&
			nodeSnapshotsEqual(beforeNodes, storedNodes) {
			consistent = true
			break
		}
	}
	if !consistent {
		return clusterBaseline{}, fmt.Errorf("%w: cluster state changed while reading baseline; retry", store.ErrRevisionMismatch)
	}

	defs := defaults.Load()
	engine := stored.Engine
	if engine.Type == "" {
		engine.Type = defs.Engine.Type
	}
	if engine.Version == "" {
		for _, ln := range liveNodes {
			if ln.ControlPlane && ln.Version != "" {
				engine.Version = ln.Version
				break
			}
		}
		if engine.Version == "" {
			for _, ln := range liveNodes {
				if ln.Version != "" {
					engine.Version = ln.Version
					break
				}
			}
		}
		if engine.Version == "" {
			engine.Version = defs.Engine.Version
		}
	}

	comps := map[string]string{}
	maps.Copy(comps, stored.Components)
	if live.Console.Version != "" {
		comps["server"] = live.Console.Version
	}
	if live.Features.MetricsServer && live.Features.MetricsServerVersion != "" {
		comps["metrics_server"] = live.Features.MetricsServerVersion
	}

	liveNodeSet := make(map[string]struct{}, len(liveNodes))
	hasPublic := false
	for _, ln := range liveNodes {
		liveNodeSet[ln.Name] = struct{}{}
		if addr, err := netip.ParseAddr(ln.PublicAddress); err == nil && isPublicIPv4(addr) {
			hasPublic = true
		}
	}
	if !hasPublic {
		for _, sn := range storedNodes {
			if sn.Status == store.NodeStatusPendingUninstall || sn.Status == store.NodeStatusUninstalling {
				continue
			}
			if _, ok := liveNodeSet[sn.Name]; !ok && len(liveNodes) > 0 {
				continue
			}
			if addr, err := netip.ParseAddr(sn.PublicAddress); err == nil && isPublicIPv4(addr) {
				hasPublic = true
				break
			}
		}
	}

	return clusterBaseline{
		stored:         stored,
		hasStored:      hasStored,
		live:           live,
		liveNodes:      liveNodes,
		storedNodes:    storedNodes,
		caps:           caps,
		ref:            cmp.Or(stored.Ref, metaRef, "cluster"),
		engine:         engine,
		components:     comps,
		hasPublicNode:  hasPublic,
		storageCreds:   storageCreds,
		storageSecrets: storageSecrets,
	}, nil
}

func isPublicIPv4(a netip.Addr) bool {
	u := a.Unmap()
	if !u.Is4() || !u.IsGlobalUnicast() {
		return false
	}
	if u.IsPrivate() || u.IsLoopback() || u.IsLinkLocalUnicast() || u.IsLinkLocalMulticast() || u.IsMulticast() || u.IsUnspecified() {
		return false
	}
	cgnat := netip.MustParsePrefix("100.64.0.0/10")
	return !cgnat.Contains(u)
}

func hasAllRequiredCreds(sp model.StorageProviderSpec, creds map[string]string) bool {
	for _, c := range sp.Credentials {
		if c.Required && creds[c.Name] == "" {
			return false
		}
	}
	return true
}

// ClusterConfig returns the merged persisted and live cluster configuration snapshot.
func (s *Service) ClusterConfig(ctx context.Context) (ClusterConfigSnapshot, error) {
	base, err := s.readClusterBaseline(ctx)
	if err != nil {
		return ClusterConfigSnapshot{}, err
	}
	c := buildExportedCluster(base)
	spec := ClusterDesiredSpecFromCluster(c)
	return ClusterConfigSnapshot{
		Ref:                  c.Ref,
		ClusterRevision:      base.stored.Revision,
		Source:               base.stored.Source,
		Engine:               base.engine,
		Domain:               spec.Domain,
		ACME:                 spec.ACME,
		Features:             model.ClusterFeatures{MetricsServer: c.Features.MetricsServer, MetricsServerVersion: c.Components.MetricsServer},
		Storage:              spec.Storage,
		Components:           spec.Components,
		StorageProviderSpecs: base.caps.StorageProviders,
		StorageSecretPresent: base.storageSecrets,
		LiveStorage:          base.live.Storage,
		MetricsSupported:     base.caps.MetricsServer,
		HasPublicNode:        base.hasPublicNode,
	}, nil
}

func validateAndNormalizeSpec(spec ClusterDesiredSpec, base clusterBaseline) (ClusterDesiredSpec, clusterdir.Storage, error) {
	out := spec
	if out.Ref != "" {
		if _, err := clusterdir.ParseRef(out.Ref); err != nil {
			return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: err}
		}
		if base.hasStored && base.stored.Ref != "" && out.Ref != base.stored.Ref {
			return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{
				err: fmt.Errorf("cluster ref %q cannot be changed away from %q", out.Ref, base.stored.Ref),
			}
		}
	} else {
		out.Ref = base.ref
	}

	if len(out.Nodes) > 0 {
		seenTargets := map[string]string{}
		for _, name := range slices.Sorted(maps.Keys(out.Nodes)) {
			if err := clusterdir.CheckName(name); err != nil {
				return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: fmt.Errorf("nodes: %s: %w", name, err)}
			}
			dn := out.Nodes[name]
			if dn.PrivateAddress != "" {
				if addr, err := netip.ParseAddr(dn.PrivateAddress); err != nil || !addr.IsValid() {
					return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: fmt.Errorf("nodes: %s: invalid private_address %q", name, dn.PrivateAddress)}
				}
			}
			if dn.Target != "" {
				if !utf8.ValidString(dn.Target) || strings.TrimSpace(dn.Target) == "" {
					return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: fmt.Errorf("nodes: %s: invalid target", name)}
				}
				if prev, dup := seenTargets[dn.Target]; dup {
					return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: fmt.Errorf("nodes: %s and %s declare the same target %q", prev, name, dn.Target)}
				}
				seenTargets[dn.Target] = name
			}
		}
	}

	if out.Engine.Type != "" || out.Engine.Version != "" {
		if out.Engine.Type != "" && out.Engine.Type != base.engine.Type {
			return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{
				err: fmt.Errorf("engine cannot be changed in place while provisioned nodes exist (%s %s -> %s %s)",
					base.engine.Type, base.engine.Version, out.Engine.Type, out.Engine.Version),
			}
		}
		if out.Engine.Version != "" {
			if !defaults.IsValidVersion(out.Engine.Version) {
				return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{
					err: fmt.Errorf("engine: version: %q is not a valid version", out.Engine.Version),
				}
			}
			if base.engine.Version != "" && out.Engine.Version != base.engine.Version {
				return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{
					err: fmt.Errorf("engine cannot be changed in place while provisioned nodes exist (%s %s -> %s %s)",
						base.engine.Type, base.engine.Version, cmp.Or(out.Engine.Type, base.engine.Type), out.Engine.Version),
				}
			}
		}
	}
	out.Engine = base.engine

	if out.Domain != "" {
		if err := clusterdir.CheckDomain(out.Domain); err != nil {
			return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: fmt.Errorf("domain: %w", err)}
		}
	}

	if out.ACME.Email != "" && !utf8.ValidString(out.ACME.Email) {
		return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: errors.New("acme: email: must be valid UTF-8")}
	}
	if out.ACME.Server == "" {
		if out.ACME.CA != "" {
			return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: errors.New("acme: ca is set without server")}
		}
	} else {
		if err := clusterdir.CheckACMEServer(out.ACME.Server); err != nil {
			return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: fmt.Errorf("acme: server: %w", err)}
		}
		if out.ACME.CA != "" {
			ca, err := clusterdir.ParseACMECA(out.ACME.CA)
			if err != nil {
				return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: fmt.Errorf("acme: ca: %w", err)}
			}
			out.ACME.CA = ca
		}
	}

	if out.Features.MetricsServer && !base.caps.MetricsServer {
		return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: errors.New("metrics-server isn't supported by this cluster engine")}
	}
	if out.Components.MetricsServer != "" && !out.Features.MetricsServer {
		return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: errors.New("components: metrics_server cannot be set while features.metrics_server is false")}
	}
	if out.Components.MetricsServer != "" && !defaults.IsOCITag(out.Components.MetricsServer) {
		return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: fmt.Errorf("components: metrics_server: %q is not a valid version tag", out.Components.MetricsServer)}
	}
	if out.Components.Server != "" && !defaults.IsOCITag(out.Components.Server) {
		return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: fmt.Errorf("components: server: %q is not a valid version tag", out.Components.Server)}
	}
	defs := defaults.Load()
	if out.Components.Zot != "" {
		if !defaults.IsValidVersion(out.Components.Zot) {
			return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: fmt.Errorf("components: zot: %q is not a valid version", out.Components.Zot)}
		}
		cur := base.components["zot"]
		if cur == "" && len(base.liveNodes) > 0 {
			cur = defs.Components.Zot
		}
		if cur != "" && out.Components.Zot != cur {
			return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{
				err: fmt.Errorf("component zot cannot be changed in place while provisioned nodes exist (%s -> %s)", cur, out.Components.Zot),
			}
		}
	}
	if out.Components.CertManager != "" {
		if !defaults.IsValidVersion(out.Components.CertManager) {
			return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: fmt.Errorf("components: cert_manager: %q is not a valid version", out.Components.CertManager)}
		}
		cur := base.components["cert_manager"]
		if cur == "" && len(base.liveNodes) > 0 {
			cur = defs.Components.CertManager
		}
		if cur != "" && out.Components.CertManager != cur {
			return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{
				err: fmt.Errorf("component cert_manager cannot be changed in place while provisioned nodes exist (%s -> %s)", cur, out.Components.CertManager),
			}
		}
	}

	cdStorage := toClusterdirStorage(out.Storage)
	supportedProviders := make(map[string]struct{}, len(base.caps.StorageProviders))
	for _, sp := range base.caps.StorageProviders {
		supportedProviders[sp.Name] = struct{}{}
	}
	for _, prov := range slices.Sorted(maps.Keys(cdStorage.Providers)) {
		if _, ok := supportedProviders[prov]; !ok {
			return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{
				err: fmt.Errorf("storage provider %q isn't supported by this cluster engine", prov),
			}
		}
	}
	if err := clusterdir.ValidateStorage(cdStorage, base.caps.StorageProviders); err != nil {
		return ClusterDesiredSpec{}, clusterdir.Storage{}, clusterValidationError{err: err}
	}

	return out, cdStorage, nil
}

func toClusterdirStorage(s ClusterStorageSpec) clusterdir.Storage {
	out := clusterdir.Storage{Default: s.Default}
	if len(s.Providers) > 0 {
		out.Providers = make(map[string]clusterdir.StorageProviderConfig, len(s.Providers))
		for prov, p := range s.Providers {
			cfg := clusterdir.StorageProviderConfig{
				Version: p.Version,
				Values:  maps.Clone(p.Values),
			}
			if p.Backends != nil {
				cfg.Backends = make(map[string]map[string]string, len(p.Backends))
				for bn, opts := range p.Backends {
					if opts == nil {
						cfg.Backends[bn] = map[string]string{}
					} else {
						cfg.Backends[bn] = maps.Clone(opts)
					}
				}
			}
			out.Providers[prov] = cfg
		}
	}
	return out
}

func (s *Service) PlanCluster(ctx context.Context, req ClusterPlanRequest) (ClusterPlanResponse, error) {
	base, err := s.readClusterBaselineRejectLocked(ctx)
	if err != nil {
		return ClusterPlanResponse{}, err
	}
	spec, cdStorage, err := validateAndNormalizeSpec(req.Spec, base)
	if err != nil {
		return ClusterPlanResponse{}, err
	}

	resp := ClusterPlanResponse{
		Ref:             spec.Ref,
		ClusterRevision: base.stored.Revision,
		ExistingSource:  base.stored.Source,
		Empty:           true,
	}

	if len(spec.Nodes) > 0 {
		nodeChanges, sshReasons, err := planNodeChanges(spec.Nodes, base)
		if err != nil {
			return ClusterPlanResponse{}, err
		}
		if len(nodeChanges) > 0 {
			resp.Changes = append(resp.Changes, nodeChanges...)
			resp.Empty = false
		}
		if len(sshReasons) > 0 {
			resp.RequiresSSH = true
			resp.SSHReasons = append(resp.SSHReasons, sshReasons...)
		}
	}

	if spec.Components.Server != "" {
		curServer := base.components["server"]
		if curServer == "" || !cluster.SameLiveComponentVersion(curServer, spec.Components.Server) {
			resp.RequiresSSH = true
			resp.SSHReasons = append(resp.SSHReasons, fmt.Sprintf("component server upgrade (%s -> %s) must be run via mooctl cluster apply over SSH", cmp.Or(curServer, "unknown"), spec.Components.Server))
			resp.Changes = append(resp.Changes, ClusterChange{
				Kind:    "update",
				Section: "components",
				Target:  "server",
				Detail:  fmt.Sprintf("%s -> %s (requires SSH)", cmp.Or(curServer, "unknown"), spec.Components.Server),
			})
			resp.Empty = false
		}
	}

	wantACME := spec.ACME
	if base.hasPublicNode {
		if base.live.ACME != wantACME {
			resp.ACME = &PlannedClusterACME{From: base.live.ACME, To: wantACME}
			resp.Changes = append(resp.Changes, diffACMEChanges(base.live.ACME, wantACME)...)
			resp.Empty = false
		}
	} else {
		curACME := base.live.ACME
		if base.hasStored {
			curACME = base.stored.ACME
		}
		if curACME != wantACME {
			resp.ACME = &PlannedClusterACME{From: curACME, To: wantACME, PrivateOnly: true}
			resp.Changes = append(resp.Changes, diffACMEChanges(curACME, wantACME)...)
			resp.Empty = false
		}
	}

	storagePlan, missingSecrets, storageChanges, err := planClusterStorage(cdStorage, base, req.StorageSecretHashes)
	if err != nil {
		return ClusterPlanResponse{}, err
	}
	if len(missingSecrets) > 0 {
		resp.MissingSecrets = missingSecrets
	}
	if storagePlan != nil {
		resp.Storage = storagePlan
		resp.Changes = append(resp.Changes, storageChanges...)
		resp.Empty = false
	}

	defs := defaults.Load()
	wantFeatures := model.ClusterFeatures{MetricsServer: spec.Features.MetricsServer}
	if wantFeatures.MetricsServer {
		wantFeatures.MetricsServerVersion = cmp.Or(
			spec.Components.MetricsServer,
			base.components["metrics_server"],
			defs.Components.MetricsServer,
			base.live.Features.MetricsServerVersion,
		)
	}
	if wantFeatures.MetricsServer != base.live.Features.MetricsServer ||
		(wantFeatures.MetricsServer && base.live.Features.MetricsServerVersion != wantFeatures.MetricsServerVersion) {
		resp.Features = &PlannedClusterFeatures{
			From: base.live.Features,
			To:   wantFeatures,
		}
		switch {
		case wantFeatures.MetricsServer && !base.live.Features.MetricsServer:
			resp.Changes = append(resp.Changes, ClusterChange{
				Kind:    "add",
				Section: "features",
				Target:  "metrics_server",
				Detail:  fmt.Sprintf("enable (%s)", wantFeatures.MetricsServerVersion),
			})
		case !wantFeatures.MetricsServer && base.live.Features.MetricsServer:
			resp.Changes = append(resp.Changes, ClusterChange{
				Kind:    "remove",
				Section: "features",
				Target:  "metrics_server",
				Detail:  "disable",
			})
		default:
			resp.Changes = append(resp.Changes, ClusterChange{
				Kind:    "update",
				Section: "features",
				Target:  "metrics_server",
				Detail:  fmt.Sprintf("%s -> %s", cmp.Or(base.live.Features.MetricsServerVersion, "unknown"), wantFeatures.MetricsServerVersion),
			})
		}
		resp.Empty = false
	}

	if spec.Domain != base.live.Domain || (base.hasStored && base.stored.Domain != spec.Domain) {
		fromDom := base.live.Domain
		if fromDom == spec.Domain && base.hasStored {
			fromDom = base.stored.Domain
		}
		resp.Domain = &PlannedClusterDomain{
			From: fromDom,
			To:   spec.Domain,
		}
		kind := "update"
		detail := fmt.Sprintf("%s -> %s", fromDom, spec.Domain)
		switch {
		case fromDom == "":
			kind = "add"
			detail = fmt.Sprintf("none -> %s", spec.Domain)
		case spec.Domain == "":
			kind = "remove"
			detail = fmt.Sprintf("%s -> none", fromDom)
		}
		resp.Changes = append(resp.Changes, ClusterChange{
			Kind:    kind,
			Section: "domain",
			Target:  "domain",
			Detail:  detail,
		})
		resp.Empty = false
	}

	return resp, nil
}

func planNodeChanges(desired map[string]ClusterNodeSpec, base clusterBaseline) ([]ClusterChange, []string, error) {
	liveByName := make(map[string]model.NodeState, len(base.liveNodes))
	for _, ln := range base.liveNodes {
		liveByName[ln.Name] = ln
	}
	storedByName := make(map[string]store.NodeRecord, len(base.storedNodes))
	for _, sn := range base.storedNodes {
		if sn.Status == store.NodeStatusPendingUninstall || sn.Status == store.NodeStatusUninstalling {
			continue
		}
		storedByName[sn.Name] = sn
	}

	var changes []ClusterChange
	var sshReasons []string
	for _, name := range slices.Sorted(maps.Keys(desired)) {
		decl := desired[name]
		ln, inLive := liveByName[name]
		sn, inStored := storedByName[name]
		if !inLive && !inStored {
			changes = append(changes, ClusterChange{
				Kind:    "add",
				Section: "nodes",
				Target:  name,
				Detail:  fmt.Sprintf("add node (%s)", cmp.Or(decl.Target, "no SSH target")),
			})
			sshReasons = append(sshReasons, fmt.Sprintf("adding node %s requires mooctl cluster apply over SSH", name))
			continue
		}
		curCP := ln.ControlPlane
		if !inLive {
			curCP = sn.ControlPlane
		}
		if decl.ControlPlane != curCP {
			return nil, nil, clusterValidationError{err: fmt.Errorf("cannot change control_plane on provisioned node %s", name)}
		}
		curPriv := cmp.Or(ln.Address, sn.PrivateAddress)
		if decl.PrivateAddress != "" && curPriv != "" && decl.PrivateAddress != curPriv {
			return nil, nil, clusterValidationError{err: fmt.Errorf("cannot change private_address on provisioned node %s from %s to %s", name, curPriv, decl.PrivateAddress)}
		}
		if decl.Target != "" && inStored && decl.Target != sn.Target {
			changes = append(changes, ClusterChange{
				Kind:    "update",
				Section: "nodes",
				Target:  name,
				Detail:  fmt.Sprintf("target %s -> %s", cmp.Or(sn.Target, "none"), decl.Target),
			})
			sshReasons = append(sshReasons, fmt.Sprintf("updating SSH target for %s requires mooctl cluster apply over SSH", name))
		}
	}
	removedSeen := map[string]bool{}
	for _, ln := range base.liveNodes {
		if _, keep := desired[ln.Name]; !keep {
			removedSeen[ln.Name] = true
			changes = append(changes, ClusterChange{
				Kind:    "remove",
				Section: "nodes",
				Target:  ln.Name,
				Detail:  "remove node",
			})
			sshReasons = append(sshReasons, fmt.Sprintf("removing node %s requires mooctl cluster apply over SSH", ln.Name))
		}
	}
	for _, name := range slices.Sorted(maps.Keys(storedByName)) {
		if removedSeen[name] {
			continue
		}
		if _, keep := desired[name]; !keep {
			changes = append(changes, ClusterChange{
				Kind:    "remove",
				Section: "nodes",
				Target:  name,
				Detail:  "remove node",
			})
			sshReasons = append(sshReasons, fmt.Sprintf("removing node %s requires mooctl cluster apply over SSH", name))
		}
	}
	return changes, sshReasons, nil
}

func diffACMEChanges(from, to model.ACMEConfig) []ClusterChange {
	var changes []ClusterChange
	if from.Email != to.Email {
		kind := "update"
		detail := fmt.Sprintf("%s -> %s", from.Email, to.Email)
		if from.Email == "" {
			kind = "add"
			detail = to.Email
		} else if to.Email == "" {
			kind = "remove"
			detail = from.Email
		}
		changes = append(changes, ClusterChange{Kind: kind, Section: "acme", Target: "email", Detail: detail})
	}
	if from.Server != to.Server {
		changes = append(changes, ClusterChange{
			Kind:    "update",
			Section: "acme",
			Target:  "server",
			Detail:  fmt.Sprintf("%s -> %s", cmp.Or(from.Server, "Let's Encrypt"), cmp.Or(to.Server, "Let's Encrypt")),
		})
	}
	if from.CA != to.CA {
		kind := "update"
		detail := "updated"
		if from.CA == "" {
			kind = "add"
			detail = "configured"
		} else if to.CA == "" {
			kind = "remove"
			detail = "removed"
		}
		changes = append(changes, ClusterChange{Kind: kind, Section: "acme", Target: "ca", Detail: detail})
	}
	return changes
}

func planClusterStorage(
	desired clusterdir.Storage,
	base clusterBaseline,
	submittedHashes map[string]string,
) (*PlannedClusterStorage, []string, []ClusterChange, error) {
	specByName := make(map[string]model.StorageProviderSpec, len(base.caps.StorageProviders))
	for _, sp := range base.caps.StorageProviders {
		specByName[sp.Name] = sp
	}
	liveByName := map[string]model.StorageProviderState{}
	for _, ls := range base.live.Storage {
		if ls.Name == "" || ls.Name == "local" || (specByName[ls.Name].BuiltIn) {
			continue
		}
		liveByName[ls.Name] = ls
	}
	storedByName := map[string]store.ClusterStorageProvider{}
	for _, sp := range base.stored.Storage.Providers {
		storedByName[sp.Name] = sp
	}

	defs := defaults.Load()
	allProvNames := map[string]struct{}{}
	for name := range desired.Providers {
		allProvNames[name] = struct{}{}
	}
	for name := range liveByName {
		allProvNames[name] = struct{}{}
	}

	var (
		plannedProvs   []PlannedClusterStorageProvider
		missingSecrets []string
		changes        []ClusterChange
		needsReconcile bool
	)

	for _, provName := range slices.Sorted(maps.Keys(allProvNames)) {
		wantCfg, hasWant := desired.Providers[provName]
		liveProv, hasLive := liveByName[provName]
		storedProv := storedByName[provName]
		sp := specByName[provName]

		switch {
		case !hasWant && hasLive:
			if inUse := providerInUse(liveProv); len(inUse) > 0 {
				return nil, nil, nil, clusterValidationError{
					err: fmt.Errorf("storage provider %s is in use by %s; remove those volumes first", provName, strings.Join(inUse, ", ")),
				}
			}
			needsReconcile = true
			plannedProvs = append(plannedProvs, PlannedClusterStorageProvider{
				Name:   provName,
				Action: "remove",
				Detail: "remove storage provider",
			})
			changes = append(changes, ClusterChange{
				Kind:    "remove",
				Section: "storage",
				Target:  provName,
				Detail:  "remove provider",
			})

		case hasWant:
			wantVer := ""
			if sp.Versioned {
				wantVer = cmp.Or(wantCfg.Version, storedProv.Version, defs.Storage[base.engine.Type][provName], liveProv.Version)
				if wantVer == "" {
					return nil, nil, nil, clusterValidationError{
						err: fmt.Errorf("storage provider %s requires a version", provName),
					}
				}
			}

			existingCreds := base.storageCreds[provName]
			hasExistingCreds := len(existingCreds) > 0 && hasAllRequiredCreds(sp, existingCreds)
			existingHash := cmp.Or(liveProv.SecretHash, storedProv.SecretHash)
			if existingHash == "" && hasExistingCreds {
				existingHash = model.StorageSecretHash(existingCreds)
			}

			var credAction SecretAction
			credChanged := false
			if len(sp.Credentials) > 0 {
				if subHash, hasSub := submittedHashes[provName]; hasSub && subHash != "" {
					switch {
					case !hasExistingCreds:
						credAction = SecretActionAdded
						credChanged = true
					case subHash != existingHash:
						credAction = SecretActionChanged
						credChanged = true
					default:
						credAction = SecretActionUnchanged
					}
				} else if hasExistingCreds {
					credAction = SecretActionRetained
				} else {
					for _, cs := range sp.Credentials {
						if !cs.Required {
							continue
						}
						key := cs.DefaultSecretKey
						if raw := wantCfg.Values[cs.Name]; raw != "" {
							if tpl, terr := clusterdir.ParseTemplate(raw); terr == nil {
								if sk, ok := tpl.IsSingleSecretRef(); ok {
									key = sk
								}
							}
						}
						if !slices.Contains(missingSecrets, key) {
							missingSecrets = append(missingSecrets, key)
						}
					}
				}
			}

			wantProvOpts := effectiveProviderOpts(wantCfg, sp)
			wantBackends := effectiveBackends(provName, wantCfg, sp)

			if !hasLive {
				needsReconcile = true
				var pbs []PlannedClusterStorageBackend
				for _, bn := range slices.Sorted(maps.Keys(wantBackends)) {
					pbs = append(pbs, PlannedClusterStorageBackend{
						Name:    bn,
						Action:  "add",
						Options: wantBackends[bn],
					})
				}
				plannedProvs = append(plannedProvs, PlannedClusterStorageProvider{
					Name:               provName,
					Action:             "add",
					VersionTo:          wantVer,
					CredentialsAction:  credAction,
					CredentialsChanged: credChanged,
					Backends:           pbs,
					Detail:             fmt.Sprintf("enable %s", cmp.Or(wantVer, "default")),
				})
				changes = append(changes, ClusterChange{
					Kind:    "add",
					Section: "storage",
					Target:  provName,
					Detail:  fmt.Sprintf("enable (%s)", cmp.Or(wantVer, "default")),
				})
				continue
			}

			var reasons []string
			if sp.Versioned && liveProv.Version != wantVer {
				reasons = append(reasons, fmt.Sprintf("version %s -> %s", cmp.Or(liveProv.Version, "unknown"), wantVer))
			}
			liveProvOpts := nonEmptyOpts(sp.EffectiveProviderOptions(liveProv.Options))
			if provDiffs := diffStorageBackendOpts(liveProvOpts, wantProvOpts); len(provDiffs) > 0 {
				reasons = append(reasons, provDiffs...)
			}
			if credChanged {
				credLabel := "credentials updated"
				if len(sp.Credentials) == 1 && sp.Credentials[0].Name != "" {
					credLabel = sp.Credentials[0].Name + " updated"
				}
				reasons = append(reasons, credLabel)
			}
			if !liveProv.Ready {
				reasons = append(reasons, "not ready (reconcile)")
			}

			liveBackends := map[string]model.StorageBackendState{}
			for _, lb := range liveProv.Backends {
				liveBackends[lb.Name] = lb
			}
			allBacks := map[string]struct{}{}
			for bn := range wantBackends {
				allBacks[bn] = struct{}{}
			}
			for bn := range liveBackends {
				allBacks[bn] = struct{}{}
			}

			var pbs []PlannedClusterStorageBackend
			for _, bn := range slices.Sorted(maps.Keys(allBacks)) {
				wbOpts, hasW := wantBackends[bn]
				lb, hasL := liveBackends[bn]
				switch {
				case hasW && !hasL:
					pbs = append(pbs, PlannedClusterStorageBackend{Name: bn, Action: "add", Options: wbOpts})
					reasons = append(reasons, "add backend "+bn)
				case !hasW && hasL:
					if len(lb.InUseBy) > 0 {
						return nil, nil, nil, clusterValidationError{
							err: fmt.Errorf("storage backend %s is in use by %s; remove those volumes first", bn, strings.Join(lb.InUseBy, ", ")),
						}
					}
					pbs = append(pbs, PlannedClusterStorageBackend{Name: bn, Action: "remove", Detail: "removed"})
					reasons = append(reasons, "remove backend "+bn)
				case hasW && hasL:
					lbOpts := nonEmptyOpts(lb.Options)
					optDiffs := diffStorageBackendOpts(lbOpts, wbOpts)
					if len(optDiffs) > 0 || !lb.Ready {
						bDetail := strings.Join(optDiffs, ", ")
						if bDetail == "" && !lb.Ready {
							bDetail = "not ready"
						}
						pbs = append(pbs, PlannedClusterStorageBackend{Name: bn, Action: "update", Options: wbOpts, Detail: bDetail})
						if len(optDiffs) > 0 {
							reasons = append(reasons, bDetail)
						} else {
							reasons = append(reasons, "update backend "+bn)
						}
					}
				}
			}

			wantSecretRefs := extractSecretRefs(wantCfg, sp)
			storedRefsChanged := storedProv.Name != "" && !maps.Equal(nonEmptyOpts(storedProv.SecretRefs), nonEmptyOpts(wantSecretRefs))

			if len(reasons) > 0 || storedRefsChanged {
				if len(reasons) > 0 {
					needsReconcile = true
				}
				if storedRefsChanged && len(reasons) == 0 {
					reasons = append(reasons, "secret reference updated")
				}
				detail := strings.Join(reasons, ", ")
				plannedProvs = append(plannedProvs, PlannedClusterStorageProvider{
					Name:               provName,
					Action:             "update",
					VersionFrom:        liveProv.Version,
					VersionTo:          wantVer,
					CredentialsAction:  credAction,
					CredentialsChanged: credChanged,
					Backends:           pbs,
					Detail:             detail,
				})
				changes = append(changes, ClusterChange{
					Kind:    "update",
					Section: "storage",
					Target:  provName,
					Detail:  detail,
				})
			}
		}
	}

	fromDefault := cmp.Or(base.stored.Storage.Default, "local")
	toDefault := desired.EffectiveDefault()
	defaultChanged := fromDefault != toDefault
	if defaultChanged {
		changes = append(changes, ClusterChange{
			Kind:    "update",
			Section: "storage",
			Target:  "default",
			Detail:  fmt.Sprintf("%s -> %s", fromDefault, toDefault),
		})
	}

	if !needsReconcile && !defaultChanged && len(plannedProvs) == 0 {
		return nil, missingSecrets, nil, nil
	}
	return &PlannedClusterStorage{
		DefaultFrom:    fromDefault,
		DefaultTo:      toDefault,
		NeedsReconcile: needsReconcile,
		Providers:      plannedProvs,
	}, missingSecrets, changes, nil
}

func effectiveProviderOpts(p clusterdir.StorageProviderConfig, sp model.StorageProviderSpec) map[string]string {
	raw := map[string]string{}
	for _, opt := range sp.ProviderOptions {
		if v := p.Values[opt.Name]; v != "" {
			if opt.Kind == model.StorageOptionPEM {
				if parsed, err := clusterdir.ParseACMECA(v); err == nil {
					v = parsed
				}
			}
			raw[opt.Name] = v
		}
	}
	return nonEmptyOpts(sp.EffectiveProviderOptions(raw))
}

func effectiveBackends(provName string, p clusterdir.StorageProviderConfig, sp model.StorageProviderSpec) map[string]map[string]string {
	out := map[string]map[string]string{}
	for _, bn := range p.BackendNames(provName) {
		var src map[string]string
		if len(p.Backends) > 0 {
			src = p.Backends[bn]
		} else {
			src = p.Values
		}
		raw := map[string]string{}
		for _, opt := range sp.BackendOptions {
			if v := src[opt.Name]; v != "" {
				raw[opt.Name] = v
			}
		}
		out[bn] = nonEmptyOpts(sp.EffectiveBackendOptions(raw))
	}
	return out
}

func extractSecretRefs(p clusterdir.StorageProviderConfig, sp model.StorageProviderSpec) map[string]string {
	out := map[string]string{}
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
			out[cs.Name] = key
		}
	}
	return out
}

func nonEmptyOpts(m map[string]string) map[string]string {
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

func diffStorageBackendOpts(live, want map[string]string) []string {
	keys := map[string]struct{}{}
	for k := range live {
		keys[k] = struct{}{}
	}
	for k := range want {
		keys[k] = struct{}{}
	}
	var diffs []string
	for _, k := range slices.Sorted(maps.Keys(keys)) {
		lv, wv := live[k], want[k]
		if lv != wv {
			diffs = append(diffs, fmt.Sprintf("%s %s -> %s", k, cmp.Or(lv, "unknown"), cmp.Or(wv, "default")))
		}
	}
	return diffs
}

func providerInUse(p model.StorageProviderState) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, r := range p.InUseBy {
		if r != "" {
			seen[r] = struct{}{}
		}
	}
	for _, b := range p.Backends {
		for _, r := range b.InUseBy {
			if r != "" {
				seen[r] = struct{}{}
			}
		}
	}
	for r := range seen {
		out = append(out, r)
	}
	slices.Sort(out)
	return out
}

func (s *Service) ApplyCluster(ctx context.Context, req ClusterApplyRequest) (store.Operation, bool, error) {
	if s.store == nil || s.ops == nil {
		return store.Operation{}, false, ErrStoreUnavailable
	}
	if !req.Source.Valid() {
		return store.Operation{}, false, clusterValidationError{err: fmt.Errorf("invalid source %q (expected cli or console)", req.Source)}
	}

	preBase, err := s.readClusterBaseline(ctx)
	if err != nil {
		return store.Operation{}, false, err
	}
	preSpec, _, err := validateAndNormalizeSpec(req.Spec, preBase)
	if err != nil {
		return store.Operation{}, false, err
	}
	if preSpec.Components.Server != "" {
		curServer := preBase.components["server"]
		if curServer == "" || !cluster.SameLiveComponentVersion(curServer, preSpec.Components.Server) {
			return store.Operation{}, false, clusterValidationError{
				err: fmt.Errorf("component server upgrades (%s -> %s) must be run via mooctl cluster apply over SSH; Moostack server cannot self-upgrade its server workload or cluster permissions", cmp.Or(curServer, "unknown"), preSpec.Components.Server),
			}
		}
	}
	if len(preSpec.Nodes) > 0 {
		_, sshReasons, err := planNodeChanges(preSpec.Nodes, preBase)
		if err != nil {
			return store.Operation{}, false, err
		}
		if len(sshReasons) > 0 {
			return store.Operation{}, false, clusterValidationError{
				err: errors.New(strings.Join(sshReasons, "; ")),
			}
		}
	}

	expectedRev := req.ExpectedClusterRevision
	submittedCreds := make(map[string]map[string]string, len(req.StorageCredentials))
	credHashes := make(map[string]string, len(req.StorageCredentials))
	for k, v := range req.StorageCredentials {
		submittedCreds[k] = maps.Clone(v)
		credHashes[k] = model.StorageSecretHash(v)
	}
	reqHash := idempotencyRequestHash(struct {
		Spec                    ClusterDesiredSpec `json:"spec"`
		Source                  model.AppSource    `json:"source"`
		StorageSecretHashes     map[string]string  `json:"storage_secret_hashes,omitempty"`
		ExpectedClusterRevision int64              `json:"expected_cluster_revision"`
		WaitForDomainProbe      bool               `json:"wait_for_domain_probe"`
	}{
		Spec:                    preSpec,
		Source:                  req.Source,
		StorageSecretHashes:     credHashes,
		ExpectedClusterRevision: expectedRev,
		WaitForDomainProbe:      req.WaitForDomainProbe,
	})

	return s.ops.Start(ctx, operations.StartRequest{
		Kind:             "cluster.apply",
		Target:           preSpec.Ref,
		RequestHash:      reqHash,
		IdempotencyKey:   req.IdempotencyKey,
		ExpectedRevision: &expectedRev,
	}, func(opCtx context.Context, h *operations.Handle) error {
		var domainWaitCh chan domainProbeOutcome
		if req.WaitForDomainProbe && preSpec.Domain != "" {
			domainWaitCh = s.registerDomainWait(h.ID())
			defer s.unregisterDomainWait(h.ID(), domainWaitCh)
		}
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: preSpec.Ref, Status: "running"})

		base, err := s.readClusterBaseline(opCtx)
		if err != nil {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: preSpec.Ref, Status: "failed"})
			return err
		}
		spec, cdStorage, err := validateAndNormalizeSpec(req.Spec, base)
		if err != nil {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: preSpec.Ref, Status: "failed"})
			return err
		}
		if spec.Components.Server != "" {
			curServer := base.components["server"]
			if curServer == "" || !cluster.SameLiveComponentVersion(curServer, spec.Components.Server) {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: spec.Ref, Status: "failed"})
				return fmt.Errorf("component server upgrades (%s -> %s) must be run via mooctl cluster apply over SSH", cmp.Or(curServer, "unknown"), spec.Components.Server)
			}
		}
		if len(spec.Nodes) > 0 {
			_, sshReasons, err := planNodeChanges(spec.Nodes, base)
			if err != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: spec.Ref, Status: "failed"})
				return err
			}
			if len(sshReasons) > 0 {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: spec.Ref, Status: "failed"})
				return errors.New(strings.Join(sshReasons, "; "))
			}
		}

		specByName := make(map[string]model.StorageProviderSpec, len(base.caps.StorageProviders))
		for _, sp := range base.caps.StorageProviders {
			specByName[sp.Name] = sp
		}
		defs := defaults.Load()
		storedProvByName := map[string]store.ClusterStorageProvider{}
		for _, p := range base.stored.Storage.Providers {
			storedProvByName[p.Name] = p
		}
		liveProvByName := map[string]model.StorageProviderState{}
		for _, p := range base.live.Storage {
			liveProvByName[p.Name] = p
		}

		wantStorageCfg := model.StorageConfig{
			Default: cdStorage.EffectiveDefault(),
			Providers: []model.StorageProvider{
				{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
			},
		}
		submittedHashes := map[string]string{}
		var nextStoreProviders []store.ClusterStorageProvider

		for _, provName := range slices.Sorted(maps.Keys(cdStorage.Providers)) {
			pCfg := cdStorage.Providers[provName]
			sp := specByName[provName]
			mergedCreds := map[string]string{}
			maps.Copy(mergedCreds, base.storageCreds[provName])
			for k, v := range submittedCreds[provName] {
				if v != "" {
					mergedCreds[k] = v
				}
			}
			for _, cs := range sp.Credentials {
				if cs.Required && mergedCreds[cs.Name] == "" {
					_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: spec.Ref, Status: "failed"})
					return fmt.Errorf("storage provider %s requires credential %q", provName, cs.Name)
				}
			}
			secretHash := model.StorageSecretHash(mergedCreds)
			if len(submittedCreds[provName]) > 0 {
				submittedHashes[provName] = secretHash
			}

			wantVer := ""
			if sp.Versioned {
				wantVer = cmp.Or(pCfg.Version, storedProvByName[provName].Version, defs.Storage[base.engine.Type][provName], liveProvByName[provName].Version)
				if wantVer == "" {
					_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: spec.Ref, Status: "failed"})
					return fmt.Errorf("storage provider %s requires a version", provName)
				}
			}
			provOpts := effectiveProviderOpts(pCfg, sp)
			backMap := effectiveBackends(provName, pCfg, sp)
			var (
				modelBacks []model.StorageBackend
				storeBacks []store.ClusterStorageBackend
			)
			for _, bn := range slices.Sorted(maps.Keys(backMap)) {
				modelBacks = append(modelBacks, model.StorageBackend{Name: bn, Options: backMap[bn]})
				storeBacks = append(storeBacks, store.ClusterStorageBackend{Name: bn, Options: backMap[bn]})
			}
			wantStorageCfg.Providers = append(wantStorageCfg.Providers, model.StorageProvider{
				Name:        provName,
				Version:     wantVer,
				Options:     provOpts,
				SecretHash:  secretHash,
				Credentials: mergedCreds,
				Backends:    modelBacks,
			})

			secretRefs := map[string]string{}
			for _, cs := range sp.Credentials {
				key := cs.DefaultSecretKey
				if raw := pCfg.Values[cs.Name]; raw != "" {
					if tpl, terr := clusterdir.ParseTemplate(raw); terr == nil {
						if sk, ok := tpl.IsSingleSecretRef(); ok {
							key = sk
						}
					}
				}
				if key != "" {
					secretRefs[cs.Name] = key
				}
			}
			nextStoreProviders = append(nextStoreProviders, store.ClusterStorageProvider{
				Name:       provName,
				Version:    wantVer,
				Options:    provOpts,
				SecretRefs: secretRefs,
				SecretHash: secretHash,
				Shorthand:  len(pCfg.Backends) == 0,
				Backends:   storeBacks,
			})
		}

		storagePlan, _, _, err := planClusterStorage(cdStorage, base, submittedHashes)
		if err != nil {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: spec.Ref, Status: "failed"})
			return err
		}

		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: spec.Ref, Status: "done", Checkpointed: true})

		curRev := base.stored.Revision
		rec := initialClusterRecordFromBaseline(base)
		rec.Ref = spec.Ref
		rec.Source = req.Source
		if rec.Components == nil {
			rec.Components = map[string]string{}
		}
		if spec.Components.Zot != "" {
			rec.Components["zot"] = spec.Components.Zot
		}
		if spec.Components.CertManager != "" {
			rec.Components["cert_manager"] = spec.Components.CertManager
		}

		checkpointState := func() error {
			rec.UpdatedAt = time.Now().UTC()
			saved, err := s.store.PutClusterState(opCtx, rec, curRev)
			if err != nil {
				return err
			}
			curRev = saved.Revision
			return nil
		}

		var stagesApplied []string
		checkpointedAny := false

		wantACME := spec.ACME
		if base.hasPublicNode && base.live.ACME != wantACME {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "acme", Target: "acme", Status: "running"})
			modelNodes := modelNodesFromBaseline(base)
			err := s.cluster.ReconcileACME(opCtx, wantACME, modelNodes, func(p orchestrator.Progress) {
				_ = h.Emit(opCtx, "progress", ProgressEventPayload{
					Phase:   "acme",
					Step:    p.Step,
					Item:    p.Item,
					State:   p.State,
					Outcome: p.Outcome,
				})
			})
			if err != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "acme", Target: "acme", Status: "failed"})
				return err
			}
			rec.ACME = wantACME
			if err := checkpointState(); err != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "acme", Target: "acme", Status: "failed"})
				return err
			}
			checkpointedAny = true
			stagesApplied = append(stagesApplied, "acme")
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "acme", Target: "acme", Status: "done", Checkpointed: true})
		} else if rec.ACME != wantACME {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "acme", Target: "acme", Status: "running"})
			rec.ACME = wantACME
			if err := checkpointState(); err != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "acme", Target: "acme", Status: "failed"})
				return err
			}
			checkpointedAny = true
			stagesApplied = append(stagesApplied, "acme")
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "acme", Target: "acme", Status: "done", Checkpointed: true})
		}

		if storagePlan != nil {
			if storagePlan.NeedsReconcile {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "storage", Target: "storage", Status: "running"})
				err := s.cluster.ReconcileStorage(opCtx, wantStorageCfg, func(p orchestrator.Progress) {
					_ = h.Emit(opCtx, "progress", ProgressEventPayload{
						Phase:   "storage",
						Step:    p.Step,
						Item:    p.Item,
						State:   p.State,
						Outcome: p.Outcome,
					})
				})
				if err != nil {
					_ = h.Checkpoint(opCtx, store.OperationStage{Name: "storage", Target: "storage", Status: "failed"})
					return err
				}
			}
			rec.Storage = store.ClusterStorage{
				Default:   cdStorage.EffectiveDefault(),
				Providers: nextStoreProviders,
			}
			if err := checkpointState(); err != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "storage", Target: "storage", Status: "failed"})
				return err
			}
			checkpointedAny = true
			stagesApplied = append(stagesApplied, "storage")
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "storage", Target: "storage", Status: "done", Checkpointed: true})
		}

		wantFeatures := model.ClusterFeatures{MetricsServer: spec.Features.MetricsServer}
		if wantFeatures.MetricsServer {
			wantFeatures.MetricsServerVersion = cmp.Or(
				spec.Components.MetricsServer,
				base.components["metrics_server"],
				defs.Components.MetricsServer,
				base.live.Features.MetricsServerVersion,
			)
		}
		if wantFeatures.MetricsServer != base.live.Features.MetricsServer ||
			(wantFeatures.MetricsServer && base.live.Features.MetricsServerVersion != wantFeatures.MetricsServerVersion) {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "features", Target: "metrics_server", Status: "running"})
			err := s.cluster.ReconcileFeatures(opCtx, wantFeatures, func(p orchestrator.Progress) {
				_ = h.Emit(opCtx, "progress", ProgressEventPayload{
					Phase:   "features",
					Step:    p.Step,
					Item:    p.Item,
					State:   p.State,
					Outcome: p.Outcome,
				})
			})
			if err != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "features", Target: "metrics_server", Status: "failed"})
				return err
			}
			rec.Features = wantFeatures
			if rec.Components == nil {
				rec.Components = map[string]string{}
			}
			if wantFeatures.MetricsServer {
				rec.Components["metrics_server"] = wantFeatures.MetricsServerVersion
			} else {
				delete(rec.Components, "metrics_server")
			}
			if err := checkpointState(); err != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "features", Target: "metrics_server", Status: "failed"})
				return err
			}
			checkpointedAny = true
			stagesApplied = append(stagesApplied, "features")
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "features", Target: "metrics_server", Status: "done", Checkpointed: true})
		}

		domainChanged := spec.Domain != base.live.Domain || (base.hasStored && base.stored.Domain != spec.Domain)
		if !domainChanged && domainWaitCh != nil {
			s.unregisterDomainWait(h.ID(), domainWaitCh)
			domainWaitCh = nil
		}
		if domainChanged {
			prevDomain := base.live.Domain
			splitBrain := base.hasStored && base.stored.Domain != spec.Domain && base.live.Domain == spec.Domain
			if splitBrain {
				prevDomain = base.stored.Domain
			}
			oldConsoleHost := ""
			if prevDomain != "" {
				oldConsoleHost = clusterdir.ConsoleHost(prevDomain)
			}
			consoleHost := ""
			if spec.Domain != "" {
				consoleHost = clusterdir.ConsoleHost(spec.Domain)
			}

			rollbackDomain := func(origErr error, rollbackConsole, rollbackDefaultHosts bool) error {
				if orchestrator.IsLockLost(opCtx, origErr) {
					return origErr
				}
				err := origErr
				if rollbackConsole {
					checkpointStatus(opCtx, h, store.OperationStage{Name: "domain_rollback", Target: cmp.Or(oldConsoleHost, "none"), Status: "running"})
					rbCtx, rbCancel := lockAwareRollbackContext(opCtx, 10*time.Second)
					rbErr := s.cluster.ServeConsoleAt(rbCtx, oldConsoleHost)
					rbCancel()
					if rbErr != nil {
						checkpointStatus(opCtx, h, store.OperationStage{Name: "domain_rollback", Target: cmp.Or(oldConsoleHost, "none"), Status: "failed"})
						err = errors.Join(err, rbErr)
					} else {
						checkpointStatus(opCtx, h, store.OperationStage{Name: "domain_rollback", Target: cmp.Or(oldConsoleHost, "none"), Status: "done"})
					}
				}
				if rollbackDefaultHosts && !orchestrator.IsLockLost(opCtx, err) {
					checkpointStatus(opCtx, h, store.OperationStage{Name: "domain_default_hosts_rollback", Target: cmp.Or(prevDomain, "none"), Status: "running"})
					rbCtx, rbCancel := lockAwareRollbackContext(opCtx, 10*time.Second)
					rbErr := s.cluster.ServeDefaultHostsUnder(rbCtx, prevDomain)
					rbCancel()
					if rbErr != nil {
						checkpointStatus(opCtx, h, store.OperationStage{Name: "domain_default_hosts_rollback", Target: cmp.Or(prevDomain, "none"), Status: "failed"})
						err = errors.Join(err, rbErr)
					} else {
						checkpointStatus(opCtx, h, store.OperationStage{Name: "domain_default_hosts_rollback", Target: cmp.Or(prevDomain, "none"), Status: "done"})
					}
				}
				return err
			}

			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "domain", Target: cmp.Or(spec.Domain, "none"), Status: "running"})
			if domainWaitCh != nil {
				select {
				case early := <-domainWaitCh:
					s.unregisterDomainWait(h.ID(), domainWaitCh)
					domainWaitCh = nil
					if !early.ready {
						waitErr := errors.New(cmp.Or(early.errMsg, "domain probe did not succeed"))
						checkpointStatus(opCtx, h, store.OperationStage{Name: "domain", Target: cmp.Or(spec.Domain, "none"), Status: "failed"})
						return waitErr
					}
				default:
				}
			}
			movedConsole := false
			if spec.Domain != base.live.Domain {
				if err := s.cluster.ServeConsoleAt(opCtx, consoleHost); err != nil {
					if domainWaitCh != nil {
						s.unregisterDomainWait(h.ID(), domainWaitCh)
						domainWaitCh = nil
					}
					checkpointStatus(opCtx, h, store.OperationStage{Name: "domain", Target: cmp.Or(spec.Domain, "none"), Status: "failed"})
					return err
				}
				movedConsole = true
			}
			needsConsoleRollback := movedConsole || splitBrain
			if domainWaitCh != nil && spec.Domain != "" {
				var waitErr error
				if cpErr := h.Checkpoint(opCtx, store.OperationStage{Name: "domain_wait", Target: consoleHost, Status: "running"}); cpErr != nil && opCtx.Err() != nil {
					waitErr = context.Cause(opCtx)
				} else {
					waitTimeout := s.domainProbeTimeout
					if waitTimeout <= 0 {
						waitTimeout = defaultDomainProbeTimeout
					}
					timer := time.NewTimer(waitTimeout)
					select {
					case outcome := <-domainWaitCh:
						timer.Stop()
						if !outcome.ready {
							waitErr = errors.New(cmp.Or(outcome.errMsg, "domain probe did not succeed"))
						}
					case <-opCtx.Done():
						timer.Stop()
						waitErr = context.Cause(opCtx)
					case <-timer.C:
						waitErr = fmt.Errorf("timed out waiting for %s to answer", consoleHost)
					}
				}
				s.unregisterDomainWait(h.ID(), domainWaitCh)
				domainWaitCh = nil
				if waitErr != nil {
					checkpointStatus(opCtx, h, store.OperationStage{Name: "domain_wait", Target: consoleHost, Status: "failed"})
					waitErr = rollbackDomain(waitErr, needsConsoleRollback, false)
					checkpointStatus(opCtx, h, store.OperationStage{Name: "domain", Target: cmp.Or(spec.Domain, "none"), Status: "failed"})
					return waitErr
				}
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "domain_wait", Target: consoleHost, Status: "done"})
			} else if domainWaitCh != nil {
				s.unregisterDomainWait(h.ID(), domainWaitCh)
				domainWaitCh = nil
			}
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "domain_default_hosts", Target: cmp.Or(spec.Domain, "none"), Status: "running"})
			if err := s.cluster.ServeDefaultHostsUnder(opCtx, spec.Domain); err != nil {
				checkpointStatus(opCtx, h, store.OperationStage{Name: "domain_default_hosts", Target: cmp.Or(spec.Domain, "none"), Status: "failed"})
				err = rollbackDomain(err, needsConsoleRollback, true)
				checkpointStatus(opCtx, h, store.OperationStage{Name: "domain", Target: cmp.Or(spec.Domain, "none"), Status: "failed"})
				return err
			}
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "domain_default_hosts", Target: cmp.Or(spec.Domain, "none"), Status: "done"})
			rec.Domain = spec.Domain
			if err := checkpointState(); err != nil {
				err = rollbackDomain(err, needsConsoleRollback, true)
				checkpointStatus(opCtx, h, store.OperationStage{Name: "domain", Target: cmp.Or(spec.Domain, "none"), Status: "failed"})
				return err
			}
			checkpointedAny = true
			stagesApplied = append(stagesApplied, "domain")
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "domain", Target: cmp.Or(spec.Domain, "none"), Status: "done", Checkpointed: true})
		}

		if !checkpointedAny && (!base.hasStored || rec.Domain != base.stored.Domain || rec.ACME != base.stored.ACME || rec.Features != base.stored.Features) {
			if err := checkpointState(); err != nil {
				return err
			}
		}

		return h.Emit(opCtx, "result", ClusterApplyResult{
			Ref:             spec.Ref,
			ClusterRevision: curRev,
			StagesApplied:   stagesApplied,
		})
	})
}

func checkpointStatus(opCtx context.Context, h *operations.Handle, st store.OperationStage) {
	cpCtx, cancel := context.WithTimeout(context.WithoutCancel(opCtx), 5*time.Second)
	defer cancel()
	_ = h.Checkpoint(cpCtx, st)
}

func lockAwareRollbackContext(opCtx context.Context, timeout time.Duration) (context.Context, func()) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(opCtx), timeout)
	lost := orchestrator.LockLost(opCtx)
	if lost == nil {
		return ctx, cancel
	}
	select {
	case <-lost:
		cancel()
		return ctx, cancel
	default:
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-lost:
			cancel()
		case <-ctx.Done():
		case <-stop:
		}
	}()
	return ctx, func() {
		close(stop)
		<-done
		cancel()
	}
}

func initialClusterRecordFromBaseline(base clusterBaseline) store.ClusterRecord {
	comps := maps.Clone(base.components)
	if comps == nil {
		comps = map[string]string{}
	}
	if base.hasStored {
		rec := base.stored
		rec.Components = comps
		rec.Features = base.live.Features
		if base.hasPublicNode {
			rec.ACME = base.live.ACME
		}
		return rec
	}
	var provs []store.ClusterStorageProvider
	for _, ls := range base.live.Storage {
		if ls.Name == "" || ls.Name == "local" {
			continue
		}
		var backs []store.ClusterStorageBackend
		for _, lb := range ls.Backends {
			backs = append(backs, store.ClusterStorageBackend{
				Name:    lb.Name,
				Options: maps.Clone(lb.Options),
			})
		}
		provs = append(provs, store.ClusterStorageProvider{
			Name:       ls.Name,
			Version:    ls.Version,
			Options:    maps.Clone(ls.Options),
			SecretHash: ls.SecretHash,
			Shorthand:  len(ls.Backends) == 1 && ls.Backends[0].Name == ls.Name,
			Backends:   backs,
		})
	}
	return store.ClusterRecord{
		Ref:        base.ref,
		Engine:     base.engine,
		Components: comps,
		Features:   base.live.Features,
		Storage: store.ClusterStorage{
			Default:   "local",
			Providers: provs,
		},
		ACME:   base.live.ACME,
		Domain: base.live.Domain,
	}
}

func modelNodesFromBaseline(base clusterBaseline) []model.Node {
	storedByName := make(map[string]store.NodeRecord, len(base.storedNodes))
	for _, sn := range base.storedNodes {
		if sn.Status == store.NodeStatusPendingUninstall || sn.Status == store.NodeStatusUninstalling {
			continue
		}
		storedByName[sn.Name] = sn
	}
	var out []model.Node
	for _, ln := range base.liveNodes {
		mn := model.Node{
			Name:         ln.Name,
			ControlPlane: ln.ControlPlane,
			Architecture: ln.Architecture,
		}
		if addr, err := netip.ParseAddr(ln.Address); err == nil {
			mn.PrivateAddress = addr
		}
		if pub, err := netip.ParseAddr(ln.PublicAddress); err == nil {
			mn.PublicAddress = pub
		}
		if sn, ok := storedByName[ln.Name]; ok {
			if !mn.PublicAddress.IsValid() {
				if pub, err := netip.ParseAddr(sn.PublicAddress); err == nil {
					mn.PublicAddress = pub
				}
			}
			if !mn.PrivateAddress.IsValid() {
				if priv, err := netip.ParseAddr(sn.PrivateAddress); err == nil {
					mn.PrivateAddress = priv
				}
			}
		}
		out = append(out, mn)
	}
	return out
}

// ExportCluster renders the merged persisted and live cluster state as canonical
// cluster.yaml, emitting ${secrets.<NAME>} references for provider credentials
// and omitting target for nodes with no recorded SSH target.
func (s *Service) ExportCluster(ctx context.Context) ([]byte, error) {
	base, err := s.readClusterBaseline(ctx)
	if err != nil {
		return nil, err
	}
	c := buildExportedCluster(base)
	return clusterdir.MarshalCluster(c)
}

func buildExportedCluster(base clusterBaseline) clusterdir.Cluster {
	specByName := make(map[string]model.StorageProviderSpec, len(base.caps.StorageProviders))
	for _, sp := range base.caps.StorageProviders {
		specByName[sp.Name] = sp
	}
	storedProvByName := map[string]store.ClusterStorageProvider{}
	for _, p := range base.stored.Storage.Providers {
		storedProvByName[p.Name] = p
	}

	acme := base.live.ACME
	if !base.hasPublicNode && base.hasStored {
		acme = base.stored.ACME
	}

	storedNodeByName := make(map[string]store.NodeRecord, len(base.storedNodes))
	for _, sn := range base.storedNodes {
		storedNodeByName[sn.Name] = sn
	}
	nodes := map[string]clusterdir.DeclaredNode{}
	for _, ln := range base.liveNodes {
		sn, hasStored := storedNodeByName[ln.Name]
		if hasStored && (sn.Status == store.NodeStatusPendingUninstall || sn.Status == store.NodeStatusUninstalling) {
			continue
		}
		decl := clusterdir.DeclaredNode{
			ControlPlane: ln.ControlPlane,
		}
		if hasStored {
			decl.Target = sn.Target
			if addr, err := netip.ParseAddr(strings.TrimSpace(sn.PrivateAddress)); err == nil {
				if u := addr.Unmap(); u.Is4() && u.IsPrivate() {
					decl.PrivateAddress = u
				}
			}
		}
		if !decl.PrivateAddress.IsValid() {
			if addr, err := netip.ParseAddr(strings.TrimSpace(ln.Address)); err == nil {
				if u := addr.Unmap(); u.Is4() && u.IsPrivate() {
					decl.PrivateAddress = u
				}
			}
		}
		nodes[ln.Name] = decl
	}
	for _, sn := range base.storedNodes {
		if sn.Status == store.NodeStatusPendingUninstall || sn.Status == store.NodeStatusUninstalling {
			continue
		}
		if _, exists := nodes[sn.Name]; exists {
			continue
		}
		decl := clusterdir.DeclaredNode{
			Target:       sn.Target,
			ControlPlane: sn.ControlPlane,
		}
		if addr, err := netip.ParseAddr(strings.TrimSpace(sn.PrivateAddress)); err == nil {
			if u := addr.Unmap(); u.Is4() && u.IsPrivate() {
				decl.PrivateAddress = u
			}
		}
		nodes[sn.Name] = decl
	}

	storage := clusterdir.Storage{}
	var provs map[string]clusterdir.StorageProviderConfig
	for _, ls := range base.live.Storage {
		sp, ok := specByName[ls.Name]
		if !ok || sp.BuiltIn || ls.Name == "local" {
			continue
		}
		if provs == nil {
			provs = map[string]clusterdir.StorageProviderConfig{}
		}
		storedProv := storedProvByName[ls.Name]
		values := map[string]string{}
		for _, opt := range sp.ProviderOptions {
			if v := ls.Options[opt.Name]; v != "" && v != opt.Default {
				values[opt.Name] = v
			}
		}
		for _, cs := range sp.Credentials {
			secretKey := cmp.Or(storedProv.SecretRefs[cs.Name], cs.DefaultSecretKey)
			if secretKey != "" && (cs.Required || base.storageCreds[ls.Name][cs.Name] != "") {
				values[cs.Name] = "${secrets." + secretKey + "}"
			}
		}
		pc := clusterdir.StorageProviderConfig{
			Version: cmp.Or(ls.Version, storedProv.Version),
			Values:  values,
		}
		shorthand := len(ls.Backends) == 1 && ls.Backends[0].Name == ls.Name && (storedProv.Name == "" || storedProv.Shorthand)
		if shorthand {
			for _, opt := range sp.BackendOptions {
				if v := ls.Backends[0].Options[opt.Name]; v != "" && v != opt.Default {
					pc.Values[opt.Name] = v
				}
			}
		} else if len(ls.Backends) > 0 {
			pc.Backends = make(map[string]map[string]string, len(ls.Backends))
			for _, b := range ls.Backends {
				bOpts := map[string]string{}
				for _, opt := range sp.BackendOptions {
					if v := b.Options[opt.Name]; v != "" && v != opt.Default {
						bOpts[opt.Name] = v
					}
				}
				pc.Backends[b.Name] = bOpts
			}
		}
		if len(pc.Values) == 0 {
			pc.Values = nil
		}
		provs[ls.Name] = pc
	}
	storage.Providers = provs
	if def := base.stored.Storage.Default; def != "" && def != "local" {
		if _, ok := storage.BackendProvider(def); ok {
			storage.Default = def
		}
	}

	comps := clusterdir.Components{
		Zot:         base.components["zot"],
		CertManager: base.components["cert_manager"],
	}
	if sv := base.components["server"]; sv != "" && defaults.IsOCITag(sv) && !cluster.IsTarballConsoleVersion(sv) {
		if base.live.Console.Image == "" || base.live.Console.Image == cluster.ConsoleImageRef(sv) {
			comps.Server = sv
		}
	}
	if base.live.Features.MetricsServer {
		if mv := cmp.Or(base.live.Features.MetricsServerVersion, base.components["metrics_server"]); mv != "" && defaults.IsOCITag(mv) {
			comps.MetricsServer = mv
		}
	}

	return clusterdir.Cluster{
		Ref: base.ref,
		Engine: clusterdir.Engine{
			Type:    base.engine.Type,
			Version: base.engine.Version,
		},
		Domain: base.live.Domain,
		ACME: clusterdir.ACME{
			Email:  acme.Email,
			Server: acme.Server,
			CA:     acme.CA,
		},
		Nodes:    nodes,
		Features: clusterdir.Features{MetricsServer: base.live.Features.MetricsServer},
		Storage:  storage,
		Components: comps,
	}
}

type ClusterLockRequest struct {
	Kind string `json:"kind,omitempty"`
}

func (s *Service) HoldClusterLock(ctx context.Context, kind string, hold func(holdCtx context.Context, holdID string) error) error {
	if s.store == nil || s.ops == nil {
		return ErrStoreUnavailable
	}
	if hold == nil {
		return errors.New("cluster lock hold callback is required")
	}
	kind = strings.TrimSpace(kind)
	if kind == "" {
		kind = "cluster.lock"
	}
	switch kind {
	case "cluster.lock", "cluster.remove":
	default:
		return clusterValidationError{err: fmt.Errorf("unsupported cluster lock kind %q", kind)}
	}
	holdID, err := randomSecretHex(8)
	if err != nil {
		return err
	}
	entry := &clusterLockHold{done: make(chan struct{})}
	var runErr error
	defer func() {
		entry.err = runErr
		s.clusterLocksMu.Lock()
		delete(s.clusterLocks, holdID)
		s.clusterLocksMu.Unlock()
		close(entry.done)
	}()
	runErr = s.ops.RunSync(ctx, kind, func(opCtx context.Context) error {
		holdCtx, cancelHold := context.WithCancelCause(opCtx)
		defer cancelHold(nil)
		s.clusterLocksMu.Lock()
		if s.clusterLocks == nil {
			s.clusterLocks = map[string]*clusterLockHold{}
		}
		entry.opID = operations.OperationID(opCtx)
		entry.holdCtx = holdCtx
		entry.cancel = cancelHold
		s.clusterLocks[holdID] = entry
		s.clusterLocksMu.Unlock()
		return hold(holdCtx, holdID)
	})
	return runErr
}

func (s *Service) ConfirmClusterLock(ctx context.Context, holdID string) error {
	if s.store == nil || s.ops == nil {
		return ErrStoreUnavailable
	}
	holdID = strings.TrimSpace(holdID)
	if holdID == "" {
		return orchestrator.ErrLockLost
	}
	s.clusterLocksMu.Lock()
	h, ok := s.clusterLocks[holdID]
	s.clusterLocksMu.Unlock()
	if !ok || h.holdCtx == nil || h.holdCtx.Err() != nil {
		return orchestrator.ErrLockLost
	}
	if err := s.ops.ConfirmOperationLock(ctx, h.opID); err != nil {
		if errors.Is(err, store.ErrLockNotOwned) {
			if h.cancel != nil {
				h.cancel(orchestrator.ErrLockLost)
			}
			return orchestrator.ErrLockLost
		}
		if errors.Is(err, operations.ErrManagerClosed) {
			if h.cancel != nil {
				h.cancel(operations.ErrManagerClosed)
			}
			return orchestrator.ErrLockLost
		}
		return err
	}
	s.clusterLocksMu.Lock()
	cur, still := s.clusterLocks[holdID]
	s.clusterLocksMu.Unlock()
	if !still || cur != h || h.holdCtx.Err() != nil {
		return orchestrator.ErrLockLost
	}
	return nil
}

func (s *Service) ReleaseClusterLock(ctx context.Context, holdID string) error {
	holdID = strings.TrimSpace(holdID)
	if holdID == "" {
		return store.ErrNotFound
	}
	s.clusterLocksMu.Lock()
	h, ok := s.clusterLocks[holdID]
	s.clusterLocksMu.Unlock()
	if !ok {
		return store.ErrNotFound
	}
	h.cancel(nil)
	select {
	case <-h.done:
		return h.err
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

type BootstrapNode struct {
	Name           string `json:"name"`
	Target         string `json:"target,omitempty"`
	HostKey        string `json:"host_key,omitempty"`
	PrivateAddress string `json:"private_address"`
	Interface      string `json:"interface,omitempty"`
	PublicAddress  string `json:"public_address,omitempty"`
	Architecture   string `json:"architecture,omitempty"`
	MemoryMiB      int    `json:"memory_mib,omitempty"`
}

type UpgradeLockRequest struct {
	Kind       string `json:"kind,omitempty"`
	TTLSeconds int    `json:"ttl_seconds,omitempty"`
}

type UpgradeLockResponse struct {
	OperationID string    `json:"operation_id"`
	Token       string    `json:"token"`
	ExpiresAt   time.Time `json:"expires_at"`
	TTLSeconds  int       `json:"ttl_seconds,omitempty"`
}

type UpgradeLockTokenRequest struct {
	Token      string `json:"token"`
	TTLSeconds int    `json:"ttl_seconds,omitempty"`
}

type UpgradeLockReleaseRequest struct {
	Token  string                `json:"token"`
	Status store.OperationStatus `json:"status,omitempty"`
	Error  string                `json:"error,omitempty"`
}

func (s *Service) AcquireUpgradeLock(ctx context.Context, kind string, ttl time.Duration) (UpgradeLockResponse, error) {
	if s.store == nil || s.ops == nil {
		return UpgradeLockResponse{}, ErrStoreUnavailable
	}
	kind = strings.TrimSpace(kind)
	if kind == "" {
		kind = "cluster.upgrade"
	}
	if kind != "cluster.upgrade" && kind != "cluster.backfill" {
		return UpgradeLockResponse{}, clusterValidationError{err: fmt.Errorf("unsupported upgrade lock kind %q", kind)}
	}
	clamped := operations.ClampDurableLockTTL(ttl)
	lock, err := s.ops.AcquireDurableLock(ctx, kind, clamped)
	if err != nil {
		return UpgradeLockResponse{}, err
	}
	return UpgradeLockResponse{
		OperationID: lock.OperationID,
		Token:       lock.OwnerToken,
		ExpiresAt:   lock.ExpiresAt,
		TTLSeconds:  int(clamped / time.Second),
	}, nil
}

func (s *Service) RenewUpgradeLock(ctx context.Context, opID, token string, ttl time.Duration) (UpgradeLockResponse, error) {
	if s.store == nil || s.ops == nil {
		return UpgradeLockResponse{}, ErrStoreUnavailable
	}
	clamped := operations.ClampDurableLockTTL(ttl)
	lock, err := s.ops.RenewDurableLock(ctx, opID, token, clamped)
	if err != nil {
		return UpgradeLockResponse{}, err
	}
	return UpgradeLockResponse{
		OperationID: lock.OperationID,
		Token:       lock.OwnerToken,
		ExpiresAt:   lock.ExpiresAt,
		TTLSeconds:  int(clamped / time.Second),
	}, nil
}

func (s *Service) ReleaseUpgradeLock(ctx context.Context, opID, token string, status store.OperationStatus, errMsg string) error {
	if s.store == nil || s.ops == nil {
		return ErrStoreUnavailable
	}
	if status == "" {
		status = store.OpSucceeded
	}
	if !status.Terminal() {
		return clusterValidationError{err: fmt.Errorf("invalid terminal status %q", status)}
	}
	return s.ops.FinishDurableLock(ctx, opID, token, status, errMsg)
}

type BootstrapClusterRequest struct {
	Ref              string            `json:"ref"`
	Engine           store.EngineSpec  `json:"engine"`
	Components       map[string]string `json:"components,omitempty"`
	ControlPlane     *BootstrapNode    `json:"control_plane,omitempty"`
	CheckLockOnly    bool              `json:"check_lock_only,omitempty"`
	UpgradeLockID    string            `json:"upgrade_lock_id,omitempty"`
	UpgradeLockToken string            `json:"upgrade_lock_token,omitempty"`
}

func (s *Service) BootstrapCluster(ctx context.Context, req BootstrapClusterRequest) error {
	if s.store == nil || s.ops == nil {
		return ErrStoreUnavailable
	}
	if req.CheckLockOnly {
		return s.ops.RunSync(ctx, "cluster.lock-check", func(context.Context) error { return nil })
	}
	refStr := strings.TrimSpace(req.Ref)
	if refStr != "" {
		parsed, err := clusterdir.ParseRef(refStr)
		if err != nil {
			return clusterValidationError{err: fmt.Errorf("ref: %w", err)}
		}
		refStr = parsed.String()
	}
	engType := strings.TrimSpace(req.Engine.Type)
	engVer := strings.TrimSpace(req.Engine.Version)
	if engType != "" && engType != defaults.Load().Engine.Type {
		return clusterValidationError{err: fmt.Errorf("unsupported engine type %q", engType)}
	}
	if engVer != "" && !defaults.IsValidVersion(engVer) {
		return clusterValidationError{err: fmt.Errorf("invalid engine version %q", engVer)}
	}

	cleanComps := make(map[string]string, len(req.Components))
	for k, v := range req.Components {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		switch k {
		case "server", "metrics_server":
			if !defaults.IsOCITag(v) {
				return clusterValidationError{err: fmt.Errorf("component %s: invalid version tag %q", k, v)}
			}
		case "zot", "cert_manager":
			if !defaults.IsValidVersion(v) {
				return clusterValidationError{err: fmt.Errorf("component %s: invalid version %q", k, v)}
			}
		default:
			return clusterValidationError{err: fmt.Errorf("unknown component %q", k)}
		}
		cleanComps[k] = v
	}

	var cpRec *store.NodeRecord
	if req.ControlPlane != nil {
		cp := req.ControlPlane
		if err := clusterdir.CheckName(cp.Name); err != nil {
			return clusterValidationError{err: fmt.Errorf("control_plane.name: %w", err)}
		}
		priv, err := netip.ParseAddr(strings.TrimSpace(cp.PrivateAddress))
		if err != nil || !priv.Unmap().Is4() || !priv.Unmap().IsPrivate() {
			return clusterValidationError{err: fmt.Errorf("control_plane.private_address %q is not a private IPv4 address", cp.PrivateAddress)}
		}
		priv = priv.Unmap()
		if err := checkClusterCIDROverlap(priv); err != nil {
			return clusterValidationError{err: fmt.Errorf("control_plane.private_address: %w", err)}
		}
		var pubStr string
		if raw := strings.TrimSpace(cp.PublicAddress); raw != "" {
			pub, err := netip.ParseAddr(raw)
			if err != nil || !isPublicIPv4(pub) {
				return clusterValidationError{err: fmt.Errorf("control_plane.public_address %q is not a public IPv4 address", raw)}
			}
			pubStr = pub.Unmap().String()
		}
		if cp.MemoryMiB < 0 {
			return clusterValidationError{err: errors.New("control_plane.memory_mib cannot be negative")}
		}
		iface := strings.TrimSpace(cp.Interface)
		if iface != "" {
			if err := checkInterfaceName(iface); err != nil {
				return clusterValidationError{err: fmt.Errorf("control_plane.%w", err)}
			}
		}
		arch := strings.TrimSpace(cp.Architecture)
		if arch != "" && arch != "amd64" && arch != "arm64" {
			return clusterValidationError{err: fmt.Errorf("control_plane.architecture %q is not supported", arch)}
		}
		var target, hostKey string
		if strings.TrimSpace(cp.Target) != "" || strings.TrimSpace(cp.HostKey) != "" {
			var verr error
			target, hostKey, verr = validateSSHTargetAndHostKey(cp.Target, cp.HostKey)
			if verr != nil {
				return clusterValidationError{err: verr}
			}
			if target == "" || hostKey == "" {
				return clusterValidationError{err: errors.New("control_plane target and host_key must both be set")}
			}
		}
		cpRec = &store.NodeRecord{
			Name:           cp.Name,
			ControlPlane:   true,
			Target:         target,
			HostKey:        hostKey,
			PrivateAddress: priv.String(),
			Interface:      iface,
			PublicAddress:  pubStr,
			Architecture:   arch,
			MemoryMiB:      cp.MemoryMiB,
			Status:         store.NodeStatusActive,
		}
	}

	runBootstrap := func(ctx context.Context) error {
		now := time.Now().UTC()
		cur, err := s.store.GetClusterState(ctx)
		isNew := errors.Is(err, store.ErrNotFound)
		if err != nil && !isNew {
			return err
		}

		if isNew {
			if cleanComps["metrics_server"] != "" {
				return clusterValidationError{err: errors.New("components: metrics_server cannot be set while features.metrics_server is false")}
			}
		} else {
			if refStr != "" && cur.Ref != "" && refStr != cur.Ref {
				return clusterValidationError{err: fmt.Errorf("cluster ref cannot be changed in place (%s -> %s)", cur.Ref, refStr)}
			}
			if engType != "" && cur.Engine.Type != "" && engType != cur.Engine.Type {
				return clusterValidationError{err: fmt.Errorf("engine type cannot be changed in place (%s -> %s)", cur.Engine.Type, engType)}
			}
			if engVer != "" && cur.Engine.Version != "" && engVer != cur.Engine.Version {
				return clusterValidationError{err: fmt.Errorf("engine version cannot be changed in place (%s -> %s)", cur.Engine.Version, engVer)}
			}
			for _, imm := range []string{"zot", "cert_manager"} {
				if want := cleanComps[imm]; want != "" && cur.Components[imm] != "" && want != cur.Components[imm] {
					return clusterValidationError{err: fmt.Errorf("component %s cannot be changed in place (%s -> %s)", imm, cur.Components[imm], want)}
				}
			}
			if cleanComps["metrics_server"] != "" && !cur.Features.MetricsServer {
				return clusterValidationError{err: errors.New("components: metrics_server cannot be set while features.metrics_server is false")}
			}
		}

		var cpToWrite *store.NodeRecord
		if cpRec != nil {
			existingNodes, err := s.store.ListNodes(ctx)
			if err != nil {
				return err
			}
			next := *cpRec
			for _, n := range existingNodes {
				if n.ControlPlane && n.Name != next.Name {
					return clusterValidationError{err: fmt.Errorf("cluster already has control plane %s", n.Name)}
				}
				if n.Name == next.Name {
					if !n.ControlPlane {
						return clusterValidationError{err: fmt.Errorf("cannot promote worker %s to control plane", n.Name)}
					}
					if next.Target == "" {
						next.Target = n.Target
						next.HostKey = n.HostKey
					}
					if next.Interface == "" {
						next.Interface = n.Interface
					}
					if next.Architecture == "" {
						next.Architecture = n.Architecture
					}
					if next.MemoryMiB == 0 {
						next.MemoryMiB = n.MemoryMiB
					}
					next.CreatedAt = n.CreatedAt
				}
			}
			next.UpdatedAt = now
			cpToWrite = &next
		}

		if refStr != "" {
			if err := s.store.SetClusterMeta(ctx, "cluster_ref", refStr, now); err != nil {
				return err
			}
		}

		if isNew {
			rec := store.ClusterRecord{
				Ref: refStr,
				Engine: store.EngineSpec{
					Type:    cmp.Or(engType, defaults.Load().Engine.Type),
					Version: cmp.Or(engVer, defaults.Load().Engine.Version),
				},
				Components: cleanComps,
				Source:     model.AppSourceCLI,
				UpdatedAt:  now,
			}
			if s.cluster != nil {
				if live, lerr := s.cluster.ClusterState(ctx); lerr == nil {
					rec.Domain = live.Domain
					rec.ACME = live.ACME
					rec.Features = live.Features
				}
			}
			if _, err := s.store.PutClusterState(ctx, rec, 0); err != nil {
				return err
			}
		} else {
			changed := false
			if refStr != "" && cur.Ref == "" {
				cur.Ref = refStr
				changed = true
			}
			if engType != "" && cur.Engine.Type == "" {
				cur.Engine.Type = engType
				changed = true
			}
			if engVer != "" && cur.Engine.Version == "" {
				cur.Engine.Version = engVer
				changed = true
			}
			if len(cleanComps) > 0 {
				if cur.Components == nil {
					cur.Components = map[string]string{}
				}
				for k, v := range cleanComps {
					if cur.Components[k] != v {
						cur.Components[k] = v
						changed = true
					}
				}
			}
			if changed {
				cur.UpdatedAt = now
				if _, err := s.store.PutClusterState(ctx, cur, cur.Revision); err != nil {
					return err
				}
			}
		}

		if cpToWrite != nil {
			if err := s.store.UpsertNode(ctx, *cpToWrite); err != nil {
				return err
			}
		}
		return nil
	}
	if req.UpgradeLockID != "" || req.UpgradeLockToken != "" {
		if _, err := s.ops.RenewDurableLock(ctx, req.UpgradeLockID, req.UpgradeLockToken, time.Minute); err != nil {
			return err
		}
		return runBootstrap(ctx)
	}
	return s.ops.RunSync(ctx, "cluster.bootstrap", runBootstrap)
}
