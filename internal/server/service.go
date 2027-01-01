package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/moostackhq/moostack/internal/builder"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/operations"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/store"
)

// Cluster operates apps and reads cluster state.
type Cluster interface {
	orchestrator.Reader
	Capabilities() orchestrator.Capabilities
	IsReservedScope(name string) bool
	ClusterState(ctx context.Context) (model.ClusterState, error)
	ReconcileACME(ctx context.Context, acme model.ACMEConfig, nodes []model.Node, tell func(orchestrator.Progress)) error
	ReconcileFeatures(ctx context.Context, want model.ClusterFeatures, tell func(orchestrator.Progress)) error
	ReconcileStorage(ctx context.Context, want model.StorageConfig, tell func(orchestrator.Progress)) error
	StorageCredentials(ctx context.Context, provider string) (map[string]string, error)
	ServeConsoleAt(ctx context.Context, host string) error
	ServeDefaultHostsUnder(ctx context.Context, domain string) error
	Check(app model.App) error
	CheckOnCluster(ctx context.Context, app model.App) error
	App(ctx context.Context, app model.AppRef) (model.AppState, error)
	AppSecrets(ctx context.Context, app model.AppRef) (map[string]string, error)
	PutAppSecrets(ctx context.Context, app model.AppRef, secrets map[string]string) error
	Deploy(ctx context.Context, app model.App, tell func(orchestrator.Progress)) error
	Certificate(ctx context.Context, app model.AppRef, hosts []string, tell func(orchestrator.Progress)) error
	Remove(ctx context.Context, app model.AppRef, tell func(orchestrator.Progress)) error
	Logs(ctx context.Context, app model.AppRef, o orchestrator.LogOptions, w io.Writer) error
	Exec(ctx context.Context, app model.AppRef, o orchestrator.ExecOptions) error

	CreateJoinToken(ctx context.Context, ttl time.Duration) (model.JoinToken, error)
	DeleteJoinToken(ctx context.Context, id string) error
	ReconcileNodeIsolation(ctx context.Context, pending []model.Node, leaving string) error
	ReconcileNodeCertificates(ctx context.Context, acme model.ACMEConfig, added model.Node, leaving string) error
	DrainNode(ctx context.Context, name string, o orchestrator.RemoveOptions, tell func(orchestrator.Progress)) error
	UncordonNode(ctx context.Context, name string) error
	DeleteNode(ctx context.Context, name string, tell func(orchestrator.Progress)) error
	WaitNodeReady(ctx context.Context, n model.Node, tell func(orchestrator.Progress)) error
	NodeVolumes(ctx context.Context, name string) ([]string, error)
	RenderWorkerJoinScript(cfg model.WorkerJoinScriptConfig) (string, error)
	RenderWorkerJoinPayload(n model.Node, bundle model.JoinBundle) (model.WorkerJoinPayload, error)
	NodeUninstallCommand() string
	ServerTLSCA(ctx context.Context) (string, error)
	RunBuildJob(ctx context.Context, spec model.BuildJobSpec, onLog func(line string)) (model.BuildJobResult, error)
}

type ServiceOption func(*Service)

func WithRegistry(reg RegistryClient) ServiceOption {
	return func(s *Service) {
		s.registry = reg
	}
}

func WithBuilderEndpoint(fn func() string) ServiceOption {
	return func(s *Service) {
		s.builderEndpoint = fn
	}
}

func WithDomainProbeTimeout(d time.Duration) ServiceOption {
	return func(s *Service) {
		if d > 0 {
			s.domainProbeTimeout = d
		}
	}
}

type domainProbeOutcome struct {
	ready  bool
	errMsg string
}

type clusterLockHold struct {
	opID    string
	holdCtx context.Context
	cancel  context.CancelCauseFunc
	done    chan struct{}
	err     error
}

type pendingJoinRollback struct {
	status    store.JoinTokenStatus
	reason    string
	revokedAt *time.Time
	at        time.Time
	seq       uint64
}

// Service operates apps, reads cluster state, streams app logs and exec
// sessions, and manages cluster metadata.
type Service struct {
	cluster            Cluster
	store              store.Store
	ops                *operations.Manager
	bootID             string
	registry           RegistryClient
	builder            *builder.Manager
	builderEndpoint    func() string
	joinMu             sync.Mutex
	joinOpMu           sync.Mutex
	ephemeralJoins     map[string]ephemeralJoin
	preparingJoins     map[string]struct{}
	pendingRollbacks   map[string]pendingJoinRollback
	pendingRollbackSeq uint64
	domainWaitsMu      sync.Mutex
	domainWaits        map[string]chan domainProbeOutcome
	domainProbeTimeout time.Duration
	clusterLocksMu     sync.Mutex
	clusterLocks       map[string]*clusterLockHold
}

var _ orchestrator.Reader = (*Service)(nil)

func NewService(cluster Cluster, st store.Store) *Service {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return NewServiceWithBootID(cluster, st, hex.EncodeToString(b[:]))
}

func NewServiceWithBootID(cluster Cluster, st store.Store, bootID string) *Service {
	return NewServiceWithOptions(cluster, st, bootID)
}

func NewServiceWithOptions(cluster Cluster, st store.Store, bootID string, opts ...ServiceOption) *Service {
	var ops *operations.Manager
	if st != nil {
		ops = operations.New(st, bootID)
	}
	s := &Service{cluster: cluster, store: st, ops: ops, bootID: bootID}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	var assembler builder.IndexAssembler
	if a, ok := s.registry.(builder.IndexAssembler); ok {
		assembler = a
	}
	s.builder = builder.NewManager(cluster, builder.NewTokenStore(), assembler)
	return s
}

func (s *Service) BuilderTokens() *builder.TokenStore {
	if s.builder == nil {
		return nil
	}
	return s.builder.Tokens()
}

func (s *Service) resolveBuilderEndpoint() string {
	if s.builderEndpoint != nil {
		if ep := s.builderEndpoint(); ep != "" {
			return ep
		}
	}
	return ""
}

func (s *Service) Registry() RegistryClient {
	return s.registry
}

func (s *Service) Operations() *operations.Manager {
	return s.ops
}

func (s *Service) RecoverOperations(ctx context.Context) (int, error) {
	if s.ops == nil {
		return 0, nil
	}
	return s.ops.Recover(ctx)
}

func (s *Service) ListOperations(ctx context.Context, limit int) ([]store.Operation, error) {
	if s.ops == nil {
		return nil, nil
	}
	return s.ops.List(ctx, limit)
}

func (s *Service) GetOperation(ctx context.Context, id string) (store.Operation, error) {
	if s.ops == nil {
		return store.Operation{}, store.ErrNotFound
	}
	return s.ops.Get(ctx, id)
}

func (s *Service) SubscribeOperation(ctx context.Context, id string, afterSeq int64) (<-chan store.OperationEvent, func(), error) {
	if s.ops == nil {
		return nil, nil, store.ErrNotFound
	}
	return s.ops.Subscribe(ctx, id, afterSeq)
}

func (s *Service) ListRecentOperationEvents(ctx context.Context, id, eventType string, limit int) ([]store.OperationEvent, error) {
	if s.ops == nil {
		return nil, store.ErrNotFound
	}
	return s.ops.ListRecentEvents(ctx, id, eventType, limit)
}

func (s *Service) Shutdown(ctx context.Context) {
	if s.ops != nil {
		s.ops.Shutdown(ctx)
	}
	if closer, ok := s.registry.(io.Closer); ok {
		_ = closer.Close()
	}
}

type ClusterStatusResponse struct {
	Nodes            []model.NodeState           `json:"nodes"`
	State            model.ClusterState          `json:"state"`
	Environments     []model.EnvironmentRef      `json:"environments"`
	Apps             []model.AppState            `json:"apps"`
	StorageProviders []model.StorageProviderSpec `json:"storage_providers,omitempty"`
	Meta             map[string]string           `json:"meta,omitempty"`
	ClusterState     *store.ClusterRecord        `json:"cluster_state,omitempty"`
	NodeRecords      []store.NodeRecord          `json:"node_records,omitempty"`
}

type AppDetailResponse struct {
	App         model.AppState  `json:"app"`
	Running     []model.Running `json:"running"`
	Spec        *model.AppSpec  `json:"spec,omitempty"`
	AppRevision int64           `json:"app_revision,omitempty"`
	Source      model.AppSource `json:"source,omitempty"`
	SecretKeys  []string        `json:"secret_keys,omitempty"`
}

func (s *Service) PingStore(ctx context.Context) error {
	if s.store == nil {
		return nil
	}
	return s.store.Ping(ctx)
}

func (s *Service) SeedMetadata(ctx context.Context, meta map[string]string) error {
	if s.store == nil || len(meta) == 0 {
		return nil
	}
	now := time.Now().UTC()
	for k, v := range meta {
		if k == "" || v == "" {
			continue
		}
		if err := s.store.SetClusterMeta(ctx, k, v, now); err != nil {
			return err
		}
	}
	return nil
}

var ErrNodesRead = errors.New("reading cluster nodes")

type nodesReadError struct{ err error }

func (e nodesReadError) Error() string { return e.err.Error() }
func (e nodesReadError) Unwrap() error { return e.err }
func (e nodesReadError) Is(target error) bool {
	return target == ErrNodesRead
}

type PendingJoinSnapshot struct {
	ID              string                `json:"id"`
	NodeName        string                `json:"node_name,omitempty"`
	PrivateAddress  string                `json:"private_address,omitempty"`
	Target          string                `json:"target,omitempty"`
	Status          store.JoinTokenStatus `json:"status"`
	Error           string                `json:"error,omitempty"`
	BundleFetchedAt *time.Time            `json:"bundle_fetched_at,omitempty"`
	ExpiresAt       time.Time             `json:"expires_at"`
	RevokedAt       *time.Time            `json:"revoked_at,omitempty"`
}

type ClusterStateSnapshotResponse struct {
	ClusterState *store.ClusterRecord  `json:"cluster_state,omitempty"`
	NodeRecords  []store.NodeRecord    `json:"node_records,omitempty"`
	PendingJoins []PendingJoinSnapshot `json:"pending_joins,omitempty"`
}

func (s *Service) ClusterStateSnapshot(ctx context.Context) (ClusterStateSnapshotResponse, error) {
	if s.store == nil {
		return ClusterStateSnapshotResponse{}, nil
	}
	var resp ClusterStateSnapshotResponse
	if rec, err := s.store.GetClusterState(ctx); err == nil {
		recCopy := rec
		resp.ClusterState = &recCopy
	} else if !errors.Is(err, store.ErrNotFound) {
		return ClusterStateSnapshotResponse{}, fmt.Errorf("reading cluster state: %w", err)
	}
	if recs, err := s.store.ListNodes(ctx); err == nil && len(recs) > 0 {
		resp.NodeRecords = recs
	} else if err != nil {
		return ClusterStateSnapshotResponse{}, fmt.Errorf("listing cluster nodes: %w", err)
	}
	if toks, err := s.store.ListJoinTokens(ctx); err == nil {
		for _, tok := range toks {
			if tok.Status.Terminal() {
				continue
			}
			resp.PendingJoins = append(resp.PendingJoins, PendingJoinSnapshot{
				ID:              tok.ID,
				NodeName:        tok.NodeName,
				PrivateAddress:  tok.PrivateAddress,
				Target:          tok.Target,
				Status:          tok.Status,
				Error:           tok.Error,
				BundleFetchedAt: tok.BundleFetchedAt,
				ExpiresAt:       tok.ExpiresAt,
				RevokedAt:       tok.RevokedAt,
			})
		}
	} else {
		return ClusterStateSnapshotResponse{}, fmt.Errorf("listing join tokens: %w", err)
	}
	return resp, nil
}

func (s *Service) ClusterStatus(ctx context.Context) (ClusterStatusResponse, error) {
	nodes, err := s.cluster.Nodes(ctx)
	if err != nil {
		return ClusterStatusResponse{}, nodesReadError{err: err}
	}
	state, err := s.cluster.ClusterState(ctx)
	if err != nil {
		return ClusterStatusResponse{}, err
	}
	envs, err := s.cluster.Environments(ctx)
	if err != nil {
		return ClusterStatusResponse{}, err
	}
	apps, err := s.cluster.Apps(ctx)
	if err != nil {
		return ClusterStatusResponse{}, err
	}
	var (
		metaMap     map[string]string
		clusterRec  *store.ClusterRecord
		nodeRecords []store.NodeRecord
	)
	if s.store != nil {
		if entries, err := s.store.ListClusterMeta(ctx); err == nil && len(entries) > 0 {
			metaMap = make(map[string]string, len(entries))
			for _, e := range entries {
				metaMap[e.Key] = e.Value
			}
		} else if err != nil {
			slog.WarnContext(ctx, "reading cluster meta for status", "err", err)
		}
		if rec, err := s.store.GetClusterState(ctx); err == nil {
			recCopy := rec
			clusterRec = &recCopy
		} else if !errors.Is(err, store.ErrNotFound) {
			slog.WarnContext(ctx, "reading cluster state for status", "err", err)
		}
		if recs, err := s.store.ListNodes(ctx); err == nil && len(recs) > 0 {
			nodeRecords = recs
		} else if err != nil {
			slog.WarnContext(ctx, "listing node records for status", "err", err)
		}
	}
	return ClusterStatusResponse{
		Nodes:            nodes,
		State:            state,
		Environments:     envs,
		Apps:             apps,
		StorageProviders: s.cluster.Capabilities().StorageProviders,
		Meta:             metaMap,
		ClusterState:     clusterRec,
		NodeRecords:      nodeRecords,
	}, nil
}

func (s *Service) Environments(ctx context.Context) ([]model.EnvironmentRef, error) {
	return s.cluster.Environments(ctx)
}

func (s *Service) Apps(ctx context.Context) ([]model.AppState, error) {
	return s.cluster.Apps(ctx)
}

func (s *Service) App(ctx context.Context, ref model.AppRef) (AppDetailResponse, error) {
	app, err := s.cluster.App(ctx, ref)
	if err != nil {
		return AppDetailResponse{}, err
	}
	running, err := s.cluster.Running(ctx)
	if err != nil {
		return AppDetailResponse{}, err
	}
	var matched []model.Running
	for _, r := range running {
		if r.Project == ref.Project && r.Environment == ref.Environment && r.App == ref.Name {
			matched = append(matched, r)
		}
	}
	resp := AppDetailResponse{App: app, Running: matched}
	if s.store != nil {
		if rec, err := s.store.GetApp(ctx, ref); err == nil {
			specCopy := rec.Spec
			resp.Spec = &specCopy
			resp.AppRevision = rec.Revision
			resp.Source = rec.Source
			if len(rec.SecretHashes) > 0 {
				resp.SecretKeys = slices.Sorted(maps.Keys(rec.SecretHashes))
			}
		}
	}
	return resp, nil
}

func (s *Service) Running(ctx context.Context) ([]model.Running, error) {
	return s.cluster.Running(ctx)
}

const (
	defaultDomainProbeTimeout = 2*time.Minute + 30*time.Second
	maxDomainProbeErrBytes    = 512
)

func (s *Service) registerDomainWait(opID string) chan domainProbeOutcome {
	ch := make(chan domainProbeOutcome, 1)
	s.domainWaitsMu.Lock()
	if s.domainWaits == nil {
		s.domainWaits = map[string]chan domainProbeOutcome{}
	}
	s.domainWaits[opID] = ch
	s.domainWaitsMu.Unlock()
	return ch
}

func (s *Service) unregisterDomainWait(opID string, ch chan domainProbeOutcome) {
	s.domainWaitsMu.Lock()
	if cur, ok := s.domainWaits[opID]; ok && cur == ch {
		delete(s.domainWaits, opID)
	}
	s.domainWaitsMu.Unlock()
}

func (s *Service) DomainProbeReady(_ context.Context, opID string, ready bool, errMsg string) error {
	if strings.TrimSpace(opID) == "" {
		return errors.New("operation id is required")
	}
	s.domainWaitsMu.Lock()
	ch, ok := s.domainWaits[opID]
	if ok {
		delete(s.domainWaits, opID)
	}
	s.domainWaitsMu.Unlock()
	if !ok {
		return store.ErrNotFound
	}
	clean := sanitizeDomainProbeError(errMsg)
	ch <- domainProbeOutcome{ready: ready, errMsg: clean}
	return nil
}

func sanitizeDomainProbeError(raw string) string {
	trimmed := strings.TrimSpace(raw)
	var b strings.Builder
	b.Grow(min(len(trimmed), maxDomainProbeErrBytes))
	inCSI := false
	for i := 0; i < len(trimmed); {
		r, size := utf8.DecodeRuneInString(trimmed[i:])
		i += size
		if inCSI {
			if r >= 0x40 && r <= 0x7e {
				inCSI = false
			}
			continue
		}
		if r == 0x1b {
			if i < len(trimmed) && trimmed[i] == '[' {
				i++
				inCSI = true
			}
			continue
		}
		if r == 0x9b {
			inCSI = true
			continue
		}
		if r == '\n' || r == '\r' || r == '\t' || r == '\v' || r == '\f' {
			r = ' '
		} else if r < 0x20 || (r >= 0x7f && r <= 0x9f) {
			continue
		}
		n := utf8.RuneLen(r)
		if b.Len()+n > maxDomainProbeErrBytes {
			break
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}

func (s *Service) ContainerLogs(ctx context.Context, id string, o orchestrator.LogOptions, w io.Writer) error {
	return s.cluster.ContainerLogs(ctx, id, o, w)
}

func (s *Service) Nodes(ctx context.Context) ([]model.NodeState, error) {
	return s.cluster.Nodes(ctx)
}

func (s *Service) AppLogs(ctx context.Context, ref model.AppRef, o orchestrator.LogOptions, w io.Writer) error {
	return s.cluster.Logs(ctx, ref, o, w)
}

func (s *Service) Exec(ctx context.Context, ref model.AppRef, o orchestrator.ExecOptions) error {
	return s.cluster.Exec(ctx, ref, o)
}
