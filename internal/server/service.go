package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/operations"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/store"
)

// Cluster reads cluster state and streams app logs and exec sessions.
type Cluster interface {
	orchestrator.Reader
	Capabilities() orchestrator.Capabilities
	ClusterState(ctx context.Context) (model.ClusterState, error)
	App(ctx context.Context, app model.AppRef) (model.AppState, error)
	Logs(ctx context.Context, app model.AppRef, o orchestrator.LogOptions, w io.Writer) error
	Exec(ctx context.Context, app model.AppRef, o orchestrator.ExecOptions) error
}

// Service reads cluster state, streams app logs and exec sessions, and manages
// cluster metadata.
type Service struct {
	cluster Cluster
	store   store.Store
	ops     *operations.Manager
}

var _ orchestrator.Reader = (*Service)(nil)

func NewService(cluster Cluster, st store.Store) *Service {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return NewServiceWithBootID(cluster, st, hex.EncodeToString(b[:]))
}

func NewServiceWithBootID(cluster Cluster, st store.Store, bootID string) *Service {
	var ops *operations.Manager
	if st != nil {
		ops = operations.New(st, bootID)
	}
	return &Service{cluster: cluster, store: st, ops: ops}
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

func (s *Service) Shutdown(ctx context.Context) {
	if s.ops != nil {
		s.ops.Shutdown(ctx)
	}
}

type ClusterStatusResponse struct {
	Nodes            []model.NodeState           `json:"nodes"`
	State            model.ClusterState          `json:"state"`
	Environments     []model.EnvironmentRef      `json:"environments"`
	Apps             []model.AppState            `json:"apps"`
	StorageProviders []model.StorageProviderSpec `json:"storage_providers,omitempty"`
	Meta             map[string]string           `json:"meta,omitempty"`
}

type AppDetailResponse struct {
	App     model.AppState  `json:"app"`
	Running []model.Running `json:"running"`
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
	var metaMap map[string]string
	if s.store != nil {
		if entries, err := s.store.ListClusterMeta(ctx); err == nil && len(entries) > 0 {
			metaMap = make(map[string]string, len(entries))
			for _, e := range entries {
				metaMap[e.Key] = e.Value
			}
		}
	}
	return ClusterStatusResponse{
		Nodes:            nodes,
		State:            state,
		Environments:     envs,
		Apps:             apps,
		StorageProviders: s.cluster.Capabilities().StorageProviders,
		Meta:             metaMap,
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
	return AppDetailResponse{App: app, Running: matched}, nil
}

func (s *Service) Running(ctx context.Context) ([]model.Running, error) {
	return s.cluster.Running(ctx)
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
