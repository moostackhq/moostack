package server_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/builder"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

type tornBaselineOrch struct {
	*orchestratortest.Fake
	onClusterState func(call int32)
	calls          atomic.Int32
}

func (o *tornBaselineOrch) ClusterState(ctx context.Context) (model.ClusterState, error) {
	n := o.calls.Add(1)
	st, err := o.Fake.ClusterState(ctx)
	if err == nil && o.onClusterState != nil {
		o.onClusterState(n)
	}
	return st, err
}

func TestClusterBaselineRetriesTornSnapshotAndFailsClosedOnPersistentDrift(t *testing.T) {
	t.Parallel()

	t.Run("retries once when concurrent apply enables metrics mid-read", func(t *testing.T) {
		ctx := t.Context()
		baseOrch := &orchestratortest.Fake{
			Supported: &orchestrator.Capabilities{
				MetricsServer:    true,
				StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
			},
		}
		if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, model.Node{
			Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.1"), Architecture: "amd64", MemoryMiB: 2048,
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		rawStore, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "torn-retry.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = rawStore.Close() })

		now := time.Now().UTC()
		seedRec, err := rawStore.PutClusterState(ctx, store.ClusterRecord{
			Ref: "acme/prod", Source: model.AppSourceCLI,
			Engine:    store.EngineSpec{Type: "primary", Version: "v1.37.2"},
			Features:  model.ClusterFeatures{MetricsServer: false},
			UpdatedAt: now,
		}, 0)
		if err != nil {
			t.Fatal(err)
		}

		orch := &tornBaselineOrch{Fake: baseOrch}
		orch.onClusterState = func(call int32) {
			if call != 1 {
				return
			}
			if err := baseOrch.ReconcileFeatures(ctx, model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: "v0.7.2"}, func(orchestrator.Progress) {}); err != nil {
				t.Errorf("concurrent ReconcileFeatures: %v", err)
			}
			if _, err := rawStore.PutClusterState(ctx, store.ClusterRecord{
				Ref: "acme/prod", Source: model.AppSourceConsole,
				Engine:    store.EngineSpec{Type: "primary", Version: "v1.37.2"},
				Features:  model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: "v0.7.2"},
				UpdatedAt: now.Add(time.Second),
			}, seedRec.Revision); err != nil {
				t.Errorf("concurrent PutClusterState: %v", err)
			}
		}

		svc := server.NewServiceWithOptions(orch, rawStore, "boot-torn-1")
		defer svc.Shutdown(context.Background())

		snap, err := svc.ClusterConfig(ctx)
		if err != nil {
			t.Fatalf("ClusterConfig: %v", err)
		}
		if snap.ClusterRevision != 2 || !snap.Features.MetricsServer {
			t.Fatalf("ClusterConfig returned torn snapshot: rev=%d metrics=%v, want rev=2 metrics=true",
				snap.ClusterRevision, snap.Features.MetricsServer)
		}
		if orch.calls.Load() < 2 {
			t.Fatalf("expected retry after torn read, calls=%d", orch.calls.Load())
		}

		plan, err := svc.PlanCluster(ctx, server.ClusterPlanRequest{
			Spec: server.ClusterDesiredSpec{
				Ref:      snap.Ref,
				Engine:   snap.Engine,
				Domain:   snap.Domain,
				ACME:     model.ACMEConfig{Email: "ops@example.com"},
				Features: snap.Features,
				Storage:  snap.Storage,
			},
		})
		if err != nil {
			t.Fatalf("PlanCluster: %v", err)
		}
		if plan.Features != nil {
			t.Fatalf("ACME-only plan unexpectedly changed features: %+v", plan.Features)
		}
	})

	t.Run("fails closed when revision keeps changing on every attempt", func(t *testing.T) {
		ctx := t.Context()
		baseOrch := &orchestratortest.Fake{
			Supported: &orchestrator.Capabilities{
				MetricsServer:    true,
				StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
			},
		}
		if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, model.Node{
			Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.1"), Architecture: "amd64", MemoryMiB: 2048,
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		rawStore, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "torn-fail.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = rawStore.Close() })

		now := time.Now().UTC()
		rec, err := rawStore.PutClusterState(ctx, store.ClusterRecord{
			Ref: "acme/prod", Source: model.AppSourceCLI,
			Engine:    store.EngineSpec{Type: "primary", Version: "v1.37.2"},
			UpdatedAt: now,
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		curRev := rec.Revision

		orch := &tornBaselineOrch{Fake: baseOrch}
		orch.onClusterState = func(call int32) {
			next, perr := rawStore.PutClusterState(ctx, store.ClusterRecord{
				Ref: "acme/prod", Source: model.AppSourceConsole,
				Engine:    store.EngineSpec{Type: "primary", Version: "v1.37.2"},
				UpdatedAt: now.Add(time.Duration(call) * time.Second),
			}, curRev)
			if perr == nil {
				curRev = next.Revision
			}
		}

		svc := server.NewServiceWithOptions(orch, rawStore, "boot-torn-2")
		defer svc.Shutdown(context.Background())

		if _, err := svc.ClusterConfig(ctx); !errors.Is(err, store.ErrRevisionMismatch) {
			t.Fatalf("ClusterConfig on persistent drift = %v, want ErrRevisionMismatch", err)
		}
	})
}

func newGitDeployTestService(t *testing.T) (*orchestratortest.Fake, *sqlite.Store, *server.Service, *server.Server) {
	t.Helper()
	orch := &orchestratortest.Fake{}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name: "cp-1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.1.2"), Architecture: "amd64", MemoryMiB: 1974,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := orch.ServeDefaultHostsUnder(t.Context(), "c1.example.com"); err != nil {
		t.Fatal(err)
	}
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "server.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	reg := &fakeRegistryClient{handler: ggcrregistry.New()}
	authSvc := auth.New(st)
	var builderSrv *httptest.Server
	svc := server.NewServiceWithOptions(orch, st, "boot-git-b2",
		server.WithRegistry(reg),
		server.WithBuilderEndpoint(func() string {
			if builderSrv != nil {
				return builderSrv.URL
			}
			return ""
		}),
	)
	t.Cleanup(func() { svc.Shutdown(context.Background()) })
	srv := server.New(svc, authSvc)
	builderSrv = httptest.NewServer(srv.BuilderHandler())
	t.Cleanup(builderSrv.Close)
	return orch, st, svc, srv
}

func TestGitDeployPinsConfirmedCommitAndRejectsDrift(t *testing.T) {
	t.Parallel()

	const (
		commitA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		commitB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	)

	t.Run("pins confirmed commit SHA in build request while preserving branch ref", func(t *testing.T) {
		orch, st, svc, srv := newGitDeployTestService(t)

		var seenBuildRef string
		orch.OnBuildJob = func(ctx context.Context, spec model.BuildJobSpec, _ func(string)) (model.BuildJobResult, error) {
			parsed := model.AppSpec{
				Project: "acme", Environment: "prod", Name: "api",
				Containers: []model.ContainerSpec{{Name: "web", Port: 8080, Replicas: 1}},
			}
			rep := builder.BuildResultReport{
				Spec:         &parsed,
				Architecture: spec.Architecture,
				CommitSHA:    commitA,
			}
			if !spec.PlanOnly {
				seenBuildRef = spec.Git.Ref
				rep.BuiltImages = map[string]string{"web": registry.Name + "/acme/prod/api/web@sha256:" + strings.Repeat("a", 64)}
			}
			_ = srv.BuilderTokens().RecordResult(spec.BuildID, rep)
			return model.BuildJobResult{}, nil
		}

		gitSpec := model.GitSourceSpec{URL: "https://github.com/acme/api.git", Ref: "main", Mode: model.GitBuildAppFile}
		plan, err := svc.PlanGitDeploy(t.Context(), server.GitDeployPlanRequest{Git: gitSpec})
		if err != nil {
			t.Fatalf("PlanGitDeploy: %v", err)
		}
		if plan.CommitSHA != commitA {
			t.Fatalf("plan.CommitSHA = %q, want %q", plan.CommitSHA, commitA)
		}

		cRev, aRev := plan.ClusterRevision, plan.AppRevision
		op, _, err := svc.GitDeploy(t.Context(), server.GitDeployRequest{
			Git:                     gitSpec,
			Spec:                    &model.AppSpec{Project: "acme", Environment: "prod", Name: "api"},
			Source:                  model.AppSourceCLI,
			PlannedAction:           plan.Action,
			ExpectedClusterRevision: &cRev,
			ExpectedAppRevision:     &aRev,
			ExpectedCommitSHA:       plan.CommitSHA,
		})
		if err != nil {
			t.Fatalf("GitDeploy: %v", err)
		}
		if got := waitOperationDone(t, svc, op.ID); got.Status != store.OpSucceeded {
			t.Fatalf("GitDeploy failed: %s", got.Error)
		}
		if seenBuildRef != commitA {
			t.Fatalf("build fetched ref %q, want pinned commit %q", seenBuildRef, commitA)
		}
		rec, err := st.GetApp(t.Context(), model.AppRef{Project: "acme", Environment: "prod", Name: "api"})
		if err != nil {
			t.Fatal(err)
		}
		if rec.Spec.Git == nil || rec.Spec.Git.Ref != "main" {
			t.Fatalf("persisted Git.Ref = %+v, want main", rec.Spec.Git)
		}
		if rec.Spec.Containers[0].Port != 8080 {
			t.Fatalf("deployed port = %d, want 8080", rec.Spec.Containers[0].Port)
		}
	})

	t.Run("rejects build if returned commit drifts from confirmed commit", func(t *testing.T) {
		orch, _, svc, srv := newGitDeployTestService(t)

		orch.OnBuildJob = func(ctx context.Context, spec model.BuildJobSpec, _ func(string)) (model.BuildJobResult, error) {
			if spec.PlanOnly {
				parsed := model.AppSpec{
					Project: "acme", Environment: "prod", Name: "api",
					Containers: []model.ContainerSpec{{Name: "web", Port: 8080, Replicas: 1}},
				}
				_ = srv.BuilderTokens().RecordResult(spec.BuildID, builder.BuildResultReport{
					Spec:         &parsed,
					Architecture: spec.Architecture,
					CommitSHA:    commitA,
				})
				return model.BuildJobResult{}, nil
			}
			parsed := model.AppSpec{
				Project: "acme", Environment: "prod", Name: "api",
				Containers: []model.ContainerSpec{{Name: "web", Port: 9000, Replicas: 1}},
			}
			_ = srv.BuilderTokens().RecordResult(spec.BuildID, builder.BuildResultReport{
				Spec:         &parsed,
				BuiltImages:  map[string]string{"web": registry.Name + "/acme/prod/api/web@sha256:" + strings.Repeat("b", 64)},
				Architecture: spec.Architecture,
				CommitSHA:    commitB,
			})
			return model.BuildJobResult{}, nil
		}

		gitSpec := model.GitSourceSpec{URL: "https://github.com/acme/api.git", Ref: "main", Mode: model.GitBuildAppFile}
		plan, err := svc.PlanGitDeploy(t.Context(), server.GitDeployPlanRequest{Git: gitSpec})
		if err != nil {
			t.Fatalf("PlanGitDeploy: %v", err)
		}
		cRev, aRev := plan.ClusterRevision, plan.AppRevision
		op, _, err := svc.GitDeploy(t.Context(), server.GitDeployRequest{
			Git:                     gitSpec,
			Spec:                    &model.AppSpec{Project: "acme", Environment: "prod", Name: "api"},
			Source:                  model.AppSourceCLI,
			PlannedAction:           plan.Action,
			ExpectedClusterRevision: &cRev,
			ExpectedAppRevision:     &aRev,
			ExpectedCommitSHA:       plan.CommitSHA,
		})
		if err != nil {
			t.Fatalf("GitDeploy start: %v", err)
		}
		got := waitOperationDone(t, svc, op.ID)
		if got.Status != store.OpFailed || !strings.Contains(got.Error, "commit changed") {
			t.Fatalf("drifted GitDeploy = (%s, %q), want failed with commit changed", got.Status, got.Error)
		}
		if _, err := orch.App(t.Context(), model.AppRef{Project: "acme", Environment: "prod", Name: "api"}); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Fatalf("drifted commit should not have deployed, orch.App err = %v", err)
		}
	})
}

func TestGitDeployPlanPreviewsSecretOverwritesAndRemovals(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	orch, _, svc, srv := newGitDeployTestService(t)

	orch.OnBuildJob = func(ctx context.Context, spec model.BuildJobSpec, _ func(string)) (model.BuildJobResult, error) {
		parsed := model.AppSpec{
			Project: "acme", Environment: "prod", Name: "api",
			Containers: []model.ContainerSpec{{
				Name: "web", Port: 8080, Replicas: 1,
				Env: map[string]string{
					"DB_PASS": "${secrets.DB_PASS}",
					"NEW_KEY": "${secrets.NEW_KEY}",
				},
			}},
		}
		_ = srv.BuilderTokens().RecordResult(spec.BuildID, builder.BuildResultReport{
			Spec:         &parsed,
			Architecture: spec.Architecture,
			CommitSHA:    strings.Repeat("a", 40),
		})
		return model.BuildJobResult{}, nil
	}

	seedOp, _, err := svc.ApplyApp(ctx, server.AppApplyRequest{
		Spec: model.AppSpec{
			Project: "acme", Environment: "prod", Name: "api",
			Containers: []model.ContainerSpec{{
				Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1,
				Env: map[string]string{
					"DB_PASS": "${secrets.DB_PASS}",
					"OLD_KEY": "${secrets.OLD_KEY}",
				},
			}},
		},
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: 0,
		ExpectedAppRevision:     0,
		Secrets: map[string]string{
			"DB_PASS": "console-managed-pass",
			"OLD_KEY": "console-only-secret",
		},
	})
	if err != nil {
		t.Fatalf("seed ApplyApp: %v", err)
	}
	if got := waitOperationDone(t, svc, seedOp.ID); got.Status != store.OpSucceeded {
		t.Fatalf("seed failed: %s", got.Error)
	}

	plan, err := svc.PlanGitDeploy(ctx, server.GitDeployPlanRequest{
		Git: model.GitSourceSpec{URL: "https://github.com/acme/api.git", Ref: "main", Mode: model.GitBuildAppFile},
		SecretHashes: map[string]string{
			"DB_PASS": model.SecretValueHash("cli-replacement-pass"),
			"NEW_KEY": model.SecretValueHash("new-secret-val"),
		},
	})
	if err != nil {
		t.Fatalf("PlanGitDeploy: %v", err)
	}

	wantActions := map[string]server.SecretAction{
		"DB_PASS": server.SecretActionChanged,
		"NEW_KEY": server.SecretActionAdded,
		"OLD_KEY": server.SecretActionRemoved,
	}
	gotActions := map[string]server.SecretAction{}
	for _, sc := range plan.SecretChanges {
		gotActions[sc.Key] = sc.Action
	}
	for k, want := range wantActions {
		if gotActions[k] != want {
			t.Fatalf("SecretChanges[%s] = %q, want %q (all: %+v)", k, gotActions[k], want, plan.SecretChanges)
		}
	}
	if !slices.ContainsFunc(plan.Warnings, func(w string) bool { return strings.Contains(w, "DB_PASS") }) {
		t.Fatalf("expected warning mentioning overwritten DB_PASS, got %v", plan.Warnings)
	}
	if !slices.ContainsFunc(plan.Warnings, func(w string) bool { return strings.Contains(w, "OLD_KEY") }) {
		t.Fatalf("expected warning mentioning removed OLD_KEY, got %v", plan.Warnings)
	}
}
