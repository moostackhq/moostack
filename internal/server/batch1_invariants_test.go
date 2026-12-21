package server_test

import (
	"context"
	"errors"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/faulttest"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

type stepFaultStore struct {
	store.Store
	inj *faulttest.Injector
}

func (s *stepFaultStore) PutAppIntent(ctx context.Context, intent store.AppIntent) error {
	if s.inj != nil {
		if err := s.inj.Step("store.PutAppIntent." + string(intent.Stage)); err != nil {
			return err
		}
	}
	return s.Store.PutAppIntent(ctx, intent)
}

func (s *stepFaultStore) CommitAppIntent(ctx context.Context, rec store.AppRecord, expectedRevision int64, operationID string) (store.AppRecord, error) {
	if s.inj != nil {
		if err := s.inj.Step("store.CommitAppIntent"); err != nil {
			return store.AppRecord{}, err
		}
	}
	return s.Store.CommitAppIntent(ctx, rec, expectedRevision, operationID)
}

func (s *stepFaultStore) DeleteAppIntent(ctx context.Context, ref model.AppRef, operationID string) error {
	if s.inj != nil {
		if err := s.inj.Step("store.DeleteAppIntent"); err != nil {
			return err
		}
	}
	return s.Store.DeleteAppIntent(ctx, ref, operationID)
}

func (s *stepFaultStore) UpdateOperationStages(ctx context.Context, id string, stages []store.OperationStage, now time.Time) error {
	if s.inj != nil {
		for _, st := range stages {
			if st.Name == "deploy" && st.Status == "done" {
				if err := s.inj.Step("store.Checkpoint.deploy.done"); err != nil {
					return err
				}
				break
			}
		}
	}
	return s.Store.UpdateOperationStages(ctx, id, stages, now)
}

func (s *stepFaultStore) TransitionNodeStatusAndBumpRevision(
	ctx context.Context,
	name string,
	fromStatuses []store.NodeStatus,
	toStatus store.NodeStatus,
	uninstallToken string,
	fallbackInsert *store.NodeRecord,
	initCluster *store.ClusterRecord,
	now time.Time,
) (store.NodeRecord, int64, error) {
	if s.inj != nil {
		if err := s.inj.Step("store.TransitionNodeStatus." + string(toStatus)); err != nil {
			return store.NodeRecord{}, 0, err
		}
	}
	return s.Store.TransitionNodeStatusAndBumpRevision(ctx, name, fromStatuses, toStatus, uninstallToken, fallbackInsert, initCluster, now)
}

type stepFaultOrch struct {
	*orchestratortest.Fake
	inj *faulttest.Injector
}

func (o *stepFaultOrch) Deploy(ctx context.Context, app model.App, tell func(orchestrator.Progress)) error {
	if o.inj != nil {
		if err := o.inj.Step("orch.Deploy"); err != nil {
			return err
		}
	}
	return o.Fake.Deploy(ctx, app, tell)
}

func (o *stepFaultOrch) PutAppSecrets(ctx context.Context, ref model.AppRef, secrets map[string]string) error {
	if o.inj != nil {
		if err := o.inj.Step("orch.PutAppSecrets"); err != nil {
			return err
		}
	}
	return o.Fake.PutAppSecrets(ctx, ref, secrets)
}

func (o *stepFaultOrch) UncordonNode(ctx context.Context, name string) error {
	if o.inj != nil {
		if err := o.inj.Step("orch.UncordonNode"); err != nil {
			return err
		}
	}
	return o.Fake.UncordonNode(ctx, name)
}

func waitOperationDone(t *testing.T, svc *server.Service, opID string) store.Operation {
	t.Helper()
	ch, unsub, err := svc.SubscribeOperation(t.Context(), opID, 0)
	if err != nil {
		t.Fatalf("SubscribeOperation(%s): %v", opID, err)
	}
	for range ch {
	}
	unsub()
	op, err := svc.GetOperation(t.Context(), opID)
	if err != nil {
		t.Fatalf("GetOperation(%s): %v", opID, err)
	}
	return op
}

func TestAppDeployEveryStepFaultRecoveryCreateAndUpdate(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"create", "update"} {
		t.Run(mode, func(t *testing.T) {
			faulttest.EveryStepAndCompound(t, func(t *testing.T, inj *faulttest.Injector) {
				ctx := t.Context()
				baseOrch := &orchestratortest.Fake{
					Supported: &orchestrator.Capabilities{
						StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
					},
				}
				if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, model.Node{
					Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64", MemoryMiB: 2048,
				}, func(orchestrator.Progress) {}); err != nil {
					t.Fatal(err)
				}
				dbPath := filepath.Join(t.TempDir(), "app-fault.db")
				rawStore, err := sqlite.Open(ctx, dbPath)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = rawStore.Close() })

				specV1 := model.AppSpec{
					Project: "acme", Environment: "prod", Name: "web",
					Containers: []model.ContainerSpec{{
						Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1,
						Env: map[string]string{"KEY": "${secrets.KEY}"},
					}},
				}
				specV2 := model.AppSpec{
					Project: "acme", Environment: "prod", Name: "web",
					Containers: []model.ContainerSpec{{
						Name: "web", Image: "nginx:1.28", Port: 80, Replicas: 1,
						Env: map[string]string{"KEY": "${secrets.KEY}"},
					}},
				}

				targetSpec := specV1
				expectedAppRev := int64(0)
				targetSecret := "v1-secret"

				if mode == "update" {
					seedSvc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-seed")
					op, _, err := seedSvc.ApplyApp(ctx, server.AppApplyRequest{
						Spec: specV1, Source: model.AppSourceCLI, ExpectedClusterRevision: 0, ExpectedAppRevision: 0,
						Secrets: map[string]string{"KEY": "v1-secret"},
					})
					if err != nil {
						t.Fatalf("seed ApplyApp: %v", err)
					}
					if got := waitOperationDone(t, seedSvc, op.ID); got.Status != store.OpSucceeded {
						t.Fatalf("seed status = %s, err = %s", got.Status, got.Error)
					}
					seedSvc.Shutdown(context.Background())
					targetSpec = specV2
					expectedAppRev = 1
					targetSecret = "v2-secret"
				}

				fStore := &stepFaultStore{Store: rawStore, inj: inj}
				fOrch := &stepFaultOrch{Fake: baseOrch, inj: inj}
				svc := server.NewServiceWithOptions(fOrch, fStore, "boot-run")
				op, _, err := svc.ApplyApp(ctx, server.AppApplyRequest{
					Spec: targetSpec, Source: model.AppSourceCLI, ExpectedClusterRevision: 0, ExpectedAppRevision: expectedAppRev,
					Secrets: map[string]string{"KEY": targetSecret},
				})
				if err != nil {
					t.Fatalf("ApplyApp start: %v", err)
				}
				gotOp := waitOperationDone(t, svc, op.ID)
				svc.Shutdown(context.Background())

				if inj.Target() == 0 && gotOp.Status != store.OpSucceeded {
					t.Fatalf("baseline ApplyApp failed: %s", gotOp.Error)
				}
				if inj.Target() > 0 && gotOp.Status == store.OpSucceeded &&
					inj.TriggeredStep() != "store.PutAppIntent.secrets_written" &&
					inj.TriggeredStep() != "store.Checkpoint.deploy.done" {
					t.Fatalf("fault at step %d (%s) unexpectedly succeeded", inj.Target(), inj.TriggeredStep())
				}

				recSvc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-recover")
				defer recSvc.Shutdown(context.Background())
				if err := recSvc.ReconcilePendingAppIntents(ctx); err != nil {
					t.Fatalf("ReconcilePendingAppIntents: %v", err)
				}

				ref := targetSpec.Ref()
				if _, err := rawStore.GetAppIntent(ctx, ref); !errors.Is(err, store.ErrNotFound) {
					t.Fatalf("pending intent remained after recovery: %v", err)
				}

				liveApp, liveErr := baseOrch.App(ctx, ref)
				rec, recErr := rawStore.GetApp(ctx, ref)

				if errors.Is(liveErr, orchestrator.ErrNoApp) {
					if !errors.Is(recErr, store.ErrNotFound) {
						t.Fatalf("SQLite persisted %+v while cluster has ErrNoApp", rec)
					}
					return
				}
				if liveErr != nil {
					t.Fatalf("orch.App: %v", liveErr)
				}
				if recErr != nil {
					t.Fatalf("GetApp after recovery with live %v: %v", liveApp.Images, recErr)
				}
				if !slices.Contains(liveApp.Images, rec.Spec.Containers[0].Image) {
					t.Fatalf("SQLite recorded image %q while cluster runs %v", rec.Spec.Containers[0].Image, liveApp.Images)
				}
				liveSecs, err := baseOrch.AppSecrets(ctx, ref)
				if err != nil {
					t.Fatalf("AppSecrets: %v", err)
				}
				for k, v := range liveSecs {
					if rec.SecretHashes[k] != model.SecretValueHash(v) {
						t.Fatalf("secret hash mismatch for %s: stored %q, live hash %q", k, rec.SecretHashes[k], model.SecretValueHash(v))
					}
				}
			})
		})
	}
}

func TestAppCrashRecoveryBeforeDeployPreservesLiveVersion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	baseOrch := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
		},
	}
	if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, model.Node{
		Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64", MemoryMiB: 2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	rawStore, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "crash-before-deploy.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawStore.Close() })

	svc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-1")
	specV1 := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "web",
		Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}},
	}
	op, _, err := svc.ApplyApp(ctx, server.AppApplyRequest{
		Spec: specV1, Source: model.AppSourceCLI, ExpectedClusterRevision: 0, ExpectedAppRevision: 0,
	})
	if err != nil {
		t.Fatalf("v1 ApplyApp: %v", err)
	}
	if got := waitOperationDone(t, svc, op.ID); got.Status != store.OpSucceeded {
		t.Fatalf("v1 failed: %s", got.Error)
	}
	svc.Shutdown(context.Background())

	now := time.Now().UTC()
	specV2 := model.AppSpec{
		Project: "acme", Environment: "prod", Name: "web",
		Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.28", Port: 80, Replicas: 1}},
	}
	if err := rawStore.PutAppIntent(ctx, store.AppIntent{
		Ref:              specV2.Ref(),
		OperationID:      "op-crashed-before-deploy",
		ExpectedRevision: 1,
		Spec:             specV2,
		Source:           model.AppSourceCLI,
		Stage:            store.AppIntentDeploying,
		CreatedAt:        now,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatalf("PutAppIntent: %v", err)
	}

	recSvc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-2")
	defer recSvc.Shutdown(context.Background())
	if err := recSvc.ReconcilePendingAppIntents(ctx); err != nil {
		t.Fatalf("ReconcilePendingAppIntents: %v", err)
	}

	got, err := rawStore.GetApp(ctx, specV1.Ref())
	if err != nil {
		t.Fatalf("GetApp: %v", err)
	}
	if got.Spec.Containers[0].Image != "nginx:1.27" || got.Revision != 1 {
		t.Fatalf("stored app after pre-deploy crash = (%s, rev=%d), want (nginx:1.27, rev=1)", got.Spec.Containers[0].Image, got.Revision)
	}
}

func TestAppCrashRecoveryCommitsDeployedRoutingChangesAndPreservesPreDeploy(t *testing.T) {
	t.Parallel()

	baseContainer := []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}}
	for _, tc := range []struct {
		name      string
		domain    string
		v1Routes  []model.Route
		v2Routes  []model.Route
		wantHosts []string
	}{
		{
			name:      "host change",
			v1Routes:  []model.Route{{Name: "site", Host: "old.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
			v2Routes:  []model.Route{{Name: "site", Host: "new.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
			wantHosts: []string{"new.example.test"},
		},
		{
			name:      "route added",
			v1Routes:  nil,
			v2Routes:  []model.Route{{Name: "site", Host: "added.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
			wantHosts: []string{"added.example.test"},
		},
		{
			name:      "route removed",
			v1Routes:  []model.Route{{Name: "site", Host: "old.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
			v2Routes:  nil,
			wantHosts: nil,
		},
		{
			name:      "default host enabled",
			domain:    "apps.example.test",
			v1Routes:  []model.Route{{Name: "site", Host: "old.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
			v2Routes:  []model.Route{{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
			wantHosts: []string{"web-site.apps.example.test"},
		},
	} {
		for _, crashedAfterDeploy := range []bool{true, false} {
			phase := "pre-deploy-crash"
			if crashedAfterDeploy {
				phase = "post-deploy-crash"
			}
			t.Run(tc.name+"/"+phase, func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				baseOrch := &orchestratortest.Fake{
					Supported: &orchestrator.Capabilities{
						StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
					},
				}
				if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, model.Node{
					Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64", MemoryMiB: 2048,
				}, func(orchestrator.Progress) {}); err != nil {
					t.Fatal(err)
				}
				if tc.domain != "" {
					if err := baseOrch.ServeConsoleAt(ctx, "console."+tc.domain); err != nil {
						t.Fatal(err)
					}
					if err := baseOrch.ServeDefaultHostsUnder(ctx, tc.domain); err != nil {
						t.Fatal(err)
					}
				}
				rawStore, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "route-crash.db"))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = rawStore.Close() })

				specV1 := model.AppSpec{
					Project: "acme", Environment: "prod", Name: "web",
					Containers: baseContainer,
					Routes:     tc.v1Routes,
				}
				specV2 := model.AppSpec{
					Project: "acme", Environment: "prod", Name: "web",
					Containers: baseContainer,
					Routes:     tc.v2Routes,
				}

				seedSvc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-1")
				op, _, err := seedSvc.ApplyApp(ctx, server.AppApplyRequest{
					Spec: specV1, Source: model.AppSourceCLI, ExpectedClusterRevision: 0, ExpectedAppRevision: 0,
				})
				if err != nil {
					t.Fatalf("seed ApplyApp: %v", err)
				}
				if got := waitOperationDone(t, seedSvc, op.ID); got.Status != store.OpSucceeded {
					t.Fatalf("seed failed: %s", got.Error)
				}
				seedSvc.Shutdown(context.Background())

				if crashedAfterDeploy {
					appV2 := model.App{
						Project: "acme", Environment: "prod", Name: "web", Domain: tc.domain,
						Containers: []model.Container{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}},
						Routes:     tc.v2Routes,
					}
					if err := baseOrch.Deploy(ctx, appV2, func(orchestrator.Progress) {}); err != nil {
						t.Fatalf("simulate live v2 deploy: %v", err)
					}
				}

				now := time.Now().UTC()
				if err := rawStore.PutAppIntent(ctx, store.AppIntent{
					Ref:              specV2.Ref(),
					OperationID:      "op-route-crash",
					ExpectedRevision: 1,
					Spec:             specV2,
					Source:           model.AppSourceCLI,
					Stage:            store.AppIntentDeploying,
					CreatedAt:        now,
					UpdatedAt:        now,
				}); err != nil {
					t.Fatalf("PutAppIntent: %v", err)
				}

				recSvc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-2")
				defer recSvc.Shutdown(context.Background())
				if err := recSvc.ReconcilePendingAppIntents(ctx); err != nil {
					t.Fatalf("ReconcilePendingAppIntents: %v", err)
				}
				if _, err := rawStore.GetAppIntent(ctx, specV2.Ref()); !errors.Is(err, store.ErrNotFound) {
					t.Fatalf("pending intent remained: %v", err)
				}

				got, err := rawStore.GetApp(ctx, specV1.Ref())
				if err != nil {
					t.Fatalf("GetApp: %v", err)
				}
				liveApp, err := baseOrch.App(ctx, specV1.Ref())
				if err != nil {
					t.Fatalf("orch.App: %v", err)
				}
				if crashedAfterDeploy {
					if got.Revision != 2 {
						t.Fatalf("post-deploy crash left revision = %d (routes=%+v, liveHosts=%v), want rev 2", got.Revision, got.Spec.Routes, liveApp.Hosts)
					}
					if !slices.Equal(liveApp.Hosts, tc.wantHosts) {
						t.Fatalf("live hosts = %v, want %v", liveApp.Hosts, tc.wantHosts)
					}
					if len(got.Spec.Routes) != len(tc.v2Routes) {
						t.Fatalf("stored routes = %+v, want %+v", got.Spec.Routes, tc.v2Routes)
					}
					for i := range tc.v2Routes {
						if got.Spec.Routes[i].Host != tc.v2Routes[i].Host || got.Spec.Routes[i].DefaultHost != tc.v2Routes[i].DefaultHost {
							t.Fatalf("stored route[%d] = %+v, want %+v", i, got.Spec.Routes[i], tc.v2Routes[i])
						}
					}
				} else {
					if got.Revision != 1 {
						t.Fatalf("pre-deploy crash advanced revision = %d (routes=%+v), want rev 1", got.Revision, got.Spec.Routes)
					}
					if len(got.Spec.Routes) != len(tc.v1Routes) {
						t.Fatalf("stored routes = %+v, want v1 %+v", got.Spec.Routes, tc.v1Routes)
					}
				}
			})
		}
	}
}

func TestAppRouteUpdateEveryStepFaultRecoveryKeepsSQLiteInSyncWithLiveHosts(t *testing.T) {
	t.Parallel()

	faulttest.EveryStepAndCompound(t, func(t *testing.T, inj *faulttest.Injector) {
		ctx := t.Context()
		baseOrch := &orchestratortest.Fake{
			Supported: &orchestrator.Capabilities{
				StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
			},
		}
		if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, model.Node{
			Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64", MemoryMiB: 2048,
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		rawStore, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "route-fault.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = rawStore.Close() })

		specV1 := model.AppSpec{
			Project: "acme", Environment: "prod", Name: "web",
			Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}},
			Routes:     []model.Route{{Name: "site", Host: "old.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		specV2 := model.AppSpec{
			Project: "acme", Environment: "prod", Name: "web",
			Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}},
			Routes:     []model.Route{{Name: "site", Host: "new.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}

		seedSvc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-seed")
		op, _, err := seedSvc.ApplyApp(ctx, server.AppApplyRequest{
			Spec: specV1, Source: model.AppSourceCLI, ExpectedClusterRevision: 0, ExpectedAppRevision: 0,
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := waitOperationDone(t, seedSvc, op.ID); got.Status != store.OpSucceeded {
			t.Fatalf("seed failed: %s", got.Error)
		}
		seedSvc.Shutdown(context.Background())

		fStore := &stepFaultStore{Store: rawStore, inj: inj}
		fOrch := &stepFaultOrch{Fake: baseOrch, inj: inj}
		svc := server.NewServiceWithOptions(fOrch, fStore, "boot-run")
		op2, _, err := svc.ApplyApp(ctx, server.AppApplyRequest{
			Spec: specV2, Source: model.AppSourceCLI, ExpectedClusterRevision: 0, ExpectedAppRevision: 1,
		})
		if err != nil {
			t.Fatalf("ApplyApp start: %v", err)
		}
		_ = waitOperationDone(t, svc, op2.ID)
		svc.Shutdown(context.Background())

		recSvc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-recover")
		defer recSvc.Shutdown(context.Background())
		if err := recSvc.ReconcilePendingAppIntents(ctx); err != nil {
			t.Fatalf("ReconcilePendingAppIntents: %v", err)
		}

		liveApp, err := baseOrch.App(ctx, specV1.Ref())
		if err != nil {
			t.Fatalf("orch.App: %v", err)
		}
		rec, err := rawStore.GetApp(ctx, specV1.Ref())
		if err != nil {
			t.Fatalf("GetApp: %v", err)
		}
		var storedHosts []string
		for _, r := range rec.Spec.Routes {
			if r.Host != "" {
				storedHosts = append(storedHosts, r.Host)
			}
		}
		slices.Sort(storedHosts)
		liveHosts := slices.Clone(liveApp.Hosts)
		slices.Sort(liveHosts)
		if !slices.Equal(storedHosts, liveHosts) {
			t.Fatalf("SQLite hosts %v disagree with live cluster hosts %v (step %d: %s)", storedHosts, liveHosts, inj.Target(), inj.TriggeredStep())
		}
	})
}

func TestCancelNodeRemoveEveryStepFaultNeverLeavesSchedulableUninstallable(t *testing.T) {
	t.Parallel()

	faulttest.EveryStepAndCompound(t, func(t *testing.T, inj *faulttest.Injector) {
		ctx := t.Context()
		baseOrch := &orchestratortest.Fake{
			Supported: &orchestrator.Capabilities{
				StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
			},
		}
		for _, n := range []model.Node{
			{Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.1"), Architecture: "amd64", MemoryMiB: 2048},
			{Name: "node2", ControlPlane: false, PrivateAddress: netip.MustParseAddr("10.0.0.2"), Architecture: "amd64", MemoryMiB: 2048},
		} {
			if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, n, func(orchestrator.Progress) {}); err != nil {
				t.Fatal(err)
			}
		}

		rawStore, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "cancel-fault.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = rawStore.Close() })

		now := time.Now().UTC()
		if err := rawStore.UpsertNode(ctx, store.NodeRecord{
			Name: "node2", Target: "root@10.0.0.2:22", HostKey: "ssh-ed25519 AAAA", PrivateAddress: "10.0.0.2",
			Architecture: "amd64", MemoryMiB: 2048, Status: store.NodeStatusActive, CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}

		seedSvc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-seed")
		ov, err := seedSvc.NodesOverview(ctx)
		if err != nil {
			t.Fatal(err)
		}
		drainOp, _, err := seedSvc.DrainNode(ctx, "node2", server.DrainNodeRequest{ExpectedClusterRevision: ov.ClusterRevision})
		if err != nil {
			t.Fatalf("DrainNode: %v", err)
		}
		if got := waitOperationDone(t, seedSvc, drainOp.ID); got.Status != store.OpSucceeded {
			t.Fatalf("DrainNode failed: %s", got.Error)
		}
		ov2, err := seedSvc.NodesOverview(ctx)
		if err != nil {
			t.Fatal(err)
		}
		seedSvc.Shutdown(context.Background())

		fStore := &stepFaultStore{Store: rawStore, inj: inj}
		fOrch := &stepFaultOrch{Fake: baseOrch, inj: inj}
		svc := server.NewServiceWithOptions(fOrch, fStore, "boot-run")
		_, cancelErr := svc.CancelNodeRemove(ctx, "node2", server.CancelNodeRemoveRequest{
			ExpectedClusterRevision: ov2.ClusterRevision,
		})
		svc.Shutdown(context.Background())

		if inj.Target() == 0 && cancelErr != nil {
			t.Fatalf("baseline CancelNodeRemove: %v", cancelErr)
		}
		if inj.Target() > 0 && cancelErr == nil {
			t.Fatalf("fault at step %d (%s) unexpectedly succeeded", inj.Target(), inj.TriggeredStep())
		}

		nodesNow, err := baseOrch.Nodes(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var liveNode2 *model.NodeState
		for i := range nodesNow {
			if nodesNow[i].Name == "node2" {
				liveNode2 = &nodesNow[i]
				break
			}
		}
		if liveNode2 == nil {
			t.Fatal("node2 missing from live cluster")
		}
		storedNode2, err := rawStore.GetNode(ctx, "node2")
		if err != nil {
			t.Fatal(err)
		}
		if !liveNode2.Cordoned && storedNode2.Status != store.NodeStatusActive {
			t.Fatalf("schedulable node2 left with status %q", storedNode2.Status)
		}

		checkSvc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-check")
		defer checkSvc.Shutdown(context.Background())
		ovCheck, err := checkSvc.NodesOverview(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !liveNode2.Cordoned || storedNode2.Status == store.NodeStatusActive {
			if _, berr := checkSvc.BeginNodeUninstall(ctx, "node2", server.BeginNodeUninstallRequest{
				ExpectedClusterRevision: ovCheck.ClusterRevision,
			}); !errors.Is(berr, server.ErrNodeNotDrained) {
				t.Fatalf("BeginNodeUninstall on canceled/schedulable node = %v, want ErrNodeNotDrained", berr)
			}
		}
		if storedNode2.Status == store.NodeStatusActive && liveNode2.Cordoned {
			if _, rerr := checkSvc.CancelNodeRemove(ctx, "node2", server.CancelNodeRemoveRequest{
				ExpectedClusterRevision: ovCheck.ClusterRevision,
			}); rerr != nil {
				t.Fatalf("retry CancelNodeRemove to finish uncordon: %v", rerr)
			}
			afterNodes, _ := baseOrch.Nodes(ctx)
			for _, ln := range afterNodes {
				if ln.Name == "node2" && ln.Cordoned {
					t.Fatal("node2 still cordoned after retry CancelNodeRemove")
				}
			}
		}
	})
}

func TestBeginNodeUninstallRefusesOutOfBandUncordonedWorker(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	orch := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
		},
	}
	for _, n := range []model.Node{
		{Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.1"), Architecture: "amd64", MemoryMiB: 2048},
		{Name: "node2", ControlPlane: false, PrivateAddress: netip.MustParseAddr("10.0.0.2"), Architecture: "amd64", MemoryMiB: 2048},
	} {
		if err := orch.AddNode(ctx, orchestratortest.Host{}, n, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
	}
	rawStore, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "oob-uncordon.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawStore.Close() })

	now := time.Now().UTC()
	if err := rawStore.UpsertNode(ctx, store.NodeRecord{
		Name: "node2", Target: "root@10.0.0.2:22", HostKey: "ssh-ed25519 AAAA", PrivateAddress: "10.0.0.2",
		Architecture: "amd64", MemoryMiB: 2048, Status: store.NodeStatusActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	svc := server.NewServiceWithOptions(orch, rawStore, "boot-oob")
	defer svc.Shutdown(context.Background())
	ov, _ := svc.NodesOverview(ctx)
	drainOp, _, err := svc.DrainNode(ctx, "node2", server.DrainNodeRequest{ExpectedClusterRevision: ov.ClusterRevision})
	if err != nil {
		t.Fatal(err)
	}
	if got := waitOperationDone(t, svc, drainOp.ID); got.Status != store.OpSucceeded {
		t.Fatalf("DrainNode failed: %s", got.Error)
	}

	if err := orch.UncordonNode(ctx, "node2"); err != nil {
		t.Fatal(err)
	}
	ov2, _ := svc.NodesOverview(ctx)
	if _, err := svc.BeginNodeUninstall(ctx, "node2", server.BeginNodeUninstallRequest{
		ExpectedClusterRevision: ov2.ClusterRevision,
	}); !errors.Is(err, server.ErrNodeNotDrained) {
		t.Fatalf("BeginNodeUninstall on out-of-band uncordoned node = %v, want ErrNodeNotDrained", err)
	}
}

type volumeRaceOrch struct {
	*orchestratortest.Fake
	calls atomic.Int32
	errAt int32
}

func (o *volumeRaceOrch) NodeVolumes(ctx context.Context, name string) ([]string, error) {
	n := o.calls.Add(1)
	if o.errAt > 0 && n == o.errAt {
		return nil, errors.New("volume list unavailable")
	}
	if n == 1 {
		return nil, nil
	}
	return []string{"pvc-race"}, nil
}

func TestForceRemoveNodeRechecksVolumesUnderOperationLock(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		errAt     int32
		loseVols  bool
		wantFail  bool
		wantInErr string
	}{
		{name: "volume appears before lock", wantFail: true, wantInErr: "pvc-race"},
		{name: "in-lock volume check errors fails closed", errAt: 2, wantFail: true, wantInErr: "volume list unavailable"},
		{name: "lose_volumes allows force removal", loseVols: true, wantFail: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			baseOrch := &orchestratortest.Fake{
				Supported: &orchestrator.Capabilities{
					StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
				},
			}
			for _, n := range []model.Node{
				{Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.1"), Architecture: "amd64", MemoryMiB: 2048},
				{Name: "node2", ControlPlane: false, PrivateAddress: netip.MustParseAddr("10.0.0.2"), Architecture: "amd64", MemoryMiB: 2048},
			} {
				if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, n, func(orchestrator.Progress) {}); err != nil {
					t.Fatal(err)
				}
			}
			rawStore, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "vol-race.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = rawStore.Close() })

			now := time.Now().UTC()
			if err := rawStore.UpsertNode(ctx, store.NodeRecord{
				Name: "node2", Target: "root@10.0.0.2:22", HostKey: "ssh-ed25519 AAAA", PrivateAddress: "10.0.0.2",
				Architecture: "amd64", MemoryMiB: 2048, Status: store.NodeStatusActive, CreatedAt: now, UpdatedAt: now,
			}); err != nil {
				t.Fatal(err)
			}

			orch := &volumeRaceOrch{Fake: baseOrch, errAt: tc.errAt}
			svc := server.NewServiceWithOptions(orch, rawStore, "boot-vol")
			defer svc.Shutdown(context.Background())

			ov, _ := svc.NodesOverview(ctx)
			orch.calls.Store(0)
			op, _, err := svc.RemoveNode(ctx, "node2", server.RemoveNodeRequest{
				Force:                   true,
				LoseVolumes:             tc.loseVols,
				ExpectedClusterRevision: ov.ClusterRevision,
			})
			if err != nil {
				t.Fatalf("RemoveNode start: %v", err)
			}
			got := waitOperationDone(t, svc, op.ID)
			if tc.wantFail {
				if got.Status != store.OpFailed || !strings.Contains(got.Error, tc.wantInErr) {
					t.Fatalf("RemoveNode op = (%s, %q), want failed containing %q", got.Status, got.Error, tc.wantInErr)
				}
				nodesNow, _ := baseOrch.Nodes(ctx)
				found := false
				for _, ln := range nodesNow {
					if ln.Name == "node2" {
						found = true
					}
				}
				if !found {
					t.Fatal("node2 was deleted despite in-lock volume refusal")
				}
				if _, err := rawStore.GetNode(ctx, "node2"); err != nil {
					t.Fatalf("stored node2 missing after volume refusal: %v", err)
				}
			} else {
				if got.Status != store.OpSucceeded {
					t.Fatalf("RemoveNode(lose_volumes=true) = (%s, %q), want succeeded", got.Status, got.Error)
				}
			}
		})
	}
}

func TestBeginNodeUninstallRefusesLocalVolumesAcrossForceAndDrainedPaths(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name         string
		targetNode   string
		stored       bool
		drained      bool
		cordoned     bool
		notReady     bool
		force        bool
		loseVols     bool
		expectedAddr string
		vols         []string
		volErr       bool
		wantErr      bool
		wantErrIs    error
		wantInErr    string
	}{
		{name: "force active NotReady worker with local volume refused", stored: true, notReady: true, force: true, vols: []string{"pvc-db"}, wantErr: true, wantInErr: "pvc-db"},
		{name: "force active NotReady worker with NodeVolumes error fails closed", stored: true, notReady: true, force: true, volErr: true, wantErr: true, wantInErr: "volume list unavailable"},
		{name: "force active NotReady worker with lose_volumes allowed", stored: true, notReady: true, force: true, loseVols: true, vols: []string{"pvc-db"}, wantErr: false},
		{name: "force active Ready uncordoned worker refused to prevent TOCTOU skip-drain", stored: true, notReady: false, force: true, loseVols: true, wantErr: true, wantErrIs: server.ErrNodeNotDrained, wantInErr: "Ready and undrained"},
		{name: "force active Ready cordoned undrained worker refused", stored: true, cordoned: true, notReady: false, force: true, loseVols: true, wantErr: true, wantErrIs: server.ErrNodeNotDrained, wantInErr: "Ready and undrained"},
		{name: "force unmanaged Ready cordoned undrained worker refused", stored: false, cordoned: true, notReady: false, force: true, loseVols: true, wantErr: true, wantErrIs: server.ErrNodeNotDrained, wantInErr: "Ready and undrained"},
		{name: "force unmanaged NotReady live worker with local volume refused", stored: false, notReady: true, force: true, vols: []string{"pvc-stray"}, wantErr: true, wantInErr: "pvc-stray"},
		{name: "force unmanaged NotReady live worker with lose_volumes allowed", stored: false, notReady: true, force: true, loseVols: true, vols: []string{"pvc-stray"}, wantErr: false},
		{name: "force unmanaged live control plane refused", targetNode: "node1", stored: false, notReady: true, force: true, loseVols: true, wantErr: true, wantInErr: "control plane"},
		{name: "force unmanaged mismatched address refused", stored: false, notReady: true, force: true, expectedAddr: "10.0.0.99", loseVols: true, wantErr: true, wantErrIs: store.ErrConflict, wantInErr: "address changed"},
		{name: "non-force unmanaged worker refused with ErrNotFound", stored: false, notReady: true, force: false, wantErr: true, wantErrIs: store.ErrNotFound},
		{name: "drained worker with local volume refused without lose_volumes", stored: true, drained: true, vols: []string{"pvc-drained"}, wantErr: true, wantInErr: "pvc-drained"},
		{name: "drained worker with local volume allowed with lose_volumes", stored: true, drained: true, loseVols: true, vols: []string{"pvc-drained"}, wantErr: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			target := tc.targetNode
			if target == "" {
				target = "node2"
			}
			baseOrch := &orchestratortest.Fake{
				Supported: &orchestrator.Capabilities{
					StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
				},
			}
			for _, n := range []model.Node{
				{Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.1"), Architecture: "amd64", MemoryMiB: 2048},
				{Name: "node2", ControlPlane: false, PrivateAddress: netip.MustParseAddr("10.0.0.2"), Architecture: "amd64", MemoryMiB: 2048},
			} {
				if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, n, func(orchestrator.Progress) {}); err != nil {
					t.Fatal(err)
				}
			}
			rawStore, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "begin-uninst-vol.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = rawStore.Close() })

			if tc.stored {
				now := time.Now().UTC()
				if err := rawStore.UpsertNode(ctx, store.NodeRecord{
					Name: "node2", Target: "root@10.0.0.2:22", HostKey: "ssh-ed25519 AAAA", PrivateAddress: "10.0.0.2",
					Architecture: "amd64", MemoryMiB: 2048, Status: store.NodeStatusActive, CreatedAt: now, UpdatedAt: now,
				}); err != nil {
					t.Fatal(err)
				}
			}
			if len(tc.vols) > 0 {
				baseOrch.Volumes = map[string][]string{"node2": tc.vols}
			}
			if tc.cordoned {
				if err := baseOrch.DrainNode(ctx, target, orchestrator.RemoveOptions{LoseVolumes: true}, func(orchestrator.Progress) {}); err != nil {
					t.Fatal(err)
				}
			}
			if tc.notReady {
				baseOrch.SetNodeNotReady(target, true)
			}

			var orch server.Cluster = baseOrch
			if tc.volErr {
				orch = &volumeRaceOrch{Fake: baseOrch, errAt: 1}
			}
			svc := server.NewServiceWithOptions(orch, rawStore, "boot-begin")
			defer svc.Shutdown(context.Background())

			if tc.drained {
				ov, err := svc.NodesOverview(ctx)
				if err != nil {
					t.Fatal(err)
				}
				op, _, err := svc.DrainNode(ctx, "node2", server.DrainNodeRequest{
					ExpectedClusterRevision: ov.ClusterRevision,
					LoseVolumes:             true,
				})
				if err != nil {
					t.Fatalf("DrainNode: %v", err)
				}
				if got := waitOperationDone(t, svc, op.ID); got.Status != store.OpSucceeded {
					t.Fatalf("DrainNode failed: %s", got.Error)
				}
			}

			ov, err := svc.NodesOverview(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if vr, ok := orch.(*volumeRaceOrch); ok {
				vr.calls.Store(0)
			}
			expAddr := tc.expectedAddr
			if expAddr == "" && target == "node2" {
				expAddr = "10.0.0.2"
			}
			res, err := svc.BeginNodeUninstall(ctx, target, server.BeginNodeUninstallRequest{
				ExpectedClusterRevision: ov.ClusterRevision,
				ExpectedTarget:          "root@10.0.0.2:22",
				ExpectedHostKey:         "ssh-ed25519 AAAA",
				ExpectedPrivateAddress:  expAddr,
				Force:                   tc.force,
				LoseVolumes:             tc.loseVols,
			})
			if tc.wantErr {
				if err == nil {
					t.Fatalf("BeginNodeUninstall = (%+v, nil), want error", res)
				}
				if tc.wantErrIs != nil && !errors.Is(err, tc.wantErrIs) {
					t.Fatalf("BeginNodeUninstall err = %v, want %v", err, tc.wantErrIs)
				}
				if tc.wantInErr != "" && !strings.Contains(err.Error(), tc.wantInErr) {
					t.Fatalf("BeginNodeUninstall = (%+v, %v), want error containing %q", res, err, tc.wantInErr)
				}
				if tc.stored {
					rec, gerr := rawStore.GetNode(ctx, "node2")
					if gerr != nil {
						t.Fatalf("GetNode: %v", gerr)
					}
					if rec.Status == store.NodeStatusUninstalling {
						t.Fatalf("node2 transitioned to uninstalling despite refusal: %+v", rec)
					}
				}
			} else {
				if err != nil || res.ReservationID == "" || res.Status != store.NodeStatusUninstalling {
					t.Fatalf("BeginNodeUninstall = (%+v, %v), want uninstalling reservation", res, err)
				}
			}
		})
	}
}

func TestAppCrashRecoveryImplicitVolumeResizeAndDeployIDDistinguishesNonSummaryChanges(t *testing.T) {
	t.Parallel()

	t.Run("implicit default volume resize without DeployID", func(t *testing.T) {
		t.Parallel()
		for _, v1VolSpecs := range [][]model.VolumeSpec{
			nil,
			{{Name: "data", Storage: "hetzner"}},
		} {
			for _, crashedAfterDeploy := range []bool{true, false} {
				ctx := t.Context()
				baseOrch := &orchestratortest.Fake{
					Supported: &orchestrator.Capabilities{
						StorageProviders: []model.StorageProviderSpec{
							{Name: "local", BuiltIn: true},
							{
								Name:        "hetzner",
								Credentials: []model.StorageCredentialSpec{{Name: "token", Required: true}},
								Volume: model.VolumeCapabilities{
									Movable: true,
									Resize:  model.ResizeOnline,
									Bounds:  model.VolumeSizeBounds{DefaultSize: "10Gi", MinUnits: 10, MaxUnits: 10000, UnitRule: model.SizeUnitGBOrGiB},
								},
							},
						},
					},
				}
				if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, model.Node{
					Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64", MemoryMiB: 2048,
				}, func(orchestrator.Progress) {}); err != nil {
					t.Fatal(err)
				}
				if err := baseOrch.ReconcileStorage(ctx, model.StorageConfig{
					Providers: []model.StorageProvider{{
						Name:        "hetzner",
						Credentials: map[string]string{"token": "tok"},
						Backends:    []model.StorageBackend{{Name: "hetzner"}},
					}},
				}, func(orchestrator.Progress) {}); err != nil {
					t.Fatal(err)
				}
				rawStore, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "vol-resize-crash.db"))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = rawStore.Close() })
				if _, err := rawStore.PutClusterState(ctx, store.ClusterRecord{
					Ref:     "prod",
					Storage: store.ClusterStorage{Default: "hetzner"},
					Source:  model.AppSourceCLI,
				}, 0); err != nil {
					t.Fatal(err)
				}

				specV1 := model.AppSpec{
					Project: "acme", Environment: "prod", Name: "db",
					Containers:  []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}}},
					VolumeSpecs: v1VolSpecs,
				}
				specV2 := model.AppSpec{
					Project: "acme", Environment: "prod", Name: "db",
					Containers:  []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}}},
					VolumeSpecs: []model.VolumeSpec{{Name: "data", Storage: "hetzner", SizeRaw: "20Gi", SizeBytes: 20 << 30}},
				}

				if err := baseOrch.Deploy(ctx, model.App{
					Project: "acme", Environment: "prod", Name: "db",
					Containers:  []model.Container{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}}},
					VolumeSpecs: []model.VolumeSpec{{Name: "data", Storage: "hetzner", SizeRaw: "10Gi", SizeBytes: 10 << 30}},
				}, func(orchestrator.Progress) {}); err != nil {
					t.Fatal(err)
				}
				if _, err := rawStore.PutApp(ctx, store.AppRecord{
					Ref: specV1.Ref(), Spec: specV1, Source: model.AppSourceCLI,
				}, 0); err != nil {
					t.Fatal(err)
				}
				if crashedAfterDeploy {
					if err := baseOrch.Deploy(ctx, model.App{
						Project: "acme", Environment: "prod", Name: "db",
						Containers:  []model.Container{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}}},
						VolumeSpecs: []model.VolumeSpec{{Name: "data", Storage: "hetzner", SizeRaw: "20Gi", SizeBytes: 20 << 30}},
					}, func(orchestrator.Progress) {}); err != nil {
						t.Fatal(err)
					}
				}
				now := time.Now().UTC()
				if err := rawStore.PutAppIntent(ctx, store.AppIntent{
					Ref: specV2.Ref(), OperationID: "op-vol-crash", ExpectedRevision: 1,
					Spec: specV2, Source: model.AppSourceCLI, Stage: store.AppIntentDeploying,
					CreatedAt: now, UpdatedAt: now,
				}); err != nil {
					t.Fatal(err)
				}

				recSvc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-vol-rec")
				if err := recSvc.ReconcilePendingAppIntents(ctx); err != nil {
					t.Fatalf("ReconcilePendingAppIntents: %v", err)
				}
				recSvc.Shutdown(context.Background())

				got, err := rawStore.GetApp(ctx, specV1.Ref())
				if err != nil {
					t.Fatal(err)
				}
				if crashedAfterDeploy {
					if got.Revision != 2 || len(got.Spec.VolumeSpecs) != 1 || got.Spec.VolumeSpecs[0].SizeRaw != "20Gi" {
						t.Fatalf("post-deploy volume resize crash left SQLite rev=%d VolumeSpecs=%+v, want rev=2 20Gi", got.Revision, got.Spec.VolumeSpecs)
					}
				} else if got.Revision != 1 {
					t.Fatalf("pre-deploy volume resize crash advanced SQLite to rev=%d, want rev=1", got.Revision)
				}
			}
		}
	})

	t.Run("path-only route, no-domain default_host, and env updates via DeployID", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name   string
			specV1 model.AppSpec
			specV2 model.AppSpec
			appV2  model.App
			check  func(t *testing.T, got store.AppRecord, wantV2 bool)
		}{
			{
				name: "path-only route change",
				specV1: model.AppSpec{
					Project: "acme", Environment: "prod", Name: "web",
					Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}},
					Routes:     []model.Route{{Name: "site", Host: "app.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
				},
				specV2: model.AppSpec{
					Project: "acme", Environment: "prod", Name: "web",
					Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}},
					Routes:     []model.Route{{Name: "site", Host: "app.example.test", Paths: []model.RoutePath{{Path: "/v2", Container: "web"}}}},
				},
				appV2: model.App{
					Project: "acme", Environment: "prod", Name: "web",
					Containers: []model.Container{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}},
					Routes:     []model.Route{{Name: "site", Host: "app.example.test", Paths: []model.RoutePath{{Path: "/v2", Container: "web"}}}},
				},
				check: func(t *testing.T, got store.AppRecord, wantV2 bool) {
					wantPath := "/"
					if wantV2 {
						wantPath = "/v2"
					}
					if len(got.Spec.Routes) != 1 || got.Spec.Routes[0].Paths[0].Path != wantPath {
						t.Fatalf("stored routes = %+v, want path %q", got.Spec.Routes, wantPath)
					}
				},
			},
			{
				name: "default_host without cluster domain",
				specV1: model.AppSpec{
					Project: "acme", Environment: "prod", Name: "web",
					Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}},
				},
				specV2: model.AppSpec{
					Project: "acme", Environment: "prod", Name: "web",
					Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}},
					Routes:     []model.Route{{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
				},
				appV2: model.App{
					Project: "acme", Environment: "prod", Name: "web",
					Containers: []model.Container{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}},
					Routes:     []model.Route{{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
				},
				check: func(t *testing.T, got store.AppRecord, wantV2 bool) {
					if wantV2 && (len(got.Spec.Routes) != 1 || !got.Spec.Routes[0].DefaultHost) {
						t.Fatalf("stored routes = %+v, want default_host route", got.Spec.Routes)
					}
					if !wantV2 && len(got.Spec.Routes) != 0 {
						t.Fatalf("stored routes = %+v, want empty", got.Spec.Routes)
					}
				},
			},
			{
				name: "env-only change",
				specV1: model.AppSpec{
					Project: "acme", Environment: "prod", Name: "web",
					Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1, Env: map[string]string{"MODE": "v1"}}},
				},
				specV2: model.AppSpec{
					Project: "acme", Environment: "prod", Name: "web",
					Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1, Env: map[string]string{"MODE": "v2"}}},
				},
				appV2: model.App{
					Project: "acme", Environment: "prod", Name: "web",
					Containers: []model.Container{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1, Env: map[string]model.Value{"MODE": {Value: "v2"}}}},
				},
				check: func(t *testing.T, got store.AppRecord, wantV2 bool) {
					want := "v1"
					if wantV2 {
						want = "v2"
					}
					if got.Spec.Containers[0].Env["MODE"] != want {
						t.Fatalf("stored MODE = %q, want %q", got.Spec.Containers[0].Env["MODE"], want)
					}
				},
			},
		} {
			for _, crashedAfterDeploy := range []bool{true, false} {
				phase := "pre-deploy"
				if crashedAfterDeploy {
					phase = "post-deploy"
				}
				t.Run(tc.name+"/"+phase, func(t *testing.T) {
					t.Parallel()
					ctx := t.Context()
					baseOrch := &orchestratortest.Fake{
						Supported: &orchestrator.Capabilities{
							StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
						},
					}
					if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, model.Node{
						Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64", MemoryMiB: 2048,
					}, func(orchestrator.Progress) {}); err != nil {
						t.Fatal(err)
					}
					rawStore, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "deployid-crash.db"))
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = rawStore.Close() })

					seedSvc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-1")
					op, _, err := seedSvc.ApplyApp(ctx, server.AppApplyRequest{
						Spec: tc.specV1, Source: model.AppSourceCLI, ExpectedClusterRevision: 0, ExpectedAppRevision: 0,
					})
					if err != nil {
						t.Fatal(err)
					}
					if got := waitOperationDone(t, seedSvc, op.ID); got.Status != store.OpSucceeded {
						t.Fatalf("seed failed: %s", got.Error)
					}
					seedSvc.Shutdown(context.Background())

					const opID = "op-v2-crash"
					if crashedAfterDeploy {
						if err := baseOrch.Deploy(orchestrator.WithDeployID(ctx, opID), tc.appV2, func(orchestrator.Progress) {}); err != nil {
							t.Fatal(err)
						}
					}
					now := time.Now().UTC()
					if err := rawStore.PutAppIntent(ctx, store.AppIntent{
						Ref: tc.specV2.Ref(), OperationID: opID, ExpectedRevision: 1,
						Spec: tc.specV2, Source: model.AppSourceCLI, Stage: store.AppIntentDeploying,
						CreatedAt: now, UpdatedAt: now,
					}); err != nil {
						t.Fatal(err)
					}

					recSvc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-2")
					defer recSvc.Shutdown(context.Background())
					if err := recSvc.ReconcilePendingAppIntents(ctx); err != nil {
						t.Fatalf("ReconcilePendingAppIntents: %v", err)
					}
					got, err := rawStore.GetApp(ctx, tc.specV1.Ref())
					if err != nil {
						t.Fatal(err)
					}
					tc.check(t, got, crashedAfterDeploy)
				})
			}
		}
	})

	t.Run("observable live v2 commits despite stale DeployID after lock-loss mid-deploy", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		baseOrch := &orchestratortest.Fake{
			Supported: &orchestrator.Capabilities{
				StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
			},
		}
		if err := baseOrch.AddNode(ctx, orchestratortest.Host{}, model.Node{
			Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64", MemoryMiB: 2048,
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		rawStore, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "stale-deployid.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = rawStore.Close() })

		specV1 := model.AppSpec{
			Project: "acme", Environment: "prod", Name: "web",
			Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.26", Port: 80, Replicas: 1}},
		}
		specV2 := model.AppSpec{
			Project: "acme", Environment: "prod", Name: "web",
			Containers: []model.ContainerSpec{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}},
		}

		seedSvc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-1")
		op, _, err := seedSvc.ApplyApp(ctx, server.AppApplyRequest{
			Spec: specV1, Source: model.AppSourceCLI, ExpectedClusterRevision: 0, ExpectedAppRevision: 0,
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := waitOperationDone(t, seedSvc, op.ID); got.Status != store.OpSucceeded {
			t.Fatalf("seed failed: %s", got.Error)
		}
		seedSvc.Shutdown(context.Background())

		if err := baseOrch.Deploy(orchestrator.WithDeployID(ctx, op.ID), model.App{
			Project: "acme", Environment: "prod", Name: "web",
			Containers: []model.Container{{Name: "web", Image: "nginx:1.27", Port: 80, Replicas: 1}},
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		now := time.Now().UTC()
		if err := rawStore.PutAppIntent(ctx, store.AppIntent{
			Ref: specV2.Ref(), OperationID: "op-v2-locklost", ExpectedRevision: 1,
			Spec: specV2, Source: model.AppSourceCLI, Stage: store.AppIntentDeploying,
			CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}

		recSvc := server.NewServiceWithOptions(baseOrch, rawStore, "boot-2")
		defer recSvc.Shutdown(context.Background())
		if err := recSvc.ReconcilePendingAppIntents(ctx); err != nil {
			t.Fatalf("ReconcilePendingAppIntents: %v", err)
		}
		got, err := rawStore.GetApp(ctx, specV1.Ref())
		if err != nil {
			t.Fatal(err)
		}
		if got.Revision != 2 || got.Spec.Containers[0].Image != "nginx:1.27" {
			t.Fatalf("SQLite diverged from live cluster: rev=%d image=%q, want rev=2 nginx:1.27", got.Revision, got.Spec.Containers[0].Image)
		}
	})
}
