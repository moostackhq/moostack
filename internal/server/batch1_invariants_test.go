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
				if inj.Target() > 0 && gotOp.Status == store.OpSucceeded && inj.TriggeredStep() != "store.PutAppIntent.secrets_written" {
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
