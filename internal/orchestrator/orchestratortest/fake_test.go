package orchestratortest_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	cryptorand "crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"maps"
	"math/big"
	"math/rand/v2"
	"net/netip"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
)

func TestTheFakeKeepsThePortsPromises(t *testing.T) {
	f := cluster(t)
	before := state(t, f)
	hosts := 0
	orchestratortest.Contract(t, func(t *testing.T) orchestratortest.Cluster {
		return orchestratortest.Cluster{
			Orchestrator: f,
			Host: func(*testing.T) orchestrator.Host {
				hosts++
				return orchestratortest.Host{}
			},
		}
	})
	if hosts == 0 {
		t.Error("the contract made no node")
	}
	f.RunConsole(context.Background(), model.ConsoleSpec{Image: "example.test/console:1"}, nil, func(orchestrator.Progress) {})
	if after := state(t, f); after != before {
		t.Errorf("the contract left other apps or nodes than it found:\n from %s\n   to %s", before, after)
	}
}

func TestWithoutHostsTheContractSkipsWhatItTestsOfNodesAndPasses(t *testing.T) {
	orchestratortest.Contract(t, func(t *testing.T) orchestratortest.Cluster {
		return orchestratortest.Cluster{Orchestrator: &orchestratortest.Fake{}}
	})
}

func TestTheFakeWithRichStorageProviderKeepsThePortsPromises(t *testing.T) {
	localSpec := model.StorageProviderSpec{
		Name:    "local",
		BuiltIn: true,
		Volume: model.VolumeCapabilities{
			Resize: model.ResizeNone,
			Bounds: model.VolumeSizeBounds{DefaultSize: "1Gi", UnitRule: model.SizeUnitAny},
		},
	}
	cloudSpec := model.StorageProviderSpec{
		Name:      "cloud",
		Versioned: true,
		ProviderOptions: []model.StorageOptionSpec{
			{Name: "region", Kind: model.StorageOptionString, Required: true},
			{Name: "mode", Kind: model.StorageOptionEnum, Default: "standard", Allowed: []string{"standard", "ha"}},
			{Name: "endpoint", Kind: model.StorageOptionURL},
			{Name: "ca", Kind: model.StorageOptionPEM, RequiresOption: "endpoint"},
		},
		BackendOptions: []model.StorageOptionSpec{
			{Name: "tier", Kind: model.StorageOptionEnum, Default: "nvme", Allowed: []string{"nvme", "hdd"}},
			{Name: "fs", Kind: model.StorageOptionEnum, Default: "ext4", Allowed: []string{"ext4", "xfs"}},
			{Name: "profile_tag", Kind: model.StorageOptionString, RequiresOption: "endpoint"},
		},
		Credentials: []model.StorageCredentialSpec{
			{Name: "token", DefaultSecretKey: "CLOUD_TOKEN", Required: true},
		},
		Volume: model.VolumeCapabilities{
			Movable: true,
			Resize:  model.ResizeOnline,
			Bounds: model.VolumeSizeBounds{
				DefaultSize: "10Gi",
				MinUnits:    10,
				MaxUnits:    10000,
				UnitRule:    model.SizeUnitGBOrGiB,
			},
			OptionOverrides: []model.VolumeOptionOverride{
				{
					Option: "tier",
					Value:  "hdd",
					Bounds: model.VolumeSizeBounds{
						DefaultSize: "40G",
						MinUnits:    40,
						MaxUnits:    40000,
						UnitRule:    model.SizeUnitGB,
					},
				},
			},
		},
	}
	archiveSpec := model.StorageProviderSpec{
		Name: "archive",
		ProviderOptions: []model.StorageOptionSpec{
			{Name: "endpoint", Kind: model.StorageOptionURL},
			{Name: "ca", Kind: model.StorageOptionPEM, RequiresOption: "endpoint"},
		},
		Volume: model.VolumeCapabilities{
			Movable: true,
			Resize:  model.ResizeOffline,
			Bounds:  model.VolumeSizeBounds{DefaultSize: "20Gi", MinUnits: 20, MaxUnits: 1000, UnitRule: model.SizeUnitGiB},
		},
	}

	f := cluster(t)
	f.Supported = &orchestrator.Capabilities{
		MetricsServer:    true,
		StorageProviders: []model.StorageProviderSpec{cloudSpec, localSpec, archiveSpec},
	}
	creds := map[string]string{"token": "rich-tok"}
	if err := f.ReconcileStorage(context.Background(), model.StorageConfig{
		Default: "cloud",
		Providers: []model.StorageProvider{{
			Name:        "cloud",
			Version:     "v1.2.3",
			Options:     map[string]string{"region": "eu-1"},
			SecretHash:  model.StorageSecretHash(creds),
			Credentials: creds,
			Backends:    []model.StorageBackend{{Name: "cloud", Options: map[string]string{"tier": "nvme", "fs": "ext4"}}},
		}},
	}, nil); err != nil {
		t.Fatalf("seed cloud storage: %v", err)
	}

	orchestratortest.Contract(t, func(t *testing.T) orchestratortest.Cluster {
		return orchestratortest.Cluster{
			Orchestrator: f,
			Host: func(*testing.T) orchestrator.Host {
				return orchestratortest.Host{}
			},
		}
	})

	st, err := f.ClusterState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(st.Storage, func(s model.StorageProviderState) bool { return s.Name == "cloud" && s.Ready }) {
		t.Fatalf("Contract disrupted cloud storage state: %+v", st.Storage)
	}
}

func calls(ctx context.Context) map[string]func(f *orchestratortest.Fake) error {
	host := orchestratortest.Host{}
	web := []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1}}
	return map[string]func(f *orchestratortest.Fake) error{
		"Check": func(f *orchestratortest.Fake) error {
			return f.Check(model.App{Project: "acme", Environment: "main", Name: "shop", Containers: web})
		},
		"CheckOnCluster": func(f *orchestratortest.Fake) error {
			return f.CheckOnCluster(ctx, model.App{Project: "acme", Environment: "main", Name: "shop", Containers: web})
		},
		"Deploy": func(f *orchestratortest.Fake) error {
			return f.Deploy(ctx, model.App{Project: "acme", Environment: "main", Name: "new", Containers: web}, func(orchestrator.Progress) {})
		},
		"Certificate": func(f *orchestratortest.Fake) error {
			return f.Certificate(ctx, ref("shop"), []string{"shop.example.test"}, func(orchestrator.Progress) {})
		},
		"Remove": func(f *orchestratortest.Fake) error {
			return f.Remove(ctx, ref("shop"), func(orchestrator.Progress) {})
		},
		"Logs": func(f *orchestratortest.Fake) error {
			return f.Logs(ctx, ref("shop"), orchestrator.LogOptions{}, &bytes.Buffer{})
		},
		"ContainerLogs": func(f *orchestratortest.Fake) error {
			return f.ContainerLogs(ctx, "acme/main/shop/web-1/web", orchestrator.LogOptions{}, &bytes.Buffer{})
		},
		"Exec": func(f *orchestratortest.Fake) error {
			return f.Exec(ctx, ref("shop"), orchestrator.ExecOptions{Command: []string{"true"}})
		},
		"Environments": func(f *orchestratortest.Fake) error { _, err := f.Environments(ctx); return err },
		"App":          func(f *orchestratortest.Fake) error { _, err := f.App(ctx, ref("shop")); return err },
		"AppSecrets":   func(f *orchestratortest.Fake) error { _, err := f.AppSecrets(ctx, ref("shop")); return err },
		"PutAppSecrets": func(f *orchestratortest.Fake) error {
			return f.PutAppSecrets(ctx, ref("shop"), map[string]string{"KEY": "val"})
		},
		"Apps":         func(f *orchestratortest.Fake) error { _, err := f.Apps(ctx); return err },
		"Running":      func(f *orchestratortest.Fake) error { _, err := f.Running(ctx); return err },
		"Preflight": func(f *orchestratortest.Fake) error {
			_, err := f.Preflight(ctx, host, orchestrator.NodeRequest{Name: "node-9"})
			return err
		},
		"AddNode": func(f *orchestratortest.Fake) error {
			return f.AddNode(ctx, host, model.Node{Name: "node-9"}, func(orchestrator.Progress) {})
		},
		"RemoveNode": func(f *orchestratortest.Fake) error {
			return f.RemoveNode(ctx, "node-1", host, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {})
		},
		"Uninstall": func(f *orchestratortest.Fake) error { return f.Uninstall(ctx, host, model.Node{Name: "node-1"}) },
		"Nodes":     func(f *orchestratortest.Fake) error { _, err := f.Nodes(ctx); return err },
		"RunConsole": func(f *orchestratortest.Fake) error {
			return f.RunConsole(ctx, model.ConsoleSpec{Image: "example.test/console:2"}, nil, func(orchestrator.Progress) {})
		},
		"ConsoleToken": func(f *orchestratortest.Fake) error { _, err := f.ConsoleToken(ctx); return err },
		"ServerAPIToken": func(f *orchestratortest.Fake) error { _, err := f.ServerAPIToken(ctx); return err },
		"BackfillAppExecAccess": func(f *orchestratortest.Fake) error { return f.BackfillAppExecAccess(ctx) },
		"ServeConsoleAt": func(f *orchestratortest.Fake) error {
			return f.ServeConsoleAt(ctx, "console.example.test")
		},
		"ServeDefaultHostsUnder": func(f *orchestratortest.Fake) error {
			return f.ServeDefaultHostsUnder(ctx, "c1.example.test")
		},
		"RunBuildJob": func(f *orchestratortest.Fake) error {
			_, err := f.RunBuildJob(ctx, model.BuildJobSpec{BuildID: "bld-test"}, nil)
			return err
		},
		"ClusterState": func(f *orchestratortest.Fake) error {
			_, err := f.ClusterState(ctx)
			return err
		},
		"ReconcileACME": func(f *orchestratortest.Fake) error {
			return f.ReconcileACME(ctx, model.ACMEConfig{Email: "ops@example.test"}, []model.Node{{Name: "node-1", PublicAddress: netip.MustParseAddr("192.0.2.10")}}, func(orchestrator.Progress) {})
		},
		"ReconcileFeatures": func(f *orchestratortest.Fake) error {
			return f.ReconcileFeatures(ctx, model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: "v0.9.0"}, func(orchestrator.Progress) {})
		},
		"ReconcileStorage": func(f *orchestratortest.Fake) error {
			return f.ReconcileStorage(ctx, model.StorageConfig{Default: "local"}, func(orchestrator.Progress) {})
		},
		"StorageCredentials": func(f *orchestratortest.Fake) error {
			_, err := f.StorageCredentials(ctx, "local")
			return err
		},
		"CreateJoinToken": func(f *orchestratortest.Fake) error {
			_, err := f.CreateJoinToken(ctx, 15*time.Minute)
			return err
		},
		"DeleteJoinToken": func(f *orchestratortest.Fake) error {
			return f.DeleteJoinToken(ctx, "tok001")
		},
		"ReconcileNodeIsolation": func(f *orchestratortest.Fake) error {
			return f.ReconcileNodeIsolation(ctx, []model.Node{{Name: "node-2", PrivateAddress: netip.MustParseAddr("10.0.0.2")}}, "")
		},
		"ReconcileNodeCertificates": func(f *orchestratortest.Fake) error {
			return f.ReconcileNodeCertificates(ctx, model.ACMEConfig{}, model.Node{Name: "node-2"}, "")
		},
		"NodeVolumes": func(f *orchestratortest.Fake) error {
			_, err := f.NodeVolumes(ctx, "node-1")
			return err
		},
		"DrainNode": func(f *orchestratortest.Fake) error {
			return f.DrainNode(ctx, "node-1", orchestrator.RemoveOptions{}, func(orchestrator.Progress) {})
		},
		"UncordonNode": func(f *orchestratortest.Fake) error {
			return f.UncordonNode(ctx, "node-1")
		},
		"DeleteNode": func(f *orchestratortest.Fake) error {
			return f.DeleteNode(ctx, "node-1", func(orchestrator.Progress) {})
		},
		"WaitNodeReady": func(f *orchestratortest.Fake) error {
			return f.WaitNodeReady(ctx, model.Node{Name: "node-1"}, func(orchestrator.Progress) {})
		},
		"JoinNode": func(f *orchestratortest.Fake) error {
			return f.JoinNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-2", PrivateAddress: netip.MustParseAddr("10.0.0.2")}, model.JoinBundle{Token: "K10::a.b"}, func(orchestrator.Progress) {})
		},
		"RenderWorkerJoinPayload": func(f *orchestratortest.Fake) error {
			_, err := f.RenderWorkerJoinPayload(model.Node{Name: "node-2", PrivateAddress: netip.MustParseAddr("10.0.0.2")}, model.JoinBundle{Token: "K10::a.b"})
			return err
		},
		"RenderWorkerJoinScript": func(f *orchestratortest.Fake) error {
			_, err := f.RenderWorkerJoinScript(model.WorkerJoinScriptConfig{ServerURL: "https://10.0.0.1", JoinID: "tok001", JoinSecret: "sec"})
			return err
		},
		"ServerTLSCA": func(f *orchestratortest.Fake) error {
			_, err := f.ServerTLSCA(ctx)
			return err
		},
	}
}

func ref(name string) model.AppRef {
	return model.AppRef{Project: "acme", Environment: "main", Name: name}
}

func cluster(t *testing.T) *orchestratortest.Fake {
	t.Helper()
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	shop := model.App{
		Project: "acme", Environment: "main", Name: "shop",
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
		Routes: []model.Route{
			{Name: "site", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "www", Host: "www.shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}
	if err := errors.Join(
		f.Deploy(ctx, shop, func(orchestrator.Progress) {}),
		f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-1"}, func(orchestrator.Progress) {}),
		f.RunConsole(ctx, model.ConsoleSpec{Image: "example.test/console:1"}, nil, func(orchestrator.Progress) {}),
	); err != nil {
		t.Fatal(err)
	}
	return f
}

func state(t *testing.T, f *orchestratortest.Fake) string {
	t.Helper()
	ctx := context.Background()
	apps, err1 := f.Apps(ctx)
	running, err2 := f.Running(ctx)
	nodes, err3 := f.Nodes(ctx)
	envs, err4 := f.Environments(ctx)
	cs, err5 := f.ClusterState(ctx)
	if err := errors.Join(err1, err2, err3, err4, err5); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%+v %+v %+v %s %+v %+v", apps, running, nodes, f.ConsoleHost(), envs, cs)
}

func TestAnyMethodOfTheFakeCanBeMadeToFail(t *testing.T) {
	calls := calls(context.Background())
	port := reflect.TypeFor[orchestrator.Orchestrator]()
	for i := range port.NumMethod() {
		if name := port.Method(i).Name; calls[name] == nil && name != "Capabilities" && name != "IsReservedScope" && name != "NodeUninstallCommand" {
			t.Errorf("no call of %s in this test", name)
		}
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			f := cluster(t)
			before := state(t, f)
			if err := call(f); err != nil {
				t.Fatalf("%s before a failure is set: %v", name, err)
			}
			f = cluster(t)
			broken := errors.New("broken")
			f.Fail(name, broken)
			if err := call(f); !errors.Is(err, broken) {
				t.Errorf("%s: %v, want the failure set", name, err)
			}
			f.Fail(name, nil)
			if after := state(t, f); after != before {
				t.Errorf("the failed %s changed the cluster:\n from %s\n   to %s", name, before, after)
			}
			if err := call(f); err != nil {
				t.Errorf("%s once the failure is unset: %v", name, err)
			}
		})
	}
}

func TestACallOfTheFakeOnAnEndedContextFailsWithItsCauseAndChangesNothing(t *testing.T) {
	interrupted := errors.New("interrupted")
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(interrupted)
	for name, call := range calls(ctx) {
		if name == "Check" || name == "RenderWorkerJoinPayload" || name == "RenderWorkerJoinScript" {
			continue
		}
		f := cluster(t)
		before := state(t, f)
		if err := call(f); !errors.Is(err, interrupted) {
			t.Errorf("%s on an ended context: %v, want the context's cause", name, err)
		}
		if after := state(t, f); after != before {
			t.Errorf("%s on an ended context changed the cluster:\n from %s\n   to %s", name, before, after)
		}
	}
	told := false
	cluster(t).Deploy(ctx, model.App{Project: "acme", Environment: "main", Name: "new"}, func(orchestrator.Progress) { told = true })
	if told {
		t.Error("a deploy on an ended context told a step")
	}
}

func TestADeployOfTheFakeWhoseContextEndsAtItsFirstStepFailsAndDeploysNothing(t *testing.T) {
	interrupted := errors.New("interrupted")
	ctx, cancel := context.WithCancelCause(context.Background())
	f := cluster(t)
	before := state(t, f)
	var steps []orchestrator.Step
	err := f.Deploy(ctx, model.App{Project: "acme", Environment: "main", Name: "new", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1}}}, func(p orchestrator.Progress) {
		s := p.Step
		steps = append(steps, s)
		cancel(interrupted)
	})
	if !errors.Is(err, interrupted) || !slices.Equal(steps, []orchestrator.Step{orchestrator.Applying}) {
		t.Errorf("the deploy returned %v after the steps %v, want the context's cause after Applying alone", err, steps)
	}
	if after := state(t, f); after != before {
		t.Errorf("the deploy changed the cluster:\n from %s\n   to %s", before, after)
	}
}

func TestCallsOfTheFakeAtOnceLeaveWhatSomeOrderOfThemWould(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{Own: []model.Running{{Instance: "dns-1", Container: "dns", Image: "example.test/dns:1"}}}
	const writers, rounds = 8, 50
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			app := fmt.Sprintf("app-%d", w)
			node := fmt.Sprintf("node-%d", w)
			for i := range rounds {
				deployed := model.App{
					Project: "acme", Environment: "main", Name: app, Domain: "c1.example.test",
					Containers: []model.Container{{Name: "web", Image: fmt.Sprintf("example.test/web:%d", i), Port: 80, Replicas: 1}},
					Routes: []model.Route{
						{Name: "site", Host: app + ".example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
						{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
					},
				}
				err := errors.Join(
					f.Deploy(ctx, deployed, func(orchestrator.Progress) {}),
					f.CheckOnCluster(ctx, deployed),
					f.Certificate(ctx, ref(app), []string{app + ".example.test"}, func(orchestrator.Progress) {}),
					f.Logs(ctx, ref(app), orchestrator.LogOptions{}, io.Discard),
					f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: node}, func(orchestrator.Progress) {}),
					f.RunConsole(ctx, model.ConsoleSpec{Image: "example.test/console:1"}, nil, func(orchestrator.Progress) {}),
				)
				if i < rounds-1 {
					err = errors.Join(err, f.Remove(ctx, ref(app), func(orchestrator.Progress) {}), f.RemoveNode(ctx, node, nil, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {}))
				}
				if err != nil {
					t.Error(err)
					return
				}
			}
		})
		wg.Go(func() {
			for range rounds {
				_, err1 := f.Apps(ctx)
				_, errApp := f.App(ctx, ref(fmt.Sprintf("app-%d", w)))
				if errors.Is(errApp, orchestrator.ErrNoApp) {
					errApp = nil
				}
				_, err2 := f.Running(ctx)
				_, err3 := f.Nodes(ctx)
				_, err4 := f.ConsoleToken(ctx)
				_, err5 := f.Environments(ctx)
				_, err6 := f.ClusterState(ctx)
				_ = f.Capabilities()
				err7 := f.ReconcileFeatures(ctx, model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: "v0.9.0"}, nil)
				err8 := f.ReconcileACME(ctx, model.ACMEConfig{Email: "ops@example.test"}, []model.Node{{Name: "cp", PublicAddress: netip.MustParseAddr("192.0.2.10")}}, nil)
				err9 := f.ReconcileStorage(ctx, model.StorageConfig{Default: "local"}, nil)
				if err := errors.Join(err1, errApp, err2, err3, err5, err6, err7, err8, err9); err != nil {
					t.Error(err)
				}
				_ = err4
				f.Fail("Uninstall", errors.New("broken"))
			}
		})
		wg.Go(func() {
			side := model.App{Project: "acme", Environment: "side", Name: fmt.Sprintf("app-%d", w), Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1}}}
			for range rounds {
				if err := f.Deploy(ctx, side, func(orchestrator.Progress) {}); err != nil {
					t.Error(err)
				}
				if err := f.Remove(ctx, side.Ref(), func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
					t.Error(err)
				}
			}
		})
		wg.Go(func() {
			for i := range rounds {
				if err := f.ServeDefaultHostsUnder(ctx, []string{"c1.example.test", "c2.example.test", ""}[(w+i)%3]); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if err := f.ServeDefaultHostsUnder(ctx, "c3.example.test"); err != nil {
		t.Fatal(err)
	}
	apps, _ := f.Apps(ctx)
	nodes, _ := f.Nodes(ctx)
	if len(apps) != writers || len(nodes) != writers {
		t.Fatalf("%d apps and %d nodes are left, want %d of each", len(apps), len(nodes), writers)
	}
	for w, a := range apps {
		if want := fmt.Sprintf("example.test/web:%d", rounds-1); a.Name != fmt.Sprintf("app-%d", w) || !slices.Equal(a.Images, []string{want}) {
			t.Errorf("app %d is %+v, want app-%d of %s", w, a, w, want)
		}
		if want := []string{a.Name + "-web.c3.example.test", a.Name + ".example.test"}; !slices.Equal(a.Hosts, want) {
			t.Errorf("app %d is served at %q, want %q", w, a.Hosts, want)
		}
	}
}

func TestAStepAndASlowWriterDontHoldTheFake(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	var during []int
	err := f.Deploy(ctx, model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Replicas: 1}}}, func(p orchestrator.Progress) {
		apps, err := f.Apps(ctx)
		if err != nil {
			t.Error(err)
		}
		during = append(during, len(apps))
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(during, []int{0, 1, 1, 1}) {
		t.Errorf("the cluster had %v apps at the two steps and the two tellings of web, want none when applying and the app from then on", during)
	}

	told := 0
	err = f.Certificate(ctx, ref("shop"), nil, func(orchestrator.Progress) {
		if _, err := f.Apps(ctx); err != nil {
			t.Error(err)
		}
		told++
	})
	if err != nil || told != 1 {
		t.Errorf("Certificate: %v, after %d tellings, want its step told", err, told)
	}

	removed := &orchestratortest.Fake{}
	if err := removed.Deploy(ctx, model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Replicas: 1}}}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	during = nil
	err = removed.Remove(ctx, ref("shop"), func(p orchestrator.Progress) {
		apps, err := removed.Apps(ctx)
		if err != nil {
			t.Error(err)
		}
		during = append(during, len(apps))
	})
	if err != nil || !slices.Equal(during, []int{1, 1, 0}) {
		t.Errorf("Remove: %v, with %v apps at its step and the two tellings of web, want the app until web is told as removed", err, during)
	}

	if err := f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-1"}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	during = nil
	err = f.RemoveNode(ctx, "node-1", nil, orchestrator.RemoveOptions{}, func(p orchestrator.Progress) {
		nodes, err := f.Nodes(ctx)
		if err != nil {
			t.Error(err)
		}
		during = append(during, len(nodes))
	})
	if err != nil || !slices.Equal(during, []int{1, 1, 1, 1}) {
		t.Errorf("RemoveNode: %v, with %v nodes at Draining, the two tellings of shop-web and Deleting, want the node at each", err, during)
	}

	var wrote string
	err = f.Logs(ctx, ref("shop"), orchestrator.LogOptions{}, writerFunc(func(p []byte) (int, error) {
		if _, err := f.Running(ctx); err != nil {
			t.Error(err)
		}
		wrote += string(p)
		return len(p), nil
	}))
	if err != nil || wrote != "web-1 web: running\n" {
		t.Errorf("Logs wrote %q, %v", wrote, err)
	}
}

type writerFunc func(p []byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func TestAFailedDeployTellsNoStep(t *testing.T) {
	f := &orchestratortest.Fake{}
	f.Fail("Deploy", errors.New("broken"))
	f.Deploy(context.Background(), model.App{Project: "acme", Environment: "main", Name: "shop"}, func(p orchestrator.Progress) {
		s := p.Step
		t.Errorf("a failed deploy told the step %d", s)
	})
}

func TestFailPanicsForWhatIsNoMethodThatFails(t *testing.T) {
	for _, name := range []string{"Deplyo", "", "Can", "Fail"} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("Fail(%q) didn't panic", name)
				}
			}()
			(&orchestratortest.Fake{}).Fail(name, errors.New("broken"))
		}()
	}
}

func TestTheFakeListsItsOwnContainersAndWritesTheLogsSet(t *testing.T) {
	ctx := context.Background()
	own := model.Running{ID: "sys/dns-1/dns", Instance: "dns-1", Container: "dns", Image: "example.test/dns:1", Started: time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)}
	f := &orchestratortest.Fake{
		Own:             []model.Running{own},
		Logged:          map[model.AppRef]string{ref("shop"): "web-1 web: started\n"},
		ContainerLogged: map[string]string{"acme/main/shop/web-2/web": "started\nlistening\n"},
	}
	if err := f.Deploy(ctx, model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 2}}}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	got, err := f.Running(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := []model.Running{
		own,
		{Project: "acme", Environment: "main", App: "shop", Instance: "web-1", Container: "web", Image: "example.test/web:1", ID: "acme/main/shop/web-1/web", Started: orchestratortest.Started},
		{Project: "acme", Environment: "main", App: "shop", Instance: "web-2", Container: "web", Image: "example.test/web:1", ID: "acme/main/shop/web-2/web", Started: orchestratortest.Started},
	}
	if !slices.Equal(got, want) {
		t.Errorf("Running:\n got %+v\nwant %+v", got, want)
	}
	var w bytes.Buffer
	if err := f.Logs(ctx, ref("shop"), orchestrator.LogOptions{}, &w); err != nil || w.String() != "web-1 web: started\n" {
		t.Errorf("Logs wrote %q, %v, want the line set", w.String(), err)
	}
	if err := f.Logs(ctx, ref("blog"), orchestrator.LogOptions{}, &w); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("Logs of an app the fake doesn't have: %v, want ErrNoApp", err)
	}
	if len(f.Own) != 1 || f.Own[0] != own {
		t.Errorf("Running changed Own: %+v", f.Own)
	}
	for id, want := range map[string]string{
		"acme/main/shop/web-2/web": "started\nlistening\n",
		"acme/main/shop/web-1/web": "web-1 web: running\n",
		"sys/dns-1/dns":            "dns-1 dns: running\n",
	} {
		var w bytes.Buffer
		if err := f.ContainerLogs(ctx, id, orchestrator.LogOptions{}, &w); err != nil || w.String() != want {
			t.Errorf("ContainerLogs of %s wrote %q, %v, want %q", id, w.String(), err, want)
		}
	}
}

func TestTheFakeHasNoLogsOfAContainerThatDoesntRun(t *testing.T) {
	f := &orchestratortest.Fake{ContainerLogged: map[string]string{"acme/main/shop/web-1/web": "started\n"}}
	var w bytes.Buffer
	if err := f.ContainerLogs(context.Background(), "acme/main/shop/web-1/web", orchestrator.LogOptions{}, &w); !errors.Is(err, orchestrator.ErrNoContainer) || w.Len() != 0 {
		t.Errorf("ContainerLogs of a container that doesn't run wrote %q, %v, want nothing and ErrNoContainer", w.String(), err)
	}
}

func TestTheFakeWritesALineForEachRunningContainerOfTheApp(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	for _, app := range []string{"shop", "blog"} {
		if err := f.Deploy(ctx, model.App{Project: "acme", Environment: "main", Name: app, Containers: []model.Container{{Name: "web", Replicas: 2}, {Name: "worker", Replicas: 1}}}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
	}
	var w bytes.Buffer
	if err := f.Logs(ctx, ref("shop"), orchestrator.LogOptions{}, &w); err != nil {
		t.Fatal(err)
	}
	if want := "web-1 web: running\nweb-2 web: running\nworker-1 worker: running\n"; w.String() != want {
		t.Errorf("Logs wrote %q, want %q", w.String(), want)
	}
	if err := f.Deploy(ctx, model.App{Project: "acme", Environment: "main", Name: "idle", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1}}}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	f.NoReplicas = map[model.AppRef]bool{ref("idle"): true}
	if err := f.Logs(ctx, ref("idle"), orchestrator.LogOptions{}, &w); !errors.Is(err, orchestrator.ErrNoReplicas) {
		t.Errorf("Logs of an app with no ready replicas: %v, want ErrNoReplicas", err)
	}
	apps, err := f.Apps(ctx)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(apps, func(s model.AppState) bool { return s.Name == "idle" })
	if i < 0 || apps[i].Want != 1 || apps[i].Ready != 0 {
		t.Errorf("Apps state of idle = %+v, want Want=1 Ready=0", apps)
	}
	running, err := f.Running(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(running, func(r model.Running) bool { return r.App == "idle" }) {
		t.Errorf("Running includes idle despite NoReplicas: %+v", running)
	}
}

func TestTheFakeOrdersContainersOfOneReplicaByName(t *testing.T) {
	f := &orchestratortest.Fake{Own: []model.Running{
		{Instance: "proxy-2", Container: "a"},
		{Instance: "proxy-1", Container: "web"},
		{Instance: "proxy-1", Container: "sidecar"},
		{Instance: "dns-1", Container: "z"},
	}}
	got, err := f.Running(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := []model.Running{
		{Instance: "dns-1", Container: "z", ID: "/dns-1/z"},
		{Instance: "proxy-1", Container: "sidecar", ID: "/proxy-1/sidecar"},
		{Instance: "proxy-1", Container: "web", ID: "/proxy-1/web"},
		{Instance: "proxy-2", Container: "a", ID: "/proxy-2/a"},
	}
	if !slices.Equal(got, want) {
		t.Errorf("Running:\n got %+v\nwant %+v", got, want)
	}
	if f.Own[0].Instance != "proxy-2" || f.Own[3].Instance != "dns-1" || f.Own[0].ID != "" {
		t.Errorf("Running changed Own itself: %+v", f.Own)
	}
}

func TestTheFakesAppHasEachImageOnceAndRefusesZeroReplicas(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	zero := model.App{
		Project: "acme", Environment: "main", Name: "shop",
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80}},
		Routes:     []model.Route{{Name: "site", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	for name, err := range map[string]error{
		"Check":          f.Check(zero),
		"CheckOnCluster": f.CheckOnCluster(ctx, zero),
		"Deploy":         f.Deploy(ctx, zero, func(orchestrator.Progress) {}),
	} {
		if err == nil || !strings.Contains(err.Error(), "must be at least 1") {
			t.Errorf("%s(replicas=0) = %v, want must be at least 1", name, err)
		}
	}
	app := model.App{
		Project: "acme", Environment: "main", Name: "shop",
		Containers: []model.Container{
			{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1},
			{Name: "admin", Image: "example.test/web:1", Port: 80, Replicas: 2},
			{Name: "worker", Image: "example.test/worker:1", Replicas: 1},
		},
		Routes: []model.Route{
			{Name: "site", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "www", Host: "www.shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "admin", Host: "admin.example.test", Paths: []model.RoutePath{{Path: "/", Container: "admin"}}},
		},
	}
	if err := f.Deploy(ctx, app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	app.Routes[0].Host = "mutated.example.test"
	app.Routes[0].Paths[0].Path = "/mutated"
	apps, err := f.Apps(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := model.AppState{
		Project: "acme", Environment: "main", Name: "shop", Ready: 4, Want: 4,
		Containers: []string{"admin", "web", "worker"},
		Images:     []string{"example.test/web:1", "example.test/worker:1"},
		Hosts:      []string{"admin.example.test", "shop.example.test", "www.shop.example.test"},
	}
	if len(apps) != 1 || !reflect.DeepEqual(apps[0], want) {
		t.Errorf("Apps: %+v, want %+v", apps, want)
	}
	running, err := f.Running(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(running) != 4 {
		t.Errorf("%d containers run, want 4: %+v", len(running), running)
	}
}

func TestTheFakesHostSaysWhatItCanDo(t *testing.T) {
	ctx := context.Background()
	host := orchestratortest.Host{}
	_, run := host.Run(ctx, "true", nil)
	_, stoppable := host.RunStoppable(ctx, "true")
	_, dial := host.DialTCP(ctx, "127.0.0.1:1")
	for name, err := range map[string]error{"Run": run, "RunStoppable": stoppable, "Upload": host.Upload(ctx, "/tmp/file", strings.NewReader(""), 0o600), "DialTCP": dial} {
		if err == nil {
			t.Errorf("%s on the fake's host succeeded", name)
		}
	}
}

func TestTheFakeRefusesWhatItCantDo(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	if _, err := f.ConsoleToken(ctx); err == nil {
		t.Error("ConsoleToken before RunConsole succeeded")
	}
	for _, domain := range []string{"C1.example.test", "c1..example.test", "c1.example.test\n"} {
		if err := f.ServeDefaultHostsUnder(ctx, domain); err == nil {
			t.Errorf("ServeDefaultHostsUnder(%q), which is no host name: no error", domain)
		}
	}
	if err := f.Deploy(ctx, model.App{
		Project: "acme", Environment: "main", Name: "shop",
		Containers: []model.Container{{Name: "web", Port: 80, Replicas: 1}, {Name: "worker", Replicas: 1}},
		Routes:     []model.Route{{Name: "site", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	var told []orchestrator.Progress
	tell := func(p orchestrator.Progress) { told = append(told, p) }
	if err := f.Certificate(ctx, ref("blog"), []string{"shop.example.test"}, tell); !errors.Is(err, orchestrator.ErrNoApp) || len(told) != 0 {
		t.Errorf("Certificate of an app the fake doesn't have: %v, after it told %+v; want ErrNoApp and nothing told", err, told)
	}
	const step = orchestrator.WaitingForCertificates
	for _, host := range []string{"", "web", "blog.example.test"} {
		told = nil
		err := f.Certificate(ctx, ref("shop"), []string{host, "shop.example.test"}, tell)
		var none *orchestrator.NoCertificateError
		if want := map[string]string{host: "shop isn't served at " + host}; !errors.As(err, &none) || !maps.Equal(none.Why, want) {
			t.Errorf("Certificate of %q, which the app isn't served at, and of its host: %v, want a NoCertificateError of %q", host, err, want)
		}
		want := []orchestrator.Progress{
			{Step: step},
			{Step: step, Item: host, State: "requested"},
			{Step: step, Item: "shop.example.test", State: "requested"},
			{Step: step, Item: host, State: "requested", Outcome: orchestrator.Failed},
			{Step: step, Item: "shop.example.test", State: "issued", Outcome: orchestrator.Done},
		}
		if !slices.Equal(told, want) {
			t.Errorf("Certificate of %q and of the app's host told\n%+v, want\n%+v", host, told, want)
		}
	}
	if err := f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-1"}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-1"}, func(orchestrator.Progress) {}); err == nil {
		t.Error("adding a node the cluster has succeeded")
	}
	if err := f.RemoveNode(ctx, "node-7", nil, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("removing a node the cluster doesn't have: %v", err)
	}
	nameless := model.App{Project: "acme", Environment: "main", Containers: []model.Container{{Name: "web", Replicas: 1}}}
	if err := f.Check(nameless); err == nil {
		t.Error("Check accepted an app without a name")
	}
	if err := f.Deploy(ctx, nameless, func(orchestrator.Progress) { t.Error("the deploy of an app without a name told a step") }); err == nil {
		t.Error("an app without a name was deployed")
	}
	if running, _ := f.Running(ctx); len(running) != 2 {
		t.Errorf("the containers running after the refusals: %+v, want shop's two alone", running)
	}
}

func TestTheFakesPreflightTakesTheAddressAskedForAndANodeWithoutOneHasNone(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	address := netip.MustParseAddr("10.9.8.7")
	n, err := f.Preflight(ctx, orchestratortest.Host{}, orchestrator.NodeRequest{Name: "node-1", PrivateAddress: address})
	if err != nil || n.PrivateAddress != address {
		t.Errorf("Preflight returned the address %s, %v, want %s", n.PrivateAddress, err, address)
	}
	if n, _ := f.Preflight(ctx, orchestratortest.Host{}, orchestrator.NodeRequest{Name: "node-0", ControlPlane: true}); !n.ControlPlane {
		t.Error("Preflight returned a node that isn't the control plane asked for")
	} else if err := f.AddNode(ctx, orchestratortest.Host{}, n, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	} else if nodes, _ := f.Nodes(ctx); len(nodes) != 1 || !nodes[0].ControlPlane {
		t.Errorf("the control plane added is %+v", nodes)
	} else if err := f.RemoveNode(ctx, "node-0", nil, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if n, _ := f.Preflight(ctx, orchestratortest.Host{}, orchestrator.NodeRequest{Name: "node-2"}); n.PrivateAddress != netip.MustParseAddr("10.0.0.1") {
		t.Errorf("Preflight without an address asked for returned %s, want 10.0.0.1", n.PrivateAddress)
	}
	if err := f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-3"}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if nodes, _ := f.Nodes(ctx); len(nodes) != 1 || nodes[0].Address != "" {
		t.Errorf("a node added without an address is %+v, want no address", nodes)
	}
}

func TestTheFakeKeepsTheAppAsDeployed(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	app := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1}}}
	if err := f.Deploy(ctx, app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	app.Containers[0].Image = "example.test/web:2"
	apps, err := f.Apps(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(apps[0].Images, []string{"example.test/web:1"}) {
		t.Errorf("a change to the caller's app after the deploy changed the cluster's: %q", apps[0].Images)
	}
}

func TestSequencesOfOperationsMatchAModel(t *testing.T) {
	ctx := context.Background()
	type container struct {
		replicas int
		image    string
	}
	localSpec := model.StorageProviderSpec{
		Name:    "local",
		BuiltIn: true,
		Volume: model.VolumeCapabilities{
			Resize: model.ResizeNone,
			Bounds: model.VolumeSizeBounds{DefaultSize: "1Gi", UnitRule: model.SizeUnitAny},
		},
	}
	mkSpec := func(name string) model.StorageProviderSpec {
		return model.StorageProviderSpec{
			Name: name,
			Volume: model.VolumeCapabilities{
				Movable: true,
				Resize:  model.ResizeOnline,
				Bounds:  model.VolumeSizeBounds{DefaultSize: "10Gi", MinUnits: 10, MaxUnits: 100, UnitRule: model.SizeUnitGBOrGiB},
			},
		}
	}
	for seed := range uint64(200) {
		rng := rand.New(rand.NewPCG(seed, 2))
		f := &orchestratortest.Fake{
			Supported: &orchestrator.Capabilities{
				MetricsServer:    true,
				StorageProviders: []model.StorageProviderSpec{localSpec, mkSpec("a"), mkSpec("b")},
			},
		}
		apps := map[string]map[string]container{}
		appStorage := map[string]string{}
		nodes := map[string]bool{}
		storage := map[string]bool{}
		var history []string
		fail := func(format string, args ...any) {
			t.Helper()
			t.Fatalf("seed %d, after %s: %s", seed, strings.Join(history, ", "), fmt.Sprintf(format, args...))
		}
		for range 30 {
			app := fmt.Sprintf("app-%d", rng.IntN(3))
			node := fmt.Sprintf("node-%d", rng.IntN(3))
			switch rng.IntN(5) {
			case 0:
				deployed := model.App{Project: "acme", Environment: "main", Name: app}
				want := map[string]container{}
				for _, name := range []string{"web", "worker", "cron"} {
					if rng.IntN(2) == 0 {
						continue
					}
					c := container{replicas: 1 + rng.IntN(3), image: fmt.Sprintf("example.test/%s:%d", name, rng.IntN(3))}
					want[name] = c
					deployed.Containers = append(deployed.Containers, model.Container{Name: name, Image: c.image, Replicas: c.replicas})
				}
				if len(deployed.Containers) == 0 {
					c := container{replicas: 1 + rng.IntN(3), image: fmt.Sprintf("example.test/web:%d", rng.IntN(3))}
					want["web"] = c
					deployed.Containers = append(deployed.Containers, model.Container{Name: "web", Image: c.image, Replicas: c.replicas})
				}
				bk, hadStorage := appStorage[app]
				if !hadStorage && len(apps[app]) == 0 {
					choices := []string{"", "local"}
					if storage["a"] {
						choices = append(choices, "a")
					}
					if storage["b"] {
						choices = append(choices, "b")
					}
					bk = choices[rng.IntN(len(choices))]
				}
				if bk != "" {
					deployed.Containers[0].Replicas = 1
					c0 := want[deployed.Containers[0].Name]
					c0.replicas = 1
					want[deployed.Containers[0].Name] = c0
					deployed.Containers[0].Volumes = []model.Volume{{Name: "data", Path: "/data"}}
					deployed.VolumeSpecs = []model.VolumeSpec{{Name: "data", Storage: bk, SizeRaw: "10Gi", SizeBytes: 10 << 30}}
				}
				history = append(history, fmt.Sprintf("deploy %s(%s) %v", app, bk, want))
				if err := f.Deploy(ctx, deployed, func(orchestrator.Progress) {}); err != nil {
					fail("Deploy: %v", err)
				}
				apps[app] = want
				if bk != "" {
					appStorage[app] = bk
				}
			case 1:
				history = append(history, "remove "+app)
				_, had := apps[app]
				err := f.Remove(ctx, ref(app), func(orchestrator.Progress) {})
				if had && err != nil || !had && !errors.Is(err, orchestrator.ErrNoApp) {
					fail("Remove: %v, with the app there: %t", err, had)
				}
				delete(apps, app)
				delete(appStorage, app)
			case 2:
				history = append(history, "add "+node)
				err := f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: node, PrivateAddress: netip.MustParseAddr("10.0.0.2")}, func(orchestrator.Progress) {})
				if (err != nil) != nodes[node] {
					fail("AddNode: %v, with the node there: %t", err, nodes[node])
				}
				nodes[node] = true
			case 3:
				history = append(history, "remove "+node)
				if err := f.RemoveNode(ctx, node, orchestratortest.Host{}, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {}); err != nil {
					fail("RemoveNode: %v", err)
				}
				delete(nodes, node)
			case 4:
				mask := rng.IntN(4)
				wantStorage := map[string]bool{}
				cfg := model.StorageConfig{Default: "local"}
				if mask&1 != 0 {
					wantStorage["a"] = true
					cfg.Providers = append(cfg.Providers, model.StorageProvider{Name: "a", Backends: []model.StorageBackend{{Name: "a"}}})
				}
				if mask&2 != 0 {
					wantStorage["b"] = true
					cfg.Providers = append(cfg.Providers, model.StorageProvider{Name: "b", Backends: []model.StorageBackend{{Name: "b"}}})
				}
				blocked := false
				for _, bk := range appStorage {
					if bk != "" && bk != "local" && storage[bk] && !wantStorage[bk] {
						blocked = true
						break
					}
				}
				history = append(history, fmt.Sprintf("reconcile-storage %v", wantStorage))
				err := f.ReconcileStorage(ctx, cfg, func(orchestrator.Progress) {})
				if (err != nil) != blocked {
					fail("ReconcileStorage(%v) = %v, want blocked=%t", wantStorage, err, blocked)
				}
				if !blocked {
					storage = wantStorage
				}
			}

			states, err := f.Apps(ctx)
			if err != nil {
				fail("Apps: %v", err)
			}
			if len(states) != len(apps) {
				fail("Apps has %d apps, the model %d", len(states), len(apps))
			}
			for _, s := range states {
				want, ok := apps[s.Name]
				if !ok {
					fail("Apps has %s, which the model doesn't", s.Name)
				}
				replicas := 0
				for _, c := range want {
					replicas += c.replicas
					if !slices.Contains(s.Images, c.image) {
						fail("%s lacks the image %s: %q", s.Name, c.image, s.Images)
					}
				}
				if s.Want != replicas || s.Ready != replicas {
					fail("%s has %d of %d replicas ready, the model %d", s.Name, s.Ready, s.Want, replicas)
				}
				one, err := f.App(ctx, s.Ref())
				if err != nil || !reflect.DeepEqual(one, s) {
					fail("App(%s) = %+v, %v; want %+v", s.Ref(), one, err, s)
				}
			}
			if _, err := f.App(ctx, ref("never-deployed")); !errors.Is(err, orchestrator.ErrNoApp) {
				fail("App(never-deployed) = %v, want ErrNoApp", err)
			}
			running, err := f.Running(ctx)
			if err != nil {
				fail("Running: %v", err)
			}
			counted := map[string]int{}
			for _, r := range running {
				if c, ok := apps[r.App][r.Container]; !ok || c.image != r.Image {
					fail("Running has %+v, which the model doesn't", r)
				}
				counted[r.App+"/"+r.Container]++
			}
			for app, containers := range apps {
				for name, c := range containers {
					if counted[app+"/"+name] != c.replicas {
						fail("%d replicas of %s's %s run, the model has %d", counted[app+"/"+name], app, name, c.replicas)
					}
				}
			}
			listed, err := f.Nodes(ctx)
			if err != nil {
				fail("Nodes: %v", err)
			}
			if len(listed) != len(nodes) {
				fail("Nodes has %d nodes, the model %d", len(listed), len(nodes))
			}
			for _, n := range listed {
				if !nodes[n.Name] {
					fail("Nodes has %s, which the model doesn't", n.Name)
				}
			}
			cs, err := f.ClusterState(ctx)
			if err != nil {
				fail("ClusterState: %v", err)
			}
			wantProvNames := []string{"local"}
			for name := range storage {
				wantProvNames = append(wantProvNames, name)
			}
			slices.Sort(wantProvNames)
			var gotProvNames []string
			for _, ps := range cs.Storage {
				gotProvNames = append(gotProvNames, ps.Name)
				if ps.Name == "local" {
					continue
				}
				var wantRefs []string
				for aName, bk := range appStorage {
					if bk == ps.Name {
						wantRefs = append(wantRefs, ref(aName).String()+"/data")
					}
				}
				slices.Sort(wantRefs)
				if !slices.Equal(ps.InUseBy, wantRefs) {
					fail("ClusterState.Storage[%s].InUseBy = %v, want %v", ps.Name, ps.InUseBy, wantRefs)
				}
			}
			if !slices.Equal(gotProvNames, wantProvNames) {
				fail("ClusterState.Storage = %v, want %v", gotProvNames, wantProvNames)
			}
		}
	}
}

func TestTheFakeRefusesToRemoveANodeThatHoldsVolumesUnlessToldToLoseThem(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{Volumes: map[string][]string{"node-1": {"data", "cache"}}}
	steps := func(n *[]orchestrator.Step) func(orchestrator.Progress) {
		return func(p orchestrator.Progress) { *n = append(*n, p.Step) }
	}
	if err := f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-1"}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	var told []orchestrator.Step
	err := f.RemoveNode(ctx, "node-1", orchestratortest.Host{}, orchestrator.RemoveOptions{}, steps(&told))
	var held *orchestrator.VolumesError
	if !errors.As(err, &held) || held.Node != "node-1" || !slices.Equal(held.Volumes, []string{"data", "cache"}) {
		t.Fatalf("RemoveNode of a node that holds volumes: %v, want a VolumesError of node-1's data and cache", err)
	}
	if want := "node-1 holds the volumes data, cache, which go with it"; err.Error() != want {
		t.Errorf("the refusal reads %q, want %q", err, want)
	}
	if nodes, _ := f.Nodes(ctx); len(nodes) != 1 || len(told) != 0 {
		t.Errorf("the refusal left %d nodes and told the steps %v, want the node and no step", len(nodes), told)
	}
	if err := f.RemoveNode(ctx, "node-1", orchestratortest.Host{}, orchestrator.RemoveOptions{LoseVolumes: true}, steps(&told)); err != nil {
		t.Fatalf("RemoveNode, losing volumes: %v", err)
	}
	if want := []orchestrator.Step{orchestrator.Draining, orchestrator.Uninstalling, orchestrator.Deleting}; !slices.Equal(told, want) {
		t.Errorf("the steps were %v, want Draining, Uninstalling, Deleting", told)
	}
}

func TestTheFakeTellsTheStepsOfARemovalItHasToDo(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		there bool
		host  orchestrator.Host
		o     orchestrator.RemoveOptions
		want  []orchestrator.Step
	}{
		"a node whose host can't be reached":             {there: true, o: orchestrator.RemoveOptions{Unreachable: true}, want: []orchestrator.Step{orchestrator.Deleting}},
		"a node without a host":                          {there: true, want: []orchestrator.Step{orchestrator.Draining, orchestrator.Deleting}},
		"a host the cluster has no node of":              {host: orchestratortest.Host{}, want: []orchestrator.Step{orchestrator.Uninstalling}},
		"a node that holds volumes and can't be reached": {there: true, o: orchestrator.RemoveOptions{Unreachable: true}, want: []orchestrator.Step{orchestrator.Deleting}},
	} {
		t.Run(name, func(t *testing.T) {
			f := &orchestratortest.Fake{Volumes: map[string][]string{}}
			if strings.Contains(name, "volumes") {
				f.Volumes["node-1"] = []string{"data"}
			}
			if tc.there {
				if err := f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-1"}, func(orchestrator.Progress) {}); err != nil {
					t.Fatal(err)
				}
			}
			var told []orchestrator.Step
			if err := f.RemoveNode(ctx, "node-1", tc.host, tc.o, func(p orchestrator.Progress) { told = append(told, p.Step) }); err != nil {
				t.Fatalf("RemoveNode: %v", err)
			}
			if !slices.Equal(told, tc.want) {
				t.Errorf("the steps were %v, want %v", told, tc.want)
			}
			if nodes, _ := f.Nodes(ctx); len(nodes) != 0 {
				t.Errorf("the cluster still has %d nodes", len(nodes))
			}
		})
	}
}

func TestTheFakeTellsHowFarANodeItAddsAndTheConsoleItRunsAre(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	var told []orchestrator.Progress
	tell := func(p orchestrator.Progress) { told = append(told, p) }
	if err := f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-1", ControlPlane: true}, tell); err != nil {
		t.Fatal(err)
	}
	want := []orchestrator.Progress{
		{Step: orchestrator.Installing},
		{Step: orchestrator.Installing, State: "downloading"},
		{Step: orchestrator.Starting},
		{Step: orchestrator.Starting, State: "starting"},
		{Step: orchestrator.WaitingForNode},
		{Step: orchestrator.WaitingForNode, State: "not in the cluster yet"},
		{Step: orchestrator.WaitingForNode, State: "in the cluster, not Ready"},
		{Step: orchestrator.WaitingForNode, State: "Ready"},
	}
	if !slices.Equal(told, want) {
		t.Errorf("AddNode told\n%+v\nwant\n%+v", told, want)
	}
	told = nil
	if err := f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-2"}, tell); err != nil {
		t.Fatal(err)
	}
	if joins := slices.DeleteFunc(slices.Clone(want), func(p orchestrator.Progress) bool { return p.State == "starting" }); !slices.Equal(told, joins) {
		t.Errorf("AddNode of a node that joins told\n%+v\nwant\n%+v", told, joins)
	}
	told = nil
	if err := f.RunConsole(ctx, model.ConsoleSpec{Image: "example.test/console:1"}, nil, tell); err != nil {
		t.Fatal(err)
	}
	want = []orchestrator.Progress{
		{Step: orchestrator.WaitingForConsole},
		{Step: orchestrator.WaitingForConsole, State: "waiting for the cluster to start it"},
		{Step: orchestrator.WaitingForConsole, State: "starting"},
		{Step: orchestrator.WaitingForConsole, State: "waiting for its health check"},
	}
	if !slices.Equal(told, want) {
		t.Errorf("RunConsole told\n%+v\nwant\n%+v", told, want)
	}
}

func TestAnAddOfTheFakeWhoseContextEndsAtAnyStateFailsAndAddsNothing(t *testing.T) {
	cause := errors.New("interrupted")
	for _, at := range []string{"downloading", "starting", "not in the cluster yet", "in the cluster, not Ready", "Ready"} {
		f := &orchestratortest.Fake{}
		ctx, cancel := context.WithCancelCause(context.Background())
		var told []orchestrator.Progress
		err := f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-1", ControlPlane: true}, func(p orchestrator.Progress) {
			told = append(told, p)
			if p.State == at {
				cancel(cause)
			}
		})
		if !errors.Is(err, cause) || len(told) == 0 || told[len(told)-1] != (orchestrator.Progress{Step: orchestrator.Uninstalling}) {
			t.Errorf("AddNode whose context ends at the state %q: %v after %+v, want the cause, with Uninstalling told last", at, err, told)
		}
		if nodes, _ := f.Nodes(context.Background()); len(nodes) != 0 {
			t.Errorf("the cluster has %d nodes after an add cut off at the state %q", len(nodes), at)
		}
	}
}

func TestTheFakeHasTheNodeItAddsOnlyOnceItToldThatItIsInTheCluster(t *testing.T) {
	f := &orchestratortest.Fake{}
	var before, after int
	err := f.AddNode(context.Background(), orchestratortest.Host{}, model.Node{Name: "node-1"}, func(p orchestrator.Progress) {
		nodes, _ := f.Nodes(context.Background())
		switch p.State {
		case "in the cluster, not Ready", "Ready":
			after++
			if want := map[string]model.NodeReadiness{"in the cluster, not Ready": model.NodeNotReady, "Ready": model.NodeReady}[p.State]; len(nodes) != 1 || nodes[0].Readiness != want || nodes[0].Cordoned {
				t.Errorf("told %+v while Nodes lists %+v, want the node with Readiness %v and uncordoned", p, nodes, want)
			}
		default:
			before++
			if len(nodes) != 0 {
				t.Errorf("told %+v while Nodes lists %s", p, nodes[0].Name)
			}
		}
	})
	if err != nil || before != 5 || after != 2 {
		t.Fatalf("AddNode: %v, told %d times before the node was in the cluster and %d after, want 5 and 2", err, before, after)
	}
}

func TestAnAddOfTheFakeIsRefusedWhileAnotherAddsTheNameAndACutAddLeavesTheNodeOfAnother(t *testing.T) {
	f := &orchestratortest.Fake{}
	n := model.Node{Name: "node-1"}
	cause := errors.New("interrupted")
	for range 200 {
		errs := make(chan error, 2)
		for range 2 {
			go func() {
				errs <- f.AddNode(context.Background(), orchestratortest.Host{}, n, func(orchestrator.Progress) {})
			}()
		}
		first, second := <-errs, <-errs
		if (first == nil) == (second == nil) {
			t.Fatalf("two adds of one name at once ended with %v and %v, want one added and one refused", first, second)
		}
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(cause)
		if err := f.AddNode(ctx, orchestratortest.Host{}, n, func(orchestrator.Progress) {}); !errors.Is(err, cause) {
			t.Fatalf("an add on an ended context: %v", err)
		}
		var during error
		err := f.AddNode(context.Background(), orchestratortest.Host{}, model.Node{Name: "node-2"}, func(p orchestrator.Progress) {
			if p.State == "downloading" {
				during = f.AddNode(context.Background(), orchestratortest.Host{}, model.Node{Name: "node-2"}, func(orchestrator.Progress) {})
			}
		})
		if nodes, _ := f.Nodes(context.Background()); err != nil || during == nil || len(nodes) != 2 {
			t.Fatalf("an add of node-2 while another adds it: %v, the other: %v, with %d nodes; want it refused, the other added, and both nodes", during, err, len(nodes))
		}
		for _, name := range []string{"node-1", "node-2"} {
			if err := f.RemoveNode(context.Background(), name, nil, orchestrator.RemoveOptions{Unreachable: true}, func(orchestrator.Progress) {}); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestTheFakeKeepsANameForTheAddThatHoldsItUntilThatAddEndsOrIsCut(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	n := model.Node{Name: "node-1"}
	silent := func(orchestrator.Progress) {}
	cause := errors.New("interrupted")
	cut, cancel := context.WithCancelCause(ctx)
	var refused, afterRefusal error
	err := f.AddNode(cut, orchestratortest.Host{}, n, func(p orchestrator.Progress) {
		if p.State != "downloading" {
			return
		}
		refused = f.AddNode(ctx, orchestratortest.Host{}, n, silent)
		afterRefusal = f.AddNode(ctx, orchestratortest.Host{}, n, silent)
		cancel(cause)
	})
	if !errors.Is(err, cause) || refused == nil || afterRefusal == nil {
		t.Fatalf("an add cut while two others of its name were tried: %v; the others: %v and %v, want the cause and both refused", err, refused, afterRefusal)
	}
	if err := f.AddNode(ctx, orchestratortest.Host{}, n, silent); err != nil {
		t.Errorf("an add of the name of an add that was cut: %v, want it added", err)
	}
}

func TestANodeOfTheFakeRemovedWhileItIsStillAddedIsInTheClusterOnceTheAddReturns(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	err := f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-1"}, func(p orchestrator.Progress) {
		if p.State == "in the cluster, not Ready" {
			if err := f.RemoveNode(ctx, "node-1", nil, orchestrator.RemoveOptions{Unreachable: true}, func(orchestrator.Progress) {}); err != nil {
				t.Errorf("RemoveNode: %v", err)
			}
		}
	})
	if nodes, _ := f.Nodes(ctx); err != nil || len(nodes) != 1 || nodes[0].Readiness != model.NodeReady || nodes[0].Cordoned {
		t.Errorf("AddNode of a node removed while it was added: %v, with the nodes %+v; want the node, Ready", err, nodes)
	}
}

func TestARunOfTheConsoleOfTheFakeWhoseContextEndsAtItsStepOrAnyStateFailsAndKeepsTheConsoleOfBefore(t *testing.T) {
	cause := errors.New("interrupted")
	for _, at := range []string{"", "waiting for the cluster to start it", "starting", "waiting for its health check"} {
		f := &orchestratortest.Fake{}
		ctx, cancel := context.WithCancelCause(context.Background())
		err := f.RunConsole(ctx, model.ConsoleSpec{Image: "example.test/console:1"}, nil, func(p orchestrator.Progress) {
			if p.State == at {
				cancel(cause)
			}
		})
		if _, terr := f.ConsoleToken(context.Background()); !errors.Is(err, cause) || terr == nil {
			t.Errorf("RunConsole whose context ends at the state %q: %v, want the cause; the console runs afterwards: %t", at, err, terr == nil)
		}
		if err := f.RunConsole(context.Background(), model.ConsoleSpec{Image: "example.test/console:1"}, nil, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel = context.WithCancelCause(context.Background())
		err = f.RunConsole(ctx, model.ConsoleSpec{Image: "example.test/console:2"}, nil, func(p orchestrator.Progress) {
			if p.State == at {
				cancel(cause)
			}
		})
		if _, terr := f.ConsoleToken(context.Background()); !errors.Is(err, cause) || terr != nil {
			t.Errorf("RunConsole of another image whose context ends at the state %q: %v, want the cause, and the console of before running: %v", at, err, terr)
		}
	}
}

func TestTheFakeTellsNoStepWhenItRefusesANode(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	var told []orchestrator.Step
	tell := func(p orchestrator.Progress) { told = append(told, p.Step) }
	f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-1"}, tell)
	told = nil
	if err := f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-1"}, tell); err == nil || err.Error() != "the cluster has a node node-1 already" {
		t.Fatalf("adding a node the cluster has: %v", err)
	}
	if len(told) != 0 {
		t.Errorf("the steps were %v, want none", told)
	}
}

func TestANodeOperationOfTheFakeWhoseContextEndsAtAnyStepFailsAndChangesNothing(t *testing.T) {
	cause := errors.New("the operation lock is lost")
	for _, at := range []orchestrator.Step{orchestrator.Installing, orchestrator.Starting, orchestrator.WaitingForNode} {
		f := &orchestratortest.Fake{}
		ctx, cancel := context.WithCancelCause(context.Background())
		var told []orchestrator.Step
		err := f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-1"}, func(p orchestrator.Progress) {
			s := p.Step
			told = append(told, s)
			if s == at {
				cancel(cause)
			}
		})
		if !errors.Is(err, cause) || len(told) == 0 || told[len(told)-1] != orchestrator.Uninstalling {
			t.Errorf("AddNode whose context ends at step %v: %v after the steps %v, want the cause, with Uninstalling told last", at, err, told)
		}
		if nodes, _ := f.Nodes(context.Background()); len(nodes) != 0 {
			t.Errorf("the cluster has %d nodes after an add cut off at step %v", len(nodes), at)
		}
	}
	for _, at := range []orchestrator.Step{orchestrator.Draining, orchestrator.Uninstalling, orchestrator.Deleting} {
		f := &orchestratortest.Fake{}
		if err := f.AddNode(context.Background(), orchestratortest.Host{}, model.Node{Name: "node-1"}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancelCause(context.Background())
		var last orchestrator.Step
		err := f.RemoveNode(ctx, "node-1", orchestratortest.Host{}, orchestrator.RemoveOptions{}, func(p orchestrator.Progress) {
			s := p.Step
			last = s
			if s == at {
				cancel(cause)
			}
		})
		if !errors.Is(err, cause) || last != at {
			t.Errorf("RemoveNode whose context ends at step %v: %v after the last step %v, want the cause, and no step more", at, err, last)
		}
		if nodes, _ := f.Nodes(context.Background()); len(nodes) != 1 {
			t.Errorf("the cluster has %d nodes after a removal cut off at step %v, want the node kept", len(nodes), at)
		}
	}
}

func TestTheFakeKeepsEveryDefaultHostThroughACallThatIsRefusedOrFails(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	asks := func(name, host string) model.App {
		routes := []model.Route{
			{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "api", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "api"}}},
		}
		if host != "" {
			routes = append(routes,
				model.Route{Name: "custom", Host: "api.example.test", Paths: []model.RoutePath{{Path: "/", Container: "api"}}},
				model.Route{Name: "extra", Host: host, Paths: []model.RoutePath{{Path: "/", Container: "api"}}},
			)
		}
		return model.App{
			Project: "acme", Environment: "main", Name: name,
			Containers: []model.Container{
				{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1},
				{Name: "api", Image: "example.test/api:1", Port: 80, Replicas: 1},
			},
			Routes: routes,
		}
	}
	for _, app := range []model.App{asks("blog", ""), asks("shop", "blog-web.c2.example.test")} {
		if err := f.Deploy(ctx, app, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.ServeDefaultHostsUnder(ctx, "c1.example.test"); err != nil {
		t.Fatal(err)
	}
	before := state(t, f)
	if !strings.Contains(before, "blog-api.c1.example.test") || !strings.Contains(before, "shop-web.c1.example.test") {
		t.Fatalf("under the domain the fake is %s", before)
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	for why, call := range map[string]func() error{
		"a domain under which a default host is served": func() error { return f.ServeDefaultHostsUnder(ctx, "c2.example.test") },
		"what is no host name":                          func() error { return f.ServeDefaultHostsUnder(ctx, "C3.example.test") },
		"a domain that leaves no room for a label":      func() error { return f.ServeDefaultHostsUnder(ctx, strings.Repeat("a.", 124)+"a") },
		"an ended context, with a domain":               func() error { return f.ServeDefaultHostsUnder(ended, "c3.example.test") },
		"an ended context, without a domain":            func() error { return f.ServeDefaultHostsUnder(ended, "") },
		"a call made to fail, with a domain": func() error {
			f.Fail("ServeDefaultHostsUnder", errors.New("broken"))
			defer f.Fail("ServeDefaultHostsUnder", nil)
			return f.ServeDefaultHostsUnder(ctx, "c3.example.test")
		},
		"a call made to fail, without a domain": func() error {
			f.Fail("ServeDefaultHostsUnder", errors.New("broken"))
			defer f.Fail("ServeDefaultHostsUnder", nil)
			return f.ServeDefaultHostsUnder(ctx, "")
		},
	} {
		if err := call(); err == nil {
			t.Errorf("ServeDefaultHostsUnder with %s: no error", why)
		}
		if after := state(t, f); after != before {
			t.Errorf("ServeDefaultHostsUnder with %s changed the cluster\n from %s\n   to %s", why, before, after)
		}
	}
}

func TestTheFakeServesTheConsoleAtTheLastHostTakenAndKeepsItThroughACallThatFails(t *testing.T) {
	ctx := context.Background()
	f := cluster(t)
	for _, host := range []string{"console.c1.example.test", "console.c2.example.test"} {
		if err := f.ServeConsoleAt(ctx, host); err != nil || f.ConsoleHost() != host {
			t.Fatalf("ServeConsoleAt(%q): %v, and the console is served at %q", host, err, f.ConsoleHost())
		}
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	f.Fail("ServeConsoleAt", errors.New("broken"))
	failed := f.ServeConsoleAt(ctx, "")
	f.Fail("ServeConsoleAt", nil)
	for name, err := range map[string]error{
		"a call made to fail":        failed,
		"a call on an ended context": f.ServeConsoleAt(ended, ""),
		"a host that is none":        f.ServeConsoleAt(ctx, "Console.example.test"),
	} {
		if err == nil || f.ConsoleHost() != "console.c2.example.test" {
			t.Errorf("%s: %v, and the console is served at %q, want an error and the host kept", name, err, f.ConsoleHost())
		}
	}
	if err := f.ServeConsoleAt(ctx, ""); err != nil || f.ConsoleHost() != "" {
		t.Errorf("ServeConsoleAt without a host: %v, and the console is served at %q", err, f.ConsoleHost())
	}
}

func TestADeployOfTheFakeIsRefusedForALabelDeployedWhileItToldItsFirstStep(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	one := func(app, route string) model.App {
		return model.App{
			Project: "acme", Environment: "main", Name: app,
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
			Routes:     []model.Route{{Name: route, DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
	}
	var between error
	err := f.Deploy(ctx, one("shop-a", "b"), func(p orchestrator.Progress) {
		s := p.Step
		if s == orchestrator.Applying {
			between = f.Deploy(ctx, one("shop", "a-b"), func(orchestrator.Progress) {})
		}
	})
	if want := "route b: default host: shop-a-b is the default host of acme/main/shop's a-b already; rename the app or the route"; between != nil || err == nil || err.Error() != want {
		t.Errorf("the deploy made during the first step: %v; the deploy that told the step: %v, want %q", between, err, want)
	}
	apps, _ := f.Apps(ctx)
	if len(apps) != 1 || apps[0].Name != "shop" {
		t.Errorf("the apps after two deploys of one label at once are %+v, want shop alone", apps)
	}
}

func TestFakeCustomHostContentionAndDefaultHostCollisionWithoutDomain(t *testing.T) {
	ctx := context.Background()
	t.Run("custom host claimed during Applying step", func(t *testing.T) {
		f := &orchestratortest.Fake{}
		first := model.App{
			Project: "acme", Environment: "main", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
			Routes: []model.Route{
				{Name: "a", Host: "a.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
				{Name: "shared", Host: "shared.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			},
		}
		second := model.App{
			Project: "acme", Environment: "prod", Name: "blog",
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
			Routes:     []model.Route{{Name: "web", Host: "shared.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		var between error
		err := f.Deploy(ctx, first, func(p orchestrator.Progress) {
			if p.Step == orchestrator.Applying {
				between = f.Deploy(ctx, second, func(orchestrator.Progress) {})
			}
		})
		want := "route shared: host: shared.example.test is a host of acme/prod/blog already; give another host"
		if between != nil || err == nil || err.Error() != want {
			t.Errorf("between=%v, err=%v, want %q", between, err, want)
		}
		apps, _ := f.Apps(ctx)
		if len(apps) != 1 || apps[0].Name != "blog" {
			t.Errorf("apps = %+v, want blog alone", apps)
		}
	})

	t.Run("custom host colliding with existing default host when deploying without domain", func(t *testing.T) {
		f := &orchestratortest.Fake{}
		asker := model.App{
			Project: "acme", Environment: "main", Name: "shop", Domain: "c1.example.test",
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
			Routes:     []model.Route{{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		if err := f.Deploy(ctx, asker, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		taker := model.App{
			Project: "acme", Environment: "main", Name: "blog",
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
			Routes: []model.Route{
				{Name: "free", Host: "free.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
				{Name: "clash", Host: "shop-web.c1.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			},
		}
		want := "route clash: host: shop-web.c1.example.test is a host of acme/main/shop already; give another host"
		if err := f.CheckOnCluster(ctx, taker); err == nil || err.Error() != want {
			t.Errorf("CheckOnCluster = %v, want %q", err, want)
		}
		if err := f.Deploy(ctx, taker, func(orchestrator.Progress) {}); err == nil || err.Error() != want {
			t.Errorf("Deploy = %v, want %q", err, want)
		}
	})
}

func TestSequencesOfDomainsDeploysAndRemovalsOfTheFakeMatchAModel(t *testing.T) {
	ctx := context.Background()
	domains := []string{"", "c1.example.test", "c2.example.test"}
	names := []string{"shop", "shop-a", "blog"}
	routeNames := []string{"b", "a-b", "web"}
	refusals := map[bool]int{}
	for seed := range uint64(300) {
		rng := rand.New(rand.NewPCG(seed, 16))
		f := &orchestratortest.Fake{}
		asked, own, under := map[string][]string{}, map[string][]string{}, map[string]string{}
		cluster := ""
		for step := range 30 {
			switch name := names[rng.IntN(len(names))]; rng.IntN(5) {
			case 0:
				if err := f.Remove(ctx, ref(name), func(orchestrator.Progress) {}); err == nil {
					delete(asked, name)
					delete(own, name)
					delete(under, name)
				}
			case 1, 2:
				app := model.App{
					Project: "acme", Environment: "main", Name: name, Domain: cluster,
					Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
				}
				var labels, hosts []string
				for _, rname := range routeNames {
					switch rng.IntN(3) {
					case 0:
						h := names[rng.IntN(len(names))] + "-" + routeNames[rng.IntN(len(routeNames))] + "." + domains[1+rng.IntN(2)]
						app.Routes = append(app.Routes, model.Route{Name: rname, Host: h, Paths: []model.RoutePath{{Path: "/", Container: "web"}}})
						hosts = append(hosts, h)
					case 1:
						app.Routes = append(app.Routes, model.Route{Name: rname, DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}})
						labels = append(labels, name+"-"+rname)
					}
				}
				if err := f.Deploy(ctx, app, func(orchestrator.Progress) {}); err == nil {
					asked[name], own[name], under[name] = labels, hosts, cluster
				}
			default:
				domain := domains[rng.IntN(len(domains))]
				refused := false
				for _, labels := range asked {
					for _, label := range labels {
						for _, hosts := range own {
							refused = refused || domain != "" && slices.Contains(hosts, label+"."+domain)
						}
					}
				}
				err := f.ServeDefaultHostsUnder(ctx, domain)
				if (err != nil) != refused {
					t.Fatalf("seed %d, step %d: with %v asked for and the hosts %v, ServeDefaultHostsUnder(%q): %v, want a refusal: %t", seed, step, asked, own, domain, err, refused)
				}
				refusals[refused]++
				if !refused {
					cluster = domain
					for name := range under {
						under[name] = domain
					}
				}
			}
			apps, err := f.Apps(ctx)
			if err != nil || len(apps) != len(under) {
				t.Fatalf("seed %d, step %d: Apps has %d apps, %v, the model %d", seed, step, len(apps), err, len(under))
			}
			for _, a := range apps {
				want := slices.Clone(own[a.Name])
				for _, label := range asked[a.Name] {
					if under[a.Name] != "" {
						want = append(want, label+"."+under[a.Name])
					}
				}
				slices.Sort(want)
				if !slices.Equal(a.Hosts, want) {
					t.Fatalf("seed %d, step %d: under the domain %q %s is served at %q, the model has %q", seed, step, cluster, a.Name, a.Hosts, want)
				}
			}
		}
	}
	if refusals[true] < 50 || refusals[false] < 500 {
		t.Errorf("%d domains were refused and %d taken, too few of one to say anything", refusals[true], refusals[false])
	}
}

func TestSequencesOfDeploysOfTheFakeThatAskForDefaultHostsMatchAModel(t *testing.T) {
	ctx := context.Background()
	const domain = "c1.example.test"
	names := []string{"shop", "shop-a", "shop-a-b"}
	routeNames := []string{"b", "c", "a-b", "b-c", "a-b-c"}
	refusals := map[bool]int{}
	for seed := range uint64(300) {
		rng := rand.New(rand.NewPCG(seed, 15))
		f := &orchestratortest.Fake{}
		asked, own, served := map[string][]string{}, map[string][]string{}, map[string][]string{}
		for step := range 25 {
			app := model.App{
				Project: "acme", Environment: "main", Name: names[rng.IntN(len(names))],
				Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
			}
			if rng.IntN(6) == 0 {
				_, had := asked[app.Name]
				if err := f.Remove(ctx, ref(app.Name), func(orchestrator.Progress) {}); had != (err == nil) {
					t.Fatalf("seed %d, step %d: Remove of %s: %v, with the app there: %t", seed, step, app.Name, err, had)
				}
				delete(asked, app.Name)
				delete(own, app.Name)
				delete(served, app.Name)
				continue
			}
			if rng.IntN(3) > 0 {
				app.Domain = domain
			}
			labels, hosts, at, appRouteLabels := []string{}, []string{}, []string{}, []string{}
			for _, rname := range routeNames {
				if rng.IntN(2) == 0 {
					continue
				}
				appRouteLabels = append(appRouteLabels, app.Name+"-"+rname)
				switch rng.IntN(4) {
				case 0:
				case 1:
					h := appRouteLabels[rng.IntN(len(appRouteLabels))] + "-" + routeNames[rng.IntN(len(routeNames))] + "." + domain
					if slices.Contains(hosts, h) {
						continue
					}
					app.Routes = append(app.Routes, model.Route{Name: rname, Host: h, Paths: []model.RoutePath{{Path: "/", Container: "web"}}})
					hosts = append(hosts, h)
					at = append(at, h)
				default:
					app.Routes = append(app.Routes, model.Route{Name: rname, DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}})
					labels = append(labels, app.Name+"-"+rname)
					if app.Domain != "" {
						at = append(at, app.Name+"-"+rname+"."+domain)
					}
				}
			}
			refused := false
			for _, label := range labels {
				refused = refused || app.Domain != "" && slices.Contains(hosts, label+"."+domain)
			}
			for other := range asked {
				if other == app.Name {
					continue
				}
				for _, label := range labels {
					refused = refused || slices.Contains(asked[other], label) || app.Domain != "" && slices.Contains(own[other], label+"."+domain)
				}
				for _, host := range hosts {
					refused = refused || slices.Contains(served[other], host) || app.Domain != "" && slices.Contains(asked[other], strings.TrimSuffix(host, "."+domain))
				}
			}
			checked := f.CheckOnCluster(ctx, app)
			err := f.Deploy(ctx, app, func(orchestrator.Progress) {})
			if (checked != nil) != refused || (err != nil) != refused {
				t.Fatalf("seed %d, step %d: with %v asked for and the hosts %v, %s under the domain %q asking for %q with the hosts %q: CheckOnCluster %v, Deploy %v, want a refusal: %t", seed, step, asked, own, app.Name, app.Domain, labels, hosts, checked, err, refused)
			}
			refusals[refused]++
			if !refused {
				asked[app.Name], own[app.Name], served[app.Name] = labels, hosts, at
			}
			apps, err := f.Apps(ctx)
			if err != nil || len(apps) != len(served) {
				t.Fatalf("seed %d, step %d: Apps has %d apps, %v, the model %d", seed, step, len(apps), err, len(served))
			}
			for _, a := range apps {
				want := slices.Sorted(slices.Values(served[a.Name]))
				if !slices.Equal(a.Hosts, want) {
					t.Fatalf("seed %d, step %d: %s is served at %q, the model has %q", seed, step, a.Name, a.Hosts, want)
				}
			}
		}
	}
	if refusals[true] < 100 || refusals[false] < 100 {
		t.Errorf("%d deploys were refused and %d taken, too few of one to say anything", refusals[true], refusals[false])
	}
}

func TestTheFakeTellsEachContainerAsWaitedForAndThenAsDoneOrAsFailedIfItsContextEnded(t *testing.T) {
	const ready = orchestrator.WaitingForReady
	app := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Replicas: 2}, {Name: "worker", Replicas: 1}}}
	waited := []orchestrator.Progress{
		{Step: ready, Item: "web", State: "0 of 2 running: starting"},
		{Step: ready, Item: "worker", State: "0 of 1 running: starting"},
	}
	interrupted := errors.New("interrupted")
	for name, c := range map[string]struct {
		interrupt bool
		want      []orchestrator.Progress
	}{
		"a deploy that succeeds": {want: append(slices.Clone(waited),
			orchestrator.Progress{Step: ready, Item: "web", State: "2 of 2 running", Outcome: orchestrator.Done},
			orchestrator.Progress{Step: ready, Item: "worker", State: "1 of 1 running", Outcome: orchestrator.Done})},
		"a deploy interrupted as it waits": {interrupt: true, want: append(slices.Clone(waited),
			orchestrator.Progress{Step: ready, Item: "web", State: "0 of 2 running: starting", Outcome: orchestrator.Failed},
			orchestrator.Progress{Step: ready, Item: "worker", State: "0 of 1 running: starting", Outcome: orchestrator.Failed})},
	} {
		f := &orchestratortest.Fake{}
		ctx, cancel := context.WithCancelCause(context.Background())
		var items []orchestrator.Progress
		err := f.Deploy(ctx, app, func(p orchestrator.Progress) {
			if p.Item == "" {
				return
			}
			items = append(items, p)
			if c.interrupt {
				cancel(interrupted)
			}
		})
		cancel(nil)
		if c.interrupt != errors.Is(err, interrupted) || !slices.Equal(items, c.want) {
			t.Errorf("%s returned %v and told\n%+v, want\n%+v", name, err, items, c.want)
		}
		if apps, _ := f.Apps(context.Background()); len(apps) != 1 {
			t.Errorf("after %s the cluster has %d apps, want the one applied", name, len(apps))
		}
	}
}

func TestTheFakeTellsEachContainerOfARemovalAsStoppingAndThenAsRemovedOrAsFailedIfItsContextEnded(t *testing.T) {
	const removing = orchestrator.Removing
	app := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Replicas: 2}, {Name: "worker", Replicas: 1}}}
	waited := []orchestrator.Progress{
		{Step: removing},
		{Step: removing, Item: "web", State: "2 replicas stopping"},
		{Step: removing, Item: "worker", State: "1 replica stopping"},
	}
	interrupted := errors.New("interrupted")
	for name, c := range map[string]struct {
		interrupt int
		want      []orchestrator.Progress
	}{
		"a removal that succeeds": {want: append(slices.Clone(waited),
			orchestrator.Progress{Step: removing, Item: "web", State: "removed", Outcome: orchestrator.Done},
			orchestrator.Progress{Step: removing, Item: "worker", State: "removed", Outcome: orchestrator.Done})},
		"a removal interrupted as its step is told": {interrupt: 1, want: append(slices.Clone(waited),
			orchestrator.Progress{Step: removing, Item: "web", State: "2 replicas stopping", Outcome: orchestrator.Failed},
			orchestrator.Progress{Step: removing, Item: "worker", State: "1 replica stopping", Outcome: orchestrator.Failed})},
		"a removal interrupted as its last item is told as stopping": {interrupt: 3, want: append(slices.Clone(waited),
			orchestrator.Progress{Step: removing, Item: "web", State: "2 replicas stopping", Outcome: orchestrator.Failed},
			orchestrator.Progress{Step: removing, Item: "worker", State: "1 replica stopping", Outcome: orchestrator.Failed})},
		"a removal interrupted as an item is told as removed": {interrupt: 4, want: append(slices.Clone(waited),
			orchestrator.Progress{Step: removing, Item: "web", State: "removed", Outcome: orchestrator.Done},
			orchestrator.Progress{Step: removing, Item: "worker", State: "removed", Outcome: orchestrator.Done})},
	} {
		f := &orchestratortest.Fake{}
		if err := f.Deploy(context.Background(), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancelCause(context.Background())
		var told []orchestrator.Progress
		err := f.Remove(ctx, ref("shop"), func(p orchestrator.Progress) {
			told = append(told, p)
			if len(told) == c.interrupt {
				cancel(interrupted)
			}
		})
		cancel(nil)
		fails := c.interrupt > 0 && c.interrupt < 4
		if fails != errors.Is(err, interrupted) || fails == (err == nil) || !slices.Equal(told, c.want) {
			t.Errorf("%s returned %v and told\n%+v, want\n%+v", name, err, told, c.want)
		}
		if apps, _ := f.Apps(context.Background()); (len(apps) == 1) != fails {
			t.Errorf("after %s the cluster has %d apps, want the app kept only by a removal that fails", name, len(apps))
		}
	}

	f := &orchestratortest.Fake{}
	var told []orchestrator.Progress
	if err := f.Remove(context.Background(), ref("shop"), func(p orchestrator.Progress) { told = append(told, p) }); !errors.Is(err, orchestrator.ErrNoApp) || len(told) != 0 {
		t.Errorf("Remove of an app the fake doesn't have: %v, after it told %+v; want ErrNoApp and nothing told", err, told)
	}
}

func TestTheFakeTellsEachContainerOfADrainAsStoppingAndThenAsMovedOrAsFailedIfItsContextEnded(t *testing.T) {
	const draining = orchestrator.Draining
	waited := []orchestrator.Progress{
		{Step: draining},
		{Step: draining, Item: "blog-web", State: "1 replica stopping"},
		{Step: draining, Item: "shop-web", State: "2 replicas stopping"},
		{Step: draining, Item: "shop-worker", State: "1 replica stopping"},
	}
	failed := []orchestrator.Progress{
		{Step: draining, Item: "blog-web", State: "1 replica stopping", Outcome: orchestrator.Failed},
		{Step: draining, Item: "shop-web", State: "2 replicas stopping", Outcome: orchestrator.Failed},
		{Step: draining, Item: "shop-worker", State: "1 replica stopping", Outcome: orchestrator.Failed},
	}
	moved := []orchestrator.Progress{
		{Step: draining, Item: "blog-web", State: "moved", Outcome: orchestrator.Done},
		{Step: draining, Item: "shop-web", State: "moved", Outcome: orchestrator.Done},
		{Step: draining, Item: "shop-worker", State: "moved", Outcome: orchestrator.Done},
	}
	interrupted := errors.New("interrupted")
	for name, c := range map[string]struct {
		interrupt int
		o         orchestrator.RemoveOptions
		want      []orchestrator.Progress
	}{
		"a removal that succeeds":                                              {want: slices.Concat(waited, moved, []orchestrator.Progress{{Step: orchestrator.Uninstalling}, {Step: orchestrator.Deleting}})},
		"a removal interrupted as its step is told":                            {interrupt: 1, want: waited[:1]},
		"a removal interrupted as its first item is told as stopping":          {interrupt: 2, want: slices.Concat(waited, failed)},
		"a removal interrupted as its last item is told as stopping":           {interrupt: 4, want: slices.Concat(waited, failed)},
		"a removal interrupted as an item is told as moved":                    {interrupt: 5, want: slices.Concat(waited, moved, []orchestrator.Progress{{Step: orchestrator.Uninstalling}})},
		"a removal of a node whose host can't be reached, which moves nothing": {o: orchestrator.RemoveOptions{Unreachable: true}, want: []orchestrator.Progress{{Step: orchestrator.Uninstalling}, {Step: orchestrator.Deleting}}},
	} {
		f := &orchestratortest.Fake{}
		for _, app := range []model.App{
			{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Replicas: 2}, {Name: "worker", Replicas: 1}}},
			{Project: "acme", Environment: "main", Name: "blog", Containers: []model.Container{{Name: "web", Replicas: 1}}},
		} {
			if err := f.Deploy(context.Background(), app, func(orchestrator.Progress) {}); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.AddNode(context.Background(), orchestratortest.Host{}, model.Node{Name: "node-1"}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancelCause(context.Background())
		var told []orchestrator.Progress
		err := f.RemoveNode(ctx, "node-1", orchestratortest.Host{}, c.o, func(p orchestrator.Progress) {
			told = append(told, p)
			if len(told) == c.interrupt {
				cancel(interrupted)
			}
		})
		cancel(nil)
		fails := c.interrupt > 0
		if fails != errors.Is(err, interrupted) || fails == (err == nil) || !slices.Equal(told, c.want) {
			t.Errorf("%s returned %v and told\n%+v, want\n%+v", name, err, told, c.want)
		}
		if nodes, _ := f.Nodes(context.Background()); (len(nodes) == 1) != fails {
			t.Errorf("after %s the cluster has %d nodes, want the node kept only by a removal that fails", name, len(nodes))
		}
		if apps, _ := f.Apps(context.Background()); len(apps) != 2 {
			t.Errorf("after %s the cluster has %d apps, want both", name, len(apps))
		}
	}
}

func TestTheFakeTellsContainersOfOneNameAfterTheirAppsAsOneItemOfADrainWithTheReplicasOfAll(t *testing.T) {
	const draining = orchestrator.Draining
	f := &orchestratortest.Fake{}
	for _, app := range []model.App{
		{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web-api", Replicas: 2}}},
		{Project: "acme", Environment: "other", Name: "shop-web", Containers: []model.Container{{Name: "api", Replicas: 1}}},
	} {
		if err := f.Deploy(context.Background(), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.AddNode(context.Background(), orchestratortest.Host{}, model.Node{Name: "node-1"}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	var told []orchestrator.Progress
	if err := f.RemoveNode(context.Background(), "node-1", nil, orchestrator.RemoveOptions{}, func(p orchestrator.Progress) { told = append(told, p) }); err != nil {
		t.Fatal(err)
	}
	want := []orchestrator.Progress{
		{Step: draining},
		{Step: draining, Item: "shop-web-api", State: "3 replicas stopping"},
		{Step: draining, Item: "shop-web-api", State: "moved", Outcome: orchestrator.Done},
		{Step: orchestrator.Deleting},
	}
	if !slices.Equal(told, want) {
		t.Errorf("the removal told\n%+v, want\n%+v", told, want)
	}
}

func TestSequencesOfDeploysAndRemovalsOfTheFakeOverTwoEnvironmentsMatchAModel(t *testing.T) {
	ctx := context.Background()
	var refs []model.AppRef
	for _, environment := range []string{"prod", "staging"} {
		for _, name := range []string{"blog", "shop", "shop-web"} {
			refs = append(refs, model.AppRef{Project: "acme", Environment: environment, Name: name})
		}
	}
	for seed := range uint64(200) {
		rng := rand.New(rand.NewPCG(seed, 16))
		f := &orchestratortest.Fake{}
		replicas := map[model.AppRef]int{}
		for step := range 30 {
			r := refs[rng.IntN(len(refs))]
			_, had := replicas[r]
			switch rng.IntN(3) {
			case 0:
				err := f.Remove(ctx, r, func(orchestrator.Progress) {})
				if had && err != nil || !had && !errors.Is(err, orchestrator.ErrNoApp) {
					t.Fatalf("seed %d, step %d: Remove of %s: %v, with the app there: %t", seed, step, r, err, had)
				}
				delete(replicas, r)
			default:
				n := 1 + rng.IntN(3)
				app := model.App{Project: r.Project, Environment: r.Environment, Name: r.Name, Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: n}}}
				if err := f.Deploy(ctx, app, func(orchestrator.Progress) {}); err != nil {
					t.Fatalf("seed %d, step %d: Deploy of %s: %v", seed, step, r, err)
				}
				replicas[r] = n
			}
			apps, err := f.Apps(ctx)
			if err != nil {
				t.Fatal(err)
			}
			gotEnvs, err := f.Environments(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var wantEnvs []model.EnvironmentRef
			for _, environment := range []string{"prod", "staging"} {
				if slices.ContainsFunc(slices.Collect(maps.Keys(replicas)), func(a model.AppRef) bool { return a.Environment == environment }) {
					wantEnvs = append(wantEnvs, model.EnvironmentRef{Project: "acme", Name: environment})
				}
			}
			if !slices.Equal(gotEnvs, wantEnvs) {
				t.Fatalf("seed %d, step %d: Environments lists %v, the model has %v", seed, step, gotEnvs, wantEnvs)
			}
			want := slices.SortedFunc(maps.Keys(replicas), model.AppRef.Compare)
			var got []model.AppRef
			for _, a := range apps {
				got = append(got, a.Ref())
				if a.Want != replicas[a.Ref()] {
					t.Fatalf("seed %d, step %d: %s wants %d replicas, the model has %d", seed, step, a.Ref(), a.Want, replicas[a.Ref()])
				}
			}
			if !slices.Equal(got, want) {
				t.Fatalf("seed %d, step %d: Apps lists %v, the model has %v", seed, step, got, want)
			}
			running, err := f.Running(ctx)
			if err != nil {
				t.Fatal(err)
			}
			ran := map[model.AppRef]int{}
			for _, c := range running {
				ran[c.Ref()]++
			}
			if !maps.Equal(ran, replicas) {
				t.Fatalf("seed %d, step %d: the containers that run are %v, the model has %v", seed, step, ran, replicas)
			}
			for _, r := range refs {
				_, has := replicas[r]
				if err := f.Logs(ctx, r, orchestrator.LogOptions{}, io.Discard); has != (err == nil) {
					t.Fatalf("seed %d, step %d: Logs of %s: %v, with the app there: %t", seed, step, r, err, has)
				}
			}
		}
	}
}

func TestADeployOfTheFakeIsRefusedOnlyForCollidingAppNames(t *testing.T) {
	ctx := context.Background()
	parts := []string{"a", "b", "a-b", "b-a", "a-a", "a-b-a"}
	refused := map[bool]int{}
	for seed := range uint64(3000) {
		rng := rand.New(rand.NewPCG(seed, 18))
		pick := func() string { return parts[rng.IntN(len(parts))] }
		app := func() model.App {
			return model.App{Project: pick(), Environment: pick(), Name: pick(), Containers: []model.Container{{Name: pick(), Image: "example.test/web:1", Replicas: 1}}}
		}
		there, second := app(), app()
		switch x, y, z, w := pick(), pick(), pick(), pick(); rng.IntN(4) {
		case 0:
			there.Project, there.Environment, there.Name = x+"-"+y, z, w
			second.Project, second.Environment, second.Name = x, y+"-"+z, w
		case 1:
			there.Project, there.Environment, there.Name = x, y+"-"+z, w
			second.Project, second.Environment, second.Name = x, y, z+"-"+w
		case 2:
			second.Project, second.Environment = there.Project, there.Environment
			there.Name, there.Containers[0].Name, second.Name, second.Containers[0].Name = x+"-"+y, z, x, y+"-"+z
		}
		f := &orchestratortest.Fake{}
		if err := f.Deploy(ctx, there, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("seed %d: Deploy of %+v onto nothing: %v", seed, there, err)
		}
		collides := there.Ref() != second.Ref() &&
			there.Project+"-"+there.Environment+"-"+there.Name == second.Project+"-"+second.Environment+"-"+second.Name
		wantErr := ""
		if collides {
			wantErr = orchestrator.AppTaken(there.Ref(), second.Ref()).Error()
		}
		checked := f.CheckOnCluster(ctx, second)
		err := f.Deploy(ctx, second, func(orchestrator.Progress) {})
		for call, err := range map[string]error{"CheckOnCluster": checked, "Deploy": err} {
			if collides != (err != nil) || collides && err.Error() != wantErr {
				t.Fatalf("seed %d: %s of %s beside %s: %v, want %q", seed, call, second.Ref(), there.Ref(), err, wantErr)
			}
		}
		apps, _ := f.Apps(ctx)
		if has := !collides && there.Ref() != second.Ref(); len(apps) != map[bool]int{false: 1, true: 2}[has] {
			t.Fatalf("seed %d: after %s beside %s, collides %t, the fake has the apps %+v", seed, second.Ref(), there.Ref(), collides, apps)
		}
		refused[collides]++
	}
	if refused[true] < 100 || refused[false] < 500 {
		t.Errorf("the deploys refused, by collision, were %v: too few of one to say anything", refused)
	}
}

func TestADeployOfTheFakeIsRefusedForAnAppNameDeployedWhileItToldItsFirstStep(t *testing.T) {
	ctx := context.Background()
	in := func(project, environment, app, container string) model.App {
		return model.App{Project: project, Environment: environment, Name: app, Containers: []model.Container{{Name: container, Image: "example.test/web:1", Replicas: 1}}}
	}
	first := in("shop-eu", "prod", "web", "web")
	second := in("shop", "eu-prod", "web", "web")
	want := orchestrator.AppTaken(second.Ref(), first.Ref()).Error()
	f := &orchestratortest.Fake{}
	var between error
	err := f.Deploy(ctx, first, func(p orchestrator.Progress) {
		if p.Step == orchestrator.Applying {
			between = f.Deploy(ctx, second, func(orchestrator.Progress) {})
		}
	})
	if between != nil || err == nil || err.Error() != want {
		t.Errorf("the deploy made during the first step: %v; the deploy that told the step: %v, want it refused with %q", between, err, want)
	}
	apps, _ := f.Apps(ctx)
	if len(apps) != 1 || apps[0].Ref() != second.Ref() {
		t.Errorf("the apps after the two deploys at once are %+v, want %s alone", apps, second.Ref())
	}
	if err := f.CheckOnCluster(ctx, first); err == nil || err.Error() != want {
		t.Errorf("CheckOnCluster of the refused app after: %v, want %q", err, want)
	}
}

func TestTheFakeKeepsAnAppsValuesAsDeployedWhateverTheCallerDoesAfter(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	there := model.App{
		Project: "acme", Environment: "main", Name: "shop",
		Containers: []model.Container{{
			Name: "web", Image: "example.test/web:1", Replicas: 1,
			Volumes: []model.Volume{{Name: "api-data", Path: "/data"}},
		}},
		Cron: []model.Cron{{
			Name: "api-nightly", Image: "example.test/cron:1", Schedule: "0 3 * * *",
			Command: []string{"run"},
			Volumes: []model.Volume{{Name: "cron-data", Path: "/cron"}},
		}},
	}
	if err := f.Deploy(ctx, there, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	there.Containers[0].Volumes[0].Name, there.Cron[0].Name = "other", "other"
	there.Containers[0].Image, there.Cron[0].Image = "example.test/web:2", "example.test/cron:2"
	there.Cron[0].Volumes[0].Name = "other-cron"
	apps, err := f.Apps(ctx)
	if err != nil || len(apps) != 1 || !slices.Equal(apps[0].Images, []string{"example.test/web:1", "example.test/cron:1"}) || !slices.Equal(apps[0].Volumes, []string{"api-data", "cron-data"}) || !slices.Equal(apps[0].Cron, []string{"api-nightly"}) {
		t.Errorf("Apps after the caller changed its own value: %+v, %v; want original images, volumes, and cron", apps, err)
	}
}

func TestTheFakeDerivesSortedEnvironmentsFromLiveAppsAndDropsEmptyOnes(t *testing.T) {
	ctx := context.Background()
	silent := func(orchestrator.Progress) {}
	var empty orchestratortest.Fake
	if got, err := empty.Environments(ctx); err != nil || len(got) != 0 {
		t.Fatalf("Environments on an empty fake: %v, %v; want none", got, err)
	}

	f := cluster(t)
	one := []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1}}
	if err := f.Deploy(ctx, model.App{Project: "blog", Environment: "prod", Name: "site", Containers: one}, silent); err != nil {
		t.Fatal(err)
	}
	if err := f.Deploy(ctx, model.App{Project: "acme", Environment: "staging", Name: "api", Containers: one}, silent); err != nil {
		t.Fatal(err)
	}
	if err := f.Deploy(ctx, model.App{Project: "acme", Environment: "staging", Name: "web", Containers: one}, silent); err != nil {
		t.Fatal(err)
	}
	got, err := f.Environments(ctx)
	want := []model.EnvironmentRef{
		{Project: "acme", Name: "main"},
		{Project: "acme", Name: "staging"},
		{Project: "blog", Name: "prod"},
	}
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("Environments: %v, %v; want %v", got, err, want)
	}

	if err := f.Remove(ctx, model.AppRef{Project: "acme", Environment: "staging", Name: "api"}, silent); err != nil {
		t.Fatal(err)
	}
	if got, err := f.Environments(ctx); err != nil || !slices.Equal(got, want) {
		t.Errorf("Environments with one app still in acme/staging: %v, %v; want %v", got, err, want)
	}

	if err := f.Remove(ctx, model.AppRef{Project: "acme", Environment: "staging", Name: "web"}, silent); err != nil {
		t.Fatal(err)
	}
	got, err = f.Environments(ctx)
	want = []model.EnvironmentRef{
		{Project: "acme", Name: "main"},
		{Project: "blog", Name: "prod"},
	}
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("Environments after removing last app in acme/staging: %v, %v; want %v", got, err, want)
	}

	cause := errors.New("stopped")
	ended, cancel := context.WithCancelCause(ctx)
	cancel(cause)
	if _, err := f.Environments(ended); !errors.Is(err, cause) {
		t.Errorf("Environments on an ended context: %v, want %v", err, cause)
	}

	down := errors.New("down")
	f.Fail("Environments", down)
	if _, err := f.Environments(ctx); !errors.Is(err, down) {
		t.Errorf("Environments told to fail: %v, want %v", err, down)
	}
}

func TestTheFakeNoReplicasCoversEdgeCasesAndConcurrency(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{
		Logged:          map[model.AppRef]string{ref("idle"): "cached log\n"},
		ContainerLogged: map[string]string{"acme/main/idle/web-1/web": "cached container log\n"},
		NoReplicas:      map[model.AppRef]bool{ref("idle"): true, ref("absent"): true},
	}
	idle := model.App{Project: "acme", Environment: "main", Name: "idle", Containers: []model.Container{
		{Name: "web", Image: "example.test/web:1", Replicas: 2},
		{Name: "worker", Image: "example.test/worker:1", Replicas: 1},
	}}
	live := model.App{Project: "acme", Environment: "main", Name: "live", Containers: []model.Container{
		{Name: "web", Image: "example.test/web:1", Replicas: 2},
	}}
	if err := errors.Join(
		f.Deploy(ctx, idle, func(orchestrator.Progress) {}),
		f.Deploy(ctx, live, func(orchestrator.Progress) {}),
	); err != nil {
		t.Fatal(err)
	}
	var w bytes.Buffer
	if err := f.Logs(ctx, ref("absent"), orchestrator.LogOptions{}, &w); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("Logs of absent app listed in NoReplicas: %v, want ErrNoApp", err)
	}
	if err := f.Logs(ctx, ref("idle"), orchestrator.LogOptions{}, &w); !errors.Is(err, orchestrator.ErrNoReplicas) {
		t.Errorf("Logs of idle app with Logged set: %v, want ErrNoReplicas", err)
	}
	if err := f.ContainerLogs(ctx, "acme/main/idle/web-1/web", orchestrator.LogOptions{}, &w); !errors.Is(err, orchestrator.ErrNoContainer) {
		t.Errorf("ContainerLogs of idle app: %v, want ErrNoContainer", err)
	}
	apps, err := f.Apps(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range apps {
		switch s.Name {
		case "idle":
			if s.Want != 3 || s.Ready != 0 {
				t.Errorf("idle state = %+v, want Want=3 Ready=0", s)
			}
		case "live":
			if s.Want != 2 || s.Ready != 2 {
				t.Errorf("live state = %+v, want Want=2 Ready=2", s)
			}
		}
	}
	running, err := f.Running(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(running) != 2 || slices.ContainsFunc(running, func(r model.Running) bool { return r.App == "idle" }) {
		t.Errorf("Running = %+v, want only live's 2 replicas", running)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 25 {
				var buf bytes.Buffer
				if err := f.Logs(ctx, ref("idle"), orchestrator.LogOptions{}, &buf); !errors.Is(err, orchestrator.ErrNoReplicas) {
					t.Errorf("concurrent Logs(idle) = %v, want ErrNoReplicas", err)
				}
				if err := f.ContainerLogs(ctx, "acme/main/idle/web-1/web", orchestrator.LogOptions{}, &buf); !errors.Is(err, orchestrator.ErrNoContainer) {
					t.Errorf("concurrent ContainerLogs(idle) = %v, want ErrNoContainer", err)
				}
				if _, err := f.Apps(ctx); err != nil {
					t.Errorf("concurrent Apps = %v", err)
				}
				if _, err := f.Running(ctx); err != nil {
					t.Errorf("concurrent Running = %v", err)
				}
			}
		})
	}
	wg.Wait()
}

func TestFakeRemovePreservesAppRecreatedDuringTellAndCollidingNamedEntry(t *testing.T) {
	ctx := context.Background()
	silent := func(orchestrator.Progress) {}

	t.Run("same AppRef recreated during tell stays deployed", func(t *testing.T) {
		f := &orchestratortest.Fake{}
		v1 := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1}}}
		v2 := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "example.test/web:2", Replicas: 1}}}
		if err := f.Deploy(ctx, v1, silent); err != nil {
			t.Fatal(err)
		}
		recreated := false
		if err := f.Remove(ctx, v1.Ref(), func(p orchestrator.Progress) {
			if !recreated && p.Item == "web" {
				recreated = true
				if err := f.Remove(ctx, v1.Ref(), silent); err != nil {
					t.Errorf("inner Remove: %v", err)
				}
				if err := f.Deploy(ctx, v2, silent); err != nil {
					t.Errorf("inner Deploy v2: %v", err)
				}
			}
		}); err != nil {
			t.Fatalf("outer Remove: %v", err)
		}
		apps, err := f.Apps(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(apps) != 1 || !slices.Equal(apps[0].Images, []string{"example.test/web:2"}) {
			t.Fatalf("Apps = %+v, want recreated v2 kept", apps)
		}
	})

	t.Run("colliding app deployed during tell keeps named entry", func(t *testing.T) {
		f := &orchestratortest.Fake{}
		app1 := model.App{Project: "acme-eu", Environment: "prod", Name: "web", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1}}}
		app2 := model.App{Project: "acme", Environment: "eu-prod", Name: "web", Containers: []model.Container{{Name: "web", Image: "example.test/web:2", Replicas: 1}}}
		app3 := model.App{Project: "acme", Environment: "eu", Name: "prod-web", Containers: []model.Container{{Name: "web", Image: "example.test/web:3", Replicas: 1}}}
		if err := f.Deploy(ctx, app1, silent); err != nil {
			t.Fatal(err)
		}
		swapped := false
		if err := f.Remove(ctx, app1.Ref(), func(p orchestrator.Progress) {
			if !swapped && p.Item == "web" {
				swapped = true
				if err := f.Remove(ctx, app1.Ref(), silent); err != nil {
					t.Errorf("inner Remove: %v", err)
				}
				if err := f.Deploy(ctx, app2, silent); err != nil {
					t.Errorf("inner Deploy app2: %v", err)
				}
			}
		}); err != nil {
			t.Fatalf("outer Remove: %v", err)
		}
		want := orchestrator.AppTaken(app2.Ref(), app3.Ref()).Error()
		if err := f.CheckOnCluster(ctx, app3); err == nil || err.Error() != want {
			t.Fatalf("CheckOnCluster(app3) = %v, want %q", err, want)
		}
	})

	t.Run("deploy refused after Applying does not leak new claims", func(t *testing.T) {
		f := &orchestratortest.Fake{}
		shop := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "db", Image: "example.test/db:1", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}}}}
		if err := f.Deploy(ctx, shop, silent); err != nil {
			t.Fatal(err)
		}
		updated := model.App{
			Project: "acme", Environment: "main", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1, Volumes: []model.Volume{{Name: "cache", Path: "/cache"}}}},
			Routes:     []model.Route{{Name: "site", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		blog := model.App{
			Project: "acme", Environment: "main", Name: "blog",
			Containers: []model.Container{{Name: "web", Image: "example.test/blog:1", Port: 80, Replicas: 1}},
			Routes:     []model.Route{{Name: "site", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		if err := f.Deploy(ctx, updated, func(p orchestrator.Progress) {
			if p.Step == orchestrator.Applying {
				if err := f.Deploy(ctx, blog, silent); err != nil {
					t.Errorf("concurrent Deploy(blog): %v", err)
				}
			}
		}); err == nil {
			t.Fatal("Deploy(updated) succeeded despite concurrent host conflict")
		}
		apps, err := f.Apps(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range apps {
			if a.Ref() == shop.Ref() {
				if !slices.Equal(a.Volumes, []string{"data"}) {
					t.Fatalf("shop Volumes = %v, want [data] alone", a.Volumes)
				}
				return
			}
		}
		t.Fatalf("shop missing from Apps: %+v", apps)
	})

	t.Run("empty images omitted from Apps and concurrent cron-only lifecycle is race-free", func(t *testing.T) {
		f := &orchestratortest.Fake{}
		emptyImg := model.App{
			Project: "acme", Environment: "main", Name: "emptyimg",
			Containers: []model.Container{{Name: "web", Replicas: 1}},
			Cron:       []model.Cron{{Name: "job", Schedule: "0 3 * * *"}},
		}
		if err := f.Deploy(ctx, emptyImg, silent); err != nil {
			t.Fatalf("Deploy(emptyImg): %v", err)
		}
		apps, err := f.Apps(ctx)
		if err != nil || len(apps) != 1 || len(apps[0].Images) != 0 {
			t.Fatalf("Apps(emptyImg) = %+v, %v; want no images", apps, err)
		}

		var wg sync.WaitGroup
		for i := range 8 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				name := fmt.Sprintf("cron-%d", id)
				app := model.App{
					Project: "acme", Environment: "batch", Name: name,
					Cron: []model.Cron{{Name: "backup", Image: "alpine:3", Schedule: "0 2 * * *", Volumes: []model.Volume{{Name: "backups", Path: "/backups"}}}},
				}
				if err := f.Deploy(ctx, app, silent); err != nil {
					t.Errorf("Deploy(%s): %v", name, err)
					return
				}
				if _, err := f.Apps(ctx); err != nil {
					t.Errorf("Apps: %v", err)
				}
				if _, err := f.Environments(ctx); err != nil {
					t.Errorf("Environments: %v", err)
				}
				if err := f.Logs(ctx, app.Ref(), orchestrator.LogOptions{}, io.Discard); !errors.Is(err, orchestrator.ErrNoReplicas) {
					t.Errorf("Logs(%s) = %v, want ErrNoReplicas", name, err)
				}
				if err := f.Remove(ctx, app.Ref(), silent); err != nil {
					t.Errorf("Remove(%s): %v", name, err)
				}
			}(i)
		}
		wg.Wait()
		envs, err := f.Environments(ctx)
		if err != nil {
			t.Fatalf("Environments: %v", err)
		}
		if slices.Contains(envs, model.EnvironmentRef{Project: "acme", Name: "batch"}) {
			t.Errorf("batch environment remained after removing all cron-only apps: %v", envs)
		}
	})
}

func TestFakeExecReplicasOnExecAndFail(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	app := model.App{
		Project: "acme", Environment: "main", Name: "shop",
		Containers: []model.Container{
			{Name: "web", Image: "example.test/web:1", Replicas: 2},
		},
	}
	if err := f.Deploy(ctx, app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}

	var gotTarget orchestrator.ExecReplica
	var gotCmd []string
	var order []string
	f.ExecReplicas = map[model.AppRef][]orchestrator.ExecReplica{
		app.Ref(): {
			{Instance: "web-old", Container: "web", Running: true, Ready: true, Started: orchestratortest.Started},
			{Instance: "web-new", Container: "web", Running: true, Ready: true, Started: orchestratortest.Started.Add(time.Minute)},
		},
	}
	f.OnExec = func(_ context.Context, target orchestrator.ExecReplica, o orchestrator.ExecOptions) error {
		order = append(order, "exec")
		gotTarget = target
		gotCmd = o.Command
		_, _ = io.WriteString(o.Stdout, "ok")
		return nil
	}

	var out bytes.Buffer
	err := f.Exec(ctx, app.Ref(), orchestrator.ExecOptions{
		Command: []string{"echo", "ok"},
		Stdout:  &out,
		Ready: func() error {
			order = append(order, "ready")
			return nil
		},
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if gotTarget.Instance != "web-new" || !slices.Equal(gotCmd, []string{"echo", "ok"}) || out.String() != "ok" {
		t.Errorf("target=%+v cmd=%v out=%q", gotTarget, gotCmd, out.String())
	}
	if !slices.Equal(order, []string{"ready", "exec"}) {
		t.Errorf("order=%v, want [ready exec]", order)
	}

	f.ExecReplicas = nil
	f.NoReplicas = map[model.AppRef]bool{app.Ref(): true}
	var noRep *orchestrator.NoRunningReplicasError
	if err := f.Exec(ctx, app.Ref(), orchestrator.ExecOptions{Command: []string{"true"}}); !errors.As(err, &noRep) || !errors.Is(err, orchestrator.ErrNoReplicas) {
		t.Errorf("NoReplicas Exec: %v, want NoRunningReplicasError", err)
	}

	wantFail := errors.New("injected exec failure")
	f.Fail("Exec", wantFail)
	if err := f.Exec(ctx, app.Ref(), orchestrator.ExecOptions{Command: []string{"true"}}); !errors.Is(err, wantFail) {
		t.Errorf("Fail(Exec): %v, want %v", err, wantFail)
	}
	f.Fail("Exec", nil)

	f.OnExec = func(ctx context.Context, _ orchestrator.ExecReplica, _ orchestrator.ExecOptions) error {
		_, err := f.Apps(ctx)
		return err
	}
	f.NoReplicas = nil
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = f.Exec(ctx, app.Ref(), orchestrator.ExecOptions{
				Command: []string{"true"},
				Ready: func() error {
					_, err := f.Apps(ctx)
					return err
				},
			})
		}()
		go func() {
			defer wg.Done()
			_ = f.Deploy(ctx, app, func(orchestrator.Progress) {})
		}()
	}
	wg.Wait()
}

func TestTheFakeSkipsRollbackOnLockLossAndReportsRollbackFailure(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	v1 := model.App{
		Project: "acme", Environment: "main", Name: "shop",
		Containers: []model.Container{{Name: "web-v1", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
		Routes:     []model.Route{{Name: "site", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web-v1"}}}},
	}
	if err := f.Deploy(ctx, v1, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy v1: %v", err)
	}
	v2 := model.App{
		Project: "acme", Environment: "main", Name: "shop",
		Containers: []model.Container{{Name: "web-v2", Image: "example.test/web:2", Port: 8080, Replicas: 1}},
		Routes:     []model.Route{{Name: "site", Host: "shop-v2.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web-v2"}}}},
	}

	lockCh := make(chan struct{})
	lockCtx, cancelLock := context.WithCancelCause(orchestrator.WithLock(ctx, lockCh))
	otherCause := errors.New("other")
	var lockSteps []orchestrator.Progress
	err := f.Deploy(lockCtx, v2, func(p orchestrator.Progress) {
		lockSteps = append(lockSteps, p)
		if p.Step == orchestrator.WaitingForReady && p.Item != "" && p.Outcome == orchestrator.Waiting {
			close(lockCh)
			cancelLock(otherCause)
		}
	})
	if !errors.Is(err, otherCause) {
		t.Fatalf("WithLock-closed Deploy returned %v, want %v", err, otherCause)
	}
	if slices.ContainsFunc(lockSteps, func(p orchestrator.Progress) bool { return p.Step == orchestrator.RollingBack }) {
		t.Errorf("WithLock-closed Deploy emitted RollingBack: %+v", lockSteps)
	}
	apps, err := f.Apps(ctx)
	if err != nil || len(apps) != 1 || !slices.Equal(apps[0].Containers, []string{"web-v1", "web-v2"}) {
		t.Fatalf("Apps after Phase 1 lock loss = %+v (%v), want both web-v1 and web-v2 staged", apps, err)
	}

	if err := f.Deploy(ctx, v1, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy v1 reset: %v", err)
	}
	rolloutErr := errors.New("rollout failed")
	f.FailRollout = map[model.AppRef]error{v1.Ref(): rolloutErr}
	itemCancelCtx, cancelItem := context.WithCancelCause(ctx)
	var itemSteps []orchestrator.Progress
	err = f.Deploy(itemCancelCtx, v2, func(p orchestrator.Progress) {
		itemSteps = append(itemSteps, p)
		if p.Step == orchestrator.WaitingForReady && p.Outcome == orchestrator.Failed {
			cancelItem(orchestrator.ErrLockLost)
		}
	})
	if !errors.Is(err, rolloutErr) {
		t.Fatalf("Deploy returned %v, want %v", err, rolloutErr)
	}
	if slices.ContainsFunc(itemSteps, func(p orchestrator.Progress) bool { return p.Step == orchestrator.RollingBack }) {
		t.Errorf("Deploy emitted RollingBack after ErrLockLost arrived during item failure: %+v", itemSteps)
	}

	f.FailRollout = nil
	if err := f.Deploy(ctx, v1, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy v1 reset: %v", err)
	}
	rollbackErr := errors.New("rollback failed")
	f.FailRollout = map[model.AppRef]error{v1.Ref(): rolloutErr}
	f.FailRollback = map[model.AppRef]error{v1.Ref(): rollbackErr}
	var rbSteps []orchestrator.Progress
	err = f.Deploy(ctx, v2, func(p orchestrator.Progress) { rbSteps = append(rbSteps, p) })
	if !errors.Is(err, rolloutErr) || !errors.Is(err, rollbackErr) {
		t.Fatalf("failed rollback Deploy returned %v, want both rolloutErr and rollbackErr", err)
	}
	rbStart := slices.Index(rbSteps, orchestrator.Progress{Step: orchestrator.RollingBack})
	rbFail := slices.Index(rbSteps, orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Failed})
	if rbStart < 0 || rbFail <= rbStart {
		t.Errorf("failed rollback progress = %+v, want RollingBack start followed by Failed", rbSteps)
	}
	apps, err = f.Apps(ctx)
	if err != nil || len(apps) != 1 || !slices.Contains(apps[0].Containers, "web-v2") {
		t.Errorf("Apps after FailRollback = %+v (%v), want staged web-v2 left in place", apps, err)
	}
}

func TestFakeFailPanicsForCapabilities(t *testing.T) {
	f := &orchestratortest.Fake{}
	defer func() {
		if recover() == nil {
			t.Fatal("Fail(\"Capabilities\", ...) did not panic")
		}
	}()
	f.Fail("Capabilities", errors.New("boom"))
}

func TestFakeReconcileMethodsTellWithoutLockAndRespectContextCancellation(t *testing.T) {
	ctx := context.Background()
	pubNodes := []model.Node{{Name: "cp", ControlPlane: true, PublicAddress: netip.MustParseAddr("192.0.2.10")}}

	t.Run("ReconcileACME lock-free tell and cancel mid-wait leaves state unchanged", func(t *testing.T) {
		f := &orchestratortest.Fake{}
		before, err := f.ClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		cause := errors.New("acme stopped")
		cctx, cancel := context.WithCancelCause(ctx)
		var events []orchestrator.Progress
		err = f.ReconcileACME(cctx, model.ACMEConfig{Email: "ops@example.test"}, pubNodes, func(p orchestrator.Progress) {
			events = append(events, p)
			if _, serr := f.ClusterState(ctx); serr != nil {
				t.Errorf("ClusterState inside tell: %v", serr)
			}
			if p.Step == orchestrator.WaitingForReady && p.Item != "" && p.Outcome == orchestrator.Waiting {
				cancel(cause)
			}
		})
		if !errors.Is(err, cause) {
			t.Fatalf("ReconcileACME = %v, want %v", err, cause)
		}
		if !slices.ContainsFunc(events, func(p orchestrator.Progress) bool { return p.Item != "" && p.Outcome == orchestrator.Failed }) {
			t.Errorf("events = %+v, want Failed outcome for waited item", events)
		}
		after, err := f.ClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(after, before) {
			t.Errorf("canceled ReconcileACME changed state from %+v to %+v", before, after)
		}
	})

	t.Run("ReconcileFeatures lock-free tell, cancel mid-wait, and capability gate", func(t *testing.T) {
		f := &orchestratortest.Fake{}
		cause := errors.New("features stopped")
		cctx, cancel := context.WithCancelCause(ctx)
		var events []orchestrator.Progress
		err := f.ReconcileFeatures(cctx, model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: "v0.9.0"}, func(p orchestrator.Progress) {
			events = append(events, p)
			if _, serr := f.ClusterState(ctx); serr != nil {
				t.Errorf("ClusterState inside tell: %v", serr)
			}
			if p.Step == orchestrator.WaitingForReady && p.Item != "" && p.Outcome == orchestrator.Waiting {
				cancel(cause)
			}
		})
		if !errors.Is(err, cause) {
			t.Fatalf("ReconcileFeatures = %v, want %v", err, cause)
		}
		if !slices.ContainsFunc(events, func(p orchestrator.Progress) bool { return p.Item != "" && p.Outcome == orchestrator.Failed }) {
			t.Errorf("events = %+v, want Failed outcome for waited item", events)
		}
		st, err := f.ClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if st.Features.MetricsServer {
			t.Error("canceled ReconcileFeatures(enable) left MetricsServer=true")
		}

		noMetrics := &orchestratortest.Fake{
			Supported: &orchestrator.Capabilities{
				MetricsServer:    false,
				StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
			},
		}
		if err := noMetrics.ReconcileFeatures(ctx, model.ClusterFeatures{MetricsServer: true}, func(orchestrator.Progress) {}); err == nil {
			t.Error("ReconcileFeatures enabled metrics_server when capability is false")
		}
	})

	simpleSpec := func(name string) model.StorageProviderSpec {
		return model.StorageProviderSpec{
			Name: name,
			ProviderOptions: []model.StorageOptionSpec{
				{Name: "endpoint", Kind: model.StorageOptionURL},
				{Name: "ca", Kind: model.StorageOptionPEM, RequiresOption: "endpoint"},
			},
			BackendOptions: []model.StorageOptionSpec{
				{Name: "fs", Kind: model.StorageOptionEnum, Default: "ext4", Allowed: []string{"ext4", "xfs"}},
			},
			Credentials: []model.StorageCredentialSpec{
				{Name: "token", DefaultSecretKey: "API_TOKEN", Required: false},
			},
			Volume: model.VolumeCapabilities{
				Movable: true,
				Resize:  model.ResizeOnline,
				Bounds:  model.VolumeSizeBounds{DefaultSize: "10Gi", UnitRule: model.SizeUnitAny},
			},
		}
	}
	localSpec := model.StorageProviderSpec{
		Name:    "local",
		BuiltIn: true,
		Volume: model.VolumeCapabilities{
			Resize: model.ResizeNone,
			Bounds: model.VolumeSizeBounds{DefaultSize: "1Gi", UnitRule: model.SizeUnitAny},
		},
	}

	t.Run("ReconcileStorage manages providers, refuses in-use removal, and keeps tell lock-free", func(t *testing.T) {
		f := &orchestratortest.Fake{
			Supported: &orchestrator.Capabilities{
				MetricsServer:    true,
				StorageProviders: []model.StorageProviderSpec{localSpec, simpleSpec("block")},
			},
		}
		creds := map[string]string{"token": "secret-token"}
		wantHash := model.StorageSecretHash(creds)
		want := model.StorageConfig{
			Default: "block",
			Providers: []model.StorageProvider{
				{
					Name:        "block",
					Options:     map[string]string{"endpoint": "https://storage.example.test/v1"},
					SecretHash:  wantHash,
					Credentials: creds,
					Backends: []model.StorageBackend{
						{Name: "block", Options: map[string]string{"fs": "ext4"}},
					},
				},
			},
		}
		if err := f.ReconcileStorage(ctx, want, func(p orchestrator.Progress) {
			if _, serr := f.ClusterState(ctx); serr != nil {
				t.Errorf("ClusterState inside tell: %v", serr)
			}
		}); err != nil {
			t.Fatalf("ReconcileStorage(install): %v", err)
		}
		st, err := f.ClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(st.Storage) != 2 || st.Storage[0].Name != "block" || !st.Storage[0].Ready || st.Storage[0].SecretHash != wantHash || st.Storage[1].Name != "local" {
			t.Fatalf("ClusterState().Storage = %+v, want sorted [block, local]", st.Storage)
		}

		f.StorageInUse = map[string][]string{"block": {"acme/main/shop/uploads"}}
		if err := f.ReconcileStorage(ctx, model.StorageConfig{Default: "local"}, func(orchestrator.Progress) {}); err == nil || !strings.Contains(err.Error(), "acme/main/shop/uploads") {
			t.Errorf("ReconcileStorage(remove in-use) = %v, want error naming blocking volume", err)
		}

		f.StorageInUse = nil
		if err := f.ReconcileStorage(ctx, model.StorageConfig{Default: "local"}, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("ReconcileStorage(remove clear): %v", err)
		}
		st, err = f.ClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(st.Storage) != 1 || st.Storage[0].Name != "local" {
			t.Fatalf("ClusterState().Storage after removal = %+v, want [local]", st.Storage)
		}
	})

	t.Run("ReconcileStorage linearizability, deterministic in-use error, cancel before Removing, and Supported consistency", func(t *testing.T) {
		for range 20 {
			f := &orchestratortest.Fake{
				Supported: &orchestrator.Capabilities{
					MetricsServer:    true,
					StorageProviders: []model.StorageProviderSpec{localSpec, simpleSpec("a"), simpleSpec("b")},
				},
			}
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				_ = f.ReconcileStorage(ctx, model.StorageConfig{
					Providers: []model.StorageProvider{{Name: "a", Backends: []model.StorageBackend{{Name: "a"}}}},
				}, nil)
			}()
			go func() {
				defer wg.Done()
				_ = f.ReconcileStorage(ctx, model.StorageConfig{
					Providers: []model.StorageProvider{{Name: "b", Backends: []model.StorageBackend{{Name: "b"}}}},
				}, nil)
			}()
			wg.Wait()
			st, err := f.ClusterState(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, s := range st.Storage {
				names = append(names, s.Name)
			}
			if !slices.Equal(names, []string{"a", "local"}) && !slices.Equal(names, []string{"b", "local"}) {
				t.Fatalf("non-linearizable storage state: %v", names)
			}
		}

		for range 20 {
			f := &orchestratortest.Fake{
				Supported: &orchestrator.Capabilities{
					MetricsServer:    true,
					StorageProviders: []model.StorageProviderSpec{localSpec, simpleSpec("a"), simpleSpec("b")},
				},
			}
			if err := f.ReconcileStorage(ctx, model.StorageConfig{
				Providers: []model.StorageProvider{{Name: "a", Backends: []model.StorageBackend{{Name: "a"}}}},
			}, nil); err != nil {
				t.Fatal(err)
			}
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				_ = f.ReconcileStorage(ctx, model.StorageConfig{
					Providers: []model.StorageProvider{
						{Name: "a", Backends: []model.StorageBackend{{Name: "a"}}},
						{Name: "b", Backends: []model.StorageBackend{{Name: "b"}}},
					},
				}, nil)
			}()
			go func() {
				defer wg.Done()
				_ = f.ReconcileStorage(ctx, model.StorageConfig{Default: "local"}, nil)
			}()
			wg.Wait()
			st, err := f.ClusterState(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, s := range st.Storage {
				names = append(names, s.Name)
			}
			if !slices.Equal(names, []string{"a", "b", "local"}) && !slices.Equal(names, []string{"local"}) {
				t.Fatalf("non-linearizable clear-vs-add storage state: %v", names)
			}
		}

		f := &orchestratortest.Fake{
			Supported: &orchestrator.Capabilities{
				MetricsServer:    true,
				StorageProviders: []model.StorageProviderSpec{localSpec, simpleSpec("alpha"), simpleSpec("beta")},
			},
		}
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Providers: []model.StorageProvider{
				{Name: "alpha", Backends: []model.StorageBackend{{Name: "alpha"}}},
				{Name: "beta", Backends: []model.StorageBackend{{Name: "beta"}}},
			},
		}, nil); err != nil {
			t.Fatal(err)
		}
		f.StorageInUse = map[string][]string{
			"alpha": {"acme/main/app/v1"},
			"beta":  {"acme/main/app/v2"},
		}
		for range 20 {
			err := f.ReconcileStorage(ctx, model.StorageConfig{Default: "local"}, nil)
			if err == nil || !strings.Contains(err.Error(), `"alpha"`) {
				t.Fatalf("expected deterministic alpha-first in-use error, got %v", err)
			}
		}

		f.StorageInUse = nil
		cause := errors.New("stop during apply done")
		cctx, cancel := context.WithCancelCause(ctx)
		var events []orchestrator.Progress
		err := f.ReconcileStorage(cctx, model.StorageConfig{
			Providers: []model.StorageProvider{{Name: "beta", Backends: []model.StorageBackend{{Name: "beta"}}}},
		}, func(p orchestrator.Progress) {
			events = append(events, p)
			if p.Step == orchestrator.WaitingForReady && p.Outcome == orchestrator.Done {
				cancel(cause)
			}
		})
		if !errors.Is(err, cause) {
			t.Fatalf("ReconcileStorage = %v, want %v", err, cause)
		}
		if slices.ContainsFunc(events, func(p orchestrator.Progress) bool { return p.Step == orchestrator.Removing }) {
			t.Errorf("emitted Removing after cancellation during WaitingForReady Done: %+v", events)
		}

		noLocal := &orchestratortest.Fake{Supported: &orchestrator.Capabilities{MetricsServer: false}}
		st, err := noLocal.ClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(st.Storage) != 0 {
			t.Errorf("ClusterState with Supported omitting local = %+v, want empty", st.Storage)
		}
		if err := noLocal.ReconcileStorage(ctx, model.StorageConfig{Default: "local"}, nil); err == nil {
			t.Error("ReconcileStorage accepted Default=local when Supported omits local")
		}
		if err := noLocal.ReconcileFeatures(ctx, model.ClusterFeatures{MetricsServer: false}, nil); err != nil {
			t.Errorf("ReconcileFeatures(false) without capability: %v", err)
		}
	})

	t.Run("1:N multi-backend removal, multi-secret hash rotation, OptionOverrides, and ResizeOffline", func(t *testing.T) {
		cloudSpec := model.StorageProviderSpec{
			Name:      "cloud",
			Versioned: true,
			ProviderOptions: []model.StorageOptionSpec{
				{Name: "region", Kind: model.StorageOptionString, Required: true},
				{Name: "endpoint", Kind: model.StorageOptionURL},
				{Name: "ca", Kind: model.StorageOptionPEM, RequiresOption: "endpoint"},
			},
			BackendOptions: []model.StorageOptionSpec{
				{Name: "tier", Kind: model.StorageOptionEnum, Default: "nvme", Allowed: []string{"nvme", "hdd"}},
				{Name: "fs", Kind: model.StorageOptionEnum, Default: "ext4", Allowed: []string{"ext4", "xfs"}},
			},
			Credentials: []model.StorageCredentialSpec{
				{Name: "access_key", DefaultSecretKey: "CLOUD_ACCESS_KEY", Required: true},
				{Name: "secret_key", DefaultSecretKey: "CLOUD_SECRET_KEY", Required: true},
			},
			Volume: model.VolumeCapabilities{
				Movable: true,
				Resize:  model.ResizeOffline,
				Bounds: model.VolumeSizeBounds{
					DefaultSize: "10G",
					MinUnits:    10,
					MaxUnits:    10000,
					UnitRule:    model.SizeUnitGB,
				},
				OptionOverrides: []model.VolumeOptionOverride{
					{
						Option: "tier",
						Value:  "hdd",
						Bounds: model.VolumeSizeBounds{
							DefaultSize: "40G",
							MinUnits:    40,
							MaxUnits:    40000,
							UnitRule:    model.SizeUnitGB,
						},
					},
				},
			},
		}
		f := &orchestratortest.Fake{
			Supported: &orchestrator.Capabilities{
				MetricsServer:    true,
				StorageProviders: []model.StorageProviderSpec{localSpec, cloudSpec},
			},
		}
		credsV1 := map[string]string{"access_key": "ak-1", "secret_key": "sk-1"}
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Default: "fast",
			Providers: []model.StorageProvider{
				{
					Name:        "cloud",
					Version:     "v1.2.0",
					Options:     map[string]string{"region": "eu-1"},
					Credentials: credsV1,
					Backends: []model.StorageBackend{
						{Name: "fast", Options: map[string]string{"tier": "nvme", "fs": "ext4"}},
						{Name: "bulk", Options: map[string]string{"tier": "hdd", "fs": "xfs"}},
					},
				},
			},
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("ReconcileStorage(cloud 2 backends): %v", err)
		}

		st, err := f.ClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		cloudIdx := slices.IndexFunc(st.Storage, func(s model.StorageProviderState) bool { return s.Name == "cloud" })
		if cloudIdx < 0 || st.Storage[cloudIdx].SecretHash != model.StorageSecretHash(credsV1) || len(st.Storage[cloudIdx].Backends) != 2 {
			t.Fatalf("ClusterState.Storage = %+v, want cloud with 2 backends and v1 secret hash", st.Storage)
		}

		mkApp := func(name, storage, size string, strategy model.DeployStrategy) model.App {
			var sizeBytes int64
			if size != "" {
				sizeBytes, _ = model.ParseVolumeSize(size)
			}
			app := model.App{
				Project: "acme", Environment: "main", Name: name,
				Containers: []model.Container{{
					Name: "web", Image: "example.test/web:1", Replicas: 1, Strategy: strategy,
					Volumes: []model.Volume{{Name: "data", Path: "/data"}},
				}},
			}
			if storage != "" || size != "" {
				app.VolumeSpecs = []model.VolumeSpec{{Name: "data", Storage: storage, SizeRaw: size, SizeBytes: sizeBytes}}
			}
			return app
		}

		if err := f.CheckOnCluster(ctx, mkApp("bulk-small", "bulk", "20G", model.StrategyDefault)); err == nil {
			t.Error("CheckOnCluster accepted 20G on hdd backend with 40G minimum")
		}
		if err := f.CheckOnCluster(ctx, mkApp("fast-rolling", "fast", "10G", model.StrategyRolling)); err == nil {
			t.Error("CheckOnCluster accepted StrategyRolling on movable backend")
		}

		if err := f.Deploy(ctx, mkApp("fast-app", "fast", "10G", model.StrategyDefault), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy(fast 10G): %v", err)
		}
		if err := f.Deploy(ctx, mkApp("bulk-app", "bulk", "", model.StrategyDefault), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy(bulk default size): %v", err)
		}
		if err := f.CheckOnCluster(ctx, mkApp("fast-app", "bulk", "40G", model.StrategyDefault)); err == nil || !strings.Contains(err.Error(), "volumes.data.storage: fast") {
			t.Errorf("CheckOnCluster(fast -> sibling bulk) = %v, want immutability pin hint", err)
		}
		if err := f.Deploy(ctx, mkApp("fast-app", "fast", "20G", model.StrategyDefault), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy(ResizeOffline 10G -> 20G): %v", err)
		}
		if err := f.CheckOnCluster(ctx, mkApp("fast-app", "fast", "10G", model.StrategyDefault)); err == nil {
			t.Error("CheckOnCluster accepted ResizeOffline shrink 20G -> 10G")
		}

		credsV2 := map[string]string{"access_key": "ak-1", "secret_key": "sk-2"}
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Default: "fast",
			Providers: []model.StorageProvider{
				{
					Name:        "cloud",
					Version:     "v1.2.0",
					Options:     map[string]string{"region": "eu-1"},
					Credentials: credsV2,
					Backends: []model.StorageBackend{
						{Name: "fast", Options: map[string]string{"tier": "nvme", "fs": "ext4"}},
					},
				},
			},
		}, func(orchestrator.Progress) {}); err == nil || !strings.Contains(err.Error(), "acme/main/bulk-app/data") {
			t.Errorf("ReconcileStorage(remove in-use backend bulk) = %v, want per-backend in-use refusal", err)
		}

		if err := f.Remove(ctx, ref("bulk-app"), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove(bulk-app): %v", err)
		}
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Default: "fast",
			Providers: []model.StorageProvider{
				{
					Name:        "cloud",
					Version:     "v1.2.0",
					Options:     map[string]string{"region": "eu-1"},
					Credentials: credsV2,
					Backends: []model.StorageBackend{
						{Name: "fast", Options: map[string]string{"tier": "nvme", "fs": "ext4"}},
					},
				},
			},
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("ReconcileStorage(prune bulk + rotate creds): %v", err)
		}
		st, err = f.ClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		cloudIdx = slices.IndexFunc(st.Storage, func(s model.StorageProviderState) bool { return s.Name == "cloud" })
		if cloudIdx < 0 || st.Storage[cloudIdx].SecretHash != model.StorageSecretHash(credsV2) || len(st.Storage[cloudIdx].Backends) != 1 || st.Storage[cloudIdx].Backends[0].Name != "fast" {
			t.Fatalf("ClusterState after prune+rotate = %+v", st.Storage)
		}
		if !slices.Contains(st.Storage[cloudIdx].InUseBy, "acme/main/fast-app/data") || !slices.Contains(st.Storage[cloudIdx].Backends[0].InUseBy, "acme/main/fast-app/data") {
			t.Errorf("expected fast-app/data in provider and backend InUseBy: %+v", st.Storage[cloudIdx])
		}
	})

	t.Run("Deploy clones VolumeSpecs and ReconcileACME public IP boundaries", func(t *testing.T) {
		f := &orchestratortest.Fake{}
		specs := []model.VolumeSpec{{Name: "data", Storage: "local", SizeBytes: 1 << 30, SizeRaw: "1Gi"}}
		app := model.App{
			Project: "acme", Environment: "main", Name: "volapp",
			Containers:  []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}}},
			VolumeSpecs: specs,
		}
		if err := f.Deploy(ctx, app, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		specs[0].Storage = "mutated"
		apps, err := f.Apps(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(apps) != 1 || len(apps[0].VolumeSpecs) != 1 || apps[0].VolumeSpecs[0].Storage != "local" {
			t.Fatalf("Apps after caller mutation = %+v, want VolumeSpecs[0].Storage=local", apps)
		}
		app.VolumeSpecs = []model.VolumeSpec{{Name: "data", Storage: "local", SizeBytes: 1 << 30, SizeRaw: "1Gi"}}
		if err := f.CheckOnCluster(ctx, app); err != nil {
			t.Fatal(err)
		}

		for _, addr := range []string{"127.0.0.1", "10.0.0.1", "172.16.0.1", "192.168.1.1", "169.254.1.1", "100.64.0.0", "100.127.255.255", "2001:db8::1"} {
			told := false
			err := f.ReconcileACME(ctx, model.ACMEConfig{Email: "nope@example.test"}, []model.Node{{Name: "n", PublicAddress: netip.MustParseAddr(addr)}}, func(orchestrator.Progress) { told = true })
			if err != nil || told {
				t.Errorf("ReconcileACME with non-public IP %s = %v (told=%t), want no-op", addr, err, told)
			}
		}
		for _, addr := range []string{"100.63.255.255", "100.128.0.0", "192.0.2.10"} {
			told := false
			err := f.ReconcileACME(ctx, model.ACMEConfig{Email: "ok@example.test"}, []model.Node{{Name: "n", PublicAddress: netip.MustParseAddr(addr)}}, func(orchestrator.Progress) { told = true })
			if err != nil || !told {
				t.Errorf("ReconcileACME with public IP %s = %v (told=%t), want reconcile", addr, err, told)
			}
		}
	})
}

func TestOrchestratorTestIsProductFree(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	forbidden := []string{
		"k3s", "k8s", "kube", "kubectl", "kubernetes", "docker", "traefik", "cert-manager", "namespace",
		"hetzner", "hcloud", "digitalocean", "linode", "vultr", "scaleway",
		"csi", "storageclass", "persistentvolume", "volumeattachment", "statefulset", "daemonset", "local-path",
	}
	allowedNonStdlib := map[string]bool{
		"github.com/moostackhq/moostack/internal/model":        true,
		"github.com/moostackhq/moostack/internal/orchestrator": true,
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		f, err := parser.ParseFile(fset, name, src, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(p, ".") && !allowedNonStdlib[p] {
				t.Errorf("%s imports forbidden package %q", name, p)
			}
		}
		lower := strings.ToLower(string(src))
		for _, word := range forbidden {
			if strings.Contains(lower, word) {
				t.Errorf("%s mentions forbidden term %q", name, word)
			}
		}
	}
}

func TestFakeReconcileStorageConcurrencyInUseAndCancellation(t *testing.T) {
	ctx := context.Background()
	localSpec := model.StorageProviderSpec{
		Name:    "local",
		BuiltIn: true,
		Volume: model.VolumeCapabilities{
			Resize: model.ResizeNone,
			Bounds: model.VolumeSizeBounds{DefaultSize: "1Gi", UnitRule: model.SizeUnitAny},
		},
	}
	mkSpec := func(name string) model.StorageProviderSpec {
		return model.StorageProviderSpec{
			Name: name,
			ProviderOptions: []model.StorageOptionSpec{
				{Name: "endpoint", Kind: model.StorageOptionURL},
				{Name: "ca", Kind: model.StorageOptionPEM, RequiresOption: "endpoint"},
			},
			BackendOptions: []model.StorageOptionSpec{
				{Name: "fs", Kind: model.StorageOptionEnum, Default: "ext4", Allowed: []string{"ext4", "xfs"}},
				{Name: "iops", Kind: model.StorageOptionString},
				{Name: "profile_tag", Kind: model.StorageOptionString, RequiresOption: "iops"},
				{Name: "endpoint_tag", Kind: model.StorageOptionString, RequiresOption: "endpoint"},
			},
			Credentials: []model.StorageCredentialSpec{
				{Name: "token", DefaultSecretKey: "API_TOKEN"},
			},
			Volume: model.VolumeCapabilities{
				Movable: true,
				Resize:  model.ResizeOnline,
				Bounds:  model.VolumeSizeBounds{DefaultSize: "10Gi", MinUnits: 10, MaxUnits: 10000, UnitRule: model.SizeUnitGBOrGiB},
			},
		}
	}
	mkApp := func(name, backend string) model.App {
		return model.App{
			Project: "acme", Environment: "main", Name: name,
			Containers: []model.Container{{
				Name: "web", Image: "example.test/web:1", Replicas: 1,
				Volumes: []model.Volume{{Name: "data", Path: "/data"}},
			}},
			VolumeSpecs: []model.VolumeSpec{{Name: "data", Storage: backend, SizeRaw: "10Gi", SizeBytes: 10 << 30}},
		}
	}
	newFake := func() *orchestratortest.Fake {
		return &orchestratortest.Fake{
			Supported: &orchestrator.Capabilities{
				MetricsServer:    true,
				StorageProviders: []model.StorageProviderSpec{localSpec, mkSpec("a"), mkSpec("b")},
			},
		}
	}

	t.Run("concurrent apply does not wipe concurrently added in-use provider", func(t *testing.T) {
		f := newFake()
		injected := false
		var events []orchestrator.Progress
		err := f.ReconcileStorage(ctx, model.StorageConfig{
			Providers: []model.StorageProvider{{Name: "a", Backends: []model.StorageBackend{{Name: "a"}}}},
		}, func(p orchestrator.Progress) {
			events = append(events, p)
			if !injected && p.Step == orchestrator.WaitingForReady && p.Item == "a" && p.Outcome == orchestrator.Waiting {
				injected = true
				if err := f.ReconcileStorage(ctx, model.StorageConfig{
					Providers: []model.StorageProvider{{Name: "b", Backends: []model.StorageBackend{{Name: "b"}}}},
				}, nil); err != nil {
					t.Errorf("concurrent install b: %v", err)
				}
				if err := f.Deploy(ctx, mkApp("bapp", "b"), func(orchestrator.Progress) {}); err != nil {
					t.Errorf("concurrent deploy bapp: %v", err)
				}
			}
		})
		if err == nil || !strings.Contains(err.Error(), "acme/main/bapp/data") {
			t.Fatalf("ReconcileStorage(a) = %v, want in-use refusal naming bapp/data", err)
		}
		if !slices.ContainsFunc(events, func(p orchestrator.Progress) bool {
			return p.Step == orchestrator.WaitingForReady && p.Item == "a" && p.Outcome == orchestrator.Failed
		}) {
			t.Errorf("expected WaitingForReady Failed outcome for a: %+v", events)
		}
		st, err := f.ClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(st.Storage, func(s model.StorageProviderState) bool { return s.Name == "b" }) {
			t.Fatalf("in-use provider b was wiped: %+v", st.Storage)
		}
	})

	t.Run("concurrent remove-all does not wipe concurrently added in-use provider", func(t *testing.T) {
		f := newFake()
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Providers: []model.StorageProvider{{Name: "a", Backends: []model.StorageBackend{{Name: "a"}}}},
		}, nil); err != nil {
			t.Fatal(err)
		}
		injected := false
		err := f.ReconcileStorage(ctx, model.StorageConfig{Default: "local"}, func(p orchestrator.Progress) {
			if !injected && p.Step == orchestrator.Removing && p.Item == "a" && p.Outcome == orchestrator.Waiting {
				injected = true
				if err := f.ReconcileStorage(ctx, model.StorageConfig{
					Providers: []model.StorageProvider{
						{Name: "a", Backends: []model.StorageBackend{{Name: "a"}}},
						{Name: "b", Backends: []model.StorageBackend{{Name: "b"}}},
					},
				}, nil); err != nil {
					t.Errorf("concurrent install a+b: %v", err)
				}
				if err := f.Deploy(ctx, mkApp("bapp", "b"), func(orchestrator.Progress) {}); err != nil {
					t.Errorf("concurrent deploy bapp: %v", err)
				}
			}
		})
		if err == nil || !strings.Contains(err.Error(), "acme/main/bapp/data") {
			t.Fatalf("ReconcileStorage(local) = %v, want in-use refusal naming bapp/data", err)
		}
		st, err := f.ClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(st.Storage, func(s model.StorageProviderState) bool { return s.Name == "b" }) {
			t.Fatalf("in-use provider b was wiped: %+v", st.Storage)
		}
	})

	t.Run("concurrent swap a,b->a vs a,b->b is linearizable", func(t *testing.T) {
		for range 10 {
			f := newFake()
			if err := f.ReconcileStorage(ctx, model.StorageConfig{
				Providers: []model.StorageProvider{
					{Name: "a", Backends: []model.StorageBackend{{Name: "a"}}},
					{Name: "b", Backends: []model.StorageBackend{{Name: "b"}}},
				},
			}, nil); err != nil {
				t.Fatal(err)
			}
			applied := make(chan struct{})
			proceedRemove := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				_ = f.ReconcileStorage(ctx, model.StorageConfig{
					Providers: []model.StorageProvider{{Name: "a", Backends: []model.StorageBackend{{Name: "a"}}}},
				}, func(p orchestrator.Progress) {
					if p.Step == orchestrator.WaitingForReady && p.Outcome == orchestrator.Done {
						close(applied)
						<-proceedRemove
					}
				})
			}()
			go func() {
				defer wg.Done()
				<-applied
				_ = f.ReconcileStorage(ctx, model.StorageConfig{
					Providers: []model.StorageProvider{{Name: "b", Backends: []model.StorageBackend{{Name: "b"}}}},
				}, func(p orchestrator.Progress) {
					if p.Step == orchestrator.WaitingForReady && p.Outcome == orchestrator.Done {
						close(proceedRemove)
					}
				})
			}()
			wg.Wait()
			st, err := f.ClusterState(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, s := range st.Storage {
				names = append(names, s.Name)
			}
			if !slices.Equal(names, []string{"a", "local"}) && !slices.Equal(names, []string{"b", "local"}) {
				t.Fatalf("non-linearizable {a,b}->{a} vs {a,b}->{b}: left %v", names)
			}
		}
	})

	t.Run("Deploy vs ReconcileStorage remove and backend prune are linearizable", func(t *testing.T) {
		f := newFake()
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Providers: []model.StorageProvider{{
				Name: "a",
				Backends: []model.StorageBackend{
					{Name: "fast"},
					{Name: "bulk"},
				},
			}},
		}, nil); err != nil {
			t.Fatal(err)
		}

		var deployErr error
		injected := false
		pruneErr := f.ReconcileStorage(ctx, model.StorageConfig{
			Providers: []model.StorageProvider{{
				Name:     "a",
				Backends: []model.StorageBackend{{Name: "fast"}},
			}},
		}, func(p orchestrator.Progress) {
			if !injected && p.Step == orchestrator.WaitingForReady && p.Item == "a" && p.Outcome == orchestrator.Waiting {
				injected = true
				deployErr = f.Deploy(ctx, mkApp("bulkapp", "bulk"), func(orchestrator.Progress) {})
			}
		})
		if deployErr != nil {
			t.Fatalf("Deploy(bulk) failed: %v", deployErr)
		}
		if pruneErr == nil || !strings.Contains(pruneErr.Error(), "acme/main/bulkapp/data") {
			t.Fatalf("ReconcileStorage(prune bulk) = %v, want in-use refusal", pruneErr)
		}
		if err := f.Remove(ctx, ref("bulkapp"), func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}

		deployErr = nil
		injected = false
		removeErr := f.ReconcileStorage(ctx, model.StorageConfig{Default: "local"}, func(p orchestrator.Progress) {
			if !injected && p.Step == orchestrator.Removing && p.Item == "a" && p.Outcome == orchestrator.Waiting {
				injected = true
				deployErr = f.Deploy(ctx, mkApp("app1", "fast"), func(orchestrator.Progress) {})
			}
		})
		if deployErr != nil {
			t.Fatalf("Deploy(fast) failed: %v", deployErr)
		}
		if removeErr == nil || !strings.Contains(removeErr.Error(), "in use") {
			t.Fatalf("ReconcileStorage(remove a) after concurrent Deploy = %v, want in-use refusal", removeErr)
		}
		st, err := f.ClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(st.Storage, func(s model.StorageProviderState) bool { return s.Name == "a" }) {
			t.Fatalf("provider a removed while in use: %+v", st.Storage)
		}
	})

	t.Run("SetStorageState preserves and enforces InUseBy", func(t *testing.T) {
		f := newFake()
		f.SetStorageState(model.StorageProviderState{
			Name:    "a",
			Ready:   true,
			InUseBy: []string{"pv/provider-orphan"},
			Backends: []model.StorageBackendState{
				{Name: "fast", Ready: true, InUseBy: []string{"acme/main/shop/data"}},
				{Name: "bulk", Ready: true},
			},
		})
		st, err := f.ClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		idx := slices.IndexFunc(st.Storage, func(s model.StorageProviderState) bool { return s.Name == "a" })
		if idx < 0 {
			t.Fatalf("ClusterState missing provider a: %+v", st.Storage)
		}
		wantProvUse := []string{"acme/main/shop/data", "pv/provider-orphan"}
		if !slices.Equal(st.Storage[idx].InUseBy, wantProvUse) {
			t.Fatalf("provider InUseBy = %v, want %v", st.Storage[idx].InUseBy, wantProvUse)
		}
		fastIdx := slices.IndexFunc(st.Storage[idx].Backends, func(b model.StorageBackendState) bool { return b.Name == "fast" })
		if fastIdx < 0 || !slices.Equal(st.Storage[idx].Backends[fastIdx].InUseBy, []string{"acme/main/shop/data"}) {
			t.Fatalf("fast backend InUseBy = %+v", st.Storage[idx].Backends)
		}

		if err := f.ReconcileStorage(ctx, model.StorageConfig{Default: "local"}, nil); err == nil || !strings.Contains(err.Error(), "pv/provider-orphan") {
			t.Errorf("ReconcileStorage(remove a) = %v, want refusal citing seeded InUseBy", err)
		}
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Providers: []model.StorageProvider{{Name: "a", Backends: []model.StorageBackend{{Name: "bulk"}}}},
		}, nil); err == nil || !strings.Contains(err.Error(), "acme/main/shop/data") {
			t.Errorf("ReconcileStorage(drop fast) = %v, want refusal citing seeded backend InUseBy", err)
		}
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Providers: []model.StorageProvider{{Name: "a", Backends: []model.StorageBackend{{Name: "fast"}}}},
		}, nil); err != nil {
			t.Fatalf("ReconcileStorage(drop unused bulk, keep fast): %v", err)
		}
		st, err = f.ClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		idx = slices.IndexFunc(st.Storage, func(s model.StorageProviderState) bool { return s.Name == "a" })
		if idx < 0 || !slices.Equal(st.Storage[idx].InUseBy, wantProvUse) {
			t.Fatalf("in-place update lost seeded InUseBy: %+v", st.Storage)
		}
	})

	t.Run("backend RequiresOption accepts backend or provider option and SecretHash validates credentials", func(t *testing.T) {
		f := newFake()
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Providers: []model.StorageProvider{{
				Name:     "a",
				Backends: []model.StorageBackend{{Name: "a", Options: map[string]string{"profile_tag": "fast-io"}}},
			}},
		}, nil); err == nil {
			t.Error("accepted backend option profile_tag without required iops")
		}
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Providers: []model.StorageProvider{{
				Name:     "a",
				Backends: []model.StorageBackend{{Name: "a", Options: map[string]string{"iops": "3000", "profile_tag": "fast-io"}}},
			}},
		}, nil); err != nil {
			t.Errorf("rejected backend option profile_tag with backend option iops: %v", err)
		}
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Providers: []model.StorageProvider{{
				Name:     "a",
				Backends: []model.StorageBackend{{Name: "a", Options: map[string]string{"endpoint_tag": "custom"}}},
			}},
		}, nil); err == nil {
			t.Error("accepted backend option endpoint_tag without required provider option endpoint")
		}
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Providers: []model.StorageProvider{{
				Name:     "a",
				Options:  map[string]string{"endpoint": "https://api.example.test/v1"},
				Backends: []model.StorageBackend{{Name: "a", Options: map[string]string{"endpoint_tag": "custom"}}},
			}},
		}, nil); err != nil {
			t.Errorf("rejected backend option endpoint_tag satisfied by provider option endpoint: %v", err)
		}

		told := false
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Providers: []model.StorageProvider{{
				Name:        "a",
				SecretHash:  "deadbeef00000000",
				Credentials: map[string]string{"token": "real-secret"},
				Backends:    []model.StorageBackend{{Name: "a"}},
			}},
		}, func(orchestrator.Progress) { told = true }); err == nil || told {
			t.Errorf("mismatched SecretHash = %v (told=%t), want refusal without telling", err, told)
		}
		told = false
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Providers: []model.StorageProvider{{
				Name:       "a",
				SecretHash: "deadbeef00000000",
				Backends:   []model.StorageBackend{{Name: "a"}},
			}},
		}, func(orchestrator.Progress) { told = true }); err == nil || told {
			t.Errorf("non-empty SecretHash without credentials = %v (told=%t), want refusal without telling", err, told)
		}
		if err := f.ReconcileStorage(ctx, model.StorageConfig{
			Providers: []model.StorageProvider{{
				Name:        "a",
				Credentials: map[string]string{"token": "real-secret"},
				Backends:    []model.StorageBackend{{Name: "a"}},
			}},
		}, nil); err != nil {
			t.Fatalf("empty SecretHash with credentials failed: %v", err)
		}
		st, err := f.ClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		idx := slices.IndexFunc(st.Storage, func(s model.StorageProviderState) bool { return s.Name == "a" })
		wantHash := model.StorageSecretHash(map[string]string{"token": "real-secret"})
		if idx < 0 || st.Storage[idx].SecretHash != wantHash {
			t.Fatalf("derived SecretHash = %+v, want %q", st.Storage, wantHash)
		}
	})

	t.Run("cancellation at every ReconcileStorage phase emits Failed and mutates nothing", func(t *testing.T) {
		phases := []struct {
			name     string
			step     orchestrator.Step
			outcome  orchestrator.Outcome
			wantFail orchestrator.Step
		}{
			{name: "Applying", step: orchestrator.Applying, outcome: orchestrator.Waiting},
			{name: "WaitingForReady Waiting", step: orchestrator.WaitingForReady, outcome: orchestrator.Waiting, wantFail: orchestrator.WaitingForReady},
			{name: "WaitingForReady Done", step: orchestrator.WaitingForReady, outcome: orchestrator.Done},
			{name: "Removing Waiting", step: orchestrator.Removing, outcome: orchestrator.Waiting, wantFail: orchestrator.Removing},
		}
		for _, ph := range phases {
			t.Run(ph.name, func(t *testing.T) {
				f := newFake()
				if err := f.ReconcileStorage(ctx, model.StorageConfig{
					Providers: []model.StorageProvider{{Name: "a", Backends: []model.StorageBackend{{Name: "a"}}}},
				}, nil); err != nil {
					t.Fatal(err)
				}
				before, err := f.ClusterState(ctx)
				if err != nil {
					t.Fatal(err)
				}
				cause := errors.New("cancel at " + ph.name)
				cctx, cancel := context.WithCancelCause(ctx)
				var events []orchestrator.Progress
				canceled := false
				err = f.ReconcileStorage(cctx, model.StorageConfig{
					Providers: []model.StorageProvider{{Name: "b", Backends: []model.StorageBackend{{Name: "b"}}}},
				}, func(p orchestrator.Progress) {
					events = append(events, p)
					if !canceled && p.Step == ph.step && p.Outcome == ph.outcome && (ph.step == orchestrator.Applying || p.Item != "") {
						canceled = true
						cancel(cause)
					}
				})
				if !errors.Is(err, cause) {
					t.Fatalf("ReconcileStorage = %v, want %v", err, cause)
				}
				if ph.wantFail != 0 {
					if !slices.ContainsFunc(events, func(p orchestrator.Progress) bool {
						return p.Step == ph.wantFail && p.Item != "" && p.Outcome == orchestrator.Failed
					}) {
						t.Errorf("expected %v Failed event, got %+v", ph.wantFail, events)
					}
				}
				after, err := f.ClusterState(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(after.Storage, before.Storage) {
					t.Errorf("cancel at %s mutated storage:\n before=%+v\n  after=%+v", ph.name, before.Storage, after.Storage)
				}
			})
		}
	})

	t.Run("built-in, unversioned, unknown option/cred, and cross-provider backend collisions refused without telling", func(t *testing.T) {
		f := newFake()
		cases := map[string]model.StorageConfig{
			"built-in version":         {Providers: []model.StorageProvider{{Name: "local", Version: "v1.0.0"}}},
			"built-in options":         {Providers: []model.StorageProvider{{Name: "local", Options: map[string]string{"k": "v"}}}},
			"built-in credentials":     {Providers: []model.StorageProvider{{Name: "local", Credentials: map[string]string{"k": "v"}}}},
			"built-in foreign backend": {Providers: []model.StorageProvider{{Name: "local", Backends: []model.StorageBackend{{Name: "other"}}}}},
			"unversioned with version": {Providers: []model.StorageProvider{{Name: "a", Version: "v1.0.0", Backends: []model.StorageBackend{{Name: "a"}}}}},
			"unknown provider option":  {Providers: []model.StorageProvider{{Name: "a", Options: map[string]string{"bogus": "1"}, Backends: []model.StorageBackend{{Name: "a"}}}}},
			"unknown backend option":   {Providers: []model.StorageProvider{{Name: "a", Backends: []model.StorageBackend{{Name: "a", Options: map[string]string{"bogus": "1"}}}}}},
			"unknown credential":       {Providers: []model.StorageProvider{{Name: "a", Credentials: map[string]string{"bogus": "1"}, Backends: []model.StorageBackend{{Name: "a"}}}}},
			"cross-provider dup backend": {
				Providers: []model.StorageProvider{
					{Name: "a", Backends: []model.StorageBackend{{Name: "shared"}}},
					{Name: "b", Backends: []model.StorageBackend{{Name: "shared"}}},
				},
			},
		}
		for name, cfg := range cases {
			told := false
			err := f.ReconcileStorage(ctx, cfg, func(orchestrator.Progress) { told = true })
			if err == nil || told {
				t.Errorf("%s: ReconcileStorage = %v (told=%t), want refusal without telling", name, err, told)
			}
		}
	})
}

func TestFakeAddNodeValidatesAndStripsRegistryTLS(t *testing.T) {
	t.Parallel()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(cryptorand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafDER, err := x509.CreateCertificate(cryptorand.Reader, &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "node"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	validTLS := &model.RegistryTLS{
		CACert:     pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		ClientCert: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		ClientKey:  pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER}),
	}

	f := &orchestratortest.Fake{}
	told := false
	err = f.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "bad-node",
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		Interface:      "eth0",
		RegistryTLS:    &model.RegistryTLS{CACert: validTLS.CACert},
	}, func(orchestrator.Progress) { told = true })
	if err == nil || told {
		t.Fatalf("Fake.AddNode with incomplete RegistryTLS: err=%v told=%t, want refusal with no steps", err, told)
	}
	if err := f.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "good-node",
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		Interface:      "eth0",
		RegistryTLS:    validTLS,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Fake.AddNode with valid RegistryTLS: %v", err)
	}
	nodes, err := f.Nodes(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 || nodes[0].Name != "good-node" {
		t.Errorf("Nodes() = %+v, want single good-node", nodes)
	}
}

func TestFakeSetFeaturesStateAndParityValidation(t *testing.T) {
	t.Parallel()
	f := &orchestratortest.Fake{}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 20 {
				f.SetFeaturesState(model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: "v0.9.0"})
				_, _ = f.ClusterState(t.Context())
				f.SetFeaturesState(model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: ""})
			}
		})
	}
	wg.Wait()
	f.SetFeaturesState(model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: "v0.9.1"})
	st, err := f.ClusterState(t.Context())
	if err != nil || !st.Features.MetricsServer || st.Features.MetricsServerVersion != "v0.9.1" {
		t.Fatalf("ClusterState after SetFeaturesState = %+v, %v", st.Features, err)
	}
	for _, badImg := range []string{"", "ghcr.io/a b:1", "ghcr.io/a?x=1", "ghcr.io/a#f", "[a,b]", "{a:1}", "*alias", strings.Repeat("a", 513)} {
		if err := f.RunConsole(t.Context(), model.ConsoleSpec{Image: badImg}, nil, func(orchestrator.Progress) {}); err == nil {
			t.Errorf("Fake.RunConsole(%q) succeeded, want refusal", badImg)
		}
	}
	fWithProv := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			MetricsServer: true,
			StorageProviders: []model.StorageProviderSpec{
				{Name: "local", BuiltIn: true},
				{
					Name:      "cloud",
					Versioned: true,
					ProviderOptions: []model.StorageOptionSpec{
						{Name: "endpoint", Kind: model.StorageOptionURL},
						{Name: "ca", Kind: model.StorageOptionPEM, RequiresOption: "endpoint"},
					},
					BackendOptions: []model.StorageOptionSpec{
						{Name: "fs", Kind: model.StorageOptionEnum, Default: "ext4", Allowed: []string{"ext4", "xfs"}},
					},
					Credentials: []model.StorageCredentialSpec{
						{Name: "token", DefaultSecretKey: "API_TOKEN", Required: true},
					},
				},
			},
		},
	}
	for _, cfg := range []model.StorageConfig{
		{Default: "local", Providers: []model.StorageProvider{{Name: "cloud", Version: "", Credentials: map[string]string{"token": "tok"}, Backends: []model.StorageBackend{{Name: "cloud"}}}}},
		{Default: "local", Providers: []model.StorageProvider{{Name: "cloud", Version: "v2.25.0+bad", Credentials: map[string]string{"token": "tok"}, Backends: []model.StorageBackend{{Name: "cloud"}}}}},
		{Default: "local", Providers: []model.StorageProvider{{Name: "cloud", Version: "v2.25.0", Options: map[string]string{"endpoint": "http://127.0.0.1:8080"}, Credentials: map[string]string{"token": "tok"}, Backends: []model.StorageBackend{{Name: "cloud"}}}}},
		{Default: "local", Providers: []model.StorageProvider{{Name: "cloud", Version: "v2.25.0", Options: map[string]string{"endpoint": "https://:443"}, Credentials: map[string]string{"token": "tok"}, Backends: []model.StorageBackend{{Name: "cloud"}}}}},
		{Default: "local", Providers: []model.StorageProvider{{Name: "cloud", Version: "v2.25.0", Options: map[string]string{"endpoint": "https://api.example.test?a=1"}, Credentials: map[string]string{"token": "tok"}, Backends: []model.StorageBackend{{Name: "cloud"}}}}},
		{Default: "local", Providers: []model.StorageProvider{{Name: "cloud", Version: "v2.25.0", Options: map[string]string{"endpoint": "https://api.example.test#frag"}, Credentials: map[string]string{"token": "tok"}, Backends: []model.StorageBackend{{Name: "cloud"}}}}},
		{Default: "local", Providers: []model.StorageProvider{{Name: "cloud", Version: "v2.25.0", Options: map[string]string{"endpoint": "https://user:supersecret@api.example.test"}, Credentials: map[string]string{"token": "tok"}, Backends: []model.StorageBackend{{Name: "cloud"}}}}},
		{Default: "local", Providers: []model.StorageProvider{{Name: "cloud", Version: "v2.25.0", Options: map[string]string{"endpoint": "https://api.example.test", "ca": "not-a-pem"}, Credentials: map[string]string{"token": "tok"}, Backends: []model.StorageBackend{{Name: "cloud"}}}}},
	} {
		err := fWithProv.ReconcileStorage(t.Context(), cfg, func(orchestrator.Progress) {})
		if err == nil {
			t.Errorf("Fake.ReconcileStorage(%+v) succeeded, want refusal", cfg)
		} else if strings.Contains(err.Error(), "supersecret") {
			t.Errorf("Fake.ReconcileStorage leaked userinfo secret in error: %v", err)
		}
	}
}

func TestFakeAppMatchesAppsIsolatesSlicesAndReturnsErrNoApp(t *testing.T) {
	t.Parallel()
	f := &orchestratortest.Fake{
		NoReplicas: map[model.AppRef]bool{},
	}
	ctx := t.Context()
	appRef := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}
	if _, err := f.App(ctx, appRef); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Fatalf("App(empty fake) = %v, want ErrNoApp", err)
	}
	if _, err := f.App(ctx, model.AppRef{}); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Fatalf("App(zero ref) = %v, want ErrNoApp", err)
	}

	shop := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{
			{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}},
		},
		Cron: []model.Cron{
			{Name: "backup", Schedule: "0 3 * * *", Image: "example.test/backup:1", Command: []string{"run"}, Volumes: []model.Volume{{Name: "data", Path: "/data"}}},
		},
		Routes: []model.Route{
			{Name: "site", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
		VolumeSpecs: []model.VolumeSpec{
			{Name: "data", Storage: "local", SizeRaw: "1Gi", SizeBytes: 1 << 30},
		},
	}
	if err := f.Deploy(ctx, shop, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Deploy: %v", err)
	}

	got, err := f.App(ctx, appRef)
	if err != nil {
		t.Fatalf("App: %v", err)
	}
	apps, err := f.Apps(ctx)
	if err != nil || len(apps) != 1 {
		t.Fatalf("Apps = %+v, %v", apps, err)
	}
	if !reflect.DeepEqual(got, apps[0]) {
		t.Fatalf("App = %+v, want %+v", got, apps[0])
	}

	got.Containers[0] = "mutated"
	got.Cron[0] = "mutated"
	got.Volumes[0] = "mutated"
	got.VolumeSpecs[0].Storage = "mutated"
	got.Images[0] = "mutated"
	got.Hosts[0] = "mutated"
	again, err := f.App(ctx, appRef)
	if err != nil {
		t.Fatalf("App again: %v", err)
	}
	if !reflect.DeepEqual(again, apps[0]) {
		t.Fatalf("App aliased internal state: %+v, want %+v", again, apps[0])
	}

	f.NoReplicas[appRef] = true
	zeroReady, err := f.App(ctx, appRef)
	if err != nil || zeroReady.Ready != 0 || zeroReady.Want != 1 {
		t.Fatalf("App with NoReplicas = %+v, %v", zeroReady, err)
	}

	cause := errors.New("canceled")
	cctx, cancel := context.WithCancelCause(ctx)
	cancel(cause)
	if _, err := f.App(cctx, appRef); !errors.Is(err, cause) {
		t.Fatalf("App(canceled) = %v, want %v", err, cause)
	}

	if _, err := f.App(ctx, model.AppRef{Project: "acme", Environment: "staging", Name: "shop"}); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Fatalf("App(other env) = %v, want ErrNoApp", err)
	}

	if err := f.Remove(ctx, appRef, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if _, err := f.App(ctx, appRef); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Fatalf("App(after remove) = %v, want ErrNoApp", err)
	}
}
