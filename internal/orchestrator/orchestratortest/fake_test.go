package orchestratortest_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/netip"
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
	f.RunConsole(context.Background(), "example.test/console:1", nil, func(orchestrator.Progress) {})
	if after := state(t, f); after != before {
		t.Errorf("the contract left other apps or nodes than it found:\n from %s\n   to %s", before, after)
	}
}

func TestWithoutHostsTheContractSkipsWhatItTestsOfNodesAndPasses(t *testing.T) {
	orchestratortest.Contract(t, func(t *testing.T) orchestratortest.Cluster {
		return orchestratortest.Cluster{Orchestrator: &orchestratortest.Fake{}}
	})
}

func calls(ctx context.Context) map[string]func(f *orchestratortest.Fake) error {
	host := orchestratortest.Host{}
	web := []model.Container{{Name: "web", Image: "example.test/web:1"}}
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
		"Environment": func(f *orchestratortest.Fake) error {
			_, err := hasEnvironment(f, ctx, "acme", "old")
			return err
		},
		"RemoveEnvironment": func(f *orchestratortest.Fake) error {
			return removeEnvironmentOf(f, ctx, "acme", "old", func(orchestrator.Progress) {})
		},
		"Logs": func(f *orchestratortest.Fake) error {
			return f.Logs(ctx, ref("shop"), orchestrator.LogOptions{}, &bytes.Buffer{})
		},
		"ContainerLogs": func(f *orchestratortest.Fake) error {
			return f.ContainerLogs(ctx, "acme/main/shop/web-1/web", orchestrator.LogOptions{}, &bytes.Buffer{})
		},
		"Environments": func(f *orchestratortest.Fake) error { _, err := f.Environments(ctx); return err },
		"Apps":         func(f *orchestratortest.Fake) error { _, err := f.Apps(ctx); return err },
		"Running": func(f *orchestratortest.Fake) error { _, err := f.Running(ctx); return err },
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
			return f.RunConsole(ctx, "example.test/console:2", nil, func(orchestrator.Progress) {})
		},
		"ConsoleToken": func(f *orchestratortest.Fake) error { _, err := f.ConsoleToken(ctx); return err },
		"ServeConsoleAt": func(f *orchestratortest.Fake) error {
			return f.ServeConsoleAt(ctx, "console.example.test")
		},
		"ServeDefaultHostsUnder": func(f *orchestratortest.Fake) error {
			return f.ServeDefaultHostsUnder(ctx, "c1.example.test")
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
	shop := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Hosts: []string{"shop.example.test", "www.shop.example.test"}}}}
	old := model.App{Project: "acme", Environment: "old", Name: "shop", Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}
	if err := errors.Join(
		f.Deploy(ctx, shop, func(orchestrator.Progress) {}),
		f.Deploy(ctx, old, func(orchestrator.Progress) {}),
		f.Remove(ctx, old.Ref(), func(orchestrator.Progress) {}),
		f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: "node-1"}, func(orchestrator.Progress) {}),
		f.RunConsole(ctx, "example.test/console:1", nil, func(orchestrator.Progress) {}),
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
	main, err4 := hasEnvironment(f, ctx, "acme", "main")
	old, err5 := hasEnvironment(f, ctx, "acme", "old")
	if err := errors.Join(err1, err2, err3, err4, err5); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%+v %+v %+v %s, the environments main: %t, old: %t", apps, running, nodes, f.ConsoleHost(), main, old)
}

func TestAnyMethodOfTheFakeCanBeMadeToFail(t *testing.T) {
	calls := calls(context.Background())
	port := reflect.TypeFor[orchestrator.Orchestrator]()
	for i := range port.NumMethod() {
		if name := port.Method(i).Name; calls[name] == nil && name != "Can" {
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
		if name == "Check" {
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
	err := f.Deploy(ctx, model.App{Project: "acme", Environment: "main", Name: "new", Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}, func(p orchestrator.Progress) {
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
				deployed := model.App{Project: "acme", Environment: "main", Name: app, Domain: "c1.example.test", Containers: []model.Container{{Name: "web", Image: fmt.Sprintf("example.test/web:%d", i), Port: 80, Hosts: []string{app + ".example.test"}, DefaultHost: true}}}
				err := errors.Join(
					f.Deploy(ctx, deployed, func(orchestrator.Progress) {}),
					f.CheckOnCluster(ctx, deployed),
					f.Certificate(ctx, ref(app), []string{app + ".example.test"}, func(orchestrator.Progress) {}),
					f.Logs(ctx, ref(app), orchestrator.LogOptions{}, io.Discard),
					f.AddNode(ctx, orchestratortest.Host{}, model.Node{Name: node}, func(orchestrator.Progress) {}),
					f.RunConsole(ctx, "example.test/console:1", nil, func(orchestrator.Progress) {}),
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
				_, err2 := f.Running(ctx)
				_, err3 := f.Nodes(ctx)
				_, err4 := f.ConsoleToken(ctx)
				_, err5 := f.Environments(ctx)
				if err := errors.Join(err1, err2, err3, err5); err != nil {
					t.Error(err)
				}
				_ = err4
				f.Fail("Uninstall", errors.New("broken"))
			}
		})
		wg.Go(func() {
			side := model.App{Project: "acme", Environment: "side", Name: fmt.Sprintf("app-%d", w), Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}
			for range rounds {
				if err := f.Deploy(ctx, side, func(orchestrator.Progress) {}); err != nil {
					t.Error(err)
				}
				if _, err := hasEnvironment(f, ctx, "acme", "side"); err != nil {
					t.Error(err)
				}
				if err := f.Remove(ctx, side.Ref(), func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
					t.Error(err)
				}
				err := removeEnvironmentOf(f, ctx, "acme", "side", func(orchestrator.Progress) {})
				if err != nil && !errors.Is(err, orchestrator.ErrNoEnvironment) && !errors.Is(err, orchestrator.ErrEnvironmentChanged) {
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
	if err := removeEnvironmentOf(f, ctx, "acme", "side", func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoEnvironment) {
		t.Errorf("RemoveEnvironment of the environment every app was removed from: %v", err)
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
		if want := []string{a.Name + ".example.test", a.Name + "-web.c3.example.test"}; !slices.Equal(a.Hosts, want) {
			t.Errorf("app %d is served at %q, want %q", w, a.Hosts, want)
		}
	}
}

func TestAStepAndASlowWriterDontHoldTheFake(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	var during []int
	err := f.Deploy(ctx, model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web"}}}, func(p orchestrator.Progress) {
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
	if err := removed.Deploy(ctx, model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web"}}}, func(orchestrator.Progress) {}); err != nil {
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
		if err := f.Deploy(ctx, model.App{Project: "acme", Environment: "main", Name: app, Containers: []model.Container{{Name: "web", Replicas: 2}, {Name: "worker"}}}, func(orchestrator.Progress) {}); err != nil {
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
	if err := f.Deploy(ctx, model.App{Project: "acme", Environment: "main", Name: "idle", Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}, func(orchestrator.Progress) {}); err != nil {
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

func TestTheFakesAppHasEachImageOnceAndOneReplicaOfAContainerThatDoesntSay(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	app := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{
		{Name: "web", Image: "example.test/web:1", Port: 80, Hosts: []string{"shop.example.test", "www.shop.example.test"}},
		{Name: "admin", Image: "example.test/web:1", Port: 80, Hosts: []string{"admin.example.test"}, Replicas: 2},
		{Name: "worker", Image: "example.test/worker:1"},
	}}
	if err := f.Deploy(ctx, app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	app.Containers[0].Hosts[0] = "mutated.example.test"
	apps, err := f.Apps(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := model.AppState{
		Project: "acme", Environment: "main", Name: "shop", Ready: 4, Want: 4,
		Containers: []string{"admin", "web", "worker"},
		Images:     []string{"example.test/web:1", "example.test/worker:1"},
		Hosts:      []string{"shop.example.test", "www.shop.example.test", "admin.example.test"},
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
	if err := f.Deploy(ctx, model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Port: 80, Hosts: []string{"shop.example.test"}}, {Name: "worker"}}}, func(orchestrator.Progress) {}); err != nil {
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
	nameless := model.App{Project: "acme", Environment: "main", Containers: []model.Container{{Name: "web"}}}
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
	app := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}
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
	for seed := range uint64(200) {
		rng := rand.New(rand.NewPCG(seed, 2))
		f := &orchestratortest.Fake{}
		apps := map[string]map[string]container{}
		nodes := map[string]bool{}
		var history []string
		fail := func(format string, args ...any) {
			t.Helper()
			t.Fatalf("seed %d, after %s: %s", seed, strings.Join(history, ", "), fmt.Sprintf(format, args...))
		}
		for range 30 {
			app := fmt.Sprintf("app-%d", rng.IntN(3))
			node := fmt.Sprintf("node-%d", rng.IntN(3))
			switch rng.IntN(4) {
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
				history = append(history, fmt.Sprintf("deploy %s %v", app, want))
				if err := f.Deploy(ctx, deployed, func(orchestrator.Progress) {}); err != nil {
					fail("Deploy: %v", err)
				}
				apps[app] = want
			case 1:
				history = append(history, "remove "+app)
				_, had := apps[app]
				err := f.Remove(ctx, ref(app), func(orchestrator.Progress) {})
				if had && err != nil || !had && !errors.Is(err, orchestrator.ErrNoApp) {
					fail("Remove: %v, with the app there: %t", err, had)
				}
				delete(apps, app)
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
	if err := f.RunConsole(ctx, "example.test/console:1", nil, tell); err != nil {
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
		err := f.RunConsole(ctx, "example.test/console:1", nil, func(p orchestrator.Progress) {
			if p.State == at {
				cancel(cause)
			}
		})
		if _, terr := f.ConsoleToken(context.Background()); !errors.Is(err, cause) || terr == nil {
			t.Errorf("RunConsole whose context ends at the state %q: %v, want the cause; the console runs afterwards: %t", at, err, terr == nil)
		}
		if err := f.RunConsole(context.Background(), "example.test/console:1", nil, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel = context.WithCancelCause(context.Background())
		err = f.RunConsole(ctx, "example.test/console:2", nil, func(p orchestrator.Progress) {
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
		var hosts []string
		if host != "" {
			hosts = []string{"api.example.test", host}
		}
		return model.App{Project: "acme", Environment: "main", Name: name, Containers: []model.Container{
			{Name: "web", Image: "example.test/web:1", Port: 80, DefaultHost: true},
			{Name: "api", Image: "example.test/api:1", Port: 80, DefaultHost: true, Hosts: hosts},
		}}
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
	one := func(app, container string) model.App {
		return model.App{Project: "acme", Environment: "main", Name: app, Containers: []model.Container{{Name: container, Image: "example.test/web:1", Port: 80, DefaultHost: true}}}
	}
	var between error
	err := f.Deploy(ctx, one("shop-a", "b"), func(p orchestrator.Progress) {
		s := p.Step
		if s == orchestrator.Applying {
			between = f.Deploy(ctx, one("shop", "a-b"), func(orchestrator.Progress) {})
		}
	})
	if want := "containers: b: default_host: shop-a-b is the default host of acme/main/shop's a-b already; rename the app or the container"; between != nil || err == nil || err.Error() != want {
		t.Errorf("the deploy made during the first step: %v; the deploy that told the step: %v, want it refused for shop's label", between, err)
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
		first := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Hosts: []string{"a.example.test", "shared.example.test"}}}}
		second := model.App{Project: "acme", Environment: "prod", Name: "blog", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Hosts: []string{"shared.example.test"}}}}
		var between error
		err := f.Deploy(ctx, first, func(p orchestrator.Progress) {
			if p.Step == orchestrator.Applying {
				between = f.Deploy(ctx, second, func(orchestrator.Progress) {})
			}
		})
		want := "containers: web: hosts: shared.example.test is a host of acme/prod/blog already; give another host"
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
		asker := model.App{Project: "acme", Environment: "main", Name: "shop", Domain: "c1.example.test", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, DefaultHost: true}}}
		if err := f.Deploy(ctx, asker, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		taker := model.App{Project: "acme", Environment: "main", Name: "blog", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Hosts: []string{"free.example.test", "shop-web.c1.example.test"}}}}
		want := "containers: web: hosts: shop-web.c1.example.test is a host of acme/main/shop already; give another host"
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
	containers := []string{"b", "a-b", "web"}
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
				app := model.App{Project: "acme", Environment: "main", Name: name, Domain: cluster}
				var labels, hosts []string
				for _, container := range containers {
					c := model.Container{Name: container, Image: "example.test/web:1", Port: 80}
					switch rng.IntN(3) {
					case 0:
						h := names[rng.IntN(len(names))] + "-" + containers[rng.IntN(len(containers))] + "." + domains[1+rng.IntN(2)]
						c.Hosts = []string{h}
						hosts = append(hosts, h)
					case 1:
						c.DefaultHost = true
						labels = append(labels, name+"-"+container)
					}
					app.Containers = append(app.Containers, c)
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
				if got := slices.Sorted(slices.Values(a.Hosts)); !slices.Equal(got, want) {
					t.Fatalf("seed %d, step %d: under the domain %q %s is served at %q, the model has %q", seed, step, cluster, a.Name, got, want)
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
	containers := []string{"b", "c", "a-b", "b-c", "a-b-c"}
	refusals := map[bool]int{}
	for seed := range uint64(300) {
		rng := rand.New(rand.NewPCG(seed, 15))
		f := &orchestratortest.Fake{}
		asked, own, served, joined := map[string][]string{}, map[string][]string{}, map[string][]string{}, map[string][]string{}
		for step := range 25 {
			app := model.App{Project: "acme", Environment: "main", Name: names[rng.IntN(len(names))]}
			if rng.IntN(6) == 0 {
				_, had := asked[app.Name]
				if err := f.Remove(ctx, ref(app.Name), func(orchestrator.Progress) {}); had != (err == nil) {
					t.Fatalf("seed %d, step %d: Remove of %s: %v, with the app there: %t", seed, step, app.Name, err, had)
				}
				delete(asked, app.Name)
				delete(own, app.Name)
				delete(served, app.Name)
				delete(joined, app.Name)
				continue
			}
			if rng.IntN(3) > 0 {
				app.Domain = domain
			}
			labels, hosts, at, names := []string{}, []string{}, []string{}, []string{}
			for _, name := range containers {
				if rng.IntN(2) == 0 {
					continue
				}
				names = append(names, app.Name+"-"+name)
				c := model.Container{Name: name, Image: "example.test/web:1", Port: 80}
				switch rng.IntN(4) {
				case 0:
				case 1:
					for range 1 + rng.IntN(2) {
						h := names[rng.IntN(len(names))] + "-" + containers[rng.IntN(len(containers))] + "." + domain
						if slices.Contains(hosts, h) {
							continue
						}
						c.Hosts = append(c.Hosts, h)
						hosts = append(hosts, h)
						at = append(at, h)
					}
				default:
					c.DefaultHost = true
					labels = append(labels, app.Name+"-"+name)
					if app.Domain != "" {
						at = append(at, app.Name+"-"+name+"."+domain)
					}
				}
				app.Containers = append(app.Containers, c)
			}
			if len(app.Containers) == 0 {
				continue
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
				for _, name := range names {
					refused = refused || slices.Contains(joined[other], name)
				}
			}
			checked := f.CheckOnCluster(ctx, app)
			err := f.Deploy(ctx, app, func(orchestrator.Progress) {})
			if (checked != nil) != refused || (err != nil) != refused {
				t.Fatalf("seed %d, step %d: with %v asked for and the hosts %v, %s under the domain %q asking for %q with the hosts %q: CheckOnCluster %v, Deploy %v, want a refusal: %t", seed, step, asked, own, app.Name, app.Domain, labels, hosts, checked, err, refused)
			}
			refusals[refused]++
			if !refused {
				asked[app.Name], own[app.Name], served[app.Name], joined[app.Name] = labels, hosts, at, names
			}
			apps, err := f.Apps(ctx)
			if err != nil || len(apps) != len(served) {
				t.Fatalf("seed %d, step %d: Apps has %d apps, %v, the model %d", seed, step, len(apps), err, len(served))
			}
			for _, a := range apps {
				got, want := slices.Sorted(slices.Values(a.Hosts)), slices.Sorted(slices.Values(served[a.Name]))
				if !slices.Equal(got, want) {
					t.Fatalf("seed %d, step %d: %s is served at %q, the model has %q", seed, step, a.Name, got, want)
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
	app := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Replicas: 2}, {Name: "worker"}}}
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
	app := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Replicas: 2}, {Name: "worker"}}}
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
			{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Replicas: 2}, {Name: "worker"}}},
			{Project: "acme", Environment: "main", Name: "blog", Containers: []model.Container{{Name: "web"}}},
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
		{Project: "acme", Environment: "other", Name: "shop-web", Containers: []model.Container{{Name: "api"}}},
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
		environments := map[string]bool{}
		for step := range 30 {
			r := refs[rng.IntN(len(refs))]
			_, had := replicas[r]
			switch rng.IntN(4) {
			case 0:
				err := f.Remove(ctx, r, func(orchestrator.Progress) {})
				if had && err != nil || !had && !errors.Is(err, orchestrator.ErrNoApp) {
					t.Fatalf("seed %d, step %d: Remove of %s: %v, with the app there: %t", seed, step, r, err, had)
				}
				delete(replicas, r)
			case 1:
				holds := slices.ContainsFunc(slices.Collect(maps.Keys(replicas)), func(a model.AppRef) bool { return a.Environment == r.Environment })
				there, withItsApps := environments[r.Environment], rng.IntN(2) == 0
				read, err := f.Environment(ctx, r.Project, r.Environment)
				if there != (err == nil) || !there && !errors.Is(err, orchestrator.ErrNoEnvironment) {
					t.Fatalf("seed %d, step %d: Environment of %s: %v, with the environment there: %t", seed, step, r.Environment, err, there)
				}
				if !there {
					break
				}
				if !withItsApps {
					read.Apps = nil
				}
				err = f.RemoveEnvironment(ctx, read, func(orchestrator.Progress) {})
				if refused := holds && !withItsApps; refused != (err != nil) || errors.Is(err, orchestrator.ErrNoEnvironment) {
					t.Fatalf("seed %d, step %d: RemoveEnvironment of %s: %v, with apps in it: %t, read with them: %t", seed, step, r.Environment, err, holds, withItsApps)
				}
				if err == nil {
					delete(environments, r.Environment)
					maps.DeleteFunc(replicas, func(a model.AppRef, _ int) bool { return a.Environment == r.Environment })
				}
			default:
				n := 1 + rng.IntN(3)
				app := model.App{Project: r.Project, Environment: r.Environment, Name: r.Name, Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: n}}}
				if err := f.Deploy(ctx, app, func(orchestrator.Progress) {}); err != nil {
					t.Fatalf("seed %d, step %d: Deploy of %s: %v", seed, step, r, err)
				}
				replicas[r] = n
				environments[r.Environment] = true
			}
			apps, err := f.Apps(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, environment := range []string{"prod", "staging"} {
				if has, err := hasEnvironment(f, ctx, "acme", environment); err != nil || has != environments[environment] {
					t.Fatalf("seed %d, step %d: Environment of %s: %t, %v; the model has it: %t", seed, step, environment, has, err, environments[environment])
				}
			}
			gotEnvs, err := f.Environments(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var wantEnvs []model.EnvironmentRef
			for _, environment := range []string{"prod", "staging"} {
				if environments[environment] {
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

func TestADeployOfTheFakeIsRefusedForNamesThatJoinAsThoseOfWhatIsThereAndForNoOthers(t *testing.T) {
	ctx := context.Background()
	parts := []string{"a", "b", "a-b", "b-a", "a-a", "a-b-a"}
	refused := map[string]int{}
	for seed := range uint64(3000) {
		rng := rand.New(rand.NewPCG(seed, 18))
		pick := func() string { return parts[rng.IntN(len(parts))] }
		app := func() model.App {
			return model.App{Project: pick(), Environment: pick(), Name: pick(), Containers: []model.Container{{Name: pick(), Image: "example.test/web:1"}}}
		}
		there, second := app(), app()
		if rng.IntN(2) == 0 {
			second.Project, second.Environment = there.Project, there.Environment
		}
		switch x, y, z := pick(), pick(), pick(); rng.IntN(6) {
		case 0:
			there.Project, there.Environment, second.Project, second.Environment = x+"-"+y, z, x, y+"-"+z
		case 1:
			second.Project, second.Environment = there.Project, there.Environment
			there.Name, there.Containers[0].Name, second.Name, second.Containers[0].Name = x+"-"+y, z, x, y+"-"+z
		}
		f := &orchestratortest.Fake{}
		if err := f.Deploy(ctx, there, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("seed %d: Deploy of %+v onto nothing: %v", seed, there, err)
		}
		want, names := "", ""
		switch together := there.Project == second.Project && there.Environment == second.Environment; {
		case !together && there.Project+"-"+there.Environment == second.Project+"-"+second.Environment:
			want, names = "environment", there.Project+"'s environment "+there.Environment+", named as "+second.Project+"'s environment "+second.Environment+" is"
		case together && there.Name != second.Name && there.Name+"-"+there.Containers[0].Name == second.Name+"-"+second.Containers[0].Name:
			want, names = "container", second.Name+"-"+second.Containers[0].Name+" is "+there.Name+"'s"
		}
		checked := f.CheckOnCluster(ctx, second)
		err := f.Deploy(ctx, second, func(orchestrator.Progress) {})
		for call, err := range map[string]error{"CheckOnCluster": checked, "Deploy": err} {
			if (err != nil) != (want != "") || err != nil && !strings.Contains(err.Error(), names) {
				t.Fatalf("seed %d: %s of %s's %s beside %s's %s: %v, want a refusal for its %q that says %q", seed, call, second.Ref(), second.Containers[0].Name, there.Ref(), there.Containers[0].Name, err, want, names)
			}
		}
		apps, _ := f.Apps(ctx)
		if has := want == "" && there.Ref() != second.Ref(); len(apps) != map[bool]int{false: 1, true: 2}[has] {
			t.Fatalf("seed %d: after %s beside %s, refused for %q, the fake has the apps %+v", seed, second.Ref(), there.Ref(), want, apps)
		}
		refused[want]++
	}
	if refused["environment"] < 50 || refused["container"] < 50 || refused[""] < 500 {
		t.Errorf("the deploys refused, by what for, were %v: too few of one to say anything", refused)
	}
}

func TestTheFakeKeepsAnEnvironmentOnceItsLastAppIsRemovedAndItsNameForAnApp(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	in := func(project, environment string) model.App {
		return model.App{Project: project, Environment: environment, Name: "web", Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}
	}
	if err := f.Deploy(ctx, in("shop-eu", "prod"), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := f.Remove(ctx, in("shop-eu", "prod").Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	want := "the cluster has shop-eu's environment prod, named as shop's environment eu-prod is; name the project or the environment otherwise"
	if err := f.Deploy(ctx, in("shop", "eu-prod"), func(orchestrator.Progress) {}); err == nil || err.Error() != want {
		t.Errorf("Deploy to an environment named as one whose last app was removed: %v, want %q", err, want)
	}
	if err := f.Deploy(ctx, in("shop-eu", "prod"), func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy to the environment again: %v", err)
	}
	one := model.App{Project: "shop-eu", Environment: "prod", Name: "web-api", Containers: []model.Container{{Name: "v2", Image: "example.test/web:1"}}}
	if err := f.Deploy(ctx, one, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	other := model.App{Project: "shop-eu", Environment: "prod", Name: "web", Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}, {Name: "api-v2", Image: "example.test/web:1"}}}
	if err, want := f.Deploy(ctx, other, func(orchestrator.Progress) {}), "deployment/web-api-v2 is web-api's; name web's otherwise"; err == nil || err.Error() != want {
		t.Errorf("Deploy of a second container whose name joins as another app's: %v, want %q", err, want)
	}
	if got, _ := f.Running(ctx); len(got) != 2 {
		t.Errorf("after the refusal the fake runs %+v, want web's one container and web-api's", got)
	}
}

func TestARemovalOfTheFakesEnvironmentWhoseContextEndsAtItsStepKeepsItAndAnAppDeployedThereThenGoesWithIt(t *testing.T) {
	ctx := context.Background()
	web := model.App{Project: "acme", Environment: "old", Name: "web", Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}
	other := model.App{Project: "other", Environment: "old", Name: "web", Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}

	f := cluster(t)
	cut, cancel := context.WithCancelCause(ctx)
	err := removeEnvironmentOf(f, cut, "acme", "old", func(orchestrator.Progress) { cancel(errors.New("interrupted")) })
	if err == nil || err.Error() != "interrupted" {
		t.Errorf("RemoveEnvironment whose context ends at its step: %v, want the cause alone", err)
	}
	if has, err := hasEnvironment(f, ctx, "acme", "old"); err != nil || !has {
		t.Errorf("after the removal cut at its step the fake has the environment: %t, %v", has, err)
	}

	told := 0
	if err := removeEnvironmentOf(f, cut, "acme", "old", func(orchestrator.Progress) { told++ }); err == nil || err.Error() != "interrupted" || told != 0 {
		t.Errorf("RemoveEnvironment on an ended context: %v, after it told %d times; want the cause alone and nothing told", err, told)
	}
	if has, err := hasEnvironment(f, ctx, "acme", "old"); err != nil || !has {
		t.Errorf("after the removal on an ended context the fake has the environment: %t, %v", has, err)
	}

	f = cluster(t)
	if err := f.Deploy(ctx, other, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	apps := func() string {
		running, _, _ := strings.Cut(state(t, f), ", the environments")
		return running
	}
	before := apps()
	others, err := f.Environment(ctx, "other", "old")
	if err != nil {
		t.Fatal(err)
	}
	others.Apps = nil
	if err := f.RemoveEnvironment(ctx, others, func(orchestrator.Progress) {}); !errors.Is(err, orchestrator.ErrEnvironmentChanged) {
		t.Errorf("RemoveEnvironment of another project's environment of the same name, which holds an app it wasn't read with: %v", err)
	}
	err = removeEnvironmentOf(f, ctx, "acme", "old", func(orchestrator.Progress) {
		if err := f.Deploy(ctx, web, func(orchestrator.Progress) {}); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Errorf("RemoveEnvironment of one that got an app at its step: %v", err)
	}
	if has, err := hasEnvironment(f, ctx, "acme", "old"); err != nil || has {
		t.Errorf("after the removal the fake has the environment: %t, %v", has, err)
	}
	if after := apps(); after != before {
		t.Errorf("the removal of acme's environment old, with the app deployed to it meanwhile, left\n%s\nwant what was there before, the other project's app with it:\n%s", after, before)
	}
	if has, err := hasEnvironment(f, ctx, "other", "old"); err != nil || !has {
		t.Errorf("after the removal of acme's the fake has other's environment old: %t, %v", has, err)
	}
}

func TestADeployOfTheFakeIsRefusedForAnEnvironmentsNameOrAJoinedNameDeployedWhileItToldItsFirstStep(t *testing.T) {
	ctx := context.Background()
	in := func(project, environment, app, container string) model.App {
		return model.App{Project: project, Environment: environment, Name: app, Containers: []model.Container{{Name: container, Image: "example.test/web:1"}}}
	}
	for what, c := range map[string]struct {
		first, second model.App
		want          string
	}{
		"an environment's name": {in("shop-eu", "prod", "web", "web"), in("shop", "eu-prod", "web", "web"),
			"the cluster has shop's environment eu-prod, named as shop-eu's environment prod is; name the project or the environment otherwise"},
		"a joined name": {in("acme", "main", "shop-web", "api"), in("acme", "main", "shop", "web-api"),
			"deployment/shop-web-api is shop's; name shop-web's otherwise"},
	} {
		f := &orchestratortest.Fake{}
		var between error
		err := f.Deploy(ctx, c.first, func(p orchestrator.Progress) {
			if p.Step == orchestrator.Applying {
				between = f.Deploy(ctx, c.second, func(orchestrator.Progress) {})
			}
		})
		if between != nil || err == nil || err.Error() != c.want {
			t.Errorf("%s: the deploy made during the first step: %v; the deploy that told the step: %v, want it refused with %q", what, between, err, c.want)
		}
		apps, _ := f.Apps(ctx)
		if len(apps) != 1 || apps[0].Ref() != c.second.Ref() {
			t.Errorf("%s: the apps after the two deploys at once are %+v, want %s alone", what, apps, c.second.Ref())
		}
		if err := f.CheckOnCluster(ctx, c.first); err == nil || err.Error() != c.want {
			t.Errorf("%s: CheckOnCluster of the refused app after: %v, want %q", what, err, c.want)
		}
	}
}

func TestTheFakeRefusesAVolumeOrAScheduledCommandWhoseNameJoinsAsAnotherAppsAndNoneOfAnotherKind(t *testing.T) {
	ctx := context.Background()
	app := func(name, container, volume, cron string) model.App {
		c := model.Container{Name: container, Image: "example.test/web:1"}
		if volume != "" {
			c.Volumes = []model.Volume{{Name: volume, Path: "/data"}}
		}
		if cron != "" {
			c.Cron = []model.Cron{{Name: cron, Schedule: "0 3 * * *", Command: model.Command{Command: []string{"run"}}}}
		}
		return model.App{Project: "acme", Environment: "main", Name: name, Containers: []model.Container{c}}
	}
	for what, c := range map[string]struct {
		there, second model.App
		want          string
	}{
		"a volume":                                   {app("shop", "web", "api-data", ""), app("shop-web", "api", "data", ""), "persistentvolumeclaim/shop-web-api-data is shop's; name shop-web's otherwise"},
		"a scheduled command":                        {app("shop", "web", "", "api-nightly"), app("shop-web", "api", "", "nightly"), "cronjob/shop-web-api-nightly is shop's; name shop-web's otherwise"},
		"a volume named as a scheduled command":      {app("shop", "web", "api-data", ""), app("shop-web", "api", "", "data"), ""},
		"a container named as a volume":              {app("shop", "web", "api", ""), app("shop-web", "api", "", ""), ""},
		"a volume of the same name in another app":   {app("shop", "web", "data", ""), app("blog", "web", "data", ""), ""},
		"a scheduled command named as a container's": {app("shop", "web", "", "api"), app("shop-web", "api", "", ""), ""},
	} {
		f := &orchestratortest.Fake{}
		if err := f.Deploy(ctx, c.there, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		for call, err := range map[string]error{
			"CheckOnCluster": f.CheckOnCluster(ctx, c.second),
			"Deploy":         f.Deploy(ctx, c.second, func(orchestrator.Progress) {}),
		} {
			if c.want == "" && err != nil || c.want != "" && (err == nil || err.Error() != c.want) {
				t.Errorf("%s of an app with %s: %v, want %q", call, what, err, c.want)
			}
		}
	}
}

func TestTheFakeKeepsTheNameOfAVolumeAnAppDroppedUntilTheAppIsRemoved(t *testing.T) {
	ctx := context.Background()
	app := func(name, container, volume string) model.App {
		c := model.Container{Name: container, Image: "example.test/web:1"}
		if volume != "" {
			c.Volumes = []model.Volume{{Name: volume, Path: "/data"}}
		}
		return model.App{Project: "acme", Environment: "main", Name: name, Containers: []model.Container{c}}
	}
	f := &orchestratortest.Fake{}
	for _, there := range []model.App{app("shop", "web", "api-data"), app("shop", "web", ""), app("shop", "other", "")} {
		if err := f.Deploy(ctx, there, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
	}
	taking := app("shop-web", "api", "data")
	for call, err := range map[string]error{
		"CheckOnCluster": f.CheckOnCluster(ctx, taking),
		"Deploy":         f.Deploy(ctx, taking, func(orchestrator.Progress) {}),
	} {
		if want := "persistentvolumeclaim/shop-web-api-data is shop's; name shop-web's otherwise"; err == nil || err.Error() != want {
			t.Errorf("%s of an app whose volume's name joins as that of a volume another app dropped: %v, want %q", call, err, want)
		}
	}
	if err := f.Deploy(ctx, app("shop", "web", "api-data"), func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy of the app with the volume it dropped: %v", err)
	}
	if err := f.Remove(ctx, ref("shop"), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := f.Deploy(ctx, app("shop", "web", ""), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := f.Deploy(ctx, taking, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy once the app that dropped the volume was removed, and deployed again without it: %v", err)
	}
}

func TestTheFakeKeepsNoVolumesNameOfADeployRefusedAfterItsFirstStepAndARemovalFreesOneEnvironmentsAlone(t *testing.T) {
	ctx := context.Background()
	app := func(environment, name, container, volume string) model.App {
		c := model.Container{Name: container, Image: "example.test/web:1"}
		if volume != "" {
			c.Volumes = []model.Volume{{Name: volume, Path: "/data"}}
		}
		return model.App{Project: "acme", Environment: environment, Name: name, Containers: []model.Container{c}}
	}
	f := &orchestratortest.Fake{}
	err := f.Deploy(ctx, app("main", "shop", "web-api", "x"), func(p orchestrator.Progress) {
		if p.Step == orchestrator.Applying {
			if err := f.Deploy(ctx, app("main", "shop-web", "api", ""), func(orchestrator.Progress) {}); err != nil {
				t.Errorf("the deploy made during the first step: %v", err)
			}
		}
	})
	if err == nil {
		t.Fatal("the deploy whose joined name was taken while it told its first step succeeded")
	}
	if err := f.Deploy(ctx, app("main", "shop", "web", "y"), func(orchestrator.Progress) {}); err != nil {
		t.Errorf("Deploy of the refused app under another container: %v", err)
	}
	if err := f.CheckOnCluster(ctx, app("main", "shop-web", "api", "x")); err != nil {
		t.Errorf("CheckOnCluster of a volume named as the refused deploy's, in its environment: %v", err)
	}

	f = &orchestratortest.Fake{}
	for _, environment := range []string{"main", "other"} {
		for _, volume := range []string{"api-data", ""} {
			if err := f.Deploy(ctx, app(environment, "shop", "web", volume), func(orchestrator.Progress) {}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := f.Remove(ctx, app("main", "shop", "web", "").Ref(), func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := f.CheckOnCluster(ctx, app("main", "shop-web", "api", "data")); err != nil {
		t.Errorf("CheckOnCluster in the environment the app was removed from: %v", err)
	}
	if err := f.CheckOnCluster(ctx, app("other", "shop-web", "api", "data")); err == nil {
		t.Error("CheckOnCluster in the environment the app is still in, where it dropped the volume: no error")
	}
}

func TestTheFakeKeepsAnAppsNamesAsDeployedWhateverTheCallerDoesWithItsValueAfter(t *testing.T) {
	ctx := context.Background()
	f := &orchestratortest.Fake{}
	there := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{
		Name: "web", Image: "example.test/web:1",
		Volumes: []model.Volume{{Name: "api-data", Path: "/data"}},
		Cron:    []model.Cron{{Name: "api-nightly", Schedule: "0 3 * * *", Command: model.Command{Command: []string{"run"}}}},
	}}}
	if err := f.Deploy(ctx, there, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	there.Containers[0].Volumes[0].Name, there.Containers[0].Cron[0].Name = "other", "other"
	there.Containers[0].Image = "example.test/web:2"
	if apps, err := f.Apps(ctx); err != nil || len(apps) != 1 || !slices.Equal(apps[0].Images, []string{"example.test/web:1"}) {
		t.Errorf("Apps after the caller changed the image of its own value: %+v, %v; want the image deployed", apps, err)
	}
	for kind, taking := range map[string]model.Container{
		"volume":            {Name: "api", Image: "example.test/web:1", Volumes: []model.Volume{{Name: "data", Path: "/data"}}},
		"scheduled command": {Name: "api", Image: "example.test/web:1", Cron: []model.Cron{{Name: "nightly", Schedule: "0 3 * * *", Command: model.Command{Command: []string{"run"}}}}},
	} {
		app := model.App{Project: "acme", Environment: "main", Name: "shop-web", Containers: []model.Container{taking}}
		if err := f.CheckOnCluster(ctx, app); err == nil {
			t.Errorf("CheckOnCluster of a %s named as the one the app was deployed with, after the caller renamed its own: no error", kind)
		}
	}
}

func TestARemovalOfTheFakesEnvironmentLeavesOneMadeAnewAtItsStepAndFreesTheVolumesOfAnAppThatGoesWithIt(t *testing.T) {
	ctx := context.Background()
	silent := func(orchestrator.Progress) {}
	in := func(project, environment, name, container string, volumes ...model.Volume) model.App {
		return model.App{Project: project, Environment: environment, Name: name, Containers: []model.Container{{Name: container, Image: "example.test/web:1", Volumes: volumes}}}
	}
	for what, anew := range map[string]model.App{
		"the same project's":                             in("acme", "old-x", "late", "web"),
		"another project's, whose name joins as its own": in("acme-old", "x", "late", "web"),
	} {
		f := &orchestratortest.Fake{}
		seed := in("acme", "old-x", "seed", "web")
		if err := errors.Join(f.Deploy(ctx, seed, silent), f.Remove(ctx, seed.Ref(), silent)); err != nil {
			t.Fatal(err)
		}
		err := removeEnvironmentOf(f, ctx, "acme", "old-x", func(orchestrator.Progress) {
			if err := errors.Join(removeEnvironmentOf(f, ctx, "acme", "old-x", silent), f.Deploy(ctx, anew, silent)); err != nil {
				t.Error(err)
			}
		})
		if err != nil {
			t.Errorf("RemoveEnvironment of one removed and made anew at its step as %s: %v", what, err)
		}
		has, _ := hasEnvironment(f, ctx, anew.Project, anew.Environment)
		apps, _ := f.Apps(ctx)
		if !has || len(apps) != 1 || apps[0].Ref() != anew.Ref() {
			t.Errorf("after the removal of the environment before it, the fake has the one made anew as %s: %t, and the apps %+v; want it and its app left", what, has, apps)
		}
	}

	f := cluster(t)
	err := removeEnvironmentOf(f, ctx, "acme", "old", func(orchestrator.Progress) {
		if err := f.Deploy(ctx, in("acme", "old", "a", "b", model.Volume{Name: "c-d", Path: "/data"}), silent); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Deploy(ctx, in("acme", "old", "a", "b"), silent); err != nil {
		t.Fatal(err)
	}
	if err := f.Deploy(ctx, in("acme", "old", "a-b", "c", model.Volume{Name: "d", Path: "/data"}), silent); err != nil {
		t.Errorf("Deploy of a volume named as that of an app that went with its environment: %v", err)
	}
}

func hasEnvironment(o orchestrator.Orchestrator, ctx context.Context, project, environment string) (bool, error) {
	_, err := o.Environment(ctx, project, environment)
	if errors.Is(err, orchestrator.ErrNoEnvironment) {
		return false, nil
	}
	return err == nil, err
}

func removeEnvironmentOf(o orchestrator.Orchestrator, ctx context.Context, project, environment string, tell func(orchestrator.Progress)) error {
	e, err := o.Environment(ctx, project, environment)
	if err != nil {
		return err
	}
	return o.RemoveEnvironment(ctx, e, tell)
}

func TestTheFakeRemovesAnEnvironmentOnlyAsItWasReadAndReadsItWithItsApps(t *testing.T) {
	ctx := context.Background()
	silent := func(orchestrator.Progress) {}
	f := cluster(t)
	old, err := f.Environment(ctx, "acme", "old")
	if err != nil || old.ID == "" || len(old.Apps) != 0 {
		t.Fatalf("Environment of acme/old: %+v, %v", old, err)
	}
	if main, err := f.Environment(ctx, "acme", "main"); err != nil || len(main.Apps) != 1 || main.Apps[0].Name != "shop" || main.Apps[0].ID == "" || main.ID == old.ID {
		t.Errorf("Environment of acme/main: %+v, %v; want its app shop and an ID of its own", main, err)
	}
	web := model.App{Project: "acme", Environment: "old", Name: "web", Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}
	if err := errors.Join(f.RemoveEnvironment(ctx, old, silent), f.Deploy(ctx, web, silent), f.Remove(ctx, web.Ref(), silent)); err != nil {
		t.Fatal(err)
	}
	told := 0
	if err := f.RemoveEnvironment(ctx, old, func(orchestrator.Progress) { told++ }); !errors.Is(err, orchestrator.ErrNoEnvironment) || told != 0 {
		t.Errorf("RemoveEnvironment of one read before it was removed and made anew: %v, after it told %d times; want ErrNoEnvironment and nothing told", err, told)
	}
	if has, _ := hasEnvironment(f, ctx, "acme", "old"); !has {
		t.Error("the environment made anew is gone")
	}
}

func TestTheFakeRefusesAnEnvironmentWhoseAppWasRecordedAnewAsItsRemovalBegan(t *testing.T) {
	ctx := context.Background()
	silent := func(orchestrator.Progress) {}
	f := cluster(t)
	web := model.App{Project: "acme", Environment: "old", Name: "web", Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}
	if err := f.Deploy(ctx, web, silent); err != nil {
		t.Fatal(err)
	}
	read, err := f.Environment(ctx, "acme", "old")
	if err != nil {
		t.Fatal(err)
	}
	once := false
	err = f.RemoveEnvironment(ctx, read, func(p orchestrator.Progress) {
		if !once {
			once = true
			if err := errors.Join(f.Remove(ctx, web.Ref(), silent), f.Deploy(ctx, web, silent)); err != nil {
				t.Error(err)
			}
		}
	})
	if !errors.Is(err, orchestrator.ErrEnvironmentChanged) {
		t.Errorf("RemoveEnvironment of one whose app was removed and deployed again as its removal began: %v, want ErrEnvironmentChanged", err)
	}
	if now, err := f.Environment(ctx, "acme", "old"); err != nil || len(now.Apps) != 1 || now.Apps[0].Name != "web" || now.Apps[0].ID == read.Apps[0].ID {
		t.Errorf("after the refusal the environment is %+v, %v; want it with the app recorded anew", now, err)
	}
}

func TestTheFakeRefusesAnEnvironmentThatGetsAnAppWhileItsFirstIsRemoved(t *testing.T) {
	ctx := context.Background()
	silent := func(orchestrator.Progress) {}
	f := cluster(t)
	app := func(name string) model.App {
		return model.App{Project: "acme", Environment: "old", Name: name, Containers: []model.Container{{Name: "web", Image: "example.test/web:1"}}}
	}
	if err := errors.Join(f.Deploy(ctx, app("api"), silent), f.Deploy(ctx, app("web"), silent)); err != nil {
		t.Fatal(err)
	}
	read, err := f.Environment(ctx, "acme", "old")
	if err != nil {
		t.Fatal(err)
	}
	once := false
	err = f.RemoveEnvironment(ctx, read, func(p orchestrator.Progress) {
		if p.App == "api" && !once {
			once = true
			if err := f.Deploy(ctx, app("late"), silent); err != nil {
				t.Error(err)
			}
		}
	})
	if !errors.Is(err, orchestrator.ErrEnvironmentChanged) {
		t.Errorf("RemoveEnvironment of one that got an app while its first was removed: %v, want ErrEnvironmentChanged", err)
	}
	if now, err := f.Environment(ctx, "acme", "old"); err != nil || len(now.Apps) != 2 || now.Apps[0].Name != "late" || now.Apps[1].Name != "web" {
		t.Errorf("after the refusal the environment is %+v, %v; want the app come since and the one not yet removed", now, err)
	}
}

func TestTheFakeListsEnvironmentsIncludingEmptyOnesInOrder(t *testing.T) {
	ctx := context.Background()
	silent := func(orchestrator.Progress) {}
	var empty orchestratortest.Fake
	if got, err := empty.Environments(ctx); err != nil || len(got) != 0 {
		t.Fatalf("Environments on an empty fake: %v, %v; want none", got, err)
	}

	f := cluster(t)
	one := []model.Container{{Name: "web", Image: "example.test/web:1"}}
	if err := f.Deploy(ctx, model.App{Project: "blog", Environment: "prod", Name: "site", Containers: one}, silent); err != nil {
		t.Fatal(err)
	}
	if err := f.Deploy(ctx, model.App{Project: "acme", Environment: "staging", Name: "api", Containers: one}, silent); err != nil {
		t.Fatal(err)
	}
	got, err := f.Environments(ctx)
	want := []model.EnvironmentRef{
		{Project: "acme", Name: "main"},
		{Project: "acme", Name: "old"},
		{Project: "acme", Name: "staging"},
		{Project: "blog", Name: "prod"},
	}
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("Environments: %v, %v; want %v", got, err, want)
	}

	if err := removeEnvironmentOf(f, ctx, "acme", "old", silent); err != nil {
		t.Fatal(err)
	}
	got, err = f.Environments(ctx)
	want = []model.EnvironmentRef{
		{Project: "acme", Name: "main"},
		{Project: "acme", Name: "staging"},
		{Project: "blog", Name: "prod"},
	}
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("Environments after RemoveEnvironment: %v, %v; want %v", got, err, want)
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
