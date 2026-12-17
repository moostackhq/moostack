package orchestratortest

import (
	"bytes"
	"cmp"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const (
	project     = "acme"
	environment = "main"
)

func ref(name string) model.AppRef {
	return model.AppRef{Project: project, Environment: environment, Name: name}
}

type Cluster struct {
	Orchestrator orchestrator.Orchestrator
	Host         func(t *testing.T) orchestrator.Host
}

func Contract(t *testing.T, cluster func(t *testing.T) Cluster) {
	unique := func(name string) string { return name + "-a" + strings.ToLower(rand.Text()[:7]) }
	within := func(t *testing.T) context.Context {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		t.Cleanup(cancel)
		return ctx
	}

	shop := func(name string) model.App {
		return model.App{
			Project: project, Environment: environment, Name: name,
			Containers: []model.Container{
				{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 2},
				{Name: "worker", Image: "example.test/worker:1", Command: []string{"work"}, Replicas: 1},
			},
			Routes: []model.Route{
				{Name: "site", Host: name + ".example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			},
		}
	}
	removed := func(t *testing.T, o orchestrator.Orchestrator, app string) {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if err := o.Remove(ctx, ref(app), func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
				t.Errorf("removing %s: %v", app, err)
			}
		})
	}
	deploy := func(t *testing.T, o orchestrator.Orchestrator, app model.App) {
		t.Helper()
		removed(t, o, app.Name)
		if err := o.Deploy(within(t), app, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy: %v", err)
		}
	}
	state := func(t *testing.T, o orchestrator.Orchestrator, app string) (model.AppState, bool) {
		t.Helper()
		apps, err := o.Apps(within(t))
		if err != nil {
			t.Fatalf("Apps: %v", err)
		}
		i := slices.IndexFunc(apps, func(a model.AppState) bool { return a.Name == app })
		if i < 0 {
			return model.AppState{}, false
		}
		return apps[i], true
	}
	running := func(t *testing.T, o orchestrator.Orchestrator, app string) []model.Running {
		t.Helper()
		all, err := o.Running(within(t))
		if err != nil {
			t.Fatalf("Running: %v", err)
		}
		return slices.DeleteFunc(all, func(r model.Running) bool { return r.App != app })
	}
	containers := func(t *testing.T, o orchestrator.Orchestrator, app string) []string {
		t.Helper()
		var out []string
		seen := map[string]bool{}
		for _, r := range running(t, o, app) {
			if r.Instance == "" || seen[r.Instance+"/"+r.Container] {
				t.Errorf("Running has %+v, a container without a replica of its own", r)
			}
			seen[r.Instance+"/"+r.Container] = true
			out = append(out, r.Container+" "+r.Image)
		}
		slices.Sort(out)
		return out
	}
	node := func(t *testing.T, c Cluster, want orchestrator.NodeRequest, step func(orchestrator.Progress)) (model.Node, orchestrator.Host) {
		t.Helper()
		if c.Host == nil {
			t.Skip("the cluster has no hosts to make nodes of")
		}
		host := c.Host(t)
		n, err := c.Orchestrator.Preflight(within(t), host, want)
		if err != nil {
			t.Fatalf("Preflight: %v", err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			nodes, err := c.Orchestrator.Nodes(ctx)
			if err != nil {
				t.Errorf("Nodes: %v", err)
			}
			if !slices.ContainsFunc(nodes, func(s model.NodeState) bool { return s.Name == want.Name }) {
				return
			}
			if err := c.Orchestrator.RemoveNode(ctx, want.Name, host, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {}); err != nil {
				t.Errorf("removing %s: %v", want.Name, err)
			}
		})
		if err := c.Orchestrator.AddNode(within(t), host, n, step); err != nil {
			t.Fatalf("AddNode: %v", err)
		}
		return n, host
	}
	nodeState := func(t *testing.T, o orchestrator.Orchestrator, name string) (model.NodeState, bool) {
		t.Helper()
		nodes, err := o.Nodes(within(t))
		if err != nil {
			t.Fatalf("Nodes: %v", err)
		}
		i := slices.IndexFunc(nodes, func(s model.NodeState) bool { return s.Name == name })
		if i < 0 {
			return model.NodeState{}, false
		}
		return nodes[i], true
	}
	letters := []string{"m", "z", "a", "q", "c", "x", "k", "e"}

	t.Run("Check accepts an app that Deploy runs, and refuses one without a name or without containers", func(t *testing.T) {
		o := cluster(t).Orchestrator
		if err := o.Check(shop(unique("check"))); err != nil {
			t.Errorf("Check: %v", err)
		}
		if err := o.Check(shop("")); err == nil {
			t.Error("Check accepted an app without a name")
		}
		empty := model.App{Project: project, Environment: environment, Name: unique("empty")}
		removed(t, o, empty.Name)
		for call, err := range map[string]error{
			"Check":          o.Check(empty),
			"CheckOnCluster": o.CheckOnCluster(within(t), empty),
			"Deploy":         o.Deploy(within(t), empty, func(orchestrator.Progress) {}),
		} {
			if err == nil {
				t.Errorf("%s accepted an app without containers", call)
			}
		}
		if _, ok := state(t, o, empty.Name); ok {
			t.Errorf("Apps has %s, refused for having no containers", empty.Name)
		}
	})

	t.Run("Check, CheckOnCluster, and Deploy refuse apps claiming the reserved moostack-system scope", func(t *testing.T) {
		o := cluster(t).Orchestrator
		appName := unique("app")
		reservedCases := []model.App{
			{Project: "moostack", Environment: "system", Name: appName, Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}}},
			{Project: "moostack-system", Environment: "prod", Name: appName, Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}}},
			{Project: "moostack", Environment: "system-2", Name: appName, Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}}},
		}
		for _, reserved := range reservedCases {
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				_ = o.Remove(ctx, reserved.Ref(), func(orchestrator.Progress) {})
			})
			var steps []orchestrator.Progress
			for call, err := range map[string]error{
				"Check":          o.Check(reserved),
				"CheckOnCluster": o.CheckOnCluster(within(t), reserved),
				"Deploy":         o.Deploy(within(t), reserved, func(p orchestrator.Progress) { steps = append(steps, p) }),
			} {
				if err == nil {
					t.Errorf("%s accepted an app claiming moostack-system (%s)", call, reserved.Ref())
				}
			}
			if len(steps) != 0 {
				t.Errorf("Deploy emitted progress %v for refused reserved app %s", steps, reserved.Ref())
			}
		}
		apps, err := o.Apps(within(t))
		if err != nil {
			t.Fatalf("Apps: %v", err)
		}
		for _, reserved := range reservedCases {
			if slices.ContainsFunc(apps, func(a model.AppState) bool { return a.Ref() == reserved.Ref() }) {
				t.Errorf("Apps lists %s, refused for claiming moostack-system", reserved.Ref())
			}
		}
		for _, allowed := range []model.App{
			{Project: "moostack", Environment: "prod", Name: appName, Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}}},
			{Project: project, Environment: environment, Name: "moostack-system", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}}},
		} {
			if err := o.Check(allowed); err != nil {
				t.Errorf("Check refused non-reserved sibling %s: %v", allowed.Ref(), err)
			}
		}
	})

	t.Run("Check, CheckOnCluster, and Deploy obey container Strategy across containers with and without volumes", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("strategy")
		valid := model.App{
			Project: project, Environment: environment, Name: name,
			Containers: []model.Container{
				{Name: "bot", Image: "example.test/bot:1", Replicas: 2, Strategy: model.StrategyRecreate},
				{Name: "db", Image: "example.test/db:1", Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}, Strategy: model.StrategyRolling},
			},
		}
		if err := o.Check(valid); err != nil {
			t.Fatalf("Check(valid strategy app): %v", err)
		}
		if err := o.CheckOnCluster(within(t), valid); err != nil {
			t.Fatalf("CheckOnCluster(valid strategy app): %v", err)
		}
		deploy(t, o, valid)
		got, ok := state(t, o, name)
		if !ok || got.Want != 3 || got.Ready != 3 {
			t.Errorf("Apps[%s] = %+v (ok=%t), want 3/3 ready", name, got, ok)
		}
		badName := unique("badstrategy")
		removed(t, o, badName)
		for _, badStrategy := range []model.DeployStrategy{model.DeployStrategy(-1), model.DeployStrategy(99)} {
			bad := model.App{
				Project: project, Environment: environment, Name: badName,
				Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1, Strategy: badStrategy}},
			}
			for call, err := range map[string]error{
				"Check":          o.Check(bad),
				"CheckOnCluster": o.CheckOnCluster(within(t), bad),
				"Deploy":         o.Deploy(within(t), bad, func(orchestrator.Progress) {}),
			} {
				if err == nil {
					t.Errorf("%s accepted unknown strategy %d", call, badStrategy)
				}
			}
		}
		if _, ok := state(t, o, badName); ok {
			t.Errorf("Apps has %s, refused for unknown strategy", badName)
		}
	})

	t.Run("Check, CheckOnCluster, and Deploy refuse zero replicas and accept Compose entrypoint, command, and user", func(t *testing.T) {
		o := cluster(t).Orchestrator
		badName := unique("zero")
		removed(t, o, badName)
		zero := model.App{
			Project: project, Environment: environment, Name: badName,
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 0}},
		}
		for call, err := range map[string]error{
			"Check":          o.Check(zero),
			"CheckOnCluster": o.CheckOnCluster(within(t), zero),
			"Deploy":         o.Deploy(within(t), zero, func(orchestrator.Progress) {}),
		} {
			var ve *model.ValidationError
			if err == nil || !errors.As(err, &ve) || ve.Field != model.FieldReplicas || !strings.Contains(err.Error(), "must be at least 1") {
				t.Errorf("%s with replicas=0: %v, want FieldReplicas must be at least 1", call, err)
			}
		}
		if _, ok := state(t, o, badName); ok {
			t.Errorf("Apps has %s, refused for replicas=0", badName)
		}

		okName := unique("compose")
		app := model.App{
			Project: project, Environment: environment, Name: okName,
			Containers: []model.Container{
				{
					Name:       "api",
					Image:      "example.test/api:1",
					Replicas:   1,
					Entrypoint: []string{"/bin/api"},
					Command:    []string{"", "--serve"},
					User:       &model.User{ID: 1000, Group: new(int64(1000))},
					PreStart:   &model.Command{Entrypoint: []string{"bin/migrate"}, Command: []string{"--timeout", "30s"}},
				},
				{
					Name:     "worker",
					Image:    "example.test/worker:1",
					Replicas: 1,
					User:     &model.User{ID: 1000},
					PreStart: &model.Command{Command: []string{"--warm"}, User: &model.User{ID: 0}},
				},
			},
		}
		if err := o.Check(app); err != nil {
			t.Fatalf("Check(compose app): %v", err)
		}
		if err := o.CheckOnCluster(within(t), app); err != nil {
			t.Fatalf("CheckOnCluster(compose app): %v", err)
		}
		deploy(t, o, app)
		got, ok := state(t, o, okName)
		if !ok || got.Want != 2 || got.Ready != 2 {
			t.Errorf("Apps[%s] = %+v (ok=%t), want 2/2 ready", okName, got, ok)
		}
	})

	t.Run("a deployed app is one of the cluster's apps, and ready", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("deployed")
		deploy(t, o, shop(name))
		got, ok := state(t, o, name)
		if !ok {
			t.Fatalf("Apps lacks %s after its deploy", name)
		}
		if got.Want != 3 || got.Ready != 3 {
			t.Errorf("%d of %d replicas are ready once Deploy returned, want 3 of 3", got.Ready, got.Want)
		}
		if images := slices.Sorted(slices.Values(got.Images)); !slices.Equal(images, []string{"example.test/web:1", "example.test/worker:1"}) {
			t.Errorf("Images %q, want web's and worker's", got.Images)
		}
		if !slices.Equal(got.Hosts, []string{name + ".example.test"}) {
			t.Errorf("Hosts %q, want %s.example.test", got.Hosts, name)
		}
		if !slices.Equal(got.Containers, []string{"web", "worker"}) {
			t.Errorf("Containers %q, want [web worker]", got.Containers)
		}
	})

	t.Run("Apps lists an app's containers and bare shared volumes, including volumes kept across redeploys", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("vols")
		app := model.App{Project: project, Environment: environment, Name: name, Containers: []model.Container{
			{Name: "web", Image: "example.test/web:1", Replicas: 1, Volumes: []model.Volume{{Name: "adata", Path: "/srv/adata"}}},
			{Name: "db", Image: "example.test/db:1", Replicas: 1, Volumes: []model.Volume{{Name: "zdata", Path: "/zdata"}, {Name: "adata", Path: "/adata"}}},
		}}
		if err := o.Check(app); err != nil {
			t.Fatalf("Check(shared volumes): %v", err)
		}
		if err := o.CheckOnCluster(within(t), app); err != nil {
			t.Fatalf("CheckOnCluster(shared volumes): %v", err)
		}
		deploy(t, o, app)
		got, ok := state(t, o, name)
		if !ok {
			t.Fatalf("Apps lacks %s after its deploy", name)
		}
		if !slices.Equal(got.Containers, []string{"db", "web"}) {
			t.Errorf("Containers = %q, want [db web]", got.Containers)
		}
		if !slices.Equal(got.Volumes, []string{"adata", "zdata"}) {
			t.Errorf("Volumes = %q, want [adata zdata]", got.Volumes)
		}
		app.Containers = []model.Container{{Name: "web", Image: "example.test/web:2", Replicas: 1, Volumes: []model.Volume{{Name: "adata", Path: "/srv/adata"}}}}
		deploy(t, o, app)
		got, ok = state(t, o, name)
		if !ok {
			t.Fatalf("Apps lacks %s after dropping db", name)
		}
		if !slices.Equal(got.Containers, []string{"web"}) {
			t.Errorf("Containers after dropping db = %q, want [web]", got.Containers)
		}
		if !slices.Equal(got.Volumes, []string{"adata", "zdata"}) {
			t.Errorf("Volumes after dropping db = %q, want [adata zdata]", got.Volumes)
		}
		app.Containers = []model.Container{{Name: "web", Image: "example.test/web:3", Replicas: 1}}
		deploy(t, o, app)
		got, ok = state(t, o, name)
		if !ok {
			t.Fatalf("Apps lacks %s after unmounting all volumes", name)
		}
		if !slices.Equal(got.Containers, []string{"web"}) {
			t.Errorf("Containers after unmounting all = %q, want [web]", got.Containers)
		}
		if !slices.Equal(got.Volumes, []string{"adata", "zdata"}) {
			t.Errorf("Volumes after unmounting all = %q, want [adata zdata]", got.Volumes)
		}
		app.Containers = []model.Container{{Name: "web", Image: "example.test/web:4", Replicas: 1, Volumes: []model.Volume{{Name: "adata", Path: "/reattached"}}}}
		deploy(t, o, app)
		got, ok = state(t, o, name)
		if !ok {
			t.Fatalf("Apps lacks %s after reattaching adata", name)
		}
		if !slices.Equal(got.Volumes, []string{"adata", "zdata"}) {
			t.Errorf("Volumes after reattaching adata = %q, want [adata zdata]", got.Volumes)
		}
	})

	t.Run("each replica of a deployed app's containers is running, with its image and a name of its own", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("replicas")
		deploy(t, o, shop(name))
		want := []string{"web example.test/web:1", "web example.test/web:1", "worker example.test/worker:1"}
		if got := containers(t, o, name); !slices.Equal(got, want) {
			t.Errorf("Running:\n got %q\nwant %q", got, want)
		}
	})

	t.Run("a deploy replaces the app", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("replaced")
		app := shop(name)
		deploy(t, o, app)
		app.Containers[0].Image = "example.test/web:2"
		app.Containers[0].Replicas = 1
		deploy(t, o, app)
		want := []string{"web example.test/web:2", "worker example.test/worker:1"}
		if got := containers(t, o, name); !slices.Equal(got, want) {
			t.Errorf("Running after the second deploy:\n got %q\nwant %q", got, want)
		}
		got, _ := state(t, o, name)
		if images := slices.Sorted(slices.Values(got.Images)); got.Want != 2 || !slices.Equal(images, []string{"example.test/web:2", "example.test/worker:1"}) {
			t.Errorf("the app after the second deploy is %+v, want 2 replicas of web:2 and worker:1", got)
		}
	})

	t.Run("a deploy removes the container the app no longer has, and its route", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("dropped")
		app := shop(name)
		deploy(t, o, app)
		app.Containers = app.Containers[1:]
		app.Routes = nil
		deploy(t, o, app)
		want := []string{"worker example.test/worker:1"}
		if got := containers(t, o, name); !slices.Equal(got, want) {
			t.Errorf("Running after a deploy without web:\n got %q\nwant %q", got, want)
		}
		if got, _ := state(t, o, name); len(got.Hosts) != 0 || got.Want != 1 {
			t.Errorf("the app after a deploy without web is %+v, want 1 replica and no host", got)
		}
	})

	t.Run("a deploy tells each step as it starts it, in order", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("steps")
		removed(t, o, name)
		var steps []orchestrator.Step
		err := o.Deploy(within(t), shop(name), func(p orchestrator.Progress) {
			if p.Item == "" && p.State == "" {
				steps = append(steps, p.Step)
			}
		})
		if err != nil {
			t.Fatalf("Deploy: %v", err)
		}
		if len(steps) > 0 && steps[0] == orchestrator.WaitingForCluster {
			steps = steps[1:]
		}
		if !slices.Equal(steps, []orchestrator.Step{orchestrator.Applying, orchestrator.WaitingForReady}) {
			t.Errorf("the steps after any wait for the cluster were %v, want Applying, then WaitingForReady", steps)
		}
	})

	t.Run("a certificate's wait, a removal and the console's run tell their step, and each step before anything of it, and the console's run no item", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("told")
		removed(t, o, name)
		var told []orchestrator.Progress
		tell := func(p orchestrator.Progress) { told = append(told, p) }
		starts := func(call string, step orchestrator.Step) {
			t.Helper()
			if len(told) == 0 || told[0] != (orchestrator.Progress{Step: step}) {
				t.Errorf("%s told %+v, want its step %v first, alone", call, told, step)
			}
			for i, p := range told {
				if p.Step != step {
					t.Errorf("%s told %+v of a step other than %v", call, p, step)
				}
				if i > 0 && p == (orchestrator.Progress{Step: step}) {
					t.Errorf("%s told that its step %v started a second time", call, step)
				}
			}
		}
		if err := o.Deploy(within(t), shop(name), tell); err != nil {
			t.Fatalf("Deploy: %v", err)
		}
		started := map[orchestrator.Step]bool{}
		for _, p := range told {
			if !started[p.Step] && (p.Item != "" || p.State != "") {
				t.Errorf("Deploy told %+v before it told that its step started", p)
			}
			started[p.Step] = true
		}
		told = nil
		if err := o.Certificate(within(t), ref(name), []string{name + ".example.test"}, tell); err != nil {
			t.Fatalf("Certificate: %v", err)
		}
		starts("Certificate", orchestrator.WaitingForCertificates)
		told = nil
		if err := o.Remove(within(t), ref(name), tell); err != nil {
			t.Fatalf("Remove: %v", err)
		}
		starts("Remove", orchestrator.Removing)
		told = nil
		if err := o.RunConsole(within(t), model.ConsoleSpec{Image: "example.test/" + unique("console") + ":1"}, nil, tell); err != nil {
			t.Fatalf("RunConsole: %v", err)
		}
		starts("RunConsole", orchestrator.WaitingForConsole)
		for _, p := range told {
			if p.Item != "" || p.Outcome != orchestrator.Waiting {
				t.Errorf("RunConsole told %+v, want the states of its step alone, with no item and no outcome", p)
			}
		}
	})

	t.Run("a deploy tells each container as an item of the step it has started, which ends as done or as failed, and as failed only last and only by a deploy that fails", func(t *testing.T) {
		o := cluster(t).Orchestrator
		told := func(interrupt bool) (map[string][]orchestrator.Outcome, error) {
			name := unique("items")
			removed(t, o, name)
			ctx, cancel := context.WithCancel(within(t))
			defer cancel()
			items := map[string][]orchestrator.Outcome{}
			var started *orchestrator.Step
			err := o.Deploy(ctx, shop(name), func(p orchestrator.Progress) {
				if p.Item == "" {
					if p.State == "" {
						started = &p.Step
					}
					return
				}
				if p.State == "" {
					t.Errorf("Deploy told %+v, an item without a state", p)
				}
				if started == nil || *started != p.Step {
					t.Errorf("Deploy told %+v, an item of a step other than the one it started last", p)
				}
				items[p.Item] = append(items[p.Item], p.Outcome)
				if interrupt {
					cancel()
				}
			})
			return items, err
		}
		items, err := told(false)
		if err != nil {
			t.Fatalf("Deploy: %v", err)
		}
		for _, container := range []string{"web", "worker"} {
			if len(items[container]) == 0 {
				t.Errorf("Deploy told the items %v, want the container %s among them", items, container)
			}
		}
		for item, outcomes := range items {
			if slices.Contains(outcomes, orchestrator.Failed) || outcomes[len(outcomes)-1] != orchestrator.Done {
				t.Errorf("a deploy that succeeded told %s as %v, want it done last and never failed", item, outcomes)
			}
		}
		items, err = told(true)
		for item, outcomes := range items {
			last := outcomes[len(outcomes)-1]
			if last == orchestrator.Waiting {
				t.Errorf("a deploy that returned %v left %s waited for: %v", err, item, outcomes)
			}
			if failed := slices.Index(outcomes, orchestrator.Failed); failed >= 0 && (err == nil || failed != len(outcomes)-1) {
				t.Errorf("a deploy that returned %v told %s as %v, want it failed only last, and only by a deploy that fails", err, item, outcomes)
			}
		}
	})

	t.Run("a removal tells each container as an item of its step, which ends as done or as failed, and as failed only last and only by a removal that fails", func(t *testing.T) {
		o := cluster(t).Orchestrator
		told := func(interrupt bool) (map[string][]orchestrator.Outcome, error) {
			name := unique("stops")
			deploy(t, o, shop(name))
			ctx, cancel := context.WithCancel(within(t))
			defer cancel()
			items := map[string][]orchestrator.Outcome{}
			started := false
			err := o.Remove(ctx, ref(name), func(p orchestrator.Progress) {
				if p.Item == "" {
					started = started || p.State == ""
					return
				}
				if p.State == "" || p.Step != orchestrator.Removing || !started {
					t.Errorf("Remove told %+v, want an item with a state, of Removing, after the step", p)
				}
				items[p.Item] = append(items[p.Item], p.Outcome)
				if interrupt {
					cancel()
				}
			})
			if _, there := state(t, o, name); there != (err != nil) && !interrupt {
				t.Errorf("Remove returned %v, with the app there: %t", err, there)
			}
			return items, err
		}
		items, err := told(false)
		if err != nil {
			t.Fatalf("Remove: %v", err)
		}
		for _, container := range []string{"web", "worker"} {
			if len(items[container]) == 0 {
				t.Errorf("Remove told the items %v, want the container %s among them", items, container)
			}
		}
		for item, outcomes := range items {
			if slices.Contains(outcomes, orchestrator.Failed) || outcomes[len(outcomes)-1] != orchestrator.Done {
				t.Errorf("a removal that succeeded told %s as %v, want it done last and never failed", item, outcomes)
			}
		}
		items, err = told(true)
		for item, outcomes := range items {
			last := outcomes[len(outcomes)-1]
			if last == orchestrator.Waiting {
				t.Errorf("a removal that returned %v left %s waited for: %v", err, item, outcomes)
			}
			if failed := slices.Index(outcomes, orchestrator.Failed); failed >= 0 && (err == nil || failed != len(outcomes)-1) {
				t.Errorf("a removal that returned %v told %s as %v, want it failed only last, and only by a removal that fails", err, item, outcomes)
			}
		}
	})

	t.Run("a call on an ended context fails, and a deploy and a removal change nothing", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name, there := unique("ended"), unique("there")
		removed(t, o, name)
		deploy(t, o, shop(there))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := o.Deploy(ctx, shop(name), func(orchestrator.Progress) {}); err == nil {
			t.Error("Deploy on an ended context succeeded")
		}
		if _, ok := state(t, o, name); ok {
			t.Errorf("Apps has %s, deployed on an ended context", name)
		}
		if err := o.Remove(ctx, ref(there), func(orchestrator.Progress) {}); err == nil {
			t.Error("Remove on an ended context succeeded")
		}
		if got := containers(t, o, there); len(got) != 3 {
			t.Errorf("%d containers of %s run after its removal on an ended context, want 3", len(got), there)
		}
		_, oneApp := o.App(ctx, ref(there))
		_, apps := o.Apps(ctx)
		_, envs := o.Environments(ctx)
		_, all := o.Running(ctx)
		_, nodes := o.Nodes(ctx)
		_, token := o.ConsoleToken(ctx)
		for method, err := range map[string]error{
			"Environments":   envs,
			"App":            oneApp,
			"Certificate":    o.Certificate(ctx, ref(there), []string{there + ".example.test"}, func(orchestrator.Progress) {}),
			"CheckOnCluster": o.CheckOnCluster(ctx, shop(name)),
			"Logs":           o.Logs(ctx, ref(there), orchestrator.LogOptions{}, &bytes.Buffer{}),
			"ContainerLogs":  o.ContainerLogs(ctx, running(t, o, there)[0].ID, orchestrator.LogOptions{}, &bytes.Buffer{}),
			"Apps":           apps,
			"Running":        all,
			"Nodes":          nodes,
			"RunConsole":     o.RunConsole(ctx, model.ConsoleSpec{Image: "example.test/console:1"}, nil, func(orchestrator.Progress) {}),
			"ConsoleToken":   token,
		} {
			if err == nil {
				t.Errorf("%s on an ended context succeeded", method)
			}
		}
	})

	t.Run("the certificate of a deployed container's host is waited for", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("certificate")
		deploy(t, o, shop(name))
		if err := o.Certificate(within(t), ref(name), []string{name + ".example.test"}, func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Certificate: %v", err)
		}
	})

	t.Run("a wait for certificates gives up on the host the app isn't served at alone, tells it as failed last, and the app's host as issued", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("uncertified")
		deploy(t, o, shop(name))
		served, other := name+".example.test", "other-"+name+".example.test"
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		last := map[string]orchestrator.Progress{}
		err := o.Certificate(ctx, ref(name), []string{other, served}, func(p orchestrator.Progress) {
			if p.Item != "" {
				if last[p.Item].Outcome == orchestrator.Failed {
					t.Errorf("Certificate told %+v after it told the host as failed", p)
				}
				last[p.Item] = p
			}
		})
		var none *orchestrator.NoCertificateError
		if !errors.As(err, &none) || len(none.Why) != 1 || none.Why[other] == "" {
			t.Fatalf("Certificate of %s, which the app isn't served at, and of its host: %v, want a NoCertificateError of that host alone, with why", other, err)
		}
		if last[other].Outcome != orchestrator.Failed || last[served] != (orchestrator.Progress{Step: orchestrator.WaitingForCertificates, Item: served, State: "issued", Outcome: orchestrator.Done}) {
			t.Errorf("Certificate told %s last as %+v and %s as %+v, want the first failed and the second done as issued", other, last[other], served, last[served])
		}
	})

	asking := func(name, domain string) model.App {
		app := shop(name)
		app.Domain = domain
		app.Containers = append(app.Containers, model.Container{Name: "api", Image: "example.test/api:1", Port: 8080, Replicas: 1})
		app.Routes = append(app.Routes, model.Route{
			Name:        "web",
			DefaultHost: true,
			Paths: []model.RoutePath{
				{Path: "/", Container: "web"},
				{Path: "/api", Container: "api"},
			},
		})
		return app
	}
	served := func(t *testing.T, o orchestrator.Orchestrator, app string) []string {
		t.Helper()
		got, ok := state(t, o, app)
		if !ok {
			t.Fatalf("Apps lacks %s", app)
		}
		return got.Hosts
	}

	t.Run("under a cluster domain the route that asks for a default host is served at it alongside custom routes, with a certificate for each, waited for in one call that tells each host until it is issued", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name, domain := unique("asking"), unique("c")+".example.test"
		app := asking(name, domain)
		if err := o.CheckOnCluster(within(t), app); err != nil {
			t.Fatalf("CheckOnCluster: %v", err)
		}
		deploy(t, o, app)
		want := []string{name + "-web." + domain, name + ".example.test"}
		if got := served(t, o, name); !slices.Equal(got, want) {
			t.Errorf("Hosts %q, want %q", got, want)
		}
		var told []orchestrator.Progress
		if err := o.Certificate(within(t), ref(name), want, func(p orchestrator.Progress) { told = append(told, p) }); err != nil {
			t.Errorf("Certificate of %q: %v", want, err)
		}
		last := map[string]orchestrator.Progress{}
		for i, p := range told {
			switch {
			case i == 0:
				if p != (orchestrator.Progress{Step: orchestrator.WaitingForCertificates}) {
					t.Errorf("Certificate told %+v first, want its step alone", p)
				}
			case p.Step != orchestrator.WaitingForCertificates || !slices.Contains(want, p.Item):
				t.Errorf("Certificate told %+v, want a host of %q as an item of its step", p, want)
			case last[p.Item].Outcome != orchestrator.Waiting:
				t.Errorf("Certificate told %+v after it told the host as ended", p)
			default:
				last[p.Item] = p
			}
		}
		for _, host := range want {
			if p := last[host]; p.State != "issued" || p.Outcome != orchestrator.Done {
				t.Errorf("Certificate told %s last as %+v, want it done as issued", host, p)
			}
		}
		if err := o.CheckOnCluster(within(t), app); err != nil {
			t.Errorf("CheckOnCluster of the app as it is deployed: %v", err)
		}
		deploy(t, o, app)
		if got := served(t, o, name); !slices.Equal(got, want) {
			t.Errorf("Hosts after a second deploy %q, want %q", got, want)
		}
	})

	t.Run("without a cluster domain the app that asks for a default host is deployed and has none, and has it only while it is deployed with a domain", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name, domain := unique("later"), unique("c")+".example.test"
		own := []string{name + ".example.test"}
		for _, c := range []struct {
			domain string
			want   []string
		}{
			{"", own},
			{domain, []string{name + "-web." + domain, name + ".example.test"}},
			{"other." + domain, []string{name + "-web.other." + domain, name + ".example.test"}},
			{"", own},
		} {
			deploy(t, o, asking(name, c.domain))
			if got := served(t, o, name); !slices.Equal(got, c.want) {
				t.Errorf("Hosts after a deploy with the domain %q: %q, want %q", c.domain, got, c.want)
			}
		}
		if err := o.Certificate(within(t), ref(name), []string{name + ".example.test"}, func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Certificate of the app's own host, without a domain: %v", err)
		}
	})

	t.Run("a route is refused targeting a container without a port, and when its default host label is longer than 63 characters", func(t *testing.T) {
		o := cluster(t).Orchestrator
		app := func(name, route string, port int) model.App {
			return model.App{
				Project: project, Environment: environment, Name: name,
				Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: port, Replicas: 1}},
				Routes:     []model.Route{{Name: route, DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
			}
		}
		longApp := unique(strings.Repeat("a", 15))
		longRoute := strings.Repeat("b", 63-len(longApp))
		for why, c := range map[string]struct {
			app   model.App
			field model.Field
			want  string
		}{
			"no port":                  {app(unique("portless"), "web", 0), model.FieldRoutePaths, "has no port"},
			"a label of 64 characters": {app(longApp, longRoute, 8080), model.FieldRouteDefaultHost, longApp + "-" + longRoute},
		} {
			removed(t, o, c.app.Name)
			for call, err := range map[string]error{
				"Check":          o.Check(c.app),
				"CheckOnCluster": o.CheckOnCluster(within(t), c.app),
				"Deploy":         o.Deploy(within(t), c.app, func(orchestrator.Progress) {}),
			} {
				var ve *model.ValidationError
				if err == nil || !strings.Contains(err.Error(), c.want) || !errors.As(err, &ve) || ve.Field != c.field {
					t.Errorf("%s with %s: %v, want ValidationError field=%v naming %s", call, why, err, c.field, c.want)
				}
			}
			if _, ok := state(t, o, c.app.Name); ok {
				t.Errorf("Apps has %s, refused for %s", c.app.Name, why)
			}
		}
	})

	t.Run("a default host or custom host that is another app's is refused before anything is built and by a deploy, with or without a cluster domain, and nothing changes", func(t *testing.T) {
		o := cluster(t).Orchestrator
		id, domain := unique("taken"), unique("c")+".example.test"
		one := func(app, route string, host string, asks bool) model.App {
			var routes []model.Route
			if host != "" || asks {
				routes = []model.Route{{Name: route, Host: host, DefaultHost: asks, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
			}
			return model.App{
				Project: project, Environment: environment, Name: app, Domain: domain,
				Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
				Routes:     routes,
			}
		}
		first, second := one(id+"-a", "b", "", true), one(id, "a-b", "", true)
		holder, asker := one(id+"-holder", "web", id+"-asker-web."+domain, false), one(id+"-asker", "web", "", true)
		shared := one(id+"-shared", "web", "two."+id+".example.test", false)
		shared.Domain = ""
		taker := one(id+"-taker", "web", "two."+id+".example.test", false)
		taker.Domain = ""
		for why, c := range map[string]struct {
			there, refused model.App
			names          string
		}{
			"the label of another app's route, under a domain":       {first, second, id + "-a-b"},
			"the host of another app's route":                        {holder, asker, id + "-asker-web." + domain},
			"a host that is the default host of another app's route": {asker, holder, id + "-asker-web." + domain},
			"a custom host already served by another app":            {shared, taker, "two." + id + ".example.test"},
		} {
			deploy(t, o, c.there)
			before, _ := state(t, o, c.there.Name)
			deploy(t, o, model.App{Project: project, Environment: environment, Name: c.refused.Name, Containers: []model.Container{{Name: "plain", Image: "example.test/web:1", Replicas: 1}}})
			was, _ := state(t, o, c.refused.Name)
			var steps []orchestrator.Step
			for call, err := range map[string]error{
				"CheckOnCluster": o.CheckOnCluster(within(t), c.refused),
				"Deploy":         o.Deploy(within(t), c.refused, func(p orchestrator.Progress) { steps = append(steps, p.Step) }),
			} {
				var ve *model.ValidationError
				if err == nil || !errors.As(err, &ve) || ve.Target != c.refused.Routes[0].Name || !strings.Contains(err.Error(), c.there.Name) || !strings.Contains(err.Error(), c.names) {
					t.Errorf("%s of %s: %v, want ValidationError targeting route %s naming %s and %s", call, why, err, c.refused.Routes[0].Name, c.there.Name, c.names)
				}
			}
			if got, _ := state(t, o, c.refused.Name); !reflect.DeepEqual(got, was) || slices.Contains(steps, orchestrator.Applying) {
				t.Errorf("after the refusal of %s the app is %+v, want it as it was, %+v, and the steps told were %v", why, got, was, steps)
			}
			if got := containers(t, o, c.refused.Name); !slices.Equal(got, []string{"plain example.test/web:1"}) {
				t.Errorf("after the refusal of %s the app runs %q, want the container it had", why, got)
			}
			if err := o.Check(c.refused); err != nil {
				t.Errorf("Check of %s, which reads no cluster: %v", why, err)
			}
			if err := o.CheckOnCluster(within(t), c.there); err != nil {
				t.Errorf("CheckOnCluster of the app that has %s: %v", why, err)
			}
			deploy(t, o, c.there)
			if got, _ := state(t, o, c.there.Name); !reflect.DeepEqual(got, before) {
				t.Errorf("the app that has %s, deployed again, is %+v, want it as before, %+v", why, got, before)
			}
			if err := o.Remove(within(t), ref(c.there.Name), func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("Remove: %v", err)
			}
			if err := o.CheckOnCluster(within(t), c.refused); err != nil {
				t.Errorf("CheckOnCluster of %s once the other app is removed: %v", why, err)
			}
			if err := o.Remove(within(t), ref(c.refused.Name), func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("Remove: %v", err)
			}
		}

		quiet := one(first.Name, first.Routes[0].Name, "", false)
		quiet.Environment = "other"
		t.Cleanup(func() { o.Remove(within(t), quiet.Ref(), func(orchestrator.Progress) {}) })
		if err := o.Deploy(within(t), quiet, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy: %v", err)
		}
		if err := o.CheckOnCluster(within(t), second); err != nil {
			t.Errorf("CheckOnCluster of a label that an app of another environment would have, if it asked: %v", err)
		}
		deploy(t, o, second)
		if err := o.CheckOnCluster(within(t), quiet); err != nil {
			t.Errorf("CheckOnCluster of an app that asks for nothing, whose label a route of an app of another environment has: %v", err)
		}
		if err := o.Deploy(within(t), quiet, func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Deploy of that app: %v", err)
		}
		for _, app := range []model.AppRef{quiet.Ref(), second.Ref()} {
			if err := o.Remove(within(t), app, func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("Remove: %v", err)
			}
		}

		first.Domain, second.Domain, holder.Domain, asker.Domain = "", "", "", ""
		deploy(t, o, first)
		deploy(t, o, holder)
		if err := o.CheckOnCluster(within(t), second); err == nil || !strings.Contains(err.Error(), id+"-a-b") {
			t.Errorf("CheckOnCluster of the label of another app's route, without a domain: %v, want an error that names %s-a-b", err, id)
		}
		if err := o.CheckOnCluster(within(t), asker); err != nil {
			t.Errorf("CheckOnCluster of a default host that would be another app's host under a domain, without one: %v", err)
		}
	})

	t.Run("multi-path routes serve multiple containers, allow moving hosts between routes of the same app, and block other apps until released", func(t *testing.T) {
		o := cluster(t).Orchestrator
		first := unique("multi")
		second := unique("other")
		h1, h2 := "a."+first+".example.test", "b."+first+".example.test"
		app1 := model.App{
			Project: project, Environment: environment, Name: first,
			Containers: []model.Container{
				{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1},
				{Name: "api", Image: "example.test/web:1", Port: 3000, Replicas: 1},
			},
			Routes: []model.Route{
				{Name: "site", Host: h1, Paths: []model.RoutePath{{Path: "/", Container: "web"}, {Path: "/api", Container: "api"}}},
				{Name: "alt", Host: h2, Paths: []model.RoutePath{{Path: "/v1", Container: "api"}}},
			},
		}
		deploy(t, o, app1)
		if got, want := served(t, o, first), []string{h1, h2}; !slices.Equal(got, want) {
			t.Fatalf("Apps hosts = %v, want %v", got, want)
		}
		if err := o.Certificate(within(t), ref(first), []string{h1, h2}, func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Certificate for multiple routes: %v", err)
		}
		app1.Routes = []model.Route{
			{Name: "site", Host: h2, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "alt", Host: h1, Paths: []model.RoutePath{{Path: "/api", Container: "api"}}},
		}
		if err := o.CheckOnCluster(within(t), app1); err != nil {
			t.Errorf("CheckOnCluster swapping hosts between routes of same app: %v", err)
		}
		deploy(t, o, app1)
		app2 := model.App{
			Project: project, Environment: "other", Name: second,
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
			Routes:     []model.Route{{Name: "site", Host: h2, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		if err := o.CheckOnCluster(within(t), app2); err == nil || !strings.Contains(err.Error(), h2) || !strings.Contains(err.Error(), first) {
			t.Errorf("CheckOnCluster from another environment claiming %s: %v", h2, err)
		}
		if err := o.Deploy(within(t), app2, func(orchestrator.Progress) {}); err == nil || !strings.Contains(err.Error(), h2) || !strings.Contains(err.Error(), first) {
			t.Errorf("Deploy from another environment claiming %s: %v", h2, err)
		}
		app1.Routes = app1.Routes[1:]
		deploy(t, o, app1)
		if err := o.CheckOnCluster(within(t), app2); err != nil {
			t.Errorf("CheckOnCluster after host released: %v", err)
		}
	})

	t.Run("Check enforces Route and Healthcheck.Host invariants", func(t *testing.T) {
		o := cluster(t).Orchestrator
		base := func() model.App {
			return model.App{
				Project: project, Environment: environment, Name: unique("chk"),
				Containers: []model.Container{{
					Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1,
					Healthcheck: &model.Healthcheck{Path: "/up", Host: "health.example.test"},
				}},
				Routes: []model.Route{
					{Name: "a", Host: "a.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
					{Name: "b", Host: "b.example.test", Paths: []model.RoutePath{{Path: "/api", Container: "web"}}},
				},
			}
		}
		if err := o.Check(base()); err != nil {
			t.Fatalf("Check of valid multi-route app with healthcheck.host: %v", err)
		}
		for why, edit := range map[string]func(*model.App){
			"duplicate custom host across routes": func(a *model.App) {
				a.Routes[1].Host = "a.example.test"
			},
			"both host and default_host": func(a *model.App) {
				a.Routes[0].DefaultHost = true
			},
			"neither host nor default_host": func(a *model.App) {
				a.Routes[0].Host = ""
			},
			"empty paths": func(a *model.App) {
				a.Routes[0].Paths = nil
			},
			"unclean path": func(a *model.App) {
				a.Routes[0].Paths[0].Path = "/api/"
			},
			"unknown container target": func(a *model.App) {
				a.Routes[0].Paths[0].Container = "missing"
			},
			"route targeting container without port": func(a *model.App) {
				a.Containers[0].Port = 0
				a.Containers[0].Healthcheck = nil
			},
			"healthcheck.host without path": func(a *model.App) {
				a.Containers[0].Healthcheck = &model.Healthcheck{Host: "health.example.test"}
			},
			"healthcheck.host with command": func(a *model.App) {
				a.Containers[0].Healthcheck = &model.Healthcheck{Command: []string{"ok"}, Host: "health.example.test"}
			},
			"healthcheck.host invalid": func(a *model.App) {
				a.Containers[0].Healthcheck = &model.Healthcheck{Path: "/up", Host: "bad host"}
			},
		} {
			app := base()
			edit(&app)
			if err := o.Check(app); err == nil {
				t.Errorf("Check accepted %s", why)
			}
		}
	})

	t.Run("apps of one environment are isolated and may share container, volume, cron job, and joined names without colliding", func(t *testing.T) {
		o := cluster(t).Orchestrator
		id := unique("isolated")
		one := func(app, container, volume, cron string) model.App {
			c := model.Container{Name: container, Image: "example.test/web:1", Replicas: 1}
			if volume != "" {
				c.Volumes = []model.Volume{{Name: volume, Path: "/data"}}
			}
			var crons []model.Cron
			if cron != "" {
				crons = []model.Cron{{Name: cron, Image: "example.test/web:1", Schedule: "0 3 * * *", Command: []string{"run"}}}
			}
			return model.App{Project: project, Environment: environment, Name: app, Containers: []model.Container{c}, Cron: crons}
		}
		first := one(id+"-web", "api", "data", "nightly")
		second := one(id, "web-api", "data", "nightly")
		same := one(id+"-other", "api", "data", "nightly")
		for _, app := range []model.App{first, second, same} {
			if err := o.CheckOnCluster(within(t), app); err != nil {
				t.Fatalf("CheckOnCluster of %s: %v", app.Name, err)
			}
			deploy(t, o, app)
		}
		for _, app := range []model.App{first, second, same} {
			got, ok := state(t, o, app.Name)
			if !ok {
				t.Fatalf("Apps lacks %s", app.Name)
			}
			if want := []string{"data"}; !slices.Equal(got.Volumes, want) {
				t.Errorf("Apps[%s].Volumes = %q, want %q", app.Name, got.Volumes, want)
			}
			if want := []string{"nightly"}; !slices.Equal(got.Cron, want) {
				t.Errorf("Apps[%s].Cron = %q, want %q", app.Name, got.Cron, want)
			}
		}
		if err := o.Remove(within(t), ref(first.Name), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove of %s: %v", first.Name, err)
		}
		for _, app := range []model.App{second, same} {
			if _, ok := state(t, o, app.Name); !ok {
				t.Errorf("removing %s removed %s", first.Name, app.Name)
			}
		}
	})

	t.Run("cron-only apps and shared container-cron volumes report AppState.Cron, images, volumes, and ErrNoReplicas on Logs", func(t *testing.T) {
		o := cluster(t).Orchestrator
		cronOnlyName := unique("crononly")
		cronOnly := model.App{
			Project: project, Environment: environment, Name: cronOnlyName,
			Cron: []model.Cron{
				{Name: "zeta", Image: "example.test/zeta:1", Schedule: "0 4 * * *", Volumes: []model.Volume{{Name: "backups", Path: "/backups"}}},
				{Name: "alpha", Image: "example.test/alpha:1", Schedule: "0 3 * * *", Command: []string{"run"}},
			},
		}
		if err := o.Check(cronOnly); err != nil {
			t.Fatalf("Check(cronOnly): %v", err)
		}
		if err := o.CheckOnCluster(within(t), cronOnly); err != nil {
			t.Fatalf("CheckOnCluster(cronOnly): %v", err)
		}
		deploy(t, o, cronOnly)
		got, ok := state(t, o, cronOnlyName)
		if !ok {
			t.Fatalf("Apps lacks %s after deploy", cronOnlyName)
		}
		if got.Want != 0 || got.Ready != 0 || len(got.Containers) != 0 {
			t.Errorf("Apps[%s] = %+v, want 0/0 and no containers", cronOnlyName, got)
		}
		if !slices.Equal(got.Cron, []string{"alpha", "zeta"}) {
			t.Errorf("Apps[%s].Cron = %q, want [alpha zeta]", cronOnlyName, got.Cron)
		}
		if !slices.Equal(got.Volumes, []string{"backups"}) {
			t.Errorf("Apps[%s].Volumes = %q, want [backups]", cronOnlyName, got.Volumes)
		}
		if imgs := slices.Sorted(slices.Values(got.Images)); !slices.Equal(imgs, []string{"example.test/alpha:1", "example.test/zeta:1"}) {
			t.Errorf("Apps[%s].Images = %q, want alpha and zeta", cronOnlyName, got.Images)
		}
		if err := o.Logs(within(t), ref(cronOnlyName), orchestrator.LogOptions{}, &bytes.Buffer{}); !errors.Is(err, orchestrator.ErrNoReplicas) {
			t.Errorf("Logs(cronOnly) = %v, want ErrNoReplicas", err)
		}
		cronOnly.Cron = cronOnly.Cron[1:]
		deploy(t, o, cronOnly)
		got, ok = state(t, o, cronOnlyName)
		if !ok || !slices.Equal(got.Cron, []string{"alpha"}) || !slices.Equal(got.Volumes, []string{"backups"}) {
			t.Errorf("Apps[%s] after dropping zeta = %+v, want cron [alpha] and retained volume [backups]", cronOnlyName, got)
		}
		if err := o.Remove(within(t), ref(cronOnlyName), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove(cronOnly): %v", err)
		}
		if _, ok := state(t, o, cronOnlyName); ok {
			t.Errorf("Apps still has %s after Remove", cronOnlyName)
		}

		sharedName := unique("sharedcron")
		shared := model.App{
			Project: project, Environment: environment, Name: sharedName,
			Containers: []model.Container{
				{Name: "web", Image: "example.test/web:1", Replicas: 1, Volumes: []model.Volume{{Name: "uploads", Path: "/app/uploads"}}},
			},
			Cron: []model.Cron{
				{Name: "web", Image: "example.test/cron-web:1", Schedule: "0 3 * * *", Volumes: []model.Volume{{Name: "uploads", Path: "/uploads"}, {Name: "reports", Path: "/reports"}}},
			},
		}
		deploy(t, o, shared)
		got, ok = state(t, o, sharedName)
		if !ok {
			t.Fatalf("Apps lacks %s", sharedName)
		}
		if got.Want != 1 || got.Ready != 1 || !slices.Equal(got.Containers, []string{"web"}) || !slices.Equal(got.Cron, []string{"web"}) {
			t.Errorf("Apps[%s] = %+v, want 1/1, container web, cron web", sharedName, got)
		}
		if !slices.Equal(got.Volumes, []string{"reports", "uploads"}) {
			t.Errorf("Apps[%s].Volumes = %q, want [reports uploads]", sharedName, got.Volumes)
		}
		if imgs := slices.Sorted(slices.Values(got.Images)); !slices.Equal(imgs, []string{"example.test/cron-web:1", "example.test/web:1"}) {
			t.Errorf("Apps[%s].Images = %q, want web and cron-web", sharedName, got.Images)
		}
		shared.Containers = nil
		deploy(t, o, shared)
		got, ok = state(t, o, sharedName)
		if !ok || got.Want != 0 || got.Ready != 0 || len(got.Containers) != 0 || !slices.Equal(got.Cron, []string{"web"}) || !slices.Equal(got.Volumes, []string{"reports", "uploads"}) {
			t.Errorf("Apps[%s] after mixed -> cron-only = %+v", sharedName, got)
		}
		if err := o.Logs(within(t), ref(sharedName), orchestrator.LogOptions{}, &bytes.Buffer{}); !errors.Is(err, orchestrator.ErrNoReplicas) {
			t.Errorf("Logs(%s) after mixed -> cron-only = %v, want ErrNoReplicas", sharedName, err)
		}
		shared.Containers = []model.Container{{
			Name: "web", Image: "example.test/web:2", Replicas: 1,
			Env:     map[string]model.Value{"TOKEN": {Secret: true}, "PLAIN": {Value: "ok"}},
			Volumes: []model.Volume{{Name: "uploads", Path: "/app/uploads"}},
		}}
		shared.Cron[0].Env = map[string]model.Value{"JOB_SECRET": {Secret: true}}
		if err := o.Check(shared); err != nil {
			t.Fatalf("Check(secret env pre-unlock): %v", err)
		}
		if err := o.CheckOnCluster(within(t), shared); err != nil {
			t.Fatalf("CheckOnCluster(secret env pre-unlock): %v", err)
		}
		shared.Containers[0].Env["TOKEN"] = model.Value{Value: "https://host/hook?k=v", Secret: true}
		shared.Cron[0].Env["JOB_SECRET"] = model.Value{Value: "postgres://u:pw@db/app", Secret: true}
		deploy(t, o, shared)
		got, ok = state(t, o, sharedName)
		if !ok || got.Want != 1 || got.Ready != 1 || !slices.Equal(got.Containers, []string{"web"}) || !slices.Equal(got.Cron, []string{"web"}) {
			t.Errorf("Apps[%s] after cron-only -> mixed = %+v", sharedName, got)
		}
		shared.Containers[0].Env = nil
		shared.Cron[0].Env = nil
		deploy(t, o, shared)
	})

	t.Run("an app named on the cluster as another app there is refused before anything is built and by a deploy, naming both, and allowed once that app is removed", func(t *testing.T) {
		o := cluster(t).Orchestrator
		id := unique("named")
		in := func(project, environment, app string) model.App {
			return model.App{Project: project, Environment: environment, Name: app, Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1}}}
		}
		there := in(id+"-eu", "prod", "web")
		t.Cleanup(func() { o.Remove(within(t), there.Ref(), func(orchestrator.Progress) {}) })
		if err := o.Deploy(within(t), there, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy: %v", err)
		}
		of := func(project string) []model.AppState {
			t.Helper()
			apps, err := o.Apps(within(t))
			if err != nil {
				t.Fatalf("Apps: %v", err)
			}
			return slices.DeleteFunc(apps, func(a model.AppState) bool { return a.Project != project })
		}
		before := of(there.Project)
		other := in(id, "eu-prod", "api")
		t.Cleanup(func() { o.Remove(within(t), other.Ref(), func(orchestrator.Progress) {}) })
		if err := o.CheckOnCluster(within(t), other); err != nil {
			t.Errorf("CheckOnCluster of %s, whose app name differs from %s: %v", other.Ref(), there.Ref(), err)
		}
		if err := o.Deploy(within(t), other, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy of %s: %v", other.Ref(), err)
		}
		if err := o.Remove(within(t), other.Ref(), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove of %s: %v", other.Ref(), err)
		}
		for _, refused := range []model.App{in(id, "eu-prod", "web"), in(id, "eu", "prod-web")} {
			t.Cleanup(func() { o.Remove(within(t), refused.Ref(), func(orchestrator.Progress) {}) })
			want := orchestrator.AppTaken(there.Ref(), refused.Ref()).Error()
			var steps []orchestrator.Step
			for call, err := range map[string]error{
				"CheckOnCluster": o.CheckOnCluster(within(t), refused),
				"Deploy":         o.Deploy(within(t), refused, func(p orchestrator.Progress) { steps = append(steps, p.Step) }),
			} {
				if err == nil || err.Error() != want {
					t.Errorf("%s of %s: %v, want %q", call, refused.Ref(), err, want)
				}
			}
			if slices.Contains(steps, orchestrator.WaitingForReady) || len(of(id)) != 0 {
				t.Errorf("after the refusal of %s the steps told were %v and the project has the apps %+v, want none", refused.Ref(), steps, of(id))
			}
			if err := o.Check(refused); err != nil {
				t.Errorf("Check of %s, which reads no cluster: %v", refused.Ref(), err)
			}
			var removeSteps []orchestrator.Progress
			for call, err := range map[string]error{
				"Remove":      o.Remove(within(t), refused.Ref(), func(p orchestrator.Progress) { removeSteps = append(removeSteps, p) }),
				"Logs":        o.Logs(within(t), refused.Ref(), orchestrator.LogOptions{}, &bytes.Buffer{}),
				"Certificate": o.Certificate(within(t), refused.Ref(), []string{"web.example.test"}, func(orchestrator.Progress) {}),
			} {
				if !errors.Is(err, orchestrator.ErrNoApp) {
					t.Errorf("%s of %s: %v, want ErrNoApp", call, refused.Ref(), err)
				}
			}
			if len(removeSteps) != 0 {
				t.Errorf("Remove of colliding %s told %+v, want nothing", refused.Ref(), removeSteps)
			}
		}
		if got := of(there.Project); !reflect.DeepEqual(got, before) {
			t.Errorf("after the refusals the app that was there is %+v, want it as before, %+v", got, before)
		}
		if err := o.CheckOnCluster(within(t), there); err != nil {
			t.Errorf("CheckOnCluster of the app that is there: %v", err)
		}
		if err := o.Remove(within(t), there.Ref(), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove: %v", err)
		}
		freed := in(id, "eu-prod", "web")
		t.Cleanup(func() { o.Remove(within(t), freed.Ref(), func(orchestrator.Progress) {}) })
		if err := o.CheckOnCluster(within(t), freed); err != nil {
			t.Errorf("CheckOnCluster of %s once %s is removed: %v", freed.Ref(), there.Ref(), err)
		}
		if err := o.Deploy(within(t), freed, func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Deploy of %s once %s is removed: %v", freed.Ref(), there.Ref(), err)
		}
		sameProjCollision := in(id, "eu", "prod-web")
		wantSameProj := orchestrator.AppTaken(freed.Ref(), sameProjCollision.Ref()).Error()
		if err := o.CheckOnCluster(within(t), sameProjCollision); err == nil || err.Error() != wantSameProj {
			t.Errorf("CheckOnCluster of same-project colliding %s: %v, want %q", sameProjCollision.Ref(), err, wantSameProj)
		}
	})

	t.Run("a deploy that drops a container leaves every container of another app of its environment, one of the same name too", func(t *testing.T) {
		o := cluster(t).Orchestrator
		kept, pruned := shop(unique("kept")), shop(unique("pruned"))
		deploy(t, o, kept)
		deploy(t, o, pruned)
		before, _ := state(t, o, kept.Name)
		ran := running(t, o, kept.Name)
		pruned.Containers = pruned.Containers[:1]
		deploy(t, o, pruned)
		if got, want := containers(t, o, pruned.Name), []string{"web example.test/web:1", "web example.test/web:1"}; !slices.Equal(got, want) {
			t.Errorf("after a deploy without the worker the app runs %q, want %q", got, want)
		}
		if got, _ := state(t, o, kept.Name); !reflect.DeepEqual(got, before) {
			t.Errorf("the deploy of %s without its worker left %s as %+v, want it as before, %+v", pruned.Name, kept.Name, got, before)
		}
		if got := running(t, o, kept.Name); !reflect.DeepEqual(got, ran) {
			t.Errorf("the deploy of %s without its worker left %s running %+v, want what ran before, %+v", pruned.Name, kept.Name, got, ran)
		}
	})

	t.Run("a cluster domain gives each route that asks its default host without a deploy, another moves it, none takes it away, and no other route gets one", func(t *testing.T) {
		o := cluster(t).Orchestrator
		first, second, plain := unique("given"), unique("given"), unique("plain")
		both := func(domain string) model.App {
			app := asking(first, domain)
			app.Routes = append(app.Routes, model.Route{Name: "api", DefaultHost: true, Paths: []model.RoutePath{{Path: "/v1", Container: "api"}}})
			return app
		}
		deploy(t, o, both(""))
		deploy(t, o, asking(second, ""))
		deploy(t, o, shop(plain))
		t.Cleanup(func() {
			if err := o.ServeDefaultHostsUnder(within(t), ""); err != nil {
				t.Errorf("ServeDefaultHostsUnder without a domain: %v", err)
			}
		})
		one, other := unique("c")+".example.test", unique("d")+".example.test"
		for _, domain := range []string{one, one, other, "", one, ""} {
			if err := o.ServeDefaultHostsUnder(within(t), domain); err != nil {
				t.Fatalf("ServeDefaultHostsUnder(%q): %v", domain, err)
			}
			hosts := map[string][]string{first: {first + ".example.test"}, second: {second + ".example.test"}, plain: {plain + ".example.test"}}
			if domain != "" {
				hosts[first] = []string{first + "-api." + domain, first + "-web." + domain, first + ".example.test"}
				hosts[second] = []string{second + "-web." + domain, second + ".example.test"}
			}
			for name, want := range hosts {
				if got := served(t, o, name); !slices.Equal(got, want) {
					t.Errorf("under the domain %q the hosts of %s are %q, want %q", domain, name, got, want)
				}
			}
			for _, name := range []string{first, second} {
				if got := containers(t, o, name); len(got) != 4 {
					t.Errorf("under the domain %q %s runs %q, want its four replicas", domain, name, got)
				}
			}
			if domain == "" {
				continue
			}
			if err := o.Certificate(within(t), ref(first), hosts[first], func(orchestrator.Progress) {}); err != nil {
				t.Errorf("Certificate of %q: %v", hosts[first], err)
			}
			deploy(t, o, both(domain))
			if got := served(t, o, first); !slices.Equal(got, hosts[first]) {
				t.Errorf("deployed again under %s the hosts of %s are %q, want %q", domain, first, got, hosts[first])
			}
		}
	})

	t.Run("a cluster domain under which a default host is a host that is served already is refused, and what is no host name, and on an ended context, each with every default host left under the domain before", func(t *testing.T) {
		o := cluster(t).Orchestrator
		id, before, domain := unique("served"), unique("b")+".example.test", unique("c")+".example.test"
		one := func(app, route string, host string, asks bool) model.App {
			var routes []model.Route
			if host != "" || asks {
				routes = []model.Route{{Name: route, Host: host, DefaultHost: asks, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}}
			}
			return model.App{
				Project: project, Environment: environment, Name: app, Domain: before,
				Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}},
				Routes:     routes,
			}
		}
		bystander := one(id+"-a", "web", "", true)
		asker := one(id+"-asker", "web", "", true)
		holder := one(id+"-holder", "web", id+"-asker-web."+domain, false)
		self := one(id+"-self", "web", "", true)
		self.Containers = append(self.Containers, model.Container{Name: "api", Image: "example.test/api:1", Port: 8080, Replicas: 1})
		self.Routes = append(self.Routes, model.Route{Name: "api", Host: id + "-self-web." + domain, Paths: []model.RoutePath{{Path: "/", Container: "api"}}})
		deploy(t, o, bystander)
		t.Cleanup(func() {
			if err := o.ServeDefaultHostsUnder(within(t), ""); err != nil {
				t.Errorf("ServeDefaultHostsUnder without a domain: %v", err)
			}
		})
		if err := o.ServeDefaultHostsUnder(within(t), before); err != nil {
			t.Fatalf("ServeDefaultHostsUnder(%q): %v", before, err)
		}
		under := func(app model.App) []string {
			app.Domain = before
			hosts := app.Hosts()
			slices.Sort(hosts)
			return hosts
		}
		refused := func(why string, err error, there []model.App, names ...string) {
			t.Helper()
			if err == nil {
				t.Errorf("ServeDefaultHostsUnder with %s: no error", why)
			}
			for _, name := range names {
				if err != nil && !strings.Contains(err.Error(), name) {
					t.Errorf("ServeDefaultHostsUnder with %s: %v, want an error that names %s", why, err, name)
				}
			}
			for _, app := range append([]model.App{bystander}, there...) {
				if got, want := served(t, o, app.Name), under(app); !slices.Equal(got, want) {
					t.Errorf("after ServeDefaultHostsUnder with %s the hosts of %s are %q, want them as before, %q", why, app.Name, got, want)
				}
			}
		}
		for why, c := range map[string]struct {
			there []model.App
			names []string
		}{
			"a default host that is another app's host":         {[]model.App{asker, holder}, []string{asker.Name, holder.Name, id + "-asker-web." + domain}},
			"a default host that is the app's own route's host": {[]model.App{self}, []string{self.Name, id + "-self-web." + domain}},
		} {
			for _, app := range c.there {
				deploy(t, o, app)
			}
			refused(why, o.ServeDefaultHostsUnder(within(t), domain), c.there, c.names...)
			if err := o.Remove(within(t), ref(c.there[len(c.there)-1].Name), func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("Remove: %v", err)
			}
		}
		for _, no := range []string{"C1.example.test", "c1.example.test\n---", "c1..example.test", "https://c1.example.test", strings.Repeat("a", 64) + ".example.test", strings.Repeat("a.", 126) + "a"} {
			refused("the domain "+strings.TrimSpace(no), o.ServeDefaultHostsUnder(within(t), no), nil)
		}
		ended, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("the operator interrupted")
		cancel(cause)
		for _, to := range []string{domain, ""} {
			err := o.ServeDefaultHostsUnder(ended, to)
			if !errors.Is(err, cause) {
				t.Errorf("ServeDefaultHostsUnder(%q) on an ended context: %v, want its cause", to, err)
			}
			refused("an ended context", err, nil)
		}
		if err := o.ServeDefaultHostsUnder(within(t), domain); err != nil {
			t.Fatalf("ServeDefaultHostsUnder once no app has the host: %v", err)
		}
		if got, want := strings.Join(served(t, o, bystander.Name), " "), bystander.Name+"-web."+domain; got != want {
			t.Errorf("the app that asks is served at %q, want %q", got, want)
		}
	})

	t.Run("a removed app is gone, and so are its containers", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name, other := unique("removed"), unique("kept")
		deploy(t, o, shop(name))
		deploy(t, o, shop(other))
		if err := o.Remove(within(t), ref(name), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove: %v", err)
		}
		if _, ok := state(t, o, name); ok {
			t.Errorf("Apps has %s after its removal", name)
		}
		if got := running(t, o, name); len(got) != 0 {
			t.Errorf("Running after the removal: %+v", got)
		}
		if _, ok := state(t, o, other); !ok {
			t.Errorf("removing %s removed %s", name, other)
		}
		if got := containers(t, o, other); len(got) != 3 {
			t.Errorf("removing %s left %d containers of %s running, want 3", name, len(got), other)
		}
	})

	t.Run("an app deployed to two environments is two apps, each removed alone", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("twice")
		here, there := ref(name), model.AppRef{Project: project, Environment: unique("other"), Name: name}
		for _, r := range []model.AppRef{there, here} {
			app := shop(name)
			app.Environment = r.Environment
			app.Routes[0].Host = r.Environment + "." + name + ".example.test"
			app.Containers[0].Image = "example.test/web:" + r.Environment
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				if err := o.Remove(ctx, r, func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
					t.Errorf("removing %s: %v", r, err)
				}
			})
			if err := o.Deploy(within(t), app, func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("Deploy to %s: %v", r.Environment, err)
			}
		}
		read := func() (listed []model.AppState, ran map[model.AppRef][]string) {
			t.Helper()
			apps, err := o.Apps(within(t))
			if err != nil {
				t.Fatalf("Apps: %v", err)
			}
			for _, a := range apps {
				if a.Name == name {
					listed = append(listed, a)
				}
			}
			all, err := o.Running(within(t))
			if err != nil {
				t.Fatalf("Running: %v", err)
			}
			ran = map[model.AppRef][]string{}
			for _, r := range all {
				if r.App == name {
					ran[r.Ref()] = append(ran[r.Ref()], r.Container+" "+r.Image)
				}
			}
			for _, of := range ran {
				slices.Sort(of)
			}
			return listed, ran
		}
		listed, ran := read()
		if len(listed) != 2 || listed[0].Ref() != here || listed[1].Ref() != there {
			t.Fatalf("Apps lists %+v, want %s and then %s", listed, here, there)
		}
		for _, a := range listed {
			host := a.Environment + "." + name + ".example.test"
			image := "example.test/web:" + a.Environment
			if a.Want != 3 || !slices.Equal(a.Hosts, []string{host}) || !slices.Contains(a.Images, image) {
				t.Errorf("Apps has %+v, want 3 replicas, the host %s and the image %s", a, host, image)
			}
			want := []string{"web " + image, "web " + image, "worker example.test/worker:1"}
			if !slices.Equal(ran[a.Ref()], want) {
				t.Errorf("of %s there runs %q, want %q", a.Ref(), ran[a.Ref()], want)
			}
		}
		if err := o.Logs(within(t), there, orchestrator.LogOptions{Tail: 10}, &bytes.Buffer{}); err != nil {
			t.Errorf("Logs of %s: %v", there, err)
		}
		if err := o.Remove(within(t), there, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove of %s: %v", there, err)
		}
		listed, ran = read()
		if len(listed) != 1 || listed[0].Ref() != here || len(ran[here]) != 3 || len(ran[there]) != 0 {
			t.Errorf("after the removal of %s, Apps lists %+v and there runs %v; want %s alone, with its 3 containers", there, listed, ran, here)
		}
		if err := o.Remove(within(t), there, func(orchestrator.Progress) {}); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("a second removal of %s: %v, want ErrNoApp", there, err)
		}
		if err := o.Logs(within(t), there, orchestrator.LogOptions{Tail: 10}, &bytes.Buffer{}); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("Logs of %s once removed: %v, want ErrNoApp", there, err)
		}
	})

	t.Run("Environments derives distinct sorted pairs from live apps, drops an environment once its last app is removed, and an app can be redeployed right after removal", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("leaves")
		gone, kept := unique("gone"), unique("kept")
		in := func(project, environment, appName string) model.App {
			app := shop(appName)
			app.Project, app.Environment = project, environment
			app.Routes[0].Host = project + "." + environment + "." + appName + ".example.test"
			return app
		}
		deployRef := func(app model.App) {
			t.Helper()
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				if err := o.Remove(ctx, app.Ref(), func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
					t.Errorf("removing %s: %v", app.Ref(), err)
				}
			})
			if err := o.Deploy(within(t), app, func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("Deploy %s: %v", app.Ref(), err)
			}
		}
		appGone := in(project, gone, name)
		appGone.Containers[1].Volumes = []model.Volume{{Name: "data", Path: "/data"}}
		appKept := in(project, kept, name)
		appSecond := in(project, kept, "a-"+name)
		appOtherProj := in("a-"+project+"-"+unique("too"), kept, name+"-too")
		deployRef(appKept)
		deployRef(appGone)
		appGoneNoVols := in(project, gone, name)
		if err := o.Deploy(within(t), appGoneNoVols, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy %s without volumes: %v", appGoneNoVols.Ref(), err)
		}
		deployRef(appSecond)
		deployRef(appOtherProj)

		listed, err := o.Environments(within(t))
		if err != nil {
			t.Fatalf("Environments: %v", err)
		}
		if !slices.IsSortedFunc(listed, model.EnvironmentRef.Compare) {
			t.Errorf("Environments isn't sorted by project then name: %v", listed)
		}
		for _, wantEnv := range []model.EnvironmentRef{
			{Project: project, Name: gone},
			{Project: project, Name: kept},
			{Project: appOtherProj.Project, Name: kept},
		} {
			if n := slices.Index(listed, wantEnv); n < 0 {
				t.Errorf("Environments %v lacks %s", listed, wantEnv)
			} else if slices.Contains(listed[n+1:], wantEnv) {
				t.Errorf("Environments %v lists %s more than once", listed, wantEnv)
			}
		}

		endedCause := errors.New("ended for environments")
		ended, cancel := context.WithCancelCause(context.Background())
		cancel(endedCause)
		if _, err := o.Environments(ended); !errors.Is(err, endedCause) {
			t.Errorf("Environments on an ended context: %v, want %v", err, endedCause)
		}

		if err := o.Remove(within(t), appSecond.Ref(), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove %s: %v", appSecond.Ref(), err)
		}
		afterOne, err := o.Environments(within(t))
		if err != nil {
			t.Fatalf("Environments: %v", err)
		}
		if !slices.Contains(afterOne, model.EnvironmentRef{Project: project, Name: kept}) {
			t.Errorf("Environments %v dropped %s/%s while %s still runs there", afterOne, project, kept, appKept.Name)
		}

		if err := o.Remove(within(t), appGone.Ref(), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove %s: %v", appGone.Ref(), err)
		}
		afterLast, err := o.Environments(within(t))
		if err != nil {
			t.Fatalf("Environments: %v", err)
		}
		if slices.Contains(afterLast, model.EnvironmentRef{Project: project, Name: gone}) {
			t.Errorf("Environments %v still lists %s/%s after its last app was removed", afterLast, project, gone)
		}
		if !slices.Contains(afterLast, model.EnvironmentRef{Project: project, Name: kept}) {
			t.Errorf("Environments %v lost %s/%s", afterLast, project, kept)
		}

		if err := o.Deploy(within(t), appGoneNoVols, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("immediate redeploy of %s after Remove: %v", appGoneNoVols.Ref(), err)
		}
		if apps, err := o.Apps(within(t)); err != nil {
			t.Fatalf("Apps: %v", err)
		} else {
			for _, a := range apps {
				if a.Ref() == appGoneNoVols.Ref() && len(a.Volumes) != 0 {
					t.Errorf("redeployed %s retained old volumes %v after Remove, want none", a.Ref(), a.Volumes)
				}
			}
		}
		afterRedeploy, err := o.Environments(within(t))
		if err != nil {
			t.Fatalf("Environments: %v", err)
		}
		if !slices.Contains(afterRedeploy, model.EnvironmentRef{Project: project, Name: gone}) {
			t.Errorf("Environments %v lacks %s/%s after redeploy", afterRedeploy, project, gone)
		}
	})

	t.Run("an app without a project or an environment is refused", func(t *testing.T) {
		o := cluster(t).Orchestrator
		for missing, change := range map[string]func(*model.App){
			"project":     func(a *model.App) { a.Project = "" },
			"environment": func(a *model.App) { a.Environment = "" },
		} {
			app := shop(unique("nowhere"))
			change(&app)
			if err := o.Check(app); err == nil {
				t.Errorf("Check took an app without %s", missing)
			}
			if err := o.Deploy(within(t), app, func(orchestrator.Progress) {}); err == nil {
				t.Errorf("Deploy took an app without %s", missing)
			}
			if _, ok := state(t, o, app.Name); ok {
				t.Errorf("an app without %s is deployed", missing)
			}
		}
	})

	t.Run("an operation on an app the cluster doesn't have is ErrNoApp", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("absent")
		absent := func(when string) {
			t.Helper()
			var removal []orchestrator.Progress
			if err := o.Remove(within(t), ref(name), func(p orchestrator.Progress) { removal = append(removal, p) }); !errors.Is(err, orchestrator.ErrNoApp) || len(removal) != 0 {
				t.Errorf("Remove of an app %s: %v, after it told %+v; want ErrNoApp and nothing told", when, err, removal)
			}
			if err := o.Logs(within(t), ref(name), orchestrator.LogOptions{Tail: 10}, &bytes.Buffer{}); !errors.Is(err, orchestrator.ErrNoApp) {
				t.Errorf("Logs of an app %s: %v, want ErrNoApp", when, err)
			}
			var told []orchestrator.Progress
			if err := o.Certificate(within(t), ref(name), []string{name + ".example.test"}, func(p orchestrator.Progress) { told = append(told, p) }); !errors.Is(err, orchestrator.ErrNoApp) || len(told) != 0 {
				t.Errorf("Certificate of an app %s: %v, after it told %+v; want ErrNoApp and nothing told", when, err, told)
			}
		}
		absent("never deployed")
		deploy(t, o, shop(name))
		if err := o.Remove(within(t), ref(name), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove: %v", err)
		}
		absent("removed")
	})

	t.Run("the logs of a deployed app are read", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("logs")
		deploy(t, o, shop(name))
		if err := o.Logs(within(t), ref(name), orchestrator.LogOptions{Tail: 10}, &bytes.Buffer{}); err != nil {
			t.Errorf("Logs: %v", err)
		}
	})

	t.Run("each running container has an ID of its own and a start, and its logs are read by the ID", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("container")
		deploy(t, o, shop(name))
		all, err := o.Running(within(t))
		if err != nil {
			t.Fatalf("Running: %v", err)
		}
		seen := map[string]bool{}
		for _, r := range all {
			if r.ID == "" || seen[r.ID] {
				t.Errorf("Running has %+v, a container without an ID of its own", r)
			}
			seen[r.ID] = true
		}
		mine := running(t, o, name)
		if len(mine) != 3 {
			t.Fatalf("%d containers of %s run, want 3", len(mine), name)
		}
		for _, r := range mine {
			if r.Started.IsZero() || r.Started.After(time.Now().Add(time.Minute)) {
				t.Errorf("%s started at %v, want a time that has passed", r.ID, r.Started)
			}
			if err := o.ContainerLogs(within(t), r.ID, orchestrator.LogOptions{Tail: 10}, &bytes.Buffer{}); err != nil {
				t.Errorf("ContainerLogs of %s: %v", r.ID, err)
			}
		}
	})

	t.Run("there are no logs of a container that doesn't run", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("gone")
		deploy(t, o, shop(name))
		id := running(t, o, name)[0].ID
		if err := o.Remove(within(t), ref(name), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove: %v", err)
		}
		for _, id := range []string{id, "", "no-such-container", unique("a") + "/b/c"} {
			var w bytes.Buffer
			if err := o.ContainerLogs(within(t), id, orchestrator.LogOptions{Tail: 10}, &w); !errors.Is(err, orchestrator.ErrNoContainer) || w.Len() != 0 {
				t.Errorf("ContainerLogs of %q wrote %q, %v, want nothing and ErrNoContainer", id, w.String(), err)
			}
		}
	})

	t.Run("apps of one environment are ordered by name", func(t *testing.T) {
		o := cluster(t).Orchestrator
		id := unique("order")
		var want []string
		for _, letter := range letters {
			want = append(want, id+"-"+letter)
			deploy(t, o, shop(id+"-"+letter))
		}
		slices.Sort(want)
		apps, err := o.Apps(within(t))
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, a := range apps {
			if strings.HasPrefix(a.Name, id) {
				got = append(got, a.Name)
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("Apps lists\n %q, want\n %q", got, want)
		}
	})

	t.Run("running containers are ordered by app, then instance, then container", func(t *testing.T) {
		o := cluster(t).Orchestrator
		id := unique("sorted")
		for _, letter := range letters {
			deploy(t, o, shop(id+"-"+letter))
		}
		all, err := o.Running(within(t))
		if err != nil {
			t.Fatal(err)
		}
		own := slices.DeleteFunc(slices.Clone(all), func(r model.Running) bool { return !strings.HasPrefix(r.App, id) })
		if len(own) != 24 {
			t.Fatalf("%d containers of the 8 apps run, want 24", len(own))
		}
		ordered := slices.IsSortedFunc(all, func(a, b model.Running) int {
			return cmp.Or(strings.Compare(a.App, b.App), strings.Compare(a.Instance, b.Instance), strings.Compare(a.Container, b.Container))
		})
		if !ordered {
			t.Errorf("Running isn't ordered: %+v", all)
		}
	})

	t.Run("a host becomes the node asked for, and the cluster has it", func(t *testing.T) {
		c := cluster(t)
		name := unique("node")
		n, _ := node(t, c, orchestrator.NodeRequest{Name: name}, func(orchestrator.Progress) {})
		if n.Name != name || n.ControlPlane {
			t.Errorf("Preflight returned the node %q, control plane %t, want %q, which isn't one", n.Name, n.ControlPlane, name)
		}
		if !n.PrivateAddress.IsValid() || n.Architecture == "" || n.MemoryMiB <= 0 {
			t.Errorf("Preflight read no address, architecture or memory: %+v", n)
		}
		got, ok := nodeState(t, c.Orchestrator, name)
		if !ok {
			t.Fatalf("Nodes lacks %s once AddNode returned", name)
		}
		want := model.NodeState{Name: name, Address: n.PrivateAddress.String(), Architecture: n.Architecture, MemoryMiB: n.MemoryMiB, Readiness: model.NodeReady, Version: got.Version}
		if got != want {
			t.Errorf("the node is %+v, want %+v", got, want)
		}
	})

	t.Run("nodes are ordered by name", func(t *testing.T) {
		c := cluster(t)
		id := unique("node")
		var want []string
		for _, letter := range letters {
			want = append(want, id+"-"+letter)
			node(t, c, orchestrator.NodeRequest{Name: id + "-" + letter}, func(orchestrator.Progress) {})
		}
		slices.Sort(want)
		nodes, err := c.Orchestrator.Nodes(within(t))
		if err != nil {
			t.Fatalf("Nodes: %v", err)
		}
		var got []string
		for _, n := range nodes {
			if strings.HasPrefix(n.Name, id) {
				got = append(got, n.Name)
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("Nodes lists\n %q, want\n %q", got, want)
		}
	})

	t.Run("a removed node is gone from the cluster, with its host or without", func(t *testing.T) {
		c := cluster(t)
		for _, reached := range []bool{true, false} {
			name := unique("node")
			_, host := node(t, c, orchestrator.NodeRequest{Name: name}, func(orchestrator.Progress) {})
			at := host
			if !reached {
				at = nil
			}
			if err := c.Orchestrator.RemoveNode(within(t), name, at, orchestrator.RemoveOptions{}, func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("RemoveNode, host reached %t: %v", reached, err)
			}
			if _, ok := nodeState(t, c.Orchestrator, name); ok {
				t.Errorf("Nodes has %s after its removal, host reached %t", name, reached)
			}
		}
	})

	t.Run("adding and removing a node tell each step as they start it, in order, and adding one tells how far it is as states of Installing and of WaitingForNode, each only of the step it started last, and no item", func(t *testing.T) {
		c := cluster(t)
		name := unique("node")
		var steps []orchestrator.Step
		var early, items []orchestrator.Progress
		states := map[orchestrator.Step]int{}
		tell := func(p orchestrator.Progress) {
			switch {
			case p.Item != "":
				items = append(items, p)
			case p.State == "":
				steps = append(steps, p.Step)
			case len(steps) == 0 || steps[len(steps)-1] != p.Step || p.Outcome != orchestrator.Waiting:
				early = append(early, p)
			default:
				states[p.Step]++
			}
		}
		_, host := node(t, c, orchestrator.NodeRequest{Name: name}, tell)
		if want := []orchestrator.Step{orchestrator.Installing, orchestrator.Starting, orchestrator.WaitingForNode}; !slices.Equal(steps, want) {
			t.Errorf("the steps of AddNode were %v, want Installing, Starting, WaitingForNode", steps)
		}
		if len(early) > 0 || len(items) > 0 {
			t.Errorf("AddNode told the states %+v of a step it hadn't started last, or with an outcome, and the items %+v, want none", early, items)
		}
		if states[orchestrator.Installing] == 0 || states[orchestrator.WaitingForNode] == 0 {
			t.Errorf("AddNode told %d states of Installing and %d of WaitingForNode, want one of each at least", states[orchestrator.Installing], states[orchestrator.WaitingForNode])
		}
		steps = nil
		if err := c.Orchestrator.RemoveNode(within(t), name, host, orchestrator.RemoveOptions{}, tell); err != nil {
			t.Fatalf("RemoveNode: %v", err)
		}
		if want := []orchestrator.Step{orchestrator.Draining, orchestrator.Uninstalling, orchestrator.Deleting}; !slices.Equal(steps, want) {
			t.Errorf("the steps of RemoveNode were %v, want Draining, Uninstalling, Deleting", steps)
		}
	})

	t.Run("removing a node tells items only of Draining, with a state, while it is the step started last, each ending as done, as moved, or as failed, and as failed only last and only by a removal that fails", func(t *testing.T) {
		c := cluster(t)
		id := unique("drained")
		deploy(t, c.Orchestrator, model.App{Project: project, Environment: environment, Name: id + "-a", Containers: []model.Container{{Name: "b", Image: "example.test/web:1", Replicas: 1}}})
		elsewhere := model.App{Project: project, Environment: "other", Name: id, Containers: []model.Container{{Name: "a-b", Image: "example.test/web:1", Replicas: 1}}}
		t.Cleanup(func() { c.Orchestrator.Remove(within(t), elsewhere.Ref(), func(orchestrator.Progress) {}) })
		if err := c.Orchestrator.Deploy(within(t), elsewhere, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy: %v", err)
		}
		told := func(interrupt bool) (map[string][]orchestrator.Outcome, error) {
			name := unique("node")
			_, host := node(t, c, orchestrator.NodeRequest{Name: name}, func(orchestrator.Progress) {})
			ctx, cancel := context.WithCancel(within(t))
			defer cancel()
			items := map[string][]orchestrator.Outcome{}
			last := orchestrator.Step(-1)
			err := c.Orchestrator.RemoveNode(ctx, name, host, orchestrator.RemoveOptions{}, func(p orchestrator.Progress) {
				if p.Item == "" {
					if p.State == "" {
						last = p.Step
					}
					return
				}
				if p.State == "" || p.Step != orchestrator.Draining || last != orchestrator.Draining {
					t.Errorf("RemoveNode told %+v after the step %v, want an item with a state, of Draining, while it is the step started last", p, last)
				}
				if (p.Outcome == orchestrator.Done) != (p.State == "moved") {
					t.Errorf("RemoveNode told %+v, want an item done as moved, and only then", p)
				}
				items[p.Item] = append(items[p.Item], p.Outcome)
				if interrupt {
					cancel()
				}
			})
			if _, there := nodeState(t, c.Orchestrator, name); there != (err != nil) && !interrupt {
				t.Errorf("RemoveNode returned %v, with the node there: %t", err, there)
			}
			return items, err
		}
		items, err := told(false)
		if err != nil {
			t.Fatalf("RemoveNode: %v", err)
		}
		for item, outcomes := range items {
			if slices.Contains(outcomes, orchestrator.Failed) || outcomes[len(outcomes)-1] != orchestrator.Done {
				t.Errorf("a removal that succeeded told %s as %v, want it done last and never failed", item, outcomes)
			}
		}
		items, err = told(true)
		for item, outcomes := range items {
			last := outcomes[len(outcomes)-1]
			if last == orchestrator.Waiting {
				t.Errorf("a removal that returned %v left %s waited for: %v", err, item, outcomes)
			}
			if failed := slices.Index(outcomes, orchestrator.Failed); failed >= 0 && (err == nil || failed != len(outcomes)-1) {
				t.Errorf("a removal that returned %v told %s as %v, want it failed only last, and only by a removal that fails", err, item, outcomes)
			}
		}
	})

	t.Run("a node isn't added under the name of a node the cluster has, which stays", func(t *testing.T) {
		c := cluster(t)
		name := unique("node")
		n, _ := node(t, c, orchestrator.NodeRequest{Name: name}, func(orchestrator.Progress) {})
		var steps []orchestrator.Step
		if err := c.Orchestrator.AddNode(within(t), c.Host(t), n, func(p orchestrator.Progress) { steps = append(steps, p.Step) }); err == nil {
			t.Error("AddNode under the name of a node the cluster has succeeded")
		}
		if _, ok := nodeState(t, c.Orchestrator, name); !ok || len(steps) != 0 {
			t.Errorf("after the refusal the cluster has the node: %t, and the steps told were %v", ok, steps)
		}
		for kind, badTLS := range map[string]*model.RegistryTLS{
			"missing cert and key": {CACert: []byte("ca")},
			"missing ca":           {ClientCert: []byte("cert"), ClientKey: []byte("key")},
			"missing key":          {CACert: []byte("ca"), ClientCert: []byte("cert")},
			"corrupt pem":          {CACert: []byte("not-pem"), ClientCert: []byte("not-pem"), ClientKey: []byte("not-pem")},
		} {
			var badSteps []orchestrator.Step
			badName := unique("badtls")
			badNode := model.Node{
				Name:           badName,
				PrivateAddress: netip.MustParseAddr("10.0.0.9"),
				Interface:      "eth0",
				MemoryMiB:      2048,
				RegistryTLS:    badTLS,
			}
			if err := c.Orchestrator.AddNode(within(t), c.Host(t), badNode, func(p orchestrator.Progress) { badSteps = append(badSteps, p.Step) }); err == nil || len(badSteps) != 0 {
				t.Errorf("AddNode with %s RegistryTLS: err=%v steps=%v, want refusal with no step told", kind, err, badSteps)
			}
			if _, ok := nodeState(t, c.Orchestrator, badName); ok {
				t.Errorf("AddNode with %s RegistryTLS registered node %s", kind, badName)
			}
		}
	})

	t.Run("removing a node the cluster doesn't have succeeds", func(t *testing.T) {
		o := cluster(t).Orchestrator
		var steps []orchestrator.Step
		if err := o.RemoveNode(within(t), unique("node"), nil, orchestrator.RemoveOptions{}, func(p orchestrator.Progress) { steps = append(steps, p.Step) }); err != nil {
			t.Errorf("RemoveNode: %v", err)
		}
		if len(steps) != 0 {
			t.Errorf("RemoveNode of a node that isn't there, without a host, told the steps %v", steps)
		}
	})

	t.Run("the console runs from its image, as none of the apps, and issues a token", func(t *testing.T) {
		o := cluster(t).Orchestrator
		image := "example.test/" + unique("console") + ":1"
		if err := o.RunConsole(within(t), model.ConsoleSpec{Image: image}, nil, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("RunConsole: %v", err)
		}
		all, err := o.Running(within(t))
		if err != nil {
			t.Fatalf("Running: %v", err)
		}
		if !slices.ContainsFunc(all, func(r model.Running) bool { return r.App == "" && r.Image == image }) {
			t.Errorf("Running has no container of the cluster's own from %s: %+v", image, all)
		}
		token, err := o.ConsoleToken(within(t))
		if err != nil || token == "" {
			t.Errorf("ConsoleToken: %q, %v, want a token", token, err)
		}
	})

	t.Run("the console is served at a host and no longer, and goes on running", func(t *testing.T) {
		o := cluster(t).Orchestrator
		image := "example.test/" + unique("console") + ":1"
		if err := o.RunConsole(within(t), model.ConsoleSpec{Image: image}, nil, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("RunConsole: %v", err)
		}
		runs := func() bool {
			all, err := o.Running(within(t))
			if err != nil {
				t.Fatalf("Running: %v", err)
			}
			return slices.ContainsFunc(all, func(r model.Running) bool { return r.App == "" && r.Image == image })
		}
		host := "console." + unique("c") + ".example.test"
		for _, at := range []string{host, host, "", ""} {
			if err := o.ServeConsoleAt(within(t), at); err != nil {
				t.Errorf("ServeConsoleAt(%q): %v", at, err)
			}
			if !runs() {
				t.Errorf("after ServeConsoleAt(%q) the console from %s doesn't run", at, image)
			}
		}
	})

	t.Run("the console isn't served at what is no host name, nor on an ended context", func(t *testing.T) {
		o := cluster(t).Orchestrator
		for _, host := range []string{"Console.example.test", "console.example.test`) || PathPrefix(`/", "console.example.test\n---", "console..example.test", "https://console.example.test", strings.Repeat("a", 64) + ".example.test"} {
			if err := o.ServeConsoleAt(within(t), host); err == nil {
				t.Errorf("ServeConsoleAt(%q): no error", host)
			}
		}
		ended, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("the operator interrupted")
		cancel(cause)
		if err := o.ServeConsoleAt(ended, "console.example.test"); !errors.Is(err, cause) {
			t.Errorf("ServeConsoleAt on an ended context: %v, want its cause", err)
		}
	})

	t.Run("routes claiming the console host or ACME challenge path are refused", func(t *testing.T) {
		o := cluster(t).Orchestrator
		domain := unique("dom") + ".example.test"
		name := unique("consoleclaim")
		removed(t, o, name)
		consoleClaim := model.App{
			Project: project, Environment: environment, Name: name, Domain: domain,
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
			Routes:     []model.Route{{Name: "site", Host: "console." + domain, Paths: []model.RoutePath{{Path: "/console", Container: "web"}}}},
		}
		wantConsole := "console." + domain + " is a host of the cluster's console already; give another host"
		if err := o.CheckOnCluster(within(t), consoleClaim); err == nil || !strings.Contains(err.Error(), wantConsole) {
			t.Errorf("CheckOnCluster(console host) = %v, want %q", err, wantConsole)
		}
		if err := o.Deploy(within(t), consoleClaim, func(orchestrator.Progress) {}); err == nil || !strings.Contains(err.Error(), wantConsole) {
			t.Errorf("Deploy(console host) = %v, want %q", err, wantConsole)
		}

		noDomainClaim := consoleClaim
		noDomainClaim.Domain = ""
		if err := o.CheckOnCluster(within(t), noDomainClaim); err != nil {
			t.Errorf("CheckOnCluster(console host without cluster domain) = %v, want nil", err)
		}
		deploy(t, o, noDomainClaim)
		wantReverse := "console." + domain + ", the console's host, is a host of " + ref(name).String() + " already"
		if err := o.ServeDefaultHostsUnder(within(t), domain); err == nil || !strings.Contains(err.Error(), wantReverse) {
			t.Errorf("ServeDefaultHostsUnder(%q) while app serves console host = %v, want %q", domain, err, wantReverse)
		}

		acmeClaim := model.App{
			Project: project, Environment: environment, Name: unique("acmeclaim"),
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
			Routes:     []model.Route{{Name: "site", Host: unique("acme") + ".example.test", Paths: []model.RoutePath{{Path: "/.well-known/acme-challenge", Container: "web"}}}},
		}
		if err := o.Check(acmeClaim); err == nil || !strings.Contains(err.Error(), "reserved for certificate validation") {
			t.Errorf("Check(acme challenge path) = %v, want reserved path refusal", err)
		}
	})

	t.Run("Exec validates context, command, targeting, and Ready handoff", func(t *testing.T) {
		o := cluster(t).Orchestrator

		readyCalls := 0
		ready := func() error {
			readyCalls++
			return nil
		}

		ended, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("operator interrupted")
		cancel(cause)
		if err := o.Exec(ended, ref(unique("ended")), orchestrator.ExecOptions{Command: []string{"true"}, Ready: ready}); !errors.Is(err, cause) {
			t.Errorf("Exec on ended context: %v, want %v", err, cause)
		}

		if err := o.Exec(within(t), ref(unique("nocmd")), orchestrator.ExecOptions{Ready: ready}); err == nil {
			t.Errorf("Exec with empty Command: want error")
		}

		if err := o.Exec(within(t), ref(unique("missing")), orchestrator.ExecOptions{Command: []string{"true"}, Ready: ready}); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("Exec on missing app: %v, want ErrNoApp", err)
		}

		cronOnly := model.App{
			Project: project, Environment: environment, Name: unique("crononly"),
			Cron: []model.Cron{{Name: "cleanup", Image: "example.test/c:1", Schedule: "0 3 * * *"}},
		}
		deploy(t, o, cronOnly)
		if err := o.Exec(within(t), cronOnly.Ref(), orchestrator.ExecOptions{Command: []string{"true"}, Ready: ready}); !errors.Is(err, orchestrator.ErrNoContainers) {
			t.Errorf("Exec on cron-only app: %v, want ErrNoContainers", err)
		}

		multi := shop(unique("execmulti"))
		deploy(t, o, multi)

		var amb *orchestrator.AmbiguousContainerError
		if err := o.Exec(within(t), multi.Ref(), orchestrator.ExecOptions{Command: []string{"true"}, Ready: ready}); !errors.As(err, &amb) || !slices.Equal(amb.Containers, []string{"web", "worker"}) {
			t.Errorf("Exec on multi-container without selector: %v, want AmbiguousContainerError [web worker]", err)
		}

		var unk *orchestrator.UnknownContainerError
		if err := o.Exec(within(t), multi.Ref(), orchestrator.ExecOptions{Container: "db", Command: []string{"true"}, Ready: ready}); !errors.As(err, &unk) || unk.Container != "db" || !slices.Equal(unk.Containers, []string{"web", "worker"}) {
			t.Errorf("Exec with unknown container: %v, want UnknownContainerError db [web worker]", err)
		}

		var instErr *orchestrator.InstanceError
		if err := o.Exec(within(t), multi.Ref(), orchestrator.ExecOptions{Instance: "no-such-instance", Command: []string{"true"}, Ready: ready}); !errors.As(err, &instErr) || instErr.Reason != orchestrator.InstanceNotFound {
			t.Errorf("Exec with unknown instance: %v, want InstanceNotFound", err)
		}

		if readyCalls != 0 {
			t.Errorf("Ready called %d times on failing calls, want 0", readyCalls)
		}

		if rs := running(t, o, multi.Name); len(rs) > 0 {
			var webInst string
			for _, r := range rs {
				if r.Container == "web" {
					webInst = r.Instance
					break
				}
			}
			if webInst != "" {
				var mismatch *orchestrator.InstanceError
				if err := o.Exec(within(t), multi.Ref(), orchestrator.ExecOptions{Container: "worker", Instance: webInst, Command: []string{"true"}, Ready: ready}); !errors.As(err, &mismatch) || mismatch.Reason != orchestrator.InstanceContainerMismatch {
					t.Errorf("Exec with mismatched instance: %v, want InstanceContainerMismatch", err)
				}
				if readyCalls != 0 {
					t.Errorf("Ready called %d times after mismatch, want 0", readyCalls)
				}
			}
		}

		if err := o.Exec(within(t), multi.Ref(), orchestrator.ExecOptions{Container: "web", Command: []string{"true"}, Ready: ready}); err != nil {
			t.Errorf("Exec on valid target: %v", err)
		}
		if readyCalls != 1 {
			t.Errorf("Ready called %d times on valid target, want 1", readyCalls)
		}

		readyErr := errors.New("terminal failed")
		if err := o.Exec(within(t), multi.Ref(), orchestrator.ExecOptions{Container: "web", Command: []string{"true"}, Ready: func() error { return readyErr }}); !errors.Is(err, readyErr) {
			t.Errorf("Exec when Ready fails: %v, want %v", err, readyErr)
		}
	})

	t.Run("a failed update deploy emits RollingBack and restores prior app state, while a failed first deploy leaves staged workloads inspectable without routes or cron jobs", func(t *testing.T) {
		o := cluster(t).Orchestrator

		firstName := unique("firstfail")
		removed(t, o, firstName)
		firstApp := model.App{
			Project: project, Environment: environment, Name: firstName,
			Containers: []model.Container{
				{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}},
			},
			Cron: []model.Cron{
				{Name: "nightly", Image: "example.test/cron:1", Schedule: "0 2 * * *"},
			},
			Routes: []model.Route{
				{Name: "site", Host: firstName + ".example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			},
		}
		firstCtx, cancelFirst := context.WithCancelCause(within(t))
		defer cancelFirst(nil)
		firstCause := errors.New("interrupted first deploy")
		var firstSteps []orchestrator.Progress
		err := o.Deploy(firstCtx, firstApp, func(p orchestrator.Progress) {
			firstSteps = append(firstSteps, p)
			if p.Step == orchestrator.WaitingForReady && p.Item != "" && p.Outcome == orchestrator.Waiting {
				cancelFirst(firstCause)
			}
		})
		if !errors.Is(err, firstCause) {
			t.Fatalf("failed first deploy returned %v, want %v", err, firstCause)
		}
		if slices.ContainsFunc(firstSteps, func(p orchestrator.Progress) bool { return p.Step == orchestrator.RollingBack }) {
			t.Errorf("failed first deploy emitted RollingBack: %+v", firstSteps)
		}
		gotFirst, ok := state(t, o, firstName)
		if !ok {
			t.Fatalf("failed first deploy left no inspectable app state")
		}
		if !slices.Equal(gotFirst.Containers, []string{"web"}) {
			t.Errorf("failed first deploy Containers = %q, want [web]", gotFirst.Containers)
		}
		if !slices.Equal(gotFirst.Volumes, []string{"data"}) {
			t.Errorf("failed first deploy Volumes = %q, want [data]", gotFirst.Volumes)
		}
		if len(gotFirst.Hosts) != 0 {
			t.Errorf("failed first deploy committed Hosts = %q, want empty", gotFirst.Hosts)
		}
		if len(gotFirst.Cron) != 0 {
			t.Errorf("failed first deploy committed Cron = %q, want empty", gotFirst.Cron)
		}

		updName := unique("updfail")
		v1 := model.App{
			Project: project, Environment: environment, Name: updName,
			Containers: []model.Container{
				{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1},
			},
			Cron: []model.Cron{
				{Name: "cleanup", Image: "example.test/cron:1", Schedule: "0 3 * * *"},
			},
			Routes: []model.Route{
				{Name: "site", Host: updName + ".example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			},
		}
		deploy(t, o, v1)

		v2 := model.App{
			Project: project, Environment: environment, Name: updName,
			Containers: []model.Container{
				{Name: "web", Image: "example.test/web:2", Port: 9090, Replicas: 1, Volumes: []model.Volume{{Name: "added", Path: "/added"}}},
				{Name: "worker", Image: "example.test/worker:2", Replicas: 1},
			},
			Cron: []model.Cron{
				{Name: "billing", Image: "example.test/cron:2", Schedule: "0 4 * * *"},
			},
			Routes: []model.Route{
				{Name: "site", Host: updName + "-v2.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			},
		}
		updCtx, cancelUpd := context.WithCancelCause(within(t))
		defer cancelUpd(nil)
		updCause := errors.New("interrupted update deploy")
		var updSteps []orchestrator.Progress
		err = o.Deploy(updCtx, v2, func(p orchestrator.Progress) {
			updSteps = append(updSteps, p)
			if p.Step == orchestrator.WaitingForReady && p.Item != "" && p.Outcome == orchestrator.Waiting {
				cancelUpd(updCause)
			}
		})
		if !errors.Is(err, updCause) {
			t.Fatalf("failed update deploy returned %v, want %v", err, updCause)
		}
		rbStart := slices.Index(updSteps, orchestrator.Progress{Step: orchestrator.RollingBack})
		rbDone := slices.Index(updSteps, orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Done})
		if rbStart < 0 || rbDone <= rbStart {
			t.Errorf("failed update deploy progress = %+v, want RollingBack start followed by Done", updSteps)
		}
		for i, p := range updSteps {
			if p.Step == orchestrator.WaitingForReady && p.Outcome == orchestrator.Failed && i > rbStart {
				t.Errorf("WaitingForReady item failure at %d came after RollingBack start at %d: %+v", i, rbStart, updSteps)
			}
		}
		gotUpd, ok := state(t, o, updName)
		if !ok {
			t.Fatalf("Apps lacks %s after rollback", updName)
		}
		if !slices.Equal(gotUpd.Containers, []string{"web"}) {
			t.Errorf("after rollback Containers = %q, want [web]", gotUpd.Containers)
		}
		if images := slices.Sorted(slices.Values(gotUpd.Images)); !slices.Equal(images, []string{"example.test/cron:1", "example.test/web:1"}) {
			t.Errorf("after rollback Images = %q, want v1 images", gotUpd.Images)
		}
		if !slices.Equal(gotUpd.Hosts, []string{updName + ".example.test"}) {
			t.Errorf("after rollback Hosts = %q, want v1 host", gotUpd.Hosts)
		}
		if !slices.Equal(gotUpd.Cron, []string{"cleanup"}) {
			t.Errorf("after rollback Cron = %q, want [cleanup]", gotUpd.Cron)
		}
		if !slices.Equal(gotUpd.Volumes, []string{"added"}) {
			t.Errorf("after rollback Volumes = %q, want [added] preserved", gotUpd.Volumes)
		}

		lockCh := make(chan struct{})
		lockCtx, cancelLock := context.WithCancelCause(orchestrator.WithLock(within(t), lockCh))
		defer cancelLock(nil)
		var lockSteps []orchestrator.Progress
		err = o.Deploy(lockCtx, v2, func(p orchestrator.Progress) {
			lockSteps = append(lockSteps, p)
			if p.Step == orchestrator.WaitingForReady && p.Item != "" && p.Outcome == orchestrator.Waiting {
				select {
				case <-lockCh:
				default:
					close(lockCh)
				}
				cancelLock(orchestrator.ErrLockLost)
			}
		})
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("lock-lost update deploy returned %v, want ErrLockLost", err)
		}
		if slices.ContainsFunc(lockSteps, func(p orchestrator.Progress) bool { return p.Step == orchestrator.RollingBack }) {
			t.Errorf("lock-lost update deploy emitted RollingBack: %+v", lockSteps)
		}
	})

	t.Run("Capabilities reports local storage and returns an independent deep clone", func(t *testing.T) {
		o := cluster(t).Orchestrator
		caps := o.Capabilities()
		if !slices.IsSortedFunc(caps.StorageProviders, func(a, b model.StorageProviderSpec) int {
			return cmp.Compare(a.Name, b.Name)
		}) {
			t.Errorf("Capabilities().StorageProviders not sorted by Name: %+v", caps.StorageProviders)
		}
		localIdx := slices.IndexFunc(caps.StorageProviders, func(p model.StorageProviderSpec) bool {
			return p.Name == "local" && p.BuiltIn
		})
		if localIdx < 0 {
			t.Fatalf("Capabilities().StorageProviders = %+v, want built-in local", caps.StorageProviders)
		}
		orig := make([]model.StorageProviderSpec, len(caps.StorageProviders))
		for i, sp := range caps.StorageProviders {
			orig[i] = sp.Clone()
		}
		caps.StorageProviders[0].Name = "mutated"
		for i := range caps.StorageProviders {
			for j := range caps.StorageProviders[i].ProviderOptions {
				caps.StorageProviders[i].ProviderOptions[j].Name = "mutated"
				if len(caps.StorageProviders[i].ProviderOptions[j].Allowed) > 0 {
					caps.StorageProviders[i].ProviderOptions[j].Allowed[0] = "mutated"
				}
			}
			for j := range caps.StorageProviders[i].BackendOptions {
				caps.StorageProviders[i].BackendOptions[j].Name = "mutated"
				if len(caps.StorageProviders[i].BackendOptions[j].Allowed) > 0 {
					caps.StorageProviders[i].BackendOptions[j].Allowed[0] = "mutated"
				}
			}
			for j := range caps.StorageProviders[i].Credentials {
				caps.StorageProviders[i].Credentials[j].Name = "mutated"
			}
			for j := range caps.StorageProviders[i].Volume.OptionOverrides {
				caps.StorageProviders[i].Volume.OptionOverrides[j].Option = "mutated"
				caps.StorageProviders[i].Volume.OptionOverrides[j].Bounds.DefaultSize = "mutated"
			}
		}
		if again := o.Capabilities().StorageProviders; !reflect.DeepEqual(again, orig) {
			t.Errorf("mutating Capabilities().StorageProviders leaked into backend:\n got %+v\nwant %+v", again, orig)
		}
	})

	t.Run("ClusterState reads live storage and domain and rejects ended context", func(t *testing.T) {
		o := cluster(t).Orchestrator
		ended, cancel := context.WithCancelCause(within(t))
		cause := errors.New("state canceled")
		cancel(cause)
		if _, err := o.ClusterState(ended); !errors.Is(err, cause) {
			t.Errorf("ClusterState on ended context = %v, want %v", err, cause)
		}

		initial, err := o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState: %v", err)
		}
		localIdx := slices.IndexFunc(initial.Storage, func(s model.StorageProviderState) bool { return s.Name == "local" })
		if localIdx < 0 || !initial.Storage[localIdx].Ready {
			t.Fatalf("ClusterState().Storage = %+v, want local with Ready=true", initial.Storage)
		}
		localBackendIdx := slices.IndexFunc(initial.Storage[localIdx].Backends, func(b model.StorageBackendState) bool { return b.Name == "local" })
		if localBackendIdx < 0 || !initial.Storage[localIdx].Backends[localBackendIdx].Ready {
			t.Fatalf("ClusterState().Storage[local].Backends = %+v, want local with Ready=true", initial.Storage[localIdx].Backends)
		}

		restoreHost := ""
		if initial.Domain != "" {
			restoreHost = "console." + initial.Domain
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if err := o.ServeConsoleAt(ctx, restoreHost); err != nil {
				t.Errorf("restoring console host %q: %v", restoreHost, err)
			}
		})

		domain := unique("cs") + ".example.test"
		if err := o.ServeConsoleAt(within(t), "console."+domain); err != nil {
			t.Fatalf("ServeConsoleAt: %v", err)
		}
		after, err := o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState after ServeConsoleAt: %v", err)
		}
		if after.Domain != domain {
			t.Errorf("ClusterState().Domain = %q, want %q", after.Domain, domain)
		}
		if err := o.ServeConsoleAt(within(t), ""); err != nil {
			t.Fatalf("ServeConsoleAt clear: %v", err)
		}
		cleared, err := o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState after clearing console host: %v", err)
		}
		if cleared.Domain != "" {
			t.Errorf("ClusterState().Domain after clear = %q, want empty", cleared.Domain)
		}
	})

	t.Run("ReconcileFeatures toggles metrics-server idempotently and enforces capabilities", func(t *testing.T) {
		o := cluster(t).Orchestrator
		initial, err := o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState: %v", err)
		}
		ended, cancel := context.WithCancelCause(within(t))
		cause := errors.New("features canceled")
		cancel(cause)
		toldEnded := false
		if err := o.ReconcileFeatures(ended, model.ClusterFeatures{MetricsServer: !initial.Features.MetricsServer}, func(orchestrator.Progress) { toldEnded = true }); !errors.Is(err, cause) || toldEnded {
			t.Errorf("ReconcileFeatures on ended context = %v (told=%t), want %v without telling", err, toldEnded, cause)
		}
		afterEnded, err := o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState after ended ReconcileFeatures: %v", err)
		}
		if !reflect.DeepEqual(afterEnded, initial) {
			t.Errorf("ended ReconcileFeatures mutated ClusterState from %+v to %+v", initial, afterEnded)
		}

		wantMetrics := model.ClusterFeatures{
			MetricsServer:        true,
			MetricsServerVersion: "v0.9.0",
		}
		if !o.Capabilities().MetricsServer {
			told := false
			if err := o.ReconcileFeatures(within(t), wantMetrics, func(orchestrator.Progress) { told = true }); err == nil || told {
				t.Errorf("ReconcileFeatures(MetricsServer: true) without capability = %v (told=%t), want error without telling", err, told)
			}
			return
		}

		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if err := o.ReconcileFeatures(ctx, initial.Features, func(orchestrator.Progress) {}); err != nil {
				t.Errorf("restoring features %+v: %v", initial.Features, err)
			}
		})

		for _, badVer := range []string{"", "v0.9.0+bad"} {
			toldInvalid := false
			if err := o.ReconcileFeatures(within(t), model.ClusterFeatures{MetricsServer: true, MetricsServerVersion: badVer}, func(orchestrator.Progress) { toldInvalid = true }); err == nil || toldInvalid {
				t.Errorf("ReconcileFeatures(invalid version %q) = %v (told=%t), want refusal without telling", badVer, err, toldInvalid)
			}
		}

		var enableEvents []orchestrator.Progress
		if err := o.ReconcileFeatures(within(t), wantMetrics, func(p orchestrator.Progress) {
			enableEvents = append(enableEvents, p)
		}); err != nil {
			t.Fatalf("ReconcileFeatures(enable): %v", err)
		}
		checkItemsDone(t, "ReconcileFeatures(enable)", enableEvents, true)
		st, err := o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState after enable: %v", err)
		}
		if !st.Features.MetricsServer || st.Features.MetricsServerVersion != wantMetrics.MetricsServerVersion {
			t.Errorf("ClusterState().Features = %+v, want %+v", st.Features, wantMetrics)
		}
		if err := o.ReconcileFeatures(within(t), wantMetrics, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("ReconcileFeatures(re-enable): %v", err)
		}

		var disableEvents []orchestrator.Progress
		if err := o.ReconcileFeatures(within(t), model.ClusterFeatures{MetricsServer: false}, func(p orchestrator.Progress) {
			disableEvents = append(disableEvents, p)
		}); err != nil {
			t.Fatalf("ReconcileFeatures(disable): %v", err)
		}
		checkItemsDone(t, "ReconcileFeatures(disable)", disableEvents, true)
		st, err = o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState after disable: %v", err)
		}
		if st.Features.MetricsServer || st.Features.MetricsServerVersion != "" {
			t.Errorf("ClusterState().Features = %+v after disable, want zero", st.Features)
		}
		toldRedisable := false
		if err := o.ReconcileFeatures(within(t), model.ClusterFeatures{MetricsServer: false}, func(orchestrator.Progress) { toldRedisable = true }); err != nil || toldRedisable {
			t.Fatalf("ReconcileFeatures(re-disable) = %v (told=%t), want nil without telling", err, toldRedisable)
		}
	})

	t.Run("ReconcileACME updates public clusters and no-ops on private-only clusters", func(t *testing.T) {
		o := cluster(t).Orchestrator
		pubNodes := []model.Node{{Name: "cp", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.2"), PublicAddress: netip.MustParseAddr("192.0.2.10")}}
		privNodes := []model.Node{
			{Name: "cp", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.2")},
			{Name: "w1", PrivateAddress: netip.MustParseAddr("10.0.0.3"), PublicAddress: netip.MustParseAddr("100.64.0.1")},
		}

		initial, err := o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState: %v", err)
		}
		ended, cancel := context.WithCancelCause(within(t))
		cause := errors.New("acme canceled")
		cancel(cause)
		toldEnded := false
		if err := o.ReconcileACME(ended, model.ACMEConfig{Email: "ended@example.test"}, pubNodes, func(orchestrator.Progress) { toldEnded = true }); !errors.Is(err, cause) || toldEnded {
			t.Errorf("ReconcileACME on ended context = %v (told=%t), want %v without telling", err, toldEnded, cause)
		}
		afterEnded, err := o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState after ended ReconcileACME: %v", err)
		}
		if !reflect.DeepEqual(afterEnded, initial) {
			t.Errorf("ended ReconcileACME mutated ClusterState from %+v to %+v", initial, afterEnded)
		}

		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if err := o.ReconcileACME(ctx, initial.ACME, pubNodes, func(orchestrator.Progress) {}); err != nil {
				t.Errorf("restoring ACME %+v: %v", initial.ACME, err)
			}
		})

		toldPriv := false
		if err := o.ReconcileACME(within(t), model.ACMEConfig{Email: "private@example.test"}, privNodes, func(orchestrator.Progress) { toldPriv = true }); err != nil || toldPriv {
			t.Errorf("ReconcileACME on private-only cluster = %v (told=%t), want nil without telling", err, toldPriv)
		}
		afterPriv, err := o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState after private no-op: %v", err)
		}
		if afterPriv.ACME != initial.ACME {
			t.Errorf("private-only ReconcileACME changed ClusterState().ACME from %+v to %+v", initial.ACME, afterPriv.ACME)
		}

		want := model.ACMEConfig{
			Email:  "ops@example.test",
			Server: "https://acme.example.test/directory",
			CA:     "-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----\n",
		}
		var acmeEvents []orchestrator.Progress
		if err := o.ReconcileACME(within(t), want, pubNodes, func(p orchestrator.Progress) {
			acmeEvents = append(acmeEvents, p)
		}); err != nil {
			t.Fatalf("ReconcileACME(public): %v", err)
		}
		checkItemsDone(t, "ReconcileACME(public)", acmeEvents, true)
		afterPub, err := o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState after public ReconcileACME: %v", err)
		}
		if afterPub.ACME != want {
			t.Errorf("ClusterState().ACME = %+v, want %+v", afterPub.ACME, want)
		}
	})

	t.Run("ReconcileStorage validates providers and backends dynamically from Capabilities", func(t *testing.T) {
		o := cluster(t).Orchestrator
		initial, err := o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState: %v", err)
		}
		ended, cancel := context.WithCancelCause(within(t))
		cause := errors.New("storage canceled")
		cancel(cause)
		toldEnded := false
		if err := o.ReconcileStorage(ended, model.StorageConfig{Default: "local"}, func(orchestrator.Progress) { toldEnded = true }); !errors.Is(err, cause) || toldEnded {
			t.Errorf("ReconcileStorage on ended context = %v (told=%t), want %v without telling", err, toldEnded, cause)
		}
		afterEnded, err := o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState after ended ReconcileStorage: %v", err)
		}
		if !reflect.DeepEqual(afterEnded, initial) {
			t.Errorf("ended ReconcileStorage mutated ClusterState from %+v to %+v", initial, afterEnded)
		}

		if len(initial.Storage) == 1 && initial.Storage[0].Name == "local" {
			for _, cfg := range []model.StorageConfig{
				{},
				{Default: "local"},
			} {
				if err := o.ReconcileStorage(within(t), cfg, func(orchestrator.Progress) {}); err != nil {
					t.Errorf("ReconcileStorage(%+v): %v", cfg, err)
				}
			}
		}

		refuseWithoutTelling := func(label string, cfg model.StorageConfig) {
			t.Helper()
			told := false
			err := o.ReconcileStorage(within(t), cfg, func(orchestrator.Progress) { told = true })
			if err == nil || told {
				t.Errorf("%s: ReconcileStorage = %v (told=%t), want error without telling", label, err, told)
			}
		}

		refuseWithoutTelling("unknown provider", model.StorageConfig{
			Default:   "unsupported-storage-xyz",
			Providers: []model.StorageProvider{{Name: "unsupported-storage-xyz", Backends: []model.StorageBackend{{Name: "unsupported-storage-xyz"}}}},
		})
		refuseWithoutTelling("unconfigured default", model.StorageConfig{
			Default: "missing-default",
		})

		validPEM := contractValidPEM(t)
		validOptionValue := func(opt model.StorageOptionSpec) string {
			if opt.Default != "" {
				return opt.Default
			}
			switch opt.Kind {
			case model.StorageOptionEnum:
				if len(opt.Allowed) > 0 {
					return opt.Allowed[0]
				}
				return "val"
			case model.StorageOptionURL:
				return "https://api.example.test/v1"
			case model.StorageOptionPEM:
				return validPEM
			default:
				return "val"
			}
		}
		baseValidProvider := func(sp model.StorageProviderSpec) model.StorageProvider {
			p := model.StorageProvider{
				Name:        sp.Name,
				Options:     map[string]string{},
				Credentials: map[string]string{},
				Backends:    []model.StorageBackend{{Name: sp.Name, Options: map[string]string{}}},
			}
			if sp.Versioned {
				p.Version = "v1.0.0"
			}
			provOptByName := make(map[string]model.StorageOptionSpec, len(sp.ProviderOptions))
			for _, opt := range sp.ProviderOptions {
				provOptByName[opt.Name] = opt
			}
			for _, opt := range sp.ProviderOptions {
				if !opt.Required {
					continue
				}
				p.Options[opt.Name] = validOptionValue(opt)
				if opt.RequiresOption != "" && p.Options[opt.RequiresOption] == "" {
					if req, ok := provOptByName[opt.RequiresOption]; ok {
						p.Options[opt.RequiresOption] = validOptionValue(req)
					} else {
						p.Options[opt.RequiresOption] = "val"
					}
				}
			}
			backOptByName := make(map[string]model.StorageOptionSpec, len(sp.BackendOptions))
			for _, opt := range sp.BackendOptions {
				backOptByName[opt.Name] = opt
			}
			for _, opt := range sp.BackendOptions {
				if opt.Default != "" || opt.Required {
					p.Backends[0].Options[opt.Name] = validOptionValue(opt)
					if opt.RequiresOption != "" && p.Backends[0].Options[opt.RequiresOption] == "" && p.Options[opt.RequiresOption] == "" {
						if req, ok := backOptByName[opt.RequiresOption]; ok {
							p.Backends[0].Options[opt.RequiresOption] = validOptionValue(req)
						} else if req, ok := provOptByName[opt.RequiresOption]; ok {
							p.Options[opt.RequiresOption] = validOptionValue(req)
						}
					}
				}
			}
			for _, cred := range sp.Credentials {
				if cred.Required {
					p.Credentials[cred.Name] = "tok"
				}
			}
			return p
		}

		for _, sp := range o.Capabilities().StorageProviders {
			if sp.BuiltIn {
				continue
			}
			refuseWithoutTelling(sp.Name+"/default without provider", model.StorageConfig{
				Default: sp.Name,
			})
			valid := baseValidProvider(sp)
			refuseWithoutTelling(sp.Name+"/duplicate provider", model.StorageConfig{
				Default:   "local",
				Providers: []model.StorageProvider{valid.Clone(), valid.Clone()},
			})
			noBackends := valid.Clone()
			noBackends.Backends = nil
			refuseWithoutTelling(sp.Name+"/empty backends", model.StorageConfig{
				Default:   "local",
				Providers: []model.StorageProvider{noBackends},
			})
			dupBackend := valid.Clone()
			dupBackend.Backends = []model.StorageBackend{{Name: sp.Name}, {Name: sp.Name}}
			refuseWithoutTelling(sp.Name+"/duplicate backend", model.StorageConfig{
				Default:   "local",
				Providers: []model.StorageProvider{dupBackend},
			})
			reservedBackend := valid.Clone()
			reservedBackend.Backends = []model.StorageBackend{{Name: "local"}}
			refuseWithoutTelling(sp.Name+"/reserved local backend", model.StorageConfig{
				Default:   "local",
				Providers: []model.StorageProvider{reservedBackend},
			})
			if sp.Versioned {
				for _, badVer := range []string{"", "v1.0.0+bad"} {
					bad := valid.Clone()
					bad.Version = badVer
					refuseWithoutTelling(sp.Name+"/bad version "+badVer, model.StorageConfig{
						Default:   "local",
						Providers: []model.StorageProvider{bad},
					})
				}
			}
			for _, cred := range sp.Credentials {
				if !cred.Required {
					continue
				}
				bad := valid.Clone()
				delete(bad.Credentials, cred.Name)
				refuseWithoutTelling(sp.Name+"/missing cred "+cred.Name, model.StorageConfig{
					Default:   "local",
					Providers: []model.StorageProvider{bad},
				})
			}
			provOptByName := make(map[string]model.StorageOptionSpec, len(sp.ProviderOptions))
			for _, opt := range sp.ProviderOptions {
				provOptByName[opt.Name] = opt
			}
			for _, opt := range sp.ProviderOptions {
				switch opt.Kind {
				case model.StorageOptionEnum:
					bad := valid.Clone()
					bad.Options[opt.Name] = "invalid-enum-xyz"
					refuseWithoutTelling(sp.Name+"/bad provider enum "+opt.Name, model.StorageConfig{
						Default:   "local",
						Providers: []model.StorageProvider{bad},
					})
				case model.StorageOptionURL:
					bad := valid.Clone()
					bad.Options[opt.Name] = "http://127.0.0.1:8080"
					refuseWithoutTelling(sp.Name+"/bad provider url "+opt.Name, model.StorageConfig{
						Default:   "local",
						Providers: []model.StorageProvider{bad},
					})
				case model.StorageOptionPEM:
					bad := valid.Clone()
					if opt.RequiresOption != "" {
						if req, ok := provOptByName[opt.RequiresOption]; ok {
							bad.Options[opt.RequiresOption] = validOptionValue(req)
						} else {
							bad.Options[opt.RequiresOption] = "https://api.example.test/v1"
						}
					}
					bad.Options[opt.Name] = "not-a-pem"
					refuseWithoutTelling(sp.Name+"/bad provider pem "+opt.Name, model.StorageConfig{
						Default:   "local",
						Providers: []model.StorageProvider{bad},
					})
				}
				if opt.RequiresOption != "" {
					bad := valid.Clone()
					delete(bad.Options, opt.RequiresOption)
					bad.Options[opt.Name] = validOptionValue(opt)
					refuseWithoutTelling(sp.Name+"/missing requires "+opt.RequiresOption, model.StorageConfig{
						Default:   "local",
						Providers: []model.StorageProvider{bad},
					})
				}
			}
			for _, opt := range sp.BackendOptions {
				switch opt.Kind {
				case model.StorageOptionEnum:
					bad := valid.Clone()
					bad.Backends[0].Options[opt.Name] = "invalid-enum-xyz"
					refuseWithoutTelling(sp.Name+"/bad backend enum "+opt.Name, model.StorageConfig{
						Default:   "local",
						Providers: []model.StorageProvider{bad},
					})
				case model.StorageOptionURL:
					bad := valid.Clone()
					bad.Backends[0].Options[opt.Name] = "http://127.0.0.1:8080"
					refuseWithoutTelling(sp.Name+"/bad backend url "+opt.Name, model.StorageConfig{
						Default:   "local",
						Providers: []model.StorageProvider{bad},
					})
				case model.StorageOptionPEM:
					bad := valid.Clone()
					bad.Backends[0].Options[opt.Name] = "not-a-pem"
					refuseWithoutTelling(sp.Name+"/bad backend pem "+opt.Name, model.StorageConfig{
						Default:   "local",
						Providers: []model.StorageProvider{bad},
					})
				}
				if opt.RequiresOption != "" {
					bad := valid.Clone()
					delete(bad.Options, opt.RequiresOption)
					delete(bad.Backends[0].Options, opt.RequiresOption)
					bad.Backends[0].Options[opt.Name] = validOptionValue(opt)
					refuseWithoutTelling(sp.Name+"/backend missing requires "+opt.RequiresOption, model.StorageConfig{
						Default:   "local",
						Providers: []model.StorageProvider{bad},
					})
				}
			}
		}

		afterBad, err := o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState after refused ReconcileStorage: %v", err)
		}
		if !reflect.DeepEqual(afterBad.Storage, initial.Storage) {
			t.Errorf("refused ReconcileStorage mutated Storage from %+v to %+v", initial.Storage, afterBad.Storage)
		}
	})

	t.Run("CheckOnCluster and Deploy guard volume storage backends, bounds, rolling, shrink, and resize", func(t *testing.T) {
		o := cluster(t).Orchestrator
		env := unique("volguard")
		mkApp := func(name, storage, size string, strategy model.DeployStrategy) model.App {
			var sizeBytes int64
			if size != "" {
				sizeBytes, _ = model.ParseVolumeSize(size)
			}
			app := model.App{
				Project:     "acme",
				Environment: env,
				Name:        name,
				Containers: []model.Container{{
					Name:     "web",
					Image:    "nginx:1",
					Replicas: 1,
					Strategy: strategy,
					Volumes:  []model.Volume{{Name: "data", Path: "/data"}},
				}},
			}
			if storage != "" || size != "" {
				app.VolumeSpecs = []model.VolumeSpec{{Name: "data", Storage: storage, SizeRaw: size, SizeBytes: sizeBytes}}
			}
			return app
		}

		if err := o.CheckOnCluster(within(t), mkApp("bad-backend", "unknown-backend", "10Gi", model.StrategyDefault)); err == nil {
			t.Errorf("CheckOnCluster accepted unknown storage backend")
		}

		st, err := o.ClusterState(within(t))
		if err != nil {
			t.Fatalf("ClusterState: %v", err)
		}

		specsByName := map[string]model.StorageProviderSpec{}
		for _, sp := range o.Capabilities().StorageProviders {
			specsByName[sp.Name] = sp
		}

		var liveProv *model.StorageProviderState
		var liveBackend *model.StorageBackendState
		for i := range st.Storage {
			if st.Storage[i].Name == "local" || !st.Storage[i].Ready {
				continue
			}
			for j := range st.Storage[i].Backends {
				if st.Storage[i].Backends[j].Ready {
					liveProv = &st.Storage[i]
					liveBackend = &st.Storage[i].Backends[j]
					break
				}
			}
			if liveBackend != nil {
				break
			}
		}

		for _, sp := range o.Capabilities().StorageProviders {
			if sp.BuiltIn {
				continue
			}
			enabled := slices.ContainsFunc(st.Storage, func(p model.StorageProviderState) bool {
				return p.Name == sp.Name && p.Ready
			})
			if !enabled {
				if err := o.CheckOnCluster(within(t), mkApp("disabled-"+sp.Name, sp.Name, "10Gi", model.StrategyDefault)); err == nil {
					t.Errorf("CheckOnCluster accepted %s volume before provider is enabled", sp.Name)
				}
			}
		}

		localApp := mkApp("local-vol", "local", "2Gi", model.StrategyDefault)
		if err := o.CheckOnCluster(within(t), localApp); err != nil {
			t.Fatalf("CheckOnCluster(local 2Gi): %v", err)
		}
		if err := o.Deploy(within(t), localApp, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy(local 2Gi): %v", err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			_ = o.Remove(ctx, localApp.Ref(), func(orchestrator.Progress) {})
		})
		apps, err := o.Apps(within(t))
		if err != nil {
			t.Fatalf("Apps: %v", err)
		}
		idx := slices.IndexFunc(apps, func(a model.AppState) bool { return a.Ref() == localApp.Ref() })
		if idx < 0 {
			t.Fatalf("Apps missing %s", localApp.Ref())
		}
		wantLocalSpec := []model.VolumeSpec{{Name: "data", Storage: "local", SizeRaw: "2Gi", SizeBytes: 2 << 30}}
		if !slices.Equal(apps[idx].VolumeSpecs, wantLocalSpec) {
			t.Errorf("Apps.VolumeSpecs = %+v, want %+v", apps[idx].VolumeSpecs, wantLocalSpec)
		}
		if err := o.CheckOnCluster(within(t), mkApp("local-vol", "local", "1Gi", model.StrategyDefault)); err == nil {
			t.Errorf("CheckOnCluster accepted local volume shrink 2Gi -> 1Gi")
		}
		if err := o.CheckOnCluster(within(t), mkApp("local-vol", "local", "4Gi", model.StrategyDefault)); err == nil {
			t.Errorf("CheckOnCluster accepted local volume grow 2Gi -> 4Gi")
		}

		if liveBackend == nil {
			return
		}
		backendName := liveBackend.Name
		volCaps := specsByName[liveProv.Name].VolumeCapabilitiesFor(liveBackend.Options)
		defSize := volCaps.Bounds.DefaultSize
		if defSize == "" {
			defSize = "10Gi"
		}

		if err := o.CheckOnCluster(within(t), mkApp("local-vol", backendName, "2Gi", model.StrategyRolling)); err == nil || !strings.Contains(err.Error(), "volumes.data.storage: local") {
			t.Errorf("CheckOnCluster(local -> %s) = %v, want storage-backend mismatch with pin hint", backendName, err)
		}
		if volCaps.Bounds.MinUnits > 1 {
			tooSmall := "1Gi"
			if volCaps.Bounds.UnitRule == model.SizeUnitGB {
				tooSmall = "1G"
			}
			if err := o.CheckOnCluster(within(t), mkApp("dyn-vol", backendName, tooSmall, model.StrategyDefault)); err == nil {
				t.Errorf("CheckOnCluster accepted %s < min units", tooSmall)
			}
		}
		if volCaps.Movable {
			if err := o.CheckOnCluster(within(t), mkApp("dyn-vol", backendName, defSize, model.StrategyRolling)); err == nil {
				t.Errorf("CheckOnCluster accepted rolling: true with movable %s volume", backendName)
			}
		}

		dynApp := mkApp("dyn-vol", backendName, defSize, model.StrategyDefault)
		if err := o.Deploy(within(t), dynApp, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy(%s %s): %v", backendName, defSize, err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			_ = o.Remove(ctx, dynApp.Ref(), func(orchestrator.Progress) {})
		})

		if volCaps.Resize != model.ResizeNone {
			baseBytes, _ := model.ParseVolumeSize(defSize)
			grownRaw := model.FormatVolumeSize(baseBytes * 2)
			dynGrown := mkApp("dyn-vol", backendName, grownRaw, model.StrategyDefault)
			if err := o.CheckOnCluster(within(t), dynGrown); err != nil {
				t.Fatalf("CheckOnCluster(%s %s -> %s): %v", backendName, defSize, grownRaw, err)
			}
			if err := o.Deploy(within(t), dynGrown, func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("Deploy(%s %s -> %s): %v", backendName, defSize, grownRaw, err)
			}
			apps2, err := o.Apps(within(t))
			if err != nil {
				t.Fatalf("Apps after resize: %v", err)
			}
			idx2 := slices.IndexFunc(apps2, func(a model.AppState) bool { return a.Ref() == dynApp.Ref() })
			wantGrown := []model.VolumeSpec{{Name: "data", Storage: backendName, SizeRaw: grownRaw, SizeBytes: baseBytes * 2}}
			if idx2 < 0 || !slices.Equal(apps2[idx2].VolumeSpecs, wantGrown) {
				t.Errorf("Apps after resize = %+v, want VolumeSpecs %+v", apps2, wantGrown)
			}
			if err := o.CheckOnCluster(within(t), dynApp); err == nil {
				t.Errorf("CheckOnCluster accepted %s shrink %s -> %s", backendName, grownRaw, defSize)
			}
		}
	})

	t.Run("App reads one app's full state matching Apps and returns ErrNoApp when absent or removed", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("single")
		otherName := unique("other")
		cronName := unique("crononly")
		appRef := ref(name)
		for _, badRef := range []model.AppRef{
			appRef,
			{},
			{Project: "", Environment: environment, Name: name},
			{Project: project, Environment: "", Name: name},
			{Project: project, Environment: environment, Name: ""},
			{Project: "moostack", Environment: "system", Name: name},
			{Project: "../system", Environment: "prod", Name: name},
		} {
			if _, err := o.App(within(t), badRef); !errors.Is(err, orchestrator.ErrNoApp) {
				t.Errorf("App(%+v) = %v, want ErrNoApp", badRef, err)
			}
		}

		app := model.App{
			Project: project, Environment: environment, Name: name,
			Containers: []model.Container{
				{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1, Volumes: []model.Volume{{Name: "data", Path: "/data"}}},
			},
			Cron: []model.Cron{
				{Name: "nightly", Schedule: "0 2 * * *", Image: "example.test/cron:1", Command: []string{"run"}, Volumes: []model.Volume{{Name: "data", Path: "/data"}}},
			},
			Routes: []model.Route{
				{Name: "site", Host: name + ".example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			},
			VolumeSpecs: []model.VolumeSpec{
				{Name: "data", Storage: "local", SizeRaw: "1Gi", SizeBytes: 1 << 30},
			},
		}
		deploy(t, o, app)
		deploy(t, o, shop(otherName))

		got, err := o.App(within(t), appRef)
		if err != nil {
			t.Fatalf("App(%s): %v", appRef, err)
		}
		want, ok := state(t, o, name)
		if !ok {
			t.Fatalf("Apps missing %s", name)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("App(%s) =\n%+v\nwant same as Apps:\n%+v", appRef, got, want)
		}

		got.Containers[0] = "mutated"
		got.Cron[0] = "mutated"
		got.Volumes[0] = "mutated"
		got.VolumeSpecs[0].Storage = "mutated"
		got.Images[0] = "mutated"
		got.Hosts[0] = "mutated"
		again, err := o.App(within(t), appRef)
		if err != nil || !reflect.DeepEqual(again, want) {
			t.Errorf("App(%s) after mutating returned slices = %+v, %v; want %+v", appRef, again, err, want)
		}

		cause := errors.New("app-read-canceled")
		cctx, cancel := context.WithCancelCause(within(t))
		cancel(cause)
		if _, err := o.App(cctx, appRef); !errors.Is(err, cause) {
			t.Errorf("App(canceled with cause) = %v, want %v", err, cause)
		}

		if _, err := o.App(within(t), model.AppRef{Project: project, Environment: "staging", Name: name}); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("App(other environment) = %v, want ErrNoApp", err)
		}

		droppedVol := app
		droppedVol.Containers = []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1}}
		droppedVol.Cron = nil
		droppedVol.VolumeSpecs = nil
		if err := o.Deploy(within(t), droppedVol, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy(dropped volume): %v", err)
		}
		gotRetained, err := o.App(within(t), appRef)
		if err != nil {
			t.Fatalf("App(retained volume): %v", err)
		}
		wantRetained, ok := state(t, o, name)
		if !ok || !reflect.DeepEqual(gotRetained, wantRetained) || !slices.Contains(gotRetained.Volumes, "data") {
			t.Errorf("App(retained volume) = %+v, want parity with Apps %+v including data", gotRetained, wantRetained)
		}

		cronOnly := model.App{
			Project: project, Environment: environment, Name: cronName,
			Cron: []model.Cron{{Name: "job", Schedule: "0 1 * * *", Image: "example.test/job:1"}},
		}
		deploy(t, o, cronOnly)
		gotCron, err := o.App(within(t), cronOnly.Ref())
		if err != nil {
			t.Fatalf("App(cron-only): %v", err)
		}
		wantCron, ok := state(t, o, cronName)
		if !ok || !reflect.DeepEqual(gotCron, wantCron) || gotCron.Want != 0 || gotCron.Ready != 0 {
			t.Errorf("App(cron-only) = %+v, want parity with Apps %+v (0/0)", gotCron, wantCron)
		}

		if err := o.Remove(within(t), appRef, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove(%s): %v", appRef, err)
		}
		if _, err := o.App(within(t), appRef); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("App(after remove) = %v, want ErrNoApp", err)
		}
	})
}

func contractValidPEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate test key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "contract-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create test cert: %v", err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func checkItemsDone(t *testing.T, label string, events []orchestrator.Progress, requireProgress bool) {
	t.Helper()
	hasStep := false
	doneItems := 0
	waiting := map[string]bool{}
	for _, p := range events {
		if p.Item == "" {
			hasStep = true
			continue
		}
		switch p.Outcome {
		case orchestrator.Waiting:
			waiting[p.Item] = true
		case orchestrator.Done:
			delete(waiting, p.Item)
			doneItems++
		case orchestrator.Failed:
			t.Errorf("%s told Failed for item %q on a succeeding call", label, p.Item)
			delete(waiting, p.Item)
		}
	}
	if len(waiting) > 0 {
		t.Errorf("%s left items waiting without Done: %v", label, waiting)
	}
	if requireProgress && (!hasStep || doneItems == 0) {
		t.Errorf("%s reported insufficient progress (hasStep=%t, doneItems=%d): %+v", label, hasStep, doneItems, events)
	}
}
