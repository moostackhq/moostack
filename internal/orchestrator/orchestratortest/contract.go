package orchestratortest

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"errors"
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
		return model.App{Project: project, Environment: environment, Name: name, Containers: []model.Container{
			{Name: "web", Image: "example.test/web:1", Port: 8080, Hosts: []string{name + ".example.test"}, Replicas: 2},
			{Name: "worker", Image: "example.test/worker:1", Command: []string{"work"}, Replicas: 1},
		}}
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

	t.Run("Apps lists an app's containers and volumes, including volumes kept across redeploys", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("vols")
		app := model.App{Project: project, Environment: environment, Name: name, Containers: []model.Container{
			{Name: "web", Image: "example.test/web:1", Replicas: 1},
			{Name: "db", Image: "example.test/db:1", Replicas: 1, Volumes: []model.Volume{{Name: "zdata", Path: "/zdata"}, {Name: "adata", Path: "/adata"}}},
		}}
		deploy(t, o, app)
		got, ok := state(t, o, name)
		if !ok {
			t.Fatalf("Apps lacks %s after its deploy", name)
		}
		if !slices.Equal(got.Containers, []string{"db", "web"}) {
			t.Errorf("Containers = %q, want [db web]", got.Containers)
		}
		if !slices.Equal(got.Volumes, []string{"db-adata", "db-zdata"}) {
			t.Errorf("Volumes = %q, want [db-adata db-zdata]", got.Volumes)
		}
		app.Containers = []model.Container{{Name: "web", Image: "example.test/web:2", Replicas: 1}}
		deploy(t, o, app)
		got, ok = state(t, o, name)
		if !ok {
			t.Fatalf("Apps lacks %s after redeploy", name)
		}
		if !slices.Equal(got.Containers, []string{"web"}) {
			t.Errorf("Containers after redeploy = %q, want [web]", got.Containers)
		}
		if !slices.Equal(got.Volumes, []string{"db-adata", "db-zdata"}) {
			t.Errorf("Volumes after redeploy = %q, want [db-adata db-zdata]", got.Volumes)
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

	t.Run("a deploy removes the container the app no longer has, and its host", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("dropped")
		app := shop(name)
		deploy(t, o, app)
		app.Containers = app.Containers[1:]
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
		if err := o.RunConsole(within(t), "example.test/"+unique("console")+":1", nil, tell); err != nil {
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
		_, apps := o.Apps(ctx)
		_, all := o.Running(ctx)
		_, nodes := o.Nodes(ctx)
		_, token := o.ConsoleToken(ctx)
		_, has := hasEnvironment(o, ctx, project, environment)
		for method, err := range map[string]error{
			"Environment":    has,
			"Certificate":    o.Certificate(ctx, ref(there), []string{there + ".example.test"}, func(orchestrator.Progress) {}),
			"CheckOnCluster": o.CheckOnCluster(ctx, shop(name)),
			"Logs":           o.Logs(ctx, ref(there), orchestrator.LogOptions{}, &bytes.Buffer{}),
			"ContainerLogs":  o.ContainerLogs(ctx, running(t, o, there)[0].ID, orchestrator.LogOptions{}, &bytes.Buffer{}),
			"Apps":           apps,
			"Running":        all,
			"Nodes":          nodes,
			"RunConsole":     o.RunConsole(ctx, "example.test/console:1", nil, func(orchestrator.Progress) {}),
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
		app.Containers[0].DefaultHost = true
		app.Containers = append(app.Containers, model.Container{Name: "api", Image: "example.test/api:1", Port: 8080, Replicas: 1})
		return app
	}
	served := func(t *testing.T, o orchestrator.Orchestrator, app string) []string {
		t.Helper()
		got, ok := state(t, o, app)
		if !ok {
			t.Fatalf("Apps lacks %s", app)
		}
		return slices.Sorted(slices.Values(got.Hosts))
	}

	t.Run("under a cluster domain the container that asks for a default host is served at it and at its own host, with a certificate for each, waited for in one call that tells each host until it is issued, and no other container is", func(t *testing.T) {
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

	t.Run("a default host is refused for a container without a port, and when its label is longer than 63 characters", func(t *testing.T) {
		o := cluster(t).Orchestrator
		app := func(name string, port int) model.App {
			return model.App{Project: project, Environment: environment, Name: name, Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: port, DefaultHost: true, Replicas: 1}}}
		}
		long := unique(strings.Repeat("a", 50))
		for why, c := range map[string]struct {
			app  model.App
			want string
		}{
			"no port":                  {app(unique("portless"), 0), "default host"},
			"a label of 64 characters": {app(long+"1", 8080), long + "1-web"},
		} {
			removed(t, o, c.app.Name)
			for call, err := range map[string]error{
				"Check":          o.Check(c.app),
				"CheckOnCluster": o.CheckOnCluster(within(t), c.app),
				"Deploy":         o.Deploy(within(t), c.app, func(orchestrator.Progress) {}),
			} {
				var ve *model.ValidationError
				if err == nil || !strings.Contains(err.Error(), c.want) || (why == "no port" && (!errors.As(err, &ve) || ve.Field != model.FieldDefaultHost)) {
					t.Errorf("%s with %s: %v, want a refusal that names %s", call, why, err, c.want)
				}
			}
			if _, ok := state(t, o, c.app.Name); ok {
				t.Errorf("Apps has %s, refused for %s", c.app.Name, why)
			}
		}
	})

	t.Run("a default host that is another app's is refused before anything is built and by a deploy, with or without a cluster domain, and nothing changes", func(t *testing.T) {
		o := cluster(t).Orchestrator
		id, domain := unique("taken"), unique("c")+".example.test"
		one := func(app, container string, hosts []string, asks bool) model.App {
			return model.App{Project: project, Environment: environment, Name: app, Domain: domain, Containers: []model.Container{{Name: container, Image: "example.test/web:1", Port: 8080, Hosts: hosts, DefaultHost: asks, Replicas: 1}}}
		}
		first, second := one(id+"-a", "b", nil, true), one(id, "a-b", nil, true)
		holder, asker := one(id+"-holder", "web", []string{"extra." + domain, id + "-asker-web." + domain}, false), one(id+"-asker", "web", nil, true)
		shared := one(id+"-shared", "web", []string{"one." + id + ".example.test", "two." + id + ".example.test"}, false)
		shared.Domain = ""
		taker := one(id+"-taker", "web", []string{"free." + id + ".example.test", "two." + id + ".example.test"}, false)
		taker.Domain = ""
		for why, c := range map[string]struct {
			there, refused model.App
			names          string
		}{
			"the label of another app's container, under a domain":       {first, second, id + "-a-b"},
			"the host of another app's container":                        {holder, asker, id + "-asker-web." + domain},
			"a host that is the default host of another app's container": {asker, holder, id + "-asker-web." + domain},
			"a custom host already served by another app":                {shared, taker, "two." + id + ".example.test"},
		} {
			deploy(t, o, c.there)
			before, _ := state(t, o, c.there.Name)
			deploy(t, o, one(c.refused.Name, "plain", nil, false))
			was, _ := state(t, o, c.refused.Name)
			var steps []orchestrator.Step
			for call, err := range map[string]error{
				"CheckOnCluster": o.CheckOnCluster(within(t), c.refused),
				"Deploy":         o.Deploy(within(t), c.refused, func(p orchestrator.Progress) { steps = append(steps, p.Step) }),
			} {
				if err == nil || !strings.Contains(err.Error(), "containers: "+c.refused.Containers[0].Name+": ") || !strings.Contains(err.Error(), c.there.Name) || !strings.Contains(err.Error(), c.names) {
					t.Errorf("%s of %s: %v, want a refusal of the container %s that names %s and %s", call, why, err, c.refused.Containers[0].Name, c.there.Name, c.names)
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

		quiet := one(first.Name, first.Containers[0].Name, nil, false)
		quiet.Environment = "other"
		t.Cleanup(func() { o.Remove(within(t), quiet.Ref(), func(orchestrator.Progress) {}) })
		if err := o.Deploy(within(t), quiet, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy: %v", err)
		}
		if err := o.CheckOnCluster(within(t), second); err != nil {
			t.Errorf("CheckOnCluster of a label that a container of an app of another environment would have, if it asked: %v", err)
		}
		deploy(t, o, second)
		if err := o.CheckOnCluster(within(t), quiet); err != nil {
			t.Errorf("CheckOnCluster of a container that asks for nothing, whose label a container of an app of another environment has: %v", err)
		}
		if err := o.Deploy(within(t), quiet, func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Deploy of that container: %v", err)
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
			t.Errorf("CheckOnCluster of the label of another app's container, without a domain: %v, want an error that names %s-a-b", err, id)
		}
		if err := o.CheckOnCluster(within(t), asker); err != nil {
			t.Errorf("CheckOnCluster of a default host that would be another app's host under a domain, without one: %v", err)
		}
	})

	t.Run("a container with multiple custom hosts is served at all of them, allows redeploying or moving hosts within the same app, and blocks other apps until released", func(t *testing.T) {
		o := cluster(t).Orchestrator
		first := unique("multi")
		second := unique("other")
		h1, h2 := "a."+first+".example.test", "b."+first+".example.test"
		app1 := model.App{
			Project: project, Environment: environment, Name: first,
			Containers: []model.Container{
				{Name: "web", Image: "example.test/web:1", Port: 8080, Hosts: []string{h1, h2}, Replicas: 1},
				{Name: "api", Image: "example.test/web:1", Port: 8080, Replicas: 1},
			},
		}
		deploy(t, o, app1)
		if got, want := served(t, o, first), []string{h1, h2}; !slices.Equal(got, want) {
			t.Fatalf("Apps hosts = %v, want %v", got, want)
		}
		if err := o.Certificate(within(t), ref(first), []string{h1, h2}, func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Certificate for multiple hosts on one container: %v", err)
		}
		app1.Containers[0].Hosts = []string{h1}
		app1.Containers[1].Hosts = []string{h2}
		if err := o.CheckOnCluster(within(t), app1); err != nil {
			t.Errorf("CheckOnCluster moving host between containers of same app: %v", err)
		}
		deploy(t, o, app1)
		app2 := model.App{
			Project: project, Environment: "other", Name: second,
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 8080, Hosts: []string{"free." + second + ".example.test", h2}, Replicas: 1}},
		}
		if err := o.CheckOnCluster(within(t), app2); err == nil || !strings.Contains(err.Error(), h2) || !strings.Contains(err.Error(), first) {
			t.Errorf("CheckOnCluster from another environment claiming %s: %v", h2, err)
		}
		if err := o.Deploy(within(t), app2, func(orchestrator.Progress) {}); err == nil || !strings.Contains(err.Error(), h2) || !strings.Contains(err.Error(), first) {
			t.Errorf("Deploy from another environment claiming %s: %v", h2, err)
		}
		app1.Containers[1].Hosts = nil
		deploy(t, o, app1)
		if err := o.CheckOnCluster(within(t), app2); err != nil {
			t.Errorf("CheckOnCluster after host released: %v", err)
		}
	})

	t.Run("Check enforces container Hosts and Healthcheck.Host invariants", func(t *testing.T) {
		o := cluster(t).Orchestrator
		base := func() model.App {
			return model.App{
				Project: project, Environment: environment, Name: unique("chk"),
				Containers: []model.Container{{
					Name: "web", Image: "example.test/web:1", Port: 8080, Replicas: 1,
					Hosts:       []string{"a.example.test", "b.example.test"},
					Healthcheck: &model.Healthcheck{Path: "/up", Host: "health.example.test"},
				}},
			}
		}
		if err := o.Check(base()); err != nil {
			t.Fatalf("Check of valid multi-host app with healthcheck.host: %v", err)
		}
		for why, edit := range map[string]func(*model.App){
			"duplicate host in container": func(a *model.App) {
				a.Containers[0].Hosts = []string{"a.example.test", "a.example.test"}
			},
			"duplicate host across containers": func(a *model.App) {
				a.Containers = append(a.Containers, model.Container{Name: "api", Image: "example.test/api:1", Port: 8080, Hosts: []string{"b.example.test"}, Replicas: 1})
			},
			"empty host entry": func(a *model.App) {
				a.Containers[0].Hosts = []string{"a.example.test", ""}
			},
			"hosts without port": func(a *model.App) {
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

	t.Run("an app whose name and a container's join to those of another app of its environment is refused before anything is built and by a deploy, whichever of the two is there, and nothing changes", func(t *testing.T) {
		o := cluster(t).Orchestrator
		one := func(app, container string) model.App {
			return model.App{Project: project, Environment: environment, Name: app, Containers: []model.Container{{Name: container, Image: "example.test/web:1", Replicas: 1}}}
		}
		for _, longer := range []bool{true, false} {
			id := unique("joined")
			there, refused := one(id+"-web", "api"), one(id, "web-api")
			if !longer {
				there, refused = refused, there
			}
			for what, with := range map[string]func(c *model.Container, name string){
				"volume": func(c *model.Container, name string) { c.Volumes = []model.Volume{{Name: name, Path: "/data"}} },
				"scheduled command": func(c *model.Container, name string) {
					c.Cron = []model.Cron{{Name: name, Schedule: "0 3 * * *", Command: model.Command{Command: []string{"run"}}}}
				},
			} {
				kept, taking := one(id+"-kept", "web"), one(id+"-kept-web", "api")
				with(&kept.Containers[0], "api-data")
				with(&taking.Containers[0], "data")
				if !longer {
					kept, taking = taking, kept
				}
				deploy(t, o, kept)
				removed(t, o, taking.Name)
				for call, err := range map[string]error{
					"CheckOnCluster": o.CheckOnCluster(within(t), taking),
					"Deploy":         o.Deploy(within(t), taking, func(orchestrator.Progress) {}),
				} {
					if err == nil || !strings.Contains(err.Error(), id+"-kept-web-api-data is "+kept.Name+"'s") {
						t.Errorf("%s of an app whose %s's name joins to that of another app's: %v, want a refusal that names %s-kept-web-api-data and %s as its owner", call, what, err, id, kept.Name)
					}
				}
				if _, ok := state(t, o, taking.Name); ok {
					t.Errorf("Apps has %s, refused for its %s", taking.Name, what)
				}
				if what == "volume" {
					kept.Containers[0].Volumes = nil
					deploy(t, o, kept)
					if err := o.CheckOnCluster(within(t), taking); err == nil || !strings.Contains(err.Error(), id+"-kept-web-api-data is "+kept.Name+"'s") {
						t.Errorf("CheckOnCluster of an app whose volume's name joins to that of a volume another app has dropped: %v, want the refusal still", err)
					}
				}
				with(&taking.Containers[0], "other")
				deploy(t, o, taking)
				for _, app := range []string{kept.Name, taking.Name} {
					if err := o.Remove(within(t), ref(app), func(orchestrator.Progress) {}); err != nil {
						t.Fatalf("Remove: %v", err)
					}
				}
			}
			deploy(t, o, there)
			before, _ := state(t, o, there.Name)
			ran := running(t, o, there.Name)
			deploy(t, o, one(refused.Name, "plain"))
			was, _ := state(t, o, refused.Name)
			var steps []orchestrator.Step
			for call, err := range map[string]error{
				"CheckOnCluster": o.CheckOnCluster(within(t), refused),
				"Deploy":         o.Deploy(within(t), refused, func(p orchestrator.Progress) { steps = append(steps, p.Step) }),
			} {
				if err == nil || !strings.Contains(err.Error(), id+"-web-api is "+there.Name+"'s") {
					t.Errorf("%s of %s's %s beside %s's %s: %v, want a refusal that names %s-web-api and %s as its owner", call, refused.Name, refused.Containers[0].Name, there.Name, there.Containers[0].Name, err, id, there.Name)
				}
			}
			if got, _ := state(t, o, refused.Name); !reflect.DeepEqual(got, was) || slices.Contains(steps, orchestrator.WaitingForReady) {
				t.Errorf("after the refusal the app is %+v, want it as it was, %+v, and the steps told were %v", got, was, steps)
			}
			if got := containers(t, o, refused.Name); !slices.Equal(got, []string{"plain example.test/web:1"}) {
				t.Errorf("after the refusal the app runs %q, want the container it had", got)
			}
			if got, _ := state(t, o, there.Name); !reflect.DeepEqual(got, before) {
				t.Errorf("after the refusal the app that was there is %+v, want it as before, %+v", got, before)
			}
			if got := running(t, o, there.Name); !reflect.DeepEqual(got, ran) {
				t.Errorf("after the refusal the app that was there runs %+v, want what ran before, %+v", got, ran)
			}
			if err := o.Check(refused); err != nil {
				t.Errorf("Check, which reads no cluster: %v", err)
			}
			elsewhere := refused
			elsewhere.Environment = "other"
			t.Cleanup(func() { o.Remove(within(t), elsewhere.Ref(), func(orchestrator.Progress) {}) })
			if err := o.CheckOnCluster(within(t), elsewhere); err != nil {
				t.Errorf("CheckOnCluster of the app in another environment: %v", err)
			}
			if err := o.Deploy(within(t), elsewhere, func(orchestrator.Progress) {}); err != nil {
				t.Errorf("Deploy of the app to another environment: %v", err)
			}
			if err := o.Remove(within(t), elsewhere.Ref(), func(orchestrator.Progress) {}); err != nil {
				t.Errorf("Remove of the app from another environment: %v", err)
			}
			if err := o.Remove(within(t), ref(there.Name), func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("Remove: %v", err)
			}
			if err := o.CheckOnCluster(within(t), refused); err != nil {
				t.Errorf("CheckOnCluster once the other app is removed: %v", err)
			}
			deploy(t, o, refused)
			if got := containers(t, o, refused.Name); !slices.Equal(got, []string{refused.Containers[0].Name + " example.test/web:1"}) {
				t.Errorf("deployed once the other app is removed, the app runs %q", got)
			}
		}
	})

	t.Run("an app of a project and an environment named on the cluster as another project's environment there is refused before anything is built and by a deploy, naming both, and nothing changes", func(t *testing.T) {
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
		for _, refused := range []model.App{in(id, "eu-prod", "api"), in(id, "eu-prod", "web")} {
			t.Cleanup(func() { o.Remove(within(t), refused.Ref(), func(orchestrator.Progress) {}) })
			var steps []orchestrator.Step
			for call, err := range map[string]error{
				"CheckOnCluster": o.CheckOnCluster(within(t), refused),
				"Deploy":         o.Deploy(within(t), refused, func(p orchestrator.Progress) { steps = append(steps, p.Step) }),
			} {
				if err == nil || !strings.Contains(err.Error(), id+"-eu's environment prod") || !strings.Contains(err.Error(), id+"'s environment eu-prod") {
					t.Errorf("%s of %s: %v, want a refusal that names %s-eu's environment prod and %s's environment eu-prod", call, refused.Ref(), err, id, id)
				}
			}
			if slices.Contains(steps, orchestrator.WaitingForReady) || len(of(id)) != 0 {
				t.Errorf("after the refusal of %s the steps told were %v and the project has the apps %+v, want none", refused.Ref(), steps, of(id))
			}
			if err := o.Check(refused); err != nil {
				t.Errorf("Check of %s, which reads no cluster: %v", refused.Ref(), err)
			}
			for call, err := range map[string]error{
				"Remove": o.Remove(within(t), refused.Ref(), func(orchestrator.Progress) {}),
				"Logs":   o.Logs(within(t), refused.Ref(), orchestrator.LogOptions{}, &bytes.Buffer{}),
			} {
				if !errors.Is(err, orchestrator.ErrNoApp) {
					t.Errorf("%s of %s: %v, want ErrNoApp", call, refused.Ref(), err)
				}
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
		if err := o.CheckOnCluster(within(t), in(id, "eu-prod", "api")); err == nil || !strings.Contains(err.Error(), id+"-eu's environment prod") || !strings.Contains(err.Error(), id+"'s environment eu-prod") {
			t.Errorf("CheckOnCluster once the other environment's only app is removed, which leaves the environment: %v, want the refusal that names both still", err)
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

	t.Run("a cluster domain gives each container that asks its default host without a deploy, another moves it, none takes it away, and no other container gets one", func(t *testing.T) {
		o := cluster(t).Orchestrator
		first, second, plain := unique("given"), unique("given"), unique("plain")
		both := func(domain string) model.App {
			app := asking(first, domain)
			app.Containers[2].DefaultHost = true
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
		one := func(app, container string, hosts []string, asks bool) model.App {
			return model.App{Project: project, Environment: environment, Name: app, Domain: before, Containers: []model.Container{{Name: container, Image: "example.test/web:1", Port: 8080, Hosts: hosts, DefaultHost: asks, Replicas: 1}}}
		}
		bystander := one(id+"-a", "web", nil, true)
		asker := one(id+"-asker", "web", nil, true)
		holder := one(id+"-holder", "web", []string{"other." + domain, id + "-asker-web." + domain}, false)
		self := one(id+"-self", "web", nil, true)
		self.Containers = append(self.Containers, model.Container{Name: "api", Image: "example.test/api:1", Port: 8080, Hosts: []string{"api." + domain, id + "-self-web." + domain}, Replicas: 1})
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
			var hosts []string
			for _, c := range app.Containers {
				hosts = append(hosts, c.Hosts...)
				if c.DefaultHost {
					hosts = append(hosts, app.Name+"-"+c.Name+"."+before)
				}
			}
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
			"a default host that is another app's host":             {[]model.App{asker, holder}, []string{asker.Name, holder.Name, id + "-asker-web." + domain}},
			"a default host that is the app's own container's host": {[]model.App{self}, []string{self.Name, id + "-self-web." + domain}},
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
			app.Containers[0].Hosts = []string{r.Environment + "." + name + ".example.test"}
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

	t.Run("an environment is removed once it holds no app, and no other with it", func(t *testing.T) {
		o := cluster(t).Orchestrator
		name := unique("leaves")
		gone, kept := unique("gone"), unique("kept")
		in := func(project, environment string) model.App {
			app := shop(name)
			app.Project, app.Environment = project, environment
			app.Containers[0].Hosts = []string{project + "." + environment + ".example.test"}
			return app
		}
		var told []orchestrator.Progress
		tell := func(p orchestrator.Progress) { told = append(told, p) }
		for _, environment := range []string{kept, gone} {
			app := in(project, environment)
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				if err := o.Remove(ctx, app.Ref(), func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoApp) {
					t.Errorf("removing %s: %v", app.Ref(), err)
				}
				if err := removeEnvironmentOf(o, ctx, project, environment, func(orchestrator.Progress) {}); err != nil && !errors.Is(err, orchestrator.ErrNoEnvironment) {
					t.Errorf("removing %s/%s: %v", project, environment, err)
				}
			})
			if err := o.Deploy(within(t), app, func(orchestrator.Progress) {}); err != nil {
				t.Fatalf("Deploy to %s: %v", environment, err)
			}
		}
		there := func() (refs []model.AppRef) {
			t.Helper()
			apps, err := o.Apps(within(t))
			if err != nil {
				t.Fatalf("Apps: %v", err)
			}
			for _, a := range apps {
				if a.Name == name {
					refs = append(refs, a.Ref())
				}
			}
			return refs
		}
		both := []model.AppRef{in(project, gone).Ref(), in(project, kept).Ref()}
		slices.SortFunc(both, model.AppRef.Compare)
		has := func(project, environment string) bool {
			t.Helper()
			there, err := hasEnvironment(o, within(t), project, environment)
			if err != nil {
				t.Fatalf("Environment: %v", err)
			}
			return there
		}
		names := func(e orchestrator.Environment) (apps []string) {
			for _, app := range e.Apps {
				if app.ID == "" {
					t.Errorf("Environment has the app %s without an ID", app.Name)
				}
				apps = append(apps, app.Name)
			}
			return apps
		}
		changed := project + "'s environment " + gone + " holds apps it wasn't read with"
		unaware, err := o.Environment(within(t), project, gone)
		if err != nil || !slices.Equal(names(unaware), []string{name}) {
			t.Fatalf("Environment of %s, which an app was deployed to: %+v, %v; want its app %s", gone, unaware, err, name)
		}
		unaware.Apps = nil
		if err := o.RemoveEnvironment(within(t), unaware, tell); !errors.Is(err, orchestrator.ErrEnvironmentChanged) || err.Error() != changed || len(told) != 0 {
			t.Errorf("RemoveEnvironment of one that holds an app it wasn't read with: %v, after it told %+v; want ErrEnvironmentChanged as %q and nothing told", err, told, changed)
		}
		if got := there(); !slices.Equal(got, both) {
			t.Errorf("after the refusal Apps lists %v, want %v", got, both)
		}
		if err := o.Remove(within(t), in(project, gone).Ref(), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove: %v", err)
		}
		first, rest, _ := strings.Cut(gone, "-")
		joined := in(project+"-"+first, rest)
		if joined.Project+"-"+joined.Environment != project+"-"+gone {
			t.Fatalf("%s and %s don't join as %s and %s do", joined.Project, joined.Environment, project, gone)
		}
		if err := o.CheckOnCluster(within(t), joined); err == nil || err.Error() != orchestrator.EnvironmentTaken(project, gone, joined.Ref()).Error() {
			t.Errorf("an app of %s/%s with %s/%s there, without an app: %v, want environment-taken refusal", joined.Project, joined.Environment, project, gone, err)
		}
		if !has(project, gone) || has(joined.Project, joined.Environment) {
			t.Errorf("with %s/%s there, without an app, Environment of it: %t, and of %s/%s: %t", project, gone, has(project, gone), joined.Project, joined.Environment, has(joined.Project, joined.Environment))
		}
		listed, err := o.Environments(within(t))
		if err != nil {
			t.Fatalf("Environments: %v", err)
		}
		if !slices.IsSortedFunc(listed, model.EnvironmentRef.Compare) {
			t.Errorf("Environments isn't sorted by project then name: %v", listed)
		}
		for _, wantEnv := range []model.EnvironmentRef{{Project: project, Name: gone}, {Project: project, Name: kept}} {
			if !slices.Contains(listed, wantEnv) {
				t.Errorf("Environments %v lacks %s", listed, wantEnv)
			}
		}
		if slices.Contains(listed, model.EnvironmentRef{Project: joined.Project, Name: joined.Environment}) {
			t.Errorf("Environments %v lists %s/%s, which was never deployed", listed, joined.Project, joined.Environment)
		}
		if err := removeEnvironmentOf(o, within(t), joined.Project, joined.Environment, tell); !errors.Is(err, orchestrator.ErrNoEnvironment) || len(told) != 0 {
			t.Errorf("RemoveEnvironment of %s/%s, named as %s/%s is: %v, after it told %+v; want ErrNoEnvironment and nothing told", joined.Project, joined.Environment, project, gone, err, told)
		}
		read, err := o.Environment(within(t), project, gone)
		if err != nil || read.Project != project || read.Name != gone || read.ID == "" || len(read.Apps) != 0 {
			t.Fatalf("Environment of %s, without an app: %+v, %v; want it with an ID and no apps", gone, read, err)
		}
		if beside, err := o.Environment(within(t), project, kept); err != nil || !slices.Equal(names(beside), []string{name}) || beside.ID == read.ID {
			t.Errorf("Environment of %s: %+v, %v; want its one app %s and an ID of its own", kept, beside, err, name)
		}
		endedCause := errors.New("ended for environments")
		ended, cancel := context.WithCancelCause(context.Background())
		cancel(endedCause)
		if err := o.RemoveEnvironment(ended, read, tell); err == nil || len(told) != 0 || !has(project, gone) {
			t.Errorf("RemoveEnvironment on an ended context: %v, after it told %+v, and the environment is there: %t; want a failure, nothing told and the environment kept", err, told, has(project, gone))
		}
		if _, err := o.Environments(ended); !errors.Is(err, endedCause) {
			t.Errorf("Environments on an ended context: %v, want %v", err, endedCause)
		}
		other := read
		other.ID += "-of-another"
		if err := o.RemoveEnvironment(within(t), other, tell); !errors.Is(err, orchestrator.ErrNoEnvironment) || len(told) != 0 || !has(project, gone) {
			t.Errorf("RemoveEnvironment of %s by another ID than its own: %v, after it told %+v, and the environment is there: %t; want ErrNoEnvironment, nothing told and the environment kept", gone, err, told, has(project, gone))
		}
		elsewhere := in("a-"+project+"-"+unique("too"), kept)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			o.Remove(ctx, elsewhere.Ref(), func(orchestrator.Progress) {})
			removeEnvironmentOf(o, ctx, elsewhere.Project, elsewhere.Environment, func(orchestrator.Progress) {})
		})
		elsewhere.Name = name + "-too"
		if err := o.Deploy(within(t), elsewhere, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy to another project's environment %s: %v", kept, err)
		}
		if beside, err := o.Environment(within(t), project, kept); err != nil || !slices.Equal(names(beside), []string{name}) {
			t.Errorf("Environment of %s, with another project's environment of its name there: %+v, %v; want its one app %s", kept, beside, err, name)
		}
		bothProjects, err := o.Environments(within(t))
		if err != nil {
			t.Fatalf("Environments across projects: %v", err)
		}
		if !slices.IsSortedFunc(bothProjects, model.EnvironmentRef.Compare) ||
			!slices.Contains(bothProjects, model.EnvironmentRef{Project: project, Name: kept}) ||
			!slices.Contains(bothProjects, model.EnvironmentRef{Project: elsewhere.Project, Name: kept}) {
			t.Errorf("Environments across projects %v lacks %s/%s and %s/%s or isn't sorted", bothProjects, project, kept, elsewhere.Project, kept)
		}
		before := in(project, kept)
		before.Name = "a-" + name
		before.Containers[0].Hosts = []string{"a." + kept + ".example.test"}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			o.Remove(ctx, before.Ref(), func(orchestrator.Progress) {})
		})
		if err := o.Deploy(within(t), before, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy of a second app to %s: %v", kept, err)
		}
		if beside, err := o.Environment(within(t), project, kept); err != nil || !slices.Equal(names(beside), []string{before.Name, name}) {
			t.Errorf("Environment of %s with two apps: %+v, %v; want %s and then %s, ordered by name", kept, beside, err, before.Name, name)
		}
		if err := o.Remove(within(t), before.Ref(), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove: %v", err)
		}
		if err := o.RemoveEnvironment(within(t), read, tell); err != nil {
			t.Fatalf("RemoveEnvironment: %v", err)
		}
		if err := o.RemoveEnvironment(within(t), read, func(p orchestrator.Progress) { t.Errorf("a removal of an environment removed told %+v", p) }); !errors.Is(err, orchestrator.ErrNoEnvironment) {
			t.Errorf("RemoveEnvironment of %s as it was read, once it is removed: %v, want ErrNoEnvironment", gone, err)
		}
		if len(told) == 0 || told[0] != (orchestrator.Progress{Step: orchestrator.Removing}) || slices.ContainsFunc(told, func(p orchestrator.Progress) bool { return p.Step != orchestrator.Removing || p.Item != "" }) {
			t.Errorf("the removal told %+v, want the step of the removal and then only its states", told)
		}
		told = nil
		if has(project, gone) || !has(project, kept) {
			t.Errorf("after the removal of %s Environment of it: %t, and of %s: %t", gone, has(project, gone), kept, has(project, kept))
		}
		afterRemoval, err := o.Environments(within(t))
		if err != nil {
			t.Fatalf("Environments after removal: %v", err)
		}
		if slices.Contains(afterRemoval, model.EnvironmentRef{Project: project, Name: gone}) || !slices.Contains(afterRemoval, model.EnvironmentRef{Project: project, Name: kept}) {
			t.Errorf("Environments after removing %s/%s: %v; want %s gone and %s kept", project, gone, afterRemoval, gone, kept)
		}
		if err := o.CheckOnCluster(within(t), joined); err != nil {
			t.Errorf("an app of %s/%s once %s/%s is removed: %v", joined.Project, joined.Environment, project, gone, err)
		}
		for when, environment := range map[string]string{"removed": gone, "never there": unique("absent")} {
			if err := removeEnvironmentOf(o, within(t), project, environment, tell); !errors.Is(err, orchestrator.ErrNoEnvironment) || len(told) != 0 {
				t.Errorf("RemoveEnvironment of one %s: %v, after it told %+v; want ErrNoEnvironment and nothing told", when, err, told)
			}
		}
		if got, want := there(), []model.AppRef{in(project, kept).Ref()}; !slices.Equal(got, want) {
			t.Errorf("after the removal of %s Apps lists %v, want %v", gone, got, want)
		}
		ran := 0
		for _, r := range running(t, o, name) {
			if r.Environment == kept {
				ran++
			}
		}
		if ran != 3 {
			t.Errorf("after the removal of %s there run %d containers of %s, want 3", gone, ran, kept)
		}
		if err := o.Deploy(within(t), in(project, gone), func(orchestrator.Progress) {}); err != nil {
			t.Errorf("Deploy to %s once it was removed: %v", gone, err)
		}
		anew, err := o.Environment(within(t), project, gone)
		if err != nil || anew.ID == read.ID || !slices.Equal(names(anew), []string{name}) {
			t.Fatalf("Environment of %s, made anew by a deploy: %+v, %v; want another ID than %s, the one it had, and its app", gone, anew, err, read.ID)
		}
		if err := o.RemoveEnvironment(within(t), read, tell); !errors.Is(err, orchestrator.ErrNoEnvironment) || !has(project, gone) {
			t.Errorf("RemoveEnvironment of %s as it was read before it was removed and made anew: %v, and the environment is there: %t; want ErrNoEnvironment and the one made anew kept", gone, err, has(project, gone))
		}
		if err := o.Remove(within(t), in(project, gone).Ref(), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Remove: %v", err)
		}
		if err := o.Deploy(within(t), in(project, gone), func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("Deploy: %v", err)
		}
		told = nil
		if err := o.RemoveEnvironment(within(t), anew, tell); !errors.Is(err, orchestrator.ErrEnvironmentChanged) || len(told) != 0 || len(there()) != 2 {
			t.Errorf("RemoveEnvironment of %s as it was read before its app was removed and deployed again: %v, after it told %+v, with the apps %v; want ErrEnvironmentChanged, nothing told and the app kept", gone, err, told, there())
		}
		with, err := o.Environment(within(t), project, gone)
		if err != nil {
			t.Fatalf("Environment: %v", err)
		}
		if err := o.RemoveEnvironment(within(t), with, tell); err != nil {
			t.Fatalf("RemoveEnvironment of %s with the app it was read with: %v", gone, err)
		}
		if len(told) < 2 || told[0] != (orchestrator.Progress{Step: orchestrator.Removing}) {
			t.Errorf("the removal of %s with its app told %+v, want its step and then what stops of the app", gone, told)
		}
		for _, p := range told[min(1, len(told)):] {
			if p.Step != orchestrator.Removing || p.Item != "" && p.App != name || p.Item == "" && p.State == "" {
				t.Errorf("the removal of %s with its app told %+v, want each item of the app %s under the one step", gone, p, name)
			}
		}
		if got, want := there(), []model.AppRef{in(project, kept).Ref()}; has(project, gone) || !slices.Equal(got, want) {
			t.Errorf("after the removal of %s with its app the environment is there: %t, and Apps lists %v; want it gone and %v", gone, has(project, gone), got, want)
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
		deploy(t, c.Orchestrator, model.App{Project: project, Environment: environment, Name: id + "-a", Containers: []model.Container{{Name: "b", Image: "example.test/web:1"}}})
		elsewhere := model.App{Project: project, Environment: "other", Name: id, Containers: []model.Container{{Name: "a-b", Image: "example.test/web:1"}}}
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
		if err := o.RunConsole(within(t), image, nil, func(orchestrator.Progress) {}); err != nil {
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
		if err := o.RunConsole(within(t), image, nil, func(orchestrator.Progress) {}); err != nil {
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
