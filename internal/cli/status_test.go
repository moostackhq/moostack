package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func status(t *testing.T, c *fakeCluster, home string) (string, error) {
	t.Helper()
	var out, errOut bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &errOut
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "status"})
	if errOut.Len() != 0 {
		t.Errorf("status wrote to standard error:\n%s", errOut.String())
	}
	return out.String(), err
}

func TestStatusListsTheNodesAndTheApps(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	c.cordoned = map[string]bool{"node2": true}
	digest := "0661d8f5d56599a9d355618bc035ff3ff6e45800674aa9e8063287a57637e17c"
	digestAPI := "9f3a1c02e4b199a9d355618bc035ff3ff6e45800674aa9e8063287a57637e17c"
	c.orch.envs = []model.EnvironmentRef{
		{Project: "blog", Name: "prod"},
		{Project: "shop", Name: "preview"},
		{Project: "shop", Name: "prod"},
		{Project: "shop", Name: "staging"},
	}
	c.orch.states = []model.AppState{
		{Project: "blog", Environment: "prod", Name: "blog", Ready: 1, Want: 1, Images: []string{"ghcr.io/example/blog:1"}, Hosts: []string{"blog.example.com", "www.blog.example.com"}},
		{Project: "shop", Environment: "prod", Name: "api", Ready: 0, Want: 2, Images: []string{"moostack.local/shop/prod/api/api@sha256:" + digestAPI}, Hosts: []string{"api.shop.example.com"}},
		{Project: "shop", Environment: "prod", Name: "idle"},
		{Project: "shop", Environment: "prod", Name: "web", Ready: 2, Want: 2, Images: []string{"moostack.local/shop/prod/web/web@sha256:" + digest}, Hosts: []string{"shop.example.com"}},
		{Project: "shop", Environment: "staging", Name: "shop", Ready: 3, Want: 4, Images: []string{"moostack.local/shop/staging/shop/jobs@sha256:" + digest, "valkey/valkey:8"}, Hosts: []string{"staging.shop.example.com"}},
	}
	out, err := status(t, c, home)
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "status.golden", out)
}

func TestStatusOfAClusterWithoutApps(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	out, err := status(t, c, home)
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "status-no-apps.golden", out)
	c.orch.states = []model.AppState{}
	if out, err = status(t, c, home); err != nil {
		t.Fatal(err)
	}
	golden(t, "status-no-apps.golden", out)
}

func TestStatusOfAClusterWithoutNodes(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	out, err := status(t, c, home)
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "status-no-nodes.golden", out)
	if c.orch.hosts != 0 {
		t.Error("status acted through a host of a cluster without nodes")
	}
}

func TestStatusListsEachKindOfDrift(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	mustRun(t, c, home, "cluster", "node-add", "root@h3")
	c.nodes["stray"] = fakeClusterNode{ip: "10.0.0.9", arch: "amd64"}
	c.nodes["node2"] = fakeClusterNode{ip: "10.0.0.8", arch: "arm64", controlPlane: true}
	delete(c.nodes, "node3")
	c.hosts["root@h1"].files[AppliedCommitFile] = strings.Repeat("ab", 20) + "\n"
	cluster := filepath.Join(prodDir(t, home).Path, "cluster.yaml")
	data, err := os.ReadFile(cluster)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), defaultEngine().Version) {
		t.Fatalf("the cluster file doesn't pin %s:\n%s", defaultEngine().Version, data)
	}
	if err := os.WriteFile(cluster, []byte(strings.Replace(string(data), defaultEngine().Version, "v1.30.0+k3s1", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := status(t, c, home)
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "status-drift.golden", out)
}

func TestStatusOfAControlPlaneThatCantBeReachedIsTheClusterDirectoryAlone(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	c.hosts["root@h1"].unreachable = true
	out, err := status(t, c, home)
	if err == nil || err.Error() != "the control plane of prod can't be reached, so this is the cluster directory alone: node1: connecting to root@h1: no route to host" {
		t.Errorf("status: %v", err)
	}
	golden(t, "status-unreachable.golden", out)
}

func TestStatusShowsTwelveCharactersOfAnImagesDigestAndEachImageOnce(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	short := "0661d8f5d565"
	c.orch.states = []model.AppState{{Project: "acme", Environment: "main", Name: "shop", Ready: 3, Want: 3, Images: []string{
		"moostack.local/shop/web@sha256:" + short + strings.Repeat("a", 52),
		"moostack.local/shop/web@sha256:" + short + strings.Repeat("b", 52),
		"moostack.local/shop/web@sha256:" + short,
		"example.test/emoji@sha256:a🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥",
		"valkey/valkey:8",
	}, Hosts: []string{strings.Repeat("sub.", 12) + "example.com"}}}
	out := mustRun(t, c, home, "cluster", "status")
	want := "     `- + shop  3/3  " + strings.Repeat("sub.", 12) + "example.com\n" +
		"                     moostack.local/shop/web@sha256:0661d8f5d565\n" +
		"                     example.test/emoji@sha256:a🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥🔥\n" +
		"                     valkey/valkey:8\n"
	if !strings.Contains(out, want) {
		t.Errorf("no %q in:\n%s", want, out)
	}
	if !utf8.ValidString(out) {
		t.Errorf("status emitted invalid UTF-8:\n%q", out)
	}
	if strings.Contains(out, "...") || strings.Contains(out, "…") {
		t.Errorf("status truncated stdout:\n%s", out)
	}
}

func TestStatusWhoseReadOfTheNodesFailsIsTheClusterDirectoryAlone(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	c.orch.Fail("Nodes", errors.New("listing nodes: the API is down"))
	out, err := status(t, c, home)
	if err == nil || err.Error() != "listing nodes: the API is down" {
		t.Errorf("status: %v", err)
	}
	golden(t, "status-unreachable.golden", out)
}

func TestStatusWhoseReadOfTheAppsFailsPrintsNoTable(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	c.orch.Fail("Apps", errors.New("listing the apps: the API is down"))
	out, err := status(t, c, home)
	if err == nil || err.Error() != "listing the apps: the API is down" {
		t.Errorf("status: %v", err)
	}
	if want := "Cluster prod  k3s " + defaultEngine().Version + "\n"; out != want {
		t.Errorf("status printed:\n%s\nwant:\n%s", out, want)
	}
}

func TestStatusWhoseReadOfTheEnvironmentsFailsPrintsNoTable(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	c.orch.Fail("Environments", errors.New("listing the environments: the API is down"))
	out, err := status(t, c, home)
	if err == nil || err.Error() != "listing the environments: the API is down" {
		t.Errorf("status: %v", err)
	}
	if want := "Cluster prod  k3s " + defaultEngine().Version + "\n"; out != want {
		t.Errorf("status printed:\n%s\nwant:\n%s", out, want)
	}
}

func TestStatusUnionsEnvironmentsAndAppsSoConcurrentDeploysStayVisible(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	c.orch.envs = []model.EnvironmentRef{{Project: "blog", Name: "prod"}}
	c.orch.states = []model.AppState{
		{Project: "shop", Environment: "prod", Name: "web", Ready: 1, Want: 1, Images: []string{"ghcr.io/example/web:1"}},
	}
	out := mustRun(t, c, home, "cluster", "status")
	for _, want := range []string{
		"1 node  2 projects  2 environments  1 app",
		"blog\n  `- prod  (no apps)",
		"shop\n  `- prod\n     `- + web  1/1\n                    ghcr.io/example/web:1",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("status lacks %q:\n%s", want, out)
		}
	}
}

func TestStatusShowsANodeAsReadyAsTheClusterSaysAndNoMemoryItDoesntKnow(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	c.nodes["node2"] = fakeClusterNode{ip: "10.0.0.3", arch: "amd64", readiness: new(model.NodeNotReady), noMemory: true}
	out := mustRun(t, c, home, "cluster", "status")
	want := "  ! node2  node           " + defaultEngine().Version + "  amd64            10.0.0.3  (not ready)\n"
	if !strings.Contains(out, want) || strings.Contains(out, "Drift") {
		t.Errorf("no %q, or drift, in:\n%s", want, out)
	}
	c.nodes["stray"] = fakeClusterNode{ip: "10.0.0.9", arch: "arm64", readiness: new(model.NodeReadinessUnknown), noMemory: true}
	out = mustRun(t, c, home, "cluster", "status")
	want = "  ! stray                 " + defaultEngine().Version + "  arm64            10.0.0.9  (?)\n"
	if !strings.Contains(out, want) {
		t.Errorf("no %q in:\n%s", want, out)
	}
}

func TestStatusReadsTheClusterThroughTheControlPlaneAlone(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	before, hosts, stateCalls := len(c.runs), c.orch.hosts, len(c.orch.made("ClusterState"))
	mustRun(t, c, home, "cluster", "status")
	if got := c.runs[before:]; len(got) != 1 || got[0] != "root@h1: "+AppliedCommitScript {
		t.Errorf("status ran on the hosts:\n%s\nwant the read of the applied commit on root@h1 alone", strings.Join(got, "\n"))
	}
	if c.orch.hosts != hosts+1 || len(c.orch.made("Nodes")) == 0 || len(c.orch.made("ClusterState")) != stateCalls+1 || len(c.orch.made("Environments")) != 1 || len(c.orch.made("Apps")) != 1 {
		t.Errorf("status built %d orchestrators and called %q, want one, asked for the nodes, cluster state, environments and apps", c.orch.hosts-hosts, c.orch.calls)
	}
}

func TestStatusOfADirectoryWithNodesButNoControlPlaneIsTheClusterDirectoryAlone(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	path := filepath.Join(prodDir(t, home).Path, clusterdir.StateFileName)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(strings.Replace(string(data), "    control_plane: true\n", "", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	hosts := c.orch.hosts
	out, err := status(t, c, home)
	if err == nil || err.Error() != "cluster prod has nodes in its directory but no control plane" {
		t.Errorf("status: %v", err)
	}
	golden(t, "status-no-control-plane.golden", out)
	if c.orch.hosts != hosts {
		t.Error("status acted through a host of a cluster whose directory has no control plane")
	}
}

func TestStatusListsAnAppliedCommitThatCantBeReadAsDrift(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	c.commitUnread = true
	out, err := status(t, c, home)
	if err != nil {
		t.Fatal(err)
	}
	want := "\nNo projects.\n\nDrift:\n- reading the commit the cluster applied: exit 1: cat: " + AppliedCommitFile + ": Input/output error\n"
	if !strings.HasSuffix(out, want) {
		t.Errorf("the status doesn't end with %q:\n%s", want, out)
	}
}

func TestTheFakeOrchestratorListsTheFakeClustersNodesAndTheAppsItIsGiven(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	c.nodes["a"] = fakeClusterNode{ip: "10.0.0.9", arch: "arm64", readiness: new(model.NodeNotReady), noMemory: true}
	c.nodes["b"] = fakeClusterNode{ip: "10.0.0.10", arch: "arm64", readiness: new(model.NodeReadinessUnknown), cordoned: true, noMemory: true}
	c.cordoned = map[string]bool{"node2": true}
	ctx := context.Background()
	nodes, err := c.orch.Nodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := []model.NodeState{
		{Name: "a", Address: "10.0.0.9", Architecture: "arm64", Version: defaultEngine().Version, Readiness: model.NodeNotReady},
		{Name: "b", Address: "10.0.0.10", Architecture: "arm64", Version: defaultEngine().Version, Readiness: model.NodeReadinessUnknown, Cordoned: true},
		{Name: "node1", Address: "10.0.0.2", PublicAddress: "192.0.2.10", Architecture: "amd64", Version: defaultEngine().Version, MemoryMiB: 1974, ControlPlane: true, Readiness: model.NodeReady},
		{Name: "node2", Address: "10.0.0.3", PublicAddress: "192.0.2.10", Architecture: "amd64", Version: defaultEngine().Version, MemoryMiB: 1974, Readiness: model.NodeReady, Cordoned: true},
	}
	if !slices.Equal(nodes, want) {
		t.Errorf("Nodes:\n got %+v\nwant %+v", nodes, want)
	}
	states := []model.AppState{{
		Project:     "acme",
		Environment: "main",
		Name:        "shop",
		Ready:       1,
		Want:        2,
		Containers:  []string{"web"},
		Cron:        []string{"nightly"},
		Volumes:     []string{"data"},
		VolumeSpecs: []model.VolumeSpec{{Name: "data", Storage: "local", SizeRaw: "1Gi", SizeBytes: 1 << 30}},
		Images:      []string{"img/web:1"},
		Hosts:       []string{"shop.example.test"},
	}}
	c.orch.states = states
	apps, err := c.orch.Apps(ctx)
	if err != nil || len(apps) != 1 || apps[0].Name != "shop" || apps[0].Want != 2 {
		t.Errorf("Apps: %+v, %v, want the states given", apps, err)
	}
	apps[0].Name = "changed"
	apps[0].Containers[0] = "changed"
	if states[0].Name != "shop" || states[0].Containers[0] != "web" {
		t.Error("Apps handed out the states it was given, not a copy")
	}

	hooked := false
	c.orch.onApp = func() { hooked = true }
	shopRef := model.AppRef{Project: "acme", Environment: "main", Name: "shop"}
	gotApp, err := c.orch.App(ctx, shopRef)
	if err != nil || !hooked || gotApp.Name != "shop" || gotApp.Want != 2 {
		t.Errorf("App: %+v, %v, hooked=%t", gotApp, err, hooked)
	}
	c.orch.onApp = nil
	gotApp.Containers[0] = "mutated"
	gotApp.Cron[0] = "mutated"
	gotApp.Volumes[0] = "mutated"
	gotApp.VolumeSpecs[0].Storage = "mutated"
	gotApp.Images[0] = "mutated"
	gotApp.Hosts[0] = "mutated"
	if states[0].Containers[0] != "web" || states[0].Cron[0] != "nightly" || states[0].Volumes[0] != "data" || states[0].VolumeSpecs[0].Storage != "local" || states[0].Images[0] != "img/web:1" || states[0].Hosts[0] != "shop.example.test" {
		t.Error("App handed out aliased inner slices from states")
	}
	if _, err := c.orch.App(ctx, model.AppRef{Project: "acme", Environment: "main", Name: "absent"}); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("App(absent) with states given = %v, want ErrNoApp", err)
	}
	envs := []model.EnvironmentRef{{Project: "shop", Name: "prod"}}
	c.orch.envs = envs
	gotEnvs, err := c.orch.Environments(ctx)
	if err != nil || len(gotEnvs) != 1 || gotEnvs[0] != envs[0] {
		t.Errorf("Environments: %+v, %v, want the environments given", gotEnvs, err)
	}
	gotEnvs[0].Name = "changed"
	if envs[0].Name != "prod" {
		t.Error("Environments handed out the environments it was given, not a copy")
	}
	down := errors.New("down")
	c.orch.Fail("Nodes", down)
	c.orch.Fail("Environments", down)
	c.orch.Fail("Apps", down)
	c.orch.Fail("App", down)
	if _, err := c.orch.Nodes(ctx); !errors.Is(err, down) {
		t.Errorf("Nodes told to fail: %v", err)
	}
	if _, err := c.orch.Environments(ctx); !errors.Is(err, down) {
		t.Errorf("Environments told to fail, with environments given: %v", err)
	}
	if _, err := c.orch.Apps(ctx); !errors.Is(err, down) {
		t.Errorf("Apps told to fail, with states given: %v", err)
	}
	if _, err := c.orch.App(ctx, shopRef); !errors.Is(err, down) {
		t.Errorf("App told to fail, with states given: %v", err)
	}
	c.orch.Fail("App", orchestrator.ErrNoApp)
	if _, err := c.orch.App(ctx, shopRef); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("App told to fail with ErrNoApp, with states given: %v", err)
	}
	c.orch.Fail("App", down)
	cancelCause := errors.New("ctx-beats-fail")
	cctx2, cancel2 := context.WithCancelCause(ctx)
	cancel2(cancelCause)
	if _, err := c.orch.App(cctx2, shopRef); !errors.Is(err, cancelCause) {
		t.Errorf("App on canceled ctx with Fail also set = %v, want %v", err, cancelCause)
	}
	c.orch.Fail("App", nil)
	cctx, cancel := context.WithCancelCause(ctx)
	cancel(orchestrator.ErrNoApp)
	if _, err := c.orch.App(cctx, shopRef); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("App on canceled ctx with ErrNoApp cause, with states given: %v", err)
	}
}

func TestStatusAlignsNodeNotesAcrossVaryingIPsAndHandlesEdgeStates(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.host("root@h10", "10.0.0.10")
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h10")
	c.nodes["node1"] = fakeClusterNode{ip: "10.0.0.2", arch: "amd64", controlPlane: true, readiness: new(model.NodeNotReady), cordoned: true}
	c.nodes["node2"] = fakeClusterNode{ip: "10.0.0.10", arch: "amd64", readiness: new(model.NodeReady), cordoned: true}
	c.nodes["stray"] = fakeClusterNode{ip: "", arch: "arm64", readiness: new(model.NodeReadinessUnknown), noMemory: true}
	c.nodes["stray-c"] = fakeClusterNode{ip: "", arch: "arm64", readiness: new(model.NodeReadinessUnknown), cordoned: true, noMemory: true}
	for _, tc := range []struct {
		row  statusNodeRow
		ok   bool
		note string
		warn bool
	}{
		{statusNodeRow{missing: true}, false, "(not on the cluster)", false},
		{statusNodeRow{readiness: model.NodeReady}, true, "", false},
		{statusNodeRow{readiness: model.NodeReady, cordoned: true}, true, "(cordoned)", true},
		{statusNodeRow{readiness: model.NodeNotReady}, false, "(not ready)", false},
		{statusNodeRow{readiness: model.NodeNotReady, cordoned: true}, false, "(not ready, cordoned)", false},
		{statusNodeRow{readiness: model.NodeReadinessUnknown}, false, "(?)", false},
		{statusNodeRow{readiness: model.NodeReadinessUnknown, cordoned: true}, false, "(?, cordoned)", false},
		{statusNodeRow{readiness: model.NodeReadiness(99)}, false, "(?)", false},
		{statusNodeRow{readiness: model.NodeReadiness(99), cordoned: true}, false, "(?, cordoned)", false},
	} {
		if ok, note, warn := nodeStatus(tc.row); ok != tc.ok || note != tc.note || warn != tc.warn {
			t.Errorf("nodeStatus(%+v) = (%t, %q, %t), want (%t, %q, %t)", tc.row, ok, note, warn, tc.ok, tc.note, tc.warn)
		}
	}
	c.orch.states = []model.AppState{
		{Project: "shop", Environment: "prod", Name: "z-big", Ready: 10, Want: 10, Images: []string{"", "\n", "\t", "   ", "ghcr.io/example/z:1\x1b[31m\x07\u009b\n"}, Hosts: []string{"z.example.com"}},
		{Project: "shop", Environment: "prod", Name: "a-small", Ready: 1, Want: 1, Images: []string{"ghcr.io/example/a:1"}, Hosts: []string{"a.example.com"}},
	}
	out := mustRun(t, c, home, "cluster", "status")
	for _, want := range []string{
		"  ! node1    control plane  " + defaultEngine().Version + "  amd64  1974 MiB  10.0.0.2   (not ready, cordoned)\n",
		"  + node2    node           " + defaultEngine().Version + "  amd64  1974 MiB  10.0.0.10  (cordoned)\n",
		"  ! stray                   " + defaultEngine().Version + "  arm64                       (?)\n",
		"  ! stray-c                 " + defaultEngine().Version + "  arm64                       (?, cordoned)\n",
		"     |- + a-small  1/1    a.example.com\n",
		"     `- + z-big    10/10  z.example.com\n                          ghcr.io/example/z:1\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("status lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "\x1b") {
		t.Errorf("status leaked raw ANSI escape sequence from cluster image:\n%q", out)
	}
	if strings.Contains(out, "()\n") {
		t.Errorf("status printed empty () note for empty Ready:\n%s", out)
	}
	for _, line := range strings.Split(out, "\n") {
		if strings.TrimSpace(line) == "" && line != "" {
			t.Errorf("status emitted whitespace-only line %q:\n%s", line, out)
		}
	}
}

func TestStatusSkipsEmptyRefsAndDeduplicatesEnvironmentsInHeaderCounts(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	c.orch.envs = []model.EnvironmentRef{
		{Project: "", Name: "ignored"},
		{Project: "ignored", Name: ""},
		{Project: "shop", Name: "prod"},
		{Project: "shop", Name: "prod"},
		{Project: "shop", Name: "preview"},
	}
	c.orch.states = []model.AppState{
		{Project: "", Environment: "prod", Name: "dropped", Ready: 1, Want: 1},
		{Project: "shop", Environment: "", Name: "dropped", Ready: 1, Want: 1},
		{Project: "shop", Environment: "prod", Name: "", Ready: 1, Want: 1},
		{Project: "shop", Environment: "prod", Name: "web", Ready: 1, Want: 1, Images: []string{"ghcr.io/example/web:1"}},
	}
	out := mustRun(t, c, home, "cluster", "status")
	if !strings.Contains(out, "1 node  1 project  2 environments  1 app") {
		t.Errorf("header counts did not reflect filtered/deduplicated tree:\n%s", out)
	}
	if strings.Contains(out, "ignored") || strings.Contains(out, "dropped") {
		t.Errorf("empty-ref entries leaked into status output:\n%s", out)
	}
	if got := capacity(model.NodeState{MemoryMiB: -1}); got != "" {
		t.Errorf("capacity(-1) = %q, want empty", got)
	}
}

func TestStatusToPipedOSFileIsPlainASCII(t *testing.T) {
	t.Setenv("TERM", "xterm-256color")
	t.Setenv("LC_ALL", "C.UTF-8")
	t.Setenv("NO_COLOR", "")
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	c.orch.envs = []model.EnvironmentRef{{Project: "shop", Name: "preview"}}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	env := fakeEnvFor(c, home, &bytes.Buffer{})
	env.Stdout = w
	errCh := make(chan error, 1)
	go func() {
		errCh <- New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "status"})
		w.Close()
	}()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(r); err != nil {
		t.Fatal(err)
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if strings.Contains(out, "\x1b") || !strings.Contains(out, "+ node1") || !strings.Contains(out, "`- preview  (no apps)") {
		t.Errorf("piped *os.File status isn't plain ASCII:\n%q", out)
	}
}

func TestStatusDisplaysCronOnlyAndMixedApps(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	c.orch.envs = []model.EnvironmentRef{{Project: "shop", Name: "prod"}}
	c.orch.states = []model.AppState{
		{Project: "shop", Environment: "prod", Name: "api", Ready: 0, Want: 2, Cron: []string{"sync"}, Images: []string{"api:1"}},
		{Project: "shop", Environment: "prod", Name: "idle"},
		{Project: "shop", Environment: "prod", Name: "nightly", Cron: []string{"backup", "prune"}, Images: []string{"alpine:3"}},
		{Project: "shop", Environment: "prod", Name: "ping", Cron: []string{"ping"}, Images: []string{"curl:8"}},
		{Project: "shop", Environment: "prod", Name: "web", Ready: 2, Want: 2, Hosts: []string{"shop.example.com"}, Cron: []string{"cleanup", "report"}, Images: []string{"web:1"}},
		{Project: "shop", Environment: "prod", Name: "worker", Ready: 1, Want: 1, Cron: []string{"sweep"}, Images: []string{"worker:1"}},
	}
	out, err := status(t, c, home)
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "status-cron.golden", out)
}

func TestStatusShowsEnabledFeaturesStorageBackendsAndDesiredDrift(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	ver := defaultEngine().Version

	writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
features:
  metrics_server: true
nodes:
  node1:
    target: root@h1
    control_plane: true
`)
	out, err := status(t, c, home)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"Features: metrics_server  Storage: local (default)\n",
		"\nNo nodes.\n",
		"Drift:\n- cluster.yaml declares 1 node not yet provisioned; run mooctl -c prod cluster apply\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("unprovisioned status missing %q:\n%s", want, out)
		}
	}

	writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
features:
  metrics_server: true
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
`)
	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("apply: %v\n%s", err, stderr)
	}
	out, err = status(t, c, home)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "Features: metrics_server  Storage: local (default)\n") {
		t.Errorf("provisioned status missing enabled feature summary:\n%s", out)
	}
	if strings.Contains(out, "Drift:") {
		t.Errorf("converged cluster reported drift:\n%s", out)
	}

	writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
domain: c1.example.com
acme:
  email: ops@example.com
features:
  metrics_server: false
nodes:
  node1:
    target: ops@h1-alt
    control_plane: true
  node3:
    target: root@h3
`)
	out, err = status(t, c, home)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"- node1 target changed in cluster.yaml (root@h1 -> ops@h1-alt); run mooctl -c prod cluster apply",
		"- node3 is declared in cluster.yaml but not provisioned; run mooctl -c prod cluster apply",
		"- node2 is provisioned but removed from cluster.yaml; run mooctl -c prod cluster apply",
		"- feature metrics_server is active on prod but disabled in cluster.yaml; run mooctl -c prod cluster apply",
		"- domain c1.example.com is declared in cluster.yaml but not active on prod; run mooctl -c prod cluster apply",
		"- ACME configuration on prod differs from cluster.yaml; run mooctl -c prod cluster apply",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("drifted status missing %q:\n%s", want, out)
		}
	}

	c.orch.Fail("ClusterState", errors.New("reading cluster state: API down"))
	out, err = status(t, c, home)
	if err == nil || err.Error() != "reading cluster state: API down" {
		t.Errorf("ClusterState failure err = %v", err)
	}
	if want := "Cluster prod  k3s " + ver + "\n"; out != want {
		t.Errorf("ClusterState failure stdout = %q, want %q", out, want)
	}
}

func BenchmarkStatus(b *testing.B) {
	c, home := fakeProd(b)
	for i := range 100 {
		target := fmt.Sprintf("root@n%d", i)
		c.host(target, fmt.Sprintf("10.0.1.%d", i+1))
		mustRun(b, c, home, "cluster", "node-add", target)
	}
	for i := range 100 {
		c.orch.states = append(c.orch.states, model.AppState{
			Project: fmt.Sprintf("proj%02d", i/10), Environment: "prod",
			Name: fmt.Sprintf("app%03d", i), Ready: 2, Want: 2,
			Images: []string{fmt.Sprintf("moostack.local/app%03d/web@sha256:%064d", i, i)},
			Hosts:  []string{fmt.Sprintf("app%03d.example.com", i)},
		})
	}
	for b.Loop() {
		mustRun(b, c, home, "cluster", "status")
	}
}
