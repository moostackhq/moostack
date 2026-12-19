package cli

import (
	"bytes"
	"errors"
	"io/fs"
	"maps"
	"math/rand/v2"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func writeClusterYAML(t *testing.T, home, content string) string {
	t.Helper()
	p := filepath.Join(home, "clusters", "default", "prod", "cluster.yaml")
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func commitClusterDir(t *testing.T, home, msg string) string {
	t.Helper()
	dir := filepath.Join(home, "clusters", "default", "prod")
	repo, err := gitrepo.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	head, err := repo.Commit(t.Context(), msg)
	if err != nil {
		t.Fatal(err)
	}
	return head
}

func TestClusterApplyDryRunSingleShotBootstrapAndNoOp(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.dns["console.c1.example.com"] = []netip.Addr{c.hosts["root@h1"].public}

	writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
domain: c1.example.com
nodes:
  node1:
    target: root@h1
    control_plane: true
  node10:
    target: root@h3
  node2:
    target: root@h2
features:
  metrics_server: true
`)
	headBefore := headOf(t, home)
	fp1 := ssh.FingerprintSHA256(c.hosts["root@h1"].key)
	fp2 := ssh.FingerprintSHA256(c.hosts["root@h2"].key)
	fp3 := ssh.FingerprintSHA256(c.hosts["root@h3"].key)

	stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "--dry-run")
	if err != nil {
		t.Fatalf("cluster apply --dry-run: %v\nstderr:\n%s", err, stderr)
	}
	if stdout != "" {
		t.Errorf("dry-run stdout = %q, want empty", stdout)
	}
	for _, want := range []string{
		"Plan for cluster prod:",
		"Nodes:",
		"+ node1 (control plane)",
		fp1,
		"+ node2 (node)",
		fp2,
		"+ node10 (node)",
		fp3,
		"Features:",
		"+ metrics_server: enabled",
		"Domain: none -> c1.example.com",
		"192.0.2.10",
	} {
		if !strings.Contains(stderr, want) {
			t.Errorf("dry-run plan missing %q:\n%s", want, stderr)
		}
	}
	if strings.Index(stderr, "+ node2 ") > strings.Index(stderr, "+ node10 ") {
		t.Errorf("workers not sorted by compareNames in plan:\n%s", stderr)
	}
	if c.locked || headOf(t, home) != headBefore || len(c.orch.made("AddNode")) != 0 {
		t.Fatalf("dry-run mutated state: locked=%t head=%s calls=%v", c.locked, headOf(t, home), c.orch.calls)
	}

	delete(c.dns, "console.c1.example.com")
	_, _, err = runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
	if err == nil || !strings.Contains(err.Error(), "console.c1.example.com doesn't resolve") || !strings.Contains(err.Error(), "192.0.2.10") {
		t.Fatalf("single-shot bootstrap without DNS = %v, want DNS record hint with preflight IP", err)
	}
	if len(c.orch.made("AddNode")) != 0 {
		t.Fatalf("AddNode called despite DNS failure: %v", c.orch.calls)
	}

	c.dns["console.c1.example.com"] = []netip.Addr{c.hosts["root@h1"].public}
	c.orch.calls = nil
	stdout, stderr, err = runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
	if err != nil {
		t.Fatalf("cluster apply -y: %v\nstderr:\n%s", err, stderr)
	}
	if !strings.Contains(stdout, "Applied cluster prod") {
		t.Errorf("stdout = %q, want Applied cluster prod", stdout)
	}

	var stageCalls []string
	for _, call := range c.orch.calls {
		switch {
		case strings.HasPrefix(call, "AddNode "),
			strings.HasPrefix(call, "JoinNode "),
			strings.HasPrefix(call, "ReconcileFeatures "),
			strings.HasPrefix(call, "ServeConsoleAt "),
			strings.HasPrefix(call, "ServeDefaultHostsUnder "):
			stageCalls = append(stageCalls, call)
		}
	}
	wantStages := []string{
		"AddNode node1",
		"JoinNode node2",
		"JoinNode node10",
		"ReconcileFeatures metrics_server=true",
		"ServeConsoleAt console.c1.example.com",
		"ServeDefaultHostsUnder c1.example.com",
	}
	if !slices.Equal(stageCalls, wantStages) {
		t.Errorf("stage calls = %v, want %v", stageCalls, wantStages)
	}

	headAfter := headOf(t, home)
	if headAfter == headBefore {
		t.Error("apply did not commit cluster.yaml and cluster.state.yaml")
	}
	if got := strings.TrimSpace(c.hosts["root@h1"].files[AppliedCommitFile]); got != headAfter {
		t.Errorf("Generation = %q, want HEAD %q", got, headAfter)
	}

	c.orch.calls = nil
	stdout, stderr, err = runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply")
	if err != nil {
		t.Fatalf("cluster apply no-op: %v\nstderr:\n%s", err, stderr)
	}
	if !strings.Contains(stdout, "up to date") {
		t.Errorf("no-op stdout = %q, want up to date", stdout)
	}
	if headOf(t, home) != headAfter {
		t.Error("no-op created a commit")
	}
	if c.locked {
		t.Error("no-op left lock held")
	}
}

func TestClusterApplyFiveStageOrderWithACMEFeaturesDomainAndRemovals(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.host("root@h4", "10.0.0.5")
	c.dns["console.c1.example.com"] = []netip.Addr{c.hosts["root@h1"].public}

	writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
  node10:
    target: root@h3
`)
	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("initial apply: %v\n%s", err, stderr)
	}

	writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
domain: c1.example.com
acme:
  email: ops@example.com
nodes:
  node1:
    target: root@h1
    control_plane: true
  node3:
    target: root@h4
features:
  metrics_server: true
`)
	c.orch.calls = nil
	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("combined apply: %v\n%s", err, stderr)
	}
	var stageCalls []string
	for _, call := range c.orch.calls {
		switch {
		case strings.HasPrefix(call, "AddNode "),
			strings.HasPrefix(call, "JoinNode "),
			strings.HasPrefix(call, "ReconcileACME "),
			strings.HasPrefix(call, "ReconcileFeatures "),
			strings.HasPrefix(call, "ServeConsoleAt "),
			strings.HasPrefix(call, "ServeDefaultHostsUnder "),
			strings.HasPrefix(call, "DeleteNode "):
			stageCalls = append(stageCalls, call)
		}
	}
	want := []string{
		"JoinNode node3",
		"ReconcileACME ops@example.com ",
		"ReconcileFeatures metrics_server=true",
		"ServeConsoleAt console.c1.example.com",
		"ServeDefaultHostsUnder c1.example.com",
		"DeleteNode node2",
		"DeleteNode node10",
	}
	if !slices.Equal(stageCalls, want) {
		t.Errorf("5-stage order = %v, want %v", stageCalls, want)
	}

	writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
`)
	c.orch.calls = nil
	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("teardown apply: %v\n%s", err, stderr)
	}
	var tearCalls []string
	for _, call := range c.orch.calls {
		if strings.HasPrefix(call, "DeleteNode ") || strings.HasPrefix(call, "Uninstall ") {
			tearCalls = append(tearCalls, call)
		}
	}
	if !slices.Equal(tearCalls, []string{"Uninstall node3", "DeleteNode node3", "Uninstall node1"}) {
		t.Errorf("teardown calls = %v, want [Uninstall node3, DeleteNode node3, Uninstall node1]", tearCalls)
	}
	statePath := filepath.Join(home, "clusters", "default", "prod", clusterdir.StateFileName)
	if _, err := os.Lstat(statePath); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("cluster.state.yaml still exists after CP removal: %v", err)
	}
}

func TestClusterApplyRefusesAllSixForbiddenMutationsAndAllowsMatchingTargetUpdate(t *testing.T) {
	t.Parallel()
	setupTwoNodes := func(t *testing.T) (*fakeCluster, string) {
		t.Helper()
		c, home := fakeProd(t)
		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
`)
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
			t.Fatalf("setup: %v\n%s", err, stderr)
		}
		return c, home
	}

	t.Run("1 engine version change while provisioned", func(t *testing.T) {
		t.Parallel()
		c, home := setupTwoNodes(t)
		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.36.0+k3s1
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
`)
		_, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
		if err == nil || !strings.Contains(err.Error(), "engine") {
			t.Fatalf("engine change = %v, want refusal naming engine", err)
		}
	})

	t.Run("2 swapping control_plane between provisioned nodes", func(t *testing.T) {
		t.Parallel()
		c, home := setupTwoNodes(t)
		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
nodes:
  node1:
    target: root@h1
  node2:
    target: root@h2
    control_plane: true
`)
		_, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
		if err == nil || !strings.Contains(err.Error(), "control_plane") {
			t.Fatalf("CP swap = %v, want refusal naming control_plane", err)
		}
	})

	t.Run("3 changing private_address on a provisioned node", func(t *testing.T) {
		t.Parallel()
		c, home := setupTwoNodes(t)
		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
    private_address: 10.0.0.99
`)
		_, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
		if err == nil || !strings.Contains(err.Error(), "private_address") {
			t.Fatalf("private_address change = %v, want refusal naming private_address", err)
		}
	})

	t.Run("4 removing control plane while stray or declared workers remain", func(t *testing.T) {
		t.Parallel()
		c, home := setupTwoNodes(t)
		c.nodes["stray"] = fakeClusterNode{ip: "10.0.0.9", arch: "amd64"}
		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
`)
		_, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
		if err == nil || !strings.Contains(err.Error(), "stray") {
			t.Fatalf("remove CP with stray worker = %v, want refusal naming stray", err)
		}

		delete(c.nodes, "stray")
		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
nodes:
  node3:
    target: root@h3
    control_plane: true
  node2:
    target: root@h2
`)
		_, _, err = runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
		if err == nil || !strings.Contains(err.Error(), "control plane") {
			t.Fatalf("replace CP while worker remains = %v, want refusal", err)
		}
	})

	t.Run("5 changing ref away from directory ref", func(t *testing.T) {
		t.Parallel()
		c, home := setupTwoNodes(t)
		writeClusterYAML(t, home, `version: "1.0"
ref: other
engine:
  type: k3s
  version: `+defaultEngine().Version+`
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
`)
		_, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
		if err == nil || !strings.Contains(err.Error(), "ref") {
			t.Fatalf("ref change = %v, want refusal naming ref", err)
		}
	})

	t.Run("6 target update refused on host key mismatch and allowed on matching host key", func(t *testing.T) {
		t.Parallel()
		c, home := setupTwoNodes(t)
		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h3
`)
		_, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
		if err == nil || !strings.Contains(err.Error(), "host key") {
			t.Fatalf("target update with wrong host key = %v, want host key mismatch refusal", err)
		}

		alias := *c.hosts["root@h2"]
		alias.target = "root@h2-alt"
		c.hosts["root@h2-alt"] = &alias
		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2-alt
`)
		_, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
		if err != nil {
			t.Fatalf("target update with matching host key: %v\n%s", err, stderr)
		}
		if !strings.Contains(stderr, "root@h2 -> root@h2-alt") {
			t.Errorf("plan missing target transition:\n%s", stderr)
		}
		got, err := prodDir(t, home).Node("node2")
		if err != nil || got.Target != "root@h2-alt" {
			t.Errorf("cluster.state.yaml node2 target = %q (%v), want root@h2-alt", got.Target, err)
		}
	})
}

func TestClusterApplyPinsHostKeyAcrossPlanAndApply(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
nodes:
  node1:
    target: root@h1
    control_plane: true
`)
	pt := &probeTerminal{
		out: &bytes.Buffer{},
		readLine: func() (string, error) {
			c.mu.Lock()
			c.hosts["root@h1"].key = testHostKey(t)
			c.mu.Unlock()
			return "y", nil
		},
	}
	_, _, err := runPlanCmd(t, t.Context(), c, home, home, pt, "cluster", "apply")
	if err == nil || !strings.Contains(err.Error(), "host key mismatch") {
		t.Fatalf("MITM key swap between plan and apply = %v, want host key mismatch refusal", err)
	}
	if len(c.orch.made("AddNode")) != 0 {
		t.Errorf("AddNode called despite host key mismatch: %v", c.orch.calls)
	}
}

func TestClusterApplyPartialFailureCheckpointsAndConvergesOnRetry(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.hosts["root@h3"].failInstall = true

	writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
  node3:
    target: root@h3
features:
  metrics_server: true
`)
	headBefore := headOf(t, home)
	_, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
	if err == nil {
		t.Fatalf("expected failure on node3\nstderr:\n%s", stderr)
	}
	if !strings.Contains(err.Error(), "cluster.state.yaml") || !strings.Contains(err.Error(), "cluster apply") {
		t.Errorf("partial failure error missing recovery hint: %v", err)
	}
	if headOf(t, home) != headBefore {
		t.Error("partial failure committed prematurely")
	}
	if got := c.hosts["root@h1"].files[AppliedCommitFile]; got != "" {
		t.Errorf("partial failure recorded Generation %q, want empty", got)
	}
	nodes, err := prodDir(t, home).Nodes()
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, n := range nodes {
		names = append(names, n.Name)
	}
	if !slices.Equal(names, []string{"node1", "node2"}) {
		t.Fatalf("checkpointed nodes = %v, want [node1 node2]", names)
	}

	c.hosts["root@h3"].failInstall = false
	c.orch.calls = nil
	stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
	if err != nil {
		t.Fatalf("retry cluster apply: %v\nstderr:\n%s", err, stderr)
	}
	if !strings.Contains(stdout, "Applied cluster prod") {
		t.Errorf("retry stdout = %q", stdout)
	}
	if got := c.orch.made("JoinNode"); !slices.Equal(got, []string{"JoinNode node3"}) {
		t.Errorf("retry JoinNode calls = %v, want [JoinNode node3] only", got)
	}
	headAfter := headOf(t, home)
	if headAfter == headBefore {
		t.Error("retry did not commit on full success")
	}
	if got := strings.TrimSpace(c.hosts["root@h1"].files[AppliedCommitFile]); got != headAfter {
		t.Errorf("Generation after retry = %q, want %q", got, headAfter)
	}
}

func TestClusterApplyGitSafetyAndLiveVsRecordedDiffing(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
nodes:
  node1:
    target: root@h1
    control_plane: true
features:
  metrics_server: true
`)
	strayFile := filepath.Join(home, "clusters", "default", "prod", "notes.txt")
	if err := os.WriteFile(strayFile, []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
	if err == nil || !strings.Contains(err.Error(), "notes.txt") {
		t.Fatalf("unrelated untracked file = %v, want refusal naming notes.txt", err)
	}
	if c.locked || len(c.orch.made("AddNode")) != 0 {
		t.Fatal("apply touched cluster despite unrelated dirty file")
	}
	if err := os.Remove(strayFile); err != nil {
		t.Fatal(err)
	}

	commitClusterDir(t, home, "commit desired")
	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("initial apply: %v\n%s", err, stderr)
	}
	headClean := headOf(t, home)

	if err := c.orch.Fake.ReconcileFeatures(t.Context(), model.ClusterFeatures{MetricsServer: false}, nil); err != nil {
		t.Fatal(err)
	}
	_, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
	if err != nil {
		t.Fatalf("healing apply: %v\n%s", err, stderr)
	}
	if !strings.Contains(stderr, "+ metrics_server: enabled") {
		t.Errorf("healing plan missing metrics_server:\n%s", stderr)
	}
	if headOf(t, home) != headClean {
		t.Errorf("healing clean cluster created an empty commit: %s != %s", headOf(t, home), headClean)
	}

	c.nodes["stray"] = fakeClusterNode{ip: "10.0.0.9", arch: "amd64"}
	stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "--dry-run")
	if err != nil {
		t.Fatalf("dry-run with stray: %v\n%s", err, stderr)
	}
	if !strings.Contains(stderr, "stray") || !strings.Contains(stdout, "up to date") {
		t.Errorf("stray dry-run stdout=%q stderr=%q", stdout, stderr)
	}
	delete(c.nodes, "stray")

	writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+defaultEngine().Version+`
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
features:
  metrics_server: true
`)
	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("add node2: %v\n%s", err, stderr)
	}
	delete(c.nodes, "node2")
	_, _, err = runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
	if err == nil || !strings.Contains(err.Error(), "node2") || !strings.Contains(err.Error(), "missing from the live cluster") {
		t.Fatalf("missing live node = %v, want refusal naming node2", err)
	}
}

func TestImperativeShortcutsRefuseDriftPreserveCommentsAndLeaveFileUntouchedOnAbort(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.dns["console.c1.example.com"] = []netip.Addr{c.hosts["root@h1"].public}

	clusterPath := writeClusterYAML(t, home, "# Top comment\nversion: \"1.0\"\nref: prod\n\n# Engine comment\nengine:\n  type: k3s\n  version: "+defaultEngine().Version+"\n")
	commitClusterDir(t, home, "add comments")

	beforeDecline, _ := os.ReadFile(clusterPath)
	ptDecline := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "n", nil }}
	if _, _, err := runPlanCmd(t, t.Context(), c, home, home, ptDecline, "cluster", "node-add", "root@h1"); !errors.Is(err, errAborted) {
		t.Fatalf("declined node-add = %v, want errAborted", err)
	}
	afterDecline, _ := os.ReadFile(clusterPath)
	if !bytes.Equal(beforeDecline, afterDecline) {
		t.Errorf("declined node-add modified cluster.yaml:\n%s", afterDecline)
	}

	c.hosts["root@h1"].memMiB = 512
	if _, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "node-add", "-y", "root@h1"); err == nil {
		t.Fatal("expected preflight failure")
	}
	afterPreflight, _ := os.ReadFile(clusterPath)
	if !bytes.Equal(beforeDecline, afterPreflight) {
		t.Errorf("preflight failure modified cluster.yaml:\n%s", afterPreflight)
	}
	c.hosts["root@h1"].memMiB = 1974

	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "node-add", "-y", "root@h1"); err != nil {
		t.Fatalf("node-add h1: %v\n%s", err, stderr)
	}
	raw, _ := os.ReadFile(clusterPath)
	if !strings.Contains(string(raw), "# Top comment") || !strings.Contains(string(raw), "# Engine comment") {
		t.Errorf("node-add dropped comments:\n%s", raw)
	}

	delete(c.dns, "console.c1.example.com")
	beforeDNS, _ := os.ReadFile(clusterPath)
	if _, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "domain", "-y", "c1.example.com"); err == nil {
		t.Fatal("expected DNS failure")
	}
	afterDNS, _ := os.ReadFile(clusterPath)
	if !bytes.Equal(beforeDNS, afterDNS) {
		t.Errorf("DNS failure modified cluster.yaml:\n%s", afterDNS)
	}

	c.dns["console.c1.example.com"] = []netip.Addr{c.hosts["root@h1"].public}
	withFeature := string(raw) + "\nfeatures:\n  metrics_server: true\n"
	writeClusterYAML(t, home, withFeature)
	commitClusterDir(t, home, "enable metrics_server without apply")

	for _, args := range [][]string{
		{"cluster", "node-add", "-y", "root@h2"},
		{"cluster", "node-remove", "-y", "node1"},
		{"cluster", "domain", "-y", "c1.example.com"},
	} {
		_, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, args...)
		if err == nil || !strings.Contains(err.Error(), "cluster apply") {
			t.Errorf("%v with unapplied feature drift = %v, want refusal pointing to cluster apply", args, err)
		}
	}

	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("cluster apply: %v\n%s", err, stderr)
	}
	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "domain", "-y", "c1.example.com"); err != nil {
		t.Fatalf("cluster domain after apply: %v\n%s", err, stderr)
	}
	finalRaw, _ := os.ReadFile(clusterPath)
	for _, want := range []string{"# Top comment", "# Engine comment", "domain: c1.example.com", "metrics_server: true"} {
		if !strings.Contains(string(finalRaw), want) {
			t.Errorf("cluster.yaml missing %q after shortcut domain:\n%s", want, finalRaw)
		}
	}
}

func TestClusterApplyPlanGoldenAndSanitization(t *testing.T) {
	t.Parallel()
	plan := formatClusterPlan(&cluster.Plan{
		Ref:    "prod",
		Engine: defaultEngine(),
		CPName: "node1",
		AddCP: &cluster.PlannedNodeAdd{
			Node: clusterdir.Node{
				Name:           "node1",
				Target:         "root@h1",
				ControlPlane:   true,
				PrivateAddress: netip.MustParseAddr("10.0.0.2"),
				Interface:      "ens10",
				PublicAddress:  netip.MustParseAddr("192.0.2.10"),
				Architecture:   "amd64",
				MemoryMiB:      2048,
			},
			Fingerprint: "SHA256:test-cp-key",
		},
		AddWorkers: []cluster.PlannedNodeAdd{{
			Node: clusterdir.Node{
				Name:           "node2",
				Target:         "root@h2",
				PrivateAddress: netip.MustParseAddr("10.0.0.3"),
				Interface:      "ens10",
				Architecture:   "arm64",
				MemoryMiB:      1024,
			},
			Fingerprint: "SHA256:test-worker-key",
		}},
		TargetUpdates: []cluster.PlannedTargetUpdate{{
			Name:      "node3",
			OldTarget: "root@h3",
			NewTarget: "ops@h3-alt",
		}},
		RemoveWorkers: []cluster.PlannedNodeRemove{{
			Name:          "node4",
			Node:          clusterdir.Node{Name: "node4", Target: "root@h4"},
			InDir:         true,
			OnCluster:     true,
			HostReachable: true,
			LoseVolumes:   true,
		}},
		ACME: &cluster.PlannedACMEChange{
			From: model.ACMEConfig{Email: "old@example.com"},
			To:   model.ACMEConfig{Email: "new@example.com", Server: "https://acme.example.test/dir", CA: "PEM"},
		},
		Features: &cluster.PlannedFeaturesChange{
			From: model.ClusterFeatures{MetricsServer: false},
			To:   model.ClusterFeatures{MetricsServer: true},
		},
		Domain: &cluster.PlannedDomainChange{
			From:     "old.example.com",
			To:       "new.example.com",
			Resolved: []netip.Addr{netip.MustParseAddr("192.0.2.10")},
		},
		Warnings: []string{
			"stray node stray is on prod but not in cluster.yaml or cluster.state.yaml; remove it with mooctl -c prod cluster node-remove stray",
		},
	})
	golden(t, "cluster-apply-plan.golden", plan)

	dirty := formatClusterPlan(&cluster.Plan{
		Ref:      "prod\x1b[31m\ninjected",
		Engine:   clusterdir.Engine{Type: "k3s\x1b[0m", Version: "v1\x07"},
		Warnings: []string{"bad\x1b[31m\nforged"},
	})
	if strings.Contains(dirty, "\x1b") || strings.Contains(dirty, "\ninjected") || strings.Contains(dirty, "\nforged") {
		t.Errorf("formatClusterPlan leaked ANSI or injected newline:\n%q", dirty)
	}
}

func TestClusterApplyLifecycleStateMachine(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	h1 := c.hosts["root@h1"]
	c.hosts["ops@h2-alt"] = c.hosts["root@h2"]
	c.dns["console.one.example.com"] = []netip.Addr{h1.public}
	c.dns["console.two.example.com"] = []netip.Addr{h1.public}
	ver := defaultEngine().Version

	applyAndVerifyNoOp := func(step, yamlText string) {
		t.Helper()
		writeClusterYAML(t, home, yamlText)
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
			t.Fatalf("%s: apply failed: %v\n%s", step, err, stderr)
		}
		stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
		if err != nil {
			t.Fatalf("%s: repeat apply failed: %v\n%s", step, err, stderr)
		}
		if !strings.Contains(stdout, "up to date") {
			t.Fatalf("%s: repeat apply not a no-op: stdout=%q stderr=%q", step, stdout, stderr)
		}
	}

	applyAndVerifyNoOp("bootstrap", `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
domain: one.example.com
features:
  metrics_server: true
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
`)

	clusterDirPath := filepath.Join(home, "clusters", "default", "prod")
	readState := func() clusterdir.State {
		t.Helper()
		d, err := clusterdir.Open(clusterDirPath)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		st, _, err := d.State()
		if err != nil {
			t.Fatalf("State: %v", err)
		}
		return st
	}
	liveState := func() model.ClusterState {
		t.Helper()
		st, err := c.orch.ClusterState(t.Context())
		if err != nil {
			t.Fatalf("ClusterState: %v", err)
		}
		return st
	}

	applyAndVerifyNoOp("update-target-domain-features", `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
domain: two.example.com
features:
  metrics_server: false
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: ops@h2-alt
`)
	if got := readState().Nodes[1].Target; got != "ops@h2-alt" {
		t.Fatalf("node2 target = %q, want ops@h2-alt", got)
	}

	applyAndVerifyNoOp("remove-domain-and-worker", `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
nodes:
  node1:
    target: root@h1
    control_plane: true
`)
	if len(readState().Nodes) != 1 || liveState().Domain != "" {
		t.Fatalf("after worker+domain removal: state=%d domain=%q", len(readState().Nodes), liveState().Domain)
	}

	applyAndVerifyNoOp("remove-cp", `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
`)
	if _, err := os.Stat(filepath.Join(clusterDirPath, "cluster.state.yaml")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cluster.state.yaml still exists after CP removal: %v", err)
	}

	applyAndVerifyNoOp("re-bootstrap", `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
nodes:
  node1:
    target: root@h1
    control_plane: true
`)
	if got := len(readState().Nodes); got != 1 {
		t.Fatalf("after re-bootstrap: state nodes = %d, want 1", got)
	}
}

func TestClusterApplyReviewEdgeCases(t *testing.T) {
	t.Parallel()
	ver := defaultEngine().Version

	t.Run("one_node_add_does_not_swallow_nodes_api_error", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		c.orch.Fail("Nodes", errors.New("api server down"))
		if _, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "node-add", "-y", "root@h2"); err == nil || !strings.Contains(err.Error(), "api server down") {
			t.Fatalf("node-add with Nodes failure = %v, want api server down", err)
		}
	})

	t.Run("public_cluster_zero_live_acme_refuses_unapplied_acme_on_shortcuts", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		c.dns["console.c1.example.com"] = []netip.Addr{c.hosts["root@h1"].public}
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
acme:
  email: ops@example.com
nodes:
  node1:
    target: root@h1
    control_plane: true
`)
		commitClusterDir(t, home, "set acme email without apply")
		if _, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "node-add", "-y", "root@h2"); err == nil || !strings.Contains(err.Error(), "ACME drift") {
			t.Fatalf("node-add with unapplied ACME drift = %v, want ACME drift refusal", err)
		}
		if _, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "domain", "-y", "c1.example.com"); err == nil || !strings.Contains(err.Error(), "ACME drift") {
			t.Fatalf("domain with unapplied ACME drift = %v, want ACME drift refusal", err)
		}
	})

	t.Run("single_shot_bootstrap_private_cp_and_public_worker_reconciles_acme", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		c.hosts["root@h1"].public = netip.Addr{}
		c.hosts["root@h2"].public = netip.MustParseAddr("192.0.2.20")
		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
acme:
  email: ops@example.com
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
`)
		_, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
		if err != nil {
			t.Fatalf("single-shot private CP + public worker apply: %v\n%s", err, stderr)
		}
		if !strings.Contains(stderr, "ACME:") || !strings.Contains(stderr, "+ email: ops@example.com") {
			t.Errorf("plan missing ACME section:\n%s", stderr)
		}
		if got := c.orch.made("ReconcileACME"); len(got) != 1 {
			t.Errorf("ReconcileACME calls = %v, want 1", got)
		}
	})

	t.Run("dirty_state_with_matching_cluster_yaml_prints_state_plan_and_commits", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		c.hosts["root@h3"].failInstall = true
		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
  node3:
    target: root@h3
`)
		if _, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err == nil {
			t.Fatal("expected partial failure on node3")
		}
		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
`)
		headBefore := headOf(t, home)
		_, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
		if err != nil {
			t.Fatalf("apply to commit pending state: %v\n%s", err, stderr)
		}
		if !strings.Contains(stderr, "State:\n    ~ commit pending cluster files and record generation") {
			t.Errorf("dirty-state plan missing State section:\n%s", stderr)
		}
		if headOf(t, home) == headBefore {
			t.Errorf("dirty-state apply did not commit cluster.state.yaml")
		}
	})
}

func TestClusterApplyModelStateMachine(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	c.host("root@h4", "10.0.0.5")
	c.hosts["ops@h2-alt"] = c.hosts["root@h2"]
	c.hosts["ops@h1-alt"] = c.hosts["root@h1"]
	for _, dom := range []string{"a.example.com", "b.example.com"} {
		c.dns["console."+dom] = []netip.Addr{c.hosts["root@h1"].public}
	}
	ver := defaultEngine().Version
	dirPath := filepath.Join(home, "clusters", "default", "prod")

	type modelState struct {
		cpTarget string
		workers  map[string]string
		metrics  bool
		domain   string
		email    string
	}
	want := modelState{workers: map[string]string{}}
	rng := rand.New(rand.NewPCG(13, 20261215))

	render := func(m modelState) string {
		var b strings.Builder
		b.WriteString("version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: " + ver + "\n")
		if m.domain != "" {
			b.WriteString("domain: " + m.domain + "\n")
		}
		if m.email != "" {
			b.WriteString("acme:\n  email: " + m.email + "\n")
		}
		if m.metrics {
			b.WriteString("features:\n  metrics_server: true\n")
		}
		if m.cpTarget != "" {
			b.WriteString("nodes:\n  node1:\n    target: " + m.cpTarget + "\n    control_plane: true\n")
			workerNames := slices.Collect(maps.Keys(m.workers))
			slices.SortFunc(workerNames, clusterdir.CompareNames)
			for _, name := range workerNames {
				b.WriteString("  " + name + ":\n    target: " + m.workers[name] + "\n")
			}
		}
		return b.String()
	}

	verify := func(step int) {
		t.Helper()
		d, err := clusterdir.Open(dirPath)
		if err != nil {
			t.Fatalf("step %d Open: %v", step, err)
		}
		st, hasState, err := d.State()
		if err != nil {
			t.Fatalf("step %d State: %v", step, err)
		}
		if want.cpTarget == "" {
			if hasState {
				t.Fatalf("step %d: expected no state file, got %+v", step, st.Nodes)
			}
			return
		}
		if !hasState || len(st.Nodes) != 1+len(want.workers) {
			t.Fatalf("step %d: state nodes = %d, want %d", step, len(st.Nodes), 1+len(want.workers))
		}
		live, err := c.orch.ClusterState(t.Context())
		if err != nil {
			t.Fatalf("step %d ClusterState: %v", step, err)
		}
		if live.Features.MetricsServer != want.metrics {
			t.Fatalf("step %d: live metrics = %t, want %t", step, live.Features.MetricsServer, want.metrics)
		}
		if live.Domain != want.domain {
			t.Fatalf("step %d: live domain = %q, want %q", step, live.Domain, want.domain)
		}
		stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
		if err != nil || !strings.Contains(stdout, "up to date") {
			t.Fatalf("step %d: repeat apply not no-op: err=%v stdout=%q stderr=%q", step, err, stdout, stderr)
		}
	}

	for step := range 20 {
		if want.cpTarget == "" {
			want.cpTarget = "root@h1"
			if rng.IntN(2) == 0 {
				want.workers["node2"] = "root@h2"
			}
			want.metrics = rng.IntN(2) == 0
			if rng.IntN(2) == 0 {
				want.domain = "a.example.com"
			}
		} else {
			switch rng.IntN(7) {
			case 0:
				if _, ok := want.workers["node2"]; !ok {
					want.workers["node2"] = "root@h2"
				} else if _, ok := want.workers["node10"]; !ok {
					want.workers["node10"] = "root@h3"
				}
			case 1:
				if cur, ok := want.workers["node2"]; ok {
					if cur == "root@h2" {
						want.workers["node2"] = "ops@h2-alt"
					} else {
						want.workers["node2"] = "root@h2"
					}
				} else if want.cpTarget == "root@h1" {
					want.cpTarget = "ops@h1-alt"
				} else {
					want.cpTarget = "root@h1"
				}
			case 2:
				want.metrics = !want.metrics
			case 3:
				switch want.domain {
				case "":
					want.domain = "a.example.com"
				case "a.example.com":
					want.domain = "b.example.com"
				default:
					want.domain = ""
				}
			case 4:
				if want.email == "" {
					want.email = "ops@example.com"
				} else {
					want.email = ""
				}
			case 5:
				if _, ok := want.workers["node10"]; ok {
					delete(want.workers, "node10")
				} else if _, ok := want.workers["node2"]; ok {
					delete(want.workers, "node2")
				}
			case 6:
				want.workers = map[string]string{}
				want.cpTarget = ""
				want.domain = ""
				want.metrics = false
				want.email = ""
			}
		}
		writeClusterYAML(t, home, render(want))
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
			t.Fatalf("step %d apply failed: %v\n%s", step, err, stderr)
		}
		verify(step)
	}
}

func TestClusterApplyCrashPointsAndRemoteEdgePartitions(t *testing.T) {
	t.Parallel()
	ver := defaultEngine().Version

	t.Run("crash_points_across_stages_converge_on_retry", func(t *testing.T) {
		t.Parallel()
		for _, stage := range []string{"ReconcileACME", "ReconcileFeatures", "ServeConsoleAt"} {
			t.Run(stage, func(t *testing.T) {
				t.Parallel()
				c, home := fakeProd(t)
				c.dns["console.c1.example.com"] = []netip.Addr{c.hosts["root@h1"].public}
				mustRun(t, c, home, "cluster", "node-add", "root@h1")
				writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
domain: c1.example.com
acme:
  email: ops@example.com
features:
  metrics_server: true
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
`)
				c.orch.Fail(stage, errors.New("injected failure"))
				headBefore := headOf(t, home)
				if _, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err == nil {
					t.Fatalf("expected failure at %s", stage)
				}
				if headOf(t, home) != headBefore {
					t.Fatalf("HEAD advanced on failure at %s", stage)
				}
				c.orch.Fail(stage, nil)
				if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
					t.Fatalf("retry after %s failure: %v\n%s", stage, err, stderr)
				}
				if headOf(t, home) == headBefore {
					t.Fatalf("HEAD did not advance after retry convergence (%s)", stage)
				}
			})
		}
	})

	t.Run("lose_volumes_unreachable_decline_non_tty_and_target_reuse", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		mustRun(t, c, home, "cluster", "node-add", "root@h2")

		if _, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "extra"); err == nil {
			t.Fatal("apply with extra positional arg should fail")
		}

		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
nodes:
  node1:
    target: root@h1
    control_plane: true
  node3:
    target: root@h2
`)
		if _, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err == nil || !strings.Contains(err.Error(), "currently used by provisioned node node2") {
			t.Fatalf("reusing removed node target in one apply = %v, want upfront refusal", err)
		}

		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
nodes:
  node1:
    target: root@h1
    control_plane: true
`)
		if _, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply"); err == nil || !strings.Contains(err.Error(), "pass -y or --yes") {
			t.Fatalf("non-TTY apply without -y = %v", err)
		}
		ptNo := &probeTerminal{out: &bytes.Buffer{}, readLine: func() (string, error) { return "n", nil }}
		if _, _, err := runPlanCmd(t, t.Context(), c, home, home, ptNo, "cluster", "apply"); !errors.Is(err, errAborted) {
			t.Fatalf("declined apply = %v, want errAborted", err)
		}

		c.orch.Volumes["node2"] = []string{"data-vol"}
		if _, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err == nil || !strings.Contains(err.Error(), "--lose-volumes") {
			t.Fatalf("apply removing volume-holding worker without --lose-volumes = %v", err)
		}
		c.hosts["root@h2"].unreachable = true
		if _, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y", "--lose-volumes"); err == nil || !strings.Contains(err.Error(), "--unreachable") {
			t.Fatalf("apply removing unreachable worker without --unreachable = %v", err)
		}
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y", "--lose-volumes", "--unreachable"); err != nil {
			t.Fatalf("apply --lose-volumes --unreachable: %v\n%s", err, stderr)
		}
		if _, exists := c.nodes["node2"]; exists {
			t.Fatal("node2 still on cluster after --lose-volumes --unreachable apply")
		}
	})

	t.Run("worker_mitm_pinning_cp_target_update_and_remote_fast_forward", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		withRemote(t, c, home)
		c.hosts["ops@h1-alt"] = c.hosts["root@h1"]
		mustRun(t, c, home, "cluster", "node-add", "root@h1")

		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
nodes:
  node1:
    target: ops@h1-alt
    control_plane: true
  node2:
    target: root@h2
`)
		ptSwap := &probeTerminal{
			out: &bytes.Buffer{},
			readLine: func() (string, error) {
				c.hosts["root@h2"].key = c.hosts["root@h3"].key
				return "y", nil
			},
		}
		if _, _, err := runPlanCmd(t, t.Context(), c, home, home, ptSwap, "cluster", "apply"); err == nil || !strings.Contains(err.Error(), "host key mismatch") {
			t.Fatalf("worker plan-to-apply MITM swap = %v, want host key mismatch", err)
		}

		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
nodes:
  node1:
    target: ops@h1-alt
    control_plane: true
`)
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
			t.Fatalf("CP matching target update failed: %v\n%s", err, stderr)
		}

		writeClusterYAML(t, home, "# comment-only edit\nversion: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: "+ver+"\nnodes:\n  node1:\n    target: ops@h1-alt\n    control_plane: true\n")
		headBefore := headOf(t, home)
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
			t.Fatalf("comment-only cluster.yaml apply failed: %v\n%s", err, stderr)
		}
		if headOf(t, home) == headBefore {
			t.Error("comment-only cluster.yaml apply did not commit dirty cluster.yaml")
		}
	})

	t.Run("private_only_acme_note_and_unreachable_cp_refuses_stage3_changes", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		c.hosts["root@h1"].public = netip.Addr{}
		c.hosts["root@h2"].public = netip.Addr{}
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		mustRun(t, c, home, "cluster", "node-add", "root@h2")

		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
acme:
  email: private@example.com
nodes:
  node1:
    target: root@h1
    control_plane: true
  node2:
    target: root@h2
`)
		_, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
		if err != nil {
			t.Fatalf("private-only ACME apply: %v\n%s", err, stderr)
		}
		if !strings.Contains(stderr, "ACME activates once a node with a public address joins") {
			t.Errorf("private-only ACME plan missing note:\n%s", stderr)
		}
		if got := c.orch.made("ReconcileACME"); len(got) != 0 {
			t.Errorf("private-only ACME called ReconcileACME: %v", got)
		}

		c.hosts["root@h1"].unreachable = true
		writeClusterYAML(t, home, `version: "1.0"
ref: prod
engine:
  type: k3s
  version: `+ver+`
acme:
  email: private@example.com
features:
  metrics_server: true
nodes:
  node1:
    target: root@h1
    control_plane: true
`)
		if _, _, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y", "--unreachable"); err == nil {
			t.Fatal("apply --unreachable with unreachable CP and Stage 3 feature edit should fail")
		}
	})
}

var _ orchestrator.Orchestrator = (*fakeOrchestrator)(nil)
