package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/terminal"
)

type typist struct {
	out   *bytes.Buffer
	lines []string
}

func (t *typist) Write(p []byte) (int, error) { return t.out.Write(p) }

func (t *typist) ReadLine() (string, error) {
	if len(t.lines) == 0 {
		return "", io.EOF
	}
	line := t.lines[0]
	t.lines = t.lines[1:]
	return line, nil
}

func (t *typist) ReadPassword() ([]byte, error) { return nil, io.EOF }

func (t *typist) Close() error { return nil }

func typing(t *testing.T, c *fakeCluster, home string, lines []string, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
		tt := &typist{out: &out, lines: lines}
		return tt, tt
	}
	err := New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
	return out.String(), err
}

func TestClusterListShowsEveryClusterItsNodesAndTheDefault(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	key := filepath.Join(home, "id_ed25519")
	if out, err := mooctl(t, home, home, "cluster", "list"); err != nil || !strings.Contains(out, "prod") {
		t.Fatalf("list = %v\n%s", err, out)
	}
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	if out, err := mooctl(t, home, home, "--key", key, "cluster", "init", "acme/staging"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if err := os.WriteFile(filepath.Join(home, "clusters", "default", "notes.txt"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := mooctl(t, home, home, "cluster", "list")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	want := "CLUSTER       NODES  ACTIVE\nacme/staging  0      yes\nprod          2      \n"
	if out != want {
		t.Errorf("list:\n%s\nwant:\n%s", out, want)
	}
}

func TestClusterListWithoutClusters(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	if out, err := mooctl(t, home, home, "cluster", "list"); err != nil || out != "No clusters.\n" {
		t.Errorf("list = %v\n%s", err, out)
	}
}

func TestClusterInitSaysWhichClusterIsActive(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	key := sshKey(t, home)
	out, err := mooctl(t, home, home, "--key", key, "cluster", "init", "first")
	if err != nil || !strings.HasPrefix(out, "Created cluster first\nActive cluster: first\n") {
		t.Fatalf("init = %v\n%s", err, out)
	}
	out, err = mooctl(t, home, home, "--key", key, "cluster", "init", "second")
	if err != nil || !strings.HasPrefix(out, "Created cluster second\nActive cluster: second\n") {
		t.Fatalf("init = %v\n%s", err, out)
	}
	out, err = mooctl(t, home, home, "--key", key, "-C", filepath.Join(home, "elsewhere"), "cluster", "init", "third")
	if err != nil || !strings.HasPrefix(out, "Created cluster third\n") || strings.Contains(out, "Active cluster") {
		t.Fatalf("init = %v\n%s", err, out)
	}
}

func TestNodeAndAppCommandsNameTheirClusterFirst(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"cluster", "node-add", "root@h1"}, "Connecting to root@h1 for prod...\nPlan for cluster prod:\n"},
		{[]string{"cluster", "node-add", "root@h2"}, "Connecting to root@h2 for prod...\nPlan for cluster prod:\n"},
		{[]string{"cluster", "node-remove", "node2"}, "Removing node2 from prod\n"},
		{[]string{"cluster", "node-remove", "node1", "--yes"}, "Removing node1 from prod\n"},
	} {
		if out := mustRun(t, c, home, tc.args...); !strings.HasPrefix(out, tc.want) {
			t.Errorf("%v:\n%s\nwant it to start with %q", tc.args, out, tc.want)
		}
	}
}

func TestClusterRemoveUninstallsEveryNodeAndDeletesTheDirectory(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	dir := prodDir(t, home).Path
	out, err := typing(t, c, home, []string{"prod"}, "cluster", "remove", "prod")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	for _, want := range []string{
		"Connecting to prod...\n  node1: connected\n  node2: connected\nRemoving cluster prod:\n",
		"- k3s is uninstalled from node2 (root@h2), node1 (root@h1): every app there stops, and its volumes are deleted\n",
		"- the cluster directory " + dir + " is deleted, with its secret store\n",
		"This can't be undone. Type the cluster's name to remove it: ",
		"Uninstalling k3s from node2...\nUninstalling k3s from node1...\n",
		"Removed cluster prod\nActive cluster: none\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	for _, h := range []string{"root@h1", "root@h2"} {
		if l := left(c.hosts[h]); l != "" {
			t.Errorf("%s still has %s", h, l)
		}
	}
	if strings.Contains(out, "remote") {
		t.Errorf("output names a remote the cluster doesn't have:\n%s", out)
	}
	for _, h := range []string{"root@h1", "root@h2"} {
		if c.hosts[h].k3s {
			t.Errorf("%s still has k3s", h)
		}
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Errorf("the cluster directory is still there: %v", err)
	}
	if _, err := os.Stat(filepath.Dir(dir)); !os.IsNotExist(err) {
		t.Errorf("the prefix's directory is still there: %v", err)
	}
	if out, err := mooctl(t, home, home, "cluster", "use"); err == nil {
		t.Errorf("there is still a default cluster: %s", out)
	}
}

func TestClusterRemoveKeepsTheActiveClusterAndThePrefixOfOtherClusters(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	key := filepath.Join(home, "id_ed25519")
	if out, err := mooctl(t, home, home, "--key", key, "cluster", "init", "other"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "cluster", "use", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	out, err := typing(t, c, home, []string{"other"}, "cluster", "remove", "other")
	if err != nil || !strings.HasSuffix(out, "Removed cluster other\n") {
		t.Fatalf("remove = %v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "cluster", "list"); err != nil || out != "CLUSTER  NODES  ACTIVE\nprod     0      yes\n" {
		t.Errorf("list = %v\n%s", err, out)
	}
}

func TestClusterRemoveChangesNothingUnlessTheNameIsTyped(t *testing.T) {
	t.Parallel()
	for name, lines := range map[string][]string{
		"another name":   {"prodd"},
		"yes":            {"yes"},
		"nothing":        {""},
		"a closed input": nil,
	} {
		t.Run(name, func(t *testing.T) {
			c, home := fakeProd(t)
			mustRun(t, c, home, "cluster", "node-add", "root@h1")
			out, err := typing(t, c, home, lines, "cluster", "remove", "prod")
			if err == nil {
				t.Fatalf("removed:\n%s", out)
			}
			if !c.hosts["root@h1"].k3s {
				t.Error("k3s was uninstalled")
			}
			if got := nodeNames(t, home); len(got) != 1 {
				t.Errorf("nodes = %v", got)
			}
		})
	}
}

func TestClusterRemoveNeedsATerminal(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	out, err := onFake(t, c, home, "cluster", "remove", "prod")
	if err == nil || !strings.Contains(err.Error(), "terminal") || out != "" {
		t.Fatalf("remove = %v, printed:\n%s\nwant the refusal before it connects", err, out)
	}
	if !c.hosts["root@h1"].k3s {
		t.Error("k3s was uninstalled")
	}
}

func TestClusterRemoveOfAnUnreachableNode(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	c.hosts["root@h1"].unreachable = true

	out, err := typing(t, c, home, []string{"prod"}, "cluster", "remove", "prod")
	if err == nil || !strings.Contains(err.Error(), "--unreachable") {
		t.Fatalf("remove = %v\n%s", err, out)
	}
	if strings.Contains(out, "Type the cluster's name") {
		t.Errorf("it asked before refusing:\n%s", out)
	}
	if !c.hosts["root@h2"].k3s {
		t.Error("k3s was uninstalled from the node that can be reached")
	}

	out, err = typing(t, c, home, []string{"prod"}, "cluster", "remove", "prod", "--unreachable")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	for _, want := range []string{
		"- k3s is uninstalled from node2 (root@h2): every app",
		"- node1 (root@h1) can't be reached: k3s stays there\n",
		"Removed cluster prod\n",
		"Warning: node1 (root@h1) couldn't be reached; if k3s still runs there, uninstall it there.\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	if c.hosts["root@h2"].k3s {
		t.Error("node2 still has k3s")
	}
	if _, err := os.Stat(filepath.Join(home, "clusters", "default", "prod")); !os.IsNotExist(err) {
		t.Errorf("the cluster directory is still there: %v", err)
	}
}

func TestClusterRemoveSaysItsRemoteKeepsACopy(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	bare := filepath.Join(t.TempDir(), "remote.git")
	git(t, home, "init", "--bare", "-q", bare)
	if out, err := mooctl(t, home, home, "-c", "prod", "cluster", "remote", bare); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	out, err := typing(t, c, home, []string{"prod"}, "cluster", "remove", "prod")
	if err != nil || !strings.Contains(out, "- its git remote keeps what was pushed\n") {
		t.Fatalf("remove = %v\n%s", err, out)
	}
}

func TestClusterRemoveOfAClusterThatIsntThere(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	out, err := typing(t, c, home, []string{"gone"}, "cluster", "remove", "gone")
	if err == nil || !strings.Contains(err.Error(), "no cluster directory") {
		t.Errorf("remove = %v\n%s", err, out)
	}
}

func TestClusterRemoveWaitsForNoOtherOperation(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	c.locked = true
	out, err := typing(t, c, home, []string{"prod"}, "cluster", "remove", "prod")
	if err == nil || !strings.Contains(err.Error(), "another mooctl operation") {
		t.Fatalf("remove = %v\n%s", err, out)
	}
	if !c.hosts["root@h2"].k3s || !c.hosts["root@h1"].k3s {
		t.Error("k3s was uninstalled while another operation ran")
	}
}

func TestClusterRemoveRefusesANameThatIsntTheDirectorysCluster(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	dir := prodDir(t, home).Path
	out, err := typing(t, c, home, []string{"staging"}, "-C", dir, "cluster", "remove", "staging")
	if err == nil || !strings.Contains(err.Error(), "is cluster prod, not staging") {
		t.Errorf("remove = %v\n%s", err, out)
	}
	if !c.hosts["root@h1"].k3s {
		t.Error("k3s was uninstalled from prod's node")
	}
	if _, err := os.Stat(dir); err != nil {
		t.Errorf("prod's directory: %v", err)
	}
	if out, err := typing(t, c, home, []string{"prod"}, "-C", dir, "cluster", "remove", "prod"); err != nil || c.hosts["root@h1"].k3s {
		t.Errorf("remove under its own name = %v, k3s on h1 %v\n%s", err, c.hosts["root@h1"].k3s, out)
	}
}

func teammateAddsNode2(t *testing.T, c *fakeCluster, home string) string {
	t.Helper()
	dir := prodDir(t, home).Path
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	clusterBytes, err := os.ReadFile(filepath.Join(dir, clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	stateBytes, err := os.ReadFile(filepath.Join(dir, clusterdir.StateFileName))
	if err != nil {
		t.Fatal(err)
	}
	git(t, dir, "reset", "--quiet", "--hard", "HEAD~1")
	remote := filepath.Join(t.TempDir(), "prod.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	mustRun(t, c, home, "cluster", "remote", remote)
	elsewhere := filepath.Join(t.TempDir(), "prod")
	git(t, home, "clone", "--quiet", remote, elsewhere)
	if err := os.WriteFile(filepath.Join(elsewhere, clusterdir.FileName), clusterBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(elsewhere, clusterdir.StateFileName), stateBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	git(t, elsewhere, "add", ".")
	git(t, elsewhere, "commit", "--quiet", "-m", "node-add node2")
	git(t, elsewhere, "push", "--quiet")
	return git(t, elsewhere, "rev-parse", "HEAD")
}

func TestClusterRemoveTakesTheNodesFromTheRemote(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	c.hosts["root@h1"].files[AppliedCommitFile] = teammateAddsNode2(t, c, home) + "\n"
	out, err := typing(t, c, home, []string{"prod"}, "cluster", "remove", "prod")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if !strings.Contains(out, "- k3s is uninstalled from node2 (root@h2), node1 (root@h1)") {
		t.Errorf("the consequences don't name node2:\n%s", out)
	}
	if c.hosts["root@h2"].k3s || c.hosts["root@h1"].k3s {
		t.Errorf("k3s on h1 %v, on h2 %v", c.hosts["root@h1"].k3s, c.hosts["root@h2"].k3s)
	}
}

func TestClusterRemoveRefusesACommitTheDirectoryLacks(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	dir := prodDir(t, home).Path
	c.hosts["root@h1"].files[AppliedCommitFile] = strings.Repeat("ab", 20) + "\n"
	out, err := typing(t, c, home, []string{"prod"}, "cluster", "remove", "prod")
	if err == nil || !strings.Contains(err.Error(), "another machine changed the cluster") {
		t.Errorf("remove = %v\n%s", err, out)
	}
	if strings.Contains(out, "Type the cluster's name") {
		t.Errorf("it asked for the name:\n%s", out)
	}
	if !c.hosts["root@h1"].k3s {
		t.Error("k3s was uninstalled")
	}
	if _, err := os.Stat(dir); err != nil {
		t.Errorf("the directory: %v", err)
	}
}

func TestAClusterRemovalWhoseUninstallFailsKeepsTheDirectory(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	dir := prodDir(t, home).Path
	c.orch.onUninstall = func(target string) error {
		if target == "root@h1" {
			return errors.New("exit 3")
		}
		return nil
	}
	out, err := typing(t, c, home, []string{"prod"}, "cluster", "remove", "prod")
	if err == nil || err.Error() != "uninstalling from node1 on prod: exit 3; run mooctl cluster remove prod again" {
		t.Fatalf("remove = %v\n%s", err, out)
	}
	if _, err := os.Stat(dir); err != nil || c.hosts["root@h2"].k3s {
		t.Errorf("the cluster directory: %v; k3s on h2, which came first: %t", err, c.hosts["root@h2"].k3s)
	}
	if got := c.orch.made("Uninstall"); !slices.Equal(got, []string{"Uninstall node2", "Uninstall node1"}) {
		t.Errorf("the orchestrator was asked for %q, want node2's uninstall, then the control plane's", got)
	}
	c.orch.onUninstall = nil
	if out, err := typing(t, c, home, []string{"prod"}, "cluster", "remove", "prod"); err != nil {
		t.Fatalf("remove again = %v\n%s", err, out)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) || left(c.hosts["root@h1"]) != "" {
		t.Errorf("run again, the cluster directory: %v, and h1 still has %q", err, left(c.hosts["root@h1"]))
	}
}

func TestClusterRemoveUnreachableUninstallFailureHintsUnreachableFlag(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	c.hosts["root@h2"].unreachable = true
	c.orch.onUninstall = func(string) error { return errors.New("exit 3") }

	out, err := typing(t, c, home, []string{"prod"}, "cluster", "remove", "--unreachable", "prod")
	want := "uninstalling from node1 on prod: exit 3; run mooctl cluster remove --unreachable prod again"
	if err == nil || err.Error() != want {
		t.Fatalf("remove --unreachable with failing uninstall = %v, want %q\n%s", err, want, out)
	}
	c.orch.onUninstall = nil
	if out, err := typing(t, c, home, []string{"prod"}, "cluster", "remove", "--unreachable", "prod"); err != nil {
		t.Fatalf("rerunning hinted command: %v\n%s", err, out)
	}
}

func TestAClusterRemovalInterruptedWhileItConnectsAsksNothingAndRemovesNothing(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{{"--unreachable", "prod"}, {"prod"}} {
		t.Run(strings.Join(args, " "), func(t *testing.T) { interruptedWhileItConnects(t, args) })
	}
}

func interruptedWhileItConnects(t *testing.T, args []string) {
	c, home := fakeProd(t)
	for _, target := range []string{"root@h1", "root@h2", "root@h3"} {
		mustRun(t, c, home, "cluster", "node-add", target)
	}
	ctx, interrupt := context.WithCancelCause(t.Context())
	defer interrupt(nil)
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Connect = cutAt(c, "root@h2", func() { interrupt(errors.New("interrupted")) })
	env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
		tt := &typist{out: &out, lines: []string{"prod"}}
		return tt, tt
	}
	err := New(env).Run(ctx, append([]string{"mooctl", "cluster", "remove"}, args...))
	if err == nil || err.Error() != "interrupted" {
		t.Errorf("cluster remove: %v, want the interrupt alone", err)
	}
	if want := "Connecting to prod...\n  node1: connected\n  node2: interrupted\n"; out.String() != want {
		t.Errorf("the interrupted removal printed\n%s\nwant\n%s", out.String(), want)
	}
	if !c.hosts["root@h1"].k3s || len(nodeNames(t, home)) != 3 || c.locked {
		t.Errorf("k3s is on h1: %t, the cluster directory has %v, the lock is held: %t", c.hosts["root@h1"].k3s, nodeNames(t, home), c.locked)
	}
}

func ended(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	case <-time.After(5 * time.Second):
		return false
	}
}

func cutAt(c *fakeCluster, target string, end func()) func(ctx context.Context, target string, key ssh.PublicKey) (remote, ssh.PublicKey, error) {
	return func(ctx context.Context, to string, key ssh.PublicKey) (remote, ssh.PublicKey, error) {
		if to == target {
			end()
			if !ended(ctx) {
				c.t.Errorf("the connection to %s was cut, and its context hasn't ended", to)
			}
			return nil, nil, fmt.Errorf("connecting to %s: %w", to, context.Canceled)
		}
		return c.connect(ctx, to, key)
	}
}

func TestAClusterRemovalCutWhileItConnectsToTheControlPlaneEndsWithTheCauseAlone(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{{"--unreachable", "prod"}, {"prod"}} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			c, home := fakeProd(t)
			mustRun(t, c, home, "cluster", "node-add", "root@h1")
			mustRun(t, c, home, "cluster", "node-add", "root@h2")
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			var out bytes.Buffer
			env := fakeEnvFor(c, home, &out)
			env.Connect = cutAt(c, "root@h1", func() { interrupt(errors.New("interrupted")) })
			env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
				tt := &typist{out: &out, lines: []string{"prod"}}
				return tt, tt
			}
			err := New(env).Run(ctx, append([]string{"mooctl", "cluster", "remove"}, args...))
			if err == nil || err.Error() != "interrupted" {
				t.Errorf("cluster remove: %v, want the interrupt alone", err)
			}
			if want := "Connecting to prod...\n  node1: interrupted\n"; out.String() != want {
				t.Errorf("the interrupted removal printed\n%s\nwant\n%s", out.String(), want)
			}
			if !c.hosts["root@h2"].k3s || len(nodeNames(t, home)) != 2 {
				t.Errorf("k3s is on h2: %t, the cluster directory has %v", c.hosts["root@h2"].k3s, nodeNames(t, home))
			}
		})
	}
}

func TestAClusterRemovalWhoseLockIsLostWhileItConnectsAsksNothing(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Connect = func(ctx context.Context, target string, key ssh.PublicKey) (remote, ssh.PublicKey, error) {
		if target == "root@h2" {
			c.lock.Close()
			if !ended(ctx) {
				t.Error("the lock is lost, and the operation's context hasn't ended")
			}
		}
		return c.connect(ctx, target, key)
	}
	env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
		tt := &typist{out: &out, lines: []string{"prod"}}
		return tt, tt
	}
	err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "--unreachable", "prod"})
	if err == nil || err.Error() != "the connection that holds the operation lock dropped" {
		t.Errorf("cluster remove: %v, want the lost lock alone", err)
	}
	if strings.Contains(out.String(), "Type the cluster's name") || !c.hosts["root@h1"].k3s || len(nodeNames(t, home)) != 2 {
		t.Errorf("the removal without its lock printed\n%s\nk3s is on h1: %t, the cluster directory has %v", out.String(), c.hosts["root@h1"].k3s, nodeNames(t, home))
	}
}

type waiting struct {
	out   *bytes.Buffer
	mu    sync.Mutex
	asked chan struct{}
	typed chan struct{}
}

func (w *waiting) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.out.Write(p)
}

func (w *waiting) ReadLine() (string, error) {
	close(w.asked)
	<-w.typed
	return "prod", nil
}

func (w *waiting) ReadPassword() ([]byte, error) { return nil, io.EOF }

func (w *waiting) Close() error { return nil }

func TestAClusterRemovalCutWhileItAsksEndsAtOnceWithTheCauseAndRemovesNothing(t *testing.T) {
	t.Parallel()
	for cause, cut := range map[string]func(c *fakeCluster, interrupt context.CancelCauseFunc){
		"interrupted": func(_ *fakeCluster, interrupt context.CancelCauseFunc) { interrupt(errors.New("interrupted")) },
		"the connection that holds the operation lock dropped": func(c *fakeCluster, _ context.CancelCauseFunc) { c.lock.Close() },
	} {
		t.Run(cause, func(t *testing.T) {
			c, home := fakeProd(t)
			mustRun(t, c, home, "cluster", "node-add", "root@h1")
			mustRun(t, c, home, "cluster", "node-add", "root@h2")
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			var out bytes.Buffer
			w := &waiting{out: &out, asked: make(chan struct{}), typed: make(chan struct{})}
			defer close(w.typed)
			env := fakeEnvFor(c, home, &bytes.Buffer{})
			env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) { return w, w }
			done := make(chan error, 1)
			go func() { done <- New(env).Run(ctx, []string{"mooctl", "cluster", "remove", "prod"}) }()
			<-w.asked
			cut(c, interrupt)
			select {
			case err := <-done:
				if err == nil || err.Error() != cause {
					t.Errorf("cluster remove: %v, want %q alone", err, cause)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("five seconds after it was cut at its question, cluster remove still waits")
			}
			w.mu.Lock()
			asked := out.String()
			w.mu.Unlock()
			if !strings.HasSuffix(asked, "Type the cluster's name to remove it: \n") {
				t.Errorf("the terminal got\n%q\nwant the question's line ended", asked)
			}
			if len(c.orch.made("Uninstall")) != 0 || !c.hosts["root@h1"].k3s || len(nodeNames(t, home)) != 2 || c.locked {
				t.Errorf("after the cut the orchestrator was asked for %q, k3s is on h1: %t, the cluster directory has %v, the lock is held: %t", c.orch.made("Uninstall"), c.hosts["root@h1"].k3s, nodeNames(t, home), c.locked)
			}
		})
	}
}

func TestClusterRemovePrintsItsResultOnStandardOutputAndTheRestOnStandardErrorAndTheTerminal(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	c.hosts["root@h2"].unreachable = true
	var stdout, stderr, asked bytes.Buffer
	env := fakeEnvFor(c, home, &stdout)
	env.Stderr = &stderr
	env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
		tt := &typist{out: &asked, lines: []string{"prod"}}
		return tt, tt
	}
	if err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "--unreachable", "prod"}); err != nil {
		t.Fatal(err)
	}
	if want := "Removed cluster prod\nActive cluster: none\n"; stdout.String() != want {
		t.Errorf("standard output:\n%s\nwant:\n%s", stdout.String(), want)
	}
	if want := "Connecting to prod...\n  node1: connected\n  node2: connecting to root@h2: no route to host\nUninstalling k3s from node1...\nWarning: node2 (root@h2) couldn't be reached; if k3s still runs there, uninstall it there.\n"; stderr.String() != want {
		t.Errorf("standard error:\n%s\nwant:\n%s", stderr.String(), want)
	}
	if !strings.HasPrefix(asked.String(), "Removing cluster prod:\n") || !strings.HasSuffix(asked.String(), "Type the cluster's name to remove it: ") {
		t.Errorf("the terminal got:\n%s\nwant the summary and the question alone", asked.String())
	}
}

func TestAClusterRemovalThatCantForgetTheDefaultClusterStillWarnsOfTheNodesItDidntReach(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	c.hosts["root@h2"].unreachable = true
	if os.Getuid() == 0 {
		t.Skip("root removes a file from a directory it can't write to")
	}
	c.orch.onUninstall = func(string) error { return os.Chmod(home, 0o555) }
	t.Cleanup(func() { os.Chmod(home, 0o755) })
	out, err := typing(t, c, home, []string{"prod"}, "cluster", "remove", "--unreachable", "prod")
	if err == nil {
		t.Fatalf("the removal succeeded with the default cluster's file kept:\n%s", out)
	}
	if !strings.HasSuffix(out, "Removed cluster prod\nWarning: node2 (root@h2) couldn't be reached; if k3s still runs there, uninstall it there.\n") {
		t.Errorf("the removal printed:\n%s\nwant its result and the warning of node2 last", out)
	}
}

func TestACommandCutWhileItConnectsEndsWithTheCauseAlone(t *testing.T) {
	for _, tc := range []struct {
		at   string
		args []string
	}{
		{"root@h1", []string{"cluster", "node-add", "root@h3"}},
		{"root@h3", []string{"cluster", "node-add", "root@h3"}},
		{"root@h1", []string{"deploy", "--remove", "prod"}},
		{"root@h1", []string{"logs", "prod"}},
		{"root@h1", []string{"console"}},
		{"root@h1", []string{"cluster", "domain", "--remove", "--yes"}},
		{"root@h1", []string{"cluster", "domain", "-y", "c1.example.com"}},
	} {
		t.Run(strings.Join(tc.args, " ")+" at "+tc.at, func(t *testing.T) {
			c, home := fakeProd(t)
			mustRun(t, c, home, "cluster", "node-add", "root@h1")
			mustRun(t, c, home, "cluster", "node-add", "root@h2")
			hasApp(t, c)
			inAppNamed(t, "web")
			c.dns["console.c1.example.com"] = []netip.Addr{netip.MustParseAddr("192.0.2.10")}
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			var out bytes.Buffer
			env := fakeEnvFor(c, home, &out)
			env.Connect = cutAt(c, tc.at, func() { interrupt(errors.New("interrupted")) })
			err := New(env).Run(ctx, append([]string{"mooctl", "-c", "prod"}, tc.args...))
			if err == nil || err.Error() != "interrupted" {
				t.Errorf("mooctl %s: %v, want the interrupt alone\n%s", strings.Join(tc.args, " "), err, out.String())
			}
			if len(nodeNames(t, home)) != 2 || c.locked {
				t.Errorf("the cluster directory has %v, and the lock is held: %t", nodeNames(t, home), c.locked)
			}
		})
	}
}
