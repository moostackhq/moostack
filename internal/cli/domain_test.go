package cli

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

// domainOn runs mooctl cluster domain with args on c, and returns
// standard output, standard error and the command's error.
func domainOn(t testing.TB, ctx context.Context, c *fakeCluster, home string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &errOut
	err = New(env).Run(ctx, append([]string{"mooctl", "-c", "prod", "cluster", "domain"}, args...))
	return out.String(), errOut.String(), err
}

// prodWithANode is fakeProd with h1 its control plane, and
// console.c1.example.com resolving to the node's public address.
func prodWithANode(t testing.TB) (*fakeCluster, string) {
	t.Helper()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	c.dns["console.c1.example.com"] = []netip.Addr{netip.MustParseAddr("192.0.2.10")}
	return c, home
}

// unchanged fails the test unless the cluster of c is as before a
// cluster domain that set nothing: no domain in the cluster file, the
// directory at head with nothing uncommitted, the console served at no
// host, and the operation lock free.
func unchanged(t testing.TB, c *fakeCluster, home, head string) {
	t.Helper()
	d := prodDir(t, home)
	if d.Cluster.Domain != "" {
		t.Errorf("the cluster file holds the domain %q", d.Cluster.Domain)
	}
	if got := git(t, d.Path, "rev-parse", "HEAD"); got != head {
		t.Errorf("the cluster directory is at %s (%s), want it left at %s", got, git(t, d.Path, "log", "-1", "--format=%s"), head)
	}
	if status := git(t, d.Path, "status", "--porcelain"); status != "" {
		t.Errorf("the cluster directory has changes that aren't committed:\n%s", status)
	}
	if host := c.orch.Fake.ConsoleHost(); host != "" {
		t.Errorf("the console is served at %q", host)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.locked {
		t.Error("the operation lock is held")
	}
}

func headOf(t testing.TB, home string) string {
	t.Helper()
	return git(t, prodDir(t, home).Path, "rev-parse", "HEAD")
}

func TestClusterDomainSetsTheDomainOnceTheConsoleAnswersAtItsName(t *testing.T) {
	c, home := prodWithANode(t)
	dials := len(c.ingressDials)
	stdout, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	if err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	if want := "Cluster domain: c1.example.com\n"; stdout != want {
		t.Errorf("standard output is %q, want %q", stdout, want)
	}
	if want := "Giving prod the domain c1.example.com\nLooking up console.c1.example.com...\nAdding the console's route at console.c1.example.com...\nWaiting for https://console.c1.example.com/console/login to answer...\n"; stderr != want {
		t.Errorf("standard error is %q, want %q", stderr, want)
	}
	d := prodDir(t, home)
	if d.Cluster.Domain != "c1.example.com" {
		t.Errorf("the cluster file holds the domain %q", d.Cluster.Domain)
	}
	if host := c.orch.Fake.ConsoleHost(); host != "console.c1.example.com" {
		t.Errorf("the console is served at %q", host)
	}
	if got := c.orch.made("ServeConsoleAt"); !slices.Equal(got, []string{"ServeConsoleAt console.c1.example.com"}) {
		t.Errorf("the calls for the console's host were %q", got)
	}
	if msg := git(t, d.Path, "log", "-1", "--format=%s"); msg != "domain c1.example.com" {
		t.Errorf("the last commit is %q", msg)
	}
	if status := git(t, d.Path, "status", "--porcelain"); status != "" {
		t.Errorf("the cluster directory has changes that aren't committed:\n%s", status)
	}
	if recorded := strings.TrimSpace(c.hosts["root@h1"].files[AppliedCommitFile]); recorded != headOf(t, home) {
		t.Errorf("the control plane holds the applied commit %q, want %s", recorded, headOf(t, home))
	}
	if !slices.Equal(c.lookups, []string{"console.c1.example.com"}) {
		t.Errorf("the names looked up were %q", c.lookups)
	}
	if got := c.ingressDials[dials:]; !slices.Equal(got, []string{"192.0.2.10:443"}) {
		t.Errorf("the ingress was connected to at %q, want once at 192.0.2.10:443", got)
	}
	if c.locked {
		t.Error("the operation lock is held")
	}
}

func TestClusterDomainAsksForTheLoginPageAtTheAddressesTheNameResolvesTo(t *testing.T) {
	c, home := prodWithANode(t)
	c.dns["console.c1.example.com"] = []netip.Addr{netip.MustParseAddr("198.51.100.7"), netip.MustParseAddr("2001:db8::7")}
	dials := len(c.ingressDials)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	if got := c.ingressDials[dials:]; !slices.Equal(got, []string{"198.51.100.7:443"}) {
		t.Errorf("the ingress was connected to at %q, want at the first address of the name, 198.51.100.7:443", got)
	}
}

// withRemote gives the cluster directory of prod a remote, and returns
// the remote's path.
func withRemote(t testing.TB, c *fakeCluster, home string) string {
	t.Helper()
	remote := filepath.Join(t.TempDir(), "remote.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	mustRun(t, c, home, "cluster", "remote", remote)
	return remote
}

func TestClusterDomainIsPushedToTheRemote(t *testing.T) {
	c, home := prodWithANode(t)
	remote := withRemote(t, c, home)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	if got := git(t, remote, "rev-parse", "HEAD"); got != headOf(t, home) {
		t.Errorf("the remote is at %s, want the directory's head %s", got, headOf(t, home))
	}
}

func TestClusterDomainWithoutADomainPrintsTheOneThatIsSetOrSaysThereIsNone(t *testing.T) {
	c, home := prodWithANode(t)
	stdout, _, err := domainOn(t, t.Context(), c, home)
	if err == nil || err.Error() != "cluster prod has no cluster domain; set one with mooctl cluster domain <domain>" || stdout != "" {
		t.Errorf("mooctl cluster domain on a cluster without one: %v, printed %q", err, stdout)
	}
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	calls, connections, lookups := len(c.orch.made("")), c.orch.hosts, len(c.lookups)
	stdout, stderr, err := domainOn(t, t.Context(), c, home)
	if err != nil || stdout != "c1.example.com\n" || stderr != "" {
		t.Errorf("mooctl cluster domain: %v, printed %q and said %q; want the domain alone", err, stdout, stderr)
	}
	if len(c.orch.made("")) != calls || c.orch.hosts != connections || len(c.lookups) != lookups {
		t.Error("printing the domain called the orchestrator, connected to the control plane or looked a name up")
	}
}

func TestClusterDomainPrintsTheRecordToCreateAndChangesNothingWhenTheConsolesNameResolvesToNothing(t *testing.T) {
	c, home := fakeProd(t)
	c.hosts["root@h2"].public = netip.MustParseAddr("192.0.2.11")
	c.hosts["root@h3"].public = netip.Addr{}
	for _, h := range []string{"root@h1", "root@h2", "root@h3"} {
		mustRun(t, c, home, "cluster", "node-add", h)
	}
	head, calls, runs, connections := headOf(t, home), len(c.orch.made("")), len(c.runs), c.orch.hosts
	stdout, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	want := "console.c1.example.com doesn't resolve; create the DNS records\n  *.c1.example.com  A  192.0.2.10\n  *.c1.example.com  A  192.0.2.11\nand run again"
	if err == nil || err.Error() != want {
		t.Errorf("mooctl cluster domain: %v\nwant %s", err, want)
	}
	if stdout != "" || stderr != "Giving prod the domain c1.example.com\nLooking up console.c1.example.com...\n" {
		t.Errorf("it printed %q and said %q", stdout, stderr)
	}
	unchanged(t, c, home, head)
	if len(c.orch.made("")) != calls || len(c.runs) != runs || c.orch.hosts != connections {
		t.Errorf("after the lookup it called the orchestrator %q and ran %q on the hosts", c.orch.made("")[calls:], c.runs[runs:])
	}
}

func TestClusterDomainOfNodesWithoutPublicAddressesNamesTheirPrivateOnesInTheRecord(t *testing.T) {
	c, home := fakeProd(t)
	c.hosts["root@h1"].public = netip.Addr{}
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	_, _, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	if err == nil || !strings.Contains(err.Error(), "\n  *.c1.example.com  A  10.0.0.2\n") {
		t.Errorf("mooctl cluster domain: %v, want the record to the node's private address", err)
	}
}

func TestClusterDomainFailsOnALookupThatFailsAndChangesNothing(t *testing.T) {
	c, home := prodWithANode(t)
	head, calls := headOf(t, home), len(c.orch.made(""))
	for failure, want := range map[error]string{
		&net.DNSError{Err: "i/o timeout", Name: "console.c1.example.com", IsTimeout: true}: "looking up console.c1.example.com: i/o timeout",
		errors.New("no resolver"): "looking up console.c1.example.com: no resolver",
	} {
		c.lookupFails = failure
		_, _, err := domainOn(t, t.Context(), c, home, "c1.example.com")
		if err == nil || err.Error() != want {
			t.Errorf("mooctl cluster domain with the lookup failing with %v: %v, want %s", failure, err, want)
		}
		unchanged(t, c, home, head)
	}
	if len(c.orch.made("")) != calls {
		t.Errorf("it called the orchestrator: %q", c.orch.made("")[calls:])
	}
}

func TestClusterDomainTakesTheRouteAwayAndRecordsNothingWhenTheConsoleNeverAnswersAtItsName(t *testing.T) {
	for name, tc := range map[string]struct {
		set        func(c *fakeCluster)
		want, said string
	}{
		"the login page isn't found": {
			func(c *fakeCluster) { c.consolePageAfter = 1 << 30 },
			"the console doesn't answer at https://console.c1.example.com/console/login: it answered 404",
			"  it answered 404\n",
		},
		"the certificate never names the host": {
			func(c *fakeCluster) { c.hostUncertified = true },
			"the console doesn't answer at https://console.c1.example.com/console/login: the certificate served doesn't name console.c1.example.com",
			"  the certificate served doesn't name console.c1.example.com\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, home := prodWithANode(t)
			head := headOf(t, home)
			synctest.Test(t, func(t *testing.T) {
				tc.set(c)
				start := time.Now()
				stdout, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com")
				if err == nil || err.Error() != tc.want {
					t.Errorf("mooctl cluster domain: %v\nwant %s", err, tc.want)
				}
				if stdout != "" || !strings.HasSuffix(stderr, "Waiting for https://console.c1.example.com/console/login to answer...\n"+tc.said+"Removing the console's route at console.c1.example.com...\n") {
					t.Errorf("it printed %q and said %q", stdout, stderr)
				}
				if took := time.Since(start); took != 2*time.Minute {
					t.Errorf("it gave up after %v, want 2m", took)
				}
			})
			if got := c.orch.made("ServeConsoleAt"); !slices.Equal(got, []string{"ServeConsoleAt console.c1.example.com", "ServeConsoleAt "}) {
				t.Errorf("the calls for the console's host were %q, want the route added and taken away", got)
			}
			unchanged(t, c, home, head)
		})
	}
}

func TestClusterDomainSaysEachReasonItWaitsOnceAndSetsTheDomainWhenTheConsoleAnswers(t *testing.T) {
	c, home := prodWithANode(t)
	synctest.Test(t, func(t *testing.T) {
		c.pageProbes, c.consolePageAfter = 0, 3
		start := time.Now()
		_, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com")
		if err != nil {
			t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
		}
		if want := "Giving prod the domain c1.example.com\nLooking up console.c1.example.com...\nAdding the console's route at console.c1.example.com...\nWaiting for https://console.c1.example.com/console/login to answer...\n  it answered 404\n"; stderr != want {
			t.Errorf("standard error is %q, want %q", stderr, want)
		}
		if took := time.Since(start); took != 6*time.Second {
			t.Errorf("it waited %v for a page that answered on the fourth try, want 6s", took)
		}
	})
	if d := prodDir(t, home); d.Cluster.Domain != "c1.example.com" {
		t.Errorf("the cluster file holds the domain %q", d.Cluster.Domain)
	}
}

func TestClusterDomainInterruptedWhileItWaitsLeavesNoRouteAndSucceedsWhenRunAgain(t *testing.T) {
	c, home := prodWithANode(t)
	head := headOf(t, home)
	c.consolePageAfter = 1 << 30
	ctx, cancel := context.WithCancelCause(t.Context())
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &lineHook{on: "  it answered 404", do: func() { cancel(errors.New("interrupted")) }}
	err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "cluster", "domain", "c1.example.com"})
	if err == nil || err.Error() != "interrupted" || out.Len() != 0 {
		t.Fatalf("mooctl cluster domain interrupted while it waits: %v, printed %q; want the interrupt alone", err, out.String())
	}
	if got := c.orch.made("ServeConsoleAt"); !slices.Equal(got, []string{"ServeConsoleAt console.c1.example.com", "ServeConsoleAt "}) {
		t.Errorf("the calls for the console's host were %q, want the route added and taken away", got)
	}
	unchanged(t, c, home, head)

	c.consolePageAfter = 0
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain, run again: %v\n%s", err, stderr)
	}
	if d := prodDir(t, home); d.Cluster.Domain != "c1.example.com" || c.orch.Fake.ConsoleHost() != "console.c1.example.com" {
		t.Errorf("run again, the cluster file holds the domain %q and the console is served at %q", d.Cluster.Domain, c.orch.Fake.ConsoleHost())
	}
}

func TestClusterDomainRecordsNothingWhenTheRouteCantBeAddedAndSaysWhenItCantBeTakenAway(t *testing.T) {
	c, home := prodWithANode(t)
	head := headOf(t, home)
	c.orch.Fail("ServeConsoleAt", errors.New("the control plane's disk is full"))
	_, _, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	if err == nil || !strings.HasPrefix(err.Error(), "adding the console's route at console.c1.example.com: the control plane's disk is full") {
		t.Errorf("mooctl cluster domain whose route can't be added: %v", err)
	}
	if d := prodDir(t, home); d.Cluster.Domain != "" || git(t, d.Path, "rev-parse", "HEAD") != head {
		t.Errorf("the cluster file holds the domain %q, and the directory is at %q", d.Cluster.Domain, git(t, d.Path, "log", "-1", "--format=%s"))
	}

	c.orch.Fail("ServeConsoleAt", nil)
	c.consolePageAfter = 1 << 30
	ctx, cancel := context.WithCancelCause(t.Context())
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &lineHook{on: "  it answered 404", do: func() {
		c.orch.Fail("ServeConsoleAt", errors.New("the control plane's disk is full"))
		cancel(errors.New("interrupted"))
	}}
	err = New(env).Run(ctx, []string{"mooctl", "-c", "prod", "cluster", "domain", "c1.example.com"})
	want := "interrupted\nremoving the console's route at console.c1.example.com: the control plane's disk is full; run mooctl cluster domain c1.example.com again"
	if err == nil || err.Error() != want {
		t.Errorf("mooctl cluster domain whose route can't be taken away: %v\nwant %s", err, want)
	}
	if d := prodDir(t, home); d.Cluster.Domain != "" || git(t, d.Path, "rev-parse", "HEAD") != head {
		t.Errorf("the cluster file holds the domain %q, and the directory is at %q", d.Cluster.Domain, git(t, d.Path, "log", "-1", "--format=%s"))
	}
}

func TestClusterDomainOfTheDomainThatIsSetChangesNothingAndSaysSo(t *testing.T) {
	c, home := prodWithANode(t)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	head, lookups, dials := headOf(t, home), len(c.lookups), len(c.ingressDials)
	manifest := c.orch.Fake.ConsoleHost()
	stdout, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	if err != nil || stdout != "c1.example.com is the cluster domain of prod already\n" || stderr != "" {
		t.Errorf("mooctl cluster domain of the domain that is set: %v, printed %q and said %q", err, stdout, stderr)
	}
	if headOf(t, home) != head || len(c.lookups) != lookups || len(c.ingressDials) != dials || c.orch.Fake.ConsoleHost() != manifest || c.locked {
		t.Errorf("it committed (%q), looked a name up, asked for the login page, moved the console to %q or kept the lock", git(t, prodDir(t, home).Path, "log", "-1", "--format=%s"), c.orch.Fake.ConsoleHost())
	}
	if got := c.orch.made("ServeConsoleAt"); !slices.Equal(got, []string{"ServeConsoleAt console.c1.example.com", "ServeConsoleAt console.c1.example.com"}) {
		t.Errorf("the calls for the console's host were %q, want the same host again and nothing taken away", got)
	}
}

const cantChange = "the cluster domain of prod is c1.example.com; mooctl can't change a cluster's domain"

func TestClusterDomainRefusesAnotherDomainThanTheOneThatIsSet(t *testing.T) {
	c, home := prodWithANode(t)
	c.dns["console.c2.example.com"] = c.dns["console.c1.example.com"]
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	head, calls, lookups := headOf(t, home), len(c.orch.made("")), len(c.lookups)
	_, _, err := domainOn(t, t.Context(), c, home, "c2.example.com")
	if err == nil || err.Error() != cantChange {
		t.Errorf("mooctl cluster domain of another domain: %v", err)
	}
	if d := prodDir(t, home); d.Cluster.Domain != "c1.example.com" || headOf(t, home) != head || len(c.orch.made("")) != calls || len(c.lookups) != lookups || c.orch.Fake.ConsoleHost() != "console.c1.example.com" {
		t.Errorf("the refused change left the domain %q, the console at %q, the calls %q", d.Cluster.Domain, c.orch.Fake.ConsoleHost(), c.orch.made("")[calls:])
	}
}

func TestClusterDomainRefusesWhatIsNoDomainBeforeAnythingElse(t *testing.T) {
	c, home := prodWithANode(t)
	head, calls, connections := headOf(t, home), len(c.orch.made("")), c.orch.hosts
	for domain, want := range map[string]string{
		"C1.example.com":                `"C1.example.com" isn't a host name`,
		"*.example.com":                 `"*.example.com" isn't a host name`,
		"c1.example.com`) || Path(`/":   "isn't a host name",
		"https://c1.example.com":        "isn't a host name",
		"192.0.2.10":                    `"192.0.2.10" isn't a host name`,
		"":                              `"" isn't a host name`,
		strings.Repeat("a.", 123) + "a": "leaves no room for console. in front of it",
	} {
		_, _, err := domainOn(t, t.Context(), c, home, domain)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("mooctl cluster domain %q: %v, want an error holding %q", domain, err, want)
		}
	}
	if _, _, err := domainOn(t, t.Context(), c, home, "c1.example.com", "c2.example.com"); err == nil {
		t.Error("mooctl cluster domain with two domains: no error")
	}
	unchanged(t, c, home, head)
	if len(c.orch.made("")) != calls || c.orch.hosts != connections || len(c.lookups) != 0 {
		t.Errorf("a refused domain called the orchestrator %q, connected to the control plane or was looked up %q", c.orch.made("")[calls:], c.lookups)
	}
}

func TestClusterDomainRefusesAClusterWithoutNodesAndOneWhoseLockIsHeld(t *testing.T) {
	c, home := fakeProd(t)
	c.dns["console.c1.example.com"] = []netip.Addr{netip.MustParseAddr("192.0.2.10")}
	if _, _, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err == nil || !strings.Contains(err.Error(), "cluster prod has no nodes yet") {
		t.Errorf("mooctl cluster domain on a cluster without nodes: %v", err)
	}
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	head := headOf(t, home)
	c.locked = true
	_, _, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	if err == nil || !strings.Contains(err.Error(), "another mooctl operation is running on this cluster") {
		t.Errorf("mooctl cluster domain on a cluster whose lock is held: %v", err)
	}
	c.locked = false
	unchanged(t, c, home, head)
	if got := c.orch.made("ServeConsoleAt"); len(got) != 0 {
		t.Errorf("under another operation's lock the console's host was called for: %q", got)
	}
}

// Another machine set the domain and pushed it: the directory this one
// has holds none until the operation brings it up to the remote.
func TestClusterDomainSeesADomainThatAnotherMachineSetMeanwhile(t *testing.T) {
	c, home := prodWithANode(t)
	c.dns["console.c2.example.com"] = c.dns["console.c1.example.com"]
	remote := withRemote(t, c, home)
	other := filepath.Join(t.TempDir(), "other")
	git(t, home, "clone", "--quiet", remote, other)
	git(t, other, "config", "user.name", "Other")
	git(t, other, "config", "user.email", "other@example.com")
	theirs, err := clusterdir.Open(other)
	if err != nil {
		t.Fatal(err)
	}
	if err := theirs.SetDomain("c1.example.com"); err != nil {
		t.Fatal(err)
	}
	record := []string{"commit", "--quiet", "-am", "domain c1.example.com"}
	git(t, other, record...)
	git(t, other, "push", "--quiet")
	c.hosts["root@h1"].files[AppliedCommitFile] = git(t, other, "rev-parse", "HEAD") + "\n"

	_, _, err = domainOn(t, t.Context(), c, home, "c2.example.com")
	if err == nil || err.Error() != cantChange {
		t.Errorf("mooctl cluster domain of another domain than the remote's: %v", err)
	}
	if got := c.orch.made("ServeConsoleAt"); len(got) != 0 {
		t.Errorf("the console's host was called for: %q", got)
	}
	if file, _ := os.ReadFile(filepath.Join(prodDir(t, home).Path, clusterdir.FileName)); !strings.Contains(string(file), "domain: c1.example.com\n") {
		t.Errorf("the cluster file holds:\n%s", file)
	}
}

func TestConsoleOfAClusterWithADomainIsAtItsName(t *testing.T) {
	c, home := prodWithANode(t)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	dials := len(c.ingressDials)
	stdout, stderr, opened, err := consoleOn(t, c, home, nil)
	if err != nil {
		t.Fatalf("mooctl console: %v\n%s", err, stderr)
	}
	if !strings.HasPrefix(stdout, "URL: https://console.c1.example.com/console/login\nToken: ") || !slices.Equal(opened, []string{"https://console.c1.example.com/console/login"}) {
		t.Errorf("standard output is %q, and the browser opened %q", stdout, opened)
	}
	if got := c.ingressDials[dials:]; !slices.Equal(got, []string{"192.0.2.10:443"}) {
		t.Errorf("the ingress was connected to at %q, want once at the control plane's address", got)
	}
}

func TestWhatClusterDomainPrints(t *testing.T) {
	c, home := prodWithANode(t)
	run := func(args ...string) string {
		t.Helper()
		stdout, stderr, err := domainOn(t, t.Context(), c, home, args...)
		text := "$ mooctl cluster domain " + strings.Join(args, " ") + "\n" + stderr + stdout
		if err != nil {
			text += "Error: " + err.Error() + "\n"
		}
		return text
	}
	record := c.dns["console.c1.example.com"]
	delete(c.dns, "console.c1.example.com")
	transcript := run() + run("c1.example.com")
	c.dns["console.c1.example.com"] = record
	transcript += run("c1.example.com") + run() + run("c1.example.com") + run("c2.example.com")
	help, _, err := domainOn(t, t.Context(), c, home, "--help")
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "cluster-domain.golden", transcript+"$ mooctl cluster domain --help\n"+help)
}

// A cluster whose last node was removed has no control plane, and with
// it went the console's route at the cluster's domain.
func TestAControlPlaneAddedToAClusterWithADomainServesTheConsoleAtItsName(t *testing.T) {
	c, home := prodWithANode(t)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	mustRun(t, c, home, "cluster", "node-remove", "node1", "--yes")
	if host := c.orch.Fake.ConsoleHost(); host != "" {
		t.Fatalf("with its control plane removed the fake cluster serves the console at %q", host)
	}
	calls := len(c.orch.made("ServeConsoleAt"))
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	if got := c.orch.made("ServeConsoleAt")[calls:]; !slices.Equal(got, []string{"ServeConsoleAt console.c1.example.com"}) || c.orch.Fake.ConsoleHost() != "console.c1.example.com" {
		t.Errorf("node-add of a control plane on a cluster with a domain called %q for the console's host, which is %q", got, c.orch.Fake.ConsoleHost())
	}
	stdout, stderr, _, err := consoleOn(t, c, home, nil)
	if err != nil || !strings.HasPrefix(stdout, "URL: https://console.c1.example.com/console/login\nToken: ") {
		t.Errorf("mooctl console on it: %v, printed %q and said %q", err, stdout, stderr)
	}

	// A node that isn't the control plane is added with no call for it.
	calls = len(c.orch.made("ServeConsoleAt"))
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	if got := c.orch.made("ServeConsoleAt")[calls:]; len(got) != 0 {
		t.Errorf("node-add of another node called %q for the console's host", got)
	}
}

func TestAControlPlaneWhoseConsoleCantBeServedAtTheDomainIsNotAdded(t *testing.T) {
	c, home := prodWithANode(t)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	mustRun(t, c, home, "cluster", "node-remove", "node1", "--yes")
	c.orch.Fail("ServeConsoleAt", errors.New("the control plane's disk is full"))
	_, err := onFake(t, c, home, "cluster", "node-add", "root@h1")
	if err == nil || !strings.HasPrefix(err.Error(), "adding the console's route at console.c1.example.com: the control plane's disk is full") {
		t.Errorf("node-add whose console can't be served at the domain: %v", err)
	}
	if l := left(c.hosts["root@h1"]); l != "" || len(nodeNames(t, home)) != 0 {
		t.Errorf("the failed node-add left %q on the host and the nodes %q in the cluster directory", l, nodeNames(t, home))
	}
}

// mooctl was killed, or the commit failed, once the domain was written
// to the cluster file.
func TestClusterDomainOfADomainWrittenButNotCommittedCommitsRecordsAndPushesIt(t *testing.T) {
	c, home := prodWithANode(t)
	remote := withRemote(t, c, home)
	d := prodDir(t, home)
	head := headOf(t, home)
	if err := d.SetDomain("c1.example.com"); err != nil {
		t.Fatal(err)
	}
	stdout, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	if err != nil || stdout != "c1.example.com is the cluster domain of prod already\n" {
		t.Fatalf("mooctl cluster domain: %v, printed %q and said %q", err, stdout, stderr)
	}
	now := headOf(t, home)
	if now == head || git(t, d.Path, "log", "-1", "--format=%s") != "domain c1.example.com" || git(t, d.Path, "status", "--porcelain") != "" {
		t.Errorf("the cluster directory is at %q with the changes %q, want the domain committed", git(t, d.Path, "log", "-1", "--format=%s"), git(t, d.Path, "status", "--porcelain"))
	}
	if recorded := strings.TrimSpace(c.hosts["root@h1"].files[AppliedCommitFile]); recorded != now {
		t.Errorf("the control plane holds the applied commit %q, want %s", recorded, now)
	}
	if got := git(t, remote, "rev-parse", "HEAD"); got != now {
		t.Errorf("the remote is at %s, want %s", got, now)
	}
	if host := c.orch.Fake.ConsoleHost(); host != "console.c1.example.com" || len(c.lookups) != 0 {
		t.Errorf("the console is served at %q, after the lookups %q; want it at its name with none", host, c.lookups)
	}
}

func TestClusterDomainRefusesAClusterWhoseControlPlaneChangedOrThatAppliedACommitTheDirectoryLacks(t *testing.T) {
	t.Run("the control plane changed in the remote", func(t *testing.T) {
		c, home := prodWithANode(t)
		remote := withRemote(t, c, home)
		other := filepath.Join(t.TempDir(), "other")
		git(t, home, "clone", "--quiet", remote, other)
		git(t, other, "config", "user.name", "Other")
		git(t, other, "config", "user.email", "other@example.com")
		theirs, err := clusterdir.Open(other)
		if err != nil {
			t.Fatal(err)
		}
		node, err := theirs.Node("node1")
		if err != nil {
			t.Fatal(err)
		}
		node.Target = "root@h9"
		if err := theirs.WriteNode(node); err != nil {
			t.Fatal(err)
		}
		record := []string{"commit", "--quiet", "-am", "another control plane"}
		git(t, other, record...)
		git(t, other, "push", "--quiet")
		_, _, err = domainOn(t, t.Context(), c, home, "c1.example.com")
		if err == nil || err.Error() != "the cluster's control plane changed in the remote meanwhile; run again" {
			t.Errorf("mooctl cluster domain: %v", err)
		}
		if got := c.orch.made("ServeConsoleAt"); len(got) != 0 || prodDir(t, home).Cluster.Domain != "" || c.locked {
			t.Errorf("the refused command called %q for the console's host, recorded %q or kept the lock", got, prodDir(t, home).Cluster.Domain)
		}
	})
	t.Run("the cluster applied a commit the directory lacks", func(t *testing.T) {
		c, home := prodWithANode(t)
		head := headOf(t, home)
		c.hosts["root@h1"].files[AppliedCommitFile] = strings.Repeat("a", 40) + "\n"
		_, _, err := domainOn(t, t.Context(), c, home, "c1.example.com")
		if err == nil || !strings.Contains(err.Error(), "the cluster last applied commit aaaaaaaaaaaa, which ") {
			t.Errorf("mooctl cluster domain: %v", err)
		}
		if got := c.orch.made("ServeConsoleAt"); len(got) != 0 {
			t.Errorf("the refused command called %q for the console's host", got)
		}
		unchanged(t, c, home, head)
	})
}

func TestClusterDomainWhoseLockIsLostWhileItWaitsEndsAndTakesTheRouteAway(t *testing.T) {
	c, home := prodWithANode(t)
	head := headOf(t, home)
	c.consolePageAfter = 1 << 30
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &lineHook{on: "  it answered 404", do: func() { c.lock.Close() }}
	start := time.Now()
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "domain", "c1.example.com"})
	if err == nil || err.Error() != errLockLost.Error() || time.Since(start) > time.Minute {
		t.Errorf("mooctl cluster domain whose lock is lost: %v after %s, want %v at once", err, time.Since(start).Round(time.Second), errLockLost)
	}
	if got := c.orch.made("ServeConsoleAt"); !slices.Equal(got, []string{"ServeConsoleAt console.c1.example.com", "ServeConsoleAt "}) {
		t.Errorf("the calls for the console's host were %q, want the route added and taken away", got)
	}
	unchanged(t, c, home, head)
}

func TestClusterDomainInterruptedBeforeItWaitsFailsWithTheInterruptAndLeavesNothing(t *testing.T) {
	t.Run("while the name is looked up", func(t *testing.T) {
		c, home := prodWithANode(t)
		head := headOf(t, home)
		ctx, cancel := context.WithCancelCause(t.Context())
		c.onLookup = func() { cancel(errors.New("interrupted")) }
		c.lookupFails = &net.DNSError{Err: "operation was canceled", Name: "console.c1.example.com"}
		_, _, err := domainOn(t, ctx, c, home, "c1.example.com")
		if err == nil || err.Error() != "interrupted" {
			t.Errorf("mooctl cluster domain interrupted during the lookup: %v, want the interrupt alone", err)
		}
		if got := c.orch.made("ServeConsoleAt"); len(got) != 0 {
			t.Errorf("it called %q for the console's host", got)
		}
		unchanged(t, c, home, head)
	})
	t.Run("as the route is added", func(t *testing.T) {
		c, home := prodWithANode(t)
		head := headOf(t, home)
		ctx, cancel := context.WithCancelCause(t.Context())
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Stderr = &lineHook{on: "Adding the console's route", do: func() { cancel(errors.New("interrupted")) }}
		err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "cluster", "domain", "c1.example.com"})
		if err == nil || err.Error() != "adding the console's route at console.c1.example.com: interrupted" {
			t.Errorf("mooctl cluster domain interrupted as the route is added: %v", err)
		}
		if got := c.orch.made("ServeConsoleAt"); !slices.Equal(got, []string{"ServeConsoleAt console.c1.example.com", "ServeConsoleAt "}) {
			t.Errorf("the calls for the console's host were %q, want the route taken away after the call that was cut", got)
		}
		unchanged(t, c, home, head)
	})
}

func TestClusterDomainWhoseClusterFileCantBeWrittenTakesTheRouteAway(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root writes to a directory that isn't writable")
	}
	c, home := prodWithANode(t)
	head := headOf(t, home)
	dir := prodDir(t, home).Path
	t.Cleanup(func() { os.Chmod(dir, 0o755) })
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &lineHook{on: "Waiting for", do: func() { os.Chmod(dir, 0o555) }}
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "domain", "c1.example.com"})
	os.Chmod(dir, 0o755)
	if err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Errorf("mooctl cluster domain whose cluster file can't be written: %v", err)
	}
	if got := c.orch.made("ServeConsoleAt"); !slices.Equal(got, []string{"ServeConsoleAt console.c1.example.com", "ServeConsoleAt "}) {
		t.Errorf("the calls for the console's host were %q, want the route added and taken away", got)
	}
	unchanged(t, c, home, head)
}

func TestClusterDomainAsksTheNextAddressOfTheNameWhenOneRefusesOrNeverAnswers(t *testing.T) {
	down := []string{"203.0.113.9", "203.0.113.10", "203.0.113.11", "203.0.113.12", "203.0.113.13"}
	for name, tc := range map[string]struct {
		down  func(c *fakeCluster) map[string]bool
		ahead int
		took  time.Duration
	}{
		"the first refuses the connection": {func(c *fakeCluster) map[string]bool { return c.refuses }, 1, 0},
		"the first never answers":          {func(c *fakeCluster) map[string]bool { return c.silent }, 1, 3 * time.Second},
		"the first five never answer":      {func(c *fakeCluster) map[string]bool { return c.silent }, 5, 15 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			c, home := prodWithANode(t)
			var resolved []netip.Addr
			var want []string
			for _, address := range down[:tc.ahead] {
				resolved = append(resolved, netip.MustParseAddr(address))
				want = append(want, address+":443")
			}
			c.dns["console.c1.example.com"] = append(resolved, netip.MustParseAddr("192.0.2.10"))
			dials := len(c.ingressDials)
			synctest.Test(t, func(t *testing.T) {
				for _, address := range want {
					tc.down(c)[address] = true
				}
				start := time.Now()
				stdout, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com")
				if err != nil || stdout != "Cluster domain: c1.example.com\n" {
					t.Fatalf("mooctl cluster domain: %v, printed %q and said\n%s", err, stdout, stderr)
				}
				if took := time.Since(start); took != tc.took {
					t.Errorf("it took %s, want %s: the 3 seconds each address that never answers gets", took, tc.took)
				}
			})
			if got := c.ingressDials[dials:]; !slices.Equal(got, append(want, "192.0.2.10:443")) {
				t.Errorf("the ingress was connected to at %q, want at each address in turn, the node's last", got)
			}
		})
	}
}

func TestClusterDomainRecordsNothingWhenTheCertificateOfTheNameIsOutOfDate(t *testing.T) {
	for name, set := range map[string]func(c *fakeCluster){
		"ended":           func(c *fakeCluster) { c.hostCertificateEnded = true },
		"not started yet": func(c *fakeCluster) { c.hostCertificateEarly = true },
	} {
		t.Run(name, func(t *testing.T) {
			c, home := prodWithANode(t)
			head := headOf(t, home)
			synctest.Test(t, func(t *testing.T) {
				set(c)
				_, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com")
				if err == nil || !strings.Contains(err.Error(), "the console doesn't answer at https://console.c1.example.com/console/login: the certificate served for console.c1.example.com is of ") {
					t.Errorf("mooctl cluster domain: %v, said\n%s", err, stderr)
				}
			})
			unchanged(t, c, home, head)
		})
	}
}

func TestClusterDomainOfTheDomainThatIsSetNeedsTheLockAndTheControlPlane(t *testing.T) {
	c, home := prodWithANode(t)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	head, calls := headOf(t, home), len(c.orch.made(""))
	c.locked = true
	stdout, _, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	if err == nil || !strings.Contains(err.Error(), "another mooctl operation is running on this cluster") || stdout != "" {
		t.Errorf("under another operation's lock: %v, printed %q", err, stdout)
	}
	c.locked = false
	c.hosts["root@h1"].unreachable = true
	stdout, _, err = domainOn(t, t.Context(), c, home, "c1.example.com")
	if err == nil || !strings.Contains(err.Error(), "no route to host") || stdout != "" {
		t.Errorf("with the control plane out of reach: %v, printed %q", err, stdout)
	}
	if headOf(t, home) != head || len(c.orch.made("")) != calls {
		t.Errorf("the refused runs committed or called the orchestrator: %q", c.orch.made("")[calls:])
	}
	if out, _, err := domainOn(t, t.Context(), c, home); err != nil || out != "c1.example.com\n" {
		t.Errorf("printing the domain with the control plane out of reach: %v, %q", err, out)
	}
}

// This machine's directory holds the domain; the remote holds a newer
// commit without it.
func TestClusterDomainOfADomainTheRemoteNoLongerHasSaysToRunAgainAndThenSetsIt(t *testing.T) {
	c, home := prodWithANode(t)
	remote := withRemote(t, c, home)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	other := filepath.Join(t.TempDir(), "other")
	git(t, home, "clone", "--quiet", remote, other)
	git(t, other, "config", "user.name", "Other")
	git(t, other, "config", "user.email", "other@example.com")
	file, err := os.ReadFile(filepath.Join(other, clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(other, clusterdir.FileName), []byte(strings.Replace(string(file), "domain: c1.example.com\n", "", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	record := []string{"commit", "--quiet", "-am", "no domain"}
	git(t, other, record...)
	git(t, other, "push", "--quiet")
	c.hosts["root@h1"].files[AppliedCommitFile] = git(t, other, "rev-parse", "HEAD") + "\n"

	calls, lookups := len(c.orch.made("ServeConsoleAt")), len(c.lookups)
	_, _, err = domainOn(t, t.Context(), c, home, "c1.example.com")
	if err == nil || err.Error() != "the cluster's domain changed in the remote meanwhile; run again" {
		t.Errorf("mooctl cluster domain of a domain the remote no longer has: %v", err)
	}
	if got := c.orch.made("ServeConsoleAt")[calls:]; len(got) != 0 || len(c.lookups) != lookups || c.locked {
		t.Errorf("it called %q for the console's host, looked up %q or kept the lock", got, c.lookups[lookups:])
	}
	stdout, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	if err != nil || stdout != "Cluster domain: c1.example.com\n" || len(c.lookups) != lookups+1 {
		t.Errorf("run again: %v, printed %q and said\n%s", err, stdout, stderr)
	}
}

func TestTheRecordsToCreateAreOnePerAddressOfEachKind(t *testing.T) {
	node := func(public, private string) clusterdir.Node {
		n := clusterdir.Node{PrivateAddress: netip.MustParseAddr(private)}
		if public != "" {
			n.PublicAddress = netip.MustParseAddr(public)
		}
		return n
	}
	err := recordToCreate("c1.example.com", []clusterdir.Node{node("2001:db8::7", "10.0.0.2"), node("192.0.2.10", "10.0.0.3"), node("192.0.2.10", "10.0.0.4"), node("", "10.0.0.5")})
	want := "console.c1.example.com doesn't resolve; create the DNS records\n  *.c1.example.com  AAAA  2001:db8::7\n  *.c1.example.com  A  192.0.2.10\nand run again"
	if err.Error() != want {
		t.Errorf("the refusal is\n%v\nwant\n%s", err, want)
	}
}

func TestClusterDomainTakesALookupOfNoAddressForANameThatDoesntResolve(t *testing.T) {
	c, home := prodWithANode(t)
	head := headOf(t, home)
	c.lookupEmpty = true
	_, _, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	if err == nil || !strings.HasPrefix(err.Error(), "console.c1.example.com doesn't resolve; create the DNS records\n") {
		t.Errorf("mooctl cluster domain: %v", err)
	}
	if got := c.orch.made("ServeConsoleAt"); len(got) != 0 {
		t.Errorf("it called %q for the console's host", got)
	}
	unchanged(t, c, home, head)
}

func TestWithoutALookupOfItsOwnTheMachinesResolverIsAsked(t *testing.T) {
	resolved, err := lookup(t.Context(), Env{}, "localhost")
	if err != nil || len(resolved) == 0 {
		t.Fatalf("localhost resolves to %v: %v", resolved, err)
	}
	for _, a := range resolved {
		if !a.IsLoopback() || a.Is4In6() {
			t.Errorf("localhost resolves to %v, want loopback addresses, none of IPv4 in IPv6's form", a)
		}
	}
	_, err = lookup(t.Context(), Env{}, "no-such-name.invalid")
	var dns *net.DNSError
	if !errors.As(err, &dns) || !dns.IsNotFound {
		t.Errorf("a name under .invalid: %v, want that it isn't found", err)
	}
}

// The console's host of a domain that is taken is a host the port
// takes.
func FuzzTheConsolesHostOfADomainIsAHostThePortTakes(f *testing.F) {
	for _, domain := range []string{"c1.example.com", "example.com", "a.b", strings.Repeat(strings.Repeat("a", 49)+".", 4) + strings.Repeat("a", 45), "C1.example.com", "c1.example.com.", "192.0.2.10", "c_1.example.com", ""} {
		f.Add(domain)
	}
	f.Fuzz(func(t *testing.T, domain string) {
		if clusterdir.CheckDomain(domain) != nil {
			return
		}
		if err := orchestrator.CheckHost(clusterdir.ConsoleHost(domain)); err != nil {
			t.Fatalf("the domain %q is taken, and the port refuses its console's host: %v", domain, err)
		}
	})
}
