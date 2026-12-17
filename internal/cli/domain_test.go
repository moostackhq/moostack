package cli

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/dnslookup"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
)

func domainRaw(t testing.TB, ctx context.Context, c *fakeCluster, home string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &errOut
	err = New(env).Run(ctx, append([]string{"mooctl", "-c", "prod", "cluster", "domain"}, args...))
	return out.String(), errOut.String(), err
}

func domainOn(t testing.TB, ctx context.Context, c *fakeCluster, home string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	if len(args) > 0 && !slices.Contains(args, "-y") && !slices.Contains(args, "--yes") && !slices.Contains(args, "--help") && !slices.Contains(args, "-h") {
		args = append([]string{"-y"}, args...)
	}
	return domainRaw(t, ctx, c, home, args...)
}

func prodWithANode(t testing.TB) (*fakeCluster, string) {
	t.Helper()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	c.dns["console.c1.example.com"] = []netip.Addr{netip.MustParseAddr("192.0.2.10")}
	return c, home
}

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
	t.Parallel()
	c, home := prodWithANode(t)
	dials := len(c.ingressDials)
	stdout, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	if err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	if want := "Cluster domain: c1.example.com\n"; stdout != want {
		t.Errorf("standard output is %q, want %q", stdout, want)
	}
	if want := "Giving prod the domain c1.example.com\nLooking up console.c1.example.com...\nPlan for cluster prod:\n  Domain: none -> c1.example.com\n    Console URL: https://console.c1.example.com\n    Resolved IP: 192.0.2.10\n    Default hosts: routes with default_host served under *.c1.example.com\nConnecting to prod...\nAdding the console's route at console.c1.example.com...\nWaiting for https://console.c1.example.com/console/login to answer...\nServing the default hosts under c1.example.com...\n"; stderr != want {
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
	t.Parallel()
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

func withRemote(t testing.TB, c *fakeCluster, home string) string {
	t.Helper()
	remote := filepath.Join(t.TempDir(), "remote.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	mustRun(t, c, home, "cluster", "remote", remote)
	return remote
}

func TestClusterDomainIsPushedToTheRemote(t *testing.T) {
	t.Parallel()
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
	t.Parallel()
	c, home := prodWithANode(t)
	stdout, _, err := domainOn(t, t.Context(), c, home)
	if err == nil || err.Error() != "cluster prod has no cluster domain; set one with mooctl -c prod cluster domain <domain>" || stdout != "" {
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
	t.Parallel()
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
	t.Parallel()
	c, home := fakeProd(t)
	c.hosts["root@h1"].public = netip.Addr{}
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	_, _, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	if err == nil || !strings.Contains(err.Error(), "\n  *.c1.example.com  A  10.0.0.2\n") {
		t.Errorf("mooctl cluster domain: %v, want the record to the node's private address", err)
	}
}

func TestClusterDomainFailsFastOnNSDisagreementAndNotFound(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	head, calls := headOf(t, home), len(c.orch.made(""))

	t.Run("dnslookup.ErrNotFound prints record to create", func(t *testing.T) {
		c.lookupFails = dnslookup.ErrNotFound
		_, _, err := domainOn(t, t.Context(), c, home, "c1.example.com")
		want := "console.c1.example.com doesn't resolve; create the DNS records\n  *.c1.example.com  A  192.0.2.10\nand run again"
		if err == nil || err.Error() != want {
			t.Fatalf("got %v\nwant %s", err, want)
		}
		unchanged(t, c, home, head)
	})

	t.Run("DisagreementError prints propagation diagnostic without recordToCreate", func(t *testing.T) {
		c.lookupFails = &dnslookup.DisagreementError{
			Host: "console.c1.example.com",
			Answers: []dnslookup.NSAnswer{
				{Nameserver: "ns1.example.com", Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.10")}},
				{Nameserver: "ns2.example.com", NotFound: true},
			},
		}
		_, _, err := domainOn(t, t.Context(), c, home, "c1.example.com")
		if err == nil {
			t.Fatal("expected disagreement error")
		}
		var disagree *dnslookup.DisagreementError
		if !errors.As(err, &disagree) {
			t.Fatalf("got %T (%v), want *dnslookup.DisagreementError", err, err)
		}
		for _, want := range []string{"ns1.example.com: 192.0.2.10", "ns2.example.com: not found", "propagation"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q missing %q", err.Error(), want)
			}
		}
		if strings.Contains(err.Error(), "create the DNS records") {
			t.Errorf("disagreement error should not tell operator to create records: %s", err)
		}
		unchanged(t, c, home, head)
	})

	if len(c.orch.made("")) != calls {
		t.Errorf("it called the orchestrator: %q", c.orch.made("")[calls:])
	}
}

func TestClusterDomainWarnsOnMismatchedResolvedIPWithoutRefusing(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	c.dns["console.c1.example.com"] = []netip.Addr{netip.MustParseAddr("198.51.100.77")}
	stdout, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	if err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	if want := "Cluster domain: c1.example.com\n"; stdout != want {
		t.Errorf("stdout = %q, want %q", stdout, want)
	}
	for _, want := range []string{
		"    Resolved IP: 198.51.100.77\n",
		"  Warnings:\n    - resolved IPs do not match any node's public or private address\n",
	} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr missing %q:\n%s", want, stderr)
		}
	}
}

func TestHasPublicAddressDetectsPrivateOnlyClusters(t *testing.T) {
	t.Parallel()
	privateOnly := []clusterdir.Node{
		{Name: "node1", PrivateAddress: netip.MustParseAddr("10.0.0.2")},
		{Name: "node2", PrivateAddress: netip.MustParseAddr("10.0.0.3")},
	}
	if cluster.HasPublicAddress(privateOnly) {
		t.Error("HasPublicAddress returned true for nodes without public addresses")
	}
	withPublic := append(slices.Clone(privateOnly), clusterdir.Node{
		Name:           "node3",
		PrivateAddress: netip.MustParseAddr("10.0.0.4"),
		PublicAddress:  netip.MustParseAddr("192.0.2.10"),
	})
	if !cluster.HasPublicAddress(withPublic) {
		t.Error("HasPublicAddress returned false when a node has a public address")
	}
}

func TestClusterDomainFailsOnALookupThatFailsAndChangesNothing(t *testing.T) {
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
	c, home := prodWithANode(t)
	synctest.Test(t, func(t *testing.T) {
		c.pageProbes, c.consolePageAfter = 0, 3
		start := time.Now()
		_, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com")
		if err != nil {
			t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
		}
		if want := "Giving prod the domain c1.example.com\nLooking up console.c1.example.com...\nPlan for cluster prod:\n  Domain: none -> c1.example.com\n    Console URL: https://console.c1.example.com\n    Resolved IP: 192.0.2.10\n    Default hosts: routes with default_host served under *.c1.example.com\nConnecting to prod...\nAdding the console's route at console.c1.example.com...\nWaiting for https://console.c1.example.com/console/login to answer...\n  it answered 404\nServing the default hosts under c1.example.com...\n"; stderr != want {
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
	t.Parallel()
	c, home := prodWithANode(t)
	head := headOf(t, home)
	c.consolePageAfter = 1 << 30
	ctx, cancel := context.WithCancelCause(t.Context())
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &lineHook{on: "  it answered 404", do: func() { cancel(errors.New("interrupted")) }}
	err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "cluster", "domain", "-y", "c1.example.com"})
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
	t.Parallel()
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
	err = New(env).Run(ctx, []string{"mooctl", "-c", "prod", "cluster", "domain", "-y", "c1.example.com"})
	want := "interrupted\nremoving the console's route at console.c1.example.com: the control plane's disk is full; run mooctl -c prod cluster domain c1.example.com again"
	if err == nil || err.Error() != want {
		t.Errorf("mooctl cluster domain whose route can't be taken away: %v\nwant %s", err, want)
	}
	if d := prodDir(t, home); d.Cluster.Domain != "" || git(t, d.Path, "rev-parse", "HEAD") != head {
		t.Errorf("the cluster file holds the domain %q, and the directory is at %q", d.Cluster.Domain, git(t, d.Path, "log", "-1", "--format=%s"))
	}
}

func TestClusterDomainOfTheDomainThatIsSetChangesNothingAndSaysSo(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	head, lookups, dials := headOf(t, home), len(c.lookups), len(c.ingressDials)
	manifest := c.orch.Fake.ConsoleHost()
	stdout, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	wantSame := "Giving prod the domain c1.example.com\nPlan for cluster prod:\n  Domain: c1.example.com (unchanged)\n    Console URL: https://console.c1.example.com\n    Default hosts: served under *.c1.example.com\nConnecting to prod...\nAdding the console's route at console.c1.example.com...\nServing the default hosts under c1.example.com...\n"
	if err != nil || stdout != "c1.example.com is the cluster domain of prod already\n" || stderr != wantSame {
		t.Errorf("mooctl cluster domain of the domain that is set: %v, printed %q and said %q", err, stdout, stderr)
	}
	if headOf(t, home) != head || len(c.lookups) != lookups || len(c.ingressDials) != dials || c.orch.Fake.ConsoleHost() != manifest || c.locked {
		t.Errorf("it committed (%q), looked a name up, asked for the login page, moved the console to %q or kept the lock", git(t, prodDir(t, home).Path, "log", "-1", "--format=%s"), c.orch.Fake.ConsoleHost())
	}
	if got := c.orch.made("ServeConsoleAt"); !slices.Equal(got, []string{"ServeConsoleAt console.c1.example.com", "ServeConsoleAt console.c1.example.com"}) {
		t.Errorf("the calls for the console's host were %q, want the same host again and nothing taken away", got)
	}
}

const needsConfirmDomain = "mooctl cluster domain asks for confirmation on a terminal, and there is none; pass -y or --yes to apply without asking"

func TestClusterDomainRefusesAnotherDomainThanTheOneThatIsSetWithoutYes(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	c.dns["console.c2.example.com"] = c.dns["console.c1.example.com"]
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	head, calls := headOf(t, home), len(c.orch.made(""))
	_, stderr, err := domainRaw(t, t.Context(), c, home, "c2.example.com")
	if err == nil || err.Error() != needsConfirmDomain {
		t.Errorf("mooctl cluster domain of another domain: %v", err)
	}
	if !strings.Contains(stderr, "c1.example.com -> c2.example.com") {
		t.Errorf("plan missing domain transition:\n%s", stderr)
	}
	if d := prodDir(t, home); d.Cluster.Domain != "c1.example.com" || headOf(t, home) != head || len(c.orch.made("")) != calls || c.orch.Fake.ConsoleHost() != "console.c1.example.com" {
		t.Errorf("the refused change left the domain %q, the console at %q, the calls %q", d.Cluster.Domain, c.orch.Fake.ConsoleHost(), c.orch.made("")[calls:])
	}
}

func TestClusterDomainRefusesWhatIsNoDomainBeforeAnythingElse(t *testing.T) {
	t.Parallel()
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
	t.Parallel()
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

func TestClusterDomainSeesADomainThatAnotherMachineSetMeanwhile(t *testing.T) {
	t.Parallel()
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
	if err == nil || err.Error() != "prod's domain changed in the remote meanwhile; run mooctl -c prod cluster domain c2.example.com again" {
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
	t.Parallel()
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
	t.Parallel()
	c, home := prodWithANode(t)
	run := func(args ...string) string {
		t.Helper()
		stdout, stderr, err := domainRaw(t, t.Context(), c, home, args...)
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
	c.dns["console.c2.example.com"] = record
	transcript += run("c1.example.com", "-y") + run() + run("c1.example.com", "-y") + run("c2.example.com") + run("c2.example.com", "--yes") +
		run("--remove") + run("--remove", "--yes") + run() + run("--remove", "--yes") + run("--remove", "c2.example.com")
	help, _, err := domainOn(t, t.Context(), c, home, "--help")
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "cluster-domain.golden", transcript+"$ mooctl cluster domain --help\n"+help)
}

func TestAControlPlaneAddedToAClusterWithADomainServesTheConsoleAtItsName(t *testing.T) {
	t.Parallel()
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

	calls = len(c.orch.made("ServeConsoleAt"))
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	if got := c.orch.made("ServeConsoleAt")[calls:]; len(got) != 0 {
		t.Errorf("node-add of another node called %q for the console's host", got)
	}
}

func TestAControlPlaneWhoseConsoleCantBeServedAtTheDomainIsNotAdded(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	mustRun(t, c, home, "cluster", "node-remove", "node1", "--yes")
	c.orch.Fail("ServeConsoleAt", errors.New("the control plane's disk is full"))
	_, err := onFake(t, c, home, "cluster", "node-add", "-y", "root@h1")
	if err == nil || !strings.HasPrefix(err.Error(), "adding the console's route at console.c1.example.com: the control plane's disk is full") {
		t.Errorf("node-add whose console can't be served at the domain: %v", err)
	}
	if l := left(c.hosts["root@h1"]); l != "" || len(nodeNames(t, home)) != 0 {
		t.Errorf("the failed node-add left %q on the host and the nodes %q in the cluster directory", l, nodeNames(t, home))
	}
}

func TestClusterDomainOfADomainWrittenButNotCommittedRefusesAndClusterApplyCommitsIt(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	remote := withRemote(t, c, home)
	d := prodDir(t, home)
	head := headOf(t, home)
	if err := d.SetDomain("c1.example.com"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err == nil || !strings.Contains(err.Error(), "cluster apply") {
		t.Fatalf("mooctl cluster domain with uncommitted cluster.yaml = %v, want refusal pointing to cluster apply", err)
	}
	stdout, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y")
	if err != nil || !strings.Contains(stdout, "Applied cluster prod") {
		t.Fatalf("mooctl cluster apply: %v, printed %q and said %q", err, stdout, stderr)
	}
	now := headOf(t, home)
	if now == head || git(t, d.Path, "status", "--porcelain") != "" {
		t.Errorf("the cluster directory is at %q with the changes %q, want the domain committed", git(t, d.Path, "log", "-1", "--format=%s"), git(t, d.Path, "status", "--porcelain"))
	}
	if recorded := strings.TrimSpace(c.hosts["root@h1"].files[AppliedCommitFile]); recorded != now {
		t.Errorf("the control plane holds the applied commit %q, want %s", recorded, now)
	}
	if got := git(t, remote, "rev-parse", "HEAD"); got != now {
		t.Errorf("the remote is at %s, want %s", got, now)
	}
	if host := c.orch.Fake.ConsoleHost(); host != "console.c1.example.com" {
		t.Errorf("the console is served at %q, want console.c1.example.com", host)
	}
}

func TestClusterDomainRefusesAClusterWhoseControlPlaneChangedOrThatAppliedACommitTheDirectoryLacks(t *testing.T) {
	t.Parallel()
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
	t.Parallel()
	c, home := prodWithANode(t)
	head := headOf(t, home)
	c.consolePageAfter = 1 << 30
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &lineHook{on: "  it answered 404", do: func() { c.lock.Close() }}
	start := time.Now()
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "domain", "-y", "c1.example.com"})
	if err == nil || err.Error() != errLockLost.Error() || time.Since(start) > time.Minute {
		t.Errorf("mooctl cluster domain whose lock is lost: %v after %s, want %v at once", err, time.Since(start).Round(time.Second), errLockLost)
	}
	if got := c.orch.made("ServeConsoleAt"); !slices.Equal(got, []string{"ServeConsoleAt console.c1.example.com", "ServeConsoleAt "}) {
		t.Errorf("the calls for the console's host were %q, want the route added and taken away", got)
	}
	unchanged(t, c, home, head)
}

func TestClusterDomainInterruptedBeforeItWaitsFailsWithTheInterruptAndLeavesNothing(t *testing.T) {
	t.Parallel()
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
		err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "cluster", "domain", "-y", "c1.example.com"})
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
	t.Parallel()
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
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "domain", "-y", "c1.example.com"})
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
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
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

func TestClusterDomainOfADomainTheRemoteNoLongerHasSaysToRunAgainAndThenSetsIt(t *testing.T) {
	t.Parallel()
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
	if err == nil || err.Error() != "prod's domain changed in the remote meanwhile; run mooctl -c prod cluster domain c1.example.com again" {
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
	t.Parallel()
	node := func(public, private string) clusterdir.Node {
		n := clusterdir.Node{PrivateAddress: netip.MustParseAddr(private)}
		if public != "" {
			n.PublicAddress = netip.MustParseAddr(public)
		}
		return n
	}
	err := &cluster.DNSNotFoundError{Domain: "c1.example.com", Nodes: []clusterdir.Node{node("2001:db8::7", "10.0.0.2"), node("192.0.2.10", "10.0.0.3"), node("192.0.2.10", "10.0.0.4"), node("", "10.0.0.5")}}
	want := "console.c1.example.com doesn't resolve; create the DNS records\n  *.c1.example.com  AAAA  2001:db8::7\n  *.c1.example.com  A  192.0.2.10\nand run again"
	if err.Error() != want {
		t.Errorf("the refusal is\n%v\nwant\n%s", err, want)
	}
}

func TestClusterDomainTakesALookupOfNoAddressForANameThatDoesntResolve(t *testing.T) {
	t.Parallel()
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
	t.Parallel()
	resolved, err := lookup(t.Context(), Env{}, "localhost", true)
	if err != nil || len(resolved) == 0 {
		t.Fatalf("localhost resolves to %v: %v", resolved, err)
	}
	for _, a := range resolved {
		if !a.IsLoopback() || a.Is4In6() {
			t.Errorf("localhost resolves to %v, want loopback addresses, none of IPv4 in IPv6's form", a)
		}
	}
	_, err = lookup(t.Context(), Env{}, "no-such-name.invalid", false)
	var dns *net.DNSError
	if !errors.Is(err, dnslookup.ErrNotFound) && (!errors.As(err, &dns) || !dns.IsNotFound) {
		t.Errorf("a name under .invalid: %v, want that it isn't found", err)
	}
}

func FuzzTheConsolesHostOfADomainIsAHostThePortTakes(f *testing.F) {
	for _, domain := range []string{"c1.example.com", "example.com", "a.b", strings.Repeat(strings.Repeat("a", 49)+".", 4) + strings.Repeat("a", 45), "C1.example.com", "c1.example.com.", "192.0.2.10", "c_1.example.com", ""} {
		f.Add(domain)
	}
	f.Fuzz(func(t *testing.T, domain string) {
		if clusterdir.CheckDomain(domain) != nil {
			return
		}
		if err := model.CheckHost(clusterdir.ConsoleHost(domain)); err != nil {
			t.Fatalf("the domain %q is taken, and the port refuses its console's host: %v", domain, err)
		}
	})
}

func asks(t testing.TB, c *fakeCluster, name, domain string) {
	t.Helper()
	app := model.App{
		Project: "acme", Environment: "main", Name: name, Domain: domain,
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
		Routes: []model.Route{
			{Name: "site", Host: name + ".example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}
	if err := c.orch.Fake.Deploy(t.Context(), app, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
}

func served(t testing.TB, c *fakeCluster) []string {
	t.Helper()
	apps, err := c.orch.Fake.Apps(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, a := range apps {
		out = append(out, a.Name+": "+strings.Join(a.Hosts, " "))
	}
	return out
}

func under(domain string) []string {
	if domain == "" {
		return []string{"blog: blog.example.com", "shop: shop.example.com"}
	}
	return []string{"blog: blog-web." + domain + " blog.example.com", "shop: shop-web." + domain + " shop.example.com"}
}

func prodWithApps(t testing.TB) (*fakeCluster, string) {
	t.Helper()
	c, home := prodWithANode(t)
	c.dns["console.c2.example.com"] = c.dns["console.c1.example.com"]
	asks(t, c, "blog", "")
	asks(t, c, "shop", "")
	return c, home
}

func on(t testing.TB, c *fakeCluster, home, domain string) {
	t.Helper()
	d := prodDir(t, home)
	host := ""
	if domain != "" {
		host = "console." + domain
	}
	if d.Cluster.Domain != domain || c.orch.Fake.ConsoleHost() != host || !slices.Equal(served(t, c), under(domain)) {
		t.Errorf("the cluster file holds the domain %q, the console is served at %q and the apps at %q; want all on %q", d.Cluster.Domain, c.orch.Fake.ConsoleHost(), served(t, c), domain)
	}
	if status := git(t, d.Path, "status", "--porcelain"); status != "" {
		t.Errorf("the cluster directory has changes that aren't committed:\n%s", status)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.locked {
		t.Error("the operation lock is held")
	}
}

func lastMessage(t testing.TB, home string) string {
	t.Helper()
	return git(t, prodDir(t, home).Path, "log", "-1", "--format=%s")
}

func TestClusterDomainGivesEachContainerThatAsksItsDefaultHostWithoutADeploy(t *testing.T) {
	t.Parallel()
	c, home := prodWithApps(t)
	hasApp(t, c)
	calls := len(c.orch.made(""))
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	if got, want := served(t, c), append(under("c1.example.com"), "web: "); !slices.Equal(got, want) {
		t.Errorf("the apps are served at %q, want %q", got, want)
	}
	if got, want := c.orch.made("")[calls:], []string{"ClusterState", "ServeConsoleAt console.c1.example.com", "ServeDefaultHostsUnder c1.example.com"}; !slices.Equal(got, want) {
		t.Errorf("the calls were %q, want %q", got, want)
	}
}

func TestAChangeAndARemovalWithoutYesAreRefusedWithNothingChanged(t *testing.T) {
	t.Parallel()
	c, home := prodWithApps(t)
	if _, _, err := domainRaw(t, t.Context(), c, home, "--remove"); err == nil || err.Error() != needsConfirmDomain {
		t.Errorf("mooctl cluster domain --remove of a cluster without a domain: %v", err)
	}
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	head, calls := headOf(t, home), len(c.orch.made(""))
	for _, args := range [][]string{{"c2.example.com"}, {"--remove"}} {
		stdout, stderr, err := domainRaw(t, t.Context(), c, home, args...)
		if err == nil || err.Error() != needsConfirmDomain || stdout != "" || !strings.Contains(stderr, "Plan for cluster prod:") {
			t.Errorf("mooctl cluster domain %s: %v, printed %q and said %q; want %q with plan", strings.Join(args, " "), err, stdout, stderr, needsConfirmDomain)
		}
	}
	for want, args := range map[string][]string{
		"mooctl cluster domain --remove takes no domain; see --help": {"--remove", "--yes", "c1.example.com"},
		"mooctl cluster domain takes 1 argument, not 2; see --help":  {"--yes", "c2.example.com", "c3.example.com"},
	} {
		stdout, stderr, err := domainRaw(t, t.Context(), c, home, args...)
		if err == nil || err.Error() != want || stdout != "" || stderr != "" {
			t.Errorf("mooctl cluster domain %s: %v, printed %q and said %q; want %q alone", strings.Join(args, " "), err, stdout, stderr, want)
		}
	}
	if headOf(t, home) != head || len(c.orch.made("")) != calls {
		t.Errorf("a refused command left the directory at %q, called %q", lastMessage(t, home), c.orch.made("")[calls:])
	}
	on(t, c, home, "c1.example.com")
}

func TestAChangeWithYesMovesTheConsoleAndEveryDefaultHostAtOnce(t *testing.T) {
	t.Parallel()
	c, home := prodWithApps(t)
	remote := withRemote(t, c, home)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	calls, lookups, dials := len(c.orch.made("")), len(c.lookups), len(c.ingressDials)
	stdout, stderr, err := domainOn(t, t.Context(), c, home, "c2.example.com", "--yes")
	if err != nil {
		t.Fatalf("mooctl cluster domain --yes: %v\n%s", err, stderr)
	}
	if want := "Cluster domain: c2.example.com\n"; stdout != want {
		t.Errorf("standard output is %q, want %q", stdout, want)
	}
	if want := "Moving prod from the domain c1.example.com to c2.example.com\nLooking up console.c2.example.com...\nPlan for cluster prod:\n  Domain: c1.example.com -> c2.example.com\n    Console URL: https://console.c2.example.com\n    Resolved IP: 192.0.2.10\n    Default hosts: moved from *.c1.example.com to *.c2.example.com\nConnecting to prod...\nAdding the console's route at console.c2.example.com...\nWaiting for https://console.c2.example.com/console/login to answer...\nServing the default hosts under c2.example.com...\n"; stderr != want {
		t.Errorf("standard error is %q, want %q", stderr, want)
	}
	on(t, c, home, "c2.example.com")
	if got, want := c.orch.made("")[calls:], []string{"ClusterState", "ServeConsoleAt console.c2.example.com", "ServeDefaultHostsUnder c2.example.com"}; !slices.Equal(got, want) {
		t.Errorf("the calls were %q, want %q", got, want)
	}
	if got := c.lookups[lookups:]; !slices.Equal(got, []string{"console.c2.example.com"}) {
		t.Errorf("the names looked up were %q", got)
	}
	if got := c.ingressDials[dials:]; !slices.Equal(got, []string{"192.0.2.10:443"}) {
		t.Errorf("the ingress was connected to at %q, want once at 192.0.2.10:443", got)
	}
	if msg := lastMessage(t, home); msg != "domain c2.example.com" {
		t.Errorf("the last commit is %q", msg)
	}
	if recorded := strings.TrimSpace(c.hosts["root@h1"].files[AppliedCommitFile]); recorded != headOf(t, home) || git(t, remote, "rev-parse", "HEAD") != recorded {
		t.Errorf("the control plane holds the applied commit %q and the remote is at %s, want both at %s", recorded, git(t, remote, "rev-parse", "HEAD"), headOf(t, home))
	}
}

func TestAChangeWhoseLookupOrConsoleFailsLeavesTheClusterOnTheOldDomain(t *testing.T) {
	t.Parallel()
	c, home := prodWithApps(t)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	head := headOf(t, home)

	record := c.dns["console.c2.example.com"]
	delete(c.dns, "console.c2.example.com")
	calls := len(c.orch.made(""))
	_, _, err := domainOn(t, t.Context(), c, home, "c2.example.com", "--yes")
	if err == nil || !strings.HasPrefix(err.Error(), "console.c2.example.com doesn't resolve; create the DNS records\n  *.c2.example.com  A  192.0.2.10\n") {
		t.Errorf("a change to a domain that doesn't resolve: %v", err)
	}
	if got := c.orch.made("")[calls:]; len(got) != 0 {
		t.Errorf("a change to a domain that doesn't resolve called %q", got)
	}
	on(t, c, home, "c1.example.com")
	c.dns["console.c2.example.com"] = record

	synctest.Test(t, func(t *testing.T) {
		c.consolePageAfter = 1 << 30
		_, stderr, err := domainOn(t, t.Context(), c, home, "c2.example.com", "--yes")
		if want := "the console doesn't answer at https://console.c2.example.com/console/login: it answered 404"; err == nil || err.Error() != want {
			t.Errorf("a change to a domain the console never answers at: %v, want %s", err, want)
		}
		if !strings.HasSuffix(stderr, "  it answered 404\nMoving the console's route back to console.c1.example.com...\n") {
			t.Errorf("it said %q", stderr)
		}
	})
	c.consolePageAfter = 0
	if got, want := c.orch.made("")[calls:], []string{"ClusterState", "ServeConsoleAt console.c2.example.com", "ServeConsoleAt console.c1.example.com"}; !slices.Equal(got, want) {
		t.Errorf("the calls were %q, want %q", got, want)
	}
	on(t, c, home, "c1.example.com")
	if headOf(t, home) != head {
		t.Errorf("a failed change left the directory at %q", lastMessage(t, home))
	}
}

func TestADomainUnderWhichADefaultHostIsServedAlreadyLeavesTheClusterAsItWas(t *testing.T) {
	t.Parallel()
	c, home := prodWithApps(t)
	holder := model.App{
		Project: "acme", Environment: "main", Name: "holder",
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
		Routes:     []model.Route{{Name: "web", Host: "shop-web.c2.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}
	if err := c.orch.Fake.Deploy(t.Context(), holder, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	refusal := "serving the default hosts under c2.example.com: shop-web.c2.example.com, the default host of shop's web, is a host of acme/main/holder already; give that host up or rename the route"
	head := headOf(t, home)
	_, stderr, err := domainOn(t, t.Context(), c, home, "c2.example.com")
	if err == nil || err.Error() != refusal || !strings.HasSuffix(stderr, "Serving the default hosts under c2.example.com...\nRemoving the console's route at console.c2.example.com...\nRemoving the default hosts...\n") {
		t.Errorf("mooctl cluster domain of a domain with a host that is served: %v, said %q", err, stderr)
	}
	unchanged(t, c, home, head)

	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	head = headOf(t, home)
	_, stderr, err = domainOn(t, t.Context(), c, home, "c2.example.com", "--yes")
	if err == nil || err.Error() != refusal || !strings.HasSuffix(stderr, "Serving the default hosts under c2.example.com...\nMoving the console's route back to console.c1.example.com...\nMoving the default hosts back under c1.example.com...\n") {
		t.Errorf("a change to a domain with a host that is served: %v, said %q", err, stderr)
	}
	want := []string{"blog: blog-web.c1.example.com blog.example.com", "holder: shop-web.c2.example.com", "shop: shop-web.c1.example.com shop.example.com"}
	if got := served(t, c); !slices.Equal(got, want) || c.orch.Fake.ConsoleHost() != "console.c1.example.com" || prodDir(t, home).Cluster.Domain != "c1.example.com" || headOf(t, home) != head || c.locked {
		t.Errorf("after the refused change the apps are served at %q and the console at %q, the cluster file holds %q, at %q", got, c.orch.Fake.ConsoleHost(), prodDir(t, home).Cluster.Domain, lastMessage(t, home))
	}
}

func TestAChangeInterruptedOrFailingAsItMovesTheDefaultHostsIsBackOnTheOldDomainAndRunAgainMoves(t *testing.T) {
	t.Parallel()
	c, home := prodWithApps(t)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	head := headOf(t, home)
	ctx, cancel := context.WithCancelCause(t.Context())
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &lineHook{on: "Serving the default hosts under c2.example.com...", do: func() { cancel(errors.New("interrupted")) }}
	err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "cluster", "domain", "c2.example.com", "--yes"})
	if err == nil || err.Error() != "serving the default hosts under c2.example.com: interrupted" || out.Len() != 0 {
		t.Errorf("a change interrupted as it moves the default hosts: %v, printed %q", err, out.String())
	}
	on(t, c, home, "c1.example.com")

	env = fakeEnvFor(c, home, &out)
	env.Stderr = &lineHook{on: "Serving the default hosts under c2.example.com...", do: func() {
		c.orch.Fail("ServeDefaultHostsUnder", errors.New("the control plane's disk is full"))
	}}
	err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "domain", "c2.example.com", "--yes"})
	want := "serving the default hosts under c2.example.com: the control plane's disk is full\nmoving the default hosts back under c1.example.com: the control plane's disk is full; run mooctl -c prod cluster domain c1.example.com again"
	if err == nil || err.Error() != want {
		t.Errorf("a change whose default hosts can't be moved, nor moved back: %v\nwant %s", err, want)
	}
	c.orch.Fail("ServeDefaultHostsUnder", nil)
	if d := prodDir(t, home); d.Cluster.Domain != "c1.example.com" || headOf(t, home) != head {
		t.Errorf("the failed change left the cluster file with %q at %q", d.Cluster.Domain, lastMessage(t, home))
	}
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain of the old domain, as told: %v\n%s", err, stderr)
	}
	on(t, c, home, "c1.example.com")

	if _, stderr, err := domainOn(t, t.Context(), c, home, "c2.example.com", "--yes"); err != nil {
		t.Fatalf("the change, run again: %v\n%s", err, stderr)
	}
	on(t, c, home, "c2.example.com")
}

func TestAChangeKilledAfterTheDomainIsRecordedAndRunAgainEndsWithEveryHostOnTheNewDomain(t *testing.T) {
	t.Parallel()
	c, home := prodWithApps(t)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	if err := prodDir(t, home).SetDomain("c2.example.com"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := domainOn(t, t.Context(), c, home, "c2.example.com"); err == nil || !strings.Contains(err.Error(), "cluster apply") {
		t.Fatalf("mooctl cluster domain with uncommitted edit = %v, want refusal pointing to cluster apply", err)
	}
	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("mooctl cluster apply: %v\n%s", err, stderr)
	}
	on(t, c, home, "c2.example.com")
	if msg := lastMessage(t, home); msg != "cluster apply" {
		t.Errorf("the last message is %q", msg)
	}
}

func TestARemovalTakesAwayTheConsolesNameAndEveryDefaultHostAndADomainSetAgainBringsThemBack(t *testing.T) {
	t.Parallel()
	c, home := prodWithApps(t)
	remote := withRemote(t, c, home)
	without, err := os.ReadFile(filepath.Join(prodDir(t, home).Path, clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	calls, lookups := len(c.orch.made("")), len(c.lookups)
	stdout, stderr, err := domainOn(t, t.Context(), c, home, "--remove", "--yes")
	if err != nil {
		t.Fatalf("mooctl cluster domain --remove --yes: %v\n%s", err, stderr)
	}
	if want := "Removed the cluster domain c1.example.com\n"; stdout != want {
		t.Errorf("standard output is %q, want %q", stdout, want)
	}
	if want := "Removing the domain c1.example.com from prod\nPlan for cluster prod:\n  Domain: c1.example.com -> none\n    Console URL: removed (was https://console.c1.example.com)\n    Default hosts: removed (was *.c1.example.com)\nConnecting to prod...\nRemoving the console's route at console.c1.example.com...\nRemoving the default hosts...\n"; stderr != want {
		t.Errorf("standard error is %q, want %q", stderr, want)
	}
	on(t, c, home, "")
	if got, want := c.orch.made("")[calls:], []string{"ClusterState", "ServeConsoleAt ", "ServeDefaultHostsUnder "}; !slices.Equal(got, want) || len(c.lookups) != lookups {
		t.Errorf("the calls were %q after the lookups %q, want %q and none", got, c.lookups[lookups:], want)
	}
	if file, _ := os.ReadFile(filepath.Join(prodDir(t, home).Path, clusterdir.FileName)); string(file) != string(without) {
		t.Errorf("the cluster file is\n%s\nwant it as before it had a domain:\n%s", file, without)
	}
	if msg := lastMessage(t, home); msg != "domain --remove" {
		t.Errorf("the last message is %q", msg)
	}
	if recorded := strings.TrimSpace(c.hosts["root@h1"].files[AppliedCommitFile]); recorded != headOf(t, home) || git(t, remote, "rev-parse", "HEAD") != recorded {
		t.Errorf("the control plane holds the applied commit %q and the remote is at %s, want both at %s", recorded, git(t, remote, "rev-parse", "HEAD"), headOf(t, home))
	}
	if _, _, err := domainOn(t, t.Context(), c, home); err == nil || !strings.Contains(err.Error(), "has no cluster domain") {
		t.Errorf("mooctl cluster domain after the removal: %v", err)
	}

	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain, set again: %v\n%s", err, stderr)
	}
	on(t, c, home, "c1.example.com")
}

func TestARemovalOfAClusterWithoutADomainTakesAwayWhatAKilledMooctlLeft(t *testing.T) {
	t.Parallel()
	c, home := prodWithApps(t)
	head := headOf(t, home)
	ctx := t.Context()
	if err := errors.Join(c.orch.Fake.ServeConsoleAt(ctx, "console.c1.example.com"), c.orch.Fake.ServeDefaultHostsUnder(ctx, "c1.example.com")); err != nil {
		t.Fatal(err)
	}
	stdout, stderr, err := domainOn(t, ctx, c, home, "--remove", "--yes")
	wantNoDomain := "Removing the domain of prod\nPlan for cluster prod:\n  Domain: none (unchanged)\n    Console URL: removed\n    Default hosts: removed\nConnecting to prod...\nRemoving the console's route at any name...\nRemoving the default hosts...\n"
	if err != nil || stdout != "prod has no cluster domain\n" || stderr != wantNoDomain {
		t.Errorf("mooctl cluster domain --remove --yes of a cluster without a domain: %v, printed %q and said %q", err, stdout, stderr)
	}
	on(t, c, home, "")
	if headOf(t, home) != head {
		t.Errorf("it left the directory at %q", lastMessage(t, home))
	}
}

func TestARemovalThatFailsSaysToRunItAgainAndThenFinishes(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"ServeConsoleAt", "ServeDefaultHostsUnder"} {
		t.Run(method, func(t *testing.T) {
			c, home := prodWithApps(t)
			if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
				t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
			}
			head := headOf(t, home)
			c.orch.Fail(method, errors.New("the control plane's disk is full"))
			_, _, err := domainOn(t, t.Context(), c, home, "--remove", "--yes")
			if err == nil || !strings.HasSuffix(err.Error(), ": the control plane's disk is full; run mooctl -c prod cluster domain --remove again") {
				t.Errorf("a removal whose %s fails: %v", method, err)
			}
			if d := prodDir(t, home); d.Cluster.Domain != "c1.example.com" || headOf(t, home) != head || c.locked {
				t.Errorf("the failed removal left the cluster file with %q at %q", d.Cluster.Domain, lastMessage(t, home))
			}
			c.orch.Fail(method, nil)
			if _, stderr, err := domainOn(t, t.Context(), c, home, "--remove", "--yes"); err != nil {
				t.Fatalf("the removal, run again: %v\n%s", err, stderr)
			}
			on(t, c, home, "")
		})
	}
}

func TestADomainWhoseClusterFileCantBeWrittenOnceTheDefaultHostsMovedMovesThemBack(t *testing.T) {
	t.Parallel()
	if os.Getuid() == 0 {
		t.Skip("root writes to a directory that isn't writable")
	}
	for _, was := range []string{"", "c1.example.com"} {
		t.Run("from the domain "+was, func(t *testing.T) {
			c, home := prodWithApps(t)
			args := []string{"mooctl", "-c", "prod", "cluster", "domain", "-y", "c2.example.com"}
			if was != "" {
				if _, stderr, err := domainOn(t, t.Context(), c, home, was); err != nil {
					t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
				}
			}
			head := headOf(t, home)
			dir := prodDir(t, home).Path
			t.Cleanup(func() { os.Chmod(dir, 0o755) })
			var out bytes.Buffer
			env := fakeEnvFor(c, home, &out)
			var moved []string
			env.Stderr = &lineHook{on: "Serving the default hosts under c2.example.com...", do: func() { os.Chmod(dir, 0o555) }}
			c.orch.onDefaultHosts = func(domain string) {
				if domain != "c2.example.com" {
					moved = served(t, c)
				}
			}
			err := New(env).Run(t.Context(), args)
			os.Chmod(dir, 0o755)
			c.orch.onDefaultHosts = nil
			if err == nil || !strings.Contains(err.Error(), "permission denied") {
				t.Errorf("mooctl cluster domain whose cluster file can't be written: %v", err)
			}
			if want := under("c2.example.com"); !slices.Equal(moved, want) {
				t.Errorf("as the default hosts were moved back the apps were served at %q, want them moved to the new domain first, %q", moved, want)
			}
			on(t, c, home, was)
			if headOf(t, home) != head {
				t.Errorf("the failed command left the directory at %q", lastMessage(t, home))
			}
		})
	}
}

func TestAChangeOrARemovalOfADomainThatAnotherMachineChangedMeanwhileIsRefused(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{{"--remove", "--yes"}, {"c3.example.com", "--yes"}} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			c, home := prodWithApps(t)
			c.dns["console.c3.example.com"] = c.dns["console.c1.example.com"]
			remote := withRemote(t, c, home)
			if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
				t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
			}
			other := filepath.Join(t.TempDir(), "other")
			git(t, home, "clone", "--quiet", remote, other)
			git(t, other, "config", "user.name", "Other")
			git(t, other, "config", "user.email", "other@example.com")
			theirs, err := clusterdir.Open(other)
			if err != nil {
				t.Fatal(err)
			}
			if err := theirs.SetDomain("c2.example.com"); err != nil {
				t.Fatal(err)
			}
			record := []string{"commit", "--quiet", "-am", "domain c2.example.com"}
			git(t, other, record...)
			git(t, other, "push", "--quiet")
			c.hosts["root@h1"].files[AppliedCommitFile] = git(t, other, "rev-parse", "HEAD") + "\n"
			if err := errors.Join(c.orch.Fake.ServeConsoleAt(t.Context(), "console.c2.example.com"), c.orch.Fake.ServeDefaultHostsUnder(t.Context(), "c2.example.com")); err != nil {
				t.Fatal(err)
			}

			calls := len(c.orch.made(""))
			_, _, err = domainOn(t, t.Context(), c, home, args...)
			wantErr := "prod's domain changed in the remote meanwhile; run mooctl -c prod cluster domain c3.example.com again"
			if args[0] == "--remove" {
				wantErr = "prod's domain changed in the remote meanwhile; run mooctl -c prod cluster domain --remove again"
			}
			if err == nil || err.Error() != wantErr {
				t.Errorf("mooctl cluster domain %s, confirmed for a domain another machine changed: %v", strings.Join(args, " "), err)
			}
			if got := c.orch.made("")[calls:]; len(got) != 0 {
				t.Errorf("the refused command called %q", got)
			}
			on(t, c, home, "c2.example.com")
		})
	}
}

func TestARemovalWrittenButNotCommittedCommitsRecordsAndPushesIt(t *testing.T) {
	t.Parallel()
	c, home := prodWithApps(t)
	remote := withRemote(t, c, home)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	head := headOf(t, home)
	if err := prodDir(t, home).SetDomain(""); err != nil {
		t.Fatal(err)
	}
	if _, _, err := domainOn(t, t.Context(), c, home, "--remove", "--yes"); err == nil || !strings.Contains(err.Error(), "cluster apply") {
		t.Fatalf("mooctl cluster domain --remove with uncommitted edit = %v, want refusal pointing to cluster apply", err)
	}
	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("mooctl cluster apply: %v\n%s", err, stderr)
	}
	on(t, c, home, "")
	now := headOf(t, home)
	if now == head || lastMessage(t, home) != "cluster apply" {
		t.Errorf("the cluster directory is at %q, want the apply in its history", lastMessage(t, home))
	}
	if recorded := strings.TrimSpace(c.hosts["root@h1"].files[AppliedCommitFile]); recorded != now || git(t, remote, "rev-parse", "HEAD") != now {
		t.Errorf("the control plane holds the applied commit %q and the remote is at %s, want both at %s", recorded, git(t, remote, "rev-parse", "HEAD"), now)
	}
}

func TestAMoveBackThatFailsNamesTheCommandThatFinishesIt(t *testing.T) {
	t.Parallel()
	broken := errors.New("the control plane's disk is full")
	t.Run("the console of a change", func(t *testing.T) {
		c, home := prodWithApps(t)
		if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
			t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
		}
		c.consolePageAfter = 1 << 30
		ctx, cancel := context.WithCancelCause(t.Context())
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Stderr = &lineHook{on: "  it answered 404", do: func() {
			c.orch.Fail("ServeConsoleAt", broken)
			cancel(errors.New("interrupted"))
		}}
		err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "cluster", "domain", "c2.example.com", "--yes"})
		want := "interrupted\nmoving the console's route back to console.c1.example.com: the control plane's disk is full; run mooctl -c prod cluster domain c1.example.com again"
		if err == nil || err.Error() != want {
			t.Errorf("a change whose console can't be moved back: %v\nwant %s", err, want)
		}
		c.orch.Fail("ServeConsoleAt", nil)
		c.consolePageAfter = 0
		if host := c.orch.Fake.ConsoleHost(); host != "console.c2.example.com" {
			t.Fatalf("the console is served at %q, want it left at its new name, without which this test shows nothing", host)
		}
		if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
			t.Fatalf("the command it names: %v\n%s", err, stderr)
		}
		on(t, c, home, "c1.example.com")
	})
	t.Run("the default hosts of a first domain", func(t *testing.T) {
		c, home := prodWithApps(t)
		holder := model.App{
			Project: "acme", Environment: "main", Name: "holder",
			Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
			Routes:     []model.Route{{Name: "web", Host: "shop-web.c1.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		if err := c.orch.Fake.Deploy(t.Context(), holder, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		c.orch.onDefaultHosts = func(domain string) {
			if domain == "" {
				c.orch.Fail("ServeDefaultHostsUnder", broken)
			}
		}
		_, _, err := domainOn(t, t.Context(), c, home, "c1.example.com")
		want := "serving the default hosts under c1.example.com: shop-web.c1.example.com, the default host of shop's web, is a host of acme/main/holder already; give that host up or rename the route\n" +
			"removing the default hosts: the control plane's disk is full; run mooctl -c prod cluster domain c1.example.com again"
		if err == nil || err.Error() != want {
			t.Errorf("a first domain whose default hosts can't be taken away again: %v\nwant %s", err, want)
		}
	})
	t.Run("the domain that is set", func(t *testing.T) {
		c, home := prodWithApps(t)
		if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
			t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
		}
		c.orch.Fail("ServeDefaultHostsUnder", broken)
		_, _, err := domainOn(t, t.Context(), c, home, "c1.example.com")
		if want := "serving the default hosts under c1.example.com: the control plane's disk is full; run mooctl -c prod cluster domain c1.example.com again"; err == nil || err.Error() != want {
			t.Errorf("the domain that is set, whose default hosts can't be served: %v\nwant %s", err, want)
		}
	})
}

func TestARemovalWhoseConsolesRouteCantBeRemovedNamesTheHostAndTheCommand(t *testing.T) {
	t.Parallel()
	for was, want := range map[string]string{
		"c1.example.com": "removing the console's route at console.c1.example.com: the control plane's disk is full; run mooctl -c prod cluster domain --remove again",
		"":               "removing the console's route at any name: the control plane's disk is full; run mooctl -c prod cluster domain --remove again",
	} {
		c, home := prodWithApps(t)
		if was != "" {
			if _, stderr, err := domainOn(t, t.Context(), c, home, was); err != nil {
				t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
			}
		}
		c.orch.Fail("ServeConsoleAt", errors.New("the control plane's disk is full"))
		if _, _, err := domainOn(t, t.Context(), c, home, "--remove", "--yes"); err == nil || err.Error() != want {
			t.Errorf("a removal on a cluster with the domain %q whose console's route can't be removed: %v\nwant %s", was, err, want)
		}
		c.orch.Fail("ServeConsoleAt", nil)
		on(t, c, home, was)
	}
}

func TestARemovalWhoseClusterFileCantBeWrittenNamesTheCommandAndRunAgainFinishes(t *testing.T) {
	t.Parallel()
	if os.Getuid() == 0 {
		t.Skip("root writes to a directory that isn't writable")
	}
	c, home := prodWithApps(t)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	head := headOf(t, home)
	dir := prodDir(t, home).Path
	t.Cleanup(func() { os.Chmod(dir, 0o755) })
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &lineHook{on: "Removing the default hosts...", do: func() { os.Chmod(dir, 0o555) }}
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "domain", "--remove", "--yes"})
	os.Chmod(dir, 0o755)
	if err == nil || !strings.Contains(err.Error(), "permission denied") || !strings.HasSuffix(err.Error(), "; run mooctl -c prod cluster domain --remove again") {
		t.Errorf("a removal whose cluster file can't be written: %v, want the cause and the command to run", err)
	}
	if d := prodDir(t, home); d.Cluster.Domain != "c1.example.com" || headOf(t, home) != head || c.locked {
		t.Errorf("the failed removal left the cluster file with %q at %q", d.Cluster.Domain, lastMessage(t, home))
	}
	if _, stderr, err := domainOn(t, t.Context(), c, home, "--remove", "--yes"); err != nil {
		t.Fatalf("the removal, run again: %v\n%s", err, stderr)
	}
	on(t, c, home, "")
}

func TestARemovalOfADomainThatAnotherMachineRemovedMeanwhileNamesTheHostItTakesAway(t *testing.T) {
	t.Parallel()
	c, home := prodWithApps(t)
	remote := withRemote(t, c, home)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	other := filepath.Join(t.TempDir(), "other")
	git(t, home, "clone", "--quiet", remote, other)
	git(t, other, "config", "user.name", "Other")
	git(t, other, "config", "user.email", "other@example.com")
	theirs, err := clusterdir.Open(other)
	if err != nil {
		t.Fatal(err)
	}
	if err := theirs.SetDomain(""); err != nil {
		t.Fatal(err)
	}
	record := []string{"commit", "--quiet", "-am", "domain --remove"}
	git(t, other, record...)
	git(t, other, "push", "--quiet")
	c.hosts["root@h1"].files[AppliedCommitFile] = git(t, other, "rev-parse", "HEAD") + "\n"

	stdout, stderr, err := domainOn(t, t.Context(), c, home, "--remove", "--yes")
	if want := "Removing the domain c1.example.com from prod\nPlan for cluster prod:\n  Domain: c1.example.com -> none\n    Console URL: removed (was https://console.c1.example.com)\n    Default hosts: removed (was *.c1.example.com)\nConnecting to prod...\nRemoving the console's route at console.c1.example.com...\nRemoving the default hosts...\n"; err != nil || stdout != "prod has no cluster domain\n" || stderr != want {
		t.Errorf("a removal of a domain another machine removed meanwhile: %v, printed %q and said %q\nwant %q", err, stdout, stderr, want)
	}
	on(t, c, home, "")
}

func TestARemovalInterruptedBetweenItsCallsSaysTheCommandAndRunAgainFinishes(t *testing.T) {
	t.Parallel()
	c, home := prodWithApps(t)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	head := headOf(t, home)
	ctx, cancel := context.WithCancelCause(t.Context())
	var out bytes.Buffer
	env := fakeEnvFor(c, home, &out)
	env.Stderr = &lineHook{on: "Removing the default hosts...", do: func() { cancel(errors.New("interrupted")) }}
	err := New(env).Run(ctx, []string{"mooctl", "-c", "prod", "cluster", "domain", "--remove", "--yes"})
	if want := "removing the default hosts: interrupted; run mooctl -c prod cluster domain --remove again"; err == nil || err.Error() != want || out.Len() != 0 {
		t.Errorf("a removal interrupted between its calls: %v, printed %q\nwant %s", err, out.String(), want)
	}
	if d := prodDir(t, home); d.Cluster.Domain != "c1.example.com" || headOf(t, home) != head || c.orch.Fake.ConsoleHost() != "" || !slices.Equal(served(t, c), under("c1.example.com")) || c.locked {
		t.Errorf("the interrupted removal left the cluster file with %q at %q, the console at %q and the apps at %q", d.Cluster.Domain, lastMessage(t, home), c.orch.Fake.ConsoleHost(), served(t, c))
	}
	if _, stderr, err := domainOn(t, t.Context(), c, home, "--remove", "--yes"); err != nil {
		t.Fatalf("the removal, run again: %v\n%s", err, stderr)
	}
	on(t, c, home, "")
}

func TestAfterAChangeKilledBetweenItsEffectsEitherDomainGivenAgainPutsTheClusterOnIt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	for cut, leave := range map[string]func(f *orchestratortest.Fake) error{
		"once the console moved": func(f *orchestratortest.Fake) error { return f.ServeConsoleAt(ctx, "console.c2.example.com") },
		"once the default hosts moved": func(f *orchestratortest.Fake) error {
			return errors.Join(f.ServeConsoleAt(ctx, "console.c2.example.com"), f.ServeDefaultHostsUnder(ctx, "c2.example.com"))
		},
	} {
		for _, to := range [][]string{{"c1.example.com"}, {"c2.example.com", "--yes"}} {
			t.Run(cut+", then "+strings.Join(to, " "), func(t *testing.T) {
				c, home := prodWithApps(t)
				if _, stderr, err := domainOn(t, ctx, c, home, "c1.example.com"); err != nil {
					t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
				}
				if err := leave(c.orch.Fake); err != nil {
					t.Fatal(err)
				}
				if _, stderr, err := domainOn(t, ctx, c, home, to...); err != nil {
					t.Fatalf("mooctl cluster domain %s: %v\n%s", strings.Join(to, " "), err, stderr)
				}
				on(t, c, home, to[0])
			})
		}
	}
}

func TestSequencesOfDomainCommandsLeaveTheClusterOnOneDomain(t *testing.T) {
	t.Parallel()
	domains := []string{"c1.example.com", "c2.example.com"}
	failed, refused, done := 0, 0, 0
	for seed := range uint64(6) {
		rng := rand.New(rand.NewPCG(seed, 16))
		c, home := prodWithApps(t)
		file := ""
		for step := range 10 {
			var args []string
			to := ""
			if rng.IntN(4) == 0 {
				args = []string{"--remove"}
			} else {
				to = domains[rng.IntN(2)]
				args = []string{to}
			}
			yes := rng.IntN(3) > 0
			if yes {
				args = append(args, "--yes")
			}
			method := ""
			if rng.IntN(4) == 0 {
				method = []string{"ServeConsoleAt", "ServeDefaultHostsUnder"}[rng.IntN(2)]
				c.orch.Fail(method, errors.New("the control plane's disk is full"))
			}
			_, _, err := domainRaw(t, t.Context(), c, home, args...)
			if method != "" {
				c.orch.Fail(method, nil)
			}
			switch {
			case !yes:
				if err == nil || err.Error() != needsConfirmDomain {
					t.Fatalf("seed %d, step %d: %v on a cluster under %q: %v, want a refusal for -y/--yes", seed, step, args, file, err)
				}
				refused++
			case err == nil:
				file = to
				done++
			default:
				failed++
				_, command, named := strings.Cut(err.Error(), "; run mooctl -c prod cluster domain ")
				command, _, _ = strings.Cut(command, " again")
				if d := prodDir(t, home); d.Cluster.Domain != file {
					t.Fatalf("seed %d, step %d: %v failed with %v and left the cluster file with %q, want %q", seed, step, args, err, d.Cluster.Domain, file)
				}
				if named {
					if _, stderr, err := domainOn(t, t.Context(), c, home, strings.Fields(command)...); err != nil {
						t.Fatalf("seed %d, step %d: mooctl cluster domain %s, which the failed %v named: %v\n%s", seed, step, command, args, err, stderr)
					}
					if command != "--remove" {
						file = strings.Fields(command)[0]
					} else {
						file = ""
					}
				}
			}
			on(t, c, home, file)
			if t.Failed() {
				t.Fatalf("seed %d, step %d: after %v, which ended with %v", seed, step, args, err)
			}
		}
	}
	if failed < 5 || refused < 5 || done < 15 {
		t.Errorf("%d commands failed, %d were refused and %d went through, too few of one to say anything", failed, refused, done)
	}
}

func TestAChangeAndARemovalWhileAnotherOperationHoldsTheLockAreRefusedWithNothingChanged(t *testing.T) {
	t.Parallel()
	c, home := prodWithApps(t)
	if _, stderr, err := domainOn(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
	}
	calls := len(c.orch.made(""))
	c.locked = true
	for _, args := range [][]string{{"c2.example.com", "--yes"}, {"--remove", "--yes"}} {
		if _, _, err := domainOn(t, t.Context(), c, home, args...); err == nil || !strings.Contains(err.Error(), "another mooctl operation is running on this cluster") {
			t.Errorf("mooctl cluster domain %s under another operation's lock: %v", strings.Join(args, " "), err)
		}
	}
	if got := c.orch.made("")[calls:]; len(got) != 0 {
		t.Errorf("the refused commands called %q", got)
	}
	c.locked = false
	on(t, c, home, "c1.example.com")
}

func TestClusterDomainRefusesWhenAnAppAlreadyServesTheConsolesHost(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	if err := c.orch.Fake.Deploy(t.Context(), model.App{
		Project: "acme", Environment: "prod", Name: "squatter",
		Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Port: 80, Replicas: 1}},
		Routes:     []model.Route{{Name: "site", Host: "console.c1.example.com", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	head := headOf(t, home)
	_, _, err := domainOn(t, t.Context(), c, home, "c1.example.com")
	if err == nil || !strings.Contains(err.Error(), "console.c1.example.com, the console's host, is a host of acme/prod/squatter already") {
		t.Fatalf("mooctl cluster domain c1.example.com = %v, want console host collision naming acme/prod/squatter", err)
	}
	unchanged(t, c, home, head)
}
