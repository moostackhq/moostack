package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tonistiigi/vt100"
	"golang.org/x/crypto/ssh"
	"golang.org/x/sys/unix"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/terminal"
	"github.com/moostackhq/moostack/internal/tui"
)

func TestStatusOnTerminalUsesUTF8AndANSIAndRespectsNoColorAndDumbTerm(t *testing.T) {
	setup := func(t *testing.T) (*fakeCluster, string) {
		t.Helper()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		mustRun(t, c, home, "cluster", "node-add", "root@h2")
		c.cordoned = map[string]bool{"node2": true}
		c.orch.envs = []model.EnvironmentRef{
			{Project: "shop", Name: "preview"},
			{Project: "shop", Name: "prod"},
		}
		c.orch.states = []model.AppState{
			{Project: "shop", Environment: "prod", Name: "api", Ready: 0, Want: 2, Images: []string{"ghcr.io/example/api:1"}, Hosts: []string{"api.shop.example.com"}},
			{Project: "shop", Environment: "prod", Name: "idle"},
			{Project: "shop", Environment: "prod", Name: "web", Ready: 2, Want: 2, Images: []string{"ghcr.io/example/web:1"}, Hosts: []string{"shop.example.com"}},
		}
		return c, home
	}

	run := func(t *testing.T, term, locale, noColor string) string {
		t.Helper()
		t.Setenv("TERM", term)
		t.Setenv("LC_ALL", locale)
		t.Setenv("LC_CTYPE", "")
		t.Setenv("LANG", "")
		t.Setenv("NO_COLOR", noColor)
		c, home := setup(t)
		return onTerminal(t, func(tty *os.File, _ func() string) {
			var errOut bytes.Buffer
			env := fakeEnvFor(c, home, &bytes.Buffer{})
			env.Stdout = tty
			env.Stderr = &errOut
			if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "status"}); err != nil {
				t.Fatalf("cluster status: %v", err)
			}
			if errOut.Len() != 0 {
				t.Errorf("cluster status wrote to stderr: %s", errOut.String())
			}
		})
	}

	t.Run("UTF-8 TTY uses Unicode marks, tree connectors and ANSI styling", func(t *testing.T) {
		raw := run(t, "xterm-256color", "C.UTF-8", "")
		for _, want := range []string{
			"\x1b[1mprod\x1b[0m",
			"\x1b[1mNodes\x1b[0m",
			"\x1b[32m✓\x1b[0m node1",
			"\x1b[33m(cordoned)\x1b[0m",
			"\x1b[1mProjects\x1b[0m",
			"\x1b[2m├─ \x1b[0mpreview  \x1b[2m(no apps)\x1b[0m",
			"\x1b[2m└─ \x1b[0mprod",
			"\x1b[31m✗\x1b[0m api   \x1b[31m0/2\x1b[0m",
			"\x1b[2m   │  \x1b[0m",
			"\x1b[2m-\x1b[0m idle  \x1b[2m0/0\x1b[0m",
			"\x1b[32m✓\x1b[0m web   \x1b[32m2/2\x1b[0m",
		} {
			if !strings.Contains(raw, want) {
				t.Errorf("TTY status lacks %q:\n%q", want, raw)
			}
		}
		golden(t, "status-tty.golden", strings.ReplaceAll(raw, "\r\n", "\n"))
	})

	t.Run("UTF-8 TTY styles cron-only and mixed cron apps", func(t *testing.T) {
		t.Setenv("TERM", "xterm-256color")
		t.Setenv("LC_ALL", "C.UTF-8")
		t.Setenv("NO_COLOR", "")
		cCron, homeCron := fakeProd(t)
		mustRun(t, cCron, homeCron, "cluster", "node-add", "root@h1")
		cCron.orch.envs = []model.EnvironmentRef{{Project: "shop", Name: "prod"}}
		cCron.orch.states = []model.AppState{
			{Project: "shop", Environment: "prod", Name: "api", Ready: 0, Want: 2, Cron: []string{"sync"}, Images: []string{"api:1"}},
			{Project: "shop", Environment: "prod", Name: "nightly", Cron: []string{"backup", "prune"}, Images: []string{"alpine:3"}},
			{Project: "shop", Environment: "prod", Name: "web", Ready: 2, Want: 2, Hosts: []string{"shop.example.com"}, Cron: []string{"cleanup", "report"}, Images: []string{"web:1"}},
		}
		raw := onTerminal(t, func(tty *os.File, _ func() string) {
			var errOut bytes.Buffer
			env := fakeEnvFor(cCron, homeCron, &bytes.Buffer{})
			env.Stdout = tty
			env.Stderr = &errOut
			if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "status"}); err != nil {
				t.Fatalf("cluster status: %v", err)
			}
			if errOut.Len() != 0 {
				t.Errorf("cluster status wrote to stderr: %s", errOut.String())
			}
		})
		for _, want := range []string{
			"\x1b[31m✗\x1b[0m api      \x1b[31m0/2\x1b[0m          \x1b[2m1 cron job\x1b[0m",
			"\x1b[2m-\x1b[0m nightly  \x1b[2m2 cron jobs\x1b[0m",
			"\x1b[32m✓\x1b[0m web      \x1b[32m2/2\x1b[0m          shop.example.com  \x1b[2m2 cron jobs\x1b[0m",
		} {
			if !strings.Contains(raw, want) {
				t.Errorf("TTY cron status lacks %q:\n%q", want, raw)
			}
		}
		golden(t, "status-cron-tty.golden", strings.ReplaceAll(raw, "\r\n", "\n"))
	})

	t.Run("empty TERM degrades to plain ASCII with no ANSI escapes", func(t *testing.T) {
		raw := run(t, "", "C.UTF-8", "")
		if strings.Contains(raw, "\x1b") {
			t.Errorf("empty TERM status emitted ANSI escapes:\n%q", raw)
		}
		if !strings.Contains(raw, "+ node1") || !strings.Contains(raw, "|- preview  (no apps)") {
			t.Errorf("empty TERM status isn't plain ASCII:\n%s", raw)
		}
	})

	t.Run("NO_COLOR keeps UTF-8 tree without ANSI escape sequences", func(t *testing.T) {
		raw := run(t, "xterm-256color", "C.UTF-8", "1")
		if strings.Contains(raw, "\x1b") {
			t.Errorf("NO_COLOR status emitted ANSI escapes:\n%q", raw)
		}
		for _, want := range []string{"✓ node1", "├─ preview  (no apps)", "└─ prod", "✗ api", "✓ web"} {
			if !strings.Contains(raw, want) {
				t.Errorf("NO_COLOR status lacks %q:\n%s", want, raw)
			}
		}
	})

	t.Run("dumb TERM degrades to plain ASCII with no ANSI escapes", func(t *testing.T) {
		raw := run(t, "dumb", "C.UTF-8", "")
		if strings.Contains(raw, "\x1b") {
			t.Errorf("dumb TERM status emitted ANSI escapes:\n%q", raw)
		}
		for _, want := range []string{"+ node1", "|- preview  (no apps)", "`- prod", "! api", "+ web"} {
			if !strings.Contains(raw, want) {
				t.Errorf("dumb TERM status lacks %q:\n%s", want, raw)
			}
		}
	})

	t.Run("non-UTF-8 locale degrades to plain ASCII with no ANSI escapes", func(t *testing.T) {
		raw := run(t, "xterm-256color", "C", "")
		if strings.Contains(raw, "\x1b") {
			t.Errorf("C locale status emitted ANSI escapes:\n%q", raw)
		}
		for _, want := range []string{"+ node1", "|- preview  (no apps)", "`- prod", "! api", "+ web"} {
			if !strings.Contains(raw, want) {
				t.Errorf("C locale status lacks %q:\n%s", want, raw)
			}
		}
	})

	t.Run("UTF-8 TTY styles red node notes, yellow Drift and dim No projects", func(t *testing.T) {
		t.Setenv("TERM", "xterm-256color")
		t.Setenv("LC_ALL", "C.UTF-8")
		t.Setenv("LC_CTYPE", "")
		t.Setenv("LANG", "")
		t.Setenv("NO_COLOR", "")
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		c.nodes["node1"] = fakeClusterNode{ip: "10.0.0.2", arch: "amd64", controlPlane: true, readiness: new(model.NodeNotReady)}
		c.nodes["stray"] = fakeClusterNode{ip: "10.0.0.9", arch: "amd64", readiness: new(model.NodeReady)}
		raw := onTerminal(t, func(tty *os.File, _ func() string) {
			env := fakeEnvFor(c, home, &bytes.Buffer{})
			env.Stdout = tty
			if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "status"}); err != nil {
				t.Fatalf("cluster status: %v", err)
			}
		})
		for _, want := range []string{
			"\x1b[31m✗\x1b[0m node1",
			"\x1b[31m(not ready)\x1b[0m",
			"\x1b[2mNo projects.\x1b[0m",
			"\x1b[33mDrift:\x1b[0m",
		} {
			if !strings.Contains(raw, want) {
				t.Errorf("TTY status lacks %q:\n%q", want, raw)
			}
		}
	})
}

func onTerminal(t *testing.T, run func(stderr *os.File, so func() string)) string {
	t.Helper()
	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("no pseudo-terminal: %v", err)
	}
	defer master.Close()
	if err := unix.IoctlSetPointerInt(int(master.Fd()), unix.TIOCSPTLCK, 0); err != nil {
		t.Fatal(err)
	}
	n, err := unix.IoctlGetInt(int(master.Fd()), unix.TIOCGPTN)
	if err != nil {
		t.Fatal(err)
	}
	tty, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", n), os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.IoctlSetWinsize(int(tty.Fd()), unix.TIOCSWINSZ, &unix.Winsize{Row: 24, Col: 80}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var written bytes.Buffer
	read := make(chan struct{})
	go func() {
		defer close(read)
		buf := make([]byte, 32<<10)
		for {
			n, err := master.Read(buf)
			mu.Lock()
			written.Write(buf[:n])
			mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	run(tty, func() string {
		mu.Lock()
		defer mu.Unlock()
		return written.String()
	})
	tty.Close()
	<-read
	return written.String()
}

func screenOf(written string) string {
	v := vt100.NewVT100(24, 80)
	v.Write([]byte(written))
	var rows []string
	for _, row := range v.Content {
		rows = append(rows, strings.TrimRight(string(row), " "))
	}
	for len(rows) > 0 && rows[len(rows)-1] == "" {
		rows = rows[:len(rows)-1]
	}
	return strings.Join(rows, "\n") + "\n"
}

func TestADeployOnATerminalEndsEveryStepAndGivesTheCursorBackOnEveryWayOut(t *testing.T) {
	const hidden, shown = "\x1b[?25l", "\x1b[?25h"
	const (
		deployPlan = "Deploying web to prod\n✓ Connecting to prod\nPlan for cluster prod:\n  Action: create app acme/main/web\n  Containers:\n    - api: image nginx, 1 replica, port 80\n    - web: image nginx, 1 replica, port 80\n  Routes:\n    - api: api.example.com -> api\n    - web: web.example.com -> web\n✓ Checking prod\n"
	)
	for name, c := range map[string]struct {
		arrange    func(c *fakeCluster, interrupt context.CancelCauseFunc)
		lose       bool
		refuse     bool
		want       string
		wantPrefix string
	}{
		"a deploy the cluster refuses once it told that it applies": {
			arrange: func(*fakeCluster, context.CancelCauseFunc) {},
			refuse:  true,
			want:    deployPlan + "✗ Applying web\n",
		},
		"a deploy that succeeds": {
			arrange: func(*fakeCluster, context.CancelCauseFunc) {},
			want:    deployPlan + "✓ Applying web\n✓ Waiting for web to be ready\n✓ Waiting for certificates\n",
		},
		"a host that gets no certificate": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.unissued = "api.example.com" },
			want:    deployPlan + "✓ Applying web\n✓ Waiting for web to be ready\nWarning: api.example.com has no certificate yet: the challenge is pending\n✓ Waiting for certificates\n",
		},
		"a deploy the cluster refuses before anything is built": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.Fake.Fail("CheckOnCluster", orchestrator.AppTaken(
					model.AppRef{Project: "shop-eu", Environment: "prod", Name: "web"},
					model.AppRef{Project: "shop", Environment: "eu-prod", Name: "web"},
				))
			},
			want: "Deploying web to prod\n✗ Connecting to prod\n",
		},
		"a deploy the cluster fails": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.onDeploy = func(context.Context) error { return errors.New("web isn't ready") }
			},
			want: deployPlan,
		},
		"an interrupt before the cluster's first step": {
			arrange: func(c *fakeCluster, interrupt context.CancelCauseFunc) {
				c.orch.onDeploy = func(context.Context) error { interrupt(errors.New("interrupted")); return nil }
			},
			want: deployPlan,
		},
		"a cluster that doesn't get ready for apps": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.servicesDown = true },
			want: deployPlan + "✗ Waiting for the cluster to be ready for apps\n" +
				"    ✗ cert-manager        0 of 1 running\n    ✗ Traefik             installing\n    ✗ certificate issuer  waiting for cert-manager\n",
		},
		"an interrupt while the app is waited for": {
			arrange: func(c *fakeCluster, interrupt context.CancelCauseFunc) {
				c.orch.onItem = func() { interrupt(errors.New("interrupted")) }
			},
			wantPrefix: deployPlan,
		},
		"an interrupt while a certificate is waited for": {
			arrange: func(c *fakeCluster, interrupt context.CancelCauseFunc) {
				c.orch.onCertificate = func() { interrupt(errors.New("interrupted")) }
			},
			wantPrefix: deployPlan + "✓ Applying web\n✓ Waiting for web to be ready\n✗ Waiting for certificates\n",
		},
		"a lock lost while the check runs": {
			arrange: func(*fakeCluster, context.CancelCauseFunc) {},
			lose:    true,
			want:    deployPlan,
		},
	} {
		t.Run(name, func(t *testing.T) {
			cluster, home := deployingProd(t)
			appIn(t, twoHosts)
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			if c.arrange != nil {
				c.arrange(cluster, interrupt)
			}
			env := fakeEnvFor(cluster, home, &bytes.Buffer{})
			if c.lose {
				env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
					return failingRemoveCtx{cluster.orchestrator(h), func(ctx context.Context) error {
						if orchestrator.LockLost(ctx) != nil {
							return orchestrator.ErrLockLost
						}
						return nil
					}}
				}
			}
			if c.lose {
				env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
					return losingTheLock{Orchestrator: cluster.orchestrator(h), c: cluster, check: true}
				}
			}
			if c.refuse {
				env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
					return refusingOnceItApplies{cluster.orchestrator(h)}
				}
			}
			written := onTerminal(t, func(stderr *os.File, so func() string) {
				env.Stderr = stderr
				done := make(chan struct{})
				go func() {
					defer close(done)
					New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy", "-y"})
				}()
				select {
				case <-done:
				case <-time.After(30 * time.Second):
					t.Error("the deploy didn't end")
				}
			})
			got := screenOf(written)
			for _, h := range cluster.hosts {
				if h.key != nil {
					got = strings.ReplaceAll(got, ssh.FingerprintSHA256(h.key), "SHA256:<host>")
				}
			}
			if c.wantPrefix != "" {
				if !strings.HasPrefix(got, c.wantPrefix) {
					t.Errorf("the terminal shows:\n%s\nwant prefix:\n%s", got, c.wantPrefix)
				}
			} else if got != c.want {
				t.Errorf("the terminal shows:\n%s\nwant:\n%s", got, c.want)
			}
			back := strings.LastIndex(written, shown)
			if back < strings.LastIndex(written, hidden) {
				t.Error("the cursor is left hidden")
			} else if rest := written[back+len(shown):]; strings.Contains(rest, "\x1b") {
				t.Errorf("after the cursor was shown again the deploy wrote %q", rest)
			}
		})
	}
}

type refusingOnceItApplies struct {
	orchestrator.Orchestrator
}

func (refusingOnceItApplies) Deploy(_ context.Context, _ model.App, tell func(orchestrator.Progress)) error {
	tell(orchestrator.Progress{Step: orchestrator.Applying})
	return orchestrator.AppTaken(
		model.AppRef{Project: "shop-eu", Environment: "prod", Name: "web"},
		model.AppRef{Project: "shop", Environment: "eu-prod", Name: "web"},
	)
}

func TestARemovalOnATerminalEndsEveryStepAndGivesTheCursorBackOnEveryWayOut(t *testing.T) {
	const hidden, shown = "\x1b[?25l", "\x1b[?25h"
	const removePlan = "✓ Connecting to prod\nPlan for cluster prod:\n  Action: remove app acme/main/web\n  Containers deleted: api, web\n  Cron jobs deleted: none\n  Volumes deleted: none\n  Registry images removed: none\n"
	const removeChecked = removePlan + "✓ Checking prod\n"
	for name, c := range map[string]struct {
		arrange    func(c *fakeCluster, interrupt context.CancelCauseFunc)
		app        string
		lose       bool
		want       string
		wantPrefix string
	}{
		"a removal that succeeds": {
			arrange: func(*fakeCluster, context.CancelCauseFunc) {},
			want:    removeChecked + "✓ Removing web from prod\n",
		},
		"an app the cluster doesn't have": {
			arrange: func(*fakeCluster, context.CancelCauseFunc) {},
			app:     "other",
			want:    "✓ Connecting to prod\n",
		},
		"apps that can't be read": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.Fail("App", errors.New("the connection is lost"))
			},
			want: "✗ Connecting to prod\n",
		},
		"a registry that can't be reached": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.registry = "" },
			want:    "✗ Connecting to prod\n",
		},
		"a removal the cluster fails": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.Fail("Remove", errors.New("removing web: it is still there"))
			},
			want: removeChecked + "✗ Removing web from prod\n",
		},
		"an interrupt while the replicas stop": {
			arrange: func(c *fakeCluster, interrupt context.CancelCauseFunc) {
				c.orch.onItem = func() { interrupt(errors.New("interrupted")) }
			},
			wantPrefix: removeChecked + "✗ Removing web from prod\n",
		},
		"a control plane that can't be reached": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				for _, h := range c.hosts {
					h.unreachable = true
				}
			},
			want: "✗ Connecting to prod\n",
		},
		"a lock another operation holds": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				if _, err := c.stateStore.StartOperation(context.Background(), store.StartOperationParams{
					ID:       "op-hold-term",
					Kind:     "test.hold",
					BootID:   "boot-other",
					Now:      time.Now().UTC(),
					LeaseTTL: time.Minute,
				}); err != nil {
					t.Fatalf("StartOperation: %v", err)
				}
			},
			want: removePlan + "✗ Checking prod\n",
		},
		"an app gone between the look for it and its removal": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.orch.Fail("Remove", orchestrator.ErrNoApp) },
			want:    removeChecked + "✗ Removing web from prod\n",
		},
		"a lock lost while the replicas stop": {
			lose: true,
			want: removeChecked + "✗ Removing web from prod\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			cluster, home := deployingProd(t)
			appIn(t, twoHosts)
			mustRun(t, cluster, home, "deploy")
			if c.app != "" {
				inAppNamed(t, c.app)
			}
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			if c.arrange != nil {
				c.arrange(cluster, interrupt)
			}
			env := fakeEnvFor(cluster, home, &bytes.Buffer{})
			if c.lose {
				env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
					return failingRemoveCtx{cluster.orchestrator(h), func(ctx context.Context) error {
						if orchestrator.LockLost(ctx) != nil {
							return orchestrator.ErrLockLost
						}
						return nil
					}}
				}
			}
			written := onTerminal(t, func(stderr *os.File, so func() string) {
				env.Stderr = stderr
				done := make(chan struct{})
				go func() {
					defer close(done)
					New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy", "--remove", "-y", "prod"})
				}()
				select {
				case <-done:
				case <-time.After(30 * time.Second):
					t.Error("the removal didn't end")
				}
			})
			got := screenOf(written)
			for _, h := range cluster.hosts {
				if h.key != nil {
					got = strings.ReplaceAll(got, ssh.FingerprintSHA256(h.key), "SHA256:<host>")
				}
			}
			if c.wantPrefix != "" {
				if !strings.HasPrefix(got, c.wantPrefix) {
					t.Errorf("the terminal shows:\n%s\nwant prefix:\n%s", got, c.wantPrefix)
				}
			} else if got != c.want {
				t.Errorf("the terminal shows:\n%s\nwant:\n%s", got, c.want)
			}
			back := strings.LastIndex(written, shown)
			if back < strings.LastIndex(written, hidden) {
				t.Error("the cursor is left hidden")
			} else if rest := written[back+len(shown):]; strings.Contains(rest, "\x1b") {
				t.Errorf("after the cursor was shown again the removal wrote %q", rest)
			}
		})
	}
}

func TestARemovalOnATerminalPrintsItsResultOnceItsLastStepHasEnded(t *testing.T) {
	cluster, home := deployingProd(t)
	appIn(t, twoHosts)
	mustRun(t, cluster, home, "deploy")
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	written := onTerminal(t, func(tty *os.File, so func() string) {
		env.Stderr, env.Stdout = tty, tty
		New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "--remove", "-y", "prod"})
	})
	const shown = "\x1b[?25h"
	if result := strings.Index(written, "Removed web from prod"); result < 0 || result < strings.LastIndex(written, shown) {
		t.Errorf("the result is written at %d and the cursor shown again at %d, want the result after it, in %q", result, strings.LastIndex(written, shown), written)
	}
	if want := "✓ Connecting to prod\nPlan for cluster prod:\n  Action: remove app acme/main/web\n  Containers deleted: api, web\n  Cron jobs deleted: none\n  Volumes deleted: none\n  Registry images removed: none\n✓ Checking prod\n✓ Removing web from prod\nRemoved web from prod\n"; screenOf(written) != want {
		t.Errorf("the terminal shows:\n%s\nwant:\n%s", screenOf(written), want)
	}
}

func TestASecondInterruptOfARemovalGivesTheCursorBackBeforeMooctlExits(t *testing.T) {
	cluster, home := deployingProd(t)
	appIn(t, twoHosts)
	mustRun(t, cluster, home, "deploy")
	waiting, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	cluster.orch.onItem = func() {
		once.Do(func() {
			close(waiting)
			<-release
		})
	}
	exited := make(chan struct{}, 1)
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	var shown string
	onTerminal(t, func(stderr *os.File, so func() string) {
		env.Stderr = stderr
		env.Exit = func(int) { exited <- struct{}{} }
		done := make(chan struct{})
		go func() {
			defer close(done)
			New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "--remove", "-y", "prod"})
		}()
		<-waiting
		for range 2 {
			syscall.Kill(os.Getpid(), syscall.SIGINT)
			time.Sleep(200 * time.Millisecond)
		}
		select {
		case <-exited:
			time.Sleep(200 * time.Millisecond)
			shown = so()
		case <-time.After(10 * time.Second):
			t.Error("the second interrupt didn't end mooctl")
		}
		close(release)
		<-done
	})
	const hidden, back = "\x1b[?25l", "\x1b[?25h"
	if strings.LastIndex(shown, back) < strings.LastIndex(shown, hidden) {
		t.Error("the cursor is hidden as mooctl exits")
	}
	if want := "✓ Connecting to prod\nPlan for cluster prod:\n  Action: remove app acme/main/web\n  Containers deleted: api, web\n  Cron jobs deleted: none\n  Volumes deleted: none\n  Registry images removed: none\n✓ Checking prod\n✗ Removing web from prod\n"; !strings.HasPrefix(screenOf(shown), want) {
		t.Errorf("as mooctl exits the terminal shows:\n%s\nwant prefix:\n%s", screenOf(shown), want)
	}
}

func failingDocker(t *testing.T) (path, dir string) {
	t.Helper()
	dir = t.TempDir()
	script := `#!/bin/sh
fake='` + dir + `'
case "$1" in
info) echo '29.7.2|x86_64|io.containerd.snapshotter.v1' ;;
context) echo default ;;
buildx)
	if [ "$2" = version ]; then echo "github.com/docker/buildx v0.36.1"; exit 0; fi
	if [ "$2" = inspect ]; then echo "Driver: docker"; exit 0; fi
	for i in 1 2 3 4 5 6 7; do echo "#$i a line of the build"; done
	if [ -e "$fake/hang" ]; then touch "$fake/started"; exec sleep 60; fi
	exit 1
	;;
esac
`
	path = filepath.Join(dir, "docker")
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return path, dir
}

func TestABuildOnATerminalLeavesAllOfItsOutputWhenItFailsAndNoneWhenItIsInterrupted(t *testing.T) {
	const built = "name: web\ncontainers: {web: {build: {dockerfile: .}, port: 80}}\n"
	const buildPlan = "Deploying web to prod\n✓ Connecting to prod\nPlan for cluster prod:\n  Action: create app acme/main/web\n  Containers:\n    - web: build dockerfile ., 1 replica, port 80\n"
	for name, c := range map[string]struct {
		interrupt bool
		want      string
	}{
		"a build that fails": {
			want: buildPlan + "#1 a line of the build\n#2 a line of the build\n#3 a line of the build\n#4 a line of the build\n#5 a line of the build\n#6 a line of the build\n#7 a line of the build\n✗ Building web for linux/amd64\n",
		},
		"a build that is interrupted": {
			interrupt: true,
			want:      buildPlan + "✗ Building web for linux/amd64\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			cluster, home := deployingProd(t)
			appIn(t, built)
			docker, dir := failingDocker(t)
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			if c.interrupt {
				os.WriteFile(filepath.Join(dir, "hang"), nil, 0o644)
				go func() {
					for range 300 {
						if _, err := os.Stat(filepath.Join(dir, "started")); err == nil {
							time.Sleep(300 * time.Millisecond)
							break
						}
						time.Sleep(100 * time.Millisecond)
					}
					interrupt(errors.New("interrupted"))
				}()
			}
			env := fakeEnvFor(cluster, home, &bytes.Buffer{})
			env.Docker = docker
			written := onTerminal(t, func(stderr *os.File, so func() string) {
				env.Stderr = stderr
				New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy", "-y"})
			})
			got := screenOf(written)
			for _, h := range cluster.hosts {
				if h.key != nil {
					got = strings.ReplaceAll(got, ssh.FingerprintSHA256(h.key), "SHA256:<host>")
				}
			}
			if got != c.want {
				t.Errorf("the terminal shows:\n%s\nwant:\n%s", got, c.want)
			}
			if c.interrupt && !strings.Contains(written, "#7 a line of the build") {
				t.Error("the build's lines were never drawn under its step")
			}
		})
	}
}

type writtenTo struct {
	bytes.Buffer
	on      func()
	written bool
}

func (w *writtenTo) Write(p []byte) (int, error) {
	if !w.written {
		w.written = true
		w.on()
	}
	return w.Buffer.Write(p)
}

func TestADeployOnATerminalPrintsItsResultOnceTheStepOfTheCertificatesHasEnded(t *testing.T) {
	const hidden, shown = "\x1b[?25l", "\x1b[?25h"
	for name, c := range map[string]struct {
		arrange func(c *fakeCluster, interrupt context.CancelCauseFunc)
		want    string
	}{
		"a host that gets no certificate": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.unissued = "api.example.com" },
			want:    "Deployed web to prod\nURL: https://api.example.com\nURL: https://web.example.com\n",
		},
		"an interrupt while the certificates are waited for": {
			arrange: func(c *fakeCluster, interrupt context.CancelCauseFunc) {
				c.orch.onCertificate = func() { interrupt(errors.New("interrupted")) }
			},
			want: "Deployed web to prod\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			cluster, home := deployingProd(t)
			appIn(t, twoHosts)
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			if c.arrange != nil {
				c.arrange(cluster, interrupt)
			}
			env := fakeEnvFor(cluster, home, &bytes.Buffer{})
			ended := false
			stdout := &writtenTo{}
			env.Stdout = stdout
			onTerminal(t, func(stderr *os.File, so func() string) {
				env.Stderr = stderr
				stdout.on = func() {
					for until := time.Now().Add(2 * time.Second); !ended && time.Now().Before(until); time.Sleep(10 * time.Millisecond) {
						w := so()
						ended = strings.Contains(w, "Waiting for certificates") && strings.LastIndex(w, shown) > strings.LastIndex(w, hidden)
					}
				}
				done := make(chan struct{})
				go func() {
					defer close(done)
					New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy", "-y"})
				}()
				select {
				case <-done:
				case <-time.After(30 * time.Second):
					t.Error("the deploy didn't end")
				}
			})
			if stdout.String() != c.want {
				t.Errorf("the deploy printed %q, want %q", stdout.String(), c.want)
			}
			if !ended {
				t.Error("the result was printed while the step of the certificates still ran")
			}
		})
	}
}

func TestASecondInterruptGivesTheCursorBackBeforeMooctlExits(t *testing.T) {
	cluster, home := deployingProd(t)
	appIn(t, twoHosts)
	waiting, release := make(chan struct{}), make(chan struct{})
	cluster.orch.onCertificate = func() {
		close(waiting)
		<-release
	}
	exited := make(chan struct{}, 1)
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	var shown string
	onTerminal(t, func(stderr *os.File, so func() string) {
		env.Stderr = stderr
		env.Exit = func(int) { exited <- struct{}{} }
		done := make(chan struct{})
		go func() {
			defer close(done)
			New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
		}()
		<-waiting
		for range 2 {
			syscall.Kill(os.Getpid(), syscall.SIGINT)
			time.Sleep(200 * time.Millisecond)
		}
		select {
		case <-exited:
			time.Sleep(200 * time.Millisecond)
			shown = so()
		case <-time.After(10 * time.Second):
			t.Error("the second interrupt didn't end mooctl")
		}
		close(release)
		<-done
	})
	if shown == "" {
		return
	}
	const hidden, back = "\x1b[?25l", "\x1b[?25h"
	if strings.LastIndex(shown, back) < strings.LastIndex(shown, hidden) {
		t.Error("the cursor is hidden as mooctl exits")
	}
	if want := "Deploying web to prod\n✓ Connecting to prod\nPlan for cluster prod:\n  Action: create app acme/main/web\n  Containers:\n    - api: image nginx, 1 replica, port 80\n    - web: image nginx, 1 replica, port 80\n  Routes:\n    - api: api.example.com -> api\n    - web: web.example.com -> web\n✓ Checking prod\n✓ Applying web\n✓ Waiting for web to be ready\n✗ Waiting for certificates\n"; !strings.HasPrefix(screenOf(shown), want) {
		t.Errorf("as mooctl exits the terminal shows:\n%s\nwant prefix:\n%s", screenOf(shown), want)
	}
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func TestWhatABackendTellsIsShownAsStepsWithTheirStateAndEachItemByItsOutcome(t *testing.T) {
	t.Parallel()
	var out lockedBuffer
	r := tui.New(&out, tui.Options{Terminal: true})
	tell, end := telling(r, func(s orchestrator.Step) string {
		if s == orchestrator.WaitingForCluster {
			return "Waiting for the cluster"
		}
		return "Waiting for shop"
	})
	const cluster, ready = orchestrator.WaitingForCluster, orchestrator.WaitingForReady
	tell(orchestrator.Progress{Step: cluster, Item: "early", State: "installing"})
	tell(orchestrator.Progress{Step: cluster})
	tell(orchestrator.Progress{Step: cluster, Item: "web", State: "ready", Outcome: orchestrator.Done})
	tell(orchestrator.Progress{Step: ready})
	tell(orchestrator.Progress{Step: ready, State: "counting"})
	tell(orchestrator.Progress{Step: ready, Item: "web", State: "0 of 1 running"})
	tell(orchestrator.Progress{Step: ready, Item: "db", State: "0 of 1 running"})
	tell(orchestrator.Progress{Step: ready, Item: "db", State: "1 of 1 running", Outcome: orchestrator.Done})
	tell(orchestrator.Progress{Step: ready, Item: "api", State: "0 of 2 running", Outcome: orchestrator.Failed})
	tell(orchestrator.Progress{Step: ready, Item: "jobs"})
	tell(orchestrator.Progress{Step: ready, Item: "cache", State: "0 of 1 running"})
	tell(orchestrator.Progress{Step: ready, Item: "cache", Outcome: orchestrator.Done})
	end(errors.New("shop isn't ready"))
	tell(orchestrator.Progress{Step: ready, Item: "late", State: "0 of 1 running"})
	end(nil)
	r.Close()
	out.mu.Lock()
	defer out.mu.Unlock()
	want := "✓ Waiting for the cluster\n✗ Waiting for shop  counting\n    - web    0 of 1 running\n    ✓ db     1 of 1 running\n    ✗ api    0 of 2 running\n    - jobs\n    ✓ cache\n"
	if got := screenOf(out.b.String()); got != want {
		t.Errorf("the terminal shows:\n%s\nwant:\n%s", got, want)
	}
}

func TestDeployRollingBackMarksFailedStepAndShowsRollbackOutcomeOnTerminal(t *testing.T) {
	t.Parallel()
	deployLabel := func(step orchestrator.Step) string {
		switch step {
		case orchestrator.WaitingForCluster:
			return "Waiting for the cluster to be ready for apps"
		case orchestrator.Applying:
			return "Applying shop"
		case orchestrator.RollingBack:
			return "Rolling back shop"
		}
		return "Waiting for shop to be ready"
	}

	for name, tc := range map[string]struct {
		events []orchestrator.Progress
		err    error
		want   string
	}{
		"happy path unchanged": {
			events: []orchestrator.Progress{
				{Step: orchestrator.Applying},
				{Step: orchestrator.WaitingForReady},
				{Step: orchestrator.WaitingForReady, Item: "web", State: "0 of 1 running: starting"},
				{Step: orchestrator.WaitingForReady, Item: "web", State: "1 of 1 running", Outcome: orchestrator.Done},
			},
			want: "✓ Applying shop\n✓ Waiting for shop to be ready\n",
		},
		"wait failure with clean rollback": {
			events: []orchestrator.Progress{
				{Step: orchestrator.Applying},
				{Step: orchestrator.WaitingForReady},
				{Step: orchestrator.WaitingForReady, Item: "web", State: "1 of 1 running", Outcome: orchestrator.Done},
				{Step: orchestrator.WaitingForReady, Item: "worker", State: "0 of 1 running: can't pull the image", Outcome: orchestrator.Failed},
				{Step: orchestrator.RollingBack},
				{Step: orchestrator.RollingBack, Outcome: orchestrator.Done},
			},
			err:  errors.New("shop isn't ready"),
			want: "✓ Applying shop\n✗ Waiting for shop to be ready\n    ✓ web     1 of 1 running\n    ✗ worker  0 of 1 running: can't pull the image\n✓ Rolling back shop\n",
		},
		"wait failure with failed rollback": {
			events: []orchestrator.Progress{
				{Step: orchestrator.Applying},
				{Step: orchestrator.WaitingForReady},
				{Step: orchestrator.WaitingForReady, Item: "web", State: "0 of 1 running: exited with code 1, restarted 2 times", Outcome: orchestrator.Failed},
				{Step: orchestrator.RollingBack},
				{Step: orchestrator.RollingBack, Outcome: orchestrator.Failed},
			},
			err:  errors.New("shop isn't ready; rolling back failed"),
			want: "✓ Applying shop\n✗ Waiting for shop to be ready\n    ✗ web  0 of 1 running: exited with code 1, restarted 2 times\n✗ Rolling back shop\n",
		},
		"apply failure with clean rollback": {
			events: []orchestrator.Progress{
				{Step: orchestrator.Applying},
				{Step: orchestrator.RollingBack},
				{Step: orchestrator.RollingBack, Outcome: orchestrator.Done},
			},
			err:  errors.New("applying shop's objects failed"),
			want: "✗ Applying shop\n✓ Rolling back shop\n",
		},
		"first deploy failure without rollback": {
			events: []orchestrator.Progress{
				{Step: orchestrator.Applying},
				{Step: orchestrator.WaitingForReady},
				{Step: orchestrator.WaitingForReady, Item: "web", State: "0 of 1 running: can't pull the image", Outcome: orchestrator.Failed},
			},
			err:  errors.New("shop isn't ready"),
			want: "✓ Applying shop\n✗ Waiting for shop to be ready\n    ✗ web  0 of 1 running: can't pull the image\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var out lockedBuffer
			r := tui.New(&out, tui.Options{Terminal: true})
			tell, end := telling(r, deployLabel)
			for _, ev := range tc.events {
				tell(ev)
			}
			end(tc.err)
			r.Close()
			out.mu.Lock()
			got := screenOf(out.b.String())
			out.mu.Unlock()
			if got != tc.want {
				t.Errorf("terminal shows:\n%s\nwant:\n%s", got, tc.want)
			}
		})
	}

	t.Run("telling ignores step outcomes before a step starts and handles concurrent progress", func(t *testing.T) {
		t.Parallel()
		var out lockedBuffer
		r := tui.New(&out, tui.Options{})
		tell, end := telling(r, deployLabel)
		tell(orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Done})
		tell(orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Failed})
		tell(orchestrator.Progress{Step: orchestrator.Applying})
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: "web", State: "0 of 1 running"})
			})
		}
		wg.Wait()
		tell(orchestrator.Progress{Step: orchestrator.RollingBack})
		tell(orchestrator.Progress{Step: orchestrator.RollingBack, State: "deployment web: 0 of 1 replicas are updated and available"})
		tell(orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Done})
		end(errors.New("failed"))
		r.Close()
	})
}

func TestDeployRollbackAndSecondInterruptOnRealTerminal(t *testing.T) {
	const hidden, shown = "\x1b[?25l", "\x1b[?25h"
	ref := model.AppRef{Project: "acme", Environment: "main", Name: "shop"}

	for name, failRb := range map[string]error{
		"clean rollback":  nil,
		"failed rollback": errors.New("rollback failed"),
	} {
		t.Run(name, func(t *testing.T) {
			cluster, home := deployingProd(t)
			appIn(t, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    port: 8080\n")
			if err := New(fakeEnvFor(cluster, home, &bytes.Buffer{})).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
				t.Fatalf("v1 deploy: %v", err)
			}
			if err := os.WriteFile("app.yaml", []byte("name: shop\nproject: acme\nenvironment: main\ncontainers:\n  web:\n    image: nginx:2\n    port: 8080\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			cluster.orch.FailRollout = map[model.AppRef]error{ref: errors.New("rollout failed")}
			if failRb != nil {
				cluster.orch.FailRollback = map[model.AppRef]error{ref: failRb}
			}
			var stdout bytes.Buffer
			env := fakeEnvFor(cluster, home, &stdout)
			written := onTerminal(t, func(stderr *os.File, _ func() string) {
				env.Stderr = stderr
				_ = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
			})
			screen := screenOf(written)
			if stdout.Len() != 0 {
				t.Errorf("failed update printed stdout %q", stdout.String())
			}
			wantRb := "✓ Rolling back shop"
			if failRb != nil {
				wantRb = "✗ Rolling back shop"
			}
			if !strings.Contains(screen, "✗ Waiting for shop to be ready") || !strings.Contains(screen, wantRb) {
				t.Errorf("terminal shows:\n%s\nwant failed wait and %q", screen, wantRb)
			}
			if strings.LastIndex(written, shown) < strings.LastIndex(written, hidden) {
				t.Error("the cursor is left hidden")
			}
		})
	}

	t.Run("second interrupt during rollback exits immediately and restores cursor", func(t *testing.T) {
		cluster, home := deployingProd(t)
		appIn(t, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    port: 8080\n")
		if err := New(fakeEnvFor(cluster, home, &bytes.Buffer{})).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
			t.Fatalf("v1 deploy: %v", err)
		}
		if err := os.WriteFile("app.yaml", []byte("name: shop\nproject: acme\nenvironment: main\ncontainers:\n  web:\n    image: nginx:2\n    port: 8080\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		inWait := make(chan struct{})
		inRollback := make(chan struct{})
		releaseRollback := make(chan struct{})

		env := fakeEnvFor(cluster, home, &bytes.Buffer{})
		env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
			return hangingRollback{
				Orchestrator: cluster.orchestrator(h),
				inWait:       inWait,
				inRollback:   inRollback,
				release:      releaseRollback,
			}
		}

		exited := make(chan int, 1)
		var captured string
		onTerminal(t, func(stderr *os.File, so func() string) {
			env.Stderr = stderr
			env.Exit = func(code int) { exited <- code }
			done := make(chan struct{})
			go func() {
				defer close(done)
				_ = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"})
			}()
			<-inWait
			_ = syscall.Kill(os.Getpid(), syscall.SIGINT)
			<-inRollback
			_ = syscall.Kill(os.Getpid(), syscall.SIGINT)
			select {
			case code := <-exited:
				if code != 130 {
					t.Errorf("second interrupt exit code = %d, want 130", code)
				}
				time.Sleep(200 * time.Millisecond)
				captured = so()
			case <-time.After(10 * time.Second):
				t.Error("second interrupt did not exit immediately")
			}
			close(releaseRollback)
			<-done
		})
		screen := screenOf(captured)
		if !strings.Contains(screen, "✗ ") {
			t.Errorf("terminal shows:\n%s\nwant interrupted step", screen)
		}
		if strings.LastIndex(captured, shown) < strings.LastIndex(captured, hidden) {
			t.Error("the cursor is left hidden after second interrupt")
		}
	})
}

type hangingRollback struct {
	orchestrator.Orchestrator
	inWait     chan struct{}
	inRollback chan struct{}
	release    chan struct{}
}

func (h hangingRollback) Deploy(ctx context.Context, _ model.App, tell func(orchestrator.Progress)) error {
	tell(orchestrator.Progress{Step: orchestrator.Applying})
	tell(orchestrator.Progress{Step: orchestrator.WaitingForReady})
	tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: "web", State: "0 of 1 running: starting"})
	close(h.inWait)
	<-ctx.Done()
	tell(orchestrator.Progress{Step: orchestrator.WaitingForReady, Item: "web", State: "0 of 1 running: starting", Outcome: orchestrator.Failed})
	tell(orchestrator.Progress{Step: orchestrator.RollingBack})
	close(h.inRollback)
	<-h.release
	return context.Cause(ctx)
}

func TestItemsToldOnAStepFromManyGoroutinesAreEachOneItem(t *testing.T) {
	t.Parallel()
	var out lockedBuffer
	r := tui.New(&out, tui.Options{})
	step := r.Step("Removing web from prod")
	on := tellingOn(step)
	var wg sync.WaitGroup
	for g := range 64 {
		wg.Go(func() {
			for i := range 500 {
				on(orchestrator.Progress{Step: orchestrator.Removing, Item: fmt.Sprintf("item-%d", (g+i)%20), State: "1 replica stopping"})
			}
		})
	}
	wg.Wait()
	step.Done()
	r.Close()
	out.mu.Lock()
	defer out.mu.Unlock()
	if n := strings.Count(out.b.String(), "1 replica stopping"); n != 20 {
		t.Errorf("the pipe got %d lines of items, want one for each of the 20:\n%s", n, out.b.String())
	}
}

func megabytes(t *testing.T, sized bool) string {
	t.Helper()
	return releaseOf(t, bytes.Repeat([]byte("no image "), 2<<20/9+1)[:2<<20], sized, false)
}

func releaseOf(t *testing.T, content []byte, sized, stalls bool) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/sha256sums.txt") {
			fmt.Fprintf(w, "%x  server-linux-amd64.tar\n", sha256.Sum256(content))
			return
		}
		if sized {
			w.Header().Set("Content-Length", strconv.Itoa(len(content)))
		} else {
			w.(http.Flusher).Flush()
		}
		if stalls {
			w.Write(content[:1<<20])
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		w.Write(content)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

func TestAddingANodeOnATerminalEndsEveryStepAndGivesTheCursorBackOnEveryWayOut(t *testing.T) {
	t.Parallel()
	const hidden, shown = "\x1b[?25l", "\x1b[?25h"
	const (
		firstPlan = "✓ Connecting to root@h1 for prod\n" +
			"Plan for cluster prod:\n" +
			"  Nodes:\n" +
			"    + node1 (control plane)  root@h1\n" +
			"      Host: amd64, 1974 MiB RAM, 10.0.0.2 (ens10), public 192.0.2.10\n" +
			"      Host key: SHA256:<host>\n" +
			"      Engine: k3s v1.37.2+k3s1 (install control plane)\n"
		secondPlan = "✓ Connecting to root@h2 for prod\n" +
			"Plan for cluster prod:\n" +
			"  Nodes:\n" +
			"    + node2 (node)  root@h2\n" +
			"      Host: amd64, 1974 MiB RAM, 10.0.0.3 (ens10), public 192.0.2.10\n" +
			"      Host key: SHA256:<host>\n" +
			"      Engine: k3s v1.37.2+k3s1 (join node1)\n"
		firstHead = "✓ Checking prod\nAdding node1 to prod (control plane, amd64, 1974 MiB, 10.0.0.2)\n"
		first     = firstPlan + "✓ Downloading the console\n" + firstHead
		second    = secondPlan + "✓ Checking prod\nAdding node2 to prod (node, amd64, 1974 MiB, 10.0.0.3)\n"
		cluster   = "✓ Installing k3s and zot\n✓ Waiting for node1 to be Ready\n"
	)
	for name, c := range map[string]struct {
		joins      bool
		arrange    func(t *testing.T, c *fakeCluster)
		interrupts string
		then       func(c *fakeCluster)
		want       string
	}{
		"a control plane": {
			want: first + cluster + "✓ Pushing the console\n✓ Waiting for the console to be ready\n",
		},
		"a node that joins": {
			joins: true,
			want:  second + "✓ Installing k3s\n✓ Waiting for node2 to be Ready\n",
		},
		"a host that can't be reached": {
			arrange: func(_ *testing.T, c *fakeCluster) { c.hosts["root@h1"].unreachable = true },
			want:    "✗ Connecting to root@h1 for prod\n",
		},
		"a host that can't be a node": {
			arrange: func(_ *testing.T, c *fakeCluster) { c.hosts["root@h1"].k3s = true },
			want:    "✗ Connecting to root@h1 for prod\n",
		},
		"a lock another operation holds": {
			joins:   true,
			arrange: func(_ *testing.T, c *fakeCluster) { c.locked = true },
			want:    secondPlan + "✗ Checking prod\n",
		},
		"a console that can't be downloaded": {
			arrange: func(_ *testing.T, c *fakeCluster) { c.release += "/nothing" },
			want:    firstPlan + "✗ Downloading the console\n",
		},
		"a console of 2 MB whose download says its size, and which is no image": {
			arrange: func(t *testing.T, c *fakeCluster) { c.release = megabytes(t, true) },
			want:    firstPlan + "✓ Downloading the console  2 MB\n" + firstHead + "✓ Installing k3s and zot\n✓ Waiting for node1 to be Ready\n✗ Pushing the console\n✓ Uninstalling\n",
		},
		"a console of 2 MB whose download doesn't say its size": {
			arrange: func(t *testing.T, c *fakeCluster) { c.release = megabytes(t, false) },
			want:    first + cluster + "✗ Pushing the console\n✓ Uninstalling\n",
		},
		"an install that fails": {
			joins:   true,
			arrange: func(_ *testing.T, c *fakeCluster) { c.hosts["root@h2"].failInstall = true },
			want:    second + "✗ Installing k3s  downloading\n✓ Uninstalling\n",
		},
		"a node that never joins": {
			joins:   true,
			arrange: func(_ *testing.T, c *fakeCluster) { c.hosts["root@h2"].failStart = true },
			want:    second + "✓ Installing k3s\n✗ Waiting for node2 to be Ready  not in the cluster yet\n✓ Uninstalling\n",
		},
		"a console that doesn't get ready": {
			arrange: func(_ *testing.T, c *fakeCluster) { c.consoleFails = true },
			want:    first + cluster + "✓ Pushing the console\n✗ Waiting for the console to be ready  waiting for the cluster to start it\n✓ Uninstalling\n",
		},
		"an uninstall that fails": {
			arrange: func(_ *testing.T, c *fakeCluster) {
				c.consoleFails = true
				c.orch.onUninstall = func(string) error { return errors.New("exit 1") }
			},
			want: first + cluster + "✓ Pushing the console\n✗ Waiting for the console to be ready  waiting for the cluster to start it\n✗ Uninstalling\n",
		},
		"a console of 2 MB": {
			arrange: func(t *testing.T, c *fakeCluster) {
				archive, _ := imageArchiveOf(t, 2<<20)
				c.release = releaseOf(t, archive, true, false)
			},
			want: firstPlan + "✓ Downloading the console  2 MB\n" + firstHead + "✓ Installing k3s and zot\n✓ Waiting for node1 to be Ready\n✓ Pushing the console  2 MB\n✓ Waiting for the console to be ready\n",
		},
		"an interrupt while the console downloads": {
			arrange: func(t *testing.T, c *fakeCluster) {
				c.release = releaseOf(t, bytes.Repeat([]byte("no image "), 2<<20/9+1)[:2<<20], true, true)
			},
			interrupts: "1/2 MB",
			want:       firstPlan + "✗ Downloading the console  [##########----------] 1/2 MB\n",
		},
		"a registry whose install outlasts the node's": {
			arrange:    func(_ *testing.T, c *fakeCluster) { c.zotHolds = make(chan struct{}) },
			interrupts: "Installing zot",
			then:       func(c *fakeCluster) { close(c.zotHolds) },
			want:       first + cluster + "✓ Installing zot\n✓ Pushing the console\n✓ Waiting for the console to be ready\n",
		},
		"a registry whose install outlasts the node's and fails": {
			arrange: func(_ *testing.T, c *fakeCluster) {
				c.zotHolds, c.zotFails = make(chan struct{}), true
			},
			interrupts: "Installing zot",
			then:       func(c *fakeCluster) { close(c.zotHolds) },
			want:       first + cluster + "✗ Installing zot\n✓ Uninstalling\n",
		},
		"a registry whose install fails within a second of the node being Ready": {
			arrange: func(_ *testing.T, c *fakeCluster) {
				c.zotHolds, c.zotFails = make(chan struct{}), true
			},
			interrupts: "Waiting for node1 to be Ready",
			then:       func(c *fakeCluster) { close(c.zotHolds) },
			want:       first + cluster + "✗ Installing zot\n✓ Uninstalling\n",
		},
		"an interrupt while the registry is installed": {
			arrange:    func(_ *testing.T, c *fakeCluster) { c.zotHolds = make(chan struct{}) },
			interrupts: "Installing zot",
			want:       first + cluster + "✗ Installing zot\n✓ Uninstalling\n",
		},
		"a control plane that never joins while its registry is installed": {
			arrange: func(_ *testing.T, c *fakeCluster) {
				c.zotHolds, c.hosts["root@h1"].failStart = make(chan struct{}), true
			},
			want: first + "✓ Installing k3s and zot\n✗ Waiting for node1 to be Ready  not in the cluster yet\n✓ Uninstalling\n",
		},
		"a console that is ready and whose image can't be marked": {
			arrange: func(_ *testing.T, c *fakeCluster) {
				c.orch.onRunConsole = func() {
					c.mu.Lock()
					c.registry = "127.0.0.1:1"
					c.mu.Unlock()
				}
			},
			want: first + cluster + "✓ Pushing the console\n✓ Waiting for the console to be ready\n✓ Uninstalling\n",
		},
		"an uninstall of the command's own that fails": {
			arrange: func(_ *testing.T, c *fakeCluster) { c.consoleFails, c.ownUninstallFails = true, true },
			want:    first + cluster + "✓ Pushing the console\n✗ Waiting for the console to be ready  waiting for the cluster to start it\n✗ Uninstalling\n",
		},
		"an interrupt while k3s installs": {
			joins:      true,
			arrange:    func(_ *testing.T, c *fakeCluster) { c.orch.lingers = true },
			interrupts: "downloading",
			want:       second + "✗ Installing k3s  downloading\n✓ Uninstalling\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			cluster, home := fakeProd(t)
			target := "root@h1"
			if c.joins {
				mustRun(t, cluster, home, "cluster", "node-add", "root@h1")
				target = "root@h2"
			}
			if c.arrange != nil {
				c.arrange(t, cluster)
			}
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			env := fakeEnvFor(cluster, home, &bytes.Buffer{})
			written := onTerminal(t, func(stderr *os.File, so func() string) {
				env.Stderr = stderr
				done := make(chan struct{})
				go func() {
					defer close(done)
					New(env).Run(ctx, []string{"mooctl", "-c", "prod", "cluster", "node-add", "-y", target})
				}()
				if c.interrupts != "" {
					for deadline := time.Now().Add(30 * time.Second); !strings.Contains(so(), c.interrupts); {
						if time.Now().After(deadline) {
							t.Errorf("the terminal never showed %q", c.interrupts)
							break
						}
						time.Sleep(10 * time.Millisecond)
					}
					if c.then != nil {
						c.then(cluster)
					} else {
						interrupt(errors.New("interrupted"))
					}
				}
				select {
				case <-done:
				case <-time.After(30 * time.Second):
					t.Error("node-add didn't end")
				}
			})
			got := screenOf(written)
			for _, h := range cluster.hosts {
				if h.key != nil {
					got = strings.ReplaceAll(got, ssh.FingerprintSHA256(h.key), "SHA256:<host>")
				}
			}
			if got != c.want {
				t.Errorf("the terminal shows:\n%s\nwant:\n%s", got, c.want)
			}
			back := strings.LastIndex(written, shown)
			if back < strings.LastIndex(written, hidden) {
				t.Error("the cursor is left hidden")
			} else if rest := written[back+len(shown):]; strings.Contains(rest, "\x1b") {
				t.Errorf("after the cursor was shown again node-add wrote %q", rest)
			}
		})
	}
}

func TestAddingANodeOnATerminalPrintsItsResultAndItsWarningOnceItsLastStepHasEnded(t *testing.T) {
	t.Parallel()
	cluster, home := fakeProd(t)
	cluster.hosts["root@h2"].arch = "aarch64"
	mustRun(t, cluster, home, "cluster", "node-add", "root@h1")
	hasApp(t, cluster)
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	written := onTerminal(t, func(tty *os.File, so func() string) {
		env.Stderr, env.Stdout = tty, tty
		New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-add", "-y", "root@h2"})
	})
	const shown = "\x1b[?25h"
	if result := strings.Index(written, "Added node2 to prod"); result < 0 || result < strings.LastIndex(written, shown) {
		t.Errorf("the result is written at %d and the cursor shown again at %d, want the result after it, in %q", result, strings.LastIndex(written, shown), written)
	}
	want := "✓ Connecting to root@h2 for prod\n" +
		"Plan for cluster prod:\n" +
		"  Nodes:\n" +
		"    + node2 (node)  root@h2\n" +
		"      Host: arm64, 1974 MiB RAM, 10.0.0.3 (ens10), public 192.0.2.10\n" +
		"      Host key: " + ssh.FingerprintSHA256(cluster.hosts["root@h2"].key) + "\n" +
		"      Engine: k3s v1.37.2+k3s1 (join node1)\n" +
		"✓ Checking prod\nAdding node2 to prod (node, arm64, 1974 MiB, 10.0.0.3)\n✓ Installing k3s\n✓ Waiting for node2 to be Ready\nAdded node2 to prod\n" +
		"Warning: node2 is the cluster's first arm64 node; deploy its built apps again to\n run them there.\n"
	if screenOf(written) != want {
		t.Errorf("the terminal shows:\n%s\nwant:\n%s", screenOf(written), want)
	}
}

func TestAddingAControlPlaneToAClusterWithADomainOnATerminalAddsTheConsolesRouteAsAStep(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		fail error
		want string
	}{
		"a route that is added":       {want: "✓ Waiting for the console to be ready\n✓ Adding the console's route at console.c1.example.com\n"},
		"a route that can't be added": {fail: errors.New("the control plane's disk is full"), want: "✓ Waiting for the console to be ready\n✗ Adding the console's route at console.c1.example.com\n✓ Uninstalling\n"},
	} {
		t.Run(name, func(t *testing.T) {
			cluster, home := prodWithANode(t)
			if _, stderr, err := domainOn(t, t.Context(), cluster, home, "c1.example.com"); err != nil {
				t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
			}
			mustRun(t, cluster, home, "cluster", "node-remove", "node1", "--yes")
			if c.fail != nil {
				cluster.orch.Fail("ServeConsoleAt", c.fail)
			}
			env := fakeEnvFor(cluster, home, &bytes.Buffer{})
			written := onTerminal(t, func(stderr *os.File, so func() string) {
				env.Stderr = stderr
				New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-add", "-y", "root@h1"})
			})
			if got := screenOf(written); !strings.HasSuffix(got, c.want) {
				t.Errorf("the terminal shows:\n%s\nwant it to end with:\n%s", got, c.want)
			}
			const hidden, shown = "\x1b[?25l", "\x1b[?25h"
			if strings.LastIndex(written, shown) < strings.LastIndex(written, hidden) {
				t.Error("the cursor is left hidden")
			}
		})
	}
}

func TestASecondInterruptOfANodeAddGivesTheCursorBackBeforeMooctlExits(t *testing.T) {
	cluster, home := fakeProd(t)
	cluster.consoleFails = true
	waiting, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	cluster.orch.onUninstall = func(string) error {
		once.Do(func() { close(waiting) })
		<-release
		return nil
	}
	exited := make(chan struct{}, 1)
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	var shown string
	onTerminal(t, func(stderr *os.File, so func() string) {
		env.Stderr = stderr
		env.Exit = func(int) { exited <- struct{}{} }
		done := make(chan struct{})
		go func() {
			defer close(done)
			New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-add", "-y", "root@h1"})
		}()
		<-waiting
		for range 2 {
			syscall.Kill(os.Getpid(), syscall.SIGINT)
			time.Sleep(200 * time.Millisecond)
		}
		select {
		case <-exited:
			time.Sleep(200 * time.Millisecond)
			shown = so()
		case <-time.After(10 * time.Second):
			t.Error("the second interrupt didn't end mooctl")
		}
		close(release)
		<-done
	})
	const hidden, back = "\x1b[?25l", "\x1b[?25h"
	if strings.LastIndex(shown, back) < strings.LastIndex(shown, hidden) {
		t.Error("the cursor is hidden as mooctl exits")
	}
	if want := "✗ Waiting for the console to be ready  waiting for the cluster to start it\n✗ Uninstalling\n"; !strings.HasSuffix(screenOf(shown), want) {
		t.Errorf("as mooctl exits the terminal shows:\n%s\nwant it to end with:\n%s", screenOf(shown), want)
	}
}

type tellsFromMany struct {
	orchestrator.Orchestrator
}

func (tellsFromMany) AddNode(_ context.Context, _ orchestrator.Host, _ model.Node, tell func(orchestrator.Progress)) error {
	tell(orchestrator.Progress{Step: orchestrator.Installing})
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			tell(orchestrator.Progress{Step: orchestrator.Installing, State: strings.Repeat("x", i+1)})
		})
	}
	wg.Go(func() { tell(orchestrator.Progress{Step: orchestrator.WaitingForNode}) })
	wg.Wait()
	return nil
}

func TestWhatAnOrchestratorTellsOfAnAddFromManyGoroutinesIsReportedOneAtATime(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	var out lockedBuffer
	env := fakeEnvFor(c, home, new(bytes.Buffer))
	env.Stderr = &out
	env.Orchestrator = func(orchestrator.Host) orchestrator.Orchestrator {
		return tellsFromMany{c.orch}
	}
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-add", "-y", "root@h2"}); err != nil {
		t.Fatalf("node-add: %v", err)
	}
	said := out.String()
	if !strings.Contains(said, "Installing k3s...\n") || strings.Count(said, "Waiting for node2 to be Ready...\n") != 1 {
		t.Errorf("node-add reported:\n%s\nwant the step that installs first and the wait for the node once", said)
	}
}

func cursorBack(t *testing.T, written string) {
	t.Helper()
	const hidden, shown = "\x1b[?25l", "\x1b[?25h"
	back := strings.LastIndex(written, shown)
	if back < strings.LastIndex(written, hidden) {
		t.Error("the cursor is left hidden")
	} else if rest := written[back+len(shown):]; strings.Contains(rest, "\x1b") && !strings.Contains(rest, "Warning:") {
		t.Errorf("after the cursor was shown again the command wrote %q", rest)
	}
}

func ends(t *testing.T, ctx context.Context, env Env, args ...string) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		New(env).Run(ctx, append([]string{"mooctl"}, args...))
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Errorf("mooctl %s didn't end", strings.Join(args, " "))
	}
}

func TestRemovingANodeOnATerminalEndsEveryStepAndGivesTheCursorBackOnEveryWayOut(t *testing.T) {
	t.Parallel()
	const (
		nodePlan = "Removing node2 from prod\n✓ Connecting to prod\n" +
			"Plan for cluster prod:\n" +
			"  Nodes:\n" +
			"    - node2 (node)  root@h2\n" +
			"      drain node and uninstall k3s from root@h2\n" +
			"      remove node2 from cluster and cluster directory\n"
		node            = nodePlan + "✓ Checking prod\n"
		nodeUnreachable = "Removing node2 from prod\n✓ Connecting to prod\n" +
			"Plan for cluster prod:\n" +
			"  Nodes:\n" +
			"    - node2 (node)  root@h2\n" +
			"      root@h2 is unreachable; --unreachable leaves k3s on the host\n" +
			"      remove node2 from cluster and cluster directory\n" +
			"✓ Checking prod\n"
		withoutCPReachable = "Removing node2 from prod\n✓ Connecting to prod\n" +
			"Plan for cluster prod:\n" +
			"  Nodes:\n" +
			"    - node2 (node)  root@h2\n" +
			"      uninstall k3s from root@h2 (control plane unreachable)\n" +
			"      remove node2 from cluster directory\n" +
			"✓ Checking prod\n"
		withoutCPUnreachable = "Removing node2 from prod\n✓ Connecting to prod\n" +
			"Plan for cluster prod:\n" +
			"  Nodes:\n" +
			"    - node2 (node)  root@h2\n" +
			"      root@h2 is unreachable; --unreachable leaves k3s on the host\n" +
			"      remove node2 from cluster directory\n" +
			"✓ Checking prod\n"
		refused      = "Removing node2 from prod\n✗ Connecting to prod\n"
		controlPlane = "Removing node1 from prod\n✓ Connecting to prod\n" +
			"Plan for cluster prod:\n" +
			"  Nodes:\n" +
			"    - node1 (control plane)  root@h1\n" +
			"      uninstall k3s and registry from root@h1\n" +
			"      remove node1 from cluster directory\n" +
			"  Warnings:\n" +
			"    - node1 is prod's last node; removing it deletes k3s and everything running\non the cluster.\n" +
			"✓ Checking prod\n"
	)
	for name, c := range map[string]struct {
		alone   bool
		arrange func(c *fakeCluster, interrupt context.CancelCauseFunc)
		connect string
		args    []string
		want    string
	}{
		"a node": {
			want: node + "✓ Draining node2\n✓ Uninstalling\n✓ Removing node2 from the cluster\n",
		},
		"a node that can't be reached": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.hosts["root@h2"].unreachable = true },
			want:    refused,
		},
		"a node that can't be reached, with --unreachable": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.hosts["root@h2"].unreachable = true },
			args:    []string{"--unreachable", "-y", "node2"},
			want: nodeUnreachable + "✓ Removing node2 from the cluster\n" +
				"Warning: node2 can't be reached; if k3s still runs there, it registers again: ru\nn k3s-agent-uninstall.sh on it.\n",
		},
		"a control plane that can't be reached": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.hosts["root@h1"].unreachable = true },
			want:    refused,
		},
		"without the control plane": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.hosts["root@h1"].unreachable = true },
			args:    []string{"--unreachable", "-y", "node2"},
			want:    withoutCPReachable + "✓ Uninstalling\n",
		},
		"without the control plane, a node that can't be reached": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.hosts["root@h1"].unreachable, c.hosts["root@h2"].unreachable = true, true
			},
			args: []string{"--unreachable", "-y", "node2"},
			want: withoutCPUnreachable + "Warning: node2 can't be reached; if k3s still runs there, uninstall it there.\n",
		},
		"without the control plane, an uninstall that fails": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.hosts["root@h1"].unreachable = true
				c.orch.onUninstall = func(string) error { return errors.New("exit 1") }
			},
			args: []string{"--unreachable", "-y", "node2"},
			want: withoutCPReachable + "✗ Uninstalling\n",
		},
		"without the control plane, the control plane before the node": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.hosts["root@h1"].unreachable = true },
			args:    []string{"--unreachable", "--yes", "node1"},
			want:    "Removing node1 from prod\n✗ Connecting to prod\n",
		},
		"a lock another operation holds": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.locked = true },
			want:    nodePlan + "✗ Checking prod\n",
		},
		"an interrupt while it connects to the node, with --unreachable": {
			connect: "root@h2",
			args:    []string{"--unreachable", "-y", "node2"},
			want:    refused,
		},
		"an interrupt while it connects to the node, without the control plane": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.hosts["root@h1"].unreachable = true },
			connect: "root@h2",
			args:    []string{"--unreachable", "-y", "node2"},
			want:    refused,
		},
		"a node the cluster doesn't have": {
			args: []string{"-y", "absent"},
			want: "Removing absent from prod\n✗ Connecting to prod\n",
		},
		"the control plane before the node": {
			args: []string{"--yes", "node1"},
			want: "Removing node1 from prod\n✗ Connecting to prod\n",
		},
		"the control plane": {
			alone: true,
			args:  []string{"--yes", "node1"},
			want:  controlPlane + "✓ Uninstalling\n",
		},
		"a control plane whose uninstall fails": {
			alone: true,
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.onUninstall = func(string) error { return errors.New("exit 1") }
			},
			args: []string{"--yes", "node1"},
			want: controlPlane + "✗ Uninstalling\n",
		},
		"an interrupt while the control plane is uninstalled": {
			alone: true,
			arrange: func(c *fakeCluster, interrupt context.CancelCauseFunc) {
				c.orch.onUninstall = func(string) error {
					interrupt(errors.New("interrupted"))
					return context.Canceled
				}
			},
			args: []string{"--yes", "node1"},
			want: controlPlane + "✗ Uninstalling\n",
		},
		"a node that holds volumes": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.orch.Volumes["node2"] = []string{"pvc-1"} },
			want:    node,
		},
		"a drain that fails": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.failRemovalAt = map[orchestrator.Step]error{orchestrator.Draining: errors.New("draining node2: these pods are still there: web/web-1")}
			},
			want: node + "✗ Draining node2\n",
		},
		"an interrupt while the containers move": {
			arrange: func(c *fakeCluster, interrupt context.CancelCauseFunc) {
				c.orch.onItem = func() { interrupt(errors.New("interrupted")) }
			},
			want: node + "✗ Draining node2\n    ✗ web-web  1 replica stopping\n",
		},
		"a lock lost while the containers move": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.onItem = func() {
					c.lock.Close()
					time.Sleep(100 * time.Millisecond)
				}
			},
			want: node + "✗ Draining node2\n    ✗ web-web  1 replica stopping\n",
		},
		"an uninstall that fails": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.onUninstall = func(string) error { return errors.New("exit 1") }
			},
			want: node + "✓ Draining node2\n✗ Uninstalling\n",
		},
		"a node that stays in the cluster": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.failRemovalAt = map[orchestrator.Step]error{orchestrator.Deleting: errors.New("deleting node node2: it is still there after 1m0s")}
			},
			want: node + "✓ Draining node2\n✓ Uninstalling\n✗ Removing node2 from the cluster\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			cluster, home := fakeProd(t)
			mustRun(t, cluster, home, "cluster", "node-add", "root@h1")
			if !c.alone {
				mustRun(t, cluster, home, "cluster", "node-add", "root@h2")
			}
			hasApp(t, cluster)
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			if c.arrange != nil {
				c.arrange(cluster, interrupt)
			}
			if c.args == nil {
				c.args = []string{"-y", "node2"}
			}
			env := fakeEnvFor(cluster, home, &bytes.Buffer{})
			if c.connect != "" {
				env.Connect = cutAt(cluster, c.connect, func() { interrupt(errors.New("interrupted")) })
			}
			written := onTerminal(t, func(stderr *os.File, so func() string) {
				env.Stderr = stderr
				ends(t, ctx, env, append([]string{"-c", "prod", "cluster", "node-remove"}, c.args...)...)
			})
			got := screenOf(written)
			for _, h := range cluster.hosts {
				if h.key != nil {
					got = strings.ReplaceAll(got, ssh.FingerprintSHA256(h.key), "SHA256:<host>")
				}
			}
			if got != c.want {
				t.Errorf("the terminal shows:\n%s\nwant:\n%s", got, c.want)
			}
			cursorBack(t, written)
		})
	}
}

func TestRemovingANodeOnATerminalPrintsItsWarningAndItsResultOnceItsLastStepHasEnded(t *testing.T) {
	t.Parallel()
	cluster, home := fakeProd(t)
	mustRun(t, cluster, home, "cluster", "node-add", "root@h1")
	cluster.nodes["stray"] = fakeClusterNode{ip: "10.0.0.9", arch: "amd64"}
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	written := onTerminal(t, func(tty *os.File, so func() string) {
		env.Stderr, env.Stdout = tty, tty
		New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-remove", "-y", "stray"})
	})
	const shown = "\x1b[?25h"
	if result := strings.Index(written, "Removed stray from prod"); result < 0 || result < strings.LastIndex(written, shown) {
		t.Errorf("the result is written at %d and the cursor shown again at %d, want the result after it, in %q", result, strings.LastIndex(written, shown), written)
	}
	want := "Removing stray from prod\n✓ Connecting to prod\n" +
		"Plan for cluster prod:\n" +
		"  Nodes:\n" +
		"    - stray (node)  unknown (not in cluster directory)\n" +
		"      drain node; host is not in cluster directory, k3s may remain on the host\n" +
		"      remove stray from cluster\n" +
		"✓ Checking prod\n✓ Draining stray\n✓ Removing stray from the cluster\n" +
		"Warning: if k3s still runs on stray's host, it registers again: run k3s-agent-un\ninstall.sh there.\nRemoved stray from prod\n"
	if screenOf(written) != want {
		t.Errorf("the terminal shows:\n%s\nwant:\n%s", screenOf(written), want)
	}
}

func TestASecondInterruptOfANodeRemovalGivesTheCursorBackBeforeMooctlExits(t *testing.T) {
	cluster, home := fakeProd(t)
	mustRun(t, cluster, home, "cluster", "node-add", "root@h1")
	mustRun(t, cluster, home, "cluster", "node-add", "root@h2")
	hasApp(t, cluster)
	waiting, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	cluster.orch.onItem = func() {
		once.Do(func() {
			close(waiting)
			<-release
		})
	}
	exited := make(chan struct{}, 1)
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	var shown string
	onTerminal(t, func(stderr *os.File, so func() string) {
		env.Stderr = stderr
		env.Exit = func(int) { exited <- struct{}{} }
		done := make(chan struct{})
		go func() {
			defer close(done)
			New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-remove", "-y", "node2"})
		}()
		<-waiting
		for range 2 {
			syscall.Kill(os.Getpid(), syscall.SIGINT)
			time.Sleep(200 * time.Millisecond)
		}
		select {
		case <-exited:
			time.Sleep(200 * time.Millisecond)
			shown = so()
		case <-time.After(10 * time.Second):
			t.Error("the second interrupt didn't end mooctl")
		}
		close(release)
		<-done
	})
	const hidden, back = "\x1b[?25l", "\x1b[?25h"
	if strings.LastIndex(shown, back) < strings.LastIndex(shown, hidden) {
		t.Error("the cursor is hidden as mooctl exits")
	}
	want := "Removing node2 from prod\n✓ Connecting to prod\n" +
		"Plan for cluster prod:\n" +
		"  Nodes:\n" +
		"    - node2 (node)  root@h2\n" +
		"      drain node and uninstall k3s from root@h2\n" +
		"      remove node2 from cluster and cluster directory\n" +
		"✓ Checking prod\n✗ Draining node2\n    - web-web  1 replica stopping\n"
	if screenOf(shown) != want {
		t.Errorf("as mooctl exits the terminal shows:\n%s\nwant:\n%s", screenOf(shown), want)
	}
}

type echoing struct {
	tty   *os.File
	line  string
	asked func()
}

func (e *echoing) Write(p []byte) (int, error) { return e.tty.Write(p) }

func (e *echoing) ReadLine() (string, error) {
	if e.asked != nil {
		e.asked()
	}
	fmt.Fprintln(e.tty, e.line)
	return e.line, nil
}

func (e *echoing) ReadPassword() ([]byte, error) { return nil, io.EOF }

func (e *echoing) Close() error { return nil }

func TestRemovingAClusterOnATerminalConnectsToEachNodeBeforeItAsksAndEndsEveryStepOnEveryWayOut(t *testing.T) {
	t.Parallel()
	const (
		connected = "✓ Connecting to prod\nRemoving cluster prod:\n"
		asks      = "This can't be undone. Type the cluster's name to remove it: "
	)
	for name, c := range map[string]struct {
		arrange      func(c *fakeCluster, interrupt context.CancelCauseFunc)
		connect      func(c *fakeCluster, interrupt context.CancelCauseFunc) func(ctx context.Context, target string, key ssh.PublicKey) (remote, ssh.PublicKey, error)
		args         []string
		types        string
		starts, ends string
		asked        bool
	}{
		"a cluster that is removed": {
			types: "prod", asked: true, starts: connected,
			ends: asks + "prod\n✓ Checking prod\n✓ Uninstalling k3s from node2\n✓ Uninstalling k3s from node3\n✓ Uninstalling k3s from node1\n",
		},
		"another name typed": {
			types: "staging", asked: true, starts: connected,
			ends: asks + "staging\n",
		},
		"a node that can't be reached": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.hosts["root@h2"].unreachable = true },
			starts:  "✗ Connecting to prod\n    ✓ node1  connected\n    ✗ node2  connecting to root@h2: no route to host\n    ✓ node3  connected\n",
			ends:    "    ✓ node3  connected\n",
		},
		"a node that can't be reached, with --unreachable": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.hosts["root@h2"].unreachable = true },
			args:    []string{"--unreachable"},
			types:   "prod", asked: true, starts: connected,
			ends: asks + "prod\n✓ Checking prod\n✓ Uninstalling k3s from node3\n✓ Uninstalling k3s from node1\n" +
				"Warning: node2 (root@h2) couldn't be reached; if k3s still runs there, uninstall\n it there.\n",
		},
		"a control plane that can't be reached": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.hosts["root@h1"].unreachable = true },
			starts:  "✗ Connecting to prod\n    ✗ node1  connecting to root@h1: no route to host\n    ✓ node2  connected\n    ✓ node3  connected\n",
			ends:    "    ✓ node3  connected\n",
		},
		"a lock another operation holds": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.locked = true },
			types:   "prod", asked: true, starts: connected,
			ends:    asks + "prod\n✗ Checking prod\n",
		},
		"an interrupt while it connects to a node": {
			connect: func(c *fakeCluster, interrupt context.CancelCauseFunc) func(ctx context.Context, target string, key ssh.PublicKey) (remote, ssh.PublicKey, error) {
				return func(ctx context.Context, target string, key ssh.PublicKey) (remote, ssh.PublicKey, error) {
					if target == "root@h2" {
						interrupt(errors.New("interrupted"))
						return nil, nil, fmt.Errorf("connecting to %s: %w", target, context.Canceled)
					}
					return c.connect(ctx, target, key)
				}
			},
			args:   []string{"--unreachable"},
			starts: "✗ Connecting to prod\n    ✓ node1  connected\n    ✗ node2  interrupted\n",
			ends:   "    ✗ node2  interrupted\n",
		},
		"an uninstall that fails": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.onUninstall = func(target string) error {
					if target == "root@h3" {
						return errors.New("exit 3")
					}
					return nil
				}
			},
			types: "prod", asked: true, starts: connected,
			ends: asks + "prod\n✓ Checking prod\n✓ Uninstalling k3s from node2\n✗ Uninstalling k3s from node3\n",
		},
		"an interrupt while a node is uninstalled": {
			arrange: func(c *fakeCluster, interrupt context.CancelCauseFunc) {
				c.orch.onUninstall = func(string) error {
					interrupt(errors.New("interrupted"))
					return context.Canceled
				}
			},
			types: "prod", asked: true, starts: connected,
			ends: asks + "prod\n✓ Checking prod\n✗ Uninstalling k3s from node2\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			cluster, home := fakeProd(t)
			for _, target := range []string{"root@h1", "root@h2", "root@h3"} {
				mustRun(t, cluster, home, "cluster", "node-add", target)
			}
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			if c.arrange != nil {
				c.arrange(cluster, interrupt)
			}
			env := fakeEnvFor(cluster, home, &bytes.Buffer{})
			if c.connect != nil {
				env.Connect = c.connect(cluster, interrupt)
			}
			var asked []string
			written := onTerminal(t, func(tty *os.File, so func() string) {
				env.Stderr = tty
				env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
					e := &echoing{tty: tty, line: c.types, asked: func() {
						time.Sleep(200 * time.Millisecond)
						asked = append(asked, so())
					}}
					return e, e
				}
				ends(t, ctx, env, append([]string{"cluster", "remove", "prod"}, c.args...)...)
			})
			got := screenOf(written)
			if !strings.HasPrefix(got, c.starts) || !strings.HasSuffix(got, c.ends) {
				t.Errorf("the terminal shows:\n%s\nwant it to start with:\n%s\nand to end with:\n%s", got, c.starts, c.ends)
			}
			cursorBack(t, written)
			if (len(asked) == 1) != c.asked {
				t.Fatalf("the operator was asked %d times, want asked: %t", len(asked), c.asked)
			}
			if c.asked {
				const hidden, shown = "\x1b[?25l", "\x1b[?25h"
				if before := asked[0]; strings.LastIndex(before, shown) < strings.LastIndex(before, hidden) || !strings.HasPrefix(screenOf(before), c.starts) {
					t.Errorf("as the operator is asked the terminal shows, with the cursor hidden or the step that connects still running:\n%s", screenOf(before))
				}
			}
		})
	}
}

func TestASecondInterruptOfAClusterRemovalGivesTheCursorBackBeforeMooctlExits(t *testing.T) {
	cluster, home := fakeProd(t)
	mustRun(t, cluster, home, "cluster", "node-add", "root@h1")
	waiting, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	cluster.orch.onUninstall = func(string) error {
		once.Do(func() { close(waiting) })
		<-release
		return nil
	}
	exited := make(chan struct{}, 1)
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	var shown string
	onTerminal(t, func(tty *os.File, so func() string) {
		env.Stderr = tty
		env.Exit = func(int) { exited <- struct{}{} }
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			e := &echoing{tty: tty, line: "prod"}
			return e, e
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "prod"})
		}()
		<-waiting
		for range 2 {
			syscall.Kill(os.Getpid(), syscall.SIGINT)
			time.Sleep(200 * time.Millisecond)
		}
		select {
		case <-exited:
			time.Sleep(200 * time.Millisecond)
			shown = so()
		case <-time.After(10 * time.Second):
			t.Error("the second interrupt didn't end mooctl")
		}
		close(release)
		<-done
	})
	const hidden, back = "\x1b[?25l", "\x1b[?25h"
	if strings.LastIndex(shown, back) < strings.LastIndex(shown, hidden) {
		t.Error("the cursor is hidden as mooctl exits")
	}
	if want := "remove it: prod\n✓ Checking prod\n✗ Uninstalling k3s from node1\n"; !strings.HasSuffix(screenOf(shown), want) {
		t.Errorf("as mooctl exits the terminal shows:\n%s\nwant it to end with:\n%s", screenOf(shown), want)
	}
}

func TestRemovingAClusterOnATerminalPrintsItsResultOnceItsLastStepHasEndedAndThenItsWarning(t *testing.T) {
	t.Parallel()
	cluster, home := fakeProd(t)
	mustRun(t, cluster, home, "cluster", "node-add", "root@h1")
	mustRun(t, cluster, home, "cluster", "node-add", "root@h2")
	cluster.hosts["root@h2"].unreachable = true
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	written := onTerminal(t, func(tty *os.File, so func() string) {
		env.Stderr, env.Stdout = tty, tty
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
			e := &echoing{tty: tty, line: "prod"}
			return e, e
		}
		New(env).Run(t.Context(), []string{"mooctl", "cluster", "remove", "--unreachable", "prod"})
	})
	const shown = "\x1b[?25h"
	if result := strings.Index(written, "Removed cluster prod"); result < 0 || result < strings.LastIndex(written, shown) {
		t.Errorf("the result is written at %d and the cursor shown again at %d, want the result after it, in %q", result, strings.LastIndex(written, shown), written)
	}
	want := "remove it: prod\n✓ Checking prod\n✓ Uninstalling k3s from node1\nRemoved cluster prod\nActive cluster: none\n" +
		"Warning: node2 (root@h2) couldn't be reached; if k3s still runs there, uninstall\n it there.\n"
	if got := screenOf(written); !strings.HasSuffix(got, want) {
		t.Errorf("the terminal shows:\n%s\nwant it to end with:\n%s", got, want)
	}
}

func shows(so func() string, text string, do func()) {
	go func() {
		for range 200 {
			if strings.Contains(so(), text) {
				do()
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
}

func TestAClustersDomainOnATerminalEndsEveryStepAndGivesTheCursorBackOnEveryWayOut(t *testing.T) {
	t.Parallel()
	const (
		giving   = "Giving prod the domain c1.example.com\n"
		givePlan = "Plan for cluster prod:\n" +
			"  Domain: none -> c1.example.com\n" +
			"    Console URL: https://console.c1.example.com\n" +
			"    Resolved IP: 192.0.2.10\n" +
			"    Default hosts: routes with default_host served under *.c1.example.com\n"
		samePlan = "Plan for cluster prod:\n" +
			"  Domain: c1.example.com (unchanged)\n" +
			"    Console URL: https://console.c1.example.com\n" +
			"    Default hosts: served under *.c1.example.com\n"
		movePlan = "Plan for cluster prod:\n" +
			"  Domain: c1.example.com -> c2.example.com\n" +
			"    Console URL: https://console.c2.example.com\n" +
			"    Resolved IP: 192.0.2.10\n" +
			"    Default hosts: moved from *.c1.example.com to *.c2.example.com\n"
		removePlan = "Plan for cluster prod:\n" +
			"  Domain: c1.example.com -> none\n" +
			"    Console URL: removed (was https://console.c1.example.com)\n" +
			"    Default hosts: removed (was *.c1.example.com)\n"
		removeEmptyPlan = "Plan for cluster prod:\n" +
			"  Domain: none (unchanged)\n" +
			"    Console URL: removed\n" +
			"    Default hosts: removed\n"
		lookedUp   = giving + "✓ Looking up console.c1.example.com\n" + givePlan
		routed     = lookedUp + "✓ Connecting to prod\n✓ Adding the console's route at console.c1.example.com\n"
		unanswered = routed + "✗ Waiting for https://console.c1.example.com/console/login to answer  it answe…\n"
		moving     = "Moving prod from the domain c1.example.com to c2.example.com\n✓ Looking up console.c2.example.com\n" + movePlan + "✓ Connecting to prod\n" +
			"✓ Adding the console's route at console.c2.example.com\n"
		removing = "Removing the domain c1.example.com from prod\n" + removePlan + "✓ Connecting to prod\n"
	)
	broken := errors.New("the control plane's disk is full")
	for name, c := range map[string]struct {
		set        bool
		arrange    func(c *fakeCluster, interrupt context.CancelCauseFunc)
		unanswered func(c *fakeCluster, interrupt context.CancelCauseFunc)
		args       []string
		want       string
	}{
		"a domain": {
			want: routed + "✓ Waiting for https://console.c1.example.com/console/login to answer\n✓ Serving the default hosts under c1.example.com\n",
		},
		"a name that doesn't resolve": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { delete(c.dns, "console.c1.example.com") },
			want:    giving + "✗ Looking up console.c1.example.com\n",
		},
		"an interrupt while the name is looked up": {
			arrange: func(c *fakeCluster, interrupt context.CancelCauseFunc) {
				c.onLookup = func() { interrupt(errors.New("interrupted")) }
				c.lookupFails = &net.DNSError{Err: "operation was canceled", Name: "console.c1.example.com"}
			},
			want: giving + "✗ Looking up console.c1.example.com\n",
		},
		"a control plane that can't be reached": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.hosts["root@h1"].unreachable = true },
			want:    lookedUp + "✗ Connecting to prod\n",
		},
		"a lock another operation holds": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.locked = true },
			want:    lookedUp + "✗ Connecting to prod\n",
		},
		"a route that can't be added, nor removed": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.orch.Fail("ServeConsoleAt", broken) },
			want: lookedUp + "✓ Connecting to prod\n✗ Adding the console's route at console.c1.example.com\n" +
				"✗ Removing the console's route at console.c1.example.com\n",
		},
		"an interrupt while the console is waited for": {
			unanswered: func(_ *fakeCluster, interrupt context.CancelCauseFunc) { interrupt(errors.New("interrupted")) },
			want:       unanswered + "✓ Removing the console's route at console.c1.example.com\n",
		},
		"a lock lost while the console is waited for": {
			unanswered: func(c *fakeCluster, _ context.CancelCauseFunc) { c.dropLock() },
			want:       unanswered + "✓ Removing the console's route at console.c1.example.com\n",
		},
		"default hosts that can't be served": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.onDefaultHosts = func(domain string) {
					if domain == "" {
						c.orch.Fail("ServeDefaultHostsUnder", nil)
					} else {
						c.orch.Fail("ServeDefaultHostsUnder", broken)
					}
				}
			},
			want: routed + "✓ Waiting for https://console.c1.example.com/console/login to answer\n✗ Serving the default hosts under c1.example.com\n" +
				"✓ Removing the console's route at console.c1.example.com\n✓ Removing the default hosts\n",
		},
		"the domain that is set": {
			set:  true,
			want: giving + samePlan + "✓ Connecting to prod\n✓ Adding the console's route at console.c1.example.com\n✓ Serving the default hosts under c1.example.com\n",
		},
		"another domain": {
			set:  true,
			args: []string{"c2.example.com", "--yes"},
			want: moving + "✓ Waiting for https://console.c2.example.com/console/login to answer\n✓ Serving the default hosts under c2.example.com\n",
		},
		"another domain, interrupted while the console is waited for": {
			set:        true,
			unanswered: func(_ *fakeCluster, interrupt context.CancelCauseFunc) { interrupt(errors.New("interrupted")) },
			args:       []string{"c2.example.com", "--yes"},
			want: moving + "✗ Waiting for https://console.c2.example.com/console/login to answer  it answe…\n" +
				"✓ Moving the console's route back to console.c1.example.com\n",
		},
		"another domain, its lock lost while the console is waited for": {
			set:        true,
			unanswered: func(c *fakeCluster, _ context.CancelCauseFunc) { c.dropLock() },
			args:       []string{"c2.example.com", "--yes"},
			want: moving + "✗ Waiting for https://console.c2.example.com/console/login to answer  it answe…\n" +
				"✓ Moving the console's route back to console.c1.example.com\n",
		},
		"another domain whose default hosts can't be served, nor moved back": {
			set:     true,
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.orch.Fail("ServeDefaultHostsUnder", broken) },
			args:    []string{"c2.example.com", "--yes"},
			want: moving + "✓ Waiting for https://console.c2.example.com/console/login to answer\n✗ Serving the default hosts under c2.example.com\n" +
				"✓ Moving the console's route back to console.c1.example.com\n✗ Moving the default hosts back under c1.example.com\n",
		},
		"a removal": {
			set:  true,
			args: []string{"--remove", "--yes"},
			want: removing + "✓ Removing the console's route at console.c1.example.com\n✓ Removing the default hosts\n",
		},
		"a removal whose default hosts can't be removed": {
			set:     true,
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.orch.Fail("ServeDefaultHostsUnder", broken) },
			args:    []string{"--remove", "--yes"},
			want:    removing + "✓ Removing the console's route at console.c1.example.com\n✗ Removing the default hosts\n",
		},
		"a removal from a cluster without a domain": {
			args: []string{"--remove", "--yes"},
			want: "Removing the domain of prod\n" + removeEmptyPlan + "✓ Connecting to prod\n✓ Removing the console's route at any name\n✓ Removing the default hosts\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			cluster, home := prodWithANode(t)
			cluster.dns["console.c2.example.com"] = cluster.dns["console.c1.example.com"]
			if c.set {
				if _, stderr, err := domainOn(t, t.Context(), cluster, home, "c1.example.com"); err != nil {
					t.Fatalf("mooctl cluster domain: %v\n%s", err, stderr)
				}
			}
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			if c.arrange != nil {
				c.arrange(cluster, interrupt)
			}
			if c.args == nil {
				c.args = []string{"-y", "c1.example.com"}
			}
			env := fakeEnvFor(cluster, home, &bytes.Buffer{})
			written := onTerminal(t, func(stderr *os.File, so func() string) {
				env.Stderr = stderr
				if c.unanswered != nil {
					cluster.consolePageAfter = 1 << 30
					shows(so, "it answe", func() { c.unanswered(cluster, interrupt) })
				}
				ends(t, ctx, env, append([]string{"-c", "prod", "cluster", "domain"}, c.args...)...)
			})
			if got := cutState.ReplaceAllString(screenOf(written), "to answer  it answe…"); got != c.want {
				t.Errorf("the terminal shows:\n%s\nwant:\n%s", got, c.want)
			}
			cursorBack(t, written)
		})
	}
}

func TestAClustersDomainOnATerminalIsPrintedOnceItsLastStepHasEnded(t *testing.T) {
	t.Parallel()
	cluster, home := prodWithANode(t)
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	written := onTerminal(t, func(tty *os.File, so func() string) {
		env.Stderr, env.Stdout = tty, tty
		New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "domain", "-y", "c1.example.com"})
	})
	const shown = "\x1b[?25h"
	if result := strings.Index(written, "Cluster domain: c1.example.com"); result < 0 || result < strings.LastIndex(written, shown) {
		t.Errorf("the result is written at %d and the cursor shown again at %d, want the result after it, in %q", result, strings.LastIndex(written, shown), written)
	}
	if want := "✓ Serving the default hosts under c1.example.com\nCluster domain: c1.example.com\n"; !strings.HasSuffix(screenOf(written), want) {
		t.Errorf("the terminal shows:\n%s\nwant it to end with:\n%s", screenOf(written), want)
	}
}

func twice(t *testing.T, waiting <-chan struct{}, exited <-chan struct{}, so func() string) string {
	t.Helper()
	<-waiting
	for range 2 {
		syscall.Kill(os.Getpid(), syscall.SIGINT)
		time.Sleep(200 * time.Millisecond)
	}
	select {
	case <-exited:
		time.Sleep(200 * time.Millisecond)
		return so()
	case <-time.After(10 * time.Second):
		t.Error("the second interrupt didn't end mooctl")
		return ""
	}
}

func TestASecondInterruptOfAClustersDomainGivesTheCursorBackBeforeMooctlExits(t *testing.T) {
	cluster, home := prodWithANode(t)
	waiting, release := make(chan struct{}), make(chan struct{})
	cluster.onLookup = func() {
		close(waiting)
		<-release
	}
	exited := make(chan struct{}, 1)
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	var shown string
	onTerminal(t, func(stderr *os.File, so func() string) {
		env.Stderr = stderr
		env.Exit = func(int) { exited <- struct{}{} }
		done := make(chan struct{})
		go func() {
			defer close(done)
			New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "domain", "-y", "c1.example.com"})
		}()
		shown = twice(t, waiting, exited, so)
		close(release)
		<-done
	})
	const hidden, back = "\x1b[?25l", "\x1b[?25h"
	if strings.LastIndex(shown, back) < strings.LastIndex(shown, hidden) {
		t.Error("the cursor is hidden as mooctl exits")
	}
	if want := "Giving prod the domain c1.example.com\n✗ Looking up console.c1.example.com\n"; screenOf(shown) != want {
		t.Errorf("as mooctl exits the terminal shows:\n%s\nwant:\n%s", screenOf(shown), want)
	}
}

func TestConsoleOnATerminalEndsEveryStepAndGivesTheCursorBackOnEveryWayOut(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		arrange    func(c *fakeCluster)
		unanswered bool
		want       string
	}{
		"a console that answers": {
			want: "✓ Connecting to prod\n✓ Getting a login token\n",
		},
		"a control plane that can't be reached": {
			arrange: func(c *fakeCluster) { c.hosts["root@h1"].unreachable = true },
			want:    "✗ Connecting to prod\n",
		},
		"a token that can't be read": {
			arrange: func(c *fakeCluster) { c.orch.Fail("ConsoleToken", errors.New("the console isn't running")) },
			want:    "✓ Connecting to prod\n✗ Getting a login token\n",
		},
		"an interrupt while the console is waited for": {
			unanswered: true,
			want:       "✓ Connecting to prod\n✗ Waiting for the console  it answered 404\n",
		},
		"a token that can't be read once the console answered the second request": {
			arrange: func(c *fakeCluster) {
				c.pageProbes, c.consolePageAfter = 0, 1
				c.orch.Fail("ConsoleToken", errors.New("the console isn't running"))
			},
			want: "✓ Connecting to prod\n✓ Waiting for the console\n✗ Getting a login token\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			cluster, home := fakeProd(t)
			mustRun(t, cluster, home, "cluster", "node-add", "root@h1")
			if c.arrange != nil {
				c.arrange(cluster)
			}
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			env := fakeEnvFor(cluster, home, &bytes.Buffer{})
			written := onTerminal(t, func(stderr *os.File, so func() string) {
				env.Stderr = stderr
				if c.unanswered {
					cluster.consolePageAfter = 1 << 30
					shows(so, "it answered 404", func() { interrupt(errors.New("interrupted")) })
				}
				ends(t, ctx, env, "-c", "prod", "console")
			})
			if got := stepTime.ReplaceAllString(screenOf(written), ""); got != c.want {
				t.Errorf("the terminal shows, but for the time a step took:\n%s\nwant:\n%s", got, c.want)
			}
			cursorBack(t, written)
		})
	}
}

var cutState = regexp.MustCompile(`to answer(  [0-9]+s)?  it a[a-z]*…`)

var stepTime = regexp.MustCompile(`  [0-9]+s`)

func TestConsoleOnATerminalPrintsTheURLAndTheTokenOnceItsLastStepHasEnded(t *testing.T) {
	t.Parallel()
	cluster, home := fakeProd(t)
	mustRun(t, cluster, home, "cluster", "node-add", "root@h1")
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	written := onTerminal(t, func(tty *os.File, so func() string) {
		env.Stderr, env.Stdout = tty, tty
		New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "console"})
	})
	const shown = "\x1b[?25h"
	if result := strings.Index(written, "URL: "); result < 0 || result < strings.LastIndex(written, shown) {
		t.Errorf("the result is written at %d and the cursor shown again at %d, want the result after it, in %q", result, strings.LastIndex(written, shown), written)
	}
	if want := "✓ Connecting to prod\n✓ Getting a login token\nURL: https://192.0.2.10/console/login\nToken: " + cluster.tokens[0] + "\n"; screenOf(written) != want {
		t.Errorf("the terminal shows:\n%s\nwant:\n%s", screenOf(written), want)
	}
}

func TestASecondInterruptOfConsoleGivesTheCursorBackBeforeMooctlExits(t *testing.T) {
	cluster, home := fakeProd(t)
	mustRun(t, cluster, home, "cluster", "node-add", "root@h1")
	waiting, release := make(chan struct{}), make(chan struct{})
	exited := make(chan struct{}, 1)
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	env.Connect = func(ctx context.Context, target string, key ssh.PublicKey) (remote, ssh.PublicKey, error) {
		close(waiting)
		<-release
		return cluster.connect(ctx, target, key)
	}
	var shown string
	onTerminal(t, func(stderr *os.File, so func() string) {
		env.Stderr = stderr
		env.Exit = func(int) { exited <- struct{}{} }
		done := make(chan struct{})
		go func() {
			defer close(done)
			New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "console"})
		}()
		shown = twice(t, waiting, exited, so)
		close(release)
		<-done
	})
	const hidden, back = "\x1b[?25l", "\x1b[?25h"
	if strings.LastIndex(shown, back) < strings.LastIndex(shown, hidden) {
		t.Error("the cursor is hidden as mooctl exits")
	}
	if want := "✗ Connecting to prod\n"; screenOf(shown) != want {
		t.Errorf("as mooctl exits the terminal shows:\n%s\nwant:\n%s", screenOf(shown), want)
	}
}

func TestASecondInterruptWhileAClustersDomainIsMovedBackGivesTheCursorBackBeforeMooctlExits(t *testing.T) {
	cluster, home := prodWithANode(t)
	waiting, release := make(chan struct{}), make(chan struct{})
	cluster.orch.onDefaultHosts = func(domain string) {
		if domain != "" {
			cluster.orch.Fail("ServeDefaultHostsUnder", errors.New("the control plane's disk is full"))
			return
		}
		cluster.orch.Fail("ServeDefaultHostsUnder", nil)
		close(waiting)
		<-release
	}
	exited := make(chan struct{}, 1)
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	var shown string
	onTerminal(t, func(stderr *os.File, so func() string) {
		env.Stderr = stderr
		env.Exit = func(int) { exited <- struct{}{} }
		done := make(chan struct{})
		go func() {
			defer close(done)
			New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "domain", "-y", "c1.example.com"})
		}()
		shown = twice(t, waiting, exited, so)
		close(release)
		<-done
	})
	const hidden, back = "\x1b[?25l", "\x1b[?25h"
	if strings.LastIndex(shown, back) < strings.LastIndex(shown, hidden) {
		t.Error("the cursor is hidden as mooctl exits")
	}
	want := "Giving prod the domain c1.example.com\n✓ Looking up console.c1.example.com\n" +
		"Plan for cluster prod:\n" +
		"  Domain: none -> c1.example.com\n" +
		"    Console URL: https://console.c1.example.com\n" +
		"    Resolved IP: 192.0.2.10\n" +
		"    Default hosts: routes with default_host served under *.c1.example.com\n" +
		"✓ Connecting to prod\n✓ Adding the console's route at console.c1.example.com\n" +
		"✓ Waiting for https://console.c1.example.com/console/login to answer\n✗ Serving the default hosts under c1.example.com\n" +
		"✓ Removing the console's route at console.c1.example.com\n✗ Removing the default hosts\n"
	if screenOf(shown) != want {
		t.Errorf("as mooctl exits the terminal shows:\n%s\nwant:\n%s", screenOf(shown), want)
	}
}

func TestADomainThatAnotherMachineChangedMeanwhileFailsTheStepThatConnectsOnATerminal(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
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
	git(t, other, "commit", "--quiet", "-am", "domain c2.example.com")
	git(t, other, "push", "--quiet")
	c.hosts["root@h1"].files[AppliedCommitFile] = git(t, other, "rev-parse", "HEAD") + "\n"

	for name, tc := range map[string]struct {
		args    []string
		want    string
		wantErr string
	}{
		"a change": {
			[]string{"c3.example.com", "--yes"},
			"Moving prod from the domain c1.example.com to c3.example.com\n✓ Looking up console.c3.example.com\n" +
				"Plan for cluster prod:\n" +
				"  Domain: c1.example.com -> c3.example.com\n" +
				"    Console URL: https://console.c3.example.com\n" +
				"    Resolved IP: 192.0.2.10\n" +
				"    Default hosts: moved from *.c1.example.com to *.c3.example.com\n" +
				"✗ Connecting to prod\n",
			"prod's domain changed in the remote meanwhile; run mooctl -c prod cluster domain c3.example.com again",
		},
		"a removal": {
			[]string{"--remove", "--yes"},
			"Removing the domain c1.example.com from prod\n" +
				"Plan for cluster prod:\n" +
				"  Domain: c1.example.com -> none\n" +
				"    Console URL: removed (was https://console.c1.example.com)\n" +
				"    Default hosts: removed (was *.c1.example.com)\n" +
				"✗ Connecting to prod\n",
			"prod's domain changed in the remote meanwhile; run mooctl -c prod cluster domain --remove again",
		},
	} {
		t.Run(name, func(t *testing.T) {
			d := prodDir(t, home)
			git(t, d.Path, "reset", "--quiet", "--hard", "HEAD")
			env := fakeEnvFor(c, home, &bytes.Buffer{})
			var runErr error
			written := onTerminal(t, func(stderr *os.File, so func() string) {
				env.Stderr = stderr
				runErr = New(env).Run(t.Context(), append([]string{"mooctl", "-c", "prod", "cluster", "domain"}, tc.args...))
			})
			if runErr == nil || runErr.Error() != tc.wantErr {
				t.Fatalf("the command: %v", runErr)
			}
			if got := screenOf(written); got != tc.want {
				t.Errorf("the terminal shows:\n%s\nwant:\n%s", got, tc.want)
			}
			cursorBack(t, written)
			git(t, d.Path, "reset", "--quiet", "--hard", "HEAD~1")
		})
	}
}

func TestPlanConfirmationOnATerminalPrintsOutsideAnyStepAndKeepsCursorVisible(t *testing.T) {
	t.Parallel()
	const hidden, shown = "\x1b[?25l", "\x1b[?25h"

	t.Run("accepting and declining a deploy", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			answer string
			want   string
		}{
			{"yes", "y", "✓ Checking prod\n"},
			{"no", "n", "Apply? [y/N]: n\n"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cluster, home := prodWithANode(t)
				dir := t.TempDir()
				writeApp(t, dir, "name: web\ncontainers:\n  web:\n    image: nginx:1.27\n    port: 80\n")
				env := fakeEnvFor(cluster, home, &bytes.Buffer{})
				env.Dir = dir
				var atPrompt string
				written := onTerminal(t, func(tty *os.File, so func() string) {
					env.Stderr = tty
					env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
						e := &echoing{tty: tty, line: tc.answer, asked: func() {
							time.Sleep(100 * time.Millisecond)
							atPrompt = so()
						}}
						return e, e
					}
					ends(t, t.Context(), env, "-c", "prod", "deploy")
				})
				if strings.LastIndex(atPrompt, shown) < strings.LastIndex(atPrompt, hidden) {
					t.Errorf("cursor was hidden at the confirmation prompt:\n%s", screenOf(atPrompt))
				}
				if promptScreen := screenOf(atPrompt); !strings.Contains(promptScreen, "✓ Connecting to prod\nPlan for cluster prod:\n") || !strings.HasSuffix(promptScreen, "Apply? [y/N]:\n") {
					t.Errorf("prompt screen:\n%s\nwant completed connecting step, plan, and Apply? [y/N]:", promptScreen)
				}
				if got := screenOf(written); !strings.Contains(got, tc.want) {
					t.Errorf("terminal screen:\n%s\nwant %q", got, tc.want)
				}
				cursorBack(t, written)
			})
		}
	})

	t.Run("accepting and declining node-add, node-remove, and deploy --remove", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			setup  func(t *testing.T) (*fakeCluster, string, string)
			args   []string
			before string
			answer string
			want   string
		}{
			{
				name:   "node-add accept",
				setup:  func(t *testing.T) (*fakeCluster, string, string) { c, h := fakeProd(t); return c, h, h },
				args:   []string{"-c", "prod", "cluster", "node-add", "root@h1"},
				before: "✓ Connecting to root@h1 for prod\nPlan for cluster prod:\n",
				answer: "y",
				want:   "✓ Checking prod\n",
			},
			{
				name:   "node-add decline",
				setup:  func(t *testing.T) (*fakeCluster, string, string) { c, h := fakeProd(t); return c, h, h },
				args:   []string{"-c", "prod", "cluster", "node-add", "root@h1"},
				before: "✓ Connecting to root@h1 for prod\nPlan for cluster prod:\n",
				answer: "n",
				want:   "Apply? [y/N]: n\n",
			},
			{
				name: "node-remove accept",
				setup: func(t *testing.T) (*fakeCluster, string, string) {
					c, h := fakeProd(t)
					mustRun(t, c, h, "cluster", "node-add", "root@h1")
					mustRun(t, c, h, "cluster", "node-add", "root@h2")
					return c, h, h
				},
				args:   []string{"-c", "prod", "cluster", "node-remove", "node2"},
				before: "✓ Connecting to prod\nPlan for cluster prod:\n",
				answer: "y",
				want:   "✓ Checking prod\n",
			},
			{
				name: "deploy remove decline",
				setup: func(t *testing.T) (*fakeCluster, string, string) {
					c, h := prodWithANode(t)
					dir := t.TempDir()
					writeApp(t, dir, "name: web\ncontainers:\n  web:\n    image: nginx:1.27\n    port: 80\n")
					if _, stderr, err := runPlanCmd(t, t.Context(), c, h, dir, nil, "deploy", "-y"); err != nil {
						t.Fatalf("deploy: %v\n%s", err, stderr)
					}
					return c, h, dir
				},
				args:   []string{"-c", "prod", "deploy", "--remove"},
				before: "✓ Connecting to prod\nPlan for cluster prod:\n",
				answer: "n",
				want:   "Apply? [y/N]: n\n",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cluster, home, dir := tc.setup(t)
				env := fakeEnvFor(cluster, home, &bytes.Buffer{})
				env.Dir = dir
				var atPrompt string
				written := onTerminal(t, func(tty *os.File, so func() string) {
					env.Stderr = tty
					env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
						e := &echoing{tty: tty, line: tc.answer, asked: func() {
							time.Sleep(100 * time.Millisecond)
							atPrompt = so()
						}}
						return e, e
					}
					ends(t, t.Context(), env, tc.args...)
				})
				if strings.LastIndex(atPrompt, shown) < strings.LastIndex(atPrompt, hidden) {
					t.Errorf("cursor was hidden at the confirmation prompt:\n%s", screenOf(atPrompt))
				}
				if promptScreen := screenOf(atPrompt); !strings.Contains(promptScreen, tc.before) || !strings.HasSuffix(promptScreen, "Apply? [y/N]:\n") {
					t.Errorf("prompt screen:\n%s\nwant %q and Apply? [y/N]:", promptScreen, tc.before)
				}
				if got := screenOf(written); !strings.Contains(got, tc.want) {
					t.Errorf("terminal screen:\n%s\nwant %q", got, tc.want)
				}
				cursorBack(t, written)
			})
		}
	})

	t.Run("interrupting at the confirmation prompt", func(t *testing.T) {
		cluster, home := prodWithANode(t)
		ctx, interrupt := context.WithCancelCause(t.Context())
		defer interrupt(nil)
		env := fakeEnvFor(cluster, home, &bytes.Buffer{})
		var atPrompt string
		written := onTerminal(t, func(tty *os.File, so func() string) {
			env.Stderr = tty
			env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
				b := &blockingTerminal{tty: tty, done: make(chan struct{}), asked: func() {
					time.Sleep(100 * time.Millisecond)
					atPrompt = so()
					interrupt(errors.New("interrupted"))
				}}
				return b, b
			}
			ends(t, ctx, env, "-c", "prod", "cluster", "domain", "c1.example.com")
		})
		if strings.LastIndex(atPrompt, shown) < strings.LastIndex(atPrompt, hidden) {
			t.Errorf("cursor was hidden at the confirmation prompt:\n%s", screenOf(atPrompt))
		}
		if promptScreen := screenOf(atPrompt); !strings.Contains(promptScreen, "✓ Looking up console.c1.example.com\nPlan for cluster prod:\n") || !strings.HasSuffix(promptScreen, "Apply? [y/N]:\n") {
			t.Errorf("prompt screen:\n%s\nwant completed lookup step, plan, and Apply? [y/N]:", promptScreen)
		}
		cursorBack(t, written)
	})

	t.Run("stdin y never confirms when terminal is absent or answers n", func(t *testing.T) {
		runSub := func(stdin string, ttyAnswer string) (string, error) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestConfirmPlanReadsTerminalNotStdinHelper$")
			cmd.Env = append(os.Environ(), "MOOCTL_CONFIRM_SUBPROCESS=1")
			cmd.Stdin = strings.NewReader(stdin)
			if ttyAnswer == "" {
				cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
				out, err := cmd.CombinedOutput()
				return string(out), err
			}
			master, err := os.OpenFile("/dev/ptmx", os.O_RDWR, 0)
			if err != nil {
				t.Skipf("no pseudo-terminal: %v", err)
			}
			defer master.Close()
			if err := unix.IoctlSetPointerInt(int(master.Fd()), unix.TIOCSPTLCK, 0); err != nil {
				t.Fatal(err)
			}
			n, err := unix.IoctlGetInt(int(master.Fd()), unix.TIOCGPTN)
			if err != nil {
				t.Fatal(err)
			}
			slave, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", n), os.O_RDWR|unix.O_NOCTTY, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer slave.Close()
			cmd.ExtraFiles = []*os.File{slave}
			cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true, Ctty: 3}
			var out bytes.Buffer
			cmd.Stdout, cmd.Stderr = &out, &out
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			slave.Close()
			go func() {
				buf := make([]byte, 256)
				var seen bytes.Buffer
				for {
					n, err := master.Read(buf)
					if n > 0 {
						seen.Write(buf[:n])
						if strings.Contains(seen.String(), "Apply? [y/N]: ") {
							master.Write([]byte(ttyAnswer))
							return
						}
					}
					if err != nil {
						return
					}
				}
			}()
			err = cmd.Wait()
			return out.String(), err
		}

		out, err := runSub("y\n", "")
		if err == nil || !strings.Contains(out, "pass -y or --yes to apply without asking") {
			t.Fatalf("with piped stdin y and no /dev/tty: err=%v out=%q", err, out)
		}
		out, err = runSub("y\n", "n\n")
		if err == nil || !strings.Contains(out, "aborted; nothing changed") {
			t.Fatalf("with piped stdin y and /dev/tty n: err=%v out=%q", err, out)
		}
		out, err = runSub("n\n", "y\n")
		if err != nil || !strings.Contains(out, "Cluster domain: c1.example.com") {
			t.Fatalf("with piped stdin n and /dev/tty y: err=%v out=%q", err, out)
		}
	})
}

func TestConfirmPlanReadsTerminalNotStdinHelper(t *testing.T) {
	if os.Getenv("MOOCTL_CONFIRM_SUBPROCESS") != "1" {
		return
	}
	cluster, home := prodWithANode(t)
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	env.Stdout, env.Stderr = os.Stdout, os.Stderr
	env.Terminal = terminal.Open
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "domain", "c1.example.com"}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type blockingTerminal struct {
	tty   *os.File
	asked func()
	done  chan struct{}
	once  sync.Once
}

func (b *blockingTerminal) Write(p []byte) (int, error) { return b.tty.Write(p) }

func (b *blockingTerminal) ReadLine() (string, error) {
	if b.asked != nil {
		b.asked()
	}
	<-b.done
	return "", io.EOF
}

func (b *blockingTerminal) ReadPassword() ([]byte, error) { return nil, io.EOF }

func (b *blockingTerminal) Close() error {
	b.once.Do(func() { close(b.done) })
	return nil
}

func TestClusterApplyOnATerminalEndsEveryStepAndGivesTheCursorBack(t *testing.T) {
	t.Parallel()
	const hidden, shown = "\x1b[?25l", "\x1b[?25h"
	ver := defaultEngine().Version

	for name, tc := range map[string]struct {
		args       []string
		failStage  string
		wantSubstr []string
	}{
		"dry_run": {
			args:       []string{"cluster", "apply", "--dry-run"},
			wantSubstr: []string{"✓ Inspecting prod\nPlan for cluster prod:\n  Nodes:\n    + node1 (control plane)  root@h1\n", "Features:\n    + metrics_server: enabled\n"},
		},
		"apply_yes": {
			args:       []string{"cluster", "apply", "-y"},
			wantSubstr: []string{"✓ Inspecting prod\nPlan for cluster prod:\n", "✓ Checking prod\n", "✓ Applying cluster features\n"},
		},
		"apply_partial_failure": {
			args:       []string{"cluster", "apply", "-y"},
			failStage:  "ReconcileFeatures",
			wantSubstr: []string{"✓ Inspecting prod\nPlan for cluster prod:\n", "✓ Checking prod\n", "✓ Waiting for the console to be ready\n"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c, home := fakeProd(t)
			writeClusterYAML(t, home, "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: "+ver+"\nfeatures:\n  metrics_server: true\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n")
			if tc.failStage != "" {
				c.orch.Fail(tc.failStage, errors.New("feature failed"))
			}
			var out bytes.Buffer
			env := fakeEnvFor(c, home, &out)
			written := onTerminal(t, func(stderr *os.File, _ func() string) {
				env.Stderr = stderr
				New(env).Run(t.Context(), append([]string{"mooctl", "-c", "prod"}, tc.args...))
			})
			screen := screenOf(written)
			for _, sub := range tc.wantSubstr {
				if !strings.Contains(screen, sub) {
					t.Errorf("terminal screen missing %q:\n%s", sub, screen)
				}
			}
			if strings.ContainsAny(screen, "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏") {
				t.Errorf("spinner left on terminal:\n%s", screen)
			}
			if strings.LastIndex(written, shown) < strings.LastIndex(written, hidden) {
				t.Error("cursor left hidden on terminal")
			}
		})
	}
}
