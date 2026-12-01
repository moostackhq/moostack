package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tonistiigi/vt100"
	"golang.org/x/sys/unix"

	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/tui"
)

// onTerminal runs run with a terminal of 80 columns and 24 rows as its
// standard error, and returns what was written to it. so gives run what
// was written so far.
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
	t.Setenv("TERM", "xterm")
	t.Setenv("LC_ALL", "C.UTF-8")
	t.Setenv("NO_COLOR", "")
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

// screenOf is the rows of a terminal of 80 columns and 24 rows after
// written, down to the last one written on.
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
	for name, c := range map[string]struct {
		arrange func(c *fakeCluster, interrupt context.CancelCauseFunc)
		lose    bool
		want    string
	}{
		"a deploy that succeeds": {
			arrange: func(*fakeCluster, context.CancelCauseFunc) {},
			want:    "Deploying web to prod\n✓ Connecting to prod\n✓ Applying web\n✓ Waiting for web to be ready\n✓ Waiting for certificates\n",
		},
		"a host that gets no certificate": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.unissued = "api.example.com" },
			want:    "Deploying web to prod\n✓ Connecting to prod\n✓ Applying web\n✓ Waiting for web to be ready\nWarning: api.example.com has no certificate yet: the challenge is pending\n✓ Waiting for certificates\n",
		},
		"a deploy the cluster fails": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.onDeploy = func(context.Context) error { return errors.New("web isn't ready") }
			},
			want: "Deploying web to prod\n✓ Connecting to prod\n",
		},
		"an interrupt before the cluster's first step": {
			arrange: func(c *fakeCluster, interrupt context.CancelCauseFunc) {
				c.orch.onDeploy = func(context.Context) error { interrupt(errors.New("interrupted")); return nil }
			},
			want: "Deploying web to prod\n✓ Connecting to prod\n",
		},
		"a cluster that doesn't get ready for apps": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.servicesDown = true },
			want: "Deploying web to prod\n✓ Connecting to prod\n✗ Waiting for the cluster to be ready for apps\n" +
				"    ✗ cert-manager        0 of 1 running\n    ✗ Traefik             installing\n    ✗ certificate issuer  waiting for cert-manager\n",
		},
		"an interrupt while the app is waited for": {
			arrange: func(c *fakeCluster, interrupt context.CancelCauseFunc) {
				c.orch.onItem = func() { interrupt(errors.New("interrupted")) }
			},
			want: "Deploying web to prod\n✓ Connecting to prod\n✓ Applying web\n✗ Waiting for web to be ready\n" +
				"    ✗ api  0 of 1 running: starting\n    ✗ web  0 of 1 running: starting\n",
		},
		"an interrupt while a certificate is waited for": {
			arrange: func(c *fakeCluster, interrupt context.CancelCauseFunc) {
				c.orch.onCertificate = func() { interrupt(errors.New("interrupted")) }
			},
			want: "Deploying web to prod\n✓ Connecting to prod\n✓ Applying web\n✓ Waiting for web to be ready\n✗ Waiting for certificates\n" +
				"    ✗ api.example.com  requested\n    ✗ web.example.com  requested\n",
		},
		"a lock lost while a certificate is waited for": {
			arrange: func(*fakeCluster, context.CancelCauseFunc) {},
			lose:    true,
			want: "Deploying web to prod\n✓ Connecting to prod\n✓ Applying web\n✓ Waiting for web to be ready\n✗ Waiting for certificates\n" +
				"    ✗ api.example.com  requested\n    ✗ web.example.com  requested\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			cluster, home := deployingProd(t)
			appIn(t, twoHosts)
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			c.arrange(cluster, interrupt)
			env := fakeEnvFor(cluster, home, &bytes.Buffer{})
			if c.lose {
				env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
					return losingTheLock{Orchestrator: cluster.orchestrator(h), c: cluster, cert: true}
				}
			}
			written := onTerminal(t, func(stderr *os.File, so func() string) {
				env.Stderr = stderr
				done := make(chan struct{})
				go func() {
					defer close(done)
					New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy"})
				}()
				select {
				case <-done:
				case <-time.After(30 * time.Second):
					t.Error("the deploy didn't end")
				}
			})
			if got := screenOf(written); got != c.want {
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

func TestARemovalOnATerminalEndsEveryStepAndGivesTheCursorBackOnEveryWayOut(t *testing.T) {
	const hidden, shown = "\x1b[?25l", "\x1b[?25h"
	for name, c := range map[string]struct {
		arrange func(c *fakeCluster, interrupt context.CancelCauseFunc)
		args    []string
		want    string
	}{
		"a removal that succeeds": {
			arrange: func(*fakeCluster, context.CancelCauseFunc) {},
			want:    "✓ Connecting to prod\n✓ Removing web from prod\n",
		},
		"an app the cluster doesn't have": {
			arrange: func(*fakeCluster, context.CancelCauseFunc) {},
			args:    []string{"other"},
			want:    "✓ Connecting to prod\n",
		},
		"apps that can't be read": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.Fail("Apps", errors.New("the connection is lost"))
			},
			want: "✗ Connecting to prod\n",
		},
		"a registry that can't be reached": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.registry = "" },
			want:    "✓ Connecting to prod\n✗ Removing web from prod\n",
		},
		"a removal the cluster fails": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.Fail("Remove", errors.New("removing web: it is still there"))
			},
			want: "✓ Connecting to prod\n✗ Removing web from prod\n",
		},
		"an interrupt while the replicas stop": {
			arrange: func(c *fakeCluster, interrupt context.CancelCauseFunc) {
				c.orch.onItem = func() { interrupt(errors.New("interrupted")) }
			},
			want: "✓ Connecting to prod\n✗ Removing web from prod\n" +
				"    ✗ api  1 replica stopping\n    ✗ web  1 replica stopping\n",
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
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.locked = true },
			want:    "✗ Connecting to prod\n",
		},
		"an app gone between the look for it and its removal": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) { c.orch.Fail("Remove", orchestrator.ErrNoApp) },
			want:    "✓ Connecting to prod\n✗ Removing web from prod\n",
		},
		"a lock lost while the replicas stop": {
			arrange: func(c *fakeCluster, _ context.CancelCauseFunc) {
				c.orch.onItem = func() {
					c.lock.Close()
					time.Sleep(100 * time.Millisecond)
				}
			},
			want: "✓ Connecting to prod\n✗ Removing web from prod\n" +
				"    ✗ api  1 replica stopping\n    ✗ web  1 replica stopping\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			cluster, home := deployingProd(t)
			appIn(t, twoHosts)
			mustRun(t, cluster, home, "deploy")
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			c.arrange(cluster, interrupt)
			env := fakeEnvFor(cluster, home, &bytes.Buffer{})
			written := onTerminal(t, func(stderr *os.File, so func() string) {
				env.Stderr = stderr
				done := make(chan struct{})
				go func() {
					defer close(done)
					New(env).Run(ctx, append([]string{"mooctl", "-c", "prod", "deploy", "--remove"}, c.args...))
				}()
				select {
				case <-done:
				case <-time.After(30 * time.Second):
					t.Error("the removal didn't end")
				}
			})
			if got := screenOf(written); got != c.want {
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
		New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "--remove"})
	})
	const shown = "\x1b[?25h"
	if result := strings.Index(written, "Removed web from prod"); result < 0 || result < strings.LastIndex(written, shown) {
		t.Errorf("the result is written at %d and the cursor shown again at %d, want the result after it, in %q", result, strings.LastIndex(written, shown), written)
	}
	if want := "✓ Connecting to prod\n✓ Removing web from prod\nRemoved web from prod\n"; screenOf(written) != want {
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
			New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "--remove"})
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
	if want := "✓ Connecting to prod\n✗ Removing web from prod\n    - api  1 replica stopping\n"; screenOf(shown) != want {
		t.Errorf("as mooctl exits the terminal shows:\n%s\nwant:\n%s", screenOf(shown), want)
	}
}

// failingDocker is a docker command whose build prints seven lines and
// then fails, or, with a file called hang in dir, makes one called
// started there and goes on until it is stopped.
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
	const built = "cluster: prod\nname: web\ncontainers: {web: {build: {dockerfile: .}, port: 80}}\n"
	for name, c := range map[string]struct {
		interrupt bool
		want      string
	}{
		"a build that fails": {
			want: "Deploying web to prod\n✓ Connecting to prod\n#1 a line of the build\n#2 a line of the build\n#3 a line of the build\n#4 a line of the build\n#5 a line of the build\n#6 a line of the build\n#7 a line of the build\n✗ Building web for linux/amd64\n",
		},
		"a build that is interrupted": {
			interrupt: true,
			want:      "Deploying web to prod\n✓ Connecting to prod\n✗ Building web for linux/amd64\n",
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
							// The step is drawn with the build's lines before the interrupt.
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
				New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy"})
			})
			if got := screenOf(written); got != c.want {
				t.Errorf("the terminal shows:\n%s\nwant:\n%s", got, c.want)
			}
			if c.interrupt && !strings.Contains(written, "#7 a line of the build") {
				t.Error("the build's lines were never drawn under its step")
			}
		})
	}
}

// writtenTo is a standard output that runs on at its first write.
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
			c.arrange(cluster, interrupt)
			env := fakeEnvFor(cluster, home, &bytes.Buffer{})
			ended := false
			stdout := &writtenTo{}
			env.Stdout = stdout
			onTerminal(t, func(stderr *os.File, so func() string) {
				env.Stderr = stderr
				// The terminal gets the step's end within two seconds
				// of it.
				stdout.on = func() {
					for until := time.Now().Add(2 * time.Second); !ended && time.Now().Before(until); time.Sleep(10 * time.Millisecond) {
						w := so()
						ended = strings.Contains(w, "Waiting for certificates") && strings.LastIndex(w, shown) > strings.LastIndex(w, hidden)
					}
				}
				done := make(chan struct{})
				go func() {
					defer close(done)
					New(env).Run(ctx, []string{"mooctl", "-c", "prod", "deploy"})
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

// A second signal ends mooctl while its first is still being acted on.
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
			New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy"})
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
	if want := "Deploying web to prod\n✓ Connecting to prod\n✓ Applying web\n✓ Waiting for web to be ready\n✗ Waiting for certificates\n    - api.example.com  requested\n    - web.example.com  requested\n"; screenOf(shown) != want {
		t.Errorf("as mooctl exits the terminal shows:\n%s\nwant:\n%s", screenOf(shown), want)
	}
}

// lockedBuffer is a buffer written to from several goroutines.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func TestWhatABackendTellsIsShownAsStepsWithTheirStateAndEachItemByItsOutcome(t *testing.T) {
	var out lockedBuffer
	r := tui.New(&out, tui.Options{Terminal: true})
	tell, end := telling(r, func(s orchestrator.Step) string {
		if s == orchestrator.WaitingForCluster {
			return "Waiting for the cluster"
		}
		return "Waiting for shop"
	})
	const cluster, ready = orchestrator.WaitingForCluster, orchestrator.WaitingForReady
	// An item told before any step is shown nowhere.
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

func TestItemsToldOnAStepFromManyGoroutinesAreEachOneItem(t *testing.T) {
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
