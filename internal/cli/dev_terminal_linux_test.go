//go:build !release

package cli

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"
)

func TestDevConsoleDeployOnATerminalEndsEveryStepAndGivesTheCursorBackOnEveryWayOut(t *testing.T) {
	const (
		title     = "Deploying the console of . to prod\n"
		connected = title + "✓ Connecting to prod\n"
	)
	for name, c := range map[string]struct {
		// alone says the cluster has no nodes.
		alone   bool
		arrange func(c *fakeCluster)
		// compile is the file that says what the go command does, or
		// absent for no go command, and
		// compiling, if set, runs once a go command that hangs has started,
		// in place of an interrupt.
		compile   string
		compiling func(c *fakeCluster)
		want      string
	}{
		"a console": {
			want: connected + "✓ Compiling the console for linux/amd64\n✓ Building the console for linux/amd64\n✓ Pushing the console\n✓ Waiting for the console to be ready\n",
		},
		"a cluster without nodes": {
			alone: true,
			want:  title + "✗ Connecting to prod\n",
		},
		"a control plane that can't be reached": {
			arrange: func(c *fakeCluster) { c.hosts["root@h1"].unreachable = true },
			want:    title + "✗ Connecting to prod\n",
		},
		"a lock another operation holds": {
			arrange: func(c *fakeCluster) { c.locked = true },
			want:    title + "✗ Connecting to prod\n",
		},
		"no go command": {
			compile: "absent",
			want:    connected + "✗ Compiling the console for linux/amd64\n",
		},
		"a compile that fails": {
			compile: "fails",
			want: connected + "#1 a line of the compiler\n#2 a line of the compiler\n#3 a line of the compiler\n#4 a line of the compiler\n" +
				"#5 a line of the compiler\n#6 a line of the compiler\n#7 a line of the compiler\n✗ Compiling the console for linux/amd64\n",
		},
		"a compile that is interrupted": {
			compile: "hang",
			want:    connected + "✗ Compiling the console for linux/amd64\n",
		},
		"a lock lost while it compiles": {
			compile:   "hang",
			compiling: func(c *fakeCluster) { c.dropLock() },
			want:      connected + "✗ Compiling the console for linux/amd64\n",
		},
		"a console that doesn't get ready": {
			arrange: func(c *fakeCluster) { c.consoleFails = true },
			want: connected + "✓ Compiling the console for linux/amd64\n✓ Building the console for linux/amd64\n✓ Pushing the console\n" +
				"✗ Waiting for the console to be ready  waiting for the cluster to start it\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			cluster, home := fakeProd(t)
			if !c.alone {
				mustRun(t, cluster, home, "cluster", "node-add", "root@h1")
			}
			if c.arrange != nil {
				c.arrange(cluster)
			}
			inFakeCheckout(t)
			env := fakeEnvFor(cluster, home, &bytes.Buffer{})
			env.Docker, _ = fakeDocker(t)
			var goDir string
			env.Go, goDir = fakeGo(t)
			ctx, interrupt := context.WithCancelCause(t.Context())
			defer interrupt(nil)
			switch c.compile {
			case "":
			case "absent":
				env.Go = filepath.Join(goDir, "absent")
			default:
				os.WriteFile(filepath.Join(goDir, c.compile), nil, 0o644)
			}
			if c.compile == "hang" {
				compiling(goDir, func() {
					// The step is drawn with the compiler's line before it is cut.
					time.Sleep(300 * time.Millisecond)
					if c.compiling != nil {
						c.compiling(cluster)
					} else {
						interrupt(errors.New("interrupted"))
					}
				})
			}
			written := onTerminal(t, func(stderr *os.File, so func() string) {
				env.Stderr = stderr
				ends(t, ctx, env, "-c", "prod", "dev", "console", "deploy")
			})
			if got := screenOf(written); got != c.want {
				t.Errorf("the terminal shows:\n%s\nwant:\n%s", got, c.want)
			}
			if c.compile == "hang" && !strings.Contains(written, "a line of the compiler") {
				t.Error("the compiler's line was never drawn under its step")
			}
			cursorBack(t, written)
		})
	}
}

func TestDevConsoleDeployOnATerminalPrintsItsResultOnceItsLastStepHasEnded(t *testing.T) {
	cluster, home := fakeProd(t)
	mustRun(t, cluster, home, "cluster", "node-add", "root@h1")
	inFakeCheckout(t)
	env := fakeEnvFor(cluster, home, &bytes.Buffer{})
	env.Docker, _ = fakeDocker(t)
	env.Go, _ = fakeGo(t)
	written := onTerminal(t, func(tty *os.File, so func() string) {
		env.Stderr, env.Stdout = tty, tty
		New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "dev", "console", "deploy"})
	})
	const shown = "\x1b[?25h"
	if result := strings.Index(written, "Deployed the console to prod"); result < 0 || result < strings.LastIndex(written, shown) {
		t.Errorf("the result is written at %d and the cursor shown again at %d, want the result after it, in %q", result, strings.LastIndex(written, shown), written)
	}
	if want := "✓ Waiting for the console to be ready\nDeployed the console to prod\nImage: moostack.local/kube-system/console@sha256:"; !strings.Contains(screenOf(written), want) {
		t.Errorf("the terminal shows:\n%s\nwant it to hold:\n%s", screenOf(written), want)
	}
}

func TestASecondInterruptOfDevConsoleDeployGivesTheCursorBackBeforeMooctlExits(t *testing.T) {
	cluster, home := fakeProd(t)
	mustRun(t, cluster, home, "cluster", "node-add", "root@h1")
	inFakeCheckout(t)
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
			New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "dev", "console", "deploy"})
		}()
		shown = twice(t, waiting, exited, so)
		close(release)
		<-done
	})
	const hidden, back = "\x1b[?25l", "\x1b[?25h"
	if strings.LastIndex(shown, back) < strings.LastIndex(shown, hidden) {
		t.Error("the cursor is hidden as mooctl exits")
	}
	if want := "Deploying the console of . to prod\n✗ Connecting to prod\n"; screenOf(shown) != want {
		t.Errorf("as mooctl exits the terminal shows:\n%s\nwant:\n%s", screenOf(shown), want)
	}
}
