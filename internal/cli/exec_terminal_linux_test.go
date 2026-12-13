//go:build linux

package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/moostackhq/moostack/internal/orchestrator"
)

func openExecPTY(t *testing.T, cols, rows uint16) (master, slave *os.File) {
	t.Helper()
	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("no pseudo-terminal: %v", err)
	}
	t.Cleanup(func() { master.Close() })
	if err := unix.IoctlSetPointerInt(int(master.Fd()), unix.TIOCSPTLCK, 0); err != nil {
		t.Fatal(err)
	}
	n, err := unix.IoctlGetInt(int(master.Fd()), unix.TIOCGPTN)
	if err != nil {
		t.Fatal(err)
	}
	slave, err = os.OpenFile(fmt.Sprintf("/dev/pts/%d", n), os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { slave.Close() })
	if err := unix.IoctlSetWinsize(int(slave.Fd()), unix.TIOCSWINSZ, &unix.Winsize{Row: rows, Col: cols}); err != nil {
		t.Fatal(err)
	}
	return master, slave
}

func TestExecInteractiveTTYDefaultShellRawModeControlBytesResizeAndSpinnerClear(t *testing.T) {
	t.Setenv("TERM", "xterm-256color")
	t.Setenv("LC_ALL", "C.UTF-8")
	t.Setenv("NO_COLOR", "")

	c, home := execing(t)
	master, slave := openExecPTY(t, 80, 24)
	beforeTermios, err := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
	if err != nil {
		t.Fatal(err)
	}

	var rawOut bytes.Buffer
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		buf := make([]byte, 4096)
		for {
			n, err := master.Read(buf)
			if n > 0 {
				rawOut.Write(buf[:n])
			}
			if err != nil {
				return
			}
		}
	}()

	var (
		gotCmd      []string
		gotTTY      bool
		gotInitSize orchestrator.TerminalSize
		gotResize   orchestrator.TerminalSize
		gotBytes    [4]byte
		wasRaw      bool
	)
	wantBytes := [4]byte{0x03, 0x1c, 0x1a, 0x04}
	c.orch.OnExec = func(_ context.Context, _ orchestrator.ExecReplica, o orchestrator.ExecOptions) error {
		gotCmd = slices.Clone(o.Command)
		gotTTY = o.TTY

		cur, err := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
		if err != nil {
			return err
		}
		wasRaw = cur.Lflag&(unix.ECHO|unix.ICANON|unix.ISIG) == 0

		select {
		case gotInitSize = <-o.Resize:
		case <-time.After(time.Second):
			return errors.New("missing initial terminal size")
		}

		if err := unix.IoctlSetWinsize(int(slave.Fd()), unix.TIOCSWINSZ, &unix.Winsize{Row: 45, Col: 132}); err != nil {
			return err
		}
		p, _ := os.FindProcess(os.Getpid())
		_ = p.Signal(syscall.SIGWINCH)
		select {
		case gotResize = <-o.Resize:
		case <-time.After(time.Second):
			return errors.New("missing SIGWINCH resize")
		}

		_, _ = master.Write(wantBytes[:])
		if _, err := io.ReadFull(o.Stdin, gotBytes[:]); err != nil {
			return err
		}
		_, _ = io.WriteString(o.Stdout, "shell-ok\r\n")
		return nil
	}

	env := fakeEnvFor(c, home, nil)
	env.Stdin = slave
	env.Stdout = slave
	env.Stderr = slave
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec"}); err != nil {
		t.Fatalf("interactive exec: %v", err)
	}

	afterTermios, err := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
	if err != nil {
		t.Fatal(err)
	}
	slave.Close()
	master.Close()
	<-readDone

	if !gotTTY || !wasRaw {
		t.Errorf("gotTTY=%v wasRaw=%v, want true/true", gotTTY, wasRaw)
	}
	if !slices.Equal(gotCmd, defaultShellCommand) {
		t.Errorf("default shell cmd = %q, want %q", gotCmd, defaultShellCommand)
	}
	if gotInitSize != (orchestrator.TerminalSize{Width: 80, Height: 24}) {
		t.Errorf("initial size = %+v, want 80x24", gotInitSize)
	}
	if gotResize != (orchestrator.TerminalSize{Width: 132, Height: 45}) {
		t.Errorf("resize = %+v, want 132x45", gotResize)
	}
	if gotBytes != wantBytes {
		t.Errorf("raw control bytes = %x, want %x", gotBytes, wantBytes)
	}
	if afterTermios.Lflag != beforeTermios.Lflag {
		t.Errorf("termios not restored: before=%#x after=%#x", beforeTermios.Lflag, afterTermios.Lflag)
	}

	raw := rawOut.String()
	if !strings.Contains(raw, "Connecting to prod") {
		t.Errorf("expected transient Connecting to prod spinner in raw output")
	}
	cursorBack(t, raw)
	screen := screenOf(raw)
	if strings.Contains(screen, "Connecting to prod") {
		t.Errorf("transient spinner remained on screen:\n%s", screen)
	}
	if !strings.Contains(screen, "shell-ok") {
		t.Errorf("screen missing remote shell output:\n%s", screen)
	}
}

func TestExecRawModeRestoredOnErrorPanicAndSignalsAndNewlineHygiene(t *testing.T) {
	t.Setenv("TERM", "xterm-256color")
	t.Setenv("LC_ALL", "C.UTF-8")

	t.Run("non-ExitError writes leading CRLF and restores termios", func(t *testing.T) {
		c, home := execing(t)
		_, slave := openExecPTY(t, 80, 24)
		before, _ := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)

		var stderr bytes.Buffer
		c.orch.OnExec = func(_ context.Context, _ orchestrator.ExecReplica, _ orchestrator.ExecOptions) error {
			return errors.New("connection to web-1 ended before the command finished")
		}
		env := fakeEnvFor(c, home, nil)
		env.Stdin = slave
		env.Stdout = slave
		env.Stderr = &stderr
		err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "--", "sh"})
		if err == nil || !strings.Contains(err.Error(), "ended before the command finished") {
			t.Fatalf("err = %v", err)
		}
		if stderr.String() != "\r\n" {
			t.Errorf("stderr = %q, want leading \\r\\n", stderr.String())
		}
		after, _ := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
		if after.Lflag != before.Lflag {
			t.Errorf("termios not restored after error")
		}
	})

	t.Run("remote ExitError restores termios without CRLF", func(t *testing.T) {
		c, home := execing(t)
		_, slave := openExecPTY(t, 80, 24)
		before, _ := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)

		var stderr bytes.Buffer
		c.orch.OnExec = func(_ context.Context, _ orchestrator.ExecReplica, _ orchestrator.ExecOptions) error {
			return &orchestrator.ExitError{Code: 7}
		}
		env := fakeEnvFor(c, home, nil)
		env.Stdin = slave
		env.Stdout = slave
		env.Stderr = &stderr
		err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "--", "sh"})
		var exitErr *ExitError
		if !errors.As(err, &exitErr) || exitErr.Code != 7 || stderr.Len() != 0 {
			t.Fatalf("err=%v stderr=%q", err, stderr.String())
		}
		after, _ := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
		if after.Lflag != before.Lflag {
			t.Errorf("termios not restored after ExitError")
		}
	})

	t.Run("panic during Exec restores termios", func(t *testing.T) {
		c, home := execing(t)
		_, slave := openExecPTY(t, 80, 24)
		before, _ := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)

		c.orch.OnExec = func(_ context.Context, _ orchestrator.ExecReplica, _ orchestrator.ExecOptions) error {
			panic("boom")
		}
		env := fakeEnvFor(c, home, nil)
		env.Stdin = slave
		env.Stdout = slave
		env.Stderr = io.Discard
		func() {
			defer func() { _ = recover() }()
			_ = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "--", "sh"})
		}()
		after, _ := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
		if after.Lflag != before.Lflag {
			t.Errorf("termios not restored after panic")
		}
	})

	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP} {
		t.Run("external "+sig.String()+" restores termios immediately before Exec returns", func(t *testing.T) {
			c, home := execing(t)
			_, slave := openExecPTY(t, 80, 24)
			before, _ := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)

			started := make(chan struct{})
			var restoredBeforeReturn atomic.Bool
			c.orch.OnExec = func(ctx context.Context, _ orchestrator.ExecReplica, _ orchestrator.ExecOptions) error {
				close(started)
				<-ctx.Done()
				cur, err := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
				if err == nil && cur.Lflag == before.Lflag {
					restoredBeforeReturn.Store(true)
				}
				return context.Cause(ctx)
			}
			var stderr bytes.Buffer
			env := fakeEnvFor(c, home, nil)
			env.Stdin = slave
			env.Stdout = slave
			env.Stderr = &stderr
			done := make(chan error, 1)
			go func() {
				done <- New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "--", "sh"})
			}()
			<-started
			p, _ := os.FindProcess(os.Getpid())
			_ = p.Signal(sig)

			err := <-done
			var exitErr *ExitError
			if !errors.As(err, &exitErr) || exitErr.Code != 128+int(sig) || stderr.Len() != 0 {
				t.Fatalf("err=%v stderr=%q, want silent ExitError{%d}", err, stderr.String(), 128+int(sig))
			}
			if !restoredBeforeReturn.Load() {
				t.Errorf("termios was not restored by onFirst before OnExec returned")
			}
		})
	}

	t.Run("second signal during active TTY restores termios and invokes Exit", func(t *testing.T) {
		c, home := execing(t)
		_, slave := openExecPTY(t, 80, 24)
		before, _ := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)

		started := make(chan struct{})
		release := make(chan struct{})
		c.orch.OnExec = func(ctx context.Context, _ orchestrator.ExecReplica, _ orchestrator.ExecOptions) error {
			close(started)
			<-ctx.Done()
			<-release
			return context.Cause(ctx)
		}
		exited := make(chan int, 1)
		var restoredAtExit atomic.Bool
		env := fakeEnvFor(c, home, nil)
		env.Stdin = slave
		env.Stdout = slave
		env.Stderr = io.Discard
		env.Exit = func(code int) {
			cur, err := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
			if err == nil && cur.Lflag == before.Lflag {
				restoredAtExit.Store(true)
			}
			exited <- code
		}
		done := make(chan error, 1)
		go func() {
			done <- New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "--", "sh"})
		}()
		<-started
		p, _ := os.FindProcess(os.Getpid())
		_ = p.Signal(syscall.SIGINT)
		time.Sleep(30 * time.Millisecond)
		_ = p.Signal(syscall.SIGTERM)

		select {
		case code := <-exited:
			if code != 128+int(syscall.SIGTERM) {
				close(release)
				<-done
				t.Fatalf("second signal exit code = %d, want %d", code, 128+int(syscall.SIGTERM))
			}
			if !restoredAtExit.Load() {
				t.Errorf("termios not restored before env.Exit")
			}
		case <-time.After(3 * time.Second):
			close(release)
			<-done
			t.Fatal("second signal did not invoke env.Exit")
		}
		close(release)
		<-done
	})
}

func TestExecSpinnerFailInterruptAndTTYMatrix(t *testing.T) {
	t.Run("pre-upgrade failure leaves failed step and restores cursor", func(t *testing.T) {
		t.Setenv("TERM", "xterm-256color")
		t.Setenv("LC_ALL", "C.UTF-8")
		c, home := execing(t)
		c.orch.Fail("Exec", orchestrator.ErrNoApp)
		raw := onTerminal(t, func(tty *os.File, _ func() string) {
			env := fakeEnvFor(c, home, nil)
			env.Stdin = tty
			env.Stdout = tty
			env.Stderr = tty
			if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "--", "sh"}); err == nil {
				t.Errorf("expected ErrNoApp")
			}
		})
		cursorBack(t, raw)
		if screen := screenOf(raw); !strings.Contains(screen, "✗ Connecting to prod") {
			t.Errorf("expected failed step on screen, got:\n%s", screen)
		}
	})

	t.Run("dialNode failure leaves failed step and restores cursor", func(t *testing.T) {
		t.Setenv("TERM", "xterm-256color")
		t.Setenv("LC_ALL", "C.UTF-8")
		c, home := execing(t)
		c.hosts["root@h1"].unreachable = true
		raw := onTerminal(t, func(tty *os.File, _ func() string) {
			env := fakeEnvFor(c, home, nil)
			env.Stdin = tty
			env.Stdout = tty
			env.Stderr = tty
			if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "--", "sh"}); err == nil || !strings.Contains(err.Error(), "connecting to prod:") {
				t.Errorf("dial failure err = %v", err)
			}
		})
		cursorBack(t, raw)
		if screen := screenOf(raw); !strings.Contains(screen, "✗ Connecting to prod") {
			t.Errorf("expected failed step on screen, got:\n%s", screen)
		}
	})

	t.Run("TERM=dumb and non-UTF-8 locale stay silent on stderr", func(t *testing.T) {
		for name, envVars := range map[string][2]string{
			"TERM=dumb":     {"dumb", "C.UTF-8"},
			"non-UTF-8 C":   {"xterm-256color", "C"},
		} {
			t.Run(name, func(t *testing.T) {
				t.Setenv("TERM", envVars[0])
				t.Setenv("LC_ALL", envVars[1])
				t.Setenv("LC_CTYPE", "")
				t.Setenv("LANG", "")
				c, home := execing(t)
				raw := onTerminal(t, func(tty *os.File, _ func() string) {
					env := fakeEnvFor(c, home, nil)
					env.Stdin = tty
					env.Stdout = tty
					env.Stderr = tty
					if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "--", "sh"}); err != nil {
						t.Fatalf("exec: %v", err)
					}
				})
				if strings.Contains(raw, "Connecting to prod") {
					t.Errorf("%s printed spinner: %q", name, raw)
				}
			})
		}
	})

	t.Run("mixed stdin/stdout TTY matrix and --no-stdin", func(t *testing.T) {
		t.Setenv("TERM", "xterm-256color")
		t.Setenv("LC_ALL", "C.UTF-8")
		c, home := execing(t)
		_, slave := openExecPTY(t, 80, 24)
		before, _ := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)

		var gotTTY bool
		var gotResize <-chan orchestrator.TerminalSize
		var gotStdin io.Reader
		c.orch.OnExec = func(_ context.Context, _ orchestrator.ExecReplica, o orchestrator.ExecOptions) error {
			gotTTY = o.TTY
			gotResize = o.Resize
			gotStdin = o.Stdin
			return nil
		}

		env := fakeEnvFor(c, home, nil)
		env.Stdin = slave
		env.Stdout = &bytes.Buffer{}
		env.Stderr = &bytes.Buffer{}
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "--", "true"}); err != nil {
			t.Fatalf("stdin TTY stdout pipe: %v", err)
		}
		if gotTTY || gotResize != nil {
			t.Errorf("stdin TTY stdout pipe: tty=%v resize=%v", gotTTY, gotResize)
		}

		env.Stdin = strings.NewReader("")
		env.Stdout = slave
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "--", "true"}); err != nil {
			t.Fatalf("stdin pipe stdout TTY: %v", err)
		}
		if gotTTY || gotResize != nil {
			t.Errorf("stdin pipe stdout TTY: tty=%v resize=%v", gotTTY, gotResize)
		}

		env.Stdin = slave
		env.Stdout = slave
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "--no-stdin", "--", "true"}); err != nil {
			t.Fatalf("TTY --no-stdin: %v", err)
		}
		if !gotTTY || gotResize != nil || gotStdin != nil {
			t.Errorf("TTY --no-stdin: tty=%v resize=%v stdin=%v", gotTTY, gotResize, gotStdin)
		}

		env.Stdin = slave
		env.Stdout = &bytes.Buffer{}
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "--tty", "--", "true"}); err != nil {
			t.Fatalf("stdin TTY stdout pipe --tty: %v", err)
		}
		if !gotTTY || gotResize == nil {
			t.Errorf("stdin TTY stdout pipe --tty: tty=%v resize=%v", gotTTY, gotResize)
		}
		after, _ := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
		if after.Lflag != before.Lflag {
			t.Errorf("termios not restored after mixed TTY tests")
		}
	})

	t.Run("--no-tty disables TTY on a terminal and refuses omitted command", func(t *testing.T) {
		t.Setenv("TERM", "xterm-256color")
		t.Setenv("LC_ALL", "C.UTF-8")
		c, home := execing(t)
		raw := onTerminal(t, func(tty *os.File, _ func() string) {
			env := fakeEnvFor(c, home, nil)
			env.Stdin = tty
			env.Stdout = tty
			env.Stderr = tty
			if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "-T"}); err == nil || err.Error() != "give a command after --" {
				t.Errorf("exec -T without command: %v", err)
			}
			var gotTTY bool
			c.orch.OnExec = func(_ context.Context, _ orchestrator.ExecReplica, o orchestrator.ExecOptions) error {
				gotTTY = o.TTY
				return nil
			}
			if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "exec", "-T", "--", "true"}); err != nil {
				t.Fatalf("exec -T -- true: %v", err)
			}
			if gotTTY {
				t.Errorf("expected TTY=false under -T")
			}
		})
		if strings.Contains(raw, "Connecting to prod") {
			t.Errorf("-T printed spinner: %q", raw)
		}
	})

	t.Run("--tty on piped stdin allocates remote PTY without local raw mode or resize", func(t *testing.T) {
		c, home := execing(t)
		var gotTTY bool
		var gotResize <-chan orchestrator.TerminalSize
		c.orch.OnExec = func(_ context.Context, _ orchestrator.ExecReplica, o orchestrator.ExecOptions) error {
			gotTTY = o.TTY
			gotResize = o.Resize
			return nil
		}
		_, _, err := execOn(t.Context(), c, home, strings.NewReader("hi"), "--tty", "--", "sh")
		if err != nil {
			t.Fatalf("exec --tty on pipe: %v", err)
		}
		if !gotTTY || gotResize != nil {
			t.Errorf("gotTTY=%v gotResize=%v, want true/nil", gotTTY, gotResize)
		}

		_, _, err = execOn(t.Context(), c, home, strings.NewReader("hi"), "--tty", "--no-stdin")
		if err == nil || err.Error() != "give a command after --" {
			t.Errorf("exec --tty --no-stdin without command: %v", err)
		}
	})
}
