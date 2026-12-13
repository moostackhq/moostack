//go:build linux

package terminal

import (
	"fmt"
	"os"
	"runtime"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func openTestPTY(t *testing.T, cols, rows uint16) (master, slave *os.File) {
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

func TestEnterRawDisablesEchoCanonicalIsigAndRestoresIdempotently(t *testing.T) {
	_, slave := openTestPTY(t, 80, 24)
	before, err := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
	if err != nil {
		t.Fatal(err)
	}

	restore, err := EnterRaw(slave)
	if err != nil {
		t.Fatalf("EnterRaw: %v", err)
	}
	during, err := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
	if err != nil {
		t.Fatal(err)
	}
	if during.Lflag&(unix.ECHO|unix.ICANON|unix.ISIG) != 0 {
		t.Errorf("raw mode kept Lflag bits: %#x", during.Lflag)
	}

	restore()
	restore()

	after, err := unix.IoctlGetTermios(int(slave.Fd()), unix.TCGETS)
	if err != nil {
		t.Fatal(err)
	}
	if after.Lflag != before.Lflag || after.Iflag != before.Iflag || after.Oflag != before.Oflag {
		t.Errorf("termios not restored: before=%+v after=%+v", before, after)
	}

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	if _, err := EnterRaw(r); err == nil {
		t.Errorf("EnterRaw on pipe returned nil error")
	}
}

func TestWatchResizePrimesInitialSizeCoalescesDropOldestAndStopsCleanly(t *testing.T) {
	_, slave := openTestPTY(t, 90, 30)

	sizes, stop := WatchResize(slave)
	select {
	case got := <-sizes:
		if got != (Size{Width: 90, Height: 30}) {
			t.Fatalf("initial size = %+v, want 90x30", got)
		}
	case <-time.After(time.Second):
		t.Fatal("missing initial size")
	}

	p, _ := os.FindProcess(os.Getpid())
	if err := unix.IoctlSetWinsize(int(slave.Fd()), unix.TIOCSWINSZ, &unix.Winsize{Row: 40, Col: 120}); err != nil {
		t.Fatal(err)
	}
	_ = p.Signal(syscall.SIGWINCH)
	deadline := time.Now().Add(time.Second)
	for len(sizes) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if len(sizes) != 1 {
		t.Fatalf("expected 1 queued resize before overwrite, got %d", len(sizes))
	}

	if err := unix.IoctlSetWinsize(int(slave.Fd()), unix.TIOCSWINSZ, &unix.Winsize{Row: 50, Col: 160}); err != nil {
		t.Fatal(err)
	}
	_ = p.Signal(syscall.SIGWINCH)
	time.Sleep(50 * time.Millisecond)

	select {
	case first := <-sizes:
		if first != (Size{Width: 160, Height: 50}) {
			t.Fatalf("first received resize = %+v, want latest 160x50 (drop-oldest failed)", first)
		}
	case <-time.After(time.Second):
		t.Fatal("missing coalesced resize")
	}

	stop()
	stop()
	if _, ok := <-sizes; ok {
		t.Fatal("sizes channel remained open after stop")
	}

	_, zeroSlave := openTestPTY(t, 0, 0)
	zeroSizes, stopZero := WatchResize(zeroSlave)
	select {
	case got := <-zeroSizes:
		t.Errorf("zero-sized PTY sent %+v, want nothing", got)
	default:
	}
	stopZero()

	before := runtime.NumGoroutine()
	for range 10 {
		_, s := WatchResize(slave)
		s()
	}
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("goroutines grew from %d to %d after WatchResize stop", before, runtime.NumGoroutine())
}
