package apiclient

import (
	"net"
	"testing"
	"time"
)

func TestDeadlineConnDoesNotKillIdleConnAfterCompletedWrite(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()

	dc := newDeadlineConn(a)
	doneRead := make(chan []byte, 1)
	go func() {
		buf := make([]byte, 16)
		n, _ := b.Read(buf)
		doneRead <- buf[:n]
	}()

	if err := dc.SetWriteDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := dc.Write([]byte("ping")); err != nil {
		t.Fatalf("first write: %v", err)
	}
	if got := string(<-doneRead); got != "ping" {
		t.Fatalf("read = %q, want ping", got)
	}

	time.Sleep(100 * time.Millisecond)

	if err := dc.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	go func() {
		buf := make([]byte, 16)
		n, _ := b.Read(buf)
		doneRead <- buf[:n]
	}()
	if _, err := dc.Write([]byte("pong")); err != nil {
		t.Fatalf("write after idle deadline passed: %v", err)
	}
	if got := string(<-doneRead); got != "pong" {
		t.Fatalf("second read = %q, want pong", got)
	}
}
