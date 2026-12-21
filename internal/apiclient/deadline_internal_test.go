package apiclient

import (
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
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

func TestClusterLockSilenceWatchdogClosesLost(t *testing.T) {
	var deletes atomic.Int32
	holdDone := make(chan struct{})
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-silent\"}\n\n"))
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			select {
			case <-holdDone:
			case <-r.Context().Done():
			}
		case r.Method == http.MethodDelete:
			deletes.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer func() {
		close(holdDone)
		ts.Close()
	}()

	client, err := NewDirect(ts.URL, "tok", CertFingerprint(ts.Certificate()))
	if err != nil {
		t.Fatal(err)
	}
	client.lockSilenceTimeout = 100 * time.Millisecond

	lock, err := client.AcquireClusterLock(t.Context(), "cluster.remove")
	if err != nil {
		t.Fatalf("AcquireClusterLock: %v", err)
	}
	select {
	case <-lock.Lost():
	case <-time.After(2 * time.Second):
		t.Fatal("lock.Lost() did not close after keepalive silence timeout")
	}
	lock.Release()
	if got := deletes.Load(); got != 0 {
		t.Fatalf("DELETE count after silence timeout = %d, want 0", got)
	}
}

func TestClusterLockKeepaliveResetsSilenceWatchdog(t *testing.T) {
	var deletes atomic.Int32
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-ka\"}\n\n"))
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			tk := time.NewTicker(30 * time.Millisecond)
			defer tk.Stop()
			for {
				select {
				case <-r.Context().Done():
					return
				case <-tk.C:
					_, _ = w.Write([]byte(": keepalive\n\n"))
					if f, ok := w.(http.Flusher); ok {
						f.Flush()
					}
				}
			}
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/cluster/lock/hold-ka":
			deletes.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	client, err := NewDirect(ts.URL, "tok", CertFingerprint(ts.Certificate()))
	if err != nil {
		t.Fatal(err)
	}
	client.lockSilenceTimeout = 100 * time.Millisecond

	lock, err := client.AcquireClusterLock(t.Context(), "cluster.remove")
	if err != nil {
		t.Fatalf("AcquireClusterLock: %v", err)
	}
	select {
	case <-lock.Lost():
		t.Fatal("lock.Lost() closed despite periodic keepalives")
	case <-time.After(260 * time.Millisecond):
	}
	lock.Release()
	if got := deletes.Load(); got != 1 {
		t.Fatalf("DELETE count after keepalive hold + Release = %d, want 1", got)
	}
}
