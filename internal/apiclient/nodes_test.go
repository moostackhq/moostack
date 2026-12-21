package apiclient_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func TestNodeLifecycleClientRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	orch := &orchestratortest.Fake{}
	orch.PutLiveNode(model.Node{Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.1.2"), Architecture: "amd64", MemoryMiB: 2048})
	orch.SetServerTLSCA("-----BEGIN CERTIFICATE-----\nCA\n-----END CERTIFICATE-----\n")

	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "server.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.UpsertNode(ctx, store.NodeRecord{Name: "node1", ControlPlane: true, PrivateAddress: "10.0.1.2", Status: store.NodeStatusActive}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutClusterState(ctx, store.ClusterRecord{Ref: "demo", Engine: store.EngineSpec{Type: "k3s", Version: "v1.37.2+k3s1"}, Source: model.AppSourceCLI}, 0); err != nil {
		t.Fatal(err)
	}
	svc := server.NewServiceWithBootID(orch, st, "boot-client-nodes")
	defer svc.Shutdown(context.Background())
	authSvc := auth.New(st)
	tok, _, err := authSvc.CreateAPIToken(ctx, "cli", 0)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewTLSServer(server.New(svc, authSvc))
	defer ts.Close()
	pin := apiclient.CertFingerprint(ts.Certificate())
	client, err := apiclient.NewDirect(ts.URL, tok, pin)
	if err != nil {
		t.Fatal(err)
	}

	created, err := client.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "node2"})
	if err != nil {
		t.Fatalf("CreateJoinToken: %v", err)
	}
	if _, err := client.PrepareNodeJoin(ctx, created.ID, created.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
		Name: "node2", PrivateAddress: "10.0.1.3", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048, Mode: "cli",
	}); err != nil {
		t.Fatalf("PrepareNodeJoin: %v", err)
	}
	orch.PutLiveNode(model.Node{Name: "node2", PrivateAddress: netip.MustParseAddr("10.0.1.3"), Architecture: "amd64", MemoryMiB: 2048})
	var progressEvents []orchestrator.Progress
	rec, err := client.CompleteNodeJoinStream(ctx, created.ID, created.Bundle.JoinSecret, func(p orchestrator.Progress) {
		progressEvents = append(progressEvents, p)
	})
	if err != nil || rec.Name != "node2" {
		t.Fatalf("CompleteNodeJoinStream = (%+v, %v)", rec, err)
	}
	if len(progressEvents) == 0 {
		t.Fatal("expected SSE progress events from CompleteNodeJoinStream")
	}

	// ListJoinTokens, RevokeJoinToken, FailNodeJoin, SyncNodeSSH, CancelNodeRemove, and Volumes error decoding.
	jtRevoke, err := client.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "node-rev"})
	if err != nil {
		t.Fatalf("CreateJoinToken(rev): %v", err)
	}
	toks, err := client.ListJoinTokens(ctx)
	if err != nil || len(toks) < 2 {
		t.Fatalf("ListJoinTokens = (%d, %v), want >= 2", len(toks), err)
	}
	if err := client.RevokeJoinToken(ctx, jtRevoke.ID); err != nil {
		t.Fatalf("RevokeJoinToken: %v", err)
	}
	jtFail, err := client.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "node-fail"})
	if err != nil {
		t.Fatalf("CreateJoinToken(fail): %v", err)
	}
	if err := client.FailNodeJoin(ctx, jtFail.ID, jtFail.Bundle.JoinSecret, "unit fail"); err != nil {
		t.Fatalf("FailNodeJoin: %v", err)
	}

	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.SyncNodeSSH(ctx, "node2", server.SyncNodeSSHRequest{
		Target:  "root@10.0.1.3",
		HostKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub))),
	}); err != nil {
		t.Fatalf("SyncNodeSSH: %v", err)
	}

	overview, err := client.NodesOverview(ctx)
	if err != nil || len(overview.Nodes) != 2 {
		t.Fatalf("NodesOverview = (%+v, %v)", overview, err)
	}

	// Drain with local volumes returns StatusError with Volumes populated.
	orch.Volumes = map[string][]string{"node2": {"pvc-db"}}
	_, _, volErr := client.DrainNode(ctx, "node2", server.DrainNodeRequest{ExpectedClusterRevision: overview.ClusterRevision})
	var se *apiclient.StatusError
	if !errors.As(volErr, &se) || se.Code != "node_has_volumes" || len(se.Volumes) != 1 || se.Volumes[0] != "pvc-db" {
		t.Fatalf("DrainNode with volumes = %v, want StatusError{Code:node_has_volumes, Volumes:[pvc-db]}", volErr)
	}
	orch.Volumes = nil

	drainOp, _, err := client.DrainNode(ctx, "node2", server.DrainNodeRequest{ExpectedClusterRevision: overview.ClusterRevision})
	if err != nil {
		t.Fatalf("DrainNode: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		op, _ := client.GetOperation(ctx, drainOp.ID)
		if op.Status.Terminal() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	overviewAfterDrain, err := client.NodesOverview(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CancelNodeRemove(ctx, "node2", server.CancelNodeRemoveRequest{ExpectedClusterRevision: overviewAfterDrain.ClusterRevision}); err != nil {
		t.Fatalf("CancelNodeRemove: %v", err)
	}
	overviewAfterCancel, err := client.NodesOverview(ctx)
	if err != nil {
		t.Fatal(err)
	}
	drainOp2, _, err := client.DrainNode(ctx, "node2", server.DrainNodeRequest{ExpectedClusterRevision: overviewAfterCancel.ClusterRevision})
	if err != nil {
		t.Fatalf("second DrainNode: %v", err)
	}
	for time.Now().Before(deadline) {
		op, _ := client.GetOperation(ctx, drainOp2.ID)
		if op.Status.Terminal() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	overview2, err := client.NodesOverview(ctx)
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.BeginNodeUninstall(ctx, "node2", server.BeginNodeUninstallRequest{ExpectedClusterRevision: overview2.ClusterRevision})
	if err != nil {
		t.Fatalf("BeginNodeUninstall: %v", err)
	}
	rmOp, _, err := client.RemoveNode(ctx, "node2", server.RemoveNodeRequest{ExpectedClusterRevision: res.ClusterRevision, Uninstalled: true, UninstallToken: res.ReservationID})
	if err != nil {
		t.Fatalf("RemoveNode: %v", err)
	}
	for time.Now().Before(deadline) {
		op, _ := client.GetOperation(ctx, rmOp.ID)
		if op.Status == store.OpSucceeded {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("RemoveNode operation did not succeed")
}

func TestCompleteNodeJoinStreamToleratesPostDoneReset(t *testing.T) {
	t.Parallel()
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("event: done\ndata: {\"name\":\"node2\"}\n\n"))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
			}
		}
	}))
	defer ts.Close()
	client, err := apiclient.NewDirect(ts.URL, "tok", apiclient.CertFingerprint(ts.Certificate()))
	if err != nil {
		t.Fatal(err)
	}
	rec, err := client.CompleteNodeJoinStream(t.Context(), "jt1", "sec", nil)
	if err != nil || rec.Name != "node2" {
		t.Fatalf("CompleteNodeJoinStream after post-done reset = (%+v, %v), want node2 with nil err", rec, err)
	}
}

func TestClusterLockConfirmNegotiationAndMidStream404FailsClosed(t *testing.T) {
	t.Parallel()

	t.Run("advertised confirm=true treats 404 as fatal", func(t *testing.T) {
		t.Parallel()
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "event: acquired\ndata: {\"id\":\"lk-adv\",\"confirm\":true}\n\n")
				w.(http.Flusher).Flush()
				<-r.Context().Done()
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock/lk-adv/confirm":
				w.WriteHeader(http.StatusNotFound)
			case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/cluster/lock/lk-adv":
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer ts.Close()
		client, err := apiclient.NewDirect(ts.URL, "tok", apiclient.CertFingerprint(ts.Certificate()))
		if err != nil {
			t.Fatal(err)
		}
		lock, err := client.AcquireClusterLock(t.Context(), "cluster.remove")
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Close()
		if err := lock.Confirm(t.Context()); err == nil {
			t.Fatal("Confirm returned nil on 404 after server advertised confirm=true, want error")
		}
	})

	t.Run("204 then 404 fails closed without confirm advertisement", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int32
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "event: acquired\ndata: {\"id\":\"lk-204-404\"}\n\n")
				w.(http.Flusher).Flush()
				<-r.Context().Done()
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock/lk-204-404/confirm":
				if calls.Add(1) == 1 {
					w.WriteHeader(http.StatusNoContent)
					return
				}
				w.WriteHeader(http.StatusNotFound)
			case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/cluster/lock/lk-204-404":
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer ts.Close()
		client, err := apiclient.NewDirect(ts.URL, "tok", apiclient.CertFingerprint(ts.Certificate()))
		if err != nil {
			t.Fatal(err)
		}
		lock, err := client.AcquireClusterLock(t.Context(), "cluster.remove")
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Close()
		if err := lock.Confirm(t.Context()); err != nil {
			t.Fatalf("first Confirm(204) = %v, want nil", err)
		}
		if err := lock.Confirm(t.Context()); err == nil {
			t.Fatal("second Confirm(404 after 204) = nil, want error (lock lost)")
		}
	})

	t.Run("genuinely older server without confirm flag caches unsupported on first 404 but fails closed if stream drops", func(t *testing.T) {
		t.Parallel()
		dropStream := make(chan struct{})
		var calls atomic.Int32
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "event: acquired\ndata: {\"id\":\"lk-legacy\"}\n\n")
				w.(http.Flusher).Flush()
				select {
				case <-dropStream:
				case <-r.Context().Done():
				}
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock/lk-legacy/confirm":
				calls.Add(1)
				w.WriteHeader(http.StatusNotFound)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer ts.Close()
		client, err := apiclient.NewDirect(ts.URL, "tok", apiclient.CertFingerprint(ts.Certificate()))
		if err != nil {
			t.Fatal(err)
		}
		lock, err := client.AcquireClusterLock(t.Context(), "cluster.remove")
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Close()
		if err := lock.Confirm(t.Context()); err != nil {
			t.Fatalf("first legacy Confirm(404) = %v, want nil", err)
		}
		if err := lock.Confirm(t.Context()); err != nil {
			t.Fatalf("second legacy Confirm = %v, want nil", err)
		}
		if calls.Load() != 1 {
			t.Fatalf("legacy confirm probes = %d, want 1", calls.Load())
		}
		close(dropStream)
		select {
		case <-lock.Lost():
		case <-time.After(3 * time.Second):
			t.Fatal("lock.Lost() did not close when SSE stream dropped")
		}
		if err := lock.Confirm(t.Context()); !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("Confirm after dropped SSE stream = %v, want ErrLockLost", err)
		}
	})
}
