package apiclient_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
)

func TestClusterPlanApplyAndExportClient(t *testing.T) {
	cl := &stubCluster{
		nodes: []model.NodeState{
			{Name: "cp-1", ControlPlane: true, Readiness: model.NodeReady, PublicAddress: "198.51.100.10"},
			{Name: "worker-1", Readiness: model.NodeReady},
		},
		state: model.ClusterState{Domain: "old.example.com"},
		caps:  orchestrator.Capabilities{MetricsServer: true},
	}

	ts, authSvc, pin := startTLSServer(t, cl)
	ctx := t.Context()

	loginClient, err := apiclient.NewDirect(ts.URL, "", pin)
	if err != nil {
		t.Fatalf("NewDirect: %v", err)
	}
	loginResp, err := loginClient.Login(ctx, server.LoginRequest{
		BootstrapToken: authSvc.IssueLoginToken(),
		Password:       "very-secure-test-password",
		TokenName:      "workstation",
	})
	if err != nil {
		t.Fatalf("Login: %v", err)
	}

	client, err := apiclient.NewDirect(ts.URL, loginResp.Token, pin)
	if err != nil {
		t.Fatalf("NewDirect(token): %v", err)
	}

	spec := server.ClusterDesiredSpec{
		Ref:    "prod",
		Domain: "apps.example.com",
		ACME:   model.ACMEConfig{Email: "ops@example.com"},
		Features: model.ClusterFeatures{
			MetricsServer: true,
		},
	}

	plan, err := client.PlanCluster(ctx, server.ClusterPlanRequest{Spec: spec})
	if err != nil {
		t.Fatalf("PlanCluster: %v", err)
	}
	if plan.Empty {
		t.Fatalf("expected non-empty plan, got %+v", plan)
	}

	op, replayed, err := client.ApplyCluster(ctx, server.ClusterApplyRequest{
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: plan.ClusterRevision,
		IdempotencyKey:          "apiclient-cluster-apply-1",
		Spec:                    spec,
	})
	if err != nil {
		t.Fatalf("ApplyCluster: %v", err)
	}
	if replayed {
		t.Fatalf("expected replayed=false on first apply")
	}
	op2, replayed2, err := client.ApplyCluster(ctx, server.ClusterApplyRequest{
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: plan.ClusterRevision,
		IdempotencyKey:          "apiclient-cluster-apply-1",
		Spec:                    spec,
	})
	if err != nil || !replayed2 || op2.ID != op.ID {
		t.Fatalf("idempotent replay = (%+v, replayed=%v, err=%v), want same op %s replayed=true", op2, replayed2, err, op.ID)
	}
	if err := client.StreamOperationEvents(ctx, op.ID, 0, func(ev store.OperationEvent) error {
		if ev.Type == "error" || ev.Type == "interrupted" {
			t.Fatalf("unexpected operation failure event: %s", ev.PayloadJSON)
		}
		return nil
	}); err != nil {
		t.Fatalf("StreamOperationEvents: %v", err)
	}

	_, _, err = client.ApplyCluster(ctx, server.ClusterApplyRequest{
		Source:                  model.AppSourceCLI,
		ExpectedClusterRevision: plan.ClusterRevision,
		IdempotencyKey:          "apiclient-cluster-apply-stale",
		Spec: server.ClusterDesiredSpec{
			Domain: "other.example.com",
		},
	})
	var apiErr *apiclient.StatusError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusConflict {
		t.Fatalf("stale revision error = %v, want 409 StatusError", err)
	}

	raw, err := client.ExportCluster(ctx)
	if err != nil {
		t.Fatalf("ExportCluster: %v", err)
	}
	exported, err := clusterdir.ParseCluster(raw)
	if err != nil {
		t.Fatalf("ParseCluster(exported): %v\n%s", err, raw)
	}
	if exported.Domain != "apps.example.com" || exported.ACME.Email != "ops@example.com" {
		t.Fatalf("exported cluster = %+v", exported)
	}
	if !exported.Features.MetricsServer {
		t.Fatalf("expected metrics_server=true in exported cluster")
	}
	if !strings.Contains(string(raw), "worker-1") {
		t.Fatalf("expected worker-1 in exported YAML:\n%s", raw)
	}
}

func TestExportClusterEnforcesSizeLimitAndCancelCause(t *testing.T) {
	oversized := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(bytes.Repeat([]byte("a"), 4*1024*1024+16))
	}))
	defer oversized.Close()

	pin := apiclient.CertFingerprint(oversized.Certificate())
	client, err := apiclient.NewDirect(oversized.URL, "tok", pin)
	if err != nil {
		t.Fatalf("NewDirect: %v", err)
	}
	if _, err := client.ExportCluster(t.Context()); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("oversized ExportCluster err = %v, want size limit error", err)
	}

	ctx, cancel := context.WithCancelCause(t.Context())
	wantCause := errors.New("export canceled by caller")
	stall := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("version: \"1.0\"\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		cancel(wantCause)
		<-r.Context().Done()
	}))
	defer stall.Close()

	stallClient, err := apiclient.NewDirect(stall.URL, "tok", apiclient.CertFingerprint(stall.Certificate()))
	if err != nil {
		t.Fatalf("NewDirect(stall): %v", err)
	}
	if _, err := stallClient.ExportCluster(ctx); !errors.Is(err, wantCause) {
		t.Fatalf("canceled ExportCluster err = %v, want %v", err, wantCause)
	}
}

func TestBootstrapClusterAndClusterStateSnapshotClient(t *testing.T) {
	cl := &stubCluster{
		nodes: []model.NodeState{
			{Name: "cp-1", ControlPlane: true, Readiness: model.NodeReady, Address: "10.0.0.2", PublicAddress: "198.51.100.10"},
		},
	}
	ts, authSvc, pin := startTLSServer(t, cl)
	ctx := t.Context()

	loginClient, err := apiclient.NewDirect(ts.URL, "", pin)
	if err != nil {
		t.Fatalf("NewDirect: %v", err)
	}
	loginResp, err := loginClient.Login(ctx, server.LoginRequest{
		BootstrapToken: authSvc.IssueLoginToken(),
		Password:       "very-secure-test-password",
		TokenName:      "workstation",
	})
	if err != nil {
		t.Fatalf("Login: %v", err)
	}
	client, err := apiclient.NewDirect(ts.URL, loginResp.Token, pin)
	if err != nil {
		t.Fatalf("NewDirect(token): %v", err)
	}

	emptySnap, err := client.ClusterStateSnapshot(ctx)
	if err != nil {
		t.Fatalf("ClusterStateSnapshot(empty): %v", err)
	}
	if emptySnap.ClusterState != nil || len(emptySnap.NodeRecords) != 0 {
		t.Fatalf("empty snapshot = %+v", emptySnap)
	}

	if err := client.BootstrapCluster(ctx, server.BootstrapClusterRequest{
		Ref:        "prod",
		Engine:     store.EngineSpec{Type: "k3s", Version: "v1.37.2+k3s1"},
		Components: map[string]string{"server": "v0.9.0", "zot": "v2.1.15"},
		ControlPlane: &server.BootstrapNode{
			Name:           "cp-1",
			PrivateAddress: "10.0.0.2",
			PublicAddress:  "198.51.100.10",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		},
	}); err != nil {
		t.Fatalf("BootstrapCluster: %v", err)
	}

	snap, err := client.ClusterStateSnapshot(ctx)
	if err != nil {
		t.Fatalf("ClusterStateSnapshot(seeded): %v", err)
	}
	if snap.ClusterState == nil || snap.ClusterState.Ref != "prod" || len(snap.NodeRecords) != 1 {
		t.Fatalf("seeded snapshot = %+v", snap)
	}

	err = client.BootstrapCluster(ctx, server.BootstrapClusterRequest{
		Ref:    "prod",
		Engine: store.EngineSpec{Type: "k3s", Version: "v1.30.0+k3s1"},
	})
	var apiErr *apiclient.StatusError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusBadRequest {
		t.Fatalf("BootstrapCluster(bad engine) = %v, want 400 StatusError", err)
	}

	unauthClient, err := apiclient.NewDirect(ts.URL, "invalid-token", pin)
	if err != nil {
		t.Fatal(err)
	}
	_, err = unauthClient.ClusterStateSnapshot(ctx)
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated ClusterStateSnapshot = %v, want 401 StatusError", err)
	}

	err = client.ReportDomainReady(ctx, "op-missing", server.DomainReadyRequest{Ready: true})
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusNotFound {
		t.Fatalf("ReportDomainReady(missing) = %v, want 404 StatusError", err)
	}
	err = unauthClient.ReportDomainReady(ctx, "op-missing", server.DomainReadyRequest{Ready: true})
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated ReportDomainReady = %v, want 401 StatusError", err)
	}
}

func TestReportDomainReadyRoundTripAndPartitions(t *testing.T) {
	var (
		gotMethod string
		gotPath   string
		gotBody   server.DomainReadyRequest
		hits      int
	)
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		gotMethod = r.Method
		gotPath = r.URL.EscapedPath()
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer ts.Close()

	pin := apiclient.CertFingerprint(ts.Certificate())
	client, err := apiclient.NewDirect(ts.URL, "tok", pin)
	if err != nil {
		t.Fatal(err)
	}

	wantReq := server.DomainReadyRequest{Ready: false, Error: "probe timed out"}
	if err := client.ReportDomainReady(t.Context(), "op 123+abc", wantReq); err != nil {
		t.Fatalf("ReportDomainReady 200 round-trip: %v", err)
	}
	if gotMethod != http.MethodPost || gotPath != "/api/v1/operations/op%20123+abc/domain-ready" || gotBody != wantReq {
		t.Fatalf("ReportDomainReady sent %s %s %+v, want POST /api/v1/operations/op%%20123+abc/domain-ready %+v", gotMethod, gotPath, gotBody, wantReq)
	}

	hitsBefore := hits
	for _, badID := range []string{"", "   ", ".", "..", "a/b", `a\b`} {
		if err := client.ReportDomainReady(t.Context(), badID, server.DomainReadyRequest{Ready: true}); err == nil {
			t.Errorf("ReportDomainReady(%q) succeeded, want error", badID)
		}
	}
	if hits != hitsBefore {
		t.Errorf("invalid opIDs issued %d HTTP requests, want 0", hits-hitsBefore)
	}

	cause := errors.New("caller canceled")
	cancelCtx, cancel := context.WithCancelCause(t.Context())
	cancel(cause)
	if err := client.ReportDomainReady(cancelCtx, "op-cancel", server.DomainReadyRequest{Ready: true}); !errors.Is(err, cause) {
		t.Errorf("canceled ReportDomainReady = %v, want %v", err, cause)
	}
}

func TestAcquireClusterLockLifecycleAndPartitions(t *testing.T) {
	t.Run("acquire, idempotent release, and SSE ordering", func(t *testing.T) {
		var deletes int
		releaseCh := make(chan struct{})
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("data:{\"id\":\"hold-1\"}\nevent:acquired\n\n"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				select {
				case <-releaseCh:
				case <-r.Context().Done():
				}
			case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/cluster/lock/hold-1":
				deletes++
				select {
				case <-releaseCh:
				default:
					close(releaseCh)
				}
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer ts.Close()

		pin := apiclient.CertFingerprint(ts.Certificate())
		client, err := apiclient.NewDirect(ts.URL, "tok", pin)
		if err != nil {
			t.Fatal(err)
		}
		lock, err := client.AcquireClusterLock(t.Context(), "cluster.remove")
		if err != nil {
			t.Fatalf("AcquireClusterLock: %v", err)
		}
		select {
		case <-lock.Lost():
			t.Fatal("lock.Lost() closed before release")
		default:
		}
		lock.Release()
		lock.Release()
		lock.Close()
		select {
		case <-lock.Lost():
			t.Fatal("clean Release/Close closed lock.Lost()")
		default:
		}
		if deletes != 1 {
			t.Fatalf("DELETE count = %d, want 1", deletes)
		}
	})

	t.Run("unexpected stream drop signals Lost and skips DELETE", func(t *testing.T) {
		var deletes int
		dropCh := make(chan struct{})
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-drop\"}\n\n"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				select {
				case <-dropCh:
				case <-r.Context().Done():
				}
			case r.Method == http.MethodDelete:
				deletes++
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
			t.Fatalf("AcquireClusterLock: %v", err)
		}
		close(dropCh)
		select {
		case <-lock.Lost():
		case <-time.After(3 * time.Second):
			t.Fatal("lock.Lost() did not close after server dropped SSE stream")
		}
		lock.Release()
		if deletes != 0 {
			t.Fatalf("DELETE count after lost stream = %d, want 0", deletes)
		}
	})

	t.Run("caller context cancel after acquire does not close Lost and still sends DELETE", func(t *testing.T) {
		var deletes int
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-cancel\"}\n\n"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				<-r.Context().Done()
			case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/cluster/lock/hold-cancel":
				deletes++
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
		acqCtx, cancelAcq := context.WithCancel(t.Context())
		lock, err := client.AcquireClusterLock(acqCtx, "cluster.remove")
		if err != nil {
			t.Fatalf("AcquireClusterLock: %v", err)
		}
		cancelAcq()
		select {
		case <-lock.Lost():
			t.Fatal("canceling caller acquire context closed lock.Lost()")
		case <-time.After(50 * time.Millisecond):
		}
		lock.Release()
		if deletes != 1 {
			t.Fatalf("DELETE count after caller cancel + Release = %d, want 1", deletes)
		}
	})

	t.Run("immediate Release after Lost never sends spurious DELETE", func(t *testing.T) {
		for range 50 {
			var deletes int
			dropCh := make(chan struct{})
			ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-race\"}\n\n"))
					if f, ok := w.(http.Flusher); ok {
						f.Flush()
					}
					<-dropCh
				case r.Method == http.MethodDelete:
					deletes++
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			client, err := apiclient.NewDirect(ts.URL, "tok", apiclient.CertFingerprint(ts.Certificate()))
			if err != nil {
				ts.Close()
				t.Fatal(err)
			}
			lock, err := client.AcquireClusterLock(t.Context(), "cluster.remove")
			if err != nil {
				ts.Close()
				t.Fatal(err)
			}
			close(dropCh)
			<-lock.Lost()
			lock.Release()
			ts.Close()
			if deletes != 0 {
				t.Fatalf("spurious DELETE sent after Lost closed: deletes=%d", deletes)
			}
		}
	})

	t.Run("error statuses and malformed SSE", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			status   int
			body     string
			wantCode int
		}{
			{"conflict 409", http.StatusConflict, `{"code":"lock_held","message":"busy"}`, http.StatusConflict},
			{"unavailable 503", http.StatusServiceUnavailable, `{"code":"service_unavailable","message":"shutting down"}`, http.StatusServiceUnavailable},
			{"empty hold id", http.StatusOK, "event: acquired\ndata: {}\n\n", 0},
			{"early EOF", http.StatusOK, "", 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if tc.status != http.StatusOK {
						w.Header().Set("Content-Type", "application/json")
					} else {
						w.Header().Set("Content-Type", "text/event-stream")
					}
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(tc.body))
				}))
				defer ts.Close()

				client, err := apiclient.NewDirect(ts.URL, "tok", apiclient.CertFingerprint(ts.Certificate()))
				if err != nil {
					t.Fatal(err)
				}
				lock, err := client.AcquireClusterLock(t.Context(), "cluster.remove")
				if lock != nil {
					lock.Close()
					t.Fatal("AcquireClusterLock returned non-nil lock on failure")
				}
				if err == nil {
					t.Fatal("AcquireClusterLock = nil, want error")
				}
				if tc.wantCode > 0 {
					var se *apiclient.StatusError
					if !errors.As(err, &se) || se.StatusCode != tc.wantCode {
						t.Fatalf("err = %v, want StatusError %d", err, tc.wantCode)
					}
				}
			})
		}
	})

	t.Run("confirm checks server ownership even while stream stays open", func(t *testing.T) {
		confirmStatus := http.StatusNoContent
		confirmBody := ""
		releaseCh := make(chan struct{})
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-confirm\"}\n\n"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				select {
				case <-releaseCh:
				case <-r.Context().Done():
				}
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock/hold-confirm/confirm":
				if confirmBody != "" {
					w.Header().Set("Content-Type", "application/json")
				}
				w.WriteHeader(confirmStatus)
				_, _ = w.Write([]byte(confirmBody))
			case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/cluster/lock/hold-confirm":
				select {
				case <-releaseCh:
				default:
					close(releaseCh)
				}
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer func() {
			select {
			case <-releaseCh:
			default:
				close(releaseCh)
			}
			ts.Close()
		}()

		client, err := apiclient.NewDirect(ts.URL, "tok", apiclient.CertFingerprint(ts.Certificate()))
		if err != nil {
			t.Fatal(err)
		}
		lock, err := client.AcquireClusterLock(t.Context(), "cluster.remove")
		if err != nil {
			t.Fatalf("AcquireClusterLock: %v", err)
		}
		defer lock.Close()

		if err := lock.Confirm(t.Context()); err != nil {
			t.Fatalf("Confirm(204) = %v, want nil", err)
		}

		confirmStatus = http.StatusServiceUnavailable
		confirmBody = `{"code":"service_unavailable","message":"busy"}`
		if err := lock.Confirm(t.Context()); err == nil || errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("Confirm(503) = %v, want non-ErrLockLost error", err)
		}

		confirmStatus = http.StatusConflict
		confirmBody = `{"code":"lock_lost","message":"cluster lock is no longer held"}`
		if err := lock.Confirm(t.Context()); !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("Confirm(409 lock_lost) = %v, want ErrLockLost", err)
		}
		select {
		case <-lock.Lost():
		case <-time.After(time.Second):
			t.Fatal("Lost() not closed after server reported lock_lost on Confirm")
		}
	})

	t.Run("confirm cancels promptly when lock stream drops mid-request", func(t *testing.T) {
		dropStream := make(chan struct{})
		confirmStarted := make(chan struct{})
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-hang\"}\n\n"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				select {
				case <-dropStream:
				case <-r.Context().Done():
				}
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock/hold-hang/confirm":
				close(confirmStarted)
				<-r.Context().Done()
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
			t.Fatalf("AcquireClusterLock: %v", err)
		}
		defer lock.Close()

		confirmErr := make(chan error, 1)
		go func() {
			confirmErr <- lock.Confirm(t.Context())
		}()
		<-confirmStarted
		close(dropStream)
		select {
		case err := <-confirmErr:
			if !errors.Is(err, orchestrator.ErrLockLost) {
				t.Fatalf("Confirm on mid-request stream drop = %v, want ErrLockLost", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Confirm hung instead of cancelling when lock stream dropped")
		}
	})

	t.Run("parent ctx ErrLockLost during Confirm does not close Lost or suppress Release DELETE", func(t *testing.T) {
		releaseCh := make(chan struct{})
		deleted := make(chan struct{}, 1)
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock":
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("event: acquired\ndata: {\"id\":\"hold-parent-lost\"}\n\n"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				select {
				case <-releaseCh:
				case <-r.Context().Done():
				}
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/lock/hold-parent-lost/confirm":
				<-r.Context().Done()
			case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/cluster/lock/hold-parent-lost":
				select {
				case deleted <- struct{}{}:
				default:
				}
				select {
				case <-releaseCh:
				default:
					close(releaseCh)
				}
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer func() {
			select {
			case <-releaseCh:
			default:
				close(releaseCh)
			}
			ts.Close()
		}()

		client, err := apiclient.NewDirect(ts.URL, "tok", apiclient.CertFingerprint(ts.Certificate()))
		if err != nil {
			t.Fatal(err)
		}
		lock, err := client.AcquireClusterLock(t.Context(), "cluster.remove")
		if err != nil {
			t.Fatalf("AcquireClusterLock: %v", err)
		}
		parentCtx, cancelParent := context.WithCancelCause(t.Context())
		cancelParent(orchestrator.ErrLockLost)
		if err := lock.Confirm(parentCtx); !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("Confirm(parent ErrLockLost) = %v, want ErrLockLost", err)
		}
		select {
		case <-lock.Lost():
			t.Fatal("Lost() was closed despite SSE stream staying open")
		default:
		}
		lock.Release()
		select {
		case <-deleted:
		case <-time.After(2 * time.Second):
			t.Fatal("Release() skipped DELETE after parent ctx ErrLockLost")
		}
	})
}
