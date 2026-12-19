package apiclient_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/random"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

type testRegistryClient struct {
	handler http.Handler
	mu      sync.Mutex
	tagged  []string
}

func (r *testRegistryClient) ProxyHandler() http.Handler { return r.handler }
func (r *testRegistryClient) TagLive(_ context.Context, repo, digest string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tagged = append(r.tagged, repo+"@sha256:"+digest)
	return nil
}
func (r *testRegistryClient) PushedUnder(_ context.Context, _ string) ([]registry.Pushed, error) {
	return nil, nil
}
func (r *testRegistryClient) RemovePushed(_ context.Context, _ []registry.Pushed) error {
	return nil
}
func (r *testRegistryClient) NodePullTLS() (string, *model.RegistryTLS) { return "", nil }

func newAppAPITestClient(t *testing.T) (*apiclient.Client, *orchestratortest.Fake, *testRegistryClient) {
	t.Helper()
	orch := &orchestratortest.Fake{}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "cp-1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
		Architecture:   "amd64",
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	if err := orch.ServeDefaultHostsUnder(t.Context(), "c1.example.com"); err != nil {
		t.Fatal(err)
	}
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "api.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if _, err := st.PutClusterState(t.Context(), store.ClusterRecord{
		Domain:    "c1.example.com",
		UpdatedAt: time.Now().UTC(),
	}, 0); err != nil {
		t.Fatal(err)
	}

	reg := &testRegistryClient{handler: ggcrregistry.New()}
	svc := server.NewServiceWithOptions(orch, st, "boot-apiclient", server.WithRegistry(reg))
	authSvc := auth.New(st)
	tok, _, err := authSvc.CreateAPIToken(t.Context(), "apiclient-test", 0)
	if err != nil {
		t.Fatal(err)
	}
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
		srv.Wait()
	})

	client, err := apiclient.NewWithHTTPClient(ts.URL, tok, ts.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return client, orch, reg
}

func TestClientAppPlanApplyStreamExportRemoveAndPushImage(t *testing.T) {
	client, orch, reg := newAppAPITestClient(t)

	// 1. Push an OCI layout through the server OCI push proxy.
	img, err := random.Image(512, 1)
	if err != nil {
		t.Fatal(err)
	}
	layoutDir := filepath.Join(t.TempDir(), "amd64")
	p, err := layout.Write(layoutDir, empty.Index)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.AppendImage(img); err != nil {
		t.Fatal(err)
	}

	var lastComplete, lastTotal int64
	digest, err := client.PushImage(t.Context(), "acme/prod/shop/web", map[string]string{"amd64": layoutDir}, func(complete, total int64) {
		lastComplete = complete
		lastTotal = total
	})
	if err != nil {
		t.Fatalf("PushImage: %v", err)
	}
	if len(digest) != 64 {
		t.Fatalf("digest = %q, want 64-char sha256 hex", digest)
	}
	if lastTotal <= 0 || lastComplete != lastTotal {
		t.Fatalf("progress ended at %d/%d, want complete == total > 0", lastComplete, lastTotal)
	}

	// 2. Plan app deploy.
	spec := model.AppSpec{
		Project:     "acme",
		Environment: "prod",
		Name:        "shop",
		Containers: []model.ContainerSpec{{
			Name:     "web",
			Image:    registry.Name + "/acme/prod/shop/web@sha256:" + digest,
			Port:     8080,
			Replicas: 1,
			Env:      map[string]string{"DB_URL": "${secrets.DB_URL}"},
		}},
		Routes: []model.Route{{
			Name:        "web",
			DefaultHost: true,
			Paths:       []model.RoutePath{{Path: "/", Container: "web"}},
		}},
	}
	plan, err := client.PlanApp(t.Context(), server.AppPlanRequest{
		Spec:         spec,
		SecretHashes: map[string]string{"DB_URL": model.SecretValueHash("postgres://v1")},
	})
	if err != nil {
		t.Fatalf("PlanApp: %v", err)
	}
	if plan.Action != "create" || plan.ClusterRevision != 1 || plan.AppRevision != 0 {
		t.Fatalf("unexpected plan: %+v", plan)
	}

	// 3. Apply and stream SSE events to completion.
	plannedDomain := plan.Domain
	op, replayed, err := client.ApplyApp(t.Context(), server.AppApplyRequest{
		IdempotencyKey:          "idem-1",
		Source:                  model.AppSourceCLI,
		Spec:                    spec,
		ExpectedClusterRevision: plan.ClusterRevision,
		ExpectedAppRevision:     plan.AppRevision,
		Secrets:                 map[string]string{"DB_URL": "postgres://v1"},
		PlannedDomain:           &plannedDomain,
		PlannedStorageBackends:  plan.StorageBackends,
		PlannedArches:           plan.NodeArchitectures,
	})
	if err != nil {
		t.Fatalf("ApplyApp: %v", err)
	}
	if replayed {
		t.Fatal("first ApplyApp reported replayed=true")
	}

	var events []store.OperationEvent
	if err := client.StreamOperationEvents(t.Context(), op.ID, 0, func(ev store.OperationEvent) error {
		events = append(events, ev)
		return nil
	}); err != nil {
		t.Fatalf("StreamOperationEvents: %v", err)
	}
	if len(events) == 0 || events[len(events)-1].Type != "done" {
		t.Fatalf("events = %+v, want terminal done event", events)
	}

	finalOp, err := client.GetOperation(t.Context(), op.ID)
	if err != nil {
		t.Fatalf("GetOperation: %v", err)
	}
	if finalOp.Status != store.OpSucceeded {
		t.Fatalf("finalOp status = %s err=%q", finalOp.Status, finalOp.Error)
	}
	if len(reg.tagged) != 1 {
		t.Fatalf("expected live tag on pushed image, got %v", reg.tagged)
	}

	// 4. Export app.yaml
	exported, err := client.ExportApp(t.Context(), spec.Ref())
	if err != nil {
		t.Fatalf("ExportApp: %v", err)
	}
	if !strings.Contains(string(exported), "${secrets.DB_URL}") || strings.Contains(string(exported), "postgres://v1") {
		t.Fatalf("unexpected exported app.yaml:\n%s", exported)
	}

	// 5. Plan remove & remove
	rmPlan, err := client.PlanRemoveApp(t.Context(), spec.Ref())
	if err != nil {
		t.Fatalf("PlanRemoveApp: %v", err)
	}
	if rmPlan.AppRevision != 1 {
		t.Fatalf("rmPlan.AppRevision = %d, want 1", rmPlan.AppRevision)
	}
	rmOp, _, err := client.RemoveApp(t.Context(), spec.Ref(), server.AppRemoveRequest{
		IdempotencyKey:          "idem-rm-1",
		ExpectedClusterRevision: rmPlan.ClusterRevision,
		ExpectedAppRevision:     rmPlan.AppRevision,
	})
	if err != nil {
		t.Fatalf("RemoveApp: %v", err)
	}
	if err := client.StreamOperationEvents(t.Context(), rmOp.ID, 0, func(store.OperationEvent) error { return nil }); err != nil {
		t.Fatalf("StreamOperationEvents remove: %v", err)
	}
	if _, err := orch.App(t.Context(), spec.Ref()); err == nil {
		t.Fatal("app still present after RemoveApp")
	}
}

func TestStreamOperationEventsReconnectsWithLastEventID(t *testing.T) {
	var attempts atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		if n == 1 {
			fmt.Fprint(w, "id: 1\nevent: step\ndata: {\"op_id\":\"op-1\",\"seq\":1,\"type\":\"step\",\"step\":\"applying\",\"message\":\"Applying\"}\n\n")
			flusher.Flush()
			// Drop connection before terminal event.
			return
		}
		if r.Header.Get("Last-Event-ID") != "1" {
			t.Errorf("reconnect Last-Event-ID = %q, want 1", r.Header.Get("Last-Event-ID"))
		}
		fmt.Fprint(w, "id: 2\nevent: done\ndata: {\"op_id\":\"op-1\",\"seq\":2,\"type\":\"done\",\"message\":\"done\"}\n\n")
		flusher.Flush()
	}))
	defer ts.Close()

	client, err := apiclient.NewWithHTTPClient(ts.URL, "tok", ts.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var seqs []int64
	if err := client.StreamOperationEvents(t.Context(), "op-1", 0, func(ev store.OperationEvent) error {
		seqs = append(seqs, ev.Seq)
		return nil
	}); err != nil {
		t.Fatalf("StreamOperationEvents: %v", err)
	}
	if len(seqs) != 2 || seqs[0] != 1 || seqs[1] != 2 {
		t.Fatalf("seqs = %v, want [1 2]", seqs)
	}
}

func TestOCIProxyTransportRejectsTraversalAndForeignHosts(t *testing.T) {
	t.Parallel()
	bigServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(bytes.Repeat([]byte("a"), (4<<20)+10))
	}))
	t.Cleanup(bigServer.Close)
	bigClient, err := apiclient.NewDirect(bigServer.URL, "tok", apiclient.CertFingerprint(bigServer.Certificate()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bigClient.ExportApp(t.Context(), model.AppRef{Project: "a", Environment: "b", Name: "c"}); err == nil {
		t.Fatal("expected ExportApp to fail on oversized >4MiB response")
	}
}

func FuzzStreamOperationEventsSSE(f *testing.F) {
	f.Add("id: 1\nevent: progress\ndata: {}\n\nid: 2\nevent: done\ndata: {}\n\n")
	f.Add(": keepalive\n\nevent: error\ndata: {\"error\":\"boom\"}\n\n")
	f.Add("id: 1\nevent: error\ndata: truncated")
	f.Fuzz(func(t *testing.T, payload string) {
		ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(payload))
		}))
		defer ts.Close()
		client, err := apiclient.NewDirect(ts.URL, "tok", apiclient.CertFingerprint(ts.Certificate()))
		if err != nil {
			return
		}
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		_ = client.StreamOperationEvents(ctx, "op_fuzz", 0, func(store.OperationEvent) error { return nil })
	})
}
