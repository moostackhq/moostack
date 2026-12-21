package cli

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
)

func TestNodeLifecycleServerBackedCLIFlow(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, home := fakeProd(t)

	// Add comments to cluster.yaml to verify AST comment preservation.
	clusterPath := filepath.Join(home, "clusters", "default", "prod", "cluster.yaml")
	raw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	commented := "# Top cluster comment\n" + string(raw)
	if err := os.WriteFile(clusterPath, []byte(commented), 0o644); err != nil {
		t.Fatal(err)
	}
	commitClusterDir(t, home, "add cluster comment")

	// 1. Bootstrap control plane: pins CP SSH target & host_key into SQLite.
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	if c.stateStore == nil {
		t.Fatal("expected SQLite state store to be initialized after CP bootstrap")
	}
	cpRec, err := c.stateStore.GetNode(ctx, "node1")
	if err != nil {
		t.Fatalf("GetNode(node1) in SQLite: %v", err)
	}
	wantCPKey := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(c.hosts["root@h1"].key)))
	if cpRec.Target != "root@h1" || cpRec.HostKey != wantCPKey {
		t.Fatalf("SQLite CP SSH = (%q, %q), want (%q, %q)", cpRec.Target, cpRec.HostKey, "root@h1", wantCPKey)
	}

	// 2. Add worker via mooctl cluster node-add: preserves comments, shows SHA-256 host key,
	// uses expiring bootstrap token, revokes token on completion, pins SSH into SQLite.
	c.orch.calls = nil
	out := mustRun(t, c, home, "cluster", "node-add", "root@h2")
	fp2 := ssh.FingerprintSHA256(c.hosts["root@h2"].key)
	if !strings.Contains(out, "Host key: "+fp2) {
		t.Errorf("node-add output missing host key fingerprint %s:\n%s", fp2, out)
	}
	afterAddYAML, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(afterAddYAML), "# Top cluster comment") {
		t.Errorf("node-add lost top comment in cluster.yaml:\n%s", afterAddYAML)
	}
	if got := c.orch.made("CreateJoinToken"); len(got) != 1 {
		t.Errorf("CreateJoinToken calls = %v, want 1", got)
	}
	if got := c.orch.made("DeleteJoinToken"); len(got) != 1 {
		t.Errorf("DeleteJoinToken calls = %v, want 1 (revoked on completion)", got)
	}
	if got := c.orch.made("JoinNode"); !slices.Equal(got, []string{"JoinNode node2"}) {
		t.Errorf("JoinNode calls = %v, want [JoinNode node2]", got)
	}
	if got := c.orch.made("AddNode"); len(got) != 0 {
		t.Errorf("worker add must not call legacy AddNode, got %v", got)
	}
	w2Rec, err := c.stateStore.GetNode(ctx, "node2")
	if err != nil {
		t.Fatalf("GetNode(node2) in SQLite: %v", err)
	}
	wantW2Key := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(c.hosts["root@h2"].key)))
	if w2Rec.Target != "root@h2" || w2Rec.HostKey != wantW2Key {
		t.Fatalf("SQLite worker2 SSH = (%q, %q), want (%q, %q)", w2Rec.Target, w2Rec.HostKey, "root@h2", wantW2Key)
	}
	if toks := c.orch.Fake.JoinTokens(); len(toks) != 0 {
		t.Errorf("expected all bootstrap tokens deleted after join, remaining=%v", toks)
	}

	// 3. Remove worker with local volumes: refused without --lose-volumes, succeeds with --lose-volumes
	// in safe ordering (DrainNode -> local SSH Uninstall -> DeleteNode -> deleted from SQLite).
	c.orch.Fake.Volumes = map[string][]string{"node2": {"app-data"}}
	if _, err := onFake(t, c, home, "cluster", "node-remove", "-y", "node2"); err == nil || !strings.Contains(err.Error(), "app-data") || !strings.Contains(err.Error(), "--lose-volumes") {
		t.Fatalf("node-remove with local volumes = %v, want volume loss refusal", err)
	}
	c.orch.calls = nil
	mustRun(t, c, home, "cluster", "node-remove", "--lose-volumes", "node2")
	var rmOrder []string
	for _, call := range c.orch.calls {
		if strings.HasPrefix(call, "DrainNode ") || strings.HasPrefix(call, "Uninstall ") || strings.HasPrefix(call, "DeleteNode ") {
			rmOrder = append(rmOrder, call)
		}
	}
	wantRmOrder := []string{"DrainNode node2", "Uninstall node2", "DeleteNode node2"}
	if !slices.Equal(rmOrder, wantRmOrder) {
		t.Errorf("safe removal order = %v, want %v", rmOrder, wantRmOrder)
	}
	if _, err := c.stateStore.GetNode(ctx, "node2"); err != store.ErrNotFound {
		t.Errorf("GetNode(node2) after removal = %v, want store.ErrNotFound", err)
	}
	afterRmYAML, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(afterRmYAML), "# Top cluster comment") {
		t.Errorf("node-remove lost top comment in cluster.yaml:\n%s", afterRmYAML)
	}

	// 4. UI-enrolled worker (Managed=true, Target="") still running: refused without --unreachable;
	// succeeds once stopped (NotReady).
	c.nodes["ui-worker"] = fakeClusterNode{ip: "10.0.0.9", arch: "amd64"}
	c.orch.sync()
	if err := c.stateStore.UpsertNode(ctx, store.NodeRecord{
		Name:           "ui-worker",
		PrivateAddress: "10.0.0.9",
		Architecture:   "amd64",
		Status:         store.NodeStatusActive,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := onFake(t, c, home, "cluster", "node-remove", "-y", "ui-worker"); err == nil || !strings.Contains(err.Error(), "has no SSH target and is still running") {
		t.Fatalf("node-remove of live UI-enrolled node = %v, want refusal preventing self-re-registration", err)
	}
	// Mark ui-worker NotReady (simulating host uninstall completed) -> second run removes cleanly
	// without emitting a false stray-node leftover warning.
	c.orch.Fake.SetNodeNotReady("ui-worker", true)
	notReady := c.nodes["ui-worker"]
	nr := model.NodeNotReady
	notReady.readiness = &nr
	c.nodes["ui-worker"] = notReady
	rmUIOut := mustRun(t, c, home, "cluster", "node-remove", "ui-worker")
	if strings.Contains(rmUIOut, "wasn't uninstalled") {
		t.Errorf("clean removal of stopped UI-enrolled worker emitted false leftover warning:\n%s", rmUIOut)
	}
	if _, err := c.stateStore.GetNode(ctx, "ui-worker"); err != store.ErrNotFound {
		t.Errorf("GetNode(ui-worker) after removal = %v, want store.ErrNotFound", err)
	}

	// 5. Failed worker join revokes bootstrap token and rolls back cleanly.
	c.host("root@h3", "10.0.0.4").failStart = true
	c.orch.calls = nil
	if _, err := onFake(t, c, home, "cluster", "node-add", "-y", "root@h3"); err == nil {
		t.Fatal("node-add with failStart succeeded, want error")
	}
	if toks := c.orch.Fake.JoinTokens(); len(toks) != 0 {
		t.Errorf("expected failed join to revoke bootstrap token, remaining=%v", toks)
	}
}

func TestRemoveNodeRetriesTransientTransportWithSameIdempotencyKey(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var keys []string
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/nodes/node2":
			var req server.RemoveNodeRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			keys = append(keys, req.IdempotencyKey)
			attempt := len(keys)
			mu.Unlock()
			if attempt == 1 {
				if hj, ok := w.(http.Hijacker); ok {
					if conn, _, err := hj.Hijack(); err == nil {
						_ = conn.Close()
						return
					}
				}
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(store.Operation{ID: "op-rm-1", Status: store.OpRunning})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/operations/op-rm-1/events":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("id: 1\nevent: done\ndata: {\"status\":\"succeeded\"}\n\n"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	client, err := apiclient.NewDirect(ts.URL, "tok", apiclient.CertFingerprint(ts.Certificate()))
	if err != nil {
		t.Fatal(err)
	}
	lc := &cliClusterNodeClient{client: client}
	if err := lc.RemoveNode(t.Context(), "node2", 1, false, true, "res-1", false, nil); err != nil {
		t.Fatalf("RemoveNode after transient transport error = %v, want nil", err)
	}
	mu.Lock()
	gotKeys := slices.Clone(keys)
	mu.Unlock()
	if len(gotKeys) != 2 || gotKeys[0] == "" || gotKeys[0] != gotKeys[1] {
		t.Fatalf("RemoveNode retry idempotency keys = %v, want 2 identical non-empty keys", gotKeys)
	}
}

func TestCLIAdapterForwardsBeginNodeUninstallFlagsAndMapsUpgradeLockErrors(t *testing.T) {
	t.Parallel()
	var (
		mu       sync.Mutex
		beginReq server.BeginNodeUninstallRequest
	)
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/nodes/node2/begin-uninstall":
			var req server.BeginNodeUninstallRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			beginReq = req
			mu.Unlock()
			if !req.LoseVolumes {
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code":    "node_has_volumes",
					"error":   "node2 holds local volumes",
					"volumes": []string{"pvc-db"},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(server.BeginNodeUninstallResponse{
				Node:            "node2",
				Status:          store.NodeStatusUninstalling,
				ClusterRevision: 7,
				ReservationID:   "res-7",
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/upgrade-lock":
			_ = json.NewEncoder(w).Encode(server.UpgradeLockResponse{
				OperationID: "op-upg-1",
				Token:       "tok-1",
				ExpiresAt:   time.Now().UTC().Add(3 * time.Minute),
				TTLSeconds:  180,
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/upgrade-lock/op-upg-1/renew":
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code":  "lock_lost",
				"error": "upgrade lock is no longer held",
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/cluster/upgrade-lock/op-upg-1":
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code":  "lock_not_owned",
				"error": "operation lock not owned",
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	client, err := apiclient.NewDirect(ts.URL, "tok", apiclient.CertFingerprint(ts.Certificate()))
	if err != nil {
		t.Fatal(err)
	}
	lc := &cliClusterNodeClient{client: client}

	_, _, volErr := lc.BeginNodeUninstall(t.Context(), "node2", 5, "root@h2", "ssh-ed25519 AAAA", "10.0.0.3", true, false)
	var held *orchestrator.VolumesError
	if !errors.As(volErr, &held) || held.Node != "node2" || !slices.Equal(held.Volumes, []string{"pvc-db"}) {
		t.Fatalf("BeginNodeUninstall(loseVolumes=false) = %v, want VolumesError{node2, [pvc-db]}", volErr)
	}
	mu.Lock()
	gotReq := beginReq
	mu.Unlock()
	if !gotReq.Force || gotReq.LoseVolumes || gotReq.ExpectedClusterRevision != 5 || gotReq.ExpectedTarget != "root@h2" {
		t.Fatalf("BeginNodeUninstall forwarded %+v, want Force=true LoseVolumes=false rev=5", gotReq)
	}

	rev, tok, err := lc.BeginNodeUninstall(t.Context(), "node2", 5, "root@h2", "ssh-ed25519 AAAA", "10.0.0.3", true, true)
	if err != nil || rev != 7 || tok != "res-7" {
		t.Fatalf("BeginNodeUninstall(loseVolumes=true) = (%d, %q, %v), want (7, res-7, nil)", rev, tok, err)
	}
	mu.Lock()
	gotReq2 := beginReq
	mu.Unlock()
	if !gotReq2.Force || !gotReq2.LoseVolumes {
		t.Fatalf("BeginNodeUninstall(2) forwarded %+v, want Force=true LoseVolumes=true", gotReq2)
	}

	res, err := lc.AcquireUpgradeLock(t.Context(), "cluster.upgrade", 5*time.Minute)
	if err != nil || res.OperationID != "op-upg-1" || res.TTL != 3*time.Minute {
		t.Fatalf("AcquireUpgradeLock = (%+v, %v), want op-upg-1 TTL=3m", res, err)
	}
	if _, err := lc.RenewUpgradeLock(t.Context(), "op-upg-1", "tok-1", 5*time.Minute); !errors.Is(err, orchestrator.ErrLockLost) {
		t.Fatalf("RenewUpgradeLock(lock_lost) = %v, want ErrLockLost", err)
	}
	if err := lc.ReleaseUpgradeLock(t.Context(), "op-upg-1", "tok-1", false, ""); !errors.Is(err, orchestrator.ErrLockLost) {
		t.Fatalf("ReleaseUpgradeLock(lock_not_owned) = %v, want ErrLockLost", err)
	}
}
