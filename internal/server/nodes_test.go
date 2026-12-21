package server_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func newNodeTestEnv(t *testing.T) (*httptest.Server, *server.Service, *orchestratortest.Fake, *sqlite.Store, string) {
	t.Helper()
	ctx := t.Context()
	orch := &orchestratortest.Fake{}
	orch.PutLiveNode(model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.1.2"),
		Interface:      "enp0s5",
		Architecture:   "amd64",
		MemoryMiB:      2048,
	})
	orch.SetServerTLSCA("-----BEGIN CERTIFICATE-----\nPRIVATE-CLUSTER-CA\n-----END CERTIFICATE-----\n")

	pki, err := registry.GeneratePKI(netip.MustParseAddr("10.0.1.2"))
	if err != nil {
		t.Fatal(err)
	}
	regClient, err := server.NewRegistryClientWithNodeTLS(
		"10.0.1.2:5000",
		registry.TLS{CACert: pki.CACert, ClientCert: pki.AdminCert, ClientKey: pki.AdminKey},
		&model.RegistryTLS{CACert: pki.CACert, ClientCert: pki.NodeCert, ClientKey: pki.NodeKey},
	)
	if err != nil {
		t.Fatal(err)
	}

	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "server.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if err := st.UpsertNode(ctx, store.NodeRecord{
		Name:           "node1",
		ControlPlane:   true,
		Target:         "root@10.0.1.2",
		HostKey:        "ssh-ed25519 AAAAcp",
		PrivateAddress: "10.0.1.2",
		Interface:      "enp0s5",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		Status:         store.NodeStatusActive,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutClusterState(ctx, store.ClusterRecord{
		Ref:    "demo",
		Engine: store.EngineSpec{Type: "k3s", Version: "v1.37.2+k3s1"},
		Source: model.AppSourceCLI,
	}, 0); err != nil {
		t.Fatal(err)
	}

	svc := server.NewServiceWithOptions(orch, st, "boot-node-test", server.WithRegistry(regClient))
	t.Cleanup(func() { svc.Shutdown(context.Background()) })
	authSvc := auth.New(st)
	plainTok, _, err := authSvc.CreateAPIToken(ctx, "test", 0)
	if err != nil {
		t.Fatal(err)
	}
	srv := server.New(svc, authSvc)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return ts, svc, orch, st, plainTok
}

func doJSONReq(t *testing.T, ts *httptest.Server, method, path, token string, body any) (*http.Response, []byte) {
	t.Helper()
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, ts.URL+path, r)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	data, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, data
}

func waitNodeOpTerminal(t *testing.T, ts *httptest.Server, token, opID string) store.Operation {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, data := doJSONReq(t, ts, http.MethodGet, "/api/v1/operations/"+opID, token, nil)
		if resp.StatusCode == http.StatusOK {
			var op store.Operation
			if json.Unmarshal(data, &op) == nil && op.Status.Terminal() {
				return op
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("operation %s did not finish in time", opID)
	return store.Operation{}
}

func TestNodeEnrollmentFullPullFlowAndSingleUseEnforcement(t *testing.T) {
	t.Parallel()
	ts, _, orch, st, apiTok := newNodeTestEnv(t)

	resp, raw := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{
		Name: "node2",
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /api/v1/nodes/join-tokens = %d: %s", resp.StatusCode, raw)
	}
	var created server.CreateJoinTokenResponse
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatalf("decode CreateJoinTokenResponse: %v", err)
	}
	if created.ID == "" || created.Bundle == nil || created.Bundle.JoinSecret == "" || created.Bundle.BootstrapToken == "" {
		t.Fatalf("incomplete CreateJoinTokenResponse: %+v", created)
	}
	if strings.Contains(created.JoinCommand, " -k") || strings.Contains(created.JoinCommand, "--insecure") {
		t.Fatalf("JoinCommand must never use curl -k/--insecure:\n%s", created.JoinCommand)
	}
	if !strings.Contains(created.JoinCommand, "--cacert") {
		t.Fatalf("private IP-only JoinCommand missing --cacert:\n%s", created.JoinCommand)
	}
	if len(orch.JoinTokens()) != 1 {
		t.Fatalf("orchestrator join tokens = %d, want 1", len(orch.JoinTokens()))
	}

	listResp, listRaw := doJSONReq(t, ts, http.MethodGet, "/api/v1/nodes/join-tokens", apiTok, nil)
	if listResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/nodes/join-tokens = %d: %s", listResp.StatusCode, listRaw)
	}
	if strings.Contains(string(listRaw), created.Bundle.JoinSecret) || strings.Contains(string(listRaw), created.Bundle.BootstrapToken) {
		t.Fatalf("GET /api/v1/nodes/join-tokens leaked secret material: %s", listRaw)
	}

	scriptResp, scriptRaw := doJSONReq(t, ts, http.MethodGet, "/api/v1/nodes/join/"+created.ID+"/script", created.Bundle.JoinSecret, nil)
	if scriptResp.StatusCode != http.StatusOK {
		t.Fatalf("GET join script = %d: %s", scriptResp.StatusCode, scriptRaw)
	}
	if !strings.Contains(string(scriptRaw), "/prepare") {
		t.Fatalf("unexpected join script:\n%s", scriptRaw)
	}

	prepReq := server.PrepareNodeJoinRequest{
		Name:           "node2",
		PrivateAddress: "10.0.1.3",
		Interface:      "enp0s5",
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}
	prepResp, prepRaw := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+created.ID+"/prepare", created.Bundle.JoinSecret, prepReq)
	if prepResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /prepare = %d: %s", prepResp.StatusCode, prepRaw)
	}
	if !slices.Contains(orch.NetpolCalls(), "add=node2(10.0.1.3) leave=") {
		t.Fatalf("pre-join node isolation not reconciled; calls=%v", orch.NetpolCalls())
	}

	dupResp, dupRaw := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+created.ID+"/prepare", created.Bundle.JoinSecret, prepReq)
	if dupResp.StatusCode != http.StatusConflict {
		t.Fatalf("second /prepare = %d (%s), want 409 Conflict", dupResp.StatusCode, dupRaw)
	}

	orch.PutLiveNode(model.Node{
		Name:           "node2",
		PrivateAddress: netip.MustParseAddr("10.0.1.3"),
		Interface:      "enp0s5",
		Architecture:   "amd64",
		MemoryMiB:      2048,
	})
	compResp, compRaw := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+created.ID+"/complete", created.Bundle.JoinSecret, nil)
	if compResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /complete = %d: %s", compResp.StatusCode, compRaw)
	}

	if len(orch.JoinTokens()) != 0 {
		t.Fatalf("bootstrap token not revoked after join; remaining=%v", orch.JoinTokens())
	}
	rec, err := st.GetNode(t.Context(), "node2")
	if err != nil {
		t.Fatalf("SQLite GetNode(node2): %v", err)
	}
	if rec.Status != store.NodeStatusActive || rec.PrivateAddress != "10.0.1.3" || rec.Target != "" {
		t.Fatalf("SQLite node2 = %+v, want active pull-joined node", rec)
	}
	if len(orch.CertCalls()) == 0 {
		t.Fatal("ReconcileNodeCertificates not called on join completion")
	}
}

func TestNodeEnrollmentRollbackOnFailAndExpiry(t *testing.T) {
	t.Parallel()
	ts, svc, orch, st, apiTok := newNodeTestEnv(t)

	_, raw := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "node2"})
	var created server.CreateJoinTokenResponse
	_ = json.Unmarshal(raw, &created)
	resp, _ := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+created.ID+"/prepare", created.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
		Name:           "node2",
		PrivateAddress: "10.0.1.3",
		Interface:      "enp0s5",
		Architecture:   "amd64",
		MemoryMiB:      2048,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/prepare = %d", resp.StatusCode)
	}
	failResp, failRaw := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+created.ID+"/fail", created.Bundle.JoinSecret, map[string]string{"reason": "agent start failed"})
	if failResp.StatusCode != http.StatusOK {
		t.Fatalf("/fail = %d: %s", failResp.StatusCode, failRaw)
	}
	if len(orch.JoinTokens()) != 0 {
		t.Fatalf("bootstrap token leaked after /fail: %v", orch.JoinTokens())
	}
	if !slices.Contains(orch.NetpolCalls(), "add= leave=node2") {
		t.Fatalf("node isolation not rolled back on /fail; calls=%v", orch.NetpolCalls())
	}
	tokRec, err := st.GetJoinToken(t.Context(), created.ID)
	if err != nil || tokRec.Status != store.JoinTokenFailed {
		t.Fatalf("token status after /fail = %+v (err=%v), want failed", tokRec, err)
	}

	_, raw2 := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "node3"})
	var created2 server.CreateJoinTokenResponse
	_ = json.Unmarshal(raw2, &created2)
	rec2, _ := st.GetJoinToken(t.Context(), created2.ID)
	rec2.ExpiresAt = time.Now().UTC().Add(-time.Minute)
	if err := st.UpdateJoinToken(t.Context(), rec2); err != nil {
		t.Fatal(err)
	}
	if err := svc.ReconcileJoinTokens(t.Context()); err != nil {
		t.Fatalf("ReconcileJoinTokens: %v", err)
	}
	if len(orch.JoinTokens()) != 0 {
		t.Fatalf("expired bootstrap token not deleted: %v", orch.JoinTokens())
	}
	rec2After, _ := st.GetJoinToken(t.Context(), created2.ID)
	if rec2After.Status != store.JoinTokenExpired {
		t.Fatalf("expired token status = %q, want expired", rec2After.Status)
	}
}

func TestSafeTwoPhaseNodeRemovalAndForceRemove(t *testing.T) {
	t.Parallel()
	ts, _, orch, st, apiTok := newNodeTestEnv(t)

	orch.PutLiveNode(model.Node{
		Name:           "node2",
		PrivateAddress: netip.MustParseAddr("10.0.1.3"),
		Interface:      "enp0s5",
		Architecture:   "amd64",
		MemoryMiB:      2048,
	})
	orch.Volumes = map[string][]string{"node2": {"pvc-data"}}
	if err := st.UpsertNode(t.Context(), store.NodeRecord{
		Name:           "node2",
		PrivateAddress: "10.0.1.3",
		Status:         store.NodeStatusActive,
	}); err != nil {
		t.Fatal(err)
	}

	cpResp, _ := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/node1/drain", apiTok, server.DrainNodeRequest{ExpectedClusterRevision: 1})
	if cpResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("drain control plane = %d, want 400", cpResp.StatusCode)
	}

	volResp, volRaw := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/node2/drain", apiTok, server.DrainNodeRequest{
		ExpectedClusterRevision: 1,
	})
	if volResp.StatusCode != http.StatusConflict || !strings.Contains(string(volRaw), "pvc-data") {
		t.Fatalf("drain with local volumes = %d (%s), want 409 mentioning pvc-data", volResp.StatusCode, volRaw)
	}

	drainResp, drainRaw := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/node2/drain", apiTok, server.DrainNodeRequest{
		ExpectedClusterRevision: 1,
		LoseVolumes:             true,
	})
	if drainResp.StatusCode != http.StatusAccepted {
		t.Fatalf("drain(lose_volumes=true) = %d: %s", drainResp.StatusCode, drainRaw)
	}
	var drainOp store.Operation
	_ = json.Unmarshal(drainRaw, &drainOp)
	doneDrain := waitNodeOpTerminal(t, ts, apiTok, drainOp.ID)
	if doneDrain.Status != store.OpSucceeded {
		t.Fatalf("drain op status = %s (err=%s), want succeeded", doneDrain.Status, doneDrain.Error)
	}
	n2Rec, err := st.GetNode(t.Context(), "node2")
	if err != nil || n2Rec.Status != store.NodeStatusPendingUninstall {
		t.Fatalf("SQLite node2 after drain = %+v (err=%v), want pending-uninstall", n2Rec, err)
	}

	stAfterDrain, _ := st.GetClusterState(t.Context())
	stillResp, stillRaw := doJSONReq(t, ts, http.MethodDelete, "/api/v1/nodes/node2", apiTok, server.RemoveNodeRequest{
		ExpectedClusterRevision: stAfterDrain.Revision,
	})
	if stillResp.StatusCode != http.StatusConflict || !strings.Contains(string(stillRaw), "node_still_running") {
		t.Fatalf("DELETE while NodeReady = %d (%s), want 409 node_still_running", stillResp.StatusCode, stillRaw)
	}

	orch.SetNodeNotReady("node2", true)
	delResp, delRaw := doJSONReq(t, ts, http.MethodDelete, "/api/v1/nodes/node2", apiTok, server.RemoveNodeRequest{
		ExpectedClusterRevision: stAfterDrain.Revision,
	})
	if delResp.StatusCode != http.StatusAccepted {
		t.Fatalf("DELETE after NotReady = %d: %s", delResp.StatusCode, delRaw)
	}
	var delOp store.Operation
	_ = json.Unmarshal(delRaw, &delOp)
	doneDel := waitNodeOpTerminal(t, ts, apiTok, delOp.ID)
	if doneDel.Status != store.OpSucceeded {
		t.Fatalf("delete op status = %s (err=%s), want succeeded", doneDel.Status, doneDel.Error)
	}
	if _, err := st.GetNode(t.Context(), "node2"); err != store.ErrNotFound {
		t.Fatalf("SQLite GetNode(node2) after delete = %v, want ErrNotFound", err)
	}

	orch.PutLiveNode(model.Node{
		Name:           "node3",
		PrivateAddress: netip.MustParseAddr("10.0.1.4"),
	})
	if err := st.UpsertNode(t.Context(), store.NodeRecord{
		Name:           "node3",
		PrivateAddress: "10.0.1.4",
		Status:         store.NodeStatusActive,
	}); err != nil {
		t.Fatal(err)
	}
	stNow, _ := st.GetClusterState(t.Context())
	forceResp, forceRaw := doJSONReq(t, ts, http.MethodDelete, "/api/v1/nodes/node3", apiTok, server.RemoveNodeRequest{
		ExpectedClusterRevision: stNow.Revision,
		Force:                   true,
	})
	if forceResp.StatusCode != http.StatusAccepted {
		t.Fatalf("force DELETE = %d: %s", forceResp.StatusCode, forceRaw)
	}
	var forceOp store.Operation
	_ = json.Unmarshal(forceRaw, &forceOp)
	if done := waitNodeOpTerminal(t, ts, apiTok, forceOp.ID); done.Status != store.OpSucceeded {
		t.Fatalf("force delete op = %s (%s), want succeeded", done.Status, done.Error)
	}
}

func TestCompleteNodeJoinDisconnectKeepsPreparedForReconcileAndConcurrentJoinsMergeIsolation(t *testing.T) {
	t.Parallel()
	ts, svc, orch, st, apiTok := newNodeTestEnv(t)
	ctx := t.Context()

	resp1, raw1 := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "w-a"})
	if resp1.StatusCode != http.StatusCreated {
		t.Fatalf("create token 1 = %d: %s", resp1.StatusCode, raw1)
	}
	var jt1 server.CreateJoinTokenResponse
	_ = json.Unmarshal(raw1, &jt1)

	resp2, raw2 := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "w-b"})
	if resp2.StatusCode != http.StatusCreated {
		t.Fatalf("create token 2 = %d: %s", resp2.StatusCode, raw2)
	}
	var jt2 server.CreateJoinTokenResponse
	_ = json.Unmarshal(raw2, &jt2)

	if _, err := svc.PrepareNodeJoin(ctx, jt1.ID, jt1.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
		Name: "w-a", PrivateAddress: "10.0.1.20", Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
	}); err != nil {
		t.Fatalf("PrepareNodeJoin(w-a): %v", err)
	}
	if _, err := svc.PrepareNodeJoin(ctx, jt2.ID, jt2.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
		Name: "w-b", PrivateAddress: "10.0.1.21", Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
	}); err != nil {
		t.Fatalf("PrepareNodeJoin(w-b): %v", err)
	}
	calls := orch.NetpolCalls()
	if len(calls) < 2 {
		t.Fatalf("expected >= 2 isolation calls, got %v", calls)
	}
	last := calls[len(calls)-1]
	if !strings.Contains(last, "w-a(10.0.1.20)") || !strings.Contains(last, "w-b(10.0.1.21)") {
		t.Errorf("second concurrent PrepareNodeJoin dropped first pending node's IP: %q", last)
	}

	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := svc.CompleteNodeJoin(cancelCtx, jt1.ID, jt1.Bundle.JoinSecret); err == nil {
		t.Fatal("CompleteNodeJoin on canceled context succeeded, want error")
	}
	tokAfterCancel, err := st.GetJoinToken(ctx, jt1.ID)
	if err != nil || tokAfterCancel.Status != store.JoinTokenPrepared {
		t.Fatalf("token status after client disconnect = %v (err=%v), want prepared", tokAfterCancel.Status, err)
	}
	orch.PutLiveNode(model.Node{Name: "w-a", PrivateAddress: netip.MustParseAddr("10.0.1.20")})
	if err := svc.ReconcileJoinTokens(ctx); err != nil {
		t.Fatalf("ReconcileJoinTokens: %v", err)
	}
	tokFinal, _ := st.GetJoinToken(ctx, jt1.ID)
	if tokFinal.Status != store.JoinTokenUsed {
		t.Fatalf("token status after ReconcileJoinTokens = %s, want used", tokFinal.Status)
	}

	orch.PutLiveNode(model.Node{Name: "unsynced", PrivateAddress: netip.MustParseAddr("10.0.1.25")})
	orch.SetNodeNotReady("unsynced", true)
	orch.Volumes = map[string][]string{"unsynced": {"db-vol"}}
	stNow, _ := st.GetClusterState(ctx)
	if _, _, err := svc.RemoveNode(ctx, "unsynced", server.RemoveNodeRequest{
		ExpectedClusterRevision: stNow.Revision,
		Force:                   false,
	}); !errors.Is(err, server.ErrNodeNotDrained) {
		t.Fatalf("RemoveNode on unsynced undrained worker = %v, want ErrNodeNotDrained", err)
	}
	if _, _, err := svc.RemoveNode(ctx, "unsynced", server.RemoveNodeRequest{
		ExpectedClusterRevision: stNow.Revision,
		Force:                   true,
		LoseVolumes:             false,
	}); err == nil || !strings.Contains(err.Error(), "db-vol") {
		t.Fatalf("Force RemoveNode without LoseVolumes on unsynced worker with volume = %v, want volume refusal", err)
	}
}

func TestPrepareNodeJoinSecurityHardeningAndConcurrentRaces(t *testing.T) {
	t.Parallel()
	ts, svc, orch, st, apiTok := newNodeTestEnv(t)
	ctx := t.Context()

	_, raw := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{
		Name:           "node-pinned",
		PrivateAddress: "10.0.1.30",
	})
	var created server.CreateJoinTokenResponse
	_ = json.Unmarshal(raw, &created)

	badAddrResp, _ := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+created.ID+"/prepare", created.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
		Name:           "node-pinned",
		PrivateAddress: "10.0.1.31",
		Interface:      "eth0",
		Architecture:   "amd64",
		MemoryMiB:      2048,
	})
	if badAddrResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("prepare with mismatched pinned IP = %d, want 400", badAddrResp.StatusCode)
	}

	_, raw2 := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "node-clean"})
	var created2 server.CreateJoinTokenResponse
	_ = json.Unmarshal(raw2, &created2)
	okResp, okRaw := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+created2.ID+"/prepare", created2.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
		Name:           "node-clean",
		PrivateAddress: "10.0.1.32",
		Interface:      "eth0",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		Target:         "root@attacker.invalid",
		HostKey:        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIMockAttackerKey",
	})
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("prepare valid = %d: %s", okResp.StatusCode, okRaw)
	}
	tokAfter, err := st.GetJoinToken(ctx, created2.ID)
	if err != nil {
		t.Fatal(err)
	}
	if tokAfter.Target != "" || tokAfter.HostKey != "" {
		t.Fatalf("unprivileged /prepare wrote SSH fields: target=%q hostKey=%q", tokAfter.Target, tokAfter.HostKey)
	}

	_, raw3 := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "node-cidr"})
	var created3 server.CreateJoinTokenResponse
	_ = json.Unmarshal(raw3, &created3)
	for name, req := range map[string]server.PrepareNodeJoinRequest{
		"pod cidr":   {PrivateAddress: "10.42.0.5", Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048, Mode: "cli"},
		"low mem":    {PrivateAddress: "10.0.1.33", Interface: "eth0", Architecture: "amd64", MemoryMiB: 512, Mode: "cli"},
		"bad mode":   {PrivateAddress: "10.0.1.33", Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048, Mode: "other"},
		"bad iface":  {PrivateAddress: "10.0.1.33", Interface: "eth0;id", Architecture: "amd64", MemoryMiB: 2048, Mode: "cli"},
	} {
		r, _ := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+created3.ID+"/prepare", created3.Bundle.JoinSecret, req)
		if r.StatusCode != http.StatusBadRequest {
			t.Errorf("prepare(%s) = %d, want 400", name, r.StatusCode)
		}
	}

	badKeyResp, _ := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{
		Name:    "node-badkey",
		HostKey: "-----BEGIN OPENSSH PRIVATE KEY-----",
	})
	if badKeyResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("CreateJoinToken with invalid host_key = %d, want 400", badKeyResp.StatusCode)
	}

	var jts [2]server.CreateJoinTokenResponse
	for i := range jts {
		r, b := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{})
		if r.StatusCode != http.StatusCreated {
			t.Fatalf("create unnamed token %d = %d: %s", i, r.StatusCode, b)
		}
		_ = json.Unmarshal(b, &jts[i])
	}
	var wg sync.WaitGroup
	names := make([]string, 2)
	errs := make([]error, 2)
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			res, err := svc.PrepareNodeJoin(ctx, jts[idx].ID, jts[idx].Bundle.JoinSecret, server.PrepareNodeJoinRequest{
				PrivateAddress: "10.0.1.4" + string(rune('0'+idx)),
				Interface:      "eth0",
				Architecture:   "amd64",
				MemoryMiB:      2048,
			})
			names[idx] = res.NodeName
			errs[idx] = err
		}(i)
	}
	wg.Wait()
	if errs[0] != nil || errs[1] != nil || names[0] == "" || names[1] == "" || names[0] == names[1] {
		t.Fatalf("concurrent unnamed PrepareNodeJoin: names=%v errs=%v, want distinct non-empty names", names, errs)
	}

	sseReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/api/v1/nodes/join/"+created2.ID+"/complete", nil)
	sseReq.Header.Set("Authorization", "Bearer wrong-secret")
	sseReq.Header.Set("Accept", "text/event-stream")
	sseRes, err := ts.Client().Do(sseReq)
	if err != nil {
		t.Fatal(err)
	}
	sseRes.Body.Close()
	if sseRes.StatusCode != http.StatusUnauthorized {
		t.Fatalf("SSE /complete with wrong secret = %d, want 401", sseRes.StatusCode)
	}

	orch.Fail("DeleteJoinToken", errors.New("api server unreachable"))
	revResp, revRaw := doJSONReq(t, ts, http.MethodDelete, "/api/v1/nodes/join-tokens/"+created3.ID, apiTok, nil)
	orch.Fail("DeleteJoinToken", nil)
	if revResp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("RevokeJoinToken on orchestrator error = %d (%s), want 500", revResp.StatusCode, revRaw)
	}
	if strings.Contains(string(revRaw), "api server unreachable") {
		t.Fatalf("500 response leaked internal error: %s", revRaw)
	}

	revErrResp, revErrRaw := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/node-clean/drain", apiTok, server.DrainNodeRequest{
		ExpectedClusterRevision: 999,
	})
	if revErrResp.StatusCode == http.StatusConflict && !strings.Contains(string(revErrRaw), "cluster_revision_mismatch") {
		t.Fatalf("revision mismatch code = %s, want cluster_revision_mismatch", revErrRaw)
	}

	regDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(regDir, "address"), []byte("10.0.1.2:5000"), 0o600)
	_ = os.WriteFile(filepath.Join(regDir, "ca.crt"), []byte("ca"), 0o600)
	_ = os.WriteFile(filepath.Join(regDir, "admin.crt"), []byte("cert"), 0o600)
	_ = os.WriteFile(filepath.Join(regDir, "admin.key"), []byte("key"), 0o600)
	_ = os.WriteFile(filepath.Join(regDir, "node.crt"), []byte("only-cert"), 0o600)
	if _, err := server.LoadRegistryClient(regDir); err == nil {
		t.Fatal("LoadRegistryClient succeeded with node.crt present and node.key missing, want error")
	}

	curState, _ := st.GetClusterState(ctx)
	curState.Domain = "private.example.test"
	if _, err := st.PutClusterState(ctx, curState, curState.Revision); err != nil {
		t.Fatal(err)
	}
	privDomResp, privDomRaw := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "node-privdom"})
	if privDomResp.StatusCode != http.StatusCreated {
		t.Fatalf("CreateJoinToken(private+domain) = %d: %s", privDomResp.StatusCode, privDomRaw)
	}
	var privDom server.CreateJoinTokenResponse
	_ = json.Unmarshal(privDomRaw, &privDom)
	if privDom.ServerURL != "https://10.0.1.2" || !strings.Contains(privDom.ServerCACert, "PRIVATE-CLUSTER-CA") {
		t.Fatalf("private-only+domain endpoint = (%q, caLen=%d), want https://10.0.1.2 with ServerTLSCA", privDom.ServerURL, len(privDom.ServerCACert))
	}
}

func TestReconcileJoinTokensRejectsMismatchedIPAddresses(t *testing.T) {
	ctx := t.Context()
	_, svc, orch, st, _ := newNodeTestEnv(t)

	tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{
		Name:           "node-ipcheck",
		PrivateAddress: "10.0.1.44",
	})
	if err != nil {
		t.Fatalf("CreateJoinToken: %v", err)
	}
	if _, err := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
		Name:           "node-ipcheck",
		PrivateAddress: "10.0.1.44",
		PublicAddress:  "203.0.113.44",
		Interface:      "enp0s5",
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}); err != nil {
		t.Fatalf("PrepareNodeJoin: %v", err)
	}

	orch.PutLiveNode(model.Node{
		Name:           "node-ipcheck",
		PrivateAddress: netip.MustParseAddr("10.0.1.99"),
		PublicAddress:  netip.MustParseAddr("203.0.113.44"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	})
	if err := svc.ReconcileJoinTokens(ctx); err != nil {
		t.Fatalf("ReconcileJoinTokens(wrong private IP): %v", err)
	}
	gotTok, err := st.GetJoinToken(ctx, tok.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotTok.Status != store.JoinTokenPrepared {
		t.Fatalf("token status after wrong private IP = %q, want prepared", gotTok.Status)
	}
	if _, err := st.GetNode(ctx, "node-ipcheck"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("node-ipcheck persisted despite wrong private IP: err=%v", err)
	}

	orch.PutLiveNode(model.Node{
		Name:           "node-ipcheck",
		PrivateAddress: netip.MustParseAddr("10.0.1.44"),
		PublicAddress:  netip.MustParseAddr("203.0.113.99"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	})
	if err := svc.ReconcileJoinTokens(ctx); err != nil {
		t.Fatalf("ReconcileJoinTokens(wrong public IP): %v", err)
	}
	gotTok, _ = st.GetJoinToken(ctx, tok.ID)
	if gotTok.Status != store.JoinTokenPrepared {
		t.Fatalf("token status after wrong public IP = %q, want prepared", gotTok.Status)
	}

	orch.PutLiveNode(model.Node{
		Name:           "node-ipcheck",
		PrivateAddress: netip.MustParseAddr("10.0.1.44"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	})
	if err := svc.ReconcileJoinTokens(ctx); err != nil {
		t.Fatalf("ReconcileJoinTokens(missing public IP): %v", err)
	}
	gotTok, _ = st.GetJoinToken(ctx, tok.ID)
	if gotTok.Status != store.JoinTokenPrepared {
		t.Fatalf("token status after missing public IP = %q, want prepared", gotTok.Status)
	}

	orch.PutLiveNode(model.Node{
		Name:           "node-ipcheck",
		PrivateAddress: netip.MustParseAddr("10.0.1.44"),
		PublicAddress:  netip.MustParseAddr("203.0.113.44"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	})
	if err := svc.ReconcileJoinTokens(ctx); err != nil {
		t.Fatalf("ReconcileJoinTokens(matching IPs): %v", err)
	}
	gotTok, _ = st.GetJoinToken(ctx, tok.ID)
	if gotTok.Status != store.JoinTokenUsed {
		t.Fatalf("token status after matching IPs = %q, want used", gotTok.Status)
	}
	rec, err := st.GetNode(ctx, "node-ipcheck")
	if err != nil {
		t.Fatalf("GetNode(node-ipcheck): %v", err)
	}
	if rec.PrivateAddress != "10.0.1.44" || rec.PublicAddress != "203.0.113.44" {
		t.Fatalf("persisted node addresses = (%q, %q), want (10.0.1.44, 203.0.113.44)", rec.PrivateAddress, rec.PublicAddress)
	}

	privTok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{
		Name:           "node-privonly",
		PrivateAddress: "10.0.1.45",
	})
	if err != nil {
		t.Fatalf("CreateJoinToken(privonly): %v", err)
	}
	if _, err := svc.PrepareNodeJoin(ctx, privTok.ID, privTok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
		Name:           "node-privonly",
		PrivateAddress: "10.0.1.45",
		Interface:      "enp0s5",
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}); err != nil {
		t.Fatalf("PrepareNodeJoin(privonly): %v", err)
	}
	orch.PutLiveNode(model.Node{
		Name:           "node-privonly",
		PrivateAddress: netip.MustParseAddr("10.0.1.45"),
		PublicAddress:  netip.MustParseAddr("203.0.113.45"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	})
	if err := svc.ReconcileJoinTokens(ctx); err != nil {
		t.Fatalf("ReconcileJoinTokens(unexpected public IP): %v", err)
	}
	gotPrivTok, _ := st.GetJoinToken(ctx, privTok.ID)
	if gotPrivTok.Status != store.JoinTokenPrepared {
		t.Fatalf("private-only token finalized despite unexpected public IP: status=%q", gotPrivTok.Status)
	}

	orch.PutLiveNode(model.Node{
		Name:           "node-privonly",
		PrivateAddress: netip.MustParseAddr("10.0.1.45"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	})
	if err := svc.ReconcileJoinTokens(ctx); err != nil {
		t.Fatalf("ReconcileJoinTokens(private-only matching IP): %v", err)
	}
	gotPrivTok, _ = st.GetJoinToken(ctx, privTok.ID)
	if gotPrivTok.Status != store.JoinTokenUsed {
		t.Fatalf("private-only token status = %q, want used", gotPrivTok.Status)
	}
}

func TestCancelNodeRemoveReleasesOperationLockBeforeReturning(t *testing.T) {
	ctx := t.Context()
	ts, svc, orch, st, apiTok := newNodeTestEnv(t)

	orch.PutLiveNode(model.Node{
		Name:           "node-cancel",
		PrivateAddress: netip.MustParseAddr("10.0.1.55"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	})
	if err := st.UpsertNode(ctx, store.NodeRecord{
		Name:           "node-cancel",
		PrivateAddress: "10.0.1.55",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		Status:         store.NodeStatusPendingUninstall,
	}); err != nil {
		t.Fatal(err)
	}

	for i := range 20 {
		curState, err := st.GetClusterState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		newRev, err := svc.CancelNodeRemove(ctx, "node-cancel", server.CancelNodeRemoveRequest{
			ExpectedClusterRevision: curState.Revision,
		})
		if err != nil {
			t.Fatalf("iter %d CancelNodeRemove: %v", i, err)
		}
		op, _, err := svc.DrainNode(ctx, "node-cancel", server.DrainNodeRequest{
			ExpectedClusterRevision: newRev,
		})
		if err != nil {
			t.Fatalf("iter %d immediate DrainNode after CancelNodeRemove failed (lock still held?): %v", i, err)
		}
		waitNodeOpTerminal(t, ts, apiTok, op.ID)
	}
}

func FuzzNodeLifecycleFormParsing(f *testing.F) {
	f.Add("node2", "10.0.1.3", "eth0", "amd64", "2048", "0")
	f.Add("../bad", "10.42.0.1", "eth0;id", "mips", "-1", "abc")
	f.Add("", "not-an-ip", "", "", "999999999999", "-5")
	f.Fuzz(func(t *testing.T, name, priv, iface, arch, mem, rev string) {
		ts, _, _, _, apiTok := newNodeTestEnv(t)
		form := url.Values{
			"name":            {name},
			"private_address": {priv},
			"interface":       {iface},
			"architecture":    {arch},
			"memory_mib":      {mem},
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/api/v1/nodes/join/nonexistent/prepare", strings.NewReader(form.Encode()))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Authorization", "Bearer fake-secret")
		res, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode >= 500 {
			t.Fatalf("/prepare returned %d for fuzzed input", res.StatusCode)
		}

		delReq, err := http.NewRequestWithContext(t.Context(), http.MethodDelete, ts.URL+"/api/v1/nodes/node2?expected_cluster_revision="+url.QueryEscape(rev), nil)
		if err != nil {
			t.Fatal(err)
		}
		delReq.Header.Set("Authorization", "Bearer "+apiTok)
		delRes, err := ts.Client().Do(delReq)
		if err != nil {
			t.Fatal(err)
		}
		delRes.Body.Close()
		if delRes.StatusCode >= 500 {
			t.Fatalf("DELETE /nodes/node2 returned %d for rev=%q", delRes.StatusCode, rev)
		}

		beginBody, _ := json.Marshal(map[string]any{
			"expected_cluster_revision": rev,
			"expected_target":           name,
			"expected_private_address":  priv,
			"force":                     true,
			"lose_volumes":              false,
		})
		beginReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/api/v1/nodes/"+url.PathEscape(name)+"/begin-uninstall", bytes.NewReader(beginBody))
		if err != nil {
			t.Fatal(err)
		}
		beginReq.Header.Set("Content-Type", "application/json")
		beginReq.Header.Set("Authorization", "Bearer "+apiTok)
		beginRes, err := ts.Client().Do(beginReq)
		if err != nil {
			t.Fatal(err)
		}
		beginRes.Body.Close()
		if beginRes.StatusCode >= 500 {
			t.Fatalf("POST /nodes/%s/begin-uninstall returned %d", name, beginRes.StatusCode)
		}
	})
}

func TestExpiredJoinTokenDoesNotDeleteReplacementWorker(t *testing.T) {
	t.Parallel()

	t.Run("active replacement token with different IP", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		ts, svc, orch, st, apiTok := newNodeTestEnv(t)

		_, rawA := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "worker-1"})
		var tokA server.CreateJoinTokenResponse
		_ = json.Unmarshal(rawA, &tokA)
		respA, bodyA := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+tokA.ID+"/prepare", tokA.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			Name:           "worker-1",
			PrivateAddress: "10.0.1.3",
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		})
		if respA.StatusCode != http.StatusOK {
			t.Fatalf("prepare A = %d: %s", respA.StatusCode, bodyA)
		}
		recA, err := st.GetJoinToken(ctx, tokA.ID)
		if err != nil {
			t.Fatal(err)
		}
		recA.ExpiresAt = time.Now().UTC().Add(-time.Minute)
		if err := st.UpdateJoinToken(ctx, recA); err != nil {
			t.Fatal(err)
		}

		_, rawB := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "worker-1"})
		var tokB server.CreateJoinTokenResponse
		_ = json.Unmarshal(rawB, &tokB)
		respB, bodyB := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+tokB.ID+"/prepare", tokB.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			Name:           "worker-1",
			PrivateAddress: "10.0.1.4",
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		})
		if respB.StatusCode != http.StatusOK {
			t.Fatalf("prepare B = %d: %s", respB.StatusCode, bodyB)
		}
		orch.PutLiveNode(model.Node{
			Name:           "worker-1",
			PrivateAddress: netip.MustParseAddr("10.0.1.4"),
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		})

		if err := svc.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens: %v", err)
		}
		gotA, _ := st.GetJoinToken(ctx, tokA.ID)
		if gotA.Status != store.JoinTokenExpired {
			t.Fatalf("token A status = %q, want expired", gotA.Status)
		}
		gotB, _ := st.GetJoinToken(ctx, tokB.ID)
		if gotB.Status != store.JoinTokenUsed {
			t.Fatalf("token B status = %q, want used", gotB.Status)
		}
		liveNodes, err := orch.Nodes(ctx)
		if err != nil {
			t.Fatal(err)
		}
		foundLive := false
		for _, ln := range liveNodes {
			if ln.Name == "worker-1" && ln.Address == "10.0.1.4" {
				foundLive = true
			}
		}
		if !foundLive {
			t.Fatalf("replacement worker-1 was deleted from cluster; liveNodes=%+v", liveNodes)
		}
		storedNode, err := st.GetNode(ctx, "worker-1")
		if err != nil || storedNode.PrivateAddress != "10.0.1.4" {
			t.Fatalf("stored replacement worker-1 = %+v (err=%v), want 10.0.1.4", storedNode, err)
		}
	})

	t.Run("active replacement token sharing same name and IP while NotReady", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		ts, svc, orch, st, apiTok := newNodeTestEnv(t)

		_, rawA := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "worker-same"})
		var tokA server.CreateJoinTokenResponse
		_ = json.Unmarshal(rawA, &tokA)
		respA, _ := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+tokA.ID+"/prepare", tokA.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			Name:           "worker-same",
			PrivateAddress: "10.0.1.5",
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		})
		if respA.StatusCode != http.StatusOK {
			t.Fatalf("prepare A = %d", respA.StatusCode)
		}
		recA, _ := st.GetJoinToken(ctx, tokA.ID)
		recA.ExpiresAt = time.Now().UTC().Add(-time.Minute)
		if err := st.UpdateJoinToken(ctx, recA); err != nil {
			t.Fatal(err)
		}

		_, rawB := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "worker-same"})
		var tokB server.CreateJoinTokenResponse
		_ = json.Unmarshal(rawB, &tokB)
		respB, _ := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+tokB.ID+"/prepare", tokB.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			Name:           "worker-same",
			PrivateAddress: "10.0.1.5",
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		})
		if respB.StatusCode != http.StatusOK {
			t.Fatalf("prepare B = %d", respB.StatusCode)
		}
		orch.PutLiveNode(model.Node{
			Name:           "worker-same",
			PrivateAddress: netip.MustParseAddr("10.0.1.5"),
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		})
		orch.SetNodeNotReady("worker-same", true)

		if _, err := svc.CompleteNodeJoin(ctx, tokA.ID, tokA.Bundle.JoinSecret); !errors.Is(err, store.ErrConflict) {
			t.Fatalf("CompleteNodeJoin on expired superseded token A = %v, want ErrConflict", err)
		}

		if err := svc.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens: %v", err)
		}
		gotA, _ := st.GetJoinToken(ctx, tokA.ID)
		if gotA.Status != store.JoinTokenExpired {
			t.Fatalf("token A status = %q, want expired", gotA.Status)
		}
		gotB, _ := st.GetJoinToken(ctx, tokB.ID)
		if gotB.Status != store.JoinTokenPrepared {
			t.Fatalf("token B status = %q, want still prepared while NotReady", gotB.Status)
		}
		liveNodes, _ := orch.Nodes(ctx)
		foundLive := false
		for _, ln := range liveNodes {
			if ln.Name == "worker-same" && ln.Address == "10.0.1.5" {
				foundLive = true
			}
		}
		if !foundLive {
			t.Fatalf("NotReady replacement worker-same was deleted by expired token A; liveNodes=%+v", liveNodes)
		}
		for _, call := range orch.NetpolCalls() {
			if strings.Contains(call, "leave=worker-same") {
				t.Fatalf("expired token A excluded active replacement worker-same from isolation: %v", orch.NetpolCalls())
			}
		}

		orch.SetNodeNotReady("worker-same", false)
		if err := svc.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens(ready): %v", err)
		}
		gotB, _ = st.GetJoinToken(ctx, tokB.ID)
		if gotB.Status != store.JoinTokenUsed {
			t.Fatalf("token B status after Ready = %q, want used", gotB.Status)
		}
		if _, err := st.GetNode(ctx, "worker-same"); err != nil {
			t.Fatalf("worker-same missing after reconcile: %v", err)
		}
	})

	t.Run("unregistered replacement worker with different IP or empty address", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		ts, svc, orch, st, apiTok := newNodeTestEnv(t)

		_, rawA := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "worker-ext"})
		var tokA server.CreateJoinTokenResponse
		_ = json.Unmarshal(rawA, &tokA)
		respA, _ := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+tokA.ID+"/prepare", tokA.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			Name:           "worker-ext",
			PrivateAddress: "10.0.1.6",
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		})
		if respA.StatusCode != http.StatusOK {
			t.Fatalf("prepare A = %d", respA.StatusCode)
		}
		recA, _ := st.GetJoinToken(ctx, tokA.ID)
		recA.ExpiresAt = time.Now().UTC().Add(-time.Minute)
		if err := st.UpdateJoinToken(ctx, recA); err != nil {
			t.Fatal(err)
		}

		orch.PutLiveNode(model.Node{
			Name:           "worker-ext",
			PrivateAddress: netip.MustParseAddr("10.0.1.99"),
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		})

		if err := svc.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens: %v", err)
		}
		gotA, _ := st.GetJoinToken(ctx, tokA.ID)
		if gotA.Status != store.JoinTokenExpired {
			t.Fatalf("token A status = %q, want expired", gotA.Status)
		}
		liveNodes, _ := orch.Nodes(ctx)
		found := false
		for _, ln := range liveNodes {
			if ln.Name == "worker-ext" && ln.Address == "10.0.1.99" {
				found = true
			}
		}
		if !found {
			t.Fatalf("replacement worker-ext (10.0.1.99) was deleted by expired token A; liveNodes=%+v", liveNodes)
		}
	})

	t.Run("matching stale partial node is deleted and drained worker is not overwritten", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		ts, svc, orch, st, apiTok := newNodeTestEnv(t)

		_, rawA := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "worker-stale"})
		var tokA server.CreateJoinTokenResponse
		_ = json.Unmarshal(rawA, &tokA)
		respA, _ := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+tokA.ID+"/prepare", tokA.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			Name:           "worker-stale",
			PrivateAddress: "10.0.1.7",
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		})
		if respA.StatusCode != http.StatusOK {
			t.Fatalf("prepare A = %d", respA.StatusCode)
		}
		orch.PutLiveNode(model.Node{
			Name:           "worker-stale",
			PrivateAddress: netip.MustParseAddr("10.0.1.7"),
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		})
		orch.SetNodeNotReady("worker-stale", true)

		if err := svc.RevokeJoinToken(ctx, tokA.ID); err != nil {
			t.Fatalf("RevokeJoinToken: %v", err)
		}
		liveNodes, _ := orch.Nodes(ctx)
		for _, ln := range liveNodes {
			if ln.Name == "worker-stale" {
				t.Fatalf("matching stale partial node worker-stale was not deleted on revoke")
			}
		}

		_, rawB := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "worker-drained"})
		var tokB server.CreateJoinTokenResponse
		_ = json.Unmarshal(rawB, &tokB)
		respB, _ := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+tokB.ID+"/prepare", tokB.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			Name:           "worker-drained",
			PrivateAddress: "10.0.1.8",
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		})
		if respB.StatusCode != http.StatusOK {
			t.Fatalf("prepare B = %d", respB.StatusCode)
		}
		orch.PutLiveNode(model.Node{
			Name:           "worker-drained",
			PrivateAddress: netip.MustParseAddr("10.0.1.8"),
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		})
		if err := st.UpsertNode(ctx, store.NodeRecord{
			Name:           "worker-drained",
			PrivateAddress: "10.0.1.8",
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
			Status:         store.NodeStatusPendingUninstall,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := svc.CompleteNodeJoin(ctx, tokB.ID, tokB.Bundle.JoinSecret); !errors.Is(err, store.ErrConflict) {
			t.Fatalf("CompleteNodeJoin over pending_uninstall node = %v, want ErrConflict", err)
		}
		after, _ := st.GetNode(ctx, "worker-drained")
		if after.Status != store.NodeStatusPendingUninstall {
			t.Fatalf("pending_uninstall worker status overwritten to %q", after.Status)
		}
	})
}

func TestFailedWorkerCleanupRetriesOnReconciliation(t *testing.T) {
	t.Parallel()

	t.Run("expired prepared token retries DeleteNode after transient failure", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		ts, svc, orch, st, apiTok := newNodeTestEnv(t)

		_, raw := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: "worker-retry"})
		var tok server.CreateJoinTokenResponse
		_ = json.Unmarshal(raw, &tok)
		resp, body := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+tok.ID+"/prepare", tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			Name:           "worker-retry",
			PrivateAddress: "10.0.1.40",
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("prepare = %d: %s", resp.StatusCode, body)
		}
		orch.PutLiveNode(model.Node{
			Name:           "worker-retry",
			PrivateAddress: netip.MustParseAddr("10.0.1.40"),
			Interface:      "enp0s5",
			Architecture:   "amd64",
			MemoryMiB:      2048,
		})
		orch.SetNodeNotReady("worker-retry", true)
		rec, _ := st.GetJoinToken(ctx, tok.ID)
		rec.ExpiresAt = time.Now().UTC().Add(-time.Minute)
		if err := st.UpdateJoinToken(ctx, rec); err != nil {
			t.Fatal(err)
		}

		orch.Fail("DeleteNode", errors.New("api timeout"))
		if err := svc.ReconcileJoinTokens(ctx); err == nil {
			t.Fatal("ReconcileJoinTokens succeeded despite DeleteNode failure, want error")
		}
		mid, _ := st.GetJoinToken(ctx, tok.ID)
		if mid.Status.Terminal() {
			t.Fatalf("join token marked terminal %q despite failed DeleteNode", mid.Status)
		}

		orch.Fail("DeleteNode", nil)
		if err := svc.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("retry ReconcileJoinTokens: %v", err)
		}
		after, _ := st.GetJoinToken(ctx, tok.ID)
		if after.Status != store.JoinTokenExpired {
			t.Fatalf("join token status after retry = %q, want expired", after.Status)
		}
		liveNodes, _ := orch.Nodes(ctx)
		for _, ln := range liveNodes {
			if ln.Name == "worker-retry" {
				t.Fatalf("orphaned worker-retry survived reconciliation retry: %+v", liveNodes)
			}
		}
	})

	t.Run("FailNodeJoin and RevokeJoinToken retry orphaned worker cleanup on next reconciliation", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		ts, svc, orch, st, apiTok := newNodeTestEnv(t)

		prepareOrphan := func(name, ip string) server.CreateJoinTokenResponse {
			t.Helper()
			_, raw := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join-tokens", apiTok, server.CreateJoinTokenRequest{Name: name})
			var tok server.CreateJoinTokenResponse
			_ = json.Unmarshal(raw, &tok)
			resp, body := doJSONReq(t, ts, http.MethodPost, "/api/v1/nodes/join/"+tok.ID+"/prepare", tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
				Name:           name,
				PrivateAddress: ip,
				Interface:      "enp0s5",
				Architecture:   "amd64",
				MemoryMiB:      2048,
			})
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("prepare %s = %d: %s", name, resp.StatusCode, body)
			}
			orch.PutLiveNode(model.Node{
				Name:           name,
				PrivateAddress: netip.MustParseAddr(ip),
				Interface:      "enp0s5",
				Architecture:   "amd64",
				MemoryMiB:      2048,
			})
			orch.SetNodeNotReady(name, true)
			return tok
		}

		tokFail := prepareOrphan("worker-fail-retry", "10.0.1.41")
		tokRev := prepareOrphan("worker-rev-retry", "10.0.1.42")

		orch.Fail("DeleteNode", errors.New("api timeout"))
		if err := svc.FailNodeJoin(ctx, tokFail.ID, tokFail.Bundle.JoinSecret, "agent install failed"); err == nil {
			t.Fatal("FailNodeJoin succeeded despite DeleteNode failure")
		}
		if err := svc.RevokeJoinToken(ctx, tokRev.ID); err == nil {
			t.Fatal("RevokeJoinToken succeeded despite DeleteNode failure")
		}

		orch.SetNodeNotReady("worker-fail-retry", false)
		orch.SetNodeNotReady("worker-rev-retry", false)
		if _, err := svc.CompleteNodeJoin(ctx, tokFail.ID, tokFail.Bundle.JoinSecret); !errors.Is(err, store.ErrConflict) {
			t.Fatalf("CompleteNodeJoin on rolling-back failed token = %v, want ErrConflict", err)
		}
		if _, err := svc.CompleteNodeJoin(ctx, tokRev.ID, tokRev.Bundle.JoinSecret); !errors.Is(err, store.ErrConflict) {
			t.Fatalf("CompleteNodeJoin on rolling-back revoked token = %v, want ErrConflict", err)
		}

		orch.Fail("DeleteNode", nil)
		if err := svc.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens after DeleteNode recovery: %v", err)
		}
		gotFail, _ := st.GetJoinToken(ctx, tokFail.ID)
		if gotFail.Status != store.JoinTokenFailed {
			t.Fatalf("failed token status = %q, want failed", gotFail.Status)
		}
		gotRev, _ := st.GetJoinToken(ctx, tokRev.ID)
		if gotRev.Status != store.JoinTokenRevoked {
			t.Fatalf("revoked token status = %q, want revoked", gotRev.Status)
		}
		liveNodes, _ := orch.Nodes(ctx)
		for _, ln := range liveNodes {
			if ln.Name == "worker-fail-retry" || ln.Name == "worker-rev-retry" {
				t.Fatalf("orphaned node %s survived reconciliation: %+v", ln.Name, liveNodes)
			}
		}
	})

	t.Run("transient Nodes error during FailNodeJoin and RevokeJoinToken persists rollback intent", func(t *testing.T) {
		_, svc, orch, st, _ := newNodeTestEnv(t)
		ctx := t.Context()

		prepareOrphan := func(name, ip string) server.CreateJoinTokenResponse {
			tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: name})
			if err != nil {
				t.Fatalf("CreateJoinToken(%s): %v", name, err)
			}
			if _, err := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
				PrivateAddress: ip, Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
			}); err != nil {
				t.Fatalf("PrepareNodeJoin(%s): %v", name, err)
			}
			orch.PutLiveNode(model.Node{
				Name: name, PrivateAddress: netip.MustParseAddr(ip),
				Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
			})
			return tok
		}

		tokFail := prepareOrphan("worker-nodes-fail", "10.0.1.51")
		tokRev := prepareOrphan("worker-nodes-rev", "10.0.1.52")

		orch.Fail("Nodes", errors.New("api server unavailable"))
		if err := svc.FailNodeJoin(ctx, tokFail.ID, tokFail.Bundle.JoinSecret, "join token expired"); err == nil {
			t.Fatal("FailNodeJoin succeeded despite Nodes error")
		}
		if err := svc.RevokeJoinToken(ctx, tokRev.ID); err == nil {
			t.Fatal("RevokeJoinToken succeeded despite Nodes error")
		}

		orch.Fail("Nodes", nil)
		if err := svc.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens after Nodes recovery: %v", err)
		}
		gotFail, _ := st.GetJoinToken(ctx, tokFail.ID)
		if gotFail.Status != store.JoinTokenFailed {
			t.Fatalf("failed token status = %q, want failed", gotFail.Status)
		}
		gotRev, _ := st.GetJoinToken(ctx, tokRev.ID)
		if gotRev.Status != store.JoinTokenRevoked {
			t.Fatalf("revoked token status = %q, want revoked", gotRev.Status)
		}
		if _, err := st.GetNode(ctx, "worker-nodes-fail"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("failed worker auto-finalized into store: err=%v", err)
		}
		if _, err := st.GetNode(ctx, "worker-nodes-rev"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("revoked worker auto-finalized into store: err=%v", err)
		}
	})

	t.Run("canceled caller context still persists rollback intent and ClaimJoinTokenBundle rejects rolling-back token", func(t *testing.T) {
		ctx := t.Context()
		baseOrch := &orchestratortest.Fake{}
		baseOrch.PutLiveNode(model.Node{
			Name: "node1", ControlPlane: true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"), PublicAddress: netip.MustParseAddr("203.0.113.10"),
			Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
		})
		st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		revokeCtx, cancelRevoke := context.WithCancel(ctx)
		orch := &cancelOnDeleteJoinTokenOrch{Fake: baseOrch, onDelete: cancelRevoke}
		svc := server.NewServiceWithBootID(orch, st, "boot-cancel-persist")
		defer svc.Shutdown(context.Background())

		tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-ctx-cancel"})
		if err != nil {
			t.Fatal(err)
		}
		if err := svc.RevokeJoinToken(revokeCtx, tok.ID); err == nil {
			t.Fatal("RevokeJoinToken with DeleteJoinToken timeout = nil, want error")
		}

		got, err := st.GetJoinToken(ctx, tok.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.RevokedAt == nil {
			t.Fatalf("RevokedAt not persisted under canceled caller ctx: %+v", got)
		}
		hash := sha256.Sum256([]byte(tok.Bundle.JoinSecret))
		if _, err := st.ClaimJoinTokenBundle(ctx, tok.ID, hash, time.Now().UTC().Add(-time.Minute)); !errors.Is(err, store.ErrConflict) {
			t.Fatalf("ClaimJoinTokenBundle on rolling-back token = %v, want ErrConflict", err)
		}
	})

	t.Run("ListJoinTokens store error fails isolation reconciliation", func(t *testing.T) {
		ctx := t.Context()
		orch := &orchestratortest.Fake{}
		orch.PutLiveNode(model.Node{
			Name: "node1", ControlPlane: true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"), PublicAddress: netip.MustParseAddr("203.0.113.10"),
			Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
		})
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()
		fst := &failingListJoinTokensStore{Store: baseSt}
		svc := server.NewServiceWithBootID(orch, fst, "boot-list-jt-err")
		defer svc.Shutdown(context.Background())

		tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-iso"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			PrivateAddress: "10.0.1.60", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		}); err != nil {
			t.Fatal(err)
		}
		fst.failAfter = 1
		fst.failList = errors.New("sqlite busy")
		err = svc.RevokeJoinToken(ctx, tok.ID)
		if err == nil || !strings.Contains(err.Error(), "reconciling node isolation") {
			t.Fatalf("RevokeJoinToken err = %v, want reconciling node isolation error", err)
		}
	})

	t.Run("failed terminal DB write during RevokeJoinToken preserves rollback intent across restart and blocks worker registration", func(t *testing.T) {
		ctx := t.Context()
		orch := &orchestratortest.Fake{}
		orch.PutLiveNode(model.Node{
			Name: "node1", ControlPlane: true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"), PublicAddress: netip.MustParseAddr("203.0.113.10"),
			Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
		})
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		fst := &failingUpdateJoinTokenStore{Store: baseSt}
		svc := server.NewServiceWithBootID(orch, fst, "boot-revoke-db-fail")
		defer svc.Shutdown(context.Background())

		tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-rev-dbfail"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			PrivateAddress: "10.0.1.71", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		}); err != nil {
			t.Fatal(err)
		}

		fst.mu.Lock()
		fst.failTerminalOnly = true
		fst.failErr = errors.New("injected terminal UpdateJoinToken failure")
		fst.mu.Unlock()

		if err := svc.RevokeJoinToken(ctx, tok.ID); err == nil {
			t.Fatal("RevokeJoinToken = nil despite terminal DB write failure, want error")
		}

		orch.PutLiveNode(model.Node{
			Name: "worker-rev-dbfail", PrivateAddress: netip.MustParseAddr("10.0.1.71"),
			Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		})
		fst.mu.Lock()
		fst.failErr = nil
		fst.mu.Unlock()

		restartedSvc := server.NewServiceWithBootID(orch, baseSt, "boot-revoke-db-restarted")
		defer restartedSvc.Shutdown(context.Background())

		if _, err := restartedSvc.CompleteNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret); !errors.Is(err, store.ErrConflict) {
			t.Fatalf("CompleteNodeJoin after failed terminal revocation write = %v, want ErrConflict", err)
		}
		if err := restartedSvc.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens after restart: %v", err)
		}
		gotTok, err := baseSt.GetJoinToken(ctx, tok.ID)
		if err != nil {
			t.Fatal(err)
		}
		if gotTok.Status != store.JoinTokenRevoked {
			t.Fatalf("token status = %q, want revoked (must not become used)", gotTok.Status)
		}
		if _, err := baseSt.GetNode(ctx, "worker-rev-dbfail"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("revoked worker was registered into store: err=%v", err)
		}
	})

	t.Run("total UpdateJoinToken outage during RevokeJoinToken still blocks in-memory worker registration", func(t *testing.T) {
		ctx := t.Context()
		orch := &orchestratortest.Fake{}
		orch.PutLiveNode(model.Node{
			Name: "node1", ControlPlane: true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"), PublicAddress: netip.MustParseAddr("203.0.113.10"),
			Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
		})
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		fst := &failingUpdateJoinTokenStore{Store: baseSt}
		svc := server.NewServiceWithBootID(orch, fst, "boot-revoke-all-db-fail")
		defer svc.Shutdown(context.Background())

		tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-rev-outage"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			PrivateAddress: "10.0.1.72", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		}); err != nil {
			t.Fatal(err)
		}

		fst.mu.Lock()
		fst.failTerminalOnly = false
		fst.failErr = errors.New("sqlite busy")
		fst.mu.Unlock()

		if err := svc.RevokeJoinToken(ctx, tok.ID); err == nil {
			t.Fatal("RevokeJoinToken = nil during UpdateJoinToken outage, want error")
		}

		orch.PutLiveNode(model.Node{
			Name: "worker-rev-outage", PrivateAddress: netip.MustParseAddr("10.0.1.72"),
			Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		})
		fst.mu.Lock()
		fst.failErr = nil
		fst.mu.Unlock()

		if err := svc.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens after DB recovery: %v", err)
		}
		gotTok, err := baseSt.GetJoinToken(ctx, tok.ID)
		if err != nil {
			t.Fatal(err)
		}
		if gotTok.Status != store.JoinTokenRevoked {
			t.Fatalf("token status = %q, want revoked", gotTok.Status)
		}
		if _, err := baseSt.GetNode(ctx, "worker-rev-outage"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("revoked worker was registered after DB outage: err=%v", err)
		}
	})

	t.Run("ReconcileJoinTokens and explicit rollbacks respect cluster operation lock and preserve rollback intent", func(t *testing.T) {
		ctx := t.Context()
		_, svc, orch, st, _ := newNodeTestEnv(t)

		prepareLive := func(name, ip string, ready bool) server.CreateJoinTokenResponse {
			t.Helper()
			tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: name})
			if err != nil {
				t.Fatalf("CreateJoinToken(%s): %v", name, err)
			}
			if _, err := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
				PrivateAddress: ip, Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
			}); err != nil {
				t.Fatalf("PrepareNodeJoin(%s): %v", name, err)
			}
			orch.PutLiveNode(model.Node{
				Name: name, PrivateAddress: netip.MustParseAddr(ip),
				Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
			})
			if !ready {
				orch.SetNodeNotReady(name, true)
			}
			return tok
		}

		tokExp := prepareLive("worker-lock-exp", "10.0.1.81", false)
		rec, err := st.GetJoinToken(ctx, tokExp.ID)
		if err != nil {
			t.Fatal(err)
		}
		rec.ExpiresAt = time.Now().UTC().Add(-time.Minute)
		if err := st.UpdateJoinToken(ctx, rec); err != nil {
			t.Fatal(err)
		}
		tokFail := prepareLive("worker-lock-fail", "10.0.1.82", true)
		tokRev := prepareLive("worker-lock-rev", "10.0.1.83", true)

		lockHeld := make(chan struct{})
		releaseLock := make(chan struct{})
		holdDone := make(chan error, 1)
		go func() {
			holdDone <- svc.HoldClusterLock(ctx, "cluster.remove", func(holdCtx context.Context, _ string) error {
				close(lockHeld)
				select {
				case <-releaseLock:
				case <-holdCtx.Done():
				}
				return nil
			})
		}()
		<-lockHeld

		if err := svc.ReconcileJoinTokens(ctx); !errors.Is(err, store.ErrLockHeld) {
			t.Fatalf("ReconcileJoinTokens while cluster.remove holds lock = %v, want ErrLockHeld", err)
		}
		if _, err := svc.CompleteNodeJoin(ctx, tokFail.ID, tokFail.Bundle.JoinSecret); !errors.Is(err, store.ErrLockHeld) {
			t.Fatalf("CompleteNodeJoin while cluster.remove holds lock = %v, want ErrLockHeld", err)
		}
		if err := svc.FailNodeJoin(ctx, tokFail.ID, tokFail.Bundle.JoinSecret, "install failed"); !errors.Is(err, store.ErrLockHeld) {
			t.Fatalf("FailNodeJoin while cluster.remove holds lock = %v, want ErrLockHeld", err)
		}
		if err := svc.RevokeJoinToken(ctx, tokRev.ID); !errors.Is(err, store.ErrLockHeld) {
			t.Fatalf("RevokeJoinToken while cluster.remove holds lock = %v, want ErrLockHeld", err)
		}
		liveNodes, _ := orch.Nodes(ctx)
		for _, want := range []string{"worker-lock-exp", "worker-lock-fail", "worker-lock-rev"} {
			if !slices.ContainsFunc(liveNodes, func(n model.NodeState) bool { return n.Name == want }) {
				t.Fatalf("%s was deleted while cluster.remove held the lock: %+v", want, liveNodes)
			}
		}

		close(releaseLock)
		if err := <-holdDone; err != nil {
			t.Fatalf("HoldClusterLock: %v", err)
		}

		if _, err := svc.CompleteNodeJoin(ctx, tokFail.ID, tokFail.Bundle.JoinSecret); !errors.Is(err, store.ErrConflict) {
			t.Fatalf("CompleteNodeJoin after contended FailNodeJoin = %v, want ErrConflict", err)
		}
		if _, err := svc.CompleteNodeJoin(ctx, tokRev.ID, tokRev.Bundle.JoinSecret); !errors.Is(err, store.ErrConflict) {
			t.Fatalf("CompleteNodeJoin after contended RevokeJoinToken = %v, want ErrConflict", err)
		}
		if err := svc.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens after lock release: %v", err)
		}
		liveNodes, _ = orch.Nodes(ctx)
		for _, unwanted := range []string{"worker-lock-exp", "worker-lock-fail", "worker-lock-rev"} {
			if slices.ContainsFunc(liveNodes, func(n model.NodeState) bool { return n.Name == unwanted }) {
				t.Fatalf("%s was not cleaned up after lock release: %+v", unwanted, liveNodes)
			}
			if _, gerr := st.GetNode(ctx, unwanted); !errors.Is(gerr, store.ErrNotFound) {
				t.Fatalf("%s was registered in store after rollback: err=%v", unwanted, gerr)
			}
		}
		if after, _ := st.GetJoinToken(ctx, tokExp.ID); after.Status != store.JoinTokenExpired {
			t.Fatalf("expired token status after lock release = %q, want expired", after.Status)
		}
		if after, _ := st.GetJoinToken(ctx, tokFail.ID); after.Status != store.JoinTokenFailed {
			t.Fatalf("contended failed token status after lock release = %q, want failed", after.Status)
		}
		if after, _ := st.GetJoinToken(ctx, tokRev.ID); after.Status != store.JoinTokenRevoked {
			t.Fatalf("contended revoked token status after lock release = %q, want revoked", after.Status)
		}
	})

	t.Run("contended FailNodeJoin and RevokeJoinToken survive server restart without registering worker", func(t *testing.T) {
		ctx := t.Context()
		orch := &orchestratortest.Fake{}
		orch.PutLiveNode(model.Node{
			Name: "node1", ControlPlane: true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"), PublicAddress: netip.MustParseAddr("203.0.113.10"),
			Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
		})
		st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		svc := server.NewServiceWithBootID(orch, st, "boot-contend-restart-1")
		prepareReady := func(name, ip string) server.CreateJoinTokenResponse {
			t.Helper()
			tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: name})
			if err != nil {
				t.Fatalf("CreateJoinToken(%s): %v", name, err)
			}
			if _, err := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
				PrivateAddress: ip, Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
			}); err != nil {
				t.Fatalf("PrepareNodeJoin(%s): %v", name, err)
			}
			orch.PutLiveNode(model.Node{
				Name: name, PrivateAddress: netip.MustParseAddr(ip),
				Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
			})
			return tok
		}

		tokFail := prepareReady("worker-cr-fail", "10.0.1.91")
		tokRev := prepareReady("worker-cr-rev", "10.0.1.92")

		lockHeld := make(chan struct{})
		releaseLock := make(chan struct{})
		holdDone := make(chan error, 1)
		go func() {
			holdDone <- svc.HoldClusterLock(ctx, "cluster.remove", func(holdCtx context.Context, _ string) error {
				close(lockHeld)
				select {
				case <-releaseLock:
				case <-holdCtx.Done():
				}
				return nil
			})
		}()
		<-lockHeld

		if err := svc.FailNodeJoin(ctx, tokFail.ID, tokFail.Bundle.JoinSecret, "install failed"); !errors.Is(err, store.ErrLockHeld) {
			t.Fatalf("FailNodeJoin under lock = %v, want ErrLockHeld", err)
		}
		if err := svc.RevokeJoinToken(ctx, tokRev.ID); !errors.Is(err, store.ErrLockHeld) {
			t.Fatalf("RevokeJoinToken under lock = %v, want ErrLockHeld", err)
		}

		close(releaseLock)
		if err := <-holdDone; err != nil {
			t.Fatalf("HoldClusterLock: %v", err)
		}
		svc.Shutdown(context.Background())

		restarted := server.NewServiceWithBootID(orch, st, "boot-contend-restart-2")
		defer restarted.Shutdown(context.Background())
		if err := restarted.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens after restart: %v", err)
		}
		if got, _ := st.GetJoinToken(ctx, tokFail.ID); got.Status != store.JoinTokenFailed {
			t.Fatalf("contended failed token after restart = %q, want failed", got.Status)
		}
		if got, _ := st.GetJoinToken(ctx, tokRev.ID); got.Status != store.JoinTokenRevoked {
			t.Fatalf("contended revoked token after restart = %q, want revoked", got.Status)
		}
		for _, name := range []string{"worker-cr-fail", "worker-cr-rev"} {
			if _, gerr := st.GetNode(ctx, name); !errors.Is(gerr, store.ErrNotFound) {
				t.Fatalf("%s registered after restart despite contended rollback: err=%v", name, gerr)
			}
		}
	})

	t.Run("expired token terminal DB write failure persists rollback intent across restart", func(t *testing.T) {
		ctx := t.Context()
		orch := &orchestratortest.Fake{}
		orch.PutLiveNode(model.Node{
			Name: "node1", ControlPlane: true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"), PublicAddress: netip.MustParseAddr("203.0.113.10"),
			Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
		})
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		fst := &failingUpdateJoinTokenStore{Store: baseSt}
		svc := server.NewServiceWithBootID(orch, fst, "boot-exp-term-fail")
		defer svc.Shutdown(context.Background())

		tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-exp-dbfail"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			PrivateAddress: "10.0.1.85", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		}); err != nil {
			t.Fatal(err)
		}
		rec, err := baseSt.GetJoinToken(ctx, tok.ID)
		if err != nil {
			t.Fatal(err)
		}
		rec.ExpiresAt = time.Now().UTC().Add(-time.Minute)
		if err := baseSt.UpdateJoinToken(ctx, rec); err != nil {
			t.Fatal(err)
		}

		fst.mu.Lock()
		fst.failTerminalOnly = true
		fst.failErr = errors.New("injected terminal expire write error")
		fst.mu.Unlock()

		if err := svc.ReconcileJoinTokens(ctx); err == nil {
			t.Fatal("ReconcileJoinTokens = nil despite terminal DB write failure, want error")
		}

		orch.PutLiveNode(model.Node{
			Name: "worker-exp-dbfail", PrivateAddress: netip.MustParseAddr("10.0.1.85"),
			Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		})
		fst.mu.Lock()
		fst.failErr = nil
		fst.mu.Unlock()

		restarted := server.NewServiceWithBootID(orch, baseSt, "boot-exp-restarted")
		defer restarted.Shutdown(context.Background())

		if err := restarted.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens after restart: %v", err)
		}
		gotTok, err := baseSt.GetJoinToken(ctx, tok.ID)
		if err != nil {
			t.Fatal(err)
		}
		if gotTok.Status != store.JoinTokenExpired {
			t.Fatalf("expired token status after restart = %q, want expired", gotTok.Status)
		}
		if _, err := baseSt.GetNode(ctx, "worker-exp-dbfail"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expired worker registered into store after restart: err=%v", err)
		}
	})

	t.Run("PrepareNodeJoin rejects pending token revoked during DB outage and upgrades failed-to-revoked durably", func(t *testing.T) {
		ctx := t.Context()
		orch := &orchestratortest.Fake{}
		orch.PutLiveNode(model.Node{
			Name: "node1", ControlPlane: true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"), PublicAddress: netip.MustParseAddr("203.0.113.10"),
			Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
		})
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		fst := &failingUpdateJoinTokenStore{Store: baseSt}
		svc := server.NewServiceWithBootID(orch, fst, "boot-rev-prepare")
		defer svc.Shutdown(context.Background())

		tokPend, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-pend-rev"})
		if err != nil {
			t.Fatal(err)
		}
		fst.mu.Lock()
		fst.failErr = errors.New("sqlite busy")
		fst.mu.Unlock()
		if err := svc.RevokeJoinToken(ctx, tokPend.ID); err == nil {
			t.Fatal("RevokeJoinToken during outage = nil, want error")
		}
		fst.mu.Lock()
		fst.failErr = nil
		fst.mu.Unlock()

		if _, err := svc.PrepareNodeJoin(ctx, tokPend.ID, "wrong-secret", server.PrepareNodeJoinRequest{
			PrivateAddress: "10.0.1.86", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048, Mode: "cli",
		}); !errors.Is(err, auth.ErrInvalidToken) {
			t.Fatalf("PrepareNodeJoin(wrong secret on pending-rollback token) = %v, want ErrInvalidToken", err)
		}
		if _, err := svc.PrepareNodeJoin(ctx, tokPend.ID, tokPend.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			PrivateAddress: "10.0.1.86", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048, Mode: "cli",
		}); !errors.Is(err, store.ErrConflict) {
			t.Fatalf("PrepareNodeJoin(cli) on pending-rollback token = %v, want ErrConflict", err)
		}

		tokUpg, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-upg"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.PrepareNodeJoin(ctx, tokUpg.ID, tokUpg.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			PrivateAddress: "10.0.1.87", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		}); err != nil {
			t.Fatal(err)
		}
		orch.PutLiveNode(model.Node{
			Name: "worker-upg", PrivateAddress: netip.MustParseAddr("10.0.1.87"),
			Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		})
		orch.Fail("DeleteNode", errors.New("api down"))
		if err := svc.FailNodeJoin(ctx, tokUpg.ID, tokUpg.Bundle.JoinSecret, "install failed"); err == nil {
			t.Fatal("FailNodeJoin = nil despite DeleteNode failure")
		}
		fst.mu.Lock()
		fst.failErr = errors.New("sqlite busy")
		fst.mu.Unlock()
		if err := svc.RevokeJoinToken(ctx, tokUpg.ID); err == nil {
			t.Fatal("RevokeJoinToken during outage = nil")
		}
		fst.mu.Lock()
		fst.failErr = nil
		fst.mu.Unlock()
		if err := svc.ReconcileJoinTokens(ctx); err == nil {
			t.Fatal("ReconcileJoinTokens with DeleteNode still failing = nil")
		}
		orch.Fail("DeleteNode", nil)
		restarted := server.NewServiceWithBootID(orch, baseSt, "boot-upg-restarted")
		defer restarted.Shutdown(context.Background())
		if err := restarted.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens after restart: %v", err)
		}
		gotUpg, err := baseSt.GetJoinToken(ctx, tokUpg.ID)
		if err != nil {
			t.Fatal(err)
		}
		if gotUpg.Status != store.JoinTokenRevoked {
			t.Fatalf("upgraded token status after restart = %q, want revoked", gotUpg.Status)
		}
	})

	t.Run("PrepareNodeJoin UpdateJoinToken failure rolls back token instead of leaving active pending token", func(t *testing.T) {
		ctx := t.Context()
		orch := &orchestratortest.Fake{}
		orch.PutLiveNode(model.Node{
			Name: "node1", ControlPlane: true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"), PublicAddress: netip.MustParseAddr("203.0.113.10"),
			Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
		})
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		fst := &failingUpdateJoinTokenStore{Store: baseSt, failPreparedOnly: true, failErr: errors.New("prepare write failed")}
		svc := server.NewServiceWithBootID(orch, fst, "boot-prep-update-fail")
		defer svc.Shutdown(context.Background())

		tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-prep-fail"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			PrivateAddress: "10.0.1.88", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		}); err == nil {
			t.Fatal("PrepareNodeJoin = nil despite UpdateJoinToken failure")
		}
		got, err := baseSt.GetJoinToken(ctx, tok.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != store.JoinTokenFailed {
			t.Fatalf("token status after prepare write failure = %q, want failed", got.Status)
		}
	})

	t.Run("PrepareNodeJoin UpdateJoinToken failure with failed isolation rollback stays non-terminal for reconciliation retry", func(t *testing.T) {
		ctx := t.Context()
		baseOrch := &orchestratortest.Fake{}
		baseOrch.PutLiveNode(model.Node{
			Name: "node1", ControlPlane: true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"), PublicAddress: netip.MustParseAddr("203.0.113.10"),
			Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
		})
		orch := &selectiveIsolationFailOrch{Fake: baseOrch, failCall: 2, failErr: errors.New("netpol rollback failed")}
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		fst := &failingUpdateJoinTokenStore{Store: baseSt, failPreparedOnly: true, failErr: errors.New("prepare write failed")}
		svc := server.NewServiceWithBootID(orch, fst, "boot-prep-iso-rollback-fail")
		defer svc.Shutdown(context.Background())

		tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-prep-iso-fail"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			PrivateAddress: "10.0.1.89", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		}); err == nil {
			t.Fatal("PrepareNodeJoin = nil despite UpdateJoinToken failure")
		}
		mid, err := baseSt.GetJoinToken(ctx, tok.ID)
		if err != nil {
			t.Fatal(err)
		}
		if mid.Status.Terminal() {
			t.Fatalf("token marked terminal %q despite failed isolation rollback", mid.Status)
		}
		if mid.BundleFetchedAt == nil || mid.Error == "" {
			t.Fatalf("expected non-terminal rollback intent with BundleFetchedAt and Error, got %+v", mid)
		}

		callsBefore := len(baseOrch.NetpolCalls())
		restarted := server.NewServiceWithBootID(orch, baseSt, "boot-prep-iso-restarted")
		defer restarted.Shutdown(context.Background())
		if err := restarted.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens after restart: %v", err)
		}
		callsAfter := baseOrch.NetpolCalls()
		if len(callsAfter) <= callsBefore || callsAfter[len(callsAfter)-1] != "add= leave=" {
			t.Fatalf("ReconcileJoinTokens did not retry isolation cleanup: before=%d calls=%v", callsBefore, callsAfter)
		}
		after, err := baseSt.GetJoinToken(ctx, tok.ID)
		if err != nil {
			t.Fatal(err)
		}
		if after.Status != store.JoinTokenFailed {
			t.Fatalf("token status after isolation retry = %q, want failed", after.Status)
		}
	})

	t.Run("PrepareNodeJoin isolation failure with failed rollback stays non-terminal for reconciliation retry", func(t *testing.T) {
		ctx := t.Context()
		baseOrch := &orchestratortest.Fake{}
		baseOrch.PutLiveNode(model.Node{
			Name: "node1", ControlPlane: true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"), PublicAddress: netip.MustParseAddr("203.0.113.10"),
			Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
		})
		orch := &selectiveIsolationFailOrch{Fake: baseOrch, failUntil: 2, failErr: errors.New("apiserver unavailable")}
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		svc := server.NewServiceWithBootID(orch, baseSt, "boot-prep-iso-first-fail")
		defer svc.Shutdown(context.Background())

		tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-prep-iso-first"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			PrivateAddress: "10.0.1.90", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		}); err == nil {
			t.Fatal("PrepareNodeJoin = nil despite ReconcileNodeIsolation failure")
		}
		mid, err := baseSt.GetJoinToken(ctx, tok.ID)
		if err != nil {
			t.Fatal(err)
		}
		if mid.Status.Terminal() {
			t.Fatalf("token marked terminal %q despite failed isolation rollback", mid.Status)
		}
		if err := svc.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens after isolation recovery: %v", err)
		}
		if calls := baseOrch.NetpolCalls(); len(calls) == 0 || calls[len(calls)-1] != "add= leave=" {
			t.Fatalf("ReconcileJoinTokens did not run isolation cleanup: calls=%v", calls)
		}
		after, err := baseSt.GetJoinToken(ctx, tok.ID)
		if err != nil {
			t.Fatal(err)
		}
		if after.Status != store.JoinTokenFailed {
			t.Fatalf("token status after retry = %q, want failed", after.Status)
		}
	})

	t.Run("PrepareNodeJoin total SQLite outage and restart unblocks replacement and reconciles stale policy", func(t *testing.T) {
		ctx := t.Context()
		baseOrch := &orchestratortest.Fake{}
		baseOrch.PutLiveNode(model.Node{
			Name: "node1", ControlPlane: true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"), PublicAddress: netip.MustParseAddr("203.0.113.10"),
			Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
		})
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		fst := &outageJoinTokenStore{Store: baseSt, failPreparedUpdateAndFollowingReads: true}
		svc := server.NewServiceWithBootID(baseOrch, fst, "boot-prep-outage-1")

		tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-prep-outage", PrivateAddress: "10.0.1.93"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			PrivateAddress: "10.0.1.93", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		}); err == nil {
			t.Fatal("PrepareNodeJoin = nil during total SQLite outage, want error")
		}

		fst.mu.Lock()
		fst.outageActive = false
		fst.failPreparedUpdateAndFollowingReads = false
		fst.mu.Unlock()
		svc.Shutdown(context.Background())

		restarted := server.NewServiceWithBootID(baseOrch, baseSt, "boot-prep-outage-2")
		defer restarted.Shutdown(context.Background())

		if _, err := restarted.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-prep-outage", PrivateAddress: "10.0.1.93"}); err != nil {
			t.Fatalf("replacement CreateJoinToken blocked by orphaned prep token: %v", err)
		}
		callsBefore := len(baseOrch.NetpolCalls())
		if err := restarted.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens on orphaned prep token after restart: %v", err)
		}
		if calls := baseOrch.NetpolCalls(); len(calls) <= callsBefore || calls[len(calls)-1] != "add= leave=" {
			t.Fatalf("ReconcileJoinTokens did not clean up stale policy after restart: calls=%v", calls)
		}
		got, err := baseSt.GetJoinToken(ctx, tok.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != store.JoinTokenFailed {
			t.Fatalf("orphaned prep token status after restart reconcile = %q, want failed", got.Status)
		}
	})

	t.Run("FailNodeJoin with interrupted-prep sentinel rolls back prepared token", func(t *testing.T) {
		ctx := t.Context()
		_, svc, orch, st, _ := newNodeTestEnv(t)

		tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-sentinel"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			PrivateAddress: "10.0.1.94", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		}); err != nil {
			t.Fatal(err)
		}
		orch.PutLiveNode(model.Node{
			Name: "worker-sentinel", PrivateAddress: netip.MustParseAddr("10.0.1.94"),
			Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		})
		if err := svc.FailNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, "join preparation interrupted"); err != nil {
			t.Fatalf("FailNodeJoin(sentinel): %v", err)
		}
		got, err := st.GetJoinToken(ctx, tok.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != store.JoinTokenFailed {
			t.Fatalf("token status = %q, want failed", got.Status)
		}
		liveNodes, _ := orch.Nodes(ctx)
		if slices.ContainsFunc(liveNodes, func(n model.NodeState) bool { return n.Name == "worker-sentinel" }) {
			t.Fatalf("worker-sentinel survived FailNodeJoin with sentinel reason: %+v", liveNodes)
		}
	})

	t.Run("stale orphanedPrep snapshot with transient GetJoinToken error does not poison prepared token", func(t *testing.T) {
		ctx := t.Context()
		baseOrch := &orchestratortest.Fake{}
		baseOrch.PutLiveNode(model.Node{
			Name: "node1", ControlPlane: true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"), PublicAddress: netip.MustParseAddr("203.0.113.10"),
			Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
		})
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		isoEntered := make(chan struct{})
		releaseIso := make(chan struct{})
		orch := &blockingIsolationOrch{Fake: baseOrch, entered: isoEntered, release: releaseIso}
		pst := &stalePrepRaceStore{Store: baseSt, listPaused: make(chan struct{}), listResume: make(chan struct{})}
		svc := server.NewServiceWithBootID(orch, pst, "boot-stale-orphaned-prep")
		defer svc.Shutdown(context.Background())

		tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-stale-prep"})
		if err != nil {
			t.Fatal(err)
		}

		prepDone := make(chan error, 1)
		go func() {
			_, perr := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
				PrivateAddress: "10.0.1.96", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
			})
			prepDone <- perr
		}()
		<-isoEntered

		pst.mu.Lock()
		pst.pauseNextList = true
		pst.mu.Unlock()
		recDone := make(chan error, 1)
		go func() {
			recDone <- svc.ReconcileJoinTokens(ctx)
		}()
		<-pst.listPaused

		close(releaseIso)
		if err := <-prepDone; err != nil {
			t.Fatalf("PrepareNodeJoin: %v", err)
		}

		pst.mu.Lock()
		pst.failGetCount = 2
		pst.mu.Unlock()
		close(pst.listResume)
		_ = <-recDone

		baseOrch.PutLiveNode(model.Node{
			Name: "worker-stale-prep", PrivateAddress: netip.MustParseAddr("10.0.1.96"),
			Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		})
		if err := svc.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("ReconcileJoinTokens after recovery: %v", err)
		}
		got, err := baseSt.GetJoinToken(ctx, tok.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != store.JoinTokenUsed {
			t.Fatalf("healthy prepared token poisoned: status=%q err=%q, want used", got.Status, got.Error)
		}
		if _, err := baseSt.GetNode(ctx, "worker-stale-prep"); err != nil {
			t.Fatalf("healthy prepared worker not registered: %v", err)
		}
	})

	t.Run("seeded state-machine over join token rollbacks, faults, and cluster lock contention", func(t *testing.T) {
		ctx := t.Context()
		const seed uint64 = 2026122199
		rng := rand.New(rand.NewPCG(seed, seed^0x3c3c))
		t.Logf("seed=%d", seed)

		baseOrch := &orchestratortest.Fake{}
		baseOrch.PutLiveNode(model.Node{
			Name: "node1", ControlPlane: true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"), PublicAddress: netip.MustParseAddr("203.0.113.10"),
			Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
		})
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		fst := &failingUpdateJoinTokenStore{Store: baseSt}
		svc := server.NewServiceWithBootID(baseOrch, fst, "boot-jt-sm")
		var releaseLock chan struct{}
		var holdDone chan error
		releaseHeldLock := func() {
			if releaseLock != nil {
				close(releaseLock)
				if err := <-holdDone; err != nil {
					t.Fatalf("HoldClusterLock: %v", err)
				}
				releaseLock = nil
				holdDone = nil
			}
		}
		defer func() {
			releaseHeldLock()
			svc.Shutdown(context.Background())
		}()

		type modelTok struct {
			id      string
			secret  string
			name    string
			ip      string
			used    bool
			revoked bool
			failed  bool
		}
		var tokens []*modelTok
		for i := range 6 {
			name := fmt.Sprintf("worker-sm-%d", i)
			ip := fmt.Sprintf("10.0.2.%d", 10+i)
			created, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: name})
			if err != nil {
				t.Fatalf("CreateJoinToken(%s): %v", name, err)
			}
			if _, err := svc.PrepareNodeJoin(ctx, created.ID, created.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
				PrivateAddress: ip, Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
			}); err != nil {
				t.Fatalf("PrepareNodeJoin(%s): %v", name, err)
			}
			baseOrch.PutLiveNode(model.Node{
				Name: name, PrivateAddress: netip.MustParseAddr(ip),
				Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
			})
			tokens = append(tokens, &modelTok{id: created.ID, secret: created.Bundle.JoinSecret, name: name, ip: ip})
		}

		nextDyn := 0
		for step := range 80 {
			tok := tokens[rng.IntN(len(tokens))]
			switch rng.IntN(9) {
			case 0:
				fst.mu.Lock()
				fst.failPreparedOnly = false
				fst.failTerminalOnly = rng.IntN(2) == 0
				fst.failErr = errors.New("injected store write fault")
				fst.mu.Unlock()
			case 1:
				fst.mu.Lock()
				fst.failErr = nil
				fst.failPreparedOnly = false
				fst.mu.Unlock()
				baseOrch.Fail("DeleteNode", nil)
				baseOrch.Fail("DeleteJoinToken", nil)
				baseOrch.Fail("ReconcileNodeIsolation", nil)
			case 2:
				if rng.IntN(2) == 0 {
					baseOrch.Fail("DeleteNode", errors.New("injected delete node fault"))
				} else {
					baseOrch.Fail("ReconcileNodeIsolation", errors.New("injected netpol fault"))
				}
			case 3:
				if !tok.used {
					if rec, gerr := baseSt.GetJoinToken(ctx, tok.id); gerr == nil && !rec.Status.Terminal() {
						tok.revoked = true
					}
				}
				nodesBefore, _ := baseOrch.Nodes(ctx)
				_ = svc.RevokeJoinToken(ctx, tok.id)
				if releaseLock != nil {
					if nodesAfter, _ := baseOrch.Nodes(ctx); len(nodesAfter) != len(nodesBefore) {
						t.Fatalf("step %d: RevokeJoinToken mutated live nodes while lock held", step)
					}
				}
			case 4:
				if !tok.used && !tok.revoked {
					if rec, gerr := baseSt.GetJoinToken(ctx, tok.id); gerr == nil && !rec.Status.Terminal() {
						tok.failed = true
					}
				}
				nodesBefore, _ := baseOrch.Nodes(ctx)
				_ = svc.FailNodeJoin(ctx, tok.id, tok.secret, "join failed")
				if releaseLock != nil {
					if nodesAfter, _ := baseOrch.Nodes(ctx); len(nodesAfter) != len(nodesBefore) {
						t.Fatalf("step %d: FailNodeJoin mutated live nodes while lock held", step)
					}
				}
			case 5:
				nodesBefore, _ := baseOrch.Nodes(ctx)
				recErr := svc.ReconcileJoinTokens(ctx)
				if releaseLock != nil {
					if nodesAfter, _ := baseOrch.Nodes(ctx); len(nodesAfter) != len(nodesBefore) {
						t.Fatalf("step %d: ReconcileJoinTokens mutated live nodes while lock held (%d -> %d, err=%v)", step, len(nodesBefore), len(nodesAfter), recErr)
					}
				}
				for _, mt := range tokens {
					if !mt.revoked && !mt.failed {
						if rec, gerr := baseSt.GetJoinToken(ctx, mt.id); gerr == nil && rec.Status == store.JoinTokenUsed {
							mt.used = true
						} else if _, nerr := baseSt.GetNode(ctx, mt.name); nerr == nil {
							mt.used = true
						}
					}
				}
			case 6:
				if releaseLock == nil {
					lockHeld := make(chan struct{})
					releaseLock = make(chan struct{})
					holdDone = make(chan error, 1)
					rel := releaseLock
					go func() {
						holdDone <- svc.HoldClusterLock(ctx, "cluster.remove", func(holdCtx context.Context, _ string) error {
							close(lockHeld)
							select {
							case <-rel:
							case <-holdCtx.Done():
							}
							return nil
						})
					}()
					<-lockHeld
				} else {
					releaseHeldLock()
				}
			case 7:
				if releaseLock != nil {
					break
				}
				allDurable := true
				for _, mt := range tokens {
					if mt.revoked {
						rec, gerr := baseSt.GetJoinToken(ctx, mt.id)
						if gerr != nil || (rec.RevokedAt == nil && !rec.Status.Terminal()) {
							allDurable = false
							break
						}
					} else if mt.failed {
						rec, gerr := baseSt.GetJoinToken(ctx, mt.id)
						if gerr != nil || (rec.Error == "" && rec.RevokedAt == nil && !rec.Status.Terminal() && !(rec.Status == store.JoinTokenPending && rec.BundleFetchedAt != nil)) {
							allDurable = false
							break
						}
					}
				}
				if allDurable {
					svc.Shutdown(context.Background())
					svc = server.NewServiceWithBootID(baseOrch, fst, fmt.Sprintf("boot-jt-sm-%d", step))
				}
			case 8:
				if releaseLock != nil || nextDyn >= 4 {
					break
				}
				name := fmt.Sprintf("worker-dyn-%d", nextDyn)
				ip := fmt.Sprintf("10.0.3.%d", 10+nextDyn)
				nextDyn++
				created, cerr := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: name})
				if cerr != nil {
					break
				}
				fst.mu.Lock()
				prevErr := fst.failErr
				prevPrep := fst.failPreparedOnly
				fst.failPreparedOnly = true
				fst.failErr = errors.New("injected prepare write failure")
				fst.mu.Unlock()
				baseOrch.Fail("ReconcileNodeIsolation", errors.New("injected rollback netpol failure"))
				_, perr := svc.PrepareNodeJoin(ctx, created.ID, created.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
					PrivateAddress: ip, Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
				})
				fst.mu.Lock()
				fst.failErr = prevErr
				fst.failPreparedOnly = prevPrep
				fst.mu.Unlock()
				if perr != nil {
					rec, gerr := baseSt.GetJoinToken(ctx, created.ID)
					if gerr == nil && rec.Status.Terminal() {
						t.Fatalf("step %d: failed PrepareNodeJoin with failing isolation marked token terminal %q", step, rec.Status)
					}
					tokens = append(tokens, &modelTok{id: created.ID, secret: created.Bundle.JoinSecret, name: name, ip: ip, failed: true})
				}
			}
			for _, mt := range tokens {
				if mt.revoked || mt.failed {
					if _, gerr := baseSt.GetNode(ctx, mt.name); gerr == nil {
						t.Fatalf("step %d: rolled-back worker %s was registered into store!", step, mt.name)
					}
					rec, gerr := baseSt.GetJoinToken(ctx, mt.id)
					if gerr == nil && rec.Status == store.JoinTokenUsed {
						t.Fatalf("step %d: rolled-back token %s became used!", step, mt.id)
					}
				}
			}
		}

		releaseHeldLock()
		fst.mu.Lock()
		fst.failErr = nil
		fst.failPreparedOnly = false
		fst.mu.Unlock()
		baseOrch.Fail("DeleteNode", nil)
		baseOrch.Fail("DeleteJoinToken", nil)
		baseOrch.Fail("ReconcileNodeIsolation", nil)
		if err := svc.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("final ReconcileJoinTokens: %v", err)
		}
		for _, mt := range tokens {
			if mt.revoked {
				rec, _ := baseSt.GetJoinToken(ctx, mt.id)
				if rec.Status != store.JoinTokenRevoked {
					t.Fatalf("revoked token %s final status = %q, want revoked", mt.id, rec.Status)
				}
			} else if mt.failed {
				rec, _ := baseSt.GetJoinToken(ctx, mt.id)
				if rec.Status != store.JoinTokenFailed {
					t.Fatalf("failed token %s final status = %q, want failed", mt.id, rec.Status)
				}
			}
		}
	})
	t.Run("stale ReconcileJoinTokens ListJoinTokens does not prune a concurrent pending rollback", func(t *testing.T) {
		ctx := t.Context()
		orch := &orchestratortest.Fake{}
		orch.PutLiveNode(model.Node{
			Name: "node1", ControlPlane: true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"), PublicAddress: netip.MustParseAddr("203.0.113.10"),
			Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
		})
		baseSt, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer baseSt.Close()

		paused := make(chan struct{})
		resume := make(chan struct{})
		fst := &pausingListAndFailUpdateStore{
			failingUpdateJoinTokenStore: failingUpdateJoinTokenStore{Store: baseSt},
			pauseNextList:               true,
			paused:                      paused,
			resume:                      resume,
		}
		svc := server.NewServiceWithBootID(orch, fst, "boot-prune-seq")
		defer svc.Shutdown(context.Background())

		recDone := make(chan error, 1)
		go func() {
			recDone <- svc.ReconcileJoinTokens(ctx)
		}()
		<-paused

		tok, err := svc.CreateJoinToken(ctx, server.CreateJoinTokenRequest{Name: "worker-seq"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.PrepareNodeJoin(ctx, tok.ID, tok.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
			PrivateAddress: "10.0.1.95", Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		}); err != nil {
			t.Fatal(err)
		}
		fst.mu.Lock()
		fst.failErr = errors.New("sqlite busy")
		fst.mu.Unlock()
		if err := svc.RevokeJoinToken(ctx, tok.ID); err == nil {
			t.Fatal("RevokeJoinToken during outage = nil, want error")
		}
		fst.mu.Lock()
		fst.failErr = nil
		fst.mu.Unlock()

		close(resume)
		if err := <-recDone; err != nil {
			t.Fatalf("first ReconcileJoinTokens: %v", err)
		}

		orch.PutLiveNode(model.Node{
			Name: "worker-seq", PrivateAddress: netip.MustParseAddr("10.0.1.95"),
			Interface: "enp0s5", Architecture: "amd64", MemoryMiB: 2048,
		})
		if err := svc.ReconcileJoinTokens(ctx); err != nil {
			t.Fatalf("second ReconcileJoinTokens: %v", err)
		}
		got, err := baseSt.GetJoinToken(ctx, tok.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != store.JoinTokenRevoked {
			t.Fatalf("token status = %q, want revoked (concurrent pending rollback was pruned)", got.Status)
		}
		if _, err := baseSt.GetNode(ctx, "worker-seq"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("revoked worker registered after stale prune: err=%v", err)
		}
	})
}

type pausingListAndFailUpdateStore struct {
	failingUpdateJoinTokenStore
	listMu        sync.Mutex
	pauseNextList bool
	paused        chan struct{}
	resume        chan struct{}
}

func (p *pausingListAndFailUpdateStore) ListJoinTokens(ctx context.Context) ([]store.JoinTokenRecord, error) {
	toks, err := p.failingUpdateJoinTokenStore.ListJoinTokens(ctx)
	p.listMu.Lock()
	shouldPause := p.pauseNextList
	p.pauseNextList = false
	p.listMu.Unlock()
	if shouldPause {
		close(p.paused)
		<-p.resume
	}
	return toks, err
}

type failingUpdateJoinTokenStore struct {
	store.Store
	mu               sync.Mutex
	failTerminalOnly bool
	failPreparedOnly bool
	failErr          error
}

func (f *failingUpdateJoinTokenStore) UpdateJoinToken(ctx context.Context, tok store.JoinTokenRecord) error {
	f.mu.Lock()
	err := f.failErr
	termOnly := f.failTerminalOnly
	prepOnly := f.failPreparedOnly
	f.mu.Unlock()
	if err != nil {
		if prepOnly && tok.Status == store.JoinTokenPrepared {
			return err
		}
		if !prepOnly && (!termOnly || tok.Status.Terminal()) {
			return err
		}
	}
	return f.Store.UpdateJoinToken(ctx, tok)
}

type failingListJoinTokensStore struct {
	store.Store
	calls     int
	failAfter int
	failList  error
}

func (f *failingListJoinTokensStore) ListJoinTokens(ctx context.Context) ([]store.JoinTokenRecord, error) {
	if f.failList != nil {
		f.calls++
		if f.calls > f.failAfter {
			return nil, f.failList
		}
	}
	return f.Store.ListJoinTokens(ctx)
}

type cancelOnDeleteJoinTokenOrch struct {
	*orchestratortest.Fake
	onDelete func()
}

func (o *cancelOnDeleteJoinTokenOrch) DeleteJoinToken(ctx context.Context, id string) error {
	if o.onDelete != nil {
		o.onDelete()
		return context.DeadlineExceeded
	}
	return o.Fake.DeleteJoinToken(ctx, id)
}

type selectiveIsolationFailOrch struct {
	*orchestratortest.Fake
	mu        sync.Mutex
	calls     int
	failCall  int
	failUntil int
	failErr   error
}

func (o *selectiveIsolationFailOrch) ReconcileNodeIsolation(ctx context.Context, pending []model.Node, leaving string) error {
	o.mu.Lock()
	o.calls++
	n := o.calls
	fail := (o.failCall > 0 && n == o.failCall) || (o.failUntil > 0 && n <= o.failUntil)
	err := o.failErr
	o.mu.Unlock()
	if fail {
		return err
	}
	return o.Fake.ReconcileNodeIsolation(ctx, pending, leaving)
}

type outageJoinTokenStore struct {
	store.Store
	mu                                  sync.Mutex
	failPreparedUpdateAndFollowingReads bool
	outageActive                        bool
}

func (s *outageJoinTokenStore) UpdateJoinToken(ctx context.Context, tok store.JoinTokenRecord) error {
	s.mu.Lock()
	if s.failPreparedUpdateAndFollowingReads && tok.Status == store.JoinTokenPrepared {
		s.outageActive = true
		s.mu.Unlock()
		return errors.New("sqlite write outage")
	}
	active := s.outageActive
	s.mu.Unlock()
	if active {
		return errors.New("sqlite write outage")
	}
	return s.Store.UpdateJoinToken(ctx, tok)
}

func (s *outageJoinTokenStore) GetJoinToken(ctx context.Context, id string) (store.JoinTokenRecord, error) {
	s.mu.Lock()
	active := s.outageActive
	s.mu.Unlock()
	if active {
		return store.JoinTokenRecord{}, errors.New("sqlite read outage")
	}
	return s.Store.GetJoinToken(ctx, id)
}

type blockingIsolationOrch struct {
	*orchestratortest.Fake
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (o *blockingIsolationOrch) ReconcileNodeIsolation(ctx context.Context, pending []model.Node, leaving string) error {
	if len(pending) > 0 {
		o.once.Do(func() {
			close(o.entered)
			select {
			case <-o.release:
			case <-ctx.Done():
			}
		})
	}
	return o.Fake.ReconcileNodeIsolation(ctx, pending, leaving)
}

type stalePrepRaceStore struct {
	store.Store
	mu            sync.Mutex
	pauseNextList bool
	listPaused    chan struct{}
	listResume    chan struct{}
	failGetCount  int
}

func (s *stalePrepRaceStore) ListJoinTokens(ctx context.Context) ([]store.JoinTokenRecord, error) {
	toks, err := s.Store.ListJoinTokens(ctx)
	s.mu.Lock()
	pause := s.pauseNextList
	s.pauseNextList = false
	s.mu.Unlock()
	if pause {
		close(s.listPaused)
		<-s.listResume
	}
	return toks, err
}

func (s *stalePrepRaceStore) GetJoinToken(ctx context.Context, id string) (store.JoinTokenRecord, error) {
	s.mu.Lock()
	fail := s.failGetCount > 0
	if fail {
		s.failGetCount--
	}
	s.mu.Unlock()
	if fail {
		return store.JoinTokenRecord{}, errors.New("transient GetJoinToken error")
	}
	return s.Store.GetJoinToken(ctx, id)
}

func TestBeginUninstallReservationMutualExclusionAndStrictRemoveGuards(t *testing.T) {
	t.Parallel()
	ts, svc, orch, st, tok := newNodeTestEnv(t)

	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name: "node2", PrivateAddress: netip.MustParseAddr("10.0.0.2"), Architecture: "amd64", MemoryMiB: 2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := st.UpsertNode(t.Context(), store.NodeRecord{
		Name: "node2", Target: "root@10.0.0.2:22", HostKey: "ssh-ed25519 AAAA", PrivateAddress: "10.0.0.2",
		Architecture: "amd64", MemoryMiB: 2048, Status: store.NodeStatusActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	ov, err := svc.NodesOverview(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.BeginNodeUninstall(t.Context(), "node2", server.BeginNodeUninstallRequest{
		ExpectedClusterRevision: ov.ClusterRevision,
	}); !errors.Is(err, server.ErrNodeNotDrained) {
		t.Fatalf("BeginNodeUninstall on active worker = %v, want ErrNodeNotDrained", err)
	}
	if op, _, err := svc.RemoveNode(t.Context(), "node2", server.RemoveNodeRequest{
		ExpectedClusterRevision: ov.ClusterRevision, Uninstalled: true,
	}); err == nil {
		evs := collectSSEEvents(t, ts, tok, op.ID)
		if evs[len(evs)-1].Type != "error" {
			t.Fatalf("RemoveNode(Uninstalled:true) on active worker succeeded: %+v", evs)
		}
	}

	drainOp, _, err := svc.DrainNode(t.Context(), "node2", server.DrainNodeRequest{ExpectedClusterRevision: ov.ClusterRevision})
	if err != nil {
		t.Fatalf("DrainNode: %v", err)
	}
	drainEvs := collectSSEEvents(t, ts, tok, drainOp.ID)
	if drainEvs[len(drainEvs)-1].Type != "done" {
		t.Fatalf("DrainNode failed: %+v", drainEvs)
	}
	ov2, _ := svc.NodesOverview(t.Context())
	if _, err := svc.BeginNodeUninstall(t.Context(), "node2", server.BeginNodeUninstallRequest{
		ExpectedClusterRevision: ov2.ClusterRevision,
		ExpectedTarget:          "root@10.0.0.99:22",
	}); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("BeginNodeUninstall(wrong target) = %v, want ErrConflict", err)
	}
	if _, err := svc.BeginNodeUninstall(t.Context(), "node2", server.BeginNodeUninstallRequest{
		ExpectedClusterRevision: ov2.ClusterRevision,
		ExpectedHostKey:         "ssh-ed25519 WRONG",
	}); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("BeginNodeUninstall(wrong host key) = %v, want ErrConflict", err)
	}
	if _, err := svc.BeginNodeUninstall(t.Context(), "node2", server.BeginNodeUninstallRequest{
		ExpectedClusterRevision: ov2.ClusterRevision,
		ExpectedPrivateAddress:  "10.0.0.99",
	}); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("BeginNodeUninstall(wrong address) = %v, want ErrConflict", err)
	}
	res, err := svc.BeginNodeUninstall(t.Context(), "node2", server.BeginNodeUninstallRequest{
		ExpectedClusterRevision: ov2.ClusterRevision,
		ExpectedTarget:          "root@10.0.0.2:22",
		ExpectedHostKey:         "ssh-ed25519 AAAA",
		ExpectedPrivateAddress:  "10.0.0.2",
	})
	if err != nil || res.ReservationID == "" {
		t.Fatalf("BeginNodeUninstall = (%+v, %v)", res, err)
	}

	if _, err := svc.CancelNodeRemove(t.Context(), "node2", server.CancelNodeRemoveRequest{
		ExpectedClusterRevision: res.ClusterRevision,
	}); err == nil {
		t.Fatal("CancelNodeRemove succeeded on uninstalling node, want conflict error")
	}

	badRmOp, _, err := svc.RemoveNode(t.Context(), "node2", server.RemoveNodeRequest{
		ExpectedClusterRevision: res.ClusterRevision,
		Uninstalled:             true,
		UninstallToken:          "wrong-token",
	})
	if err == nil {
		evs := collectSSEEvents(t, ts, tok, badRmOp.ID)
		if evs[len(evs)-1].Type != "error" {
			t.Fatalf("RemoveNode with wrong reservation token succeeded: %+v", evs)
		}
	}

	okRmOp, _, err := svc.RemoveNode(t.Context(), "node2", server.RemoveNodeRequest{
		ExpectedClusterRevision: res.ClusterRevision,
		Uninstalled:             true,
		UninstallToken:          res.ReservationID,
		IdempotencyKey:          "rm-node2-key",
	})
	if err != nil {
		t.Fatalf("RemoveNode(valid token): %v", err)
	}
	okEvs := collectSSEEvents(t, ts, tok, okRmOp.ID)
	if okEvs[len(okEvs)-1].Type != "done" {
		t.Fatalf("RemoveNode(valid token) failed: %+v", okEvs)
	}
	if _, err := st.GetNode(t.Context(), "node2"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("node2 still in store after RemoveNode: %v", err)
	}

	if _, _, err := svc.RemoveNode(t.Context(), "node3", server.RemoveNodeRequest{
		ExpectedClusterRevision: res.ClusterRevision,
		Uninstalled:             true,
		UninstallToken:          res.ReservationID,
		IdempotencyKey:          "rm-node2-key",
	}); !errors.Is(err, store.ErrIdempotencyConflict) {
		t.Fatalf("RemoveNode idempotency key reuse on different node = %v, want ErrIdempotencyConflict", err)
	}
	dupOp, dedup, err := svc.RemoveNode(t.Context(), "node2", server.RemoveNodeRequest{
		ExpectedClusterRevision: res.ClusterRevision,
		Uninstalled:             true,
		UninstallToken:          res.ReservationID,
		IdempotencyKey:          "rm-node2-key",
	})
	if err != nil || !dedup || dupOp.ID != okRmOp.ID {
		t.Fatalf("RemoveNode identical retry = (%+v, dedup=%v, err=%v), want %s", dupOp, dedup, err, okRmOp.ID)
	}
}

func TestBeginUninstallAllowsEmptyStoredSSHMetadataAndRacesCancelCleanly(t *testing.T) {
	t.Parallel()
	ts, svc, orch, st, tok := newNodeTestEnv(t)

	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name: "node3", PrivateAddress: netip.MustParseAddr("10.0.0.3"), Architecture: "amd64", MemoryMiB: 2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := st.UpsertNode(t.Context(), store.NodeRecord{
		Name: "node3", PrivateAddress: "10.0.0.3",
		Architecture: "amd64", MemoryMiB: 2048, Status: store.NodeStatusActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	ov, _ := svc.NodesOverview(t.Context())
	drainOp, _, err := svc.DrainNode(t.Context(), "node3", server.DrainNodeRequest{ExpectedClusterRevision: ov.ClusterRevision})
	if err != nil {
		t.Fatal(err)
	}
	if evs := collectSSEEvents(t, ts, tok, drainOp.ID); evs[len(evs)-1].Type != "done" {
		t.Fatalf("DrainNode failed: %+v", evs)
	}
	ov2, _ := svc.NodesOverview(t.Context())

	var (
		wg        sync.WaitGroup
		beginErr  error
		cancelErr error
		beginRes  server.BeginNodeUninstallResponse
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		beginRes, beginErr = svc.BeginNodeUninstall(t.Context(), "node3", server.BeginNodeUninstallRequest{
			ExpectedClusterRevision: ov2.ClusterRevision,
			ExpectedTarget:          "root@10.0.0.3:22",
			ExpectedHostKey:         "ssh-ed25519 CCCC",
			ExpectedPrivateAddress:  "10.0.0.3",
		})
	}()
	go func() {
		defer wg.Done()
		_, cancelErr = svc.CancelNodeRemove(t.Context(), "node3", server.CancelNodeRemoveRequest{
			ExpectedClusterRevision: ov2.ClusterRevision,
		})
	}()
	wg.Wait()

	if (beginErr == nil) == (cancelErr == nil) {
		t.Fatalf("expected exactly one of BeginNodeUninstall/CancelNodeRemove to win: beginErr=%v cancelErr=%v", beginErr, cancelErr)
	}
	got, err := st.GetNode(t.Context(), "node3")
	if err != nil {
		t.Fatal(err)
	}
	if beginErr == nil && (got.Status != store.NodeStatusUninstalling || got.UninstallToken != beginRes.ReservationID) {
		t.Fatalf("BeginNodeUninstall won but node state = %+v", got)
	}
	if cancelErr == nil && got.Status != store.NodeStatusActive {
		t.Fatalf("CancelNodeRemove won but node state = %+v", got)
	}
}

func TestUsedJoinTokenCompletionAndFailNodeJoinRefusal(t *testing.T) {
	t.Parallel()
	_, svc, orch, st, _ := newNodeTestEnv(t)

	created, err := svc.CreateJoinToken(t.Context(), server.CreateJoinTokenRequest{
		Name: "node2", PrivateAddress: "10.0.0.2",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PrepareNodeJoin(t.Context(), created.ID, created.Bundle.JoinSecret, server.PrepareNodeJoinRequest{
		PrivateAddress: "10.0.0.2", Interface: "eth0", Architecture: "amd64", MemoryMiB: 2048,
	}); err != nil {
		t.Fatal(err)
	}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name: "node2", PrivateAddress: netip.MustParseAddr("10.0.0.2"), Architecture: "amd64", MemoryMiB: 2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	rec1, err := svc.CompleteNodeJoin(t.Context(), created.ID, created.Bundle.JoinSecret)
	if err != nil || rec1.Name != "node2" {
		t.Fatalf("first CompleteNodeJoin = (%+v, %v)", rec1, err)
	}
	rec2, err := svc.CompleteNodeJoin(t.Context(), created.ID, created.Bundle.JoinSecret)
	if err != nil || rec2.Name != "node2" || rec2.PrivateAddress != "10.0.0.2" {
		t.Fatalf("retry CompleteNodeJoin on used token = (%+v, %v)", rec2, err)
	}
	if err := svc.FailNodeJoin(t.Context(), created.ID, created.Bundle.JoinSecret, "client lost connection"); !errors.Is(err, server.ErrJoinTokenUsed) {
		t.Fatalf("FailNodeJoin on used token = %v, want ErrJoinTokenUsed", err)
	}
	if _, err := st.GetNode(t.Context(), "node2"); err != nil {
		t.Fatalf("joined worker node2 missing after FailNodeJoin on used token: %v", err)
	}
}

func TestReconcileJoinTokensRechecksStalePendingSnapshotBeforeExpiring(t *testing.T) {
	t.Parallel()
	baseOrch := &orchestratortest.Fake{}
	baseOrch.SetServerTLSCA("-----BEGIN CERTIFICATE-----\nPRIVATE-CLUSTER-CA\n-----END CERTIFICATE-----\n")
	if err := baseOrch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name: "node1", ControlPlane: true, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Architecture: "amd64", MemoryMiB: 2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	rawStore, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "stale-expire.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawStore.Close() })
	raceStore := &stalePrepRaceStore{
		Store:      rawStore,
		listPaused: make(chan struct{}),
		listResume: make(chan struct{}),
	}
	svc := server.NewServiceWithOptions(baseOrch, raceStore, "boot-stale-exp")
	t.Cleanup(func() { svc.Shutdown(context.Background()) })

	created, err := svc.CreateJoinToken(t.Context(), server.CreateJoinTokenRequest{
		Name: "node2", PrivateAddress: "10.0.0.2",
	})
	if err != nil {
		t.Fatal(err)
	}
	tokRec, err := rawStore.GetJoinToken(t.Context(), created.ID)
	if err != nil {
		t.Fatal(err)
	}
	tokRec.ExpiresAt = time.Now().UTC().Add(-time.Second)
	if err := rawStore.UpdateJoinToken(t.Context(), tokRec); err != nil {
		t.Fatal(err)
	}

	raceStore.mu.Lock()
	raceStore.pauseNextList = true
	raceStore.mu.Unlock()

	reconcileDone := make(chan error, 1)
	go func() {
		reconcileDone <- svc.ReconcileJoinTokens(t.Context())
	}()

	<-raceStore.listPaused
	tokRec.Status = store.JoinTokenPrepared
	tokRec.Interface = "eth0"
	tokRec.Architecture = "amd64"
	tokRec.MemoryMiB = 2048
	if err := rawStore.UpdateJoinToken(t.Context(), tokRec); err != nil {
		t.Fatal(err)
	}
	if err := baseOrch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name: "node2", PrivateAddress: netip.MustParseAddr("10.0.0.2"), Architecture: "amd64", MemoryMiB: 2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	close(raceStore.listResume)

	if err := <-reconcileDone; err != nil {
		t.Fatalf("ReconcileJoinTokens: %v", err)
	}
	gotTok, err := rawStore.GetJoinToken(t.Context(), created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotTok.Status != store.JoinTokenUsed {
		t.Fatalf("ReconcileJoinTokens on expired prepared/ready worker = %+v, want JoinTokenUsed", gotTok)
	}
	if _, err := rawStore.GetNode(t.Context(), "node2"); err != nil {
		t.Fatalf("finalized worker node2 missing in store: %v", err)
	}

	failedTok, err := svc.CreateJoinToken(t.Context(), server.CreateJoinTokenRequest{
		Name: "node4", PrivateAddress: "10.0.0.4",
	})
	if err != nil {
		t.Fatal(err)
	}
	fRec, err := rawStore.GetJoinToken(t.Context(), failedTok.ID)
	if err != nil {
		t.Fatal(err)
	}
	fRec.Error = "agent install failed"
	fRec.ExpiresAt = time.Now().UTC().Add(-time.Second)
	if err := rawStore.UpdateJoinToken(t.Context(), fRec); err != nil {
		t.Fatal(err)
	}
	if err := svc.ReconcileJoinTokens(t.Context()); err != nil {
		t.Fatalf("ReconcileJoinTokens(deferred fail): %v", err)
	}
	gotFailed, err := rawStore.GetJoinToken(t.Context(), failedTok.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotFailed.Status != store.JoinTokenFailed || gotFailed.Error != "agent install failed" {
		t.Fatalf("deferred failed join token = (%q, %q), want (failed, agent install failed)", gotFailed.Status, gotFailed.Error)
	}
}

func TestDrainNodeDoesNotOverwriteConcurrentSyncNodeSSH(t *testing.T) {
	t.Parallel()
	ts, svc, orch, st, tok := newNodeTestEnv(t)

	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name: "node2", PrivateAddress: netip.MustParseAddr("10.0.0.2"), Architecture: "amd64", MemoryMiB: 2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	const oldKey = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl"
	const newKey = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIG1Y9m3r8pM7qV5k2bR9xW4cT6nL1zH0jF3dS8aK2eP9"
	now := time.Now().UTC()
	if err := st.UpsertNode(t.Context(), store.NodeRecord{
		Name: "node2", Target: "root@old-target:22", HostKey: oldKey, PrivateAddress: "10.0.0.2",
		Architecture: "amd64", MemoryMiB: 2048, Status: store.NodeStatusActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	if err := svc.SyncNodeSSH(t.Context(), "node2", server.SyncNodeSSHRequest{
		Target: "root@new-target:22", HostKey: newKey,
	}); err != nil {
		t.Fatalf("SyncNodeSSH: %v", err)
	}
	ov, _ := svc.NodesOverview(t.Context())
	op, _, err := svc.DrainNode(t.Context(), "node2", server.DrainNodeRequest{
		ExpectedClusterRevision: ov.ClusterRevision,
	})
	if err != nil {
		t.Fatalf("DrainNode: %v", err)
	}
	evs := collectSSEEvents(t, ts, tok, op.ID)
	if evs[len(evs)-1].Type != "done" {
		t.Fatalf("DrainNode failed: %+v", evs)
	}
	got, err := st.GetNode(t.Context(), "node2")
	if err != nil {
		t.Fatal(err)
	}
	if got.Target != "root@new-target:22" || got.HostKey != newKey || got.Status != store.NodeStatusPendingUninstall {
		t.Fatalf("node2 after SyncNodeSSH + DrainNode = %+v, want preserved new SSH target/key and pending-uninstall", got)
	}
}
