package server

import (
	"context"
	"errors"
	"net/netip"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/operations"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func TestSanitizeDomainProbeErrorPartitions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		in   string
		want string
	}{
		{name: "empty", in: "", want: ""},
		{name: "control only", in: "\x00\x07\x1b[31m\x1b[0m\u009b31m\x7f", want: ""},
		{name: "ansi and c1 csi", in: "\x1b[31mred\x1b[0m \u009b31mcsi a\vb\fc\td\ne\rf", want: "red csi a b c d e f"},
		{name: "utf8 512 byte boundary", in: strings.Repeat("é", 300), want: strings.Repeat("é", 256)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := sanitizeDomainProbeError(tc.in)
			if got != tc.want {
				t.Errorf("sanitizeDomainProbeError(%q) = %q, want %q", tc.in, got, tc.want)
			}
			if len(got) > maxDomainProbeErrBytes {
				t.Errorf("len(%q) = %d, exceeds %d", got, len(got), maxDomainProbeErrBytes)
			}
			if !utf8.ValidString(got) {
				t.Errorf("result is not valid UTF-8: %q", got)
			}
		})
	}
}

func FuzzSanitizeDomainProbeError(f *testing.F) {
	f.Add("")
	f.Add("\x1b[31mred\x1b[0m \u009b31mcsi\x7f\x00")
	f.Add(strings.Repeat("🚀", 200))
	f.Fuzz(func(t *testing.T, raw string) {
		got := sanitizeDomainProbeError(raw)
		if len(got) > maxDomainProbeErrBytes {
			t.Fatalf("len = %d > %d", len(got), maxDomainProbeErrBytes)
		}
		if !utf8.ValidString(got) {
			t.Fatalf("invalid UTF-8: %q", got)
		}
		for _, r := range got {
			if r < 0x20 || (r >= 0x7f && r <= 0x9f) {
				t.Fatalf("leaked control rune U+%04X in %q", r, got)
			}
		}
	})
}

type lockLossStore struct {
	*sqlite.Store
	mu             sync.Mutex
	failRenew      bool
	failPutCluster bool
}

func (s *lockLossStore) RenewOperationLock(ctx context.Context, opID, bootID string, now time.Time, ttl time.Duration) (store.OperationLock, error) {
	s.mu.Lock()
	fail := s.failRenew
	s.mu.Unlock()
	if fail {
		return store.OperationLock{}, store.ErrLockNotOwned
	}
	return s.Store.RenewOperationLock(ctx, opID, bootID, now, ttl)
}

func (s *lockLossStore) PutClusterState(ctx context.Context, rec store.ClusterRecord, expectedRev int64) (store.ClusterRecord, error) {
	s.mu.Lock()
	fail := s.failPutCluster
	s.mu.Unlock()
	if fail {
		return store.ClusterRecord{}, errors.New("injected sqlite write error")
	}
	return s.Store.PutClusterState(ctx, rec, expectedRev)
}

type consoleCallTracker struct {
	Cluster
	mu           sync.Mutex
	consoleCalls []string
	onConsole    func(context.Context, string) error
}

func (c *consoleCallTracker) ServeConsoleAt(ctx context.Context, host string) error {
	c.mu.Lock()
	c.consoleCalls = append(c.consoleCalls, host)
	fn := c.onConsole
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, host)
	}
	return c.Cluster.ServeConsoleAt(ctx, host)
}

func newInternalFakeOrch(t *testing.T) *orchestratortest.Fake {
	t.Helper()
	orch := &orchestratortest.Fake{
		Supported: &orchestrator.Capabilities{
			MetricsServer:    true,
			StorageProviders: []model.StorageProviderSpec{{Name: "local", BuiltIn: true}},
		},
	}
	if err := orch.AddNode(t.Context(), orchestratortest.Host{}, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
		PublicAddress:  netip.MustParseAddr("192.0.2.10"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	return orch
}

func TestDomainWaitLockLossSkipsRollbackAndCheckpointFailureRollsBack(t *testing.T) {
	baseStore, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = baseStore.Close() })
	wrapStore := &lockLossStore{Store: baseStore}

	baseOrch := newInternalFakeOrch(t)
	tracker := &consoleCallTracker{Cluster: baseOrch}

	svc := NewServiceWithOptions(tracker, wrapStore, "boot-lockloss", WithDomainProbeTimeout(5*time.Second))
	svc.ops = operations.New(wrapStore, "boot-lockloss",
		operations.WithLeaseTTL(120*time.Millisecond),
		operations.WithHeartbeatInterval(25*time.Millisecond),
	)
	t.Cleanup(func() { svc.Shutdown(context.Background()) })

	defs := defaults.Load()
	spec := ClusterDesiredSpec{
		Ref:    "prod",
		Engine: store.EngineSpec{Type: defs.Engine.Type, Version: defs.Engine.Version},
		Domain: "lockloss.example.com",
	}

	op, _, err := svc.ApplyCluster(t.Context(), ClusterApplyRequest{
		Spec:               spec,
		Source:             model.AppSourceCLI,
		WaitForDomainProbe: true,
	})
	if err != nil {
		t.Fatalf("ApplyCluster: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cur, gerr := svc.GetOperation(t.Context(), op.ID)
		if gerr == nil {
			for _, st := range cur.Stages {
				if st.Name == "domain_wait" && st.Status == "running" {
					goto waiting
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("did not reach domain_wait")
waiting:
	wrapStore.mu.Lock()
	wrapStore.failRenew = true
	wrapStore.mu.Unlock()

	for time.Now().Before(deadline) {
		cur, gerr := svc.GetOperation(t.Context(), op.ID)
		if gerr == nil && cur.Status != store.OpRunning {
			if cur.Status != store.OpFailed {
				t.Fatalf("lock-lost op status = %s, want failed", cur.Status)
			}
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	tracker.mu.Lock()
	calls := append([]string(nil), tracker.consoleCalls...)
	tracker.mu.Unlock()
	if len(calls) != 1 || calls[0] != "console.lockloss.example.com" {
		t.Fatalf("ServeConsoleAt calls on lock loss = %v, want single forward call with zero rollback mutation", calls)
	}

	wrapStore.mu.Lock()
	wrapStore.failRenew = false
	wrapStore.failPutCluster = true
	wrapStore.mu.Unlock()
	_ = baseOrch.ServeConsoleAt(t.Context(), "")

	op2, _, err := svc.ApplyCluster(t.Context(), ClusterApplyRequest{
		Spec:   spec,
		Source: model.AppSourceCLI,
	})
	if err != nil {
		t.Fatalf("ApplyCluster(checkpoint failure): %v", err)
	}
	deadline2 := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline2) {
		cur, gerr := svc.GetOperation(t.Context(), op2.ID)
		if gerr == nil && cur.Status != store.OpRunning {
			if cur.Status != store.OpFailed {
				t.Fatalf("checkpoint-failure op status = %s, want failed", cur.Status)
			}
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if baseOrch.ConsoleHost() != "" {
		t.Fatalf("console host after checkpointState failure = %q, want empty", baseOrch.ConsoleHost())
	}
}

func TestShutdownDuringDomainWaitPreservesRollbackError(t *testing.T) {
	baseStore, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = baseStore.Close() })

	baseOrch := newInternalFakeOrch(t)
	tracker := &consoleCallTracker{Cluster: baseOrch}
	tracker.onConsole = func(ctx context.Context, host string) error {
		if host == "" {
			return errors.New("orchestrator API unreachable during rollback")
		}
		return baseOrch.ServeConsoleAt(ctx, host)
	}

	svc := NewServiceWithOptions(tracker, baseStore, "boot-shutdown", WithDomainProbeTimeout(5*time.Second))
	defs := defaults.Load()
	op, _, err := svc.ApplyCluster(t.Context(), ClusterApplyRequest{
		Spec: ClusterDesiredSpec{
			Ref:    "prod",
			Engine: store.EngineSpec{Type: defs.Engine.Type, Version: defs.Engine.Version},
			Domain: "shut.example.com",
		},
		Source:             model.AppSourceCLI,
		WaitForDomainProbe: true,
	})
	if err != nil {
		t.Fatalf("ApplyCluster: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cur, gerr := svc.GetOperation(t.Context(), op.ID)
		if gerr == nil {
			for _, st := range cur.Stages {
				if st.Name == "domain_wait" && st.Status == "running" {
					goto ready
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("did not reach domain_wait")
ready:
	svc.Shutdown(context.Background())
	finalOp, err := baseStore.GetOperation(t.Context(), op.ID)
	if err != nil {
		t.Fatalf("GetOperation: %v", err)
	}
	if !strings.Contains(finalOp.Error, "orchestrator API unreachable during rollback") {
		t.Fatalf("shutdown finalOp.Error = %q, want rollback failure preserved", finalOp.Error)
	}
	sawRBFailed := false
	for _, st := range finalOp.Stages {
		if st.Name == "domain_rollback" && st.Status == "failed" {
			sawRBFailed = true
		}
	}
	if !sawRBFailed {
		t.Fatalf("shutdown finalOp.Stages missing domain_rollback=failed: %+v", finalOp.Stages)
	}
}
