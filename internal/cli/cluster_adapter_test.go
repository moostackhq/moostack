package cli

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"io"
	"io/fs"
	mathrand "math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/sshclient"
	"github.com/moostackhq/moostack/internal/terminal"
	"github.com/moostackhq/moostack/internal/tui"
)

func TestTUIEventAdapterTTYAndStateMachine(t *testing.T) {
	t.Parallel()

	t.Run("StepUninstallNode with EventOrchProgress and step switches do not panic on TTY", func(t *testing.T) {
		var buf bytes.Buffer
		r := tui.New(&buf, tui.Options{Terminal: true})
		defer r.Close()
		tell := tuiEventAdapter(r)

		tell(cluster.Event{Kind: cluster.EventStepStart, Step: cluster.StepUninstallNode, Label: "Uninstalling"})
		tell(cluster.Event{Kind: cluster.EventOrchProgress, Step: cluster.StepUninstallNode, OrchStep: orchestrator.Uninstalling, Item: "k3s", State: "stopping"})
		tell(cluster.Event{Kind: cluster.EventStepDone, Step: cluster.StepUninstallNode})
		if got := buf.String(); strings.Count(got, "Uninstalling") > 2 || strings.Contains(got, "✗") {
			t.Errorf("StepUninstallNode TTY output unexpected: %q", got)
		}

		var piped bytes.Buffer
		rp := tui.New(&piped, tui.Options{Terminal: false})
		tellP := tuiEventAdapter(rp)
		tellP(cluster.Event{Kind: cluster.EventStepStart, Step: cluster.StepUninstallNode, Label: "Uninstalling"})
		tellP(cluster.Event{Kind: cluster.EventOrchProgress, Step: cluster.StepUninstallNode, OrchStep: orchestrator.Uninstalling, Item: "k3s", State: "stopping"})
		tellP(cluster.Event{Kind: cluster.EventStepDone, Step: cluster.StepUninstallNode})
		rp.Close()
		if got := piped.String(); strings.Count(got, "Uninstalling") != 1 || !strings.Contains(got, "k3s") || !strings.Contains(got, "stopping") {
			t.Errorf("StepUninstallNode piped output did not route progress onto direct step: %q", got)
		}

		tell(cluster.Event{Kind: cluster.EventOrchProgress, Step: cluster.StepReconcileStorage, OrchStep: orchestrator.Applying, Item: "csi"})
		tell(cluster.Event{Kind: cluster.EventOrchProgress, Step: cluster.StepReconcileFeatures, OrchStep: orchestrator.Applying, Item: "metrics"})
		tell(cluster.Event{Kind: cluster.EventStepStart, Step: cluster.StepConnect, Label: "Connecting to prod"})
		tell(cluster.Event{Kind: cluster.EventOrchProgress, Step: cluster.StepReconcileACME, OrchStep: orchestrator.Applying, Item: "issuer"})
		tell(cluster.Event{Kind: cluster.EventStepFail, Step: cluster.StepReconcileACME, Err: errors.New("boom")})
	})

	t.Run("Randomized event sequences on TTY and piped under race", func(t *testing.T) {
		for _, tty := range []bool{false, true} {
			var buf bytes.Buffer
			r := tui.New(&buf, tui.Options{Terminal: tty})
			tell := tuiEventAdapter(r)
			steps := []cluster.StepKind{
				cluster.StepConnect,
				cluster.StepInstallEngine,
				cluster.StepWaitNodeReady,
				cluster.StepUninstallNode,
				cluster.StepReconcileStorage,
				cluster.StepReconcileFeatures,
			}
			var wg sync.WaitGroup
			for g := range 2 {
				wg.Add(1)
				go func(seed uint64) {
					defer wg.Done()
					rng := mathrand.New(mathrand.NewPCG(7, seed))
					for range 40 {
						st := steps[rng.IntN(len(steps))]
						switch rng.IntN(6) {
						case 0:
							tell(cluster.Event{Kind: cluster.EventStepStart, Step: st, Label: "step", EngineType: "k3s"})
						case 1:
							tell(cluster.Event{Kind: cluster.EventStepState, Step: st, State: "working"})
						case 2:
							tell(cluster.Event{Kind: cluster.EventStepProgress, Step: st, Complete: 5, Total: 10})
						case 3:
							tell(cluster.Event{Kind: cluster.EventOrchProgress, Step: st, OrchStep: orchestrator.Applying, Item: "x", State: "y"})
						case 4:
							tell(cluster.Event{Kind: cluster.EventStepDone, Step: st})
						case 5:
							tell(cluster.Event{Kind: cluster.EventStepFail, Step: st, Err: errors.New("err")})
						}
					}
				}(uint64(13 + g))
			}
			wg.Wait()
			tell(cluster.Event{Kind: cluster.EventStepDone, Step: cluster.StepConnect})
			r.Close()
		}
	})
}

type stubForeignHost struct{}

func (stubForeignHost) Run(context.Context, string, io.Reader) (string, error)    { return "", nil }
func (stubForeignHost) RunStoppable(context.Context, string) (string, error)      { return "", nil }
func (stubForeignHost) Upload(context.Context, string, io.Reader, fs.FileMode) error { return nil }
func (stubForeignHost) DialTCP(context.Context, string) (net.Conn, error)         { return nil, errors.New("no") }
func (stubForeignHost) Close() error                                              { return nil }

func TestCLIClusterAdaptersContractAndFormatting(t *testing.T) {
	t.Parallel()

	t.Run("cliOperationStore ClearGeneration and cliClusterTx Commit contract", func(t *testing.T) {
		dir := t.TempDir()
		repo, err := gitrepo.Init(t.Context(), dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("ref: prod\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := repo.Commit(t.Context(), "init"); err != nil {
			t.Fatal(err)
		}

		var stderr bytes.Buffer
		env := Env{Stderr: &stderr}
		cleared := &sync.Map{}
		ops := cliOperationStore{env: env, clearedGen: cleared}
		reg := cliClusterRegistry{base: cluster.DefaultRegistry(), clearedGen: cleared}

		r1 := &stubRemote{}
		if err := ops.ClearGeneration(t.Context(), cliClusterHost{r: r1}); err != nil {
			t.Fatalf("ClearGeneration standalone: %v", err)
		}
		if len(r1.asked) != 1 || !strings.Contains(r1.asked[0], AppliedCommitFile) {
			t.Errorf("ClearGeneration standalone commands = %v, want rm -f %s", r1.asked, AppliedCommitFile)
		}

		r2 := &stubRemote{}
		if err := reg.Uninstall(t.Context(), cliClusterHost{r: r2}); err != nil {
			t.Fatalf("Uninstall: %v", err)
		}
		if err := ops.ClearGeneration(t.Context(), cliClusterHost{r: r2}); err != nil {
			t.Fatalf("ClearGeneration after Uninstall: %v", err)
		}
		if len(r2.asked) != 1 {
			t.Errorf("Uninstall+ClearGeneration ran %d commands, want 1", len(r2.asked))
		}
		r3 := &stubRemote{err: errors.New("uninstall failed")}
		if err := reg.Uninstall(t.Context(), cliClusterHost{r: r3}); err == nil {
			t.Fatal("failing Uninstall succeeded, want error")
		}
		if err := ops.ClearGeneration(t.Context(), cliClusterHost{r: r3}); err != nil {
			t.Fatalf("ClearGeneration after failing Uninstall: %v", err)
		}
		if len(r3.asked) != 1 {
			t.Errorf("failing Uninstall+ClearGeneration ran %d commands, want 1", len(r3.asked))
		}
		if err := ops.ClearGeneration(t.Context(), stubForeignHost{}); err == nil {
			t.Error("ClearGeneration(foreign host) succeeded, want error")
		}

		if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("ref: prod\ndomain: a.example.com\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		tx, err := ops.Begin(t.Context(), dir, cluster.LockTarget{})
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		defer tx.Release()
		if _, err := tx.Commit(t.Context(), "bad host", stubForeignHost{}, []string{"cluster.yaml"}); err == nil {
			t.Error("Commit(foreign recordOn host) succeeded, want error")
		}
		res, err := tx.Commit(t.Context(), "update domain", nil, []string{"cluster.yaml"})
		if err != nil {
			t.Fatalf("Commit: %v", err)
		}
		if res.CommitID == "" {
			t.Error("CommitResult.CommitID is empty, want commit hash")
		}
	})

	t.Run("formatApplyError and formatClusterDrift cover shortcuts and all drift kinds", func(t *testing.T) {
		shortcutErr := formatApplyError(cluster.Outcome{
			Ref:          "prod",
			Operation:    cluster.OpStorageSet,
			Checkpointed: true,
			Failed:       &cluster.StageRecord{Stage: cluster.StagePersistConfig},
		}, errors.New("disk full"))
		if !strings.Contains(shortcutErr.Error(), clusterdir.StateFileName) || !strings.Contains(shortcutErr.Error(), "cluster apply") {
			t.Errorf("formatApplyError(shortcut checkpoint) = %v, want checkpoint recovery hint", shortcutErr)
		}
		commitErr := formatApplyError(cluster.Outcome{
			Ref:          "prod",
			Operation:    cluster.OpApply,
			Checkpointed: true,
			Failed:       &cluster.StageRecord{Stage: cluster.StageCommit},
		}, errors.New("commit failed"))
		if strings.Contains(commitErr.Error(), "Completed changes were saved") {
			t.Errorf("formatApplyError(StageCommit) unexpectedly appended checkpoint notice: %v", commitErr)
		}

		lines := formatClusterDrift("prod", cluster.Drift{Items: []cluster.DriftItem{
			{Kind: cluster.DriftGenerationReadFailed, Err: nil},
			{Kind: cluster.DriftFeatureVersionMismatch, Subject: "metrics_server", Live: "v0.6.0", Desired: "v0.9.0"},
		}})
		if len(lines) != 2 || !strings.Contains(lines[1], "metrics_server") || !strings.Contains(lines[1], "v0.6.0") {
			t.Errorf("formatClusterDrift = %v", lines)
		}

		pub1, _, _ := ed25519.GenerateKey(rand.Reader)
		pub2, _, _ := ed25519.GenerateKey(rand.Reader)
		k1, _ := ssh.NewPublicKey(pub1)
		k2, _ := ssh.NewPublicKey(pub2)
		wrapped := hostKeyMismatchWrap{err: &sshclient.HostKeyMismatchError{
			Target: "root@h1",
			Got:    k2,
			Pinned: []ssh.PublicKey{k1},
		}}
		if !errors.Is(wrapped, cluster.ErrHostKeyMismatch) {
			t.Error("hostKeyMismatchWrap does not match ErrHostKeyMismatch")
		}
		if strings.Count(strings.ToLower(wrapped.Error()), "host key mismatch") > 1 {
			t.Errorf("hostKeyMismatchWrap duplicated prefix: %q", wrapped.Error())
		}
	})
}

func TestStorageSetLossWarningOnPostCreateFailureAndNoTTYOnStdin(t *testing.T) {
	t.Parallel()
	c, home := prodWithANode(t)
	key := sshKey(t, home)

	var termCalls atomic.Int32
	var stdout, stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stdout)
	env.Stdin = strings.NewReader("hetzner-token-stdin\n")
	env.Stderr = &stderr
	env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
		termCalls.Add(1)
		return nil, nil
	}

	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y"}); err != nil {
		t.Fatalf("storage set --token-stdin -y: %v\nstderr:\n%s", err, stderr.String())
	}
	if termCalls.Load() > 1 {
		t.Errorf("env.Terminal called %d times on --token-stdin -y, want <= 1", termCalls.Load())
	}

	c2, home2 := prodWithANode(t)
	key2 := sshKey(t, home2)
	var out2, err2 bytes.Buffer
	env2 := fakeEnvFor(c2, home2, &out2)
	env2.Stdin = strings.NewReader("hetzner-token-2\n")
	env2.Stderr = &err2
	env2.Terminal = func(func(int)) (terminal.Terminal, io.Closer) { return nil, nil }

	clusterDir := filepath.Join(home2, "clusters", "default", "prod")
	objectsDir := filepath.Join(clusterDir, ".git", "objects")
	if err := os.Chmod(objectsDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(objectsDir, 0o755) })

	err := New(env2).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key2, "cluster", "storage", "set", "hetzner", "--token-stdin", "-y"})
	if err == nil {
		t.Fatal("expected failure committing after secret store creation, got nil")
	}
	if !strings.Contains(err2.String(), secretstore.LossWarning) {
		t.Errorf("stderr missing secretstore.LossWarning after post-create failure:\n%s", err2.String())
	}
}
