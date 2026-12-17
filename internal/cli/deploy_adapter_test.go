package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	mathrand "math/rand/v2"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/buildx"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/sshclient"
	"github.com/moostackhq/moostack/internal/terminal"
	"github.com/moostackhq/moostack/internal/tui"
)

func TestDeployEventAdapterTTYAndPipedStateMachine(t *testing.T) {
	t.Parallel()

	t.Run("StepRemove routes orchestrator items directly onto started step", func(t *testing.T) {
		var piped bytes.Buffer
		r := tui.New(&piped, tui.Options{Terminal: false})
		tell := deployEventAdapter(r)

		tell(deploy.Event{Kind: deploy.EventStepStart, Step: deploy.StepRemove, Label: "Removing web from prod", Subject: "web"})
		tell(deploy.Event{Kind: deploy.EventOrchProgress, Step: deploy.StepRemove, OrchStep: orchestrator.Removing, Item: "web", State: "1 replica stopping"})
		tell(deploy.Event{Kind: deploy.EventOrchProgress, Step: deploy.StepRemove, OrchStep: orchestrator.Removing, Item: "web", State: "removed", Outcome: orchestrator.Done})
		tell(deploy.Event{Kind: deploy.EventStepDone, Step: deploy.StepRemove, Subject: "web"})
		r.Close()

		want := "Removing web from prod...\n  web: 1 replica stopping\n  web: removed\n"
		if piped.String() != want {
			t.Errorf("StepRemove piped output =\n%q\nwant\n%q", piped.String(), want)
		}
	})

	t.Run("StepBuild output is discarded on EventStepInterrupt and kept on EventStepFail with TTY window", func(t *testing.T) {
		size := func() (int, int) { return 80, 24 }
		var intBuf bytes.Buffer
		rInt := tui.New(&intBuf, tui.Options{Terminal: true, Size: size, Window: 5})
		tellInt := deployEventAdapter(rInt)
		tellInt(deploy.Event{Kind: deploy.EventStepStart, Step: deploy.StepBuild, Label: "Building web for linux/amd64"})
		tellInt(deploy.Event{Kind: deploy.EventStepOutput, Step: deploy.StepBuild, Output: []byte("SECRET_BUILD_LINE\n")})
		tellInt(deploy.Event{Kind: deploy.EventStepInterrupt, Step: deploy.StepBuild})
		rInt.Close()
		if strings.Contains(intBuf.String(), "SECRET_BUILD_LINE") {
			t.Errorf("EventStepInterrupt kept build output on TTY: %q", intBuf.String())
		}

		var failBuf bytes.Buffer
		rFail := tui.New(&failBuf, tui.Options{Terminal: true, Size: size, Window: 5})
		tellFail := deployEventAdapter(rFail)
		tellFail(deploy.Event{Kind: deploy.EventStepStart, Step: deploy.StepBuild, Label: "Building web for linux/amd64"})
		tellFail(deploy.Event{Kind: deploy.EventStepOutput, Step: deploy.StepBuild, Output: []byte("FAIL_BUILD_LINE\n")})
		tellFail(deploy.Event{Kind: deploy.EventStepFail, Step: deploy.StepBuild, Err: errors.New("build failed")})
		rFail.Close()
		if !strings.Contains(failBuf.String(), "FAIL_BUILD_LINE") {
			t.Errorf("EventStepFail dropped build output on TTY: %q", failBuf.String())
		}
	})

	t.Run("Active telling step closes cleanly when another EventStepStart arrives on TTY", func(t *testing.T) {
		var ttyBuf bytes.Buffer
		r := tui.New(&ttyBuf, tui.Options{Terminal: true, Size: func() (int, int) { return 80, 24 }, Window: 5})
		tell := deployEventAdapter(r)
		tell(deploy.Event{Kind: deploy.EventOrchProgress, Step: deploy.StepDeploy, Subject: "shop", OrchStep: orchestrator.Applying})
		tell(deploy.Event{Kind: deploy.EventOrchProgress, Step: deploy.StepDeploy, Subject: "shop", OrchStep: orchestrator.Applying, Item: "web", State: "starting"})
		tell(deploy.Event{Kind: deploy.EventStepStart, Step: deploy.StepPush, Label: "Pushing shop"})
		tell(deploy.Event{Kind: deploy.EventStepDone, Step: deploy.StepPush})
		r.Close()
		if !strings.Contains(ttyBuf.String(), "Applying shop") || !strings.Contains(ttyBuf.String(), "Pushing shop") {
			t.Errorf("TTY output missing expected steps: %q", ttyBuf.String())
		}
	})

	t.Run("Randomized concurrent event sequences including telling opens and interrupts under race", func(t *testing.T) {
		for _, tty := range []bool{false, true} {
			var buf bytes.Buffer
			r := tui.New(&buf, tui.Options{Terminal: tty, Size: func() (int, int) { return 80, 24 }, Window: 5})
			tell := deployEventAdapter(r)
			steps := []deploy.StepKind{
				deploy.StepConnect,
				deploy.StepCheck,
				deploy.StepBuild,
				deploy.StepPush,
				deploy.StepDeploy,
				deploy.StepCertificates,
				deploy.StepRemove,
			}
			var wg sync.WaitGroup
			for g := range 2 {
				wg.Add(1)
				go func(seed uint64) {
					defer wg.Done()
					rng := mathrand.New(mathrand.NewPCG(11, seed))
					for range 50 {
						st := steps[rng.IntN(len(steps))]
						switch rng.IntN(11) {
						case 0:
							tell(deploy.Event{Kind: deploy.EventSay, Message: "Deploying app"})
						case 1:
							tell(deploy.Event{Kind: deploy.EventWarn, Message: "warning"})
						case 2:
							tell(deploy.Event{Kind: deploy.EventStepStart, Step: st, Label: "Working", Subject: "shop"})
						case 3:
							tell(deploy.Event{Kind: deploy.EventStepState, Step: st, State: "waiting"})
						case 4:
							tell(deploy.Event{Kind: deploy.EventStepProgress, Step: st, Complete: 4, Total: 10})
						case 5:
							tell(deploy.Event{Kind: deploy.EventStepOutput, Step: st, Output: []byte("line\n")})
						case 6:
							tell(deploy.Event{Kind: deploy.EventOrchProgress, Step: st, Subject: "shop", OrchStep: orchestrator.Applying})
						case 7:
							tell(deploy.Event{Kind: deploy.EventOrchProgress, Step: st, Subject: "shop", OrchStep: orchestrator.Applying, Item: "web", State: "starting"})
						case 8:
							tell(deploy.Event{Kind: deploy.EventStepDone, Step: st, Subject: "shop"})
						case 9:
							tell(deploy.Event{Kind: deploy.EventStepFail, Step: st, Subject: "shop", Err: errors.New("boom")})
						case 10:
							tell(deploy.Event{Kind: deploy.EventStepInterrupt, Step: st, Subject: "shop", Err: errors.New("interrupted")})
						}
					}
				}(uint64(g + 1))
			}
			wg.Wait()
			r.Close()
		}
	})
}

func TestFormatDeployErrorAndPrintResult(t *testing.T) {
	t.Parallel()

	noStore := formatDeployError(&deploy.NoSecretStoreError{
		AppRef:        model.AppRef{Project: "acme", Environment: "main", Name: "shop"},
		ClusterRef:    "prod",
		LocalFileName: "secrets.main.enc.yaml",
		ClusterTarget: "cluster:acme/main/shop",
	}, "/app", "deploy", "")
	if !errors.Is(noStore, secretstore.ErrNoStore) || !errors.Is(noStore, deploy.ErrNoSecretStore) {
		t.Errorf("NoSecretStoreError did not unwrap both ErrNoStore and ErrNoSecretStore: %v", noStore)
	}
	if !strings.HasPrefix(noStore.Error(), "there is no secret store ") {
		t.Errorf("NoSecretStoreError wording = %q, want 'there is no secret store '", noStore.Error())
	}

	dirtyOverride := formatDeployError(&deploy.NoSecretStoreError{
		ClusterRef: "prod",
		Override:   &deploy.SecretStoreTarget{Kind: deploy.SecretStoreLocal, Raw: "bad\x1b[31m\nfake.enc.yaml"},
	}, "/app", "deploy", "")
	if strings.ContainsAny(dirtyOverride.Error(), "\x1b\n\r") {
		t.Errorf("dirty override NoSecretStoreError leaked raw control bytes: %q", dirtyOverride.Error())
	}

	missingLocal := formatDeployError(&deploy.MissingSecretError{
		Store: deploy.SecretStoreInfo{
			PlanLabel: "secrets.main.enc.yaml",
			CmdTarget: "secrets.main.enc.yaml",
			InCluster: false,
		},
		Ref: appfile.SecretRef{Name: "API_KEY", StoreKey: "API_KEY"},
	}, "/app", "deploy", "")
	if want := "secret store secrets.main.enc.yaml has no secret API_KEY; add it with mooctl secret set secrets.main.enc.yaml API_KEY (or mooctl secret edit secrets.main.enc.yaml)"; missingLocal.Error() != want {
		t.Errorf("missingLocal = %q, want %q", missingLocal.Error(), want)
	}

	missingCluster := formatDeployError(&deploy.MissingSecretError{
		Store: deploy.SecretStoreInfo{
			PlanLabel:  "cluster prod (secrets/acme/main/shop.enc.yaml)",
			CmdTarget:  "cluster:acme/main/shop",
			ClusterRef: "prod\x1b[31m\n",
			InCluster:  true,
		},
		Ref: appfile.SecretRef{Name: "TOK\x1b[32m\n", StoreKey: "BAD\x1b[31m\nKEY"},
	}, "/app", "deploy", "")
	if strings.ContainsAny(missingCluster.Error(), "\x1b\n\r") {
		t.Errorf("missingCluster leaked raw ANSI/newline: %q", missingCluster.Error())
	}
	if !strings.Contains(missingCluster.Error(), `(mapped from TOK`) || !strings.Contains(missingCluster.Error(), `mooctl -c prod  secret set cluster:acme/main/shop`) {
		t.Errorf("missingCluster missing sanitized mapped-from or cluster hint: %q", missingCluster.Error())
	}

	dir := t.TempDir()
	pathErr := &fs.PathError{Op: "open", Path: filepath.Join(dir, appfile.FileName), Err: os.ErrNotExist}
	if got := formatDeployError(pathErr, dir, "deploy", ""); got.Error() != "there is no app.yaml here; run mooctl deploy in the app's directory" {
		t.Errorf("formatDeployError(notHere) = %q", got.Error())
	}

	var out bytes.Buffer
	printDeployedResult(&out, deploy.DeployOutcome{
		ClusterRef: "prod",
		App:        model.AppRef{Project: "acme", Environment: "main", Name: "shop"},
		Deployed:   true,
		Images:     []string{"moostack.local/acme/main/shop/web@sha256:abc"},
		Hosts:      []string{"shop.example.com"},
	})
	wantOut := "Deployed shop to prod\nImage: moostack.local/acme/main/shop/web@sha256:abc\nURL: https://shop.example.com\n"
	if out.String() != wantOut {
		t.Errorf("printDeployedResult =\n%q\nwant\n%q", out.String(), wantOut)
	}

	if got := formatDeployPlan(nil); got != "" {
		t.Errorf("formatDeployPlan(nil) = %q, want empty", got)
	}
	if got := formatDeployPlan(&deploy.DeployPlan{ClusterRef: "prod"}); got != "" {
		t.Errorf("formatDeployPlan(nil Spec) = %q, want empty", got)
	}
	if got := formatRemoveAppPlan(nil); got != "" {
		t.Errorf("formatRemoveAppPlan(nil) = %q, want empty", got)
	}
}

type closingTrackerRemote struct {
	remote
	closed *atomic.Int32
}

func (c closingTrackerRemote) Close() error {
	c.closed.Add(1)
	return c.remote.Close()
}

func TestDeployAdaptersSecurityContractAndCloseGuarantees(t *testing.T) {
	t.Parallel()

	t.Run("cliImageBuilder refuses traversal arch and buildError reports QEMU hint", func(t *testing.T) {
		docker, _ := fakeDocker(t)
		builder := cliImageBuilder{env: Env{Docker: docker}}
		_, _, err := builder.Build(t.Context(), deploy.BuildRequest{
			Repo:   "acme/main/shop/web",
			Label:  "web",
			Build:  appfile.Build{Dockerfile: t.TempDir()},
			Arches: []string{"../escaped"},
		}, deploy.BuildCallbacks{})
		if err == nil || !strings.Contains(err.Error(), "invalid build architecture") {
			t.Fatalf("cliImageBuilder traversal arch = %v, want invalid build architecture", err)
		}

		qemuErr := buildError("web", "arm64", "amd64", &buildx.BuildError{ExecFormat: true, Err: errors.New("exec format error")})
		if !strings.Contains(qemuErr.Error(), "tonistiigi/binfmt --install arm64") {
			t.Errorf("cross-arch ExecFormat buildError missing QEMU hint: %v", qemuErr)
		}
		sameArchErr := buildError("web", "amd64", "amd64", &buildx.BuildError{ExecFormat: true, Err: errors.New("exec format error")})
		if strings.Contains(sameArchErr.Error(), "binfmt") {
			t.Errorf("same-arch buildError unexpectedly included QEMU hint: %v", sameArchErr)
		}
	})

	t.Run("cliDeployHost does not leak stdout on non-zero exit into DefaultRegistry", func(t *testing.T) {
		host := cliDeployHost{r: &stubRemote{
			result: sshclient.Result{
				ExitCode: 1,
				Stdout:   []byte("TOP-SECRET-KEY-BYTES"),
				Stderr:   []byte("permission denied"),
			},
		}}
		_, err := deploy.DefaultRegistry().Open(t.Context(), host, clusterdir.Node{
			Name:           "node1",
			PrivateAddress: netip.MustParseAddr("10.0.0.1"),
		})
		if err == nil || strings.Contains(err.Error(), "TOP-SECRET-KEY-BYTES") || !strings.Contains(err.Error(), "permission denied") {
			t.Fatalf("DefaultRegistry().Open via cliDeployHost = %v, want stderr without stdout leak", err)
		}
	})

	t.Run("cliDeploySecretStore closes terminal on Unlock error", func(t *testing.T) {
		var termClosed atomic.Bool
		env := Env{
			Home: t.TempDir(),
			Terminal: func(func(int)) (terminal.Terminal, io.Closer) {
				return &typist{out: &bytes.Buffer{}}, closeFunc(func() error {
					termClosed.Store(true)
					return nil
				})
			},
		}
		cmd := New(env)
		st := cliDeploySecretStore{env: env, cmd: cmd}
		if _, err := st.Unlock(filepath.Join(t.TempDir(), "nonexistent.enc.yaml")); err == nil {
			t.Fatal("Unlock on nonexistent store succeeded")
		}
		if !termClosed.Load() {
			t.Error("cliDeploySecretStore.Unlock leaked terminal on error")
		}
	})

	t.Run("railpackPlan preserves context cause on lock loss", func(t *testing.T) {
		dir := t.TempDir()
		script := filepath.Join(dir, "railpack")
		if err := os.WriteFile(script, []byte("#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo 'railpack 0.1.0'; exit 0; fi\nsleep 10\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(orchestrator.ErrLockLost)
		_, _, err := railpackPlan(ctx, Env{Railpack: script, Stderr: io.Discard}, dir, t.TempDir())
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("railpackPlan on lock loss = %v, want ErrLockLost", err)
		}
	})

	t.Run("runDeploy and removeApp close control-plane host on confirm abort and success", func(t *testing.T) {
		c, home := deployingProd(t)
		appDir := webApp(t)
		var closes atomic.Int32
		wrapEnv := func(out, errOut *bytes.Buffer, term terminal.Terminal) Env {
			env := fakeEnvFor(c, home, out)
			env.Dir = appDir
			env.Stderr = errOut
			baseConnect := env.Connect
			env.Connect = func(ctx context.Context, target string, key ssh.PublicKey) (remote, ssh.PublicKey, error) {
				r, k, err := baseConnect(ctx, target, key)
				if err != nil {
					return nil, nil, err
				}
				return closingTrackerRemote{remote: r, closed: &closes}, k, nil
			}
			if term != nil {
				env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) {
					return term, io.NopCloser(nil)
				}
			}
			return env
		}

		var out, errOut bytes.Buffer
		err := New(wrapEnv(&out, &errOut, &typist{out: &errOut, lines: []string{"n"}})).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy"})
		if !errors.Is(err, errAborted) || closes.Load() != 1 {
			t.Fatalf("deploy confirm abort: err=%v closes=%d, want errAborted and 1", err, closes.Load())
		}

		closes.Store(0)
		if err := New(wrapEnv(&out, &errOut, nil)).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil || closes.Load() != 1 {
			t.Fatalf("deploy success: err=%v closes=%d, want nil and 1", err, closes.Load())
		}

		closes.Store(0)
		err = New(wrapEnv(&out, &errOut, &typist{out: &errOut, lines: []string{"n"}})).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "--remove"})
		if !errors.Is(err, errAborted) || closes.Load() != 1 {
			t.Fatalf("remove confirm abort: err=%v closes=%d, want errAborted and 1", err, closes.Load())
		}

		closes.Store(0)
		if err := New(wrapEnv(&out, &errOut, nil)).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "--remove", "-y"}); err != nil || closes.Load() != 1 {
			t.Fatalf("remove success: err=%v closes=%d, want nil and 1", err, closes.Load())
		}
	})

	t.Run("registryAddr strips zone and unmaps IPv4-mapped IPv6", func(t *testing.T) {
		if got := registryAddr(clusterdir.Node{PrivateAddress: netip.MustParseAddr("::ffff:10.0.0.1")}); got != "10.0.0.1:5000" {
			t.Errorf("IPv4-mapped registryAddr = %q, want 10.0.0.1:5000", got)
		}
		if got := registryAddr(clusterdir.Node{PrivateAddress: netip.MustParseAddr("fe80::1%eth0")}); got != "[fe80::1]:5000" {
			t.Errorf("zoned IPv6 registryAddr = %q, want [fe80::1]:5000", got)
		}
	})
}

type closeFunc func() error

func (f closeFunc) Close() error { return f() }

func FuzzSecretTargetParserAgreement(f *testing.F) {
	for _, seed := range []string{"", " ", "cluster", "cluster:a/b/c", "cluster:a/b", "cluster:A/b/c", "secrets.main.enc.yaml", "../a.enc.yaml"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		a, errA := parseStoreTarget(raw)
		b, errB := deploy.ParseSecretStoreTarget(raw)
		if (errA == nil) != (errB == nil) {
			t.Fatalf("parser disagreement on %q: cli=%v deploy=%v", raw, errA, errB)
		}
		if errA != nil {
			return
		}
		if a.raw != b.Raw || a.project != b.Project || a.environment != b.Environment || a.app != b.App {
			t.Fatalf("parsed fields differ on %q: cli=%+v deploy=%+v", raw, a, b)
		}
		var wantKind storeKind
		switch b.Kind {
		case deploy.SecretStoreCluster:
			wantKind = storeCluster
		case deploy.SecretStoreClusterApp:
			wantKind = storeClusterApp
		default:
			wantKind = storeLocal
		}
		if a.kind != wantKind {
			t.Fatalf("parsed kind differs on %q: cli=%v deploy=%v", raw, a.kind, b.Kind)
		}
	})
}
