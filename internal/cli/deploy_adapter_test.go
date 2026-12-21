package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/buildx"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/terminal"
)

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
		if got := registryAddr(cluster.Node{PrivateAddress: netip.MustParseAddr("::ffff:10.0.0.1")}); got != "10.0.0.1:5000" {
			t.Errorf("IPv4-mapped registryAddr = %q, want 10.0.0.1:5000", got)
		}
		if got := registryAddr(cluster.Node{PrivateAddress: netip.MustParseAddr("fe80::1%eth0")}); got != "[fe80::1]:5000" {
			t.Errorf("zoned IPv6 registryAddr = %q, want [fe80::1]:5000", got)
		}
	})
}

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
