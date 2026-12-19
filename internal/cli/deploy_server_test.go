package cli

import (
	"bytes"
	"context"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"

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

func newDirectTestServer(t *testing.T) (*httptest.Server, *server.Service, *orchestratortest.Fake, *sqlite.Store, string, string) {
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
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "direct.db"))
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
	regClient := &directProxyRegistry{h: ggcrregistry.New()}
	svc := server.NewServiceWithOptions(orch, st, "boot-cli-direct", server.WithRegistry(regClient))
	authSvc := auth.New(st)
	tok, _, err := authSvc.CreateAPIToken(t.Context(), "cli-test", 0)
	if err != nil {
		t.Fatal(err)
	}
	srv := server.New(svc, authSvc)
	ts := httptest.NewTLSServer(srv)
	t.Cleanup(func() {
		ts.Close()
		svc.Shutdown(context.Background())
		srv.Wait()
	})
	leaf, err := x509.ParseCertificate(ts.TLS.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	return ts, svc, orch, st, tok, apiclient.CertFingerprint(leaf)
}

type directProxyRegistry struct {
	h      http.Handler
	tagged []string
}

func (r *directProxyRegistry) ProxyHandler() http.Handler { return r.h }
func (r *directProxyRegistry) TagLive(_ context.Context, repo, digest string) error {
	r.tagged = append(r.tagged, repo+"@sha256:"+digest)
	return nil
}
func (r *directProxyRegistry) PushedUnder(_ context.Context, _ string) ([]registry.Pushed, error) {
	return nil, nil
}
func (r *directProxyRegistry) RemovePushed(_ context.Context, _ []registry.Pushed) error {
	return nil
}
func (r *directProxyRegistry) NodePullTLS() (string, *model.RegistryTLS) { return "", nil }

func TestDeployExportAndRemoveOverDirectHTTPS(t *testing.T) {
	ts, _, orch, _, tok, pin := newDirectTestServer(t)

	home := t.TempDir()
	appDir := t.TempDir()
	writeApp(t, appDir, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    port: 8080\nproxy:\n  web:\n    default_host: true\n    to: web\n")

	t.Setenv("MOOCTL_TOKEN", tok)
	t.Setenv("MOOCTL_CERT_PIN", pin)

	runDirect := func(dir string, args ...string) (string, string, error) {
		var stdout, stderr bytes.Buffer
		env := Env{
			Home:      home,
			ConfigDir: filepath.Join(home, ".config"),
			CacheDir:  filepath.Join(home, ".cache"),
			Dir:       dir,
			LocalUser: "op",
			Stdout:    &stdout,
			Stderr:    &stderr,
			Root:      filepath.Join(home, "clusters"),
			Exit:      func(int) {},
		}
		err := New(env).Run(t.Context(), append([]string{"mooctl", "--server", ts.URL}, args...))
		return stdout.String(), stderr.String(), err
	}

	// 1. Deploy over direct HTTPS
	stdout, stderr, err := runDirect(appDir, "deploy", "-y")
	if err != nil {
		t.Fatalf("direct HTTPS deploy failed: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
	}
	if !strings.Contains(stdout, "Deployed shop to "+ts.URL) {
		t.Errorf("stdout missing Deployed line:\n%s", stdout)
	}
	if !strings.Contains(stdout, "URL: https://shop-web.c1.example.com") {
		t.Errorf("stdout missing URL line:\n%s", stdout)
	}

	// 2. Export app.yaml over direct HTTPS (stdout and -o)
	expOut, expErr, err := runDirect(home, "app", "export", "acme/main/shop")
	if err != nil {
		t.Fatalf("app export failed: %v\nstderr:\n%s", err, expErr)
	}
	if !strings.Contains(expOut, "name: shop") || !strings.Contains(expOut, "image: nginx:1") {
		t.Errorf("unexpected exported app.yaml:\n%s", expOut)
	}
	outFile := filepath.Join(t.TempDir(), "exported.yaml")
	if _, expErr, err := runDirect(home, "app", "export", "-o", outFile, "acme/main/shop"); err != nil {
		t.Fatalf("app export -o failed: %v\nstderr:\n%s", err, expErr)
	}
	written, err := os.ReadFile(outFile)
	if err != nil || string(written) != expOut {
		t.Fatalf("exported file mismatch: err=%v got=%q", err, string(written))
	}

	// 3. Remove over direct HTTPS
	rmOut, rmErr, err := runDirect(appDir, "deploy", "--remove", "-y")
	if err != nil {
		t.Fatalf("direct HTTPS remove failed: %v\nstderr:\n%s", err, rmErr)
	}
	if !strings.Contains(rmOut, "Removed shop from "+ts.URL) {
		t.Errorf("unexpected remove stdout:\n%s", rmOut)
	}
	if _, err := orch.App(t.Context(), model.AppRef{Project: "acme", Environment: "main", Name: "shop"}); err == nil {
		t.Fatal("app still exists on orchestrator after direct HTTPS remove")
	}
}

func TestConsoleDeployExportAndCLIRedeployRetainsServerSecretsAndSurfacesDrift(t *testing.T) {
	ts, svc, orch, _, tok, pin := newDirectTestServer(t)

	// 1. Deploy via Console source with DB_URL secret.
	spec := model.AppSpec{
		Project:     "acme",
		Environment: "prod",
		Name:        "shop",
		Containers: []model.ContainerSpec{{
			Name:     "web",
			Image:    "nginx:1",
			Port:     8080,
			Replicas: 2,
			Env:      map[string]string{"DB_URL": "${secrets.DB_URL}"},
		}},
	}
	op, _, err := svc.ApplyApp(t.Context(), server.AppApplyRequest{
		Source:                  model.AppSourceConsole,
		Spec:                    spec,
		ExpectedClusterRevision: 1,
		ExpectedAppRevision:     0,
		Secrets:                 map[string]string{"DB_URL": "postgres://console-v1"},
	})
	if err != nil {
		t.Fatalf("console ApplyApp: %v", err)
	}
	waitDirectOp(t, svc, op.ID)

	home := t.TempDir()
	t.Setenv("MOOCTL_TOKEN", tok)
	t.Setenv("MOOCTL_CERT_PIN", pin)

	runDirect := func(dir string, args ...string) (string, string, error) {
		var stdout, stderr bytes.Buffer
		env := Env{
			Home:      home,
			ConfigDir: filepath.Join(home, ".config"),
			CacheDir:  filepath.Join(home, ".cache"),
			Dir:       dir,
			LocalUser: "op",
			Stdout:    &stdout,
			Stderr:    &stderr,
			Root:      filepath.Join(home, "clusters"),
			Exit:      func(int) {},
		}
		err := New(env).Run(t.Context(), append([]string{"mooctl", "--server", ts.URL}, args...))
		return stdout.String(), stderr.String(), err
	}

	// 2. Export app.yaml via mooctl app export -> write to a fresh directory with NO local age store.
	appDir := t.TempDir()
	expOut, _, err := runDirect(home, "app", "export", "acme/prod/shop")
	if err != nil {
		t.Fatalf("app export: %v", err)
	}
	if strings.Contains(expOut, "postgres://console-v1") {
		t.Fatalf("exported YAML leaked secret plaintext:\n%s", expOut)
	}
	// Change replicas to 1 in exported app.yaml to produce Console drift in plan.
	edited := strings.Replace(expOut, "replicas: 2", "replicas: 1", 1)
	if err := os.WriteFile(filepath.Join(appDir, "app.yaml"), []byte(edited), 0o644); err != nil {
		t.Fatal(err)
	}

	// 3. Re-deploy via mooctl deploy WITHOUT any local age secret store:
	//    plan must surface Console drift (replicas 2 -> 1) and retain DB_URL on server!
	stdout, stderr, err := runDirect(appDir, "deploy", "-y")
	if err != nil {
		t.Fatalf("CLI redeploy without local age store failed: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
	}
	if !strings.Contains(stderr, "replicas 2 -> 1") {
		t.Errorf("plan stderr missing Console drift diff:\n%s", stderr)
	}
	if !strings.Contains(stderr, "retained on server") {
		t.Errorf("plan stderr missing retained secret indicator:\n%s", stderr)
	}
	sec, err := orch.AppSecrets(t.Context(), spec.Ref())
	if err != nil {
		t.Fatalf("AppSecrets: %v", err)
	}
	if sec["DB_URL"] != "postgres://console-v1" {
		t.Fatalf("DB_URL after CLI redeploy = %q, want postgres://console-v1", sec["DB_URL"])
	}

	// 4. Rotate secret on Console to v2, then plan with a local age store holding stale v1 ->
	//    plan must surface the changed secret key without leaking values!
	op2, _, err := svc.ApplyApp(t.Context(), server.AppApplyRequest{
		Source:                  model.AppSourceConsole,
		Spec:                    spec,
		ExpectedClusterRevision: 1,
		ExpectedAppRevision:     2,
		Secrets:                 map[string]string{"DB_URL": "postgres://console-v2-rotated"},
	})
	if err != nil {
		t.Fatalf("console secret rotate: %v", err)
	}
	waitDirectOp(t, svc, op2.ID)

	keyFile := filepath.Join(home, "age.key")
	if _, _, err := runMooctlSplit(t, home, appDir, "secret", "keygen", "-o", keyFile); err != nil {
		t.Fatalf("keygen: %v", err)
	}
	if _, _, err := runMooctlSplit(t, home, appDir, "--key", keyFile, "secret", "init", "secrets.prod.enc.yaml"); err != nil {
		t.Fatalf("secret init: %v", err)
	}
	if _, _, err := runMooctlIO(t, home, appDir, strings.NewReader("postgres://stale-local-v1\n"), nil, "--key", keyFile, "secret", "set", "secrets.prod.enc.yaml", "DB_URL"); err != nil {
		t.Fatalf("secret set: %v", err)
	}

	// Run deploy with -y? No, run with --key and -y and check plan stderr!
	_, driftStderr, err := runDirect(appDir, "--key", keyFile, "deploy", "-y")
	if err != nil {
		t.Fatalf("CLI deploy after console secret rotation failed: %v\n%s", err, driftStderr)
	}
	if !strings.Contains(driftStderr, "~ DB_URL: value differs from cluster (will overwrite)") {
		t.Errorf("plan stderr missing rotated secret diff:\n%s", driftStderr)
	}
	if strings.Contains(driftStderr, "postgres://stale-local-v1") || strings.Contains(driftStderr, "postgres://console-v2-rotated") {
		t.Fatalf("plan stderr leaked secret plaintext:\n%s", driftStderr)
	}
}

func waitDirectOp(t *testing.T, svc *server.Service, opID string) store.Operation {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		op, err := svc.GetOperation(t.Context(), opID)
		if err == nil && op.Status.Terminal() {
			if op.Status != store.OpSucceeded {
				t.Fatalf("op %s status = %s err=%q", opID, op.Status, op.Error)
			}
			return op
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("op %s timed out", opID)
	return store.Operation{}
}

var _ server.RegistryClient = (*directProxyRegistry)(nil)
var _ = registry.Name
