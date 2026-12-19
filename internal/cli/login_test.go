package cli

import (
	"bytes"
	"context"
	"io"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func TestLoginDirectHTTPSStatusLogsAndExec(t *testing.T) {
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "server.db"))
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	fake := &orchestratortest.Fake{}
	if err := fake.AddNode(t.Context(), nil, model.Node{
		Name:           "node1",
		ControlPlane:   true,
		Architecture:   "amd64",
		MemoryMiB:      2048,
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("fake.AddNode: %v", err)
	}
	if err := fake.Deploy(t.Context(), model.App{
		Project:     "acme",
		Environment: "prod",
		Name:        "web",
		Containers:  []model.Container{{Name: "web", Image: "nginx:1.27", Replicas: 1}},
	}, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("fake.Deploy: %v", err)
	}
	fake.OnExec = func(_ context.Context, _ orchestrator.ExecReplica, o orchestrator.ExecOptions) error {
		_, _ = io.WriteString(o.Stdout, "direct-exec-ok\n")
		return nil
	}

	authSvc := auth.New(st)
	srv := server.New(server.NewService(fake, st), authSvc)
	ts := httptest.NewTLSServer(srv)
	t.Cleanup(ts.Close)

	cfgDir := t.TempDir()
	appDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(appDir, "app.yaml"), []byte("project: acme\nenvironment: prod\nname: web\ncontainers:\n  web:\n    image: nginx:1.27\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	runDirect := func(args ...string) (string, string, error) {
		var stdout, stderr bytes.Buffer
		env := Env{
			Home:      t.TempDir(),
			Root:      filepath.Join(t.TempDir(), "clusters"),
			ConfigDir: cfgDir,
			Dir:       appDir,
			Stdin:     strings.NewReader(""),
			Stdout:    &stdout,
			Stderr:    &stderr,
			Exit:      func(int) {},
		}
		err := New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
		return stdout.String(), stderr.String(), err
	}

	boot := authSvc.IssueLoginToken()
	out, stderr, err := runDirect("login", ts.URL, "--bootstrap-token", boot, "--password", "correct-horse-battery", "--pin-cert", "auto")
	if err != nil {
		t.Fatalf("mooctl login: %v\nstdout=%s\nstderr=%s", err, out, stderr)
	}
	if !strings.Contains(out, "Logged in to "+ts.URL) || !strings.Contains(out, "Pinned certificate SHA-256:") {
		t.Errorf("unexpected login output:\n%s", out)
	}
	if !strings.Contains(stderr, "Probing TLS certificate of "+ts.URL) || !strings.Contains(stderr, "Logging in to "+ts.URL) {
		t.Errorf("login stderr missing TUI progress steps:\n%s", stderr)
	}

	creds, err := apiclient.LoadCredentials(cfgDir)
	if err != nil {
		t.Fatalf("LoadCredentials: %v", err)
	}
	saved, ok := creds.Lookup(ts.URL)
	if !ok || saved.Token == "" || saved.CertPin == "" {
		t.Fatalf("saved credentials incomplete: ok=%v saved=%+v", ok, saved)
	}

	statusOut, stderr, err := runDirect("cluster", "status")
	if err != nil {
		t.Fatalf("direct cluster status: %v\nstderr=%s", err, stderr)
	}
	if !strings.Contains(statusOut, "node1") || !strings.Contains(statusOut, "acme") || !strings.Contains(statusOut, "web") {
		t.Errorf("direct status output missing expected cluster data:\n%s", statusOut)
	}

	logsOut, stderr, err := runDirect("logs")
	if err != nil {
		t.Fatalf("direct logs: %v\nstderr=%s", err, stderr)
	}
	if logsOut == "" {
		t.Errorf("direct logs output was empty")
	}

	execOut, stderr, err := runDirect("exec", "--", "/bin/sh", "-c", "echo hi")
	if err != nil {
		t.Fatalf("direct exec: %v\nstderr=%s", err, stderr)
	}
	if execOut != "direct-exec-ok\n" {
		t.Errorf("direct exec stdout = %q, want %q", execOut, "direct-exec-ok\n")
	}

	if err := authSvc.RevokeAPIToken(t.Context(), saved.TokenID); err != nil {
		t.Fatalf("RevokeAPIToken: %v", err)
	}
	if _, _, err := runDirect("--server", ts.URL, "cluster", "status"); err == nil || !strings.Contains(err.Error(), "mooctl login") {
		t.Errorf("revoked saved token err = %v, want login hint", err)
	}

	ciTok, _, err := authSvc.CreateAPIToken(t.Context(), "ci-runner", 0)
	if err != nil {
		t.Fatalf("CreateAPIToken: %v", err)
	}
	freshCfg := t.TempDir()
	runFresh := func(args ...string) (string, string, error) {
		var stdout, stderr bytes.Buffer
		env := Env{
			Home:      t.TempDir(),
			Root:      filepath.Join(t.TempDir(), "clusters"),
			ConfigDir: freshCfg,
			Dir:       appDir,
			Stdin:     strings.NewReader(""),
			Stdout:    &stdout,
			Stderr:    &stderr,
			Exit:      func(int) {},
		}
		err := New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
		return stdout.String(), stderr.String(), err
	}
	t.Setenv("MOOCTL_SERVER", ts.URL)
	t.Setenv("MOOCTL_TOKEN", ciTok)
	t.Setenv("MOOCTL_CERT_PIN", saved.CertPin)
	ciOut, stderr, err := runFresh("cluster", "status")
	if err != nil {
		t.Fatalf("MOOCTL_TOKEN cluster status: %v\nstderr=%s", err, stderr)
	}
	if !strings.Contains(ciOut, "node1") {
		t.Errorf("MOOCTL_TOKEN status output missing node1:\n%s", ciOut)
	}
}

func TestTransportFlagValidationAndSSHOriginDomainDrift(t *testing.T) {
	cfgDir := t.TempDir()
	appDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(appDir, "app.yaml"), []byte("project: acme\nenvironment: prod\nname: web\ncontainers:\n  web:\n    image: nginx:1.27\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) error {
		var stdout, stderr bytes.Buffer
		env := Env{
			Home:      t.TempDir(),
			Root:      filepath.Join(t.TempDir(), "clusters"),
			ConfigDir: cfgDir,
			Dir:       appDir,
			Stdin:     strings.NewReader(""),
			Stdout:    &stdout,
			Stderr:    &stderr,
			Exit:      func(int) {},
		}
		return New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
	}

	if err := run("--server", "https://console.example.com", "cluster", "node-add", "root@h2"); err == nil || !strings.Contains(err.Error(), "--server is not supported") {
		t.Errorf("--server cluster node-add err = %v, want unsupported error", err)
	}
	if err := run("--server", "https://console.example.com", "cluster", "apply"); err == nil || !strings.Contains(err.Error(), "no API token") {
		t.Errorf("--server cluster apply without token err = %v, want missing token error", err)
	}
	if err := run("--server", "https://console.example.com", "deploy"); err == nil || !strings.Contains(err.Error(), "no API token") {
		t.Errorf("--server deploy without token err = %v, want missing token error", err)
	}
	if err := run("--server", "https://console.example.com", "-c", "prod", "cluster", "status"); err == nil || !strings.Contains(err.Error(), "cannot be combined") {
		t.Errorf("--server + -c err = %v, want conflict error", err)
	}
	if err := run("login", "http://console.example.com", "--password", "correct-horse-battery"); err == nil || !strings.Contains(err.Error(), "https") {
		t.Errorf("http login err = %v, want https refusal", err)
	}
	if err := run("login", "https://console.example.com", "--token", "abc", "--password", "correct-horse-battery"); err == nil {
		t.Errorf("--token + --password succeeded, want conflict error")
	}

	t.Setenv("MOOCTL_SERVER", "")
	if err := run("cluster", "status"); err == nil || !strings.Contains(err.Error(), "MOOCTL_SERVER") {
		t.Errorf("empty MOOCTL_SERVER err = %v, want refusal", err)
	}
	t.Setenv("MOOCTL_SERVER", "https://console.example.com")
	t.Setenv("MOOCTL_TOKEN", "")
	if err := run("cluster", "status"); err == nil || !strings.Contains(err.Error(), "MOOCTL_TOKEN") {
		t.Errorf("empty MOOCTL_TOKEN err = %v, want refusal", err)
	}

	if err := os.WriteFile(filepath.Join(cfgDir, "servers.json"), []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MOOCTL_TOKEN", "mst_tok")
	if err := run("cluster", "status"); err == nil || !strings.Contains(err.Error(), "servers.json") {
		t.Errorf("corrupt servers.json err = %v, want parse error", err)
	}

	origin, addrs := serverSSHOrigin(clusterdir.Node{
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
		PublicAddress:  netip.MustParseAddr("203.0.113.5"),
	})
	if origin != "https://10.0.0.10" || len(addrs) != 2 {
		t.Errorf("serverSSHOrigin = (%q, %v), want (https://10.0.0.10, 2 addrs)", origin, addrs)
	}
	origin6, _ := serverSSHOrigin(clusterdir.Node{
		PrivateAddress: netip.MustParseAddr("2001:db8::1"),
	})
	if origin6 != "https://[2001:db8::1]" {
		t.Errorf("serverSSHOrigin(v6) = %q, want https://[2001:db8::1]", origin6)
	}
}
