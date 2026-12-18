package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/server"
)

func TestMain(m *testing.M) {
	if os.Getenv("SERVER_TEST_COMMAND") != "" {
		os.Exit(command(os.Args[1:], os.Stdout, os.Stderr, fakeCluster))
	}
	os.Exit(m.Run())
}

func startProcess(t *testing.T, args ...string) (cmd *exec.Cmd, stdout, stderr *bytes.Buffer) {
	t.Helper()
	stdout, stderr = &bytes.Buffer{}, &bytes.Buffer{}
	cmd = exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), "SERVER_TEST_COMMAND=1")
	cmd.Stdout, cmd.Stderr = stdout, stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})
	return cmd, stdout, stderr
}

func wait(t *testing.T, cmd *exec.Cmd) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		cmd.Process.Kill()
		t.Fatal("the process didn't end within 30 seconds")
		return nil
	}
}

func answers(t *testing.T, addr string, stderr *bytes.Buffer) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		res, err := http.Get("http://" + addr + "/api/v1/healthz")
		if err == nil {
			res.Body.Close()
			http.DefaultClient.CloseIdleConnections()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("server doesn't answer at %s: %v\n%s", addr, err, stderr.String())
		}
	}
}

func freeAddress(t *testing.T) string {
	t.Helper()
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer free.Close()
	return free.Addr().String()
}

func fakeCluster() (server.Cluster, error) {
	return &orchestratortest.Fake{}, nil
}

func socketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "server")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "server.sock")
}

func dbPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "server.db")
}

func startServer(t *testing.T) (addr, socket string, stop func() error) {
	t.Helper()
	addr, socket, db := freeAddress(t), socketPath(t), dbPath(t)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var ended error
	go func() {
		defer close(done)
		ended = run(ctx, []string{"-listen", addr, "-socket", socket, "-db", db}, io.Discard, fakeCluster)
	}()
	stop = func() error {
		cancel()
		select {
		case <-done:
			return ended
		case <-time.After(30 * time.Second):
			t.Fatal("server didn't end within 30 seconds of being stopped")
			return nil
		}
	}
	t.Cleanup(func() { stop() })

	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		res, err := http.Get("http://" + addr + "/api/v1/healthz")
		if err == nil {
			res.Body.Close()
			return addr, socket, stop
		}
		select {
		case <-done:
			t.Fatalf("server ended: %v", ended)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("server doesn't answer at %s: %v", addr, err)
		}
	}
}

func TestServerServesAPIAndConsoleAndMintsBothTokenTypes(t *testing.T) {
	addr, socket, stop := startServer(t)

	res, err := http.Get("http://" + addr + "/console/login")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Errorf("GET /console/login = %d, want 200", res.StatusCode)
	}

	var stdout bytes.Buffer
	if err := run(context.Background(), []string{"token", "-socket", socket}, &stdout, fakeCluster); err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`^[A-Z2-7]{26}\n$`).MatchString(stdout.String()) {
		t.Errorf("token printed %q, want 26-char base32 + newline", stdout.String())
	}

	stdout.Reset()
	if err := run(context.Background(), []string{"token", "-api", "-socket", socket}, &stdout, fakeCluster); err != nil {
		t.Fatal(err)
	}
	apiTok := strings.TrimSpace(stdout.String())
	if !auth.IsAPIToken(apiTok) {
		t.Errorf("token -api printed %q, want valid API token", apiTok)
	}

	req, _ := http.NewRequest(http.MethodGet, "http://"+addr+"/api/v1/cluster/status", nil)
	req.Header.Set("Authorization", "Bearer "+apiTok)
	apiRes, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	apiRes.Body.Close()
	if apiRes.StatusCode != http.StatusOK {
		t.Errorf("GET /api/v1/cluster/status with minted token = %d, want 200", apiRes.StatusCode)
	}

	http.DefaultClient.CloseIdleConnections()
	if err := stop(); err != nil {
		t.Errorf("server ended with %v", err)
	}
	if _, err := os.Stat(socket); !os.IsNotExist(err) {
		t.Errorf("the socket is still there: %v", err)
	}
}

func TestVersionFlagPrintsBuildMetadataWithoutConnecting(t *testing.T) {
	t.Parallel()
	connect := func() (server.Cluster, error) {
		t.Fatal("server -version must not connect to the cluster")
		return nil, nil
	}
	pattern := regexp.MustCompile(`^server (dev|v[0-9]+\.[0-9]+\.[0-9]+[^\s]*)( \(([0-9a-f]{7}(, dirty)?|dirty)\))?\n$`)
	for _, args := range [][]string{{"-version"}, {"--version"}} {
		var stdout bytes.Buffer
		if err := run(context.Background(), args, &stdout, connect); err != nil {
			t.Fatalf("server %v: %v", args, err)
		}
		if !pattern.MatchString(stdout.String()) {
			t.Errorf("server %v = %q, want match %s", args, stdout.String(), pattern)
		}
	}
}

func TestSIGTERMStopsServerCleanly(t *testing.T) {
	addr, socket, db := freeAddress(t), socketPath(t), dbPath(t)
	cmd, stdout, stderr := startProcess(t, "-listen", addr, "-socket", socket, "-db", db)
	answers(t, addr, stderr)
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := wait(t, cmd); err != nil {
		t.Errorf("server after SIGTERM: %v", err)
	}
	if stdout.Len() != 0 || stderr.Len() != 0 {
		t.Errorf("server printed %q and %q", stdout.String(), stderr.String())
	}
	if _, err := os.Stat(socket); !os.IsNotExist(err) {
		t.Errorf("socket still exists: %v", err)
	}
}

func TestBuiltServerBinaryOutsideClusterExits1(t *testing.T) {
	if testing.Short() {
		t.Skip("builds server")
	}
	binary := filepath.Join(t.TempDir(), "server")
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	var stdout, stderr bytes.Buffer
	cmd := exec.Command(binary)
	cmd.Env = slices.DeleteFunc(os.Environ(), func(kv string) bool { return strings.HasPrefix(kv, "KUBERNETES_SERVICE_") })
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 || !strings.HasPrefix(stderr.String(), "server: ") {
		t.Errorf("server outside cluster: %v, stderr=%q", err, stderr.String())
	}
}

func TestServerHelpAndFlagPartitions(t *testing.T) {
	var helpOut bytes.Buffer
	if err := run(context.Background(), []string{"-h"}, &helpOut, fakeCluster); err != nil {
		t.Fatalf("-h err = %v", err)
	}
	for _, want := range []string{"-listen", "-socket", "-db", "-version"} {
		if !strings.Contains(helpOut.String(), want) {
			t.Errorf("-h output missing %q:\n%s", want, helpOut.String())
		}
	}

	var tokHelp bytes.Buffer
	if err := run(context.Background(), []string{"token", "-h"}, &tokHelp, fakeCluster); err != nil {
		t.Fatalf("token -h err = %v", err)
	}
	for _, want := range []string{"-socket", "-api"} {
		if !strings.Contains(tokHelp.String(), want) {
			t.Errorf("token -h output missing %q:\n%s", want, tokHelp.String())
		}
	}

	for _, args := range [][]string{
		{"unexpected"},
		{"-listen", ""},
		{"-db", ""},
		{"-socket", "relative.sock"},
		{"-version", "extra"},
		{"token", "extra"},
		{"token", "-socket", "relative.sock"},
	} {
		if err := run(context.Background(), args, io.Discard, fakeCluster); err == nil {
			t.Errorf("run(%v) succeeded, want error", args)
		}
	}
}
