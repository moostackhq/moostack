package cli

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"maps"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
)

func sshKey(t testing.TB, dir string) string {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	block, err := ssh.MarshalPrivateKey(priv, "op@test")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "id_ed25519")
	if err := os.WriteFile(path, pem.EncodeToMemory(block), 0o600); err != nil {
		t.Fatal(err)
	}
	sp, _ := ssh.NewPublicKey(pub)
	if err := os.WriteFile(path+".pub", append(bytes.TrimSpace(ssh.MarshalAuthorizedKey(sp)), " op@test\n"...), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func mooctl(t testing.TB, home, wd string, args ...string) (string, error) {
	t.Helper()
	var out, errOut bytes.Buffer
	env := Env{
		Home:      home,
		ConfigDir: filepath.Join(home, ".config"),
		CacheDir:  filepath.Join(home, ".cache"),
		Dir:       wd,
		LocalUser: "op",
		Stdout:    &out,
		Stderr:    &errOut,
		Root:      filepath.Join(home, "clusters"),
	}
	err := New(env).Run(t.Context(), append([]string{"mooctl"}, args...))
	return out.String() + errOut.String(), err
}

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "moostack-cli-test-*")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	gitconfig := filepath.Join(dir, "gitconfig")
	if err := os.WriteFile(gitconfig, []byte("[user]\n\tname = Op\n\temail = op@example.com\n"), 0o644); err != nil {
		os.RemoveAll(dir)
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Setenv("GIT_CONFIG_GLOBAL", gitconfig)
	os.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	os.Unsetenv("MOOCTL_DIR")
	os.Unsetenv("MOOCTL_KEY")
	os.Unsetenv("MOOCTL_KEY_FILE")
	os.Unsetenv("MOOCTL_SECRETS")
	os.Setenv("TERM", "xterm")
	os.Setenv("LC_ALL", "C.UTF-8")
	os.Setenv("NO_COLOR", "")
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func newHome(t testing.TB) string {
	t.Helper()
	return t.TempDir()
}

func git(t testing.TB, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestClusterInitCreatesTheDirectoryStoreAndFirstCommit(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	out, err := mooctl(t, home, home, "cluster", "init", "acme/prod", "--email", "op@example.com")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	dir := filepath.Join(home, "clusters", "acme", "prod")
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if d.Cluster.Ref != "acme/prod" || d.Cluster.Engine != defaultEngine() || d.Cluster.ACME.Email != "op@example.com" {
		t.Errorf("cluster = %+v", d.Cluster)
	}
	if _, err := os.Stat(filepath.Join(dir, "secrets")); !os.IsNotExist(err) {
		t.Errorf("unexpected secrets dir after cluster init: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "secrets.enc.yml")); !os.IsNotExist(err) {
		t.Errorf("unexpected legacy secrets.enc.yml after cluster init: %v", err)
	}
	gitignore, err := os.ReadFile(filepath.Join(dir, ".gitignore"))
	if err != nil {
		t.Fatal(err)
	}
	if string(gitignore) != "*.tmp\n.*.enc.yaml.*\n.*.enc.yml.*\n" {
		t.Errorf(".gitignore = %q, want %q", string(gitignore), "*.tmp\n.*.enc.yaml.*\n.*.enc.yml.*\n")
	}
	if msg := git(t, dir, "log", "--format=%s"); msg != "cluster init acme/prod" {
		t.Errorf("log = %q", msg)
	}
	if status := git(t, dir, "status", "--porcelain"); status != "" {
		t.Errorf("uncommitted: %s", status)
	}

	if out, err := mooctl(t, home, home, "cluster", "init", "acme/prod"); err == nil {
		t.Errorf("a second init passed:\n%s", out)
	}
}

func TestAFailedInitLeavesNothing(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	out, err := mooctl(t, home, home, "cluster", "init", "prod", "--acme-server", "http://insecure.example", "--acme-ca", filepath.Join(home, "missing"))
	if err == nil {
		t.Fatalf("init passed with invalid ACME flags:\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(home, "clusters", "default", "prod")); !os.IsNotExist(err) {
		t.Errorf("the directory is there: %v", err)
	}
}

func TestWhichClusterACommandActsOn(t *testing.T) {
	home := newHome(t)
	key := sshKey(t, home)
	for _, ref := range []string{"prod", "acme/staging"} {
		if out, err := mooctl(t, home, home, "--key", key, "cluster", "init", ref); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
	}
	app := t.TempDir()
	os.WriteFile(filepath.Join(app, "Dockerfile"), []byte("FROM scratch\n"), 0o644)
	os.WriteFile(filepath.Join(app, "app.yaml"), []byte("project: acme\nenvironment: main\nname: web\ncontainers: {web: {build: {dockerfile: .}, port: 80}}\n"), 0o644)

	status := func(wd string, args ...string) (string, error) {
		return mooctl(t, home, wd, append(args, "cluster", "status")...)
	}
	if out, err := status(home); err != nil || !strings.Contains(out, "Cluster acme/staging") {
		t.Errorf("the active cluster set by the latest init: %v\n%s", err, out)
	}
	if out, err := status(app); err != nil || !strings.Contains(out, "Cluster acme/staging") {
		t.Errorf("from the app's directory (uses active cluster): %v\n%s", err, out)
	}
	if out, err := status(app, "-c", "prod"); err != nil || !strings.Contains(out, "Cluster prod") {
		t.Errorf("-c over active cluster: %v\n%s", err, out)
	}
	if out, err := status(home, "-C", filepath.Join(home, "clusters", "default", "prod"), "-c", "acme/staging"); err != nil || !strings.Contains(out, "Cluster prod") {
		t.Errorf("-C over -c: %v\n%s", err, out)
	}
	t.Setenv("MOOCTL_DIR", filepath.Join(home, "clusters", "default", "prod"))
	if out, err := status(app); err != nil || !strings.Contains(out, "Cluster prod") {
		t.Errorf("MOOCTL_DIR over active cluster: %v\n%s", err, out)
	}
	t.Setenv("MOOCTL_DIR", "")
	os.Unsetenv("MOOCTL_DIR")
	os.Unsetenv("MOOCTL_KEY")
	os.Unsetenv("MOOCTL_KEY_FILE")
	os.Unsetenv("MOOCTL_SECRETS")

	if out, err := mooctl(t, home, home, "cluster", "use", "prod"); err != nil || out != "Active cluster: prod\n" {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "cluster", "use"); err != nil || strings.TrimSpace(out) != "prod" {
		t.Errorf("cluster use prints %q, %v", out, err)
	}
	if out, err := status(home); err != nil || !strings.Contains(out, "Cluster prod") {
		t.Errorf("the active cluster: %v\n%s", err, out)
	}
	os.WriteFile(filepath.Join(app, "app.yaml"), []byte("project: acme\nenvironment: main\ncluster: acme/staging\nname: web\n"), 0o644)
	if out, err := status(app); err != nil || !strings.Contains(out, "Cluster prod") {
		t.Errorf("cluster status ignores app.yaml even with legacy cluster key: %v\n%s", err, out)
	}
	if out, err := status(home, "-c", "acme/staging"); err != nil || !strings.Contains(out, "Cluster acme/staging") {
		t.Errorf("-c over the active cluster: %v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "cluster", "use", "nope"); err == nil {
		t.Errorf("an unknown cluster became the active cluster:\n%s", out)
	}
	if out, err := status(home, "-c", "nope"); err == nil || !strings.Contains(err.Error(), "no cluster directory") {
		t.Errorf("an unknown cluster: %v\n%s", err, out)
	}

	os.Remove(filepath.Join(home, "active-cluster"))
	if out, err := status(home); err == nil || !strings.Contains(err.Error(), "which cluster?") {
		t.Errorf("no cluster named and no active cluster: %v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "cluster", "use"); err == nil || !strings.Contains(err.Error(), "no active cluster") {
		t.Errorf("cluster use with no active cluster: %v\n%s", err, out)
	}
}

func TestInitSwitchesTheActiveCluster(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	key := sshKey(t, home)
	for _, ref := range []string{"first", "second"} {
		if out, err := mooctl(t, home, home, "--key", key, "cluster", "init", ref); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
	}
	if out, _ := mooctl(t, home, home, "cluster", "use"); strings.TrimSpace(out) != "second" {
		t.Errorf("active = %q, want second", out)
	}
}

func TestRemoteAndClone(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "--key", key, "cluster", "init", "acme/prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	remote := filepath.Join(t.TempDir(), "prod.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	if out, err := mooctl(t, home, home, "-c", "acme/prod", "cluster", "remote", remote); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}

	other := newHome(t)
	otherKey := sshKey(t, other)
	if out, err := mooctl(t, other, other, "--key", otherKey, "cluster", "init", "first"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	out, err := mooctl(t, other, other, "cluster", "clone", "acme/prod", remote)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if !strings.Contains(out, "Active cluster: acme/prod\n") {
		t.Errorf("clone output lacks active cluster switch:\n%s", out)
	}
	if cur, _ := mooctl(t, other, other, "cluster", "use"); strings.TrimSpace(cur) != "acme/prod" {
		t.Errorf("active after clone = %q, want acme/prod", cur)
	}
	if _, err := clusterdir.Open(filepath.Join(other, "clusters", "acme", "prod")); err != nil {
		t.Error(err)
	}
	elsewhere := filepath.Join(t.TempDir(), "prod-copy")
	if out, err := mooctl(t, other, other, "-C", elsewhere, "cluster", "clone", "acme/prod", remote); err != nil || strings.Contains(out, "Active cluster") {
		t.Errorf("clone with -C: %v\n%s", err, out)
	}
	if out, err := mooctl(t, other, other, "cluster", "clone", "acme/other", remote); err == nil || !strings.Contains(err.Error(), "not of acme/other") {
		t.Errorf("a clone under another ref: %v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(other, "clusters", "acme", "other")); !os.IsNotExist(err) {
		t.Error("a refused clone left its directory")
	}
}

func TestAnEmptyClusterDirectoryIsRefused(t *testing.T) {
	home := newHome(t)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "--key", key, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if _, err := mooctl(t, home, home, "-C", "", "cluster", "status"); err == nil || !strings.Contains(err.Error(), "-C is empty") {
		t.Errorf("-C '': %v", err)
	}
	if _, err := mooctl(t, home, home, "-c", "", "cluster", "status"); err == nil {
		t.Error("-c '' was taken")
	}
	t.Setenv("MOOCTL_DIR", "")
	if _, err := mooctl(t, home, home, "cluster", "status"); err == nil || !strings.Contains(err.Error(), "MOOCTL_DIR is set to nothing") {
		t.Errorf("MOOCTL_DIR='': %v", err)
	}
}

func TestInitIntoADirectoryNamedDirectlySetsNoDefault(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	key := sshKey(t, home)
	dir := filepath.Join(t.TempDir(), "prod")
	if out, err := mooctl(t, home, home, "--key", key, "-C", dir, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(home, "active-cluster")); err == nil {
		t.Error("init into a directory outside the root set the active cluster")
	}
	ignore, _ := os.ReadFile(filepath.Join(dir, ".gitignore"))
	for _, want := range []string{"*.tmp\n", ".*.enc.yaml.*\n"} {
		if !strings.Contains(string(ignore), want) {
			t.Errorf(".gitignore lacks %q:\n%s", want, ignore)
		}
	}
}

func TestInitNamesADirectoryACutOffInitLeft(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	key := sshKey(t, home)
	os.MkdirAll(filepath.Join(home, "clusters", "default", "prod"), 0o755)
	_, err := mooctl(t, home, home, "--key", key, "cluster", "init", "prod")
	if err == nil || !strings.Contains(err.Error(), "if a cluster init was cut off, remove it") {
		t.Errorf("init = %v", err)
	}
	if out, err := mooctl(t, home, home, "--key", key, "cluster", "init", "other"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	_, err = mooctl(t, home, home, "--key", key, "cluster", "init", "other")
	if err == nil || strings.Contains(err.Error(), "cut off") {
		t.Errorf("a second init of a whole cluster: %v", err)
	}
}

func TestCloneOntoAnExistingDirectoryLeavesIt(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	dir := filepath.Join(home, "clusters", "default", "prod")
	os.MkdirAll(dir, 0o755)
	os.WriteFile(filepath.Join(dir, "keep"), []byte("x"), 0o644)
	if _, err := mooctl(t, home, home, "cluster", "clone", "prod", filepath.Join(t.TempDir(), "nowhere.git")); err == nil {
		t.Error("clone onto an existing directory passed")
	}
	if _, err := os.Stat(filepath.Join(dir, "keep")); err != nil {
		t.Error("clone removed what was there")
	}
}

func authorityFile(t testing.TB, dir string) (path, text string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test authority"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	text = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	path = filepath.Join(dir, "authority.pem")
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	return path, text
}

func TestClusterInitRecordsTheACMEServerAndItsAuthority(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	key := sshKey(t, home)
	file, text := authorityFile(t, home)
	out, err := mooctl(t, home, home, "--key", key, "cluster", "init", "prod", "--email", "op@example.com",
		"--acme-server", "https://192.0.2.2:14000/dir", "--acme-ca", file)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	dir := filepath.Join(home, "clusters", "default", "prod")
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if d.Cluster.ACME.Server != "https://192.0.2.2:14000/dir" || d.Cluster.ACME.CA != text || d.Cluster.ACME.Email != "op@example.com" {
		t.Errorf("cluster = %+v", d.Cluster)
	}
	if status := git(t, dir, "status", "--porcelain"); status != "" {
		t.Errorf("uncommitted: %s", status)
	}
}

func TestClusterInitWithoutAnACMEServerRecordsNone(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "--key", key, "cluster", "init", "prod", "--email", "op@example.com"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	file, err := os.ReadFile(filepath.Join(home, "clusters", "default", "prod", clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(file), "server:") || strings.Contains(string(file), "ca:") {
		t.Errorf("the cluster file names an ACME server:\n%s", file)
	}
}

func TestClusterInitRefusesAnACMEServerItCannotUseAndCreatesNothing(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	key := sshKey(t, home)
	file, _ := authorityFile(t, home)
	notOne := filepath.Join(home, "not-a-certificate")
	if err := os.WriteFile(notOne, []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(home, "missing.pem")
	cases := map[string]struct {
		args []string
		want string
	}{
		"an authority without a server":             {[]string{"--acme-ca", file}, "--acme-ca needs --acme-server"},
		"a server over plain HTTP":                  {[]string{"--acme-server", "http://acme.example.com/dir"}, `--acme-server: "http://acme.example.com/dir" isn't a URL that starts https:// and holds only printable ASCII`},
		"a server with a password":                  {[]string{"--acme-server", "https://user:secret@acme.example.com/dir"}, "--acme-server: the URL holds an @, which isn't taken"},
		"a server with a password that is no URL":   {[]string{"--acme-server", "https://user:secret@acme example.com/dir"}, "--acme-server: the URL holds an @, which isn't taken"},
		"a server of two lines":                     {[]string{"--acme-server", "https://acme.example.com/dir\nx: y"}, `--acme-server: "https://acme.example.com/dir\nx: y" isn't a URL that starts https:// and holds only printable ASCII`},
		"a server with a letter beyond ASCII":       {[]string{"--acme-server", "https://acmé.example.com/dir"}, `--acme-server: "https://acmé.example.com/dir" isn't a URL that starts https:// and holds only printable ASCII`},
		"a server without a host":                   {[]string{"--acme-server", "https:///dir"}, `--acme-server: "https:///dir" names no host`},
		"an empty server":                           {[]string{"--acme-server", ""}, "--acme-server is empty"},
		"an empty authority":                        {[]string{"--acme-server", "https://acme.example.com/dir", "--acme-ca", ""}, "--acme-ca is empty"},
		"an authority's file without an end":        {[]string{"--acme-server", "https://acme.example.com/dir", "--acme-ca", "/dev/zero"}, "--acme-ca: /dev/zero: more than 256 KiB of text"},
		"an authority's file missing":               {[]string{"--acme-server", "https://acme.example.com/dir", "--acme-ca", missing}, "--acme-ca: open " + missing + ": no such file or directory"},
		"an authority's file without a certificate": {[]string{"--acme-server", "https://acme.example.com/dir", "--acme-ca", notOne}, "--acme-ca: " + notOne + ": text that isn't a certificate in PEM"},
	}
	var told strings.Builder
	for _, name := range slices.Sorted(maps.Keys(cases)) {
		c := cases[name]
		t.Run(name, func(t *testing.T) {
			out, err := mooctl(t, home, home, append([]string{"--key", key, "cluster", "init", "prod"}, c.args...)...)
			if err == nil || err.Error() != c.want {
				t.Errorf("init: %v, want the error %q", err, c.want)
			}
			if out != "" {
				t.Errorf("the refused init printed %q", out)
			}
			if _, err := os.Stat(filepath.Join(home, "clusters", "default", "prod")); !os.IsNotExist(err) {
				t.Errorf("the directory is there: %v", err)
			}
			fmt.Fprintf(&told, "%s:\n  printed: %q\n  error: %v\n", name, out, err)
		})
	}
	file, _ = authorityFile(t, home)
	out, err := mooctl(t, home, home, "--key", key, "cluster", "init", "prod", "--email", "op@example.com", "--acme-server", "https://acme.example.com/dir", "--acme-ca", file)
	fmt.Fprintf(&told, "a server and its authority:\n  printed: %q\n  error: %v\n", out, err)
	golden(t, "cluster-init-acme.golden", strings.ReplaceAll(told.String(), home, "$HOME"))
}

func TestClusterInitStoresTheAuthorityInOneForm(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	key := sshKey(t, home)
	_, text := authorityFile(t, home)
	written := filepath.Join(home, "written-otherwise.pem")
	if err := os.WriteFile(written, []byte("\n"+strings.ReplaceAll(text, "\n", "\r\n")+"\n\n"+text+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := mooctl(t, home, home, "--key", key, "cluster", "init", "prod", "--acme-server", "https://acme.example.com/dir", "--acme-ca", written); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	d, err := clusterdir.Open(filepath.Join(home, "clusters", "default", "prod"))
	if err != nil {
		t.Fatal(err)
	}
	if d.Cluster.ACME.CA != text+text {
		t.Errorf("the authority is stored as %q, want its two certificates as %q", d.Cluster.ACME.CA, text+text)
	}
}

func TestClusterInitsHelpSaysWhatItsFlagsAreFor(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	out, err := mooctl(t, home, home, "cluster", "init", "--help")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	golden(t, "cluster-init-help.golden", out)
}

func TestClusterInitRecordsAnACMEServerWithoutAnEmail(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "--key", key, "cluster", "init", "prod", "--acme-server", "https://acme.example.com/dir"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	file, err := os.ReadFile(filepath.Join(home, "clusters", "default", "prod", clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	defs := defaults.Load()
	if want := "version: \"1.0\"\nref: prod\nengine:\n  type: " + defaultEngine().Type + "\n  version: " + defaultEngine().Version + "\nacme:\n  server: https://acme.example.com/dir\ncomponents:\n  zot: " + defs.Components.Zot + "\n  cert_manager: " + defs.Components.CertManager + "\n"; string(file) != want {
		t.Errorf("the cluster file is %q, want %q", file, want)
	}
}

func TestActiveClusterCanonicalizesDefaultNamespace(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	if err := os.WriteFile(filepath.Join(home, "active-cluster"), []byte("default/prod\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := mooctl(t, home, home, "cluster", "use"); err != nil || strings.TrimSpace(out) != "prod" {
		t.Errorf("cluster use = %q, %v; want prod", out, err)
	}
	if out, err := mooctl(t, home, home, "cluster", "list"); err != nil || !strings.Contains(out, "yes") {
		t.Errorf("cluster list with default/prod active: %v\n%s", err, out)
	}
	out, err := typing(t, c, home, []string{"prod"}, "cluster", "remove", "prod")
	if err != nil {
		t.Fatalf("cluster remove prod: %v\n%s", err, out)
	}
	if !strings.Contains(out, "Active cluster: none\n") {
		t.Errorf("cluster remove did not clear canonicalized active cluster:\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(home, "active-cluster")); !os.IsNotExist(err) {
		t.Errorf("active-cluster still exists after removing prod: %v", err)
	}
}

func TestCorruptedActiveClusterFile(t *testing.T) {
	t.Parallel()
	_, home := fakeProd(t)
	for name, content := range map[string]string{
		"empty":   "",
		"invalid": "a/b/c\n",
	} {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(filepath.Join(home, "active-cluster"), []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
			var stdout, stderr bytes.Buffer
			env := Env{Home: home, Root: filepath.Join(home, "clusters"), Dir: home, Stdout: &stdout, Stderr: &stderr}
			if err := New(env).Run(t.Context(), []string{"mooctl", "cluster", "list"}); err != nil {
				t.Fatalf("cluster list failed on %s active-cluster: %v", name, err)
			}
			if !strings.Contains(stdout.String(), "prod") || strings.Contains(stdout.String(), "yes") {
				t.Errorf("cluster list stdout = %q, want prod without yes", stdout.String())
			}
			if !strings.Contains(stderr.String(), "Warning:") || !strings.Contains(stderr.String(), "mooctl cluster use <cluster ref>") {
				t.Errorf("cluster list stderr = %q, want warning with cluster use hint", stderr.String())
			}
			if _, err := mooctl(t, home, home, "cluster", "status"); err == nil || !strings.Contains(err.Error(), "mooctl cluster use <cluster ref>") {
				t.Errorf("cluster status on %s active-cluster: %v, want hint", name, err)
			}
			if out, err := mooctl(t, home, home, "cluster", "use", "prod"); err != nil || out != "Active cluster: prod\n" {
				t.Errorf("cluster use recovery: %v\n%s", err, out)
			}
		})
	}
}

func TestDirFlagNeverSwitchesActiveClusterAndHandlesTrailingSlash(t *testing.T) {
	home := newHome(t)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "--key", key, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}

	insideDir := filepath.Join(home, "clusters", "default", "staging") + string(filepath.Separator)
	out, err := mooctl(t, home, home, "--key", key, "-C", insideDir, "cluster", "init", "staging")
	if err != nil {
		t.Fatalf("cluster init -C with trailing slash: %v\n%s", err, out)
	}
	if strings.Contains(out, "Active cluster:") {
		t.Errorf("cluster init -C printed active cluster switch:\n%s", out)
	}
	if cur, _ := mooctl(t, home, home, "cluster", "use"); strings.TrimSpace(cur) != "prod" {
		t.Errorf("active after init -C = %q, want prod", cur)
	}

	t.Setenv("MOOCTL_DIR", filepath.Join(home, "clusters", "default", "viaenv")+string(filepath.Separator))
	out, err = mooctl(t, home, home, "--key", key, "cluster", "init", "viaenv")
	if err != nil {
		t.Fatalf("cluster init with MOOCTL_DIR: %v\n%s", err, out)
	}
	if strings.Contains(out, "Active cluster:") {
		t.Errorf("cluster init with MOOCTL_DIR printed active cluster switch:\n%s", out)
	}
	os.Unsetenv("MOOCTL_DIR")
	os.Unsetenv("MOOCTL_KEY")
	os.Unsetenv("MOOCTL_KEY_FILE")
	os.Unsetenv("MOOCTL_SECRETS")
	if cur, _ := mooctl(t, home, home, "cluster", "use"); strings.TrimSpace(cur) != "prod" {
		t.Errorf("active after init MOOCTL_DIR = %q, want prod", cur)
	}

	remote := filepath.Join(t.TempDir(), "staging.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	if out, err := mooctl(t, home, home, "-c", "staging", "cluster", "remote", remote); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	other := newHome(t)
	otherKey := sshKey(t, other)
	if out, err := mooctl(t, other, other, "--key", otherKey, "cluster", "init", "keep"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	cloneDir := filepath.Join(other, "clusters", "default", "staging") + string(filepath.Separator)
	out, err = mooctl(t, other, other, "-C", cloneDir, "cluster", "clone", "staging", remote)
	if err != nil {
		t.Fatalf("cluster clone -C with trailing slash: %v\n%s", err, out)
	}
	if strings.Contains(out, "Active cluster:") {
		t.Errorf("cluster clone -C printed active cluster switch:\n%s", out)
	}
	if cur, _ := mooctl(t, other, other, "cluster", "use"); strings.TrimSpace(cur) != "keep" {
		t.Errorf("active after clone -C = %q, want keep", cur)
	}

	c := newFakeCluster(t)
	prodTrailing := filepath.Join(home, "clusters", "default", "prod") + string(filepath.Separator)
	out, err = typing(t, c, home, []string{"prod"}, "-C", prodTrailing, "cluster", "remove", "prod")
	if err != nil {
		t.Fatalf("cluster remove -C with trailing slash: %v\n%s", err, out)
	}
	if !strings.Contains(out, "Active cluster: none\n") {
		t.Errorf("cluster remove -C trailing slash did not clear active cluster:\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(home, "active-cluster")); !os.IsNotExist(err) {
		t.Errorf("active-cluster remained after removing prod with trailing slash: %v", err)
	}

	if out, err := mooctl(t, home, home, "cluster", "use", "staging"); err != nil || out != "Active cluster: staging\n" {
		t.Fatalf("cluster use staging: %v\n%s", err, out)
	}
	t.Chdir(home)
	out, err = typing(t, c, home, []string{"staging"}, "-C", "./clusters/default/staging/", "cluster", "remove", "staging")
	if err != nil {
		t.Fatalf("cluster remove -C relative trailing slash: %v\n%s", err, out)
	}
	if !strings.Contains(out, "Active cluster: none\n") {
		t.Errorf("cluster remove -C relative trailing slash did not clear active cluster:\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(home, "active-cluster")); !os.IsNotExist(err) {
		t.Errorf("active-cluster remained after removing staging with relative -C: %v", err)
	}
}

func TestFailedInitAndCloneKeepActiveCluster(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "--key", key, "cluster", "init", "keep"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if _, err := mooctl(t, home, home, "cluster", "init", "broken", "--acme-server", "not-a-url"); err == nil {
		t.Fatal("init with invalid acme-server succeeded")
	}
	if _, err := mooctl(t, home, home, "cluster", "clone", "broken", filepath.Join(home, "no-such-remote")); err == nil {
		t.Fatal("clone of missing remote succeeded")
	}
	if cur, err := mooctl(t, home, home, "cluster", "use"); err != nil || strings.TrimSpace(cur) != "keep" {
		t.Errorf("active after failed init/clone = %q, %v; want keep", cur, err)
	}
}

func TestActiveClusterSetAndClearAreRaceFree(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	env := Env{Home: home, Root: filepath.Join(home, "clusters"), Dir: home}
	prod, err := clusterdir.ParseRef("prod")
	if err != nil {
		t.Fatal(err)
	}
	other, err := clusterdir.ParseRef("other")
	if err != nil {
		t.Fatal(err)
	}
	for range 100 {
		if err := setActiveCluster(env, prod); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		var clearErr, setErr error
		go func() {
			defer wg.Done()
			_, clearErr = clearActiveCluster(env, prod)
		}()
		go func() {
			defer wg.Done()
			setErr = setActiveCluster(env, other)
		}()
		wg.Wait()
		if clearErr != nil || setErr != nil {
			t.Fatalf("concurrent active-cluster update: clear=%v set=%v", clearErr, setErr)
		}
		got, err := activeCluster(env)
		if err != nil || got != "other" {
			t.Fatalf("active cluster after concurrent clear(prod) + set(other) = %q, %v; want other", got, err)
		}
	}
}

func TestClearActiveClusterSkipsLockWhenInactive(t *testing.T) {
	t.Parallel()
	home := newHome(t)
	env := Env{Home: home, Root: filepath.Join(home, "clusters"), Dir: home}
	prod, err := clusterdir.ParseRef("prod")
	if err != nil {
		t.Fatal(err)
	}
	if os.Getuid() != 0 {
		if err := os.Chmod(home, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(home, 0o755) })
	}
	cleared, err := clearActiveCluster(env, prod)
	if err != nil || cleared {
		t.Fatalf("clearActiveCluster on absent active-cluster in read-only home = %t, %v; want false, nil", cleared, err)
	}
	if _, err := os.Stat(filepath.Join(home, "active-cluster.lock")); !os.IsNotExist(err) {
		t.Errorf("active-cluster.lock created unnecessarily: %v", err)
	}
}

func TestActiveClusterSetAndClearAcrossProcesses(t *testing.T) {
	if role := os.Getenv("MOOCTL_TEST_ACTIVE_LOCK_ROLE"); role != "" {
		home := os.Getenv("MOOCTL_TEST_ACTIVE_LOCK_HOME")
		env := Env{Home: home, Root: filepath.Join(home, "clusters"), Dir: home}
		ref, err := clusterdir.ParseRef(os.Getenv("MOOCTL_TEST_ACTIVE_LOCK_REF"))
		if err != nil {
			t.Fatal(err)
		}
		switch role {
		case "clear":
			if _, err := clearActiveCluster(env, ref); err != nil {
				t.Fatal(err)
			}
		case "set":
			if err := setActiveCluster(env, ref); err != nil {
				t.Fatal(err)
			}
		}
		return
	}
	t.Parallel()
	home := newHome(t)
	env := Env{Home: home, Root: filepath.Join(home, "clusters"), Dir: home}
	prod, err := clusterdir.ParseRef("prod")
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for range 20 {
		if err := setActiveCluster(env, prod); err != nil {
			t.Fatal(err)
		}
		clearCmd := exec.Command(exe, "-test.run=^TestActiveClusterSetAndClearAcrossProcesses$")
		clearCmd.Env = append(os.Environ(), "MOOCTL_TEST_ACTIVE_LOCK_ROLE=clear", "MOOCTL_TEST_ACTIVE_LOCK_HOME="+home, "MOOCTL_TEST_ACTIVE_LOCK_REF=prod")
		setCmd := exec.Command(exe, "-test.run=^TestActiveClusterSetAndClearAcrossProcesses$")
		setCmd.Env = append(os.Environ(), "MOOCTL_TEST_ACTIVE_LOCK_ROLE=set", "MOOCTL_TEST_ACTIVE_LOCK_HOME="+home, "MOOCTL_TEST_ACTIVE_LOCK_REF=other")
		if err := clearCmd.Start(); err != nil {
			t.Fatal(err)
		}
		if err := setCmd.Start(); err != nil {
			t.Fatal(err)
		}
		if err := clearCmd.Wait(); err != nil {
			t.Fatalf("clear subprocess failed: %v", err)
		}
		if err := setCmd.Wait(); err != nil {
			t.Fatalf("set subprocess failed: %v", err)
		}
		got, err := activeCluster(env)
		if err != nil || got != "other" {
			t.Fatalf("active cluster after cross-process clear(prod) + set(other) = %q, %v; want other", got, err)
		}
	}
}

func TestCommandsIgnoreDeployYamlClusterKey(t *testing.T) {
	home := newHome(t)
	key := sshKey(t, home)
	for _, ref := range []string{"staging", "prod"} {
		if out, err := mooctl(t, home, home, "--key", key, "cluster", "init", ref); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
	}
	app := t.TempDir()
	if err := os.WriteFile(filepath.Join(app, "app.yaml"), []byte("project: acme\nenvironment: main\ncluster: staging\nname: web\ncontainers: {web: {image: nginx}}\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if out, err := mooctl(t, home, app, "cluster", "status"); err != nil || !strings.Contains(out, "Cluster prod") {
		t.Errorf("cluster status: %v\n%s", err, out)
	}
	if _, err := mooctl(t, home, app, "cluster", "domain"); err == nil || !strings.Contains(err.Error(), "cluster prod has no cluster domain") {
		t.Errorf("cluster domain: %v, want prod error", err)
	}
	if _, err := mooctl(t, home, app, "cluster", "node-remove", "node1"); err == nil || !strings.Contains(err.Error(), "prod") || strings.Contains(err.Error(), "staging") {
		t.Errorf("cluster node-remove: %v, want prod error", err)
	}
	if out, err := mooctl(t, home, home, "--key", key, "-c", "prod", "secret", "init", "cluster"); err != nil {
		t.Fatalf("secret init cluster: %v\n%s", err, out)
	}
	if _, err := mooctl(t, home, app, "--key", key, "secret", "view", "cluster"); err != nil {
		t.Errorf("secret view from app dir: %v", err)
	}
	for _, args := range [][]string{{"deploy"}, {"deploy", "--remove"}, {"logs"}, {"exec", "--", "true"}} {
		if _, err := mooctl(t, home, app, args...); err == nil || !strings.Contains(err.Error(), "an app file doesn't name a cluster") {
			t.Errorf("%v with cluster in app.yaml: %v, want refusal", args, err)
		}
	}
}
