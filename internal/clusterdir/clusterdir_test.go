package clusterdir_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	mathrand "math/rand/v2"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/clusterdir"
)

var defaultTestEngine = clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"}

func TestParseRef(t *testing.T) {
	for in, want := range map[string]clusterdir.Ref{
		"prod":      {Prefix: "default", Name: "prod"},
		"acme/prod": {Prefix: "acme", Name: "prod"},
		"default/x": {Prefix: "default", Name: "x"},
	} {
		got, err := clusterdir.ParseRef(in)
		if err != nil || got != want {
			t.Errorf("ParseRef(%q) = %v, %v, want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"", "a/b/c", "/prod", "acme/", "Acme/prod", "acme/-prod", "acme/pr_od", "../prod"} {
		if _, err := clusterdir.ParseRef(in); err == nil {
			t.Errorf("ParseRef(%q) took it", in)
		}
	}
}

func TestRefStringAndDir(t *testing.T) {
	bare, _ := clusterdir.ParseRef("prod")
	full, _ := clusterdir.ParseRef("acme/prod")
	if bare.String() != "prod" || full.String() != "acme/prod" {
		t.Errorf("String: %q, %q", bare, full)
	}
	if got := bare.Dir("/r"); got != filepath.Join("/r", "default", "prod") {
		t.Errorf("Dir = %s", got)
	}
	if got := full.Dir("/r"); got != filepath.Join("/r", "acme", "prod") {
		t.Errorf("Dir = %s", got)
	}
}

func TestRootIsUnderTheUserConfigDir(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", "/cfg")
	t.Setenv("HOME", "/home/op")
	root, err := clusterdir.Root()
	if err != nil {
		t.Fatal(err)
	}
	if root != "/cfg/moostack/clusters" && root != "/home/op/Library/Application Support/moostack/clusters" {
		t.Errorf("Root = %s", root)
	}
}

func hostKey(t testing.TB) ssh.PublicKey {
	t.Helper()
	k, _, _, _, err := ssh.ParseAuthorizedKey([]byte("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIGbHmd8BqC8tF5oS4yqF0g6z5gzK9g3s0aFZ7y2H8U5c"))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestNodesRoundTripControlPlaneFirst(t *testing.T) {
	path := filepath.Join(t.TempDir(), "default", "prod")
	d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", Engine: defaultTestEngine})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", Engine: clusterdir.Engine{Type: "k3s", Version: "v1"}}); !errors.Is(err, clusterdir.ErrExists) {
		t.Errorf("a second Init: %v", err)
	}
	if _, ok, err := d.ControlPlane(); ok || err != nil {
		t.Errorf("an empty cluster has a control plane: %v", err)
	}
	key := hostKey(t)
	nodes := []clusterdir.Node{
		{Name: "node10", Target: "op@h10", HostKey: key, PrivateAddress: netip.MustParseAddr("10.0.0.10"), Interface: "ens10", Architecture: "arm64", MemoryMiB: 3900},
		{Name: "node2", Target: "h2", HostKey: key, PrivateAddress: netip.MustParseAddr("10.0.0.3"), Interface: "ens10", PublicAddress: netip.MustParseAddr("192.0.2.10"), Architecture: "amd64", MemoryMiB: 16000},
		{Name: "node3", Target: "h3", HostKey: key, PrivateAddress: netip.MustParseAddr("10.0.0.2"), Interface: "ens10", Architecture: "amd64", MemoryMiB: 1966, ControlPlane: true},
	}
	for _, n := range nodes {
		if err := d.WriteNode(n); err != nil {
			t.Fatal(err)
		}
	}
	d, err = clusterdir.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := d.Nodes()
	if err != nil {
		t.Fatal(err)
	}
	order := []string{"node3", "node2", "node10"}
	for i, n := range got {
		if n.Name != order[i] {
			t.Errorf("node %d = %s, want %s", i, n.Name, order[i])
		}
	}
	if n2, err := d.Node("node2"); err != nil || n2.PublicAddress != netip.MustParseAddr("192.0.2.10") || got[0].PublicAddress.IsValid() {
		t.Errorf("node2's public address = %v, %v; node3's = %v", n2.PublicAddress, err, got[0].PublicAddress)
	}
	cp, ok, _ := d.ControlPlane()
	if !ok || cp.Name != "node3" || cp.PrivateAddress != netip.MustParseAddr("10.0.0.2") || !cp.ControlPlane || string(cp.HostKey.Marshal()) != string(key.Marshal()) {
		t.Errorf("control plane = %+v", cp)
	}
	if err := d.RemoveNode("node2"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Node("node2"); err == nil {
		t.Error("a removed node is still there")
	}
}

func TestOpenRefusesAnUnknownField(t *testing.T) {
	path := t.TempDir()
	d, err := clusterdir.Init(filepath.Join(path, "c"), clusterdir.Cluster{Ref: "c", Engine: defaultTestEngine})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(d.Path, clusterdir.FileName), []byte("version: \"1.0\"\nref: c\nengine:\n  type: k3s\n  version: v1\nrelease: x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := clusterdir.Open(d.Path); err == nil {
		t.Error("an unknown field was taken")
	}
}

func TestInitRefusesADirectoryMadeMeanwhileAndLeavesIt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "acme", "prod")
	os.MkdirAll(path, 0o755)
	os.WriteFile(filepath.Join(path, "keep"), []byte("x"), 0o644)
	if _, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "acme/prod", Engine: clusterdir.Engine{Type: "k3s", Version: "v1"}}); !errors.Is(err, clusterdir.ErrExists) {
		t.Errorf("Init = %v", err)
	}
	if _, err := os.Stat(filepath.Join(path, "keep")); err != nil {
		t.Error("Init touched the directory it refused")
	}
}

func TestStateRefusesBadNodeNamesAndLinks(t *testing.T) {
	path := filepath.Join(t.TempDir(), "c")
	d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "c", Engine: clusterdir.Engine{Type: "k3s", Version: "v1"}})
	if err != nil {
		t.Fatal(err)
	}
	keyStr := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(hostKey(t))))
	badState := "version: \"1.0\"\nengine:\n  type: k3s\n  version: v1\nnodes:\n  Bad_Name:\n    target: root@x\n    host_key: " + keyStr + "\n    private_address: 10.0.0.1\n"
	if err := os.WriteFile(filepath.Join(path, clusterdir.StateFileName), []byte(badState), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Nodes(); err == nil {
		t.Error("a state file with a bad node name was taken")
	}
	os.Remove(filepath.Join(path, clusterdir.StateFileName))
	other := filepath.Join(t.TempDir(), "elsewhere.yaml")
	os.WriteFile(other, []byte(badState), 0o644)
	if err := os.Symlink(other, filepath.Join(path, clusterdir.StateFileName)); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Nodes(); err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Errorf("Nodes with symlinked state = %v", err)
	}
}

func TestWriteFileReplacesWholeAndLeavesNoTemporaryFile(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "f")
	os.WriteFile(p, []byte("old"), 0o644)
	if err := clusterdir.WriteFile(p, []byte("new")); err != nil {
		t.Fatal(err)
	}
	if data, _ := os.ReadFile(p); string(data) != "new" {
		t.Errorf("f = %q", data)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Errorf("left %d files", len(entries))
	}
	if err := clusterdir.WriteFile(filepath.Join(dir, "missing", "f"), []byte("x")); err == nil {
		t.Error("a write into a missing directory passed")
	}
}

func TestConcurrentWritesLeaveOneWholeFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "default-cluster")
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			clusterdir.WriteFile(path, []byte(strings.Repeat(string(rune('a'+i)), 4096)))
		}()
	}
	wg.Wait()
	data, err := os.ReadFile(path)
	if err != nil || len(data) != 4096 || strings.Count(string(data), string(data[0])) != 4096 {
		t.Errorf("the file holds %d bytes, mixed: %v", len(data), err)
	}
	if entries, _ := os.ReadDir(filepath.Dir(path)); len(entries) != 1 {
		t.Errorf("left: %v", entries)
	}
}

// authority is a new certificate authority's certificate, in PEM.
func authority(t testing.TB) string {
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
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func TestTheACMEServerAndItsAuthorityRoundTrip(t *testing.T) {
	ca := authority(t) + authority(t)
	path := filepath.Join(t.TempDir(), "c")
	want := clusterdir.Cluster{
		Ref:    "c",
		Engine: defaultTestEngine,
		ACME: clusterdir.ACME{
			Email:  "ops@example.com",
			Server: "https://192.0.2.2:14000/dir",
			CA:     ca,
		},
	}
	if _, err := clusterdir.Init(path, want); err != nil {
		t.Fatal(err)
	}
	d, err := clusterdir.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if !d.Cluster.Equal(want) {
		t.Errorf("the cluster reads back as %+v, want %+v", d.Cluster, want)
	}
	file, err := os.ReadFile(filepath.Join(path, clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(file), "acme:\n") || !strings.Contains(string(file), "  server: https://192.0.2.2:14000/dir\n") || !strings.Contains(string(file), "  ca: |\n") {
		t.Errorf("the cluster file doesn't hold the server and its authority under acme:\n%s", file)
	}
}

func TestAClusterWithoutAnACMEServerWritesNoKeyForIt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "c")
	if _, err := clusterdir.Init(path, clusterdir.Cluster{
		Ref:    "c",
		Engine: defaultTestEngine,
		ACME:   clusterdir.ACME{Email: "ops@example.com"},
	}); err != nil {
		t.Fatal(err)
	}
	file, err := os.ReadFile(filepath.Join(path, clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	if want := "version: \"1.0\"\nref: c\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nacme:\n  email: ops@example.com\n"; string(file) != want {
		t.Errorf("the cluster file is %q, want %q", file, want)
	}
}

func TestAnACMEServerOrAuthorityThatCannotBeUsedIsRefused(t *testing.T) {
	ca := authority(t)
	for name, c := range map[string]struct {
		server, ca, want string
	}{
		"an authority without a server":                              {"", ca, "acme: ca is set without server"},
		"a server over plain HTTP":                                   {"http://acme.example.com/dir", "", `acme: server: "http://acme.example.com/dir" isn't a URL that starts https:// and holds only printable ASCII`},
		"a server that is no URL":                                    {"acme.example.com/dir", "", `acme: server: "acme.example.com/dir" isn't a URL that starts https:// and holds only printable ASCII`},
		"a server without a host":                                    {"https:///dir", "", `acme: server: "https:///dir" names no host`},
		"a server with a user":                                       {"https://user:secret@acme.example.com/dir", "", "acme: server: the URL holds an @, which isn't taken"},
		"a server with a password that is no URL":                    {"https://user:secret@acme example.com/dir", "", "acme: server: the URL holds an @, which isn't taken"},
		"a server with a space in its path":                          {"https://acme.example.com/a b", "", `acme: server: "https://acme.example.com/a b" isn't a URL that starts https:// and holds only printable ASCII`},
		"an authority with text before it":                           {"https://acme.example.com/dir", "# a comment\n" + ca, "acme: ca: text that isn't a certificate in PEM"},
		"an authority with text between":                             {"https://acme.example.com/dir", ca + "junk\n" + ca, "acme: ca: text that isn't a certificate in PEM"},
		"a server with a line break":                                 {"https://acme.example.com/dir\nx: y", "", "isn't a URL that starts https:// and holds only printable ASCII"},
		"an authority that is no PEM":                                {"https://acme.example.com/dir", "not a certificate\n", "acme: ca: text that isn't a certificate in PEM"},
		"an authority with text after it":                            {"https://acme.example.com/dir", ca + "trailing\n", "acme: ca: text that isn't a certificate in PEM"},
		"an authority with a damaged certificate before a whole one": {"https://acme.example.com/dir", strings.Replace(ca, "\n", "\n!", 1) + ca, "acme: ca: a block of PEM that isn't whole"},
		"an authority with an unfinished block":                      {"https://acme.example.com/dir", "-----BEGIN CERTIFICATE-----\nAAAA\n" + ca, "acme: ca: a block of PEM that isn't whole"},
		"an authority with a header":                                 {"https://acme.example.com/dir", strings.Replace(ca, "\n", "\nComment: text\n\n", 1), "acme: ca: a certificate with headers"},
		"an authority whose block's type holds an escape":            {"https://acme.example.com/dir", "-----BEGIN \x1b[31mEVIL-----\nAAAA\n-----END \x1b[31mEVIL-----\n", `acme: ca: a "\x1b[31mEVIL" where a CERTIFICATE belongs`},
		"a text over the read limit":                                 {"https://acme.example.com/dir", strings.Repeat("\n", 4*(64<<10)) + ca, "acme: ca: more than 256 KiB of text"},
		"a server over its length":                                   {"https://acme.example.com/" + strings.Repeat("a", 2048), "", "acme: server: the URL is longer than 2048 bytes"},
		"an authority over the size limit":                           {"https://acme.example.com/dir", strings.Repeat(ca, 1+(64<<10)/len(ca)), "acme: ca: more than 64 KiB of certificates"},
		"an authority over the size limit once written in lines":     {"https://acme.example.com/dir", strings.Repeat(oneLine(ca), (64<<10)/len(oneLine(ca))), "acme: ca: more than 64 KiB of certificates"},
		"a server with a letter beyond ASCII":                        {"https://acmé.example.com/dir", "", "isn't a URL that starts https:// and holds only printable ASCII"},
		"an authority that is empty lines":                           {"https://acme.example.com/dir", "\n\n", "acme: ca: no certificate in PEM"},
		"a server with its scheme in capitals":                       {"HTTPS://acme.example.com/dir", "", "isn't a URL that starts https:// and holds only printable ASCII"},
		"an authority that is a key":                                 {"https://acme.example.com/dir", "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n", "acme: ca: a \"PRIVATE KEY\" where a CERTIFICATE belongs"},
		"an authority that doesn't parse":                            {"https://acme.example.com/dir", "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n", "acme: ca: "},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "c")
			cluster := clusterdir.Cluster{
				Ref:    "c",
				Engine: defaultTestEngine,
				ACME:   clusterdir.ACME{Server: c.server, CA: c.ca},
			}
			_, err := clusterdir.Init(path, cluster)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("Init: %v, want an error holding %q", err, c.want)
			}
			if err != nil && strings.Contains(err.Error(), "secret") {
				t.Errorf("the refusal repeats the password: %v", err)
			}
			if _, statErr := os.Lstat(path); !errors.Is(statErr, os.ErrNotExist) {
				t.Errorf("the refused cluster's directory is there: %v", statErr)
			}

			d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "c", Engine: defaultTestEngine})
			if err != nil {
				t.Fatal(err)
			}
			acmeMap := map[string]string{}
			if c.server != "" {
				acmeMap["server"] = c.server
			}
			if c.ca != "" {
				acmeMap["ca"] = c.ca
			}
			data, err := yaml.Marshal(map[string]any{
				"version": "1.0",
				"ref":     "c",
				"engine":  map[string]string{"type": "k3s", "version": "v1.37.2+k3s1"},
				"acme":    acmeMap,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(d.Path, clusterdir.FileName), data, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := clusterdir.Open(path); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("Open: %v, want an error holding %q", err, c.want)
			}
		})
	}
}

func FuzzACMEServerAndAuthority(f *testing.F) {
	ca := authority(f)
	for _, seed := range [][2]string{
		{"", ""}, {"https://acme.example.com/dir", ""}, {"https://192.0.2.2:14000/dir", ca}, {"https://[2001:db8::1]/dir", ca + ca},
		{"http://acme.example.com/dir", ""}, {"https://user:secret@acme.example.com/", ""}, {"https://acme.example.com/dir\nx: y", ""},
		{"https://acme.example.com/\u0085", ""}, {"https:// acme", ""}, {"", ca}, {"https://acme.example.com/dir", "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"},
		{"https://acme.example.com/dir", ca + "x"}, {"https://acme.example.com/a b", ""}, {"https://u:p@acme example.com/", ""}, {"https://acme.example.com/dir", "x\n" + ca}, {"HTTPS://ACME.example.com", ""}, {"https://acme.example.com/#a\"'", ""},
	} {
		f.Add(seed[0], seed[1])
	}
	f.Fuzz(func(t *testing.T, server, ca string) {
		c := clusterdir.Cluster{Ref: "c", Engine: defaultTestEngine, ACME: clusterdir.ACME{Server: server, CA: ca}}
		path := filepath.Join(t.TempDir(), "c")
		made, err := clusterdir.Init(path, c)
		if err != nil {
			if at := strings.LastIndex(server, "@"); at > 3 && strings.Contains(err.Error(), server[:at]) {
				t.Fatalf("the refusal of the server %q repeats what is before its @: %v", server, err)
			}
			return
		}
		if server == "" {
			if ca != "" {
				t.Fatalf("an authority %q was taken without a server", ca)
			}
			return
		}
		if !strings.HasPrefix(server, "https://") || strings.Contains(server, "@") {
			t.Fatalf("the server %q was taken", server)
		}
		for _, b := range []byte(server) {
			if b < '!' || b > '~' {
				t.Fatalf("the server %q was taken with the byte %#x, which isn't printable ASCII", server, b)
			}
		}
		if got, want := strings.Count(ca, "-----BEGIN "), strings.Count(ca, "-----END CERTIFICATE-----"); got != want || (ca != "" && got == 0) {
			t.Fatalf("the authority %q was taken, with %d blocks begun and %d certificates ended", ca, got, want)
		}
		if made.Cluster.ACME.Server != server || strings.Count(made.Cluster.ACME.CA, "-----BEGIN CERTIFICATE-----\n") != strings.Count(ca, "-----BEGIN ") {
			t.Fatalf("Init holds the server %q and the authority %q of %q and %q", made.Cluster.ACME.Server, made.Cluster.ACME.CA, server, ca)
		}
		d, err := clusterdir.Open(path)
		if err != nil {
			t.Fatalf("the cluster of the server %q and the authority %q doesn't open: %v", server, ca, err)
		}
		if !d.Cluster.Equal(made.Cluster) {
			t.Fatalf("the cluster reads back as %+v, want %+v", d.Cluster, made.Cluster)
		}
	})
}

func TestAnAuthorityWrittenByHandInAnotherFormIsReadInMooctls(t *testing.T) {
	ca := authority(t)
	path := filepath.Join(t.TempDir(), "c")
	d, err := clusterdir.Init(path, clusterdir.Cluster{
		Ref:    "c",
		Engine: defaultTestEngine,
		ACME:   clusterdir.ACME{Server: "https://acme.example.com/dir", CA: "\n" + strings.ReplaceAll(ca, "\n", "\r\n") + "\n" + ca},
	})
	if err != nil {
		t.Fatal(err)
	}
	if d.Cluster.ACME.CA != ca+ca {
		t.Errorf("Init holds the authority as %q, want %q", d.Cluster.ACME.CA, ca+ca)
	}
	file := "version: \"1.0\"\nref: c\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nacme:\n  server: https://acme.example.com/dir\n  ca: |-\n    " + strings.ReplaceAll(strings.TrimSpace(ca), "\n", "\n    ") + "\n"
	if err := os.WriteFile(filepath.Join(path, clusterdir.FileName), []byte(file), 0o644); err != nil {
		t.Fatal(err)
	}
	if d, err = clusterdir.Open(path); err != nil {
		t.Fatal(err)
	}
	if d.Cluster.ACME.CA != ca {
		t.Errorf("Open holds the authority as %q, want %q", d.Cluster.ACME.CA, ca)
	}
}

func oneLine(ca string) string {
	body := strings.TrimSuffix(strings.TrimPrefix(ca, "-----BEGIN CERTIFICATE-----\n"), "-----END CERTIFICATE-----\n")
	return "-----BEGIN CERTIFICATE-----\n" + strings.ReplaceAll(body, "\n", "") + "\n-----END CERTIFICATE-----\n"
}

func TestAnAuthorityIsTakenUpToItsBounds(t *testing.T) {
	ca := authority(t)
	most := strings.Repeat(ca, (64<<10)/len(ca))
	spaced := strings.Repeat("\n", 4*(64<<10)-len(most)) + most
	for name, text := range map[string]string{
		"the most certificates under 64 KiB":         most,
		"256 KiB of text with those certificates in": spaced,
	} {
		path := filepath.Join(t.TempDir(), "c")
		d, err := clusterdir.Init(path, clusterdir.Cluster{
			Ref:    "c",
			Engine: defaultTestEngine,
			ACME:   clusterdir.ACME{Server: "https://acme.example.com/" + strings.Repeat("a", 2048-len("https://acme.example.com/")), CA: text},
		})
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if d.Cluster.ACME.CA != most {
			t.Errorf("%s: %d bytes of certificates are held, want %d", name, len(d.Cluster.ACME.CA), len(most))
		}
		if _, err := clusterdir.Open(path); err != nil {
			t.Errorf("%s, read again: %v", name, err)
		}
	}
}

func TestSetDomainWithoutADomainLeavesTheClusterFileWithoutTheKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "c")
	d, err := clusterdir.Init(path, clusterdir.Cluster{
		Ref:    "c",
		Engine: defaultTestEngine,
		ACME:   clusterdir.ACME{Email: "ops@example.com"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, domain := range []string{"c1.example.com", "", ""} {
		if err := d.SetDomain(domain); err != nil {
			t.Fatalf("SetDomain(%q): %v", domain, err)
		}
	}
	file, err := os.ReadFile(filepath.Join(path, clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	if want := "version: \"1.0\"\nref: c\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nacme:\n  email: ops@example.com\n"; string(file) != want || d.Cluster.Domain != "" {
		t.Errorf("the cluster file is %q and the open directory's domain %q, want %q and none", file, d.Cluster.Domain, want)
	}
	again, err := clusterdir.Open(path)
	if err != nil || again.Cluster.Domain != "" {
		t.Errorf("the directory reads back with the domain %q: %v", again.Cluster.Domain, err)
	}
}

func TestTheDomainRoundTripsUnderItsKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "c")
	d, err := clusterdir.Init(path, clusterdir.Cluster{
		Ref:    "c",
		Engine: defaultTestEngine,
		ACME:   clusterdir.ACME{Email: "ops@example.com"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.SetDomain("c1.example.com"); err != nil {
		t.Fatal(err)
	}
	if d.Cluster.Domain != "c1.example.com" {
		t.Errorf("the open directory's domain is %q", d.Cluster.Domain)
	}
	file, err := os.ReadFile(filepath.Join(path, clusterdir.FileName))
	if err != nil {
		t.Fatal(err)
	}
	if want := "version: \"1.0\"\nref: c\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ndomain: c1.example.com\nacme:\n  email: ops@example.com\n"; string(file) != want {
		t.Errorf("the cluster file is %q, want %q", file, want)
	}
	again, err := clusterdir.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if again.Cluster.Domain != "c1.example.com" {
		t.Errorf("the domain reads back as %q", again.Cluster.Domain)
	}
}

var refusedDomains = map[string]struct{ domain, want string }{
	"a label in capitals":           {"C1.example.com", "isn't a host name"},
	"an underscore":                 {"c_1.example.com", "isn't a host name"},
	"a wildcard":                    {"*.example.com", "isn't a host name"},
	"a dot at its end":              {"c1.example.com.", "isn't a host name"},
	"a dot at its start":            {".example.com", "isn't a host name"},
	"an empty label":                {"c1..example.com", "isn't a host name"},
	"a label that starts a hyphen":  {"-c1.example.com", "isn't a host name"},
	"a label that ends in a hyphen": {"c1-.example.com", "isn't a host name"},
	"a label of 64 characters":      {strings.Repeat("a", 64) + ".example.com", "isn't a host name"},
	"a URL":                         {"https://c1.example.com", "isn't a host name"},
	"a port":                        {"c1.example.com:443", "isn't a host name"},
	"a space":                       {"c1 example.com", "isn't a host name"},
	"a line break":                  {"c1.example.com\nemail: x", "isn't a host name"},
	"a backtick":                    {"c1.example.com`)", "isn't a host name"},
	"a letter beyond ASCII":         {"é.example.com", "isn't a host name"},
	"an address":                    {"192.0.2.10", "isn't a host name"},
	"a last label of digits":        {"example.123", "isn't a host name"},
	"two labels of digits":          {"10.1", "isn't a host name"},
	"a last label that is zero":     {"c1.example.0", "isn't a host name"},
	"more than a host name's 253":   {strings.Repeat("a.", 4096) + "com", "a domain of 8195 characters isn't a host name"},
	"no room for console. in front": {strings.Repeat(strings.Repeat("a", 49)+".", 4) + strings.Repeat("a", 46), "leaves no room for console. in front of it"},
}

func TestADomainThatIsNoHostNameOrLeavesNoRoomForTheConsoleIsRefused(t *testing.T) {
	for name, c := range refusedDomains {
		t.Run(name, func(t *testing.T) {
			if err := clusterdir.CheckDomain(c.domain); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("CheckDomain: %v, want an error holding %q", err, c.want)
			}
			path := filepath.Join(t.TempDir(), "c")
			d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "c", Engine: defaultTestEngine})
			if err != nil {
				t.Fatal(err)
			}
			before, _ := os.ReadFile(filepath.Join(path, clusterdir.FileName))
			if err := d.SetDomain(c.domain); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("SetDomain: %v, want an error holding %q", err, c.want)
			}
			if after, _ := os.ReadFile(filepath.Join(path, clusterdir.FileName)); string(after) != string(before) || d.Cluster.Domain != "" {
				t.Errorf("the refused domain changed the cluster file to %q, and the open directory's domain to %q", after, d.Cluster.Domain)
			}

			data, err := yaml.Marshal(map[string]any{
				"version": "1.0",
				"ref":     "c",
				"engine":  map[string]string{"type": "k3s", "version": "v1.37.2+k3s1"},
				"domain":  c.domain,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(path, clusterdir.FileName), data, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := clusterdir.Open(path); err == nil || !strings.Contains(err.Error(), "domain: ") || !strings.Contains(err.Error(), c.want) {
				t.Errorf("Open: %v, want an error holding domain: and %q", err, c.want)
			}
		})
	}
}

func TestADomainIsTakenUpToItsLength(t *testing.T) {
	longest := strings.Repeat(strings.Repeat("a", 49)+".", 4) + strings.Repeat("a", 45)
	if len("console."+longest) != 253 {
		t.Fatalf("the test's longest domain makes a host of %d characters", len("console."+longest))
	}
	for _, domain := range []string{"c1.example.com", "example.com", "a-1.b.c.example.co.uk", "1c.example.com", strings.Repeat("a", 63) + ".example.com", longest} {
		if err := clusterdir.CheckDomain(domain); err != nil {
			t.Errorf("CheckDomain(%q): %v", domain, err)
		}
	}
}

func FuzzDomain(f *testing.F) {
	for _, c := range refusedDomains {
		f.Add(c.domain)
	}
	f.Add("c1.example.com")
	f.Fuzz(func(t *testing.T, domain string) {
		if clusterdir.CheckDomain(domain) != nil {
			return
		}
		host := "console." + domain
		if len(host) > 253 {
			t.Fatalf("%q is taken, and makes a host of %d characters", domain, len(host))
		}
		for _, label := range strings.Split(host, ".") {
			if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
				t.Fatalf("%q is taken with the label %q", domain, label)
			}
			for _, r := range label {
				if !('a' <= r && r <= 'z' || '0' <= r && r <= '9' || r == '-') {
					t.Fatalf("%q is taken with %q in it", domain, r)
				}
			}
		}
		if address, err := netip.ParseAddr(domain); err == nil {
			t.Fatalf("%q is taken, and is the address %s", domain, address)
		}
		cert := &x509.Certificate{DNSNames: []string{host}}
		if err := cert.VerifyHostname(host); err != nil {
			t.Fatalf("%q is taken, and a certificate can't name %s: %v", domain, host, err)
		}
	})
}

func TestADomainOverAHostNamesLengthIsRefusedWithoutBeingRepeated(t *testing.T) {
	err := clusterdir.CheckDomain(strings.Repeat("a.", 1<<19) + "com")
	if err == nil || len(err.Error()) > 100 {
		t.Errorf("CheckDomain of a megabyte: an error of %d bytes, want a short refusal", len(fmt.Sprint(err)))
	}
}

func TestSetDomainWithoutADomainThatCantWriteLeavesTheDomain(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root writes to a directory that isn't writable")
	}
	path := filepath.Join(t.TempDir(), "c")
	d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "c", Engine: defaultTestEngine})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.SetDomain("c1.example.com"); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(filepath.Join(path, clusterdir.FileName))
	if err := os.Chmod(path, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(path, 0o755) })
	if err := d.SetDomain(""); err == nil {
		t.Error("SetDomain without a domain in a directory that can't be written to: no error")
	}
	if after, _ := os.ReadFile(filepath.Join(path, clusterdir.FileName)); string(after) != string(before) || d.Cluster.Domain != "c1.example.com" {
		t.Errorf("the failed write left the file %q and the open directory's domain %q", after, d.Cluster.Domain)
	}
}

func TestSequencesOfDomainsSetAndRemovedReadBackAsTheLastOneTaken(t *testing.T) {
	choices := []string{"", "", "c1.example.com", "c2.example.com", "a.b", "C1.example.com", "c1..example.com", "192.0.2.10"}
	for seed := range uint64(20) {
		rng := mathrand.New(mathrand.NewPCG(seed, 16))
		path := filepath.Join(t.TempDir(), "c")
		d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "c", Engine: defaultTestEngine})
		if err != nil {
			t.Fatal(err)
		}
		want := ""
		for step := range 12 {
			domain := choices[rng.IntN(len(choices))]
			err := d.SetDomain(domain)
			if taken := domain == "" || clusterdir.CheckDomain(domain) == nil; taken != (err == nil) {
				t.Fatalf("seed %d, step %d: SetDomain(%q): %v", seed, step, domain, err)
			}
			if err == nil {
				want = domain
			}
			again, err := clusterdir.Open(path)
			file, _ := os.ReadFile(filepath.Join(path, clusterdir.FileName))
			if err != nil || again.Cluster.Domain != want || d.Cluster.Domain != want || strings.Contains(string(file), "domain:") != (want != "") {
				t.Fatalf("seed %d, step %d: after SetDomain(%q) the directory reads back with %q (%v), is open with %q and its file is\n%s\nwant the domain %q", seed, step, domain, again.Cluster.Domain, err, d.Cluster.Domain, file, want)
			}
		}
	}
}

func TestSetDomainThatCantWriteLeavesTheOpenDirectoryAndTheFileAsTheyWere(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root writes to a directory that isn't writable")
	}
	path := filepath.Join(t.TempDir(), "c")
	d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "c", Engine: defaultTestEngine})
	if err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(filepath.Join(path, clusterdir.FileName))
	if err := os.Chmod(path, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(path, 0o755) })
	if err := d.SetDomain("c1.example.com"); err == nil {
		t.Error("SetDomain in a directory that can't be written to: no error")
	}
	if after, _ := os.ReadFile(filepath.Join(path, clusterdir.FileName)); string(after) != string(before) || d.Cluster.Domain != "" {
		t.Errorf("the failed write left the file %q and the open directory's domain %q", after, d.Cluster.Domain)
	}
	if entries, _ := os.ReadDir(path); len(entries) != 1 {
		t.Errorf("the failed write left %d entries in the directory, want the cluster file alone", len(entries))
	}
}

func TestClusterAndStateFilesRefuseUnhashableMultiDocAndEmpty(t *testing.T) {
	validCluster := "version: \"1.0\"\nref: c\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n"
	keyStr := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(hostKey(t))))
	validState := "version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    host_key: " + keyStr + "\n    private_address: 10.0.0.1\n"
	cases := func(valid string) map[string]struct {
		content string
		want    string
	} {
		return map[string]struct {
			content string
			want    string
		}{
			"unhashable list key": {"? [a]: x\n<<: {}\n", ""},
			"unhashable map key":  {"? {a: b}: x\n<<: {}\n", ""},
			"second document":     {valid + "---\n" + valid, "more than one YAML document"},
			"trailing separator":  {valid + "---\n", "more than one YAML document"},
			"empty":               {"", "the file is empty"},
			"comment":             {"# comment\n", "the file is empty"},
		}
	}
	for name, tc := range cases(validCluster) {
		t.Run("cluster/"+name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "c")
			if err := os.MkdirAll(path, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(path, clusterdir.FileName), []byte(tc.content), 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := clusterdir.Open(path)
			if err == nil || (tc.want != "" && !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("Open(%q) = %v, want error containing %q", tc.content, err, tc.want)
			}
		})
	}
	for name, tc := range cases(validState) {
		t.Run("state/"+name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "c")
			d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "c", Engine: defaultTestEngine})
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(path, clusterdir.StateFileName), []byte(tc.content), 0o644); err != nil {
				t.Fatal(err)
			}
			_, err = d.Nodes()
			if err == nil || (tc.want != "" && !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("Nodes(%q) = %v, want error containing %q", tc.content, err, tc.want)
			}
		})
	}
}

func FuzzOpenAndState(f *testing.F) {
	keyStr := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(hostKey(f))))
	for _, seed := range [][2]string{
		{"version: \"1.0\"\nref: c\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n", "version: \"1.0\"\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    host_key: " + keyStr + "\n    private_address: 10.0.0.1\n"},
		{"version: \"1.1\"\nunknown: true\n", "version: \"1.1\"\nunknown: true\n"},
		{"? [a]: x\n<<: {}\n", "? {a: b}: x\n<<: {}\n"},
		{"ref: c\n---\nref: d\n", ""},
		{"a: &a\n  <<: *a\n", "a: &a\n  <<: *a\n"},
	} {
		f.Add([]byte(seed[0]), []byte(seed[1]))
	}
	f.Fuzz(func(t *testing.T, clusterData, stateData []byte) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, clusterdir.FileName), clusterData, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, clusterdir.StateFileName), stateData, 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err != nil {
			return
		}
		_, _, _ = d.State()
	})
}

func TestCompareNamesTotalOrderAndParseCluster(t *testing.T) {
	t.Parallel()
	names := []string{
		"node0", "node00", "node01", "node1", "node2", "node10",
		"node999999999999999999999999",
		"node-9223372036854775808", "node-1", "node1a", "node", "alpha", "worker1",
	}
	for _, a := range names {
		if c := clusterdir.CompareNames(a, a); c != 0 {
			t.Errorf("CompareNames(%q, %q) = %d, want 0", a, a, c)
		}
		for _, b := range names {
			ab := clusterdir.CompareNames(a, b)
			ba := clusterdir.CompareNames(b, a)
			if (ab < 0) != (ba > 0) || (ab == 0) != (ba == 0) || (ab == 0) != (a == b) {
				t.Errorf("antisymmetry/identity failed for (%q, %q): ab=%d ba=%d", a, b, ab, ba)
			}
			for _, c := range names {
				bc := clusterdir.CompareNames(b, c)
				ac := clusterdir.CompareNames(a, c)
				if ab < 0 && bc < 0 && ac >= 0 {
					t.Errorf("transitivity failed: %q < %q < %q but ac=%d", a, b, c, ac)
				}
			}
		}
	}
	if clusterdir.CompareNames("node2", "node10") >= 0 {
		t.Error("node2 should order before node10")
	}

	raw := []byte("version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n")
	c, err := clusterdir.ParseCluster(raw)
	if err != nil || c.Ref != "prod" {
		t.Fatalf("ParseCluster valid = (%+v, %v)", c, err)
	}
	if _, err := clusterdir.ParseCluster([]byte("version: \"9.0\"\nref: prod\n")); err == nil {
		t.Fatal("ParseCluster accepted unsupported version")
	}
}
