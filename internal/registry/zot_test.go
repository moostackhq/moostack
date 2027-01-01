package registry_test

import (
	"encoding/json"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/registry"
)

const testZotVersion = "v2.1.23"

func mustZotScript(t testing.TB, arch string, private netip.Addr) string {
	t.Helper()
	script, err := registry.ZotScript(testZotVersion, arch, private)
	if err != nil {
		t.Fatalf("ZotScript(%q, %q): %v", testZotVersion, arch, err)
	}
	return script
}

func TestZotsScriptsParse(t *testing.T) {
	scripts := map[string]string{
		"zot":       mustZotScript(t, "amd64", netip.MustParseAddr("10.0.0.2")),
		"uninstall": registry.ZotUninstallScript,
	}
	for _, sh := range []string{"sh", "bash", "dash"} {
		if _, err := exec.LookPath(sh); err != nil {
			continue
		}
		for name, script := range scripts {
			if out, err := exec.Command(sh, "-n", "-c", script).CombinedOutput(); err != nil {
				t.Errorf("%s: %s doesn't parse: %v\n%s", sh, name, err, out)
			}
		}
	}
}

func TestZotKeepsTheLastImagesAndRestarts(t *testing.T) {
	got := mustZotScript(t, "amd64", netip.MustParseAddr("10.0.0.2"))
	for _, want := range []string{`"mostRecentlyPushedCount":3`, `"patterns":["live"]`, "RestartSec=5", "StartLimitIntervalSec=0", `"readTimeout":"30m"`} {
		if !strings.Contains(got, want) {
			t.Errorf("lacks %s:\n%s", want, got)
		}
	}
}

func TestZotsUninstallDoesntWaitForItself(t *testing.T) {
	m := regexp.MustCompile(`pgrep -f '([^']+)'`).FindStringSubmatch(registry.ZotUninstallScript)
	if m == nil {
		t.Fatalf("no pgrep in\n%s", registry.ZotUninstallScript)
	}
	if regexp.MustCompile(m[1]).MatchString(registry.ZotUninstallScript) {
		t.Errorf("the script's own command line matches its pgrep pattern %q", m[1])
	}
}

func TestZotsDownloadIsBounded(t *testing.T) {
	got := mustZotScript(t, "amd64", netip.MustParseAddr("10.0.0.2"))
	if want := "curl -sfL --retry 3 --max-time 600 --speed-limit 10240 --speed-time 60 -o /usr/local/bin/zot.download "; !strings.Contains(got, want) {
		t.Errorf("lacks %s:\n%s", want, got)
	}
}

func TestZotListensOnTheRegistrysPortAtThePrivateAddress(t *testing.T) {
	got := mustZotScript(t, "amd64", netip.MustParseAddr("10.0.0.2"))
	for _, want := range []string{
		`"address":"10.0.0.2"`,
		`"port":"5000"`,
		`chmod 755 /etc/moostack`,
		`chmod 644 /etc/moostack/zot.json`,
		"systemctl enable moostack-zot.service\nsystemctl restart moostack-zot.service",
		`curl -sf --max-time 2 -o /dev/null --cacert /etc/moostack/zot/ca.crt --cert /etc/moostack/zot/node.crt --key /etc/moostack/zot/node.key 'https://10.0.0.2:5000/v2/'`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("lacks %s:\n%s", want, got)
		}
	}
	if strings.Contains(got, "http://10.0.0.2:5000") {
		t.Errorf("still probes plain HTTP:\n%s", got)
	}
	if strings.Contains(got, "systemctl enable --now") {
		t.Errorf("uses enable --now instead of enable + restart:\n%s", got)
	}
	mapped := mustZotScript(t, "arm64", netip.MustParseAddr("::ffff:10.0.0.2"))
	if !strings.Contains(mapped, `"address":"10.0.0.2"`) || !strings.Contains(mapped, "'https://10.0.0.2:5000/v2/'") || !strings.Contains(mapped, "zot-linux-arm64-minimal") {
		t.Errorf("arm64 4-in-6 script mismatch:\n%s", mapped)
	}
	zoned := mustZotScript(t, "amd64", netip.MustParseAddr("fe80::1%eth0;id"))
	if strings.Contains(zoned, ";id") {
		t.Errorf("zoned IPv6 leaked shell metacharacters:\n%s", zoned)
	}
	if out, err := exec.Command("sh", "-n", "-c", zoned).CombinedOutput(); err != nil {
		t.Errorf("zoned IPv6 script doesn't parse: %v\n%s", err, out)
	}
}

func TestAnImageIsNamedAsNodesPullIt(t *testing.T) {
	if got, want := registry.Image("shop/web", "0a1b2c"), "moostack.local/shop/web@sha256:0a1b2c"; got != want {
		t.Errorf("Image = %s, want %s", got, want)
	}
}

func TestZotsInstallStartsWithItsDownload(t *testing.T) {
	got := mustZotScript(t, "amd64", netip.MustParseAddr("10.0.0.2"))
	if !strings.HasPrefix(got, "set -e\ntrap 'rm -f /usr/local/bin/zot.download' EXIT\ntrap 'exit 143' INT TERM\ncurl ") {
		t.Errorf("the script starts:\n%s", got)
	}
}

func TestZotScriptUsesVersionAndRefusesInvalidInputs(t *testing.T) {
	got, err := registry.ZotScript("v2.2.0+rc1", "arm64", netip.MustParseAddr("10.0.0.2"))
	if err != nil {
		t.Fatalf("ZotScript(custom): %v", err)
	}
	wantURL := "https://github.com/project-zot/zot/releases/download/v2.2.0%2Brc1/zot-linux-arm64-minimal"
	if !strings.Contains(got, wantURL) {
		t.Errorf("custom ZotScript missing %q:\n%s", wantURL, got)
	}
	if strings.Contains(got, "sha256sum") {
		t.Errorf("ZotScript should not run sha256sum:\n%s", got)
	}
	for name, call := range map[string]func() (string, error){
		"empty version":         func() (string, error) { return registry.ZotScript("", "amd64", netip.MustParseAddr("10.0.0.2")) },
		"bad version":           func() (string, error) { return registry.ZotScript("v2.1.23;id", "amd64", netip.MustParseAddr("10.0.0.2")) },
		"unsupported arch":      func() (string, error) { return registry.ZotScript("v2.1.23", "riscv64", netip.MustParseAddr("10.0.0.2")) },
		"invalid addr":          func() (string, error) { return registry.ZotScript("v2.1.23", "amd64", netip.Addr{}) },
		"unspecified v4":        func() (string, error) { return registry.ZotScript("v2.1.23", "amd64", netip.MustParseAddr("0.0.0.0")) },
		"unspecified v6":        func() (string, error) { return registry.ZotScript("v2.1.23", "amd64", netip.MustParseAddr("::")) },
		"unspecified v4-mapped": func() (string, error) { return registry.ZotScript("v2.1.23", "amd64", netip.MustParseAddr("::ffff:0.0.0.0")) },
	} {
		if _, err := call(); err == nil {
			t.Errorf("ZotScript(%s) succeeded, want error", name)
		}
	}
}

func TestZotsUninstallWaitsForARunningInstall(t *testing.T) {
	m := regexp.MustCompile(`pgrep -f '([^']+)'`).FindStringSubmatch(registry.ZotUninstallScript)
	if install := mustZotScript(t, "amd64", netip.MustParseAddr("10.0.0.2")); m == nil || !regexp.MustCompile(m[1]).MatchString(install) {
		t.Errorf("the uninstall's pgrep pattern %q doesn't match the install's command line:\n%s", m, install)
	}
}

func TestZotAllowsOverlayCIDRForServer(t *testing.T) {
	got := mustZotScript(t, "amd64", netip.MustParseAddr("10.0.0.2"))
	_, afterService, ok := strings.Cut(got, "[Service]\n")
	if !ok {
		t.Fatalf("missing [Service] section:\n%s", got)
	}
	serviceSection, _, _ := strings.Cut(afterService, "\n[Install]\n")
	if slices.Contains(strings.Split(serviceSection, "\n"), "IPAddressDeny=10.42.0.0/16") {
		t.Errorf("[Service] must not set IPAddressDeny=10.42.0.0/16 (blocks server mTLS access):\n%s", serviceSection)
	}
}

func TestPushWithTransportRefusesNilAndClientConfigLoadsTLS13(t *testing.T) {
	t.Parallel()
	if _, err := registry.PushWithTransport(t.Context(), nil, registry.Name, "acme/prod/shop/web", nil, nil); err == nil {
		t.Fatal("expected PushWithTransport(nil transport) to fail closed")
	}
	pki, err := registry.GeneratePKI(netip.MustParseAddr("10.0.0.2"))
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pki.AdminTLS().ClientConfig()
	if err != nil {
		t.Fatalf("ClientConfig: %v", err)
	}
	if cfg.MinVersion != 0x0304 || len(cfg.Certificates) != 1 || cfg.RootCAs == nil {
		t.Fatalf("unexpected ClientConfig: minVersion=%x certs=%d roots=%v", cfg.MinVersion, len(cfg.Certificates), cfg.RootCAs != nil)
	}
}

func TestZotConfigEnforcesMTLSAndDefaultDenyRBAC(t *testing.T) {
	got := mustZotScript(t, "amd64", netip.MustParseAddr("10.0.0.2"))
	_, after, ok := strings.Cut(got, "cat > /etc/moostack/zot.json <<'EOF'\n")
	if !ok {
		t.Fatalf("missing zot.json heredoc:\n%s", got)
	}
	raw, _, ok := strings.Cut(after, "\nEOF\n")
	if !ok {
		t.Fatalf("unterminated zot.json heredoc:\n%s", got)
	}
	var cfg map[string]any
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatalf("invalid zot.json: %v\n%s", err, raw)
	}
	wantHTTP := map[string]any{
		"address":      "10.0.0.2",
		"port":         "5000",
		"readTimeout":  "30m",
		"writeTimeout": "30m",
		"tls": map[string]any{
			"cert":   "/run/credentials/moostack-zot.service/server.crt",
			"key":    "/run/credentials/moostack-zot.service/server.key",
			"cacert": "/run/credentials/moostack-zot.service/ca.crt",
		},
		"auth": map[string]any{
			"mtls": map[string]any{
				"identityAttributes": []any{"CommonName"},
			},
		},
		"accessControl": map[string]any{
			"repositories": map[string]any{
				"**": map[string]any{
					"policies": []any{
						map[string]any{"users": []any{"node"}, "actions": []any{"read"}},
						map[string]any{"users": []any{"admin"}, "actions": []any{"read", "create", "update", "delete"}},
					},
				},
			},
			"adminPolicy": map[string]any{
				"users":   []any{"admin"},
				"actions": []any{"read", "create", "update", "delete"},
			},
		},
	}
	if !reflect.DeepEqual(cfg["http"], wantHTTP) {
		t.Errorf("http config =\n%#v\nwant\n%#v", cfg["http"], wantHTTP)
	}
}

func TestZotServiceUnitUsesLoadCredentialAndIsolatesKeys(t *testing.T) {
	got := mustZotScript(t, "amd64", netip.MustParseAddr("10.0.0.2"))
	_, afterService, ok := strings.Cut(got, "[Service]\n")
	if !ok {
		t.Fatalf("missing [Service] section:\n%s", got)
	}
	serviceSection, _, _ := strings.Cut(afterService, "\n[Install]\n")
	lines := strings.Split(serviceSection, "\n")
	for _, want := range []string{
		"DynamicUser=yes",
		"StateDirectory=zot",
		"LoadCredential=ca.crt:/etc/moostack/zot/ca.crt",
		"LoadCredential=server.crt:/etc/moostack/zot/server.crt",
		"LoadCredential=server.key:/etc/moostack/zot/server.key",
	} {
		if !slices.Contains(lines, want) {
			t.Errorf("[Service] lacks %q:\n%s", want, serviceSection)
		}
	}
	var creds []string
	for _, line := range lines {
		if strings.HasPrefix(line, "LoadCredential=") {
			creds = append(creds, line)
		}
	}
	if len(creds) != 3 {
		t.Errorf("LoadCredential lines = %v, want exactly 3", creds)
	}
	for _, forbidden := range []string{"ca.key", "node.key", "admin.key", "node.crt", "admin.crt"} {
		if strings.Contains(serviceSection, forbidden) {
			t.Errorf("[Service] exposes %s:\n%s", forbidden, serviceSection)
		}
	}
}

func TestZotUninstallRemovesPKIDirectory(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	write := func(rel, content string, mode os.FileMode) {
		p := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
	}
	removed := []string{
		"/etc/moostack/zot.json",
		"/etc/moostack/zot/ca.crt",
		"/etc/moostack/zot/ca.key",
		"/etc/moostack/zot/server.crt",
		"/etc/moostack/zot/server.key",
		"/etc/moostack/zot/node.crt",
		"/etc/moostack/zot/node.key",
		"/etc/moostack/zot/admin.crt",
		"/etc/moostack/zot/admin.key",
		"/etc/systemd/system/moostack-zot.service",
		"/usr/local/bin/zot",
		"/usr/local/bin/zot.download",
		"/var/lib/zot/blob",
		"/var/lib/private/zot/blob",
	}
	for _, f := range removed {
		write(f, "x", 0o600)
	}
	kept := "/etc/other"
	write(kept, "keep", 0o644)
	write("/fake/systemctl", "#!/bin/sh\nexit 0\n", 0o755)
	write("/fake/pgrep", "#!/bin/sh\nexit 1\n", 0o755)

	script := regexp.MustCompile(`(^|\s)(/usr/local/bin/|/etc/|/var/lib/)`).ReplaceAllString(registry.ZotUninstallScript, "${1}"+root+"${2}")
	cmd := exec.Command("sh", "-c", script)
	cmd.Env = []string{"PATH=" + filepath.Join(root, "fake") + ":/usr/bin:/bin"}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("ZotUninstallScript failed: %v\n%s", err, out)
	}
	for _, f := range append(removed, "/etc/moostack/zot", "/etc/moostack", "/var/lib/zot", "/var/lib/private/zot") {
		if _, err := os.Stat(filepath.Join(root, f)); err == nil {
			t.Errorf("%s remained after ZotUninstallScript", f)
		}
	}
	if _, err := os.Stat(filepath.Join(root, kept)); err != nil {
		t.Errorf("%s was removed by ZotUninstallScript", kept)
	}
}

func FuzzZotScript(f *testing.F) {
	f.Add(testZotVersion, "amd64", "10.0.1.2")
	f.Add("v2.1.23+rc1", "arm64", "::ffff:10.0.1.2")
	f.Add("v2.1.23", "amd64", "fd00::1")
	f.Add("v2.1.23", "amd64", "fe80::1%eth0;id")
	f.Add("v2.1.23;id", "amd64", "10.0.1.2")
	f.Add("v2.1.23", "amd64", "0.0.0.0")
	f.Fuzz(func(t *testing.T, version, arch, ipStr string) {
		addr, err := netip.ParseAddr(ipStr)
		if err != nil {
			return
		}
		script, err := registry.ZotScript(version, arch, addr)
		if err != nil {
			return
		}
		if addr.Unmap().IsUnspecified() {
			t.Fatalf("ZotScript accepted unspecified address %s", ipStr)
		}
		if out, err := exec.Command("sh", "-n", "-c", script).CombinedOutput(); err != nil {
			t.Fatalf("accepted ZotScript failed sh -n: %v\n%s", err, out)
		}
		_, after, ok := strings.Cut(script, "cat > /etc/moostack/zot.json <<'EOF'\n")
		if !ok {
			t.Fatal("missing zot.json heredoc")
		}
		raw, _, ok := strings.Cut(after, "\nEOF\n")
		if !ok {
			t.Fatal("unterminated zot.json heredoc")
		}
		var cfg map[string]any
		if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
			t.Fatalf("invalid zot.json for %s: %v", ipStr, err)
		}
		httpCfg := cfg["http"].(map[string]any)
		if got, want := httpCfg["address"], addr.Unmap().WithZone("").String(); got != want {
			t.Errorf("http.address = %v, want %q", got, want)
		}
	})
}

func TestZotScriptRealShellFailureAndTrapCleanup(t *testing.T) {
	t.Parallel()
	for _, badVer := range []string{"../evil", "v2..1", "v2/1", "v2?x=1", "v2#frag"} {
		if _, err := registry.ZotScript(badVer, "amd64", netip.MustParseAddr("10.0.0.2")); err == nil {
			t.Errorf("ZotScript(%q) succeeded, want refusal", badVer)
		}
	}
	script, err := registry.ZotScript("v2.1.23+rc1", "amd64", netip.MustParseAddr("10.0.0.2"))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	binDir := filepath.Join(root, "bin")
	if err := os.MkdirAll(filepath.Join(root, "usr/local/bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	curlLog := filepath.Join(root, "curl.log")
	systemctlLog := filepath.Join(root, "systemctl.log")
	curlScript := "#!/bin/sh\necho \"$@\" > " + curlLog + "\nfor a in \"$@\"; do if [ \"$prev\" = -o ]; then echo partial > \"$a\"; fi; prev=\"$a\"; done\nexit 22\n"
	if err := os.WriteFile(filepath.Join(binDir, "curl"), []byte(curlScript), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "systemctl"), []byte("#!/bin/sh\necho \"$@\" > "+systemctlLog+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	rewritten := strings.ReplaceAll(script, "/usr/local/bin/zot", filepath.Join(root, "usr/local/bin/zot"))
	rewritten = strings.ReplaceAll(rewritten, "/etc/moostack", filepath.Join(root, "etc/moostack"))
	rewritten = strings.ReplaceAll(rewritten, "/etc/systemd/system", filepath.Join(root, "etc/systemd/system"))
	cmd := exec.Command("sh", "-c", rewritten)
	cmd.Env = []string{"PATH=" + binDir + ":/usr/bin:/bin"}
	if out, err := cmd.CombinedOutput(); err == nil {
		t.Fatalf("ZotScript with failing curl succeeded:\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(root, "usr/local/bin/zot.download")); !os.IsNotExist(err) {
		t.Errorf("zot.download remained after failed curl: err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "usr/local/bin/zot")); !os.IsNotExist(err) {
		t.Errorf("zot binary created after failed curl: err=%v", err)
	}
	if _, err := os.Stat(systemctlLog); !os.IsNotExist(err) {
		t.Errorf("systemctl was called despite failed curl")
	}
	logged, err := os.ReadFile(curlLog)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(logged), "https://github.com/project-zot/zot/releases/download/v2.1.23%2Brc1/zot-linux-amd64-minimal") {
		t.Errorf("curl args = %q, want %%2B-escaped release URL", string(logged))
	}
}
