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

const (
	testZotVersion = "v2.1.23"
	testZotAMD64   = "8a6e77686bc0e7751766c49828cff6c66b115c854d350c9d936b855463f6c973"
	testZotARM64   = "931d687899cc4b1fcad4c026d2792df6132e6de1b2f329aa730dccee14ec0395"
)

func mustZotScript(t testing.TB, arch string, private netip.Addr) string {
	t.Helper()
	sum := testZotAMD64
	if arch == "arm64" {
		sum = testZotARM64
	}
	script, err := registry.ZotScript(testZotVersion, arch, sum, private)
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

func TestZotScriptUsesResolvedPinAndRefusesInvalidPins(t *testing.T) {
	customSum := strings.Repeat("a", 64)
	got, err := registry.ZotScript("v2.2.0+rc1", "arm64", customSum, netip.MustParseAddr("10.0.0.2"))
	if err != nil {
		t.Fatalf("ZotScript(custom): %v", err)
	}
	for _, want := range []string{
		"https://github.com/project-zot/zot/releases/download/v2.2.0%2Brc1/zot-linux-arm64-minimal",
		customSum + "  /usr/local/bin/zot.download",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("custom ZotScript missing %q:\n%s", want, got)
		}
	}
	for name, call := range map[string]func() (string, error){
		"empty version":         func() (string, error) { return registry.ZotScript("", "amd64", customSum, netip.MustParseAddr("10.0.0.2")) },
		"bad version":           func() (string, error) { return registry.ZotScript("v2.1.23;id", "amd64", customSum, netip.MustParseAddr("10.0.0.2")) },
		"unsupported arch":      func() (string, error) { return registry.ZotScript("v2.1.23", "riscv64", customSum, netip.MustParseAddr("10.0.0.2")) },
		"bad sha256":            func() (string, error) { return registry.ZotScript("v2.1.23", "amd64", "deadbeef", netip.MustParseAddr("10.0.0.2")) },
		"invalid addr":          func() (string, error) { return registry.ZotScript("v2.1.23", "amd64", customSum, netip.Addr{}) },
		"unspecified v4":        func() (string, error) { return registry.ZotScript("v2.1.23", "amd64", customSum, netip.MustParseAddr("0.0.0.0")) },
		"unspecified v6":        func() (string, error) { return registry.ZotScript("v2.1.23", "amd64", customSum, netip.MustParseAddr("::")) },
		"unspecified v4-mapped": func() (string, error) { return registry.ZotScript("v2.1.23", "amd64", customSum, netip.MustParseAddr("::ffff:0.0.0.0")) },
	} {
		if _, err := call(); err == nil {
			t.Errorf("ZotScript(%s) succeeded, want error", name)
		}
	}
}

func TestZotScriptFailsClosedOnChecksumMismatch(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	binDir := filepath.Join(root, "fake")
	if err := os.MkdirAll(filepath.Join(root, "usr", "local", "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	fakeCurl := "#!/bin/sh\nout=\"\"\nwhile [ $# -gt 0 ]; do\n  if [ \"$1\" = \"-o\" ]; then out=\"$2\"; shift 2; continue; fi\n  shift\ndone\nprintf 'tampered-zot-binary' > \"$out\"\n"
	if err := os.WriteFile(filepath.Join(binDir, "curl"), []byte(fakeCurl), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "systemctl"), []byte("#!/bin/sh\necho systemctl-called >&2\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	script := mustZotScript(t, "amd64", netip.MustParseAddr("10.0.0.2"))
	script = regexp.MustCompile(`(^|[\s'"])(/usr/local/bin/|/etc/)`).ReplaceAllString(script, "${1}"+root+"${2}")
	cmd := exec.Command("sh", "-c", script)
	cmd.Env = []string{"PATH=" + binDir + ":/usr/bin:/bin"}
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("ZotScript succeeded on tampered binary:\n%s", out)
	}
	if strings.Contains(string(out), "systemctl-called") {
		t.Errorf("systemctl was invoked after checksum mismatch:\n%s", out)
	}
	for _, p := range []string{"/usr/local/bin/zot", "/usr/local/bin/zot.download"} {
		if _, err := os.Stat(filepath.Join(root, p)); err == nil {
			t.Errorf("%s exists after checksum mismatch", p)
		}
	}
}

func TestZotsUninstallWaitsForARunningInstall(t *testing.T) {
	m := regexp.MustCompile(`pgrep -f '([^']+)'`).FindStringSubmatch(registry.ZotUninstallScript)
	if install := mustZotScript(t, "amd64", netip.MustParseAddr("10.0.0.2")); m == nil || !regexp.MustCompile(m[1]).MatchString(install) {
		t.Errorf("the uninstall's pgrep pattern %q doesn't match the install's command line:\n%s", m, install)
	}
}

func TestZotDeniesOverlayCIDRInServiceUnit(t *testing.T) {
	got := mustZotScript(t, "amd64", netip.MustParseAddr("10.0.0.2"))
	_, afterService, ok := strings.Cut(got, "[Service]\n")
	if !ok {
		t.Fatalf("missing [Service] section:\n%s", got)
	}
	serviceSection, _, _ := strings.Cut(afterService, "\n[Install]\n")
	if !slices.Contains(strings.Split(serviceSection, "\n"), "IPAddressDeny=10.42.0.0/16") {
		t.Errorf("[Service] lacks exact IPAddressDeny=10.42.0.0/16 line:\n%s", serviceSection)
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
		"IPAddressDeny=10.42.0.0/16",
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
	f.Add(testZotVersion, "amd64", testZotAMD64, "10.0.1.2")
	f.Add("v2.1.23+rc1", "arm64", testZotARM64, "::ffff:10.0.1.2")
	f.Add("v2.1.23", "amd64", testZotAMD64, "fd00::1")
	f.Add("v2.1.23", "amd64", testZotAMD64, "fe80::1%eth0;id")
	f.Add("v2.1.23;id", "amd64", testZotAMD64, "10.0.1.2")
	f.Add("v2.1.23", "amd64", testZotAMD64, "0.0.0.0")
	f.Fuzz(func(t *testing.T, version, arch, sum, ipStr string) {
		addr, err := netip.ParseAddr(ipStr)
		if err != nil {
			return
		}
		script, err := registry.ZotScript(version, arch, sum, addr)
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
