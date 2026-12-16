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

func TestZotsScriptsParse(t *testing.T) {
	scripts := map[string]string{
		"zot":       registry.ZotScript("amd64", netip.MustParseAddr("10.0.0.2")),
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
	got := registry.ZotScript("amd64", netip.MustParseAddr("10.0.0.2"))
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
	got := registry.ZotScript("amd64", netip.MustParseAddr("10.0.0.2"))
	if want := "curl -sfL --retry 3 --max-time 600 --speed-limit 10240 --speed-time 60 -o /usr/local/bin/zot.download "; !strings.Contains(got, want) {
		t.Errorf("lacks %s:\n%s", want, got)
	}
}

func TestZotListensOnTheRegistrysPortAtThePrivateAddress(t *testing.T) {
	got := registry.ZotScript("amd64", netip.MustParseAddr("10.0.0.2"))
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
	mapped := registry.ZotScript("arm64", netip.MustParseAddr("::ffff:10.0.0.2"))
	if !strings.Contains(mapped, `"address":"10.0.0.2"`) || !strings.Contains(mapped, "'https://10.0.0.2:5000/v2/'") || !strings.Contains(mapped, "zot-linux-arm64-minimal") {
		t.Errorf("arm64 4-in-6 script mismatch:\n%s", mapped)
	}
	zoned := registry.ZotScript("amd64", netip.MustParseAddr("fe80::1%eth0;id"))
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
	got := registry.ZotScript("amd64", netip.MustParseAddr("10.0.0.2"))
	if !strings.HasPrefix(got, "set -e\ncurl ") {
		t.Errorf("the script starts:\n%s", got)
	}
}

func TestZotsUninstallWaitsForARunningInstall(t *testing.T) {
	m := regexp.MustCompile(`pgrep -f '([^']+)'`).FindStringSubmatch(registry.ZotUninstallScript)
	if install := registry.ZotScript("amd64", netip.MustParseAddr("10.0.0.2")); m == nil || !regexp.MustCompile(m[1]).MatchString(install) {
		t.Errorf("the uninstall's pgrep pattern %q doesn't match the install's command line:\n%s", m, install)
	}
}

func TestZotDeniesOverlayCIDRInServiceUnit(t *testing.T) {
	got := registry.ZotScript("amd64", netip.MustParseAddr("10.0.0.2"))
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
	got := registry.ZotScript("amd64", netip.MustParseAddr("10.0.0.2"))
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
	got := registry.ZotScript("amd64", netip.MustParseAddr("10.0.0.2"))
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
	f.Add("amd64", "10.0.1.2")
	f.Add("arm64", "::ffff:10.0.1.2")
	f.Add("amd64", "fd00::1")
	f.Add("amd64", "fe80::1%eth0;id")
	f.Fuzz(func(t *testing.T, arch, ipStr string) {
		addr, err := netip.ParseAddr(ipStr)
		if err != nil {
			return
		}
		if arch != "amd64" && arch != "arm64" {
			return
		}
		script := registry.ZotScript(arch, addr)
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
