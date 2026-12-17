package registry

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"strings"

	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/sshclient"
)

const Name = "moostack.local"

const Port = 5000

const KeptImages = 3

const LiveTag = "live"

func Image(repo, digest string) string {
	return Name + "/" + repo + "@sha256:" + digest
}

const (
	zotUnit           = "moostack-zot.service"
	zotConfig         = "/etc/moostack/zot.json"
	zotCredentialsDir = "/run/credentials/" + zotUnit
)

const downloadLimits = "--max-time 600 --speed-limit 10240 --speed-time 60"

func ZotScript(version, arch string, private netip.Addr) (string, error) {
	if !defaults.IsValidVersion(version) {
		return "", fmt.Errorf("zot version %q is invalid", version)
	}
	if arch != "amd64" && arch != "arm64" {
		return "", fmt.Errorf("zot architecture %q is unsupported (expected amd64 or arm64)", arch)
	}
	if !private.IsValid() {
		return "", errors.New("zot private address is invalid")
	}
	private = private.Unmap().WithZone("")
	if private.IsUnspecified() {
		return "", errors.New("zot private address must not be unspecified")
	}
	listen := netip.AddrPortFrom(private, Port)
	config, err := json.Marshal(map[string]any{
		"distSpecVersion": "1.1.1",
		"storage": map[string]any{
			"rootDirectory": "/var/lib/zot",
			"gc":            true,
			"retention": map[string]any{
				"delay": "1h",
				"policies": []any{map[string]any{
					"repositories":    []string{"**"},
					"deleteReferrers": true,
					"keepTags": []any{
						map[string]any{"patterns": []string{LiveTag}},
						map[string]any{"mostRecentlyPushedCount": KeptImages},
					},
				}},
			},
		},
		"http": map[string]any{
			"address":      private.String(),
			"port":         fmt.Sprint(Port),
			"readTimeout":  "30m",
			"writeTimeout": "30m",
			"tls": map[string]any{
				"cert":   zotCredentialsDir + "/server.crt",
				"key":    zotCredentialsDir + "/server.key",
				"cacert": zotCredentialsDir + "/ca.crt",
			},
			"auth": map[string]any{
				"mtls": map[string]any{
					"identityAttributes": []string{"CommonName"},
				},
			},
			"accessControl": map[string]any{
				"repositories": map[string]any{
					"**": map[string]any{
						"policies": []any{
							map[string]any{"users": []string{"node"}, "actions": []string{"read"}},
							map[string]any{"users": []string{"admin"}, "actions": []string{"read", "create", "update", "delete"}},
						},
					},
				},
				"adminPolicy": map[string]any{
					"users":   []string{"admin"},
					"actions": []string{"read", "create", "update", "delete"},
				},
			},
		},
		"log": map[string]any{"level": "warn"},
	})
	if err != nil {
		panic(err)
	}
	unit := `[Unit]
Description=zot, the registry of the cluster's app images
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=0

[Service]
ExecStart=/usr/local/bin/zot serve ` + zotConfig + `
DynamicUser=yes
StateDirectory=zot
IPAddressDeny=10.42.0.0/16
LoadCredential=ca.crt:` + ZotCACert + `
LoadCredential=server.crt:` + ZotServerCert + `
LoadCredential=server.key:` + ZotServerKey + `
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
`
	zotURL := fmt.Sprintf("https://github.com/project-zot/zot/releases/download/%s/zot-linux-%s-minimal", strings.ReplaceAll(url.PathEscape(version), "+", "%2B"), arch)
	probeURL := sshclient.ShellQuote("https://" + listen.String() + "/v2/")
	errMsg := sshclient.ShellQuote("zot doesn't answer at " + listen.String())
	return fmt.Sprintf(`set -e
trap 'rm -f /usr/local/bin/zot.download' EXIT
trap 'exit 143' INT TERM
curl -sfL --retry 3 %[6]s -o /usr/local/bin/zot.download %[1]s
chmod 755 /usr/local/bin/zot.download
mv /usr/local/bin/zot.download /usr/local/bin/zot
mkdir -p /etc/moostack
chmod 755 /etc/moostack
cat > %[7]s <<'EOF'
%[2]s
EOF
chmod 644 %[7]s
cat > /etc/systemd/system/%[3]s <<'EOF'
%[4]sEOF
systemctl daemon-reload
systemctl enable %[3]s
systemctl restart %[3]s
for i in $(seq 60); do
	curl -sf --max-time 2 -o /dev/null --cacert %[8]s --cert %[9]s --key %[10]s %[5]s && exit 0
	sleep 1
done
echo %[11]s >&2
journalctl -u %[3]s -n 20 --no-pager >&2
exit 1`, sshclient.ShellQuote(zotURL), config, zotUnit, unit, probeURL, downloadLimits, zotConfig, ZotCACert, ZotNodeCert, ZotNodeKey, errMsg), nil
}

const ZotUninstallScript = `for i in $(seq 60); do
	pgrep -f 'zot[.]downloa[d]' >/dev/null || break
	sleep 1
done
systemctl disable --now ` + zotUnit + ` 2>/dev/null
rm -rf /var/lib/zot /var/lib/private/zot ` + ZotDir + `
rm -f /usr/local/bin/zot /usr/local/bin/zot.downloa"d" ` + zotConfig + ` /etc/systemd/system/` + zotUnit + `
rmdir /etc/moostack 2>/dev/null
systemctl daemon-reload`
