package registry

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"strings"

	"github.com/moostackhq/moostack/internal/catalog"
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

func ZotScript(version, arch, sha256sum string, private netip.Addr) (string, error) {
	if !catalog.IsVersionKey(version) {
		return "", fmt.Errorf("zot version %q is invalid", version)
	}
	if arch != "amd64" && arch != "arm64" {
		return "", fmt.Errorf("zot architecture %q is unsupported (expected amd64 or arm64)", arch)
	}
	if !catalog.IsSHA256Hex(sha256sum) {
		return "", fmt.Errorf("zot sha256 for %s %q must be 64 lowercase hex characters", arch, sha256sum)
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
curl -sfL --retry 3 %[7]s -o /usr/local/bin/zot.download %[1]s
echo '%[2]s  /usr/local/bin/zot.download' | sha256sum -c --quiet
chmod 755 /usr/local/bin/zot.download
mv /usr/local/bin/zot.download /usr/local/bin/zot
mkdir -p /etc/moostack
chmod 755 /etc/moostack
cat > %[8]s <<'EOF'
%[3]s
EOF
chmod 644 %[8]s
cat > /etc/systemd/system/%[4]s <<'EOF'
%[5]sEOF
systemctl daemon-reload
systemctl enable %[4]s
systemctl restart %[4]s
for i in $(seq 60); do
	curl -sf --max-time 2 -o /dev/null --cacert %[9]s --cert %[10]s --key %[11]s %[6]s && exit 0
	sleep 1
done
echo %[12]s >&2
journalctl -u %[4]s -n 20 --no-pager >&2
exit 1`, sshclient.ShellQuote(zotURL), sha256sum, config, zotUnit, unit, probeURL, downloadLimits, zotConfig, ZotCACert, ZotNodeCert, ZotNodeKey, errMsg), nil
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
