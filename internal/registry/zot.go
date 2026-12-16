package registry

import (
	"encoding/json"
	"fmt"
	"net/netip"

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
	zotVersion        = "v2.1.23"
	zotUnit           = "moostack-zot.service"
	zotConfig         = "/etc/moostack/zot.json"
	zotCredentialsDir = "/run/credentials/" + zotUnit
)

var zotSHA256 = map[string]string{
	"amd64": "8a6e77686bc0e7751766c49828cff6c66b115c854d350c9d936b855463f6c973",
	"arm64": "931d687899cc4b1fcad4c026d2792df6132e6de1b2f329aa730dccee14ec0395",
}

const downloadLimits = "--max-time 600 --speed-limit 10240 --speed-time 60"

func ZotScript(arch string, private netip.Addr) string {
	private = private.Unmap().WithZone("")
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
	url := fmt.Sprintf("https://github.com/project-zot/zot/releases/download/%s/zot-linux-%s-minimal", zotVersion, arch)
	probeURL := sshclient.ShellQuote("https://" + listen.String() + "/v2/")
	errMsg := sshclient.ShellQuote("zot doesn't answer at " + listen.String())
	return fmt.Sprintf(`set -e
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
exit 1`, sshclient.ShellQuote(url), zotSHA256[arch], config, zotUnit, unit, probeURL, downloadLimits, zotConfig, ZotCACert, ZotNodeCert, ZotNodeKey, errMsg)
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
