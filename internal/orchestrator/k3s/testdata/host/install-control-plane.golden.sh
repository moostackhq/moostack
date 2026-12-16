set -e
script=$(mktemp)
trap 'rm -f "$script" /usr/local/bin/k3s.download' EXIT
trap 'exit 143' INT TERM
curl -sfL --retry 3 --max-time 600 --speed-limit 10240 --speed-time 60 -o "$script" 'https://raw.githubusercontent.com/k3s-io/k3s/v1.37.2+k3s1/install.sh'
echo "ed01f89fd977bf20ac1516bbebf8370bf3ddbaa55dac8aba610956a4c78cc00b  $script" | sha256sum -c --quiet
curl -sfL --retry 3 --max-time 600 --speed-limit 10240 --speed-time 60 -o /usr/local/bin/k3s.download 'https://github.com/k3s-io/k3s/releases/download/v1.37.2%2Bk3s1/k3s'
echo "265b3ee6a3198ef14033c63ef46cbb32370d83795199fb6d1b01f21575eddbda  /usr/local/bin/k3s.download" | sha256sum -c --quiet
chmod 755 /usr/local/bin/k3s.download
mv /usr/local/bin/k3s.download /usr/local/bin/k3s
INSTALL_K3S_SKIP_DOWNLOAD=binary INSTALL_K3S_VERSION='v1.37.2+k3s1' INSTALL_K3S_EXEC=server INSTALL_K3S_SKIP_START=false sh "$script"