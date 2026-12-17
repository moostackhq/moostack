set -e
script=$(mktemp)
trap 'rm -f "$script"' EXIT
trap 'exit 143' INT TERM
curl -sfL --retry 3 --max-time 600 --speed-limit 10240 --speed-time 60 -o "$script" 'https://raw.githubusercontent.com/k3s-io/k3s/v1.37.2%2Bk3s1/install.sh'
INSTALL_K3S_VERSION='v1.37.2+k3s1' INSTALL_K3S_EXEC=server INSTALL_K3S_SKIP_START=false sh "$script"