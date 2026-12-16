#!/bin/sh
# Installs or updates mooctl from GitHub Releases.
set -eu

usage() {
	cat <<'EOF'
Usage: install.sh [OPTIONS]

Installs or updates mooctl from GitHub Releases.
By default, installs the latest stable release.

Options:
  --edge              Install the newest build from main
  --version <tag>     Install a specific release tag (e.g. v0.1.0)
  -h, --help          Show this help message

Environment variables:
  MOOCTL_VERSION      Release tag or "edge" (overridden by CLI flags)
  MOOCTL_RELEASE_URL  Direct base URL for release archives
  MOOCTL_INSTALL_DIR  Install directory (/usr/local/bin if writable, else ~/.local/bin)
  MOOCTL_GITHUB_URL   Repository URL (default: https://github.com/moostackhq/moostack)
EOF
}

validate_version() {
	[ "${#1}" -le 128 ] || fail "invalid version: $1"
	case "$1" in
	"" | .* | -* | */* | *..* | *[!0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz._-]*)
		fail "invalid version: $1"
		;;
	esac
}

validate_url() {
	case "$2" in
	http://* | https://*) ;;
	*) fail "invalid $1: must start with http:// or https://" ;;
	esac
}

redact_url() {
	case "$1" in
	*://*@*)
		scheme=${1%%://*}
		rest=${1#*://}
		authority=${rest%%/*}
		case "$authority" in
		*@*)
			host=${authority##*@}
			case "$rest" in
			*/*) printf '%s://%s/%s' "$scheme" "$host" "${rest#*/}" ;;
			*) printf '%s://%s' "$scheme" "$host" ;;
			esac
			;;
		*) printf '%s' "$1" ;;
		esac
		;;
	*) printf '%s' "$1" ;;
	esac
}

cleanup() {
	if [ -n "${tmp:-}" ]; then
		rm -rf -- "$tmp"
	fi
	if [ -n "${tmp_dest:-}" ]; then
		rm -f -- "$tmp_dest"
	fi
}

main() {
	mode=""
	version=""

	while [ $# -gt 0 ]; do
		case "$1" in
		--edge)
			[ "$mode" != version ] || fail "--edge and --version cannot be used together"
			mode=edge
			version=edge
			shift
			;;
		--version)
			[ $# -ge 2 ] || fail "--version requires a value"
			[ "$mode" != edge ] || fail "--edge and --version cannot be used together"
			validate_version "$2"
			mode=version
			version=$2
			shift 2
			;;
		--version=*)
			[ "$mode" != edge ] || fail "--edge and --version cannot be used together"
			val=${1#--version=}
			validate_version "$val"
			mode=version
			version=$val
			shift
			;;
		-h | --help)
			usage
			exit 0
			;;
		*)
			fail "unknown option: $1"
			;;
		esac
	done

	if [ -n "${MOOCTL_RELEASE_URL+x}" ] && [ -z "$MOOCTL_RELEASE_URL" ]; then
		fail "MOOCTL_RELEASE_URL is set but empty"
	fi
	if [ -n "${MOOCTL_GITHUB_URL+x}" ] && [ -z "$MOOCTL_GITHUB_URL" ]; then
		fail "MOOCTL_GITHUB_URL is set but empty"
	fi
	if [ -n "${MOOCTL_INSTALL_DIR+x}" ] && [ -z "$MOOCTL_INSTALL_DIR" ]; then
		fail "MOOCTL_INSTALL_DIR is set but empty"
	fi
	if [ -n "${MOOCTL_VERSION+x}" ] && [ -z "$MOOCTL_VERSION" ] && [ -z "$mode" ]; then
		fail "MOOCTL_VERSION is set but empty"
	fi
	if [ -z "$mode" ] && [ -n "${MOOCTL_VERSION:-}" ]; then
		validate_version "$MOOCTL_VERSION"
		version=$MOOCTL_VERSION
	fi

	case $(uname -s) in
	Linux) os=linux ;;
	Darwin) os=darwin ;;
	*) fail "mooctl has no build for $(uname -s)" ;;
	esac
	case $(uname -m) in
	x86_64 | amd64) arch=amd64 ;;
	aarch64 | arm64) arch=arm64 ;;
	*) fail "mooctl has no build for $(uname -m)" ;;
	esac

	if [ -n "${MOOCTL_INSTALL_DIR:-}" ]; then
		dir=$MOOCTL_INSTALL_DIR
	elif [ -w /usr/local/bin ]; then
		dir=/usr/local/bin
	elif [ -n "${HOME:-}" ]; then
		dir=$HOME/.local/bin
	else
		fail "HOME is not set and /usr/local/bin is not writable; set MOOCTL_INSTALL_DIR"
	fi
	while [ "$dir" != "/" ]; do
		case "$dir" in
		*/) dir=${dir%/} ;;
		*) break ;;
		esac
	done

	if command -v sha256sum >/dev/null 2>&1; then
		hash_tool=sha256sum
	elif command -v shasum >/dev/null 2>&1; then
		hash_tool=shasum
	else
		fail "sha256sum or shasum is required to verify the download"
	fi

	if [ -n "${MOOCTL_RELEASE_URL:-}" ]; then
		[ -z "$mode" ] || fail "MOOCTL_RELEASE_URL cannot be combined with --edge or --version"
		validate_url "MOOCTL_RELEASE_URL" "$MOOCTL_RELEASE_URL"
		url=${MOOCTL_RELEASE_URL%/}
	else
		github_url=${MOOCTL_GITHUB_URL:-https://github.com/moostackhq/moostack}
		validate_url "MOOCTL_GITHUB_URL" "$github_url"
		github_url=${github_url%/}
		if [ -n "$version" ]; then
			url="$github_url/releases/download/$version"
		else
			safe_github=$(redact_url "$github_url")
			effective=$(curl -fsSLg --connect-timeout 30 --max-time 60 -o /dev/null -w '%{url_effective}' -- "$github_url/releases/latest") \
				|| fail "could not resolve latest stable release (try --edge for the newest build from main)"
			case "$effective" in
			*/releases/tag/*)
				tag=${effective##*/releases/tag/}
				tag=${tag%%[?#]*}
				tag=${tag%/}
				validate_version "$tag"
				;;
			*)
				fail "no stable release found at $safe_github/releases/latest (try --edge for the newest build from main)"
				;;
			esac
			url="$github_url/releases/download/$tag"
		fi
	fi

	safe_url=$(redact_url "$url")
	archive=mooctl-$os-$arch.tar.gz
	tmp=$(mktemp -d)
	tmp_dest=""
	trap cleanup EXIT
	trap 'cleanup; trap - INT; kill -INT $$' INT
	trap 'cleanup; trap - TERM; kill -TERM $$' TERM

	curl -fsSLg --connect-timeout 30 --max-time 300 --speed-limit 1024 --speed-time 30 -o "$tmp/$archive" -- "$url/$archive" \
		|| fail "downloading $safe_url/$archive failed"
	curl -fsSLg --connect-timeout 30 --max-time 60 -o "$tmp/sha256sums.txt" -- "$url/sha256sums.txt" \
		|| fail "downloading $safe_url/sha256sums.txt failed"

	want=$(awk -v f="$archive" 'NF == 2 && $2 == f { print $1; exit }' "$tmp/sha256sums.txt")
	[ -n "$want" ] || fail "sha256sums.txt has no checksum of $archive"
	if [ "$hash_tool" = sha256sum ]; then
		sum_out=$(sha256sum -- "$tmp/$archive") || fail "computing checksum of $archive failed"
	else
		sum_out=$(shasum -a 256 -- "$tmp/$archive") || fail "computing checksum of $archive failed"
	fi
	got=$(printf '%s\n' "$sum_out" | awk '{ print $1; exit }')
	[ "$got" = "$want" ] || fail "$archive doesn't match its checksum"

	tar -C "$tmp" -xzf "$tmp/$archive" mooctl
	mkdir -p -- "$dir"
	tmp_dest=$(mktemp -- "$dir/.mooctl.tmp.XXXXXX")
	cp -- "$tmp/mooctl" "$tmp_dest"
	chmod 0755 -- "$tmp_dest"
	mv -f -- "$tmp_dest" "$dir/mooctl"
	tmp_dest=""
	echo "Installed mooctl in $dir"

	case :${PATH:-}: in
	*:"$dir":*) ;;
	*) echo "$dir isn't in PATH" ;;
	esac
}

fail() {
	echo "install.sh: $1" >&2
	exit 1
}

main "$@"
