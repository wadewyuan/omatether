#!/bin/sh
# Install omatether from a GitHub release, no package manager needed:
#
#   curl -fsSL https://raw.githubusercontent.com/wadewyuan/omatether/main/install.sh | sh
#
# Puts the binary in $PREFIX/bin and the Photon sidecar in
# $PREFIX/share/omatether/photon-sidecar, which is where the binary looks
# for it (default_sidecar_dir). Re-run it to upgrade.
#
#   OMATETHER_VERSION=0.2.0   a specific release instead of the latest
#   PREFIX=/usr/local         somewhere other than ~/.local (may need sudo)
set -eu

REPO="wadewyuan/omatether"
PREFIX="${PREFIX:-$HOME/.local}"

say() { printf '%s\n' "$*"; }
die() { printf 'omatether install: %s\n' "$*" >&2; exit 1; }

command -v curl >/dev/null 2>&1 || die "curl is required"
command -v tar >/dev/null 2>&1 || die "tar is required"

os=$(uname -s)
arch=$(uname -m)
case "$os/$arch" in
  Linux/x86_64) target=x86_64-unknown-linux-gnu ;;
  Darwin/arm64) target=aarch64-apple-darwin ;;
  Darwin/x86_64) target=x86_64-apple-darwin ;;
  *) die "no prebuilt binary for $os/$arch; build from source with
  cargo install --locked --git https://github.com/$REPO" ;;
esac

version="${OMATETHER_VERSION:-}"
if [ -z "$version" ]; then
  # The latest-release page redirects to .../tag/vX.Y.Z; no API token needed.
  url=$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/$REPO/releases/latest") \
    || die "could not reach GitHub"
  version="${url##*/v}"
  case "$version" in
    [0-9]*) ;;
    *) die "could not work out the latest version (got $url)" ;;
  esac
fi
version="${version#v}"

name="omatether-$version-$target"
base="https://github.com/$REPO/releases/download/v$version"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT INT TERM

say "Downloading omatether $version for $target"
curl -fsSL -o "$tmp/$name.tar.gz" "$base/$name.tar.gz" \
  || die "download failed: $base/$name.tar.gz"
curl -fsSL -o "$tmp/$name.tar.gz.sha256" "$base/$name.tar.gz.sha256" \
  || die "checksum download failed"

want=$(cut -d' ' -f1 "$tmp/$name.tar.gz.sha256")
if command -v sha256sum >/dev/null 2>&1; then
  got=$(sha256sum "$tmp/$name.tar.gz" | cut -d' ' -f1)
else
  got=$(shasum -a 256 "$tmp/$name.tar.gz" | cut -d' ' -f1)
fi
[ "$want" = "$got" ] || die "checksum mismatch: expected $want, got $got"

tar -xzf "$tmp/$name.tar.gz" -C "$tmp"

bindir="$PREFIX/bin"
sidecar="$PREFIX/share/omatether/photon-sidecar"
mkdir -p "$bindir" "$sidecar"

# Write beside, then rename: replacing a running binary in place can crash
# the service that is executing it.
cp "$tmp/$name/omatether" "$bindir/.omatether.new"
chmod 755 "$bindir/.omatether.new"
mv -f "$bindir/.omatether.new" "$bindir/omatether"

rm -rf "$sidecar"
mkdir -p "$sidecar"
cp -R "$tmp/$name/photon-sidecar/." "$sidecar/"

say "Installed $bindir/omatether"

found=$(command -v omatether 2>/dev/null || true)
case ":$PATH:" in
  *":$bindir:"*)
    if [ -n "$found" ] && [ "$found" != "$bindir/omatether" ]; then
      say ""
      say "Note: $found comes first on your PATH and is not this install."
      say "Remove it (e.g. cargo uninstall omatether) before running setup."
    fi
    ;;
  *)
    say ""
    say "Note: $bindir is not on your PATH. Add it, e.g.:"
    say "  echo 'export PATH=\"$bindir:\$PATH\"' >> ~/.profile"
    ;;
esac

say ""
say "Next: omatether setup"
say "(Upgrading? Run it again too; it restarts the service on the new binary.)"
