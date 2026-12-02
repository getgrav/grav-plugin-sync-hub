#!/usr/bin/env bash
# Build grav-sync-hub release archives into hub/dist/.
#
#   hub/scripts/build-release.sh               every target this machine can build
#   hub/scripts/build-release.sh --only linux  just the Linux builds (or macos, windows)
#
# Targets and archive names (version from hub/Cargo.toml):
#   x86_64-unknown-linux-musl   grav-sync-hub_<version>_linux_x86_64.tar.gz   (cargo-zigbuild, static)
#   aarch64-unknown-linux-musl  grav-sync-hub_<version>_linux_arm64.tar.gz    (cargo-zigbuild, static)
#   aarch64-apple-darwin        grav-sync-hub_<version>_darwin_arm64.tar.gz   (cargo, needs a Mac)
#   x86_64-apple-darwin         grav-sync-hub_<version>_darwin_x86_64.tar.gz  (cargo, needs a Mac)
#   x86_64-pc-windows-gnu       grav-sync-hub_<version>_windows_x86_64.zip    (cargo-zigbuild)
#
# Each archive holds the binary, README.md and LICENSE. SHA256SUMS lists them all.
# Needs rustup targets for each of the above, zig, and cargo-zigbuild 0.19 or later.
set -euo pipefail

cd "$(dirname "$0")/.."
HUB=$(pwd)
ROOT=$(cd .. && pwd)
export PATH="$HOME/.cargo/bin:$PATH"

ONLY=
while [ $# -gt 0 ]; do
	case "$1" in
		--only) ONLY=$2; shift ;;
		-h|--help) sed -n '2,17p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
		*) echo "unknown option $1" >&2; exit 2 ;;
	esac
	shift
done
want() { [ -z "$ONLY" ] || [ "$ONLY" = "$1" ]; }

VERSION=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
DIST="$HUB/dist"
rm -rf "$DIST"
mkdir -p "$DIST"
echo "grav-sync-hub $VERSION"

package() { # target os arch
	local target=$1 os=$2 arch=$3 bin=grav-sync-hub
	[ "$os" = windows ] && bin=grav-sync-hub.exe
	local src="target/$target/release/$bin"
	local stage
	stage=$(mktemp -d)
	cp "$src" "$stage/"
	cp "$ROOT/LICENSE" "$stage/LICENSE"
	cp "$ROOT/README.md" "$stage/README.md"
	local name="grav-sync-hub_${VERSION}_${os}_${arch}"
	if [ "$os" = windows ]; then
		(cd "$stage" && zip -q -9 "$DIST/$name.zip" "$bin" LICENSE README.md)
	else
		tar -C "$stage" -czf "$DIST/$name.tar.gz" "$bin" LICENSE README.md
	fi
	rm -rf "$stage"
	printf '  %-28s %8s bytes binary\n' "$os/$arch" "$(wc -c < "$src" | tr -d ' ')"
}

if want linux; then
	for pair in x86_64-unknown-linux-musl:x86_64 aarch64-unknown-linux-musl:arm64; do
		target=${pair%%:*}
		cargo zigbuild --release --locked --target "$target"
		package "$target" linux "${pair##*:}"
	done
fi

if want macos; then
	if [ "$(uname -s)" = Darwin ]; then
		for pair in aarch64-apple-darwin:arm64 x86_64-apple-darwin:x86_64; do
			target=${pair%%:*}
			cargo build --release --locked --target "$target"
			package "$target" darwin "${pair##*:}"
		done
	else
		echo "skipping macOS: needs a Mac" >&2
	fi
fi

if want windows; then
	if cargo zigbuild --release --locked --target x86_64-pc-windows-gnu; then
		package x86_64-pc-windows-gnu windows x86_64
	else
		echo "Windows build failed (x86_64-pc-windows-gnu)" >&2
	fi
fi

cd "$DIST"
if command -v sha256sum >/dev/null; then
	sha256sum grav-sync-hub_* > SHA256SUMS
else
	shasum -a 256 grav-sync-hub_* > SHA256SUMS
fi
# One .sha256 per archive too, which is what `bin/plugin sync-hub install` checks.
while read -r sum file; do
	echo "$sum  $file" > "$file.sha256"
done < SHA256SUMS
echo
ls -l "$DIST"
