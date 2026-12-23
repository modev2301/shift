#!/bin/sh
# Install the latest release of shift for Linux or macOS into ~/.local/bin, or $SHIFT_INSTALL_DIR.
set -eu

main() {
    base=${SHIFT_BASE_URL:-https://github.com/modev2301/shift/releases/latest/download}
    dir=${SHIFT_INSTALL_DIR:-$HOME/.local/bin}

    case $(uname -m) in
        x86_64 | amd64) arch=x86_64 ;;
        aarch64 | arm64) arch=aarch64 ;;
        *) fail "no prebuilt binary for $(uname -m)" ;;
    esac
    case $(uname -s) in
        Linux) target=$arch-unknown-linux-musl ;;
        Darwin) target=$arch-apple-darwin ;;
        *) fail "no prebuilt binary for $(uname -s)" ;;
    esac
    file=shift-$target.tar.gz

    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    curl -fsSL "$base/$file" -o "$tmp/$file" || fail "could not download $base/$file"
    curl -fsSL "$base/SHA256SUMS" -o "$tmp/SHA256SUMS" || fail "could not download the checksums"
    (
        cd "$tmp"
        grep " $file\$" SHA256SUMS > expected || fail "no checksum for $file"
        if command -v sha256sum > /dev/null; then sha256sum -c expected; else shasum -a 256 -c expected; fi > /dev/null
    ) || fail "the checksum does not match"
    tar -xzf "$tmp/$file" -C "$tmp" shift
    mkdir -p "$dir"
    # Replaced in one step, also while the old one is running.
    cp "$tmp/shift" "$dir/.shift.new"
    chmod 755 "$dir/.shift.new"
    mv -f "$dir/.shift.new" "$dir/shift"

    echo "Installed $("$dir/shift" --version) in $dir"
    case :$PATH: in *":$dir:"*) ;; *) echo "Add $dir to your PATH." ;; esac
    echo "Shells have a builtin named shift. Add this to your shell's startup file:"
    echo "  alias shift='env shift'"
}

fail() {
    echo "install.sh: $1" >&2
    exit 1
}

main
