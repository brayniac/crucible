#!/bin/sh
# Check that a .deb or .rpm package of crucible-server declares the glibc it
# needs, so that apt or dnf refuses to install it where the binary cannot start.
#
# Usage: check-glibc-dependency.sh PACKAGE [INSTALL_MD]
#
# The glibc the binary needs is the highest GLIBC_ symbol version it
# references. The package must depend on exactly that version (`libc6 (>= X)`
# for a .deb, `libc.so.6(GLIBC_X)(64bit)` for an .rpm), and it must be no newer
# than the version INSTALL_MD (default docs/INSTALL.md) promises.
#
# Needs readelf, and dpkg-deb for a .deb or rpm and rpm2cpio for an .rpm.
set -eu

pkg=$1
install_md=${2:-docs/INSTALL.md}
binary=usr/bin/crucible-server

fail() {
    echo "error: $pkg: $*" >&2
    exit 1
}

[ -f "$pkg" ] || fail "no such file"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

case "$pkg" in
    *.deb)
        dpkg-deb -x "$pkg" "$tmp"
        declared=$(dpkg-deb -f "$pkg" Depends)
        ;;
    *.rpm)
        rpm2cpio "$pkg" | (cd "$tmp" && cpio -idm --quiet)
        declared=$(rpm -qp --requires "$pkg")
        ;;
    *)
        fail "not a .deb or .rpm"
        ;;
esac

[ -f "$tmp/$binary" ] || fail "has no /$binary"

needed=$(readelf -W -V "$tmp/$binary" \
    | sed -n 's/.*Name: GLIBC_\([0-9][0-9.]*\).*/\1/p' \
    | sort -uV | tail -n 1)
[ -n "$needed" ] || fail "/$binary references no GLIBC_ symbol version"

promised=$(sed -n 's/.*need glibc \([0-9][0-9.]*\) or later.*/\1/p' "$install_md" | head -n 1)
[ -n "$promised" ] || fail "$install_md does not say which glibc the packages need"

echo "$pkg: binary needs glibc $needed; $install_md promises $promised"
echo "declared dependencies:"
printf '%s\n' "$declared" | sed 's/^/  /'

newest=$(printf '%s\n%s\n' "$needed" "$promised" | sort -V | tail -n 1)
[ "$newest" = "$promised" ] \
    || fail "the binary needs glibc $needed, newer than the $promised $install_md promises"

case "$pkg" in
    *.deb)
        # Depends is a comma-separated list on one line.
        printf '%s\n' "$declared" | tr ',' '\n' | sed 's/^ *//; s/ *$//' \
            | grep -qxF "libc6 (>= $needed)" \
            || fail "Depends lacks 'libc6 (>= $needed)'"
        ;;
    *.rpm)
        printf '%s\n' "$declared" | sed 's/ *$//' \
            | grep -qxF "libc.so.6(GLIBC_$needed)(64bit)" \
            || fail "Requires lacks 'libc.so.6(GLIBC_$needed)(64bit)'"
        ;;
esac

echo "ok: $pkg depends on glibc $needed"
