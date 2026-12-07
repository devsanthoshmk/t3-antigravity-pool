#!/bin/sh
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
POOL_ROOT="${AGY_POOL_ROOT:-$HOME/.local/share/t3-antigravity-pool}"
BIN_DIR="${BIN_DIR:-$HOME/.local/bin}"

if ! command -v python3 >/dev/null 2>&1; then
    printf 'Error: python3 (>= 3.10) is required.\n' >&2
    exit 1
fi

if ! python3 -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 10) else 1)'; then
    printf 'Error: Python 3.10 or newer is required (found %s).\n' "$(python3 -V 2>&1)" >&2
    exit 1
fi

AGY_FOUND=""
if [ -n "${AGY_BIN:-}" ]; then
    AGY_FOUND="$AGY_BIN"
elif command -v agy >/dev/null 2>&1; then
    AGY_FOUND=$(command -v agy)
elif [ -x "$HOME/.local/bin/agy" ]; then
    AGY_FOUND="$HOME/.local/bin/agy"
fi

if [ -z "$AGY_FOUND" ] || [ ! -x "$AGY_FOUND" ]; then
    printf 'Error: official `agy` CLI binary not found in PATH or ~/.local/bin/agy (or set AGY_BIN).\n' >&2
    exit 1
fi

case "$AGY_FOUND" in
    "$POOL_ROOT/agy"|"$BIN_DIR/agy-pool")
        printf 'Error: resolved `agy` (%s) is the pool wrapper itself; set AGY_BIN to the real `agy` binary.\n' "$AGY_FOUND" >&2
        exit 1
        ;;
esac

mkdir -p "$POOL_ROOT" "$BIN_DIR"
chmod 700 "$POOL_ROOT"

atomic_install() {
    src="$1"
    dst="$2"
    mode="$3"
    tmp="${dst}.tmp.$$"
    cp "$src" "$tmp"
    chmod "$mode" "$tmp"
    mv -f "$tmp" "$dst"
}

atomic_install "$SCRIPT_DIR/pool.py" "$POOL_ROOT/pool.py" 755
atomic_install "$SCRIPT_DIR/agy" "$POOL_ROOT/agy" 755
atomic_install "$SCRIPT_DIR/agy-pool" "$BIN_DIR/agy-pool" 755

printf 'Installed t3-antigravity-pool:\n'
printf '  Pool root:  %s\n' "$POOL_ROOT"
printf '  CLI helper: %s/agy-pool\n' "$BIN_DIR"
printf '\nConfigure this Antigravity binary path in T3 Code:\n'
printf '  %s/agy\n' "$POOL_ROOT"
printf '\nNext steps:\n'
printf '  1. Enroll accounts: agy-pool add\n'
printf '  2. Check quota:     agy-pool status\n'

case ":$PATH:" in
    *":$BIN_DIR:"*) ;;
    *)
        printf '\nNote: %s is not currently in your PATH.\n' "$BIN_DIR"
        ;;
esac
