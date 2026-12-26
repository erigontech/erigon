#!/usr/bin/env bash
# Run: bash .github/workflows/scripts/run_rpc_tests.test.sh
set -euo pipefail

here=$(cd -- "$(dirname -- "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
repo="$work/rpc-tests"

git init -q "$repo"
mkdir -p "$repo/integration" "$repo/build/bin"
touch "$repo/integration/.keep"
printf 'rpc_int:\n\t@false\n' >"$repo/Makefile"
git -C "$repo" add Makefile integration
git -C "$repo" -c user.name=test -c user.email=test@example.com commit -qm fixture
git -C "$repo" tag fixture

# The cached binary would report success if the runner started it.
printf '#!/bin/sh\ntouch build/ran\n' >"$repo/build/bin/rpc_int"
chmod +x "$repo/build/bin/rpc_int"

status=0
GIT_ALLOW_PROTOCOL='file' bash "$here/run_rpc_tests.sh" mainnet fixture "" "$work" \
  >"$work/log" 2>&1 || status=$?
if [ "$status" -ne 2 ] || [ -e "$repo/build/ran" ]; then
  cat "$work/log"
  echo "Expected the runner to exit 2 without starting the cached rpc_int, got exit $status" >&2
  exit 1
fi
