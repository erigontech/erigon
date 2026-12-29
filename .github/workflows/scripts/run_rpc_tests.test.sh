#!/usr/bin/env bash
set -euo pipefail

runner=$(cd "$(dirname "$0")" && pwd)/run_rpc_tests.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
repo="$work/rpc-tests"
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_COMMON_DIR
export GIT_ALLOW_PROTOCOL=file GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1

git init --template= -q "$repo"
mkdir -p "$repo/integration" "$repo/build/bin"
touch "$repo/integration/.keep"
printf 'rpc_int: ; @test -f build/ready\n' > "$repo/Makefile"
git -C "$repo" add integration/.keep Makefile
git -C "$repo" -c user.name=fixture -c user.email=fixture@example.org commit -qm fixture
git -C "$repo" tag cached

cat > "$repo/build/bin/rpc_int" <<'STUB'
#!/bin/sh
if [ ! -f build/attempted ]; then
  touch build/attempted
  exit 1
fi
touch build/retried
STUB
chmod +x "$repo/build/bin/rpc_int"

status=0
"$BASH" "$runner" mainnet cached "" "$work" || status=$?
if [ "$status" -ne 2 ] || [ -e "$repo/build/attempted" ]; then
  echo "Expected make to fail before any RPC test, got exit $status" >&2
  exit 1
fi

touch "$repo/build/ready"
"$BASH" "$runner" mainnet cached "" "$work"
test -f "$repo/build/retried"
