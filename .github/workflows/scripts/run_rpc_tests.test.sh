#!/usr/bin/env bash
set -euo pipefail

runner=$(cd "$(dirname "$0")" && pwd)/run_rpc_tests.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
repo="$work/rpc-tests"
results="$work/results"
export GITHUB_OUTPUT="$work/outputs"
mkdir -p "$results/results"
echo stale > "$results/output.log"
echo stale > "$results/results/test_report.json"
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_COMMON_DIR
export GIT_ALLOW_PROTOCOL=file GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1

git init --template= -q "$repo"
mkdir -p "$repo/integration" "$repo/build/bin"
touch "$repo/integration/.keep"
printf 'rpc_int: ; @echo building runner; test -f build/ready\n' > "$repo/Makefile"
git -C "$repo" add integration/.keep Makefile
git -C "$repo" -c user.name=fixture -c user.email=fixture@example.org commit -qm fixture
git -C "$repo" tag cached

cat > "$repo/build/bin/rpc_int" <<'STUB'
#!/bin/sh
if [ -f build/broken ]; then
  exit 7
fi
if [ ! -f build/attempted ]; then
  touch build/attempted
  exit 1
fi
touch build/retried
if [ -f build/report ]; then
  echo '{}' > integration/mainnet/results/test_report.json
fi
STUB
chmod +x "$repo/build/bin/rpc_int"

status=0
"$BASH" "$runner" mainnet cached "" "$work" "$results" || status=$?
if [ "$status" -ne 2 ] || [ -e "$repo/build/attempted" ]; then
  echo "Expected make to fail before any RPC test, got exit $status" >&2
  exit 1
fi

grep -qx 'building runner' "$results/output.log"
if grep -q stale "$results/output.log"; then
  echo 'The build log still contains output from a previous run' >&2
  exit 1
fi
test ! -s "$GITHUB_OUTPUT"

touch "$repo/build/ready"
"$BASH" "$runner" mainnet cached "" "$work" "$results"
test -f "$repo/build/retried"
test "$(cat "$GITHUB_OUTPUT")" = 'test_executed=true'

touch "$repo/build/broken"
: > "$GITHUB_OUTPUT"
status=0
(cd "$work" && "$BASH" "$runner" mainnet cached "" "$work" relative) || status=$?
if [ "$status" -ne 7 ]; then
  echo "Expected the exit status of the last failed attempt, got $status" >&2
  exit 1
fi
test "$(grep -c '^Attempt ' "$work/relative/output.log")" -eq 2
test -d "$work/relative/results"
test "$(cat "$GITHUB_OUTPUT")" = 'test_executed=true'
rm "$repo/build/broken"

# The cached branch points at a tag while its upstream has moved on.
git -C "$repo" branch -M suite
git clone -q --template= "$repo" "$work/upstream"
git -C "$work/upstream" -c user.name=fixture -c user.email=fixture@example.org commit -qm update --allow-empty
git -C "$repo" remote add origin "$work/upstream"
touch "$repo/build/report"
: > "$GITHUB_OUTPUT"
"$BASH" "$runner" mainnet suite "" "$work" "$results"
test "$(git -C "$repo" rev-parse HEAD)" = "$(git -C "$work/upstream" rev-parse HEAD)"
grep -qx '{}' "$results/results/test_report.json"

git -C "$repo" remote remove origin
if "$BASH" "$runner" mainnet suite "" "$work" "$results"; then
  echo 'Ran a stale suite after a failed fetch' >&2
  exit 1
fi
