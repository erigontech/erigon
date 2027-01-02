#!/usr/bin/env bash
set -euo pipefail

unset CDPATH
runner=$(cd "$(dirname "$0")" && pwd)/run_rpc_tests.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
workspace="$work/ws"
repo="$workspace/rpc-tests"
results="$work/results"
export GITHUB_OUTPUT="$work/outputs"
mkdir -p "$results"
echo stale > "$results/output.log"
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
report=integration/mainnet/results/test_report.json
if [ ! -f build/attempted ]; then
  touch build/attempted
  echo '{"attempt":1}' > "$report"
  exit 3
fi
touch build/retried
case "$(cat build/mode)" in
  broken) rmdir integration/mainnet/results || exit 4; exit 7 ;;
  missing) exit 0 ;;
  empty) : > "$report" ;;
  success) echo '{}' > "$report" ;;
esac
STUB
chmod +x "$repo/build/bin/rpc_int"

status=0
"$BASH" "$runner" mainnet cached "" "$workspace" "$results" || status=$?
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
echo success > "$repo/build/mode"
"$BASH" "$runner" mainnet cached "" "$workspace" "$results"
test -f "$repo/build/retried"
test "$(cat "$GITHUB_OUTPUT")" = 'test_executed=true'
grep -qx '{}' "$results/results/test_report.json"

echo broken > "$repo/build/mode"
rm "$repo/build/attempted"
: > "$GITHUB_OUTPUT"
status=0
(cd "$work" && "$BASH" "$runner" mainnet cached "" ws relative) || status=$?
if [ "$status" -ne 7 ]; then
  echo "Expected the exit status of the last failed attempt, got $status" >&2
  exit 1
fi
test "$(grep -c '^Attempt ' "$work/relative/output.log")" -eq 2
grep -qx '{"attempt":1}' "$work/relative/results_attempt_1/test_report.json"
test ! -e "$work/relative/results/test_report.json"
test "$(cat "$GITHUB_OUTPUT")" = 'test_executed=true'

# Neither the first attempt nor an earlier run can supply the final report.
for mode in missing empty; do
  echo "$mode" > "$repo/build/mode"
  rm "$repo/build/attempted"
  echo stale > "$results/results/test_report.json"
  : > "$GITHUB_OUTPUT"
  status=0
  "$BASH" "$runner" mainnet cached "" "$workspace" "$results" || status=$?
  test "$status" -eq 1
  test "$(cat "$GITHUB_OUTPUT")" = 'test_executed=true'
  test ! -e "$results/results/test_report.json"
  grep -qx '{"attempt":1}' "$results/results_attempt_1/test_report.json"
done

# The cached branch points at a tag while its upstream has moved on.
git -C "$repo" branch -M suite
git clone -q --template= "$repo" "$work/upstream"
git -C "$work/upstream" -c user.name=fixture -c user.email=fixture@example.org commit -qm update --allow-empty
git -C "$repo" remote add origin "$work/upstream"
echo success > "$repo/build/mode"
: > "$GITHUB_OUTPUT"
"$BASH" "$runner" mainnet suite "" "$workspace" "$results"
test "$(git -C "$repo" rev-parse HEAD)" = "$(git -C "$work/upstream" rev-parse HEAD)"
grep -qx '{}' "$results/results/test_report.json"

git -C "$repo" remote remove origin
if "$BASH" "$runner" mainnet suite "" "$workspace" "$results"; then
  echo 'Ran a stale suite after a failed fetch' >&2
  exit 1
fi

# Guard the actual upload and database conditions in all five workflows.
check_condition() {
  local condition
  condition=$(awk -v step="$2" '$0 == "      - name: " step { getline; sub(/^ *if: /, ""); print }' "$1")
  if [ "$condition" != "$3" ]; then
    echo "$1: unexpected condition for $2: $condition" >&2
    exit 1
  fi
}

for suffix in '' -clients -gnosis -latest -remote; do
  workflow="$(dirname "$runner")/../qa-rpc-integration-tests$suffix.yml"
  signal=TEST_RESULT_DIR
  if [ "$suffix" = -remote ]; then
    signal=ERIGON_PID
  fi
  check_condition "$workflow" 'Upload test results' "always() && env.$signal != ''"
  check_condition "$workflow" 'Save test results' \
    "\${{ !cancelled() && steps.test_step.outputs.test_executed == 'true' && steps.test_step.outputs.TEST_RESULT != '' }}"
done
