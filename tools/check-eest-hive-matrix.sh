#!/usr/bin/env sh
# Asserts the Hive EEST matrix produced by the load-matrix step for every
# trigger. A direct scheduled or manual run adds the WireX rows derived from the
# EngineX rows; a ci-gate or merge-queue run does not, because the github
# context of a reusable workflow belongs to its caller. SKIP_DEVNET_SHARDS
# drops every devnet row, derived or not.
set -eu

here=$(cd "$(dirname "$0")/.." && pwd)
hive="$here/.github/workflows/test-hive-eest.yml"
versions="$here/.github/workflows/hive-versions.json"

for tool in jq yq; do
	command -v "$tool" >/dev/null 2>&1 || { echo "check-eest-hive-matrix: $tool not found in PATH" >&2; exit 1; }
done

load_step=$(yq -o=json '.jobs.load-matrix.steps[] | select(.id == "load")' "$hive")
run_script=$(printf '%s\n' "$load_step" | jq -r '.run')
shards=$(printf '%s\n' "$load_step" | jq -r '.env.SHARDS')

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/.github/workflows" "$work/tools"
cp "$here"/tools/*.jq "$work/tools/" 2>/dev/null || true

rc=0
ok() { printf '  ok   %s\n' "$1"; }
fail() { printf '  FAIL %s\n' "$1" >&2; rc=1; }
expect() { # $1 = label, $2 = expected, $3 = actual
	if [ "$2" = "$3" ]; then ok "$1"; else fail "$1: expected $2, got $3"; fi
}
query() { # $1 = matrix json, $2 = jq program
	printf '%s\n' "$1" | jq -r "$2"
}

matrix() { # $1 = github.workflow_ref, $2 = SKIP_DEVNET_SHARDS
	printf "env:\n  SKIP_DEVNET_SHARDS: '%s'\n" "$2" > "$work/.github/workflows/test-eest-spec.yml"
	out="$work/github_output"
	: > "$out"
	if ! (cd "$work" && SHARDS="$shards" GITHUB_OUTPUT="$out" GITHUB_WORKFLOW_REF="$1" sh -c "$run_script"); then
		echo "check-eest-hive-matrix: load-matrix step failed for $1" >&2
		exit 1
	fi
	sed -n 's/^matrix=//p' "$out"
}

enginex_total=$(printf '%s\n' "$shards" | yq -o=json '.' | jq '[.[] | select(.sim == "consume-enginex")] | length')
wirex_total() { query "$1" '[.[] | select(.sim == "consume-wirex")] | length'; }

direct='erigontech/erigon/.github/workflows/test-hive-eest.yml@refs/heads/main'
manual='erigontech/erigon/.github/workflows/test-hive-eest.yml@refs/heads/awskii/hive-consume-wirex'
gate='erigontech/erigon/.github/workflows/ci-gate.yml@refs/heads/main'
queue='erigontech/erigon/.github/workflows/ci-gate.yml@refs/heads/gh-readonly-queue/main/pr-26352-abc123'

echo "==== direct scheduled Hive ===="
scheduled=$(matrix "$direct" false)
expect "one WireX row per EngineX row" "$enginex_total" "$(wirex_total "$scheduled")"
expect "every EngineX row kept" "$enginex_total" "$(query "$scheduled" '[.[] | select(.sim == "consume-enginex")] | length')"
expect "WireX rows copy the EngineX routing" true "$(query "$scheduled" '
	. as $m
	| ($m | map(select(.sim == "consume-wirex")
		| {key: (.shard | ltrimstr("wirex-")), value: del(.sim, .shard, .["max-failures"])}) | from_entries)
	== ($m | map(select(.sim == "consume-enginex")
		| {key: .shard, value: del(.sim, .shard, .["max-failures"])}) | from_entries)')"
expect "WireX shard names are prefixed" true "$(query "$scheduled" '
	. as $m
	| [$m[] | select(.sim == "consume-wirex") | .shard] | sort
	== ([$m[] | select(.sim == "consume-enginex") | "wirex-" + .shard] | sort)')"
expect "WireX rows carry no failure allowance" 0 "$(query "$scheduled" '[.[] | select(.sim == "consume-wirex") | .["max-failures"]] | add')"
expect "shard names are unique" true "$(query "$scheduled" '[.[].shard] | length == (unique | length)')"
expect "devnet WireX rows present" true "$(query "$scheduled" 'any(.[] | select(.sim == "consume-wirex"); .["fixtures-tarball"] == "eest_devnet")')"

echo "==== direct manual Hive ===="
expect "one WireX row per EngineX row" "$enginex_total" "$(wirex_total "$(matrix "$manual" false)")"

echo "==== manual CI Gate ===="
gate_matrix=$(matrix "$gate" false)
expect "no WireX rows" 0 "$(wirex_total "$gate_matrix")"
expect "rows are exactly the declared shards" \
	"$(printf '%s\n' "$shards" | yq -o=json '.' | jq -r '[.[].shard] | sort | join(",")')" \
	"$(query "$gate_matrix" '[.[].shard] | sort | join(",")')"

echo "==== merge queue ===="
expect "no WireX rows" 0 "$(wirex_total "$(matrix "$queue" false)")"

echo "==== SKIP_DEVNET_SHARDS ===="
skipped=$(matrix "$direct" true)
expect "no devnet rows" 0 "$(query "$skipped" '[.[] | select(.["fixtures-tarball"] == "eest_devnet")] | length')"
expect "stable WireX rows kept" \
	"$(query "$skipped" '[.[] | select(.sim == "consume-enginex" and .["fixtures-tarball"] == "eest_stable")] | length')" \
	"$(wirex_total "$skipped")"

echo "==== WireX consumer pins ===="
missing=$(query "$scheduled" '[.[] | select(.sim == "consume-wirex") | .["fixtures-tarball"]] | unique | .[]' \
	| while read -r fixture_set; do
		pin=$(jq -r --arg t "$fixture_set" '.wirex_consumer_ref[$t] // empty' "$versions")
		[ -n "$pin" ] || printf '%s\n' "$fixture_set"
	done)
expect "every WireX fixture set has a consumer pin" "" "$missing"

if [ "$rc" -eq 0 ]; then
	echo "EEST Hive matrix OK."
else
	echo "EEST Hive matrix FAILED: check tools/eest-hive-matrix.jq and the Hive matrix in .github/workflows/test-hive-eest.yml." >&2
fi
exit $rc
