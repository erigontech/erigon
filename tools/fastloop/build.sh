#!/bin/bash
# build.sh SHA|BRANCH: builds $FASTLOOP_HOME/bin/<sha12>-<bench10>.test = SHA + BenchmarkEngineXFixtures (from BENCH_REF) + the
# np-split stage timers when they apply; prints the binary path last.
set -euo pipefail
F=${FASTLOOP_HOME:-$HOME/fastloop} R=${FASTLOOP_HOME:-$HOME/fastloop}/repo
BENCH_REF=${BENCH_REF:-alex/fastloop_test_39_dbg}
TIMERS="9f75fc6e02 7400d1343f" TIMERS_OLD="b97c26bb02 ea24dca37d" # from alex/np_split_main1202_39_dbg, alex/np_split_cb_a8d1e0_39_dbg
mkdir -p "$F/bin"
[ -d "$R" ] || { git clone -q --shared "${ERIGON_CLONE:-$HOME/erigon}" "$R" && git -C "$R" remote add gh https://github.com/erigontech/erigon.git; }
S=
[[ ! $1 =~ ^[0-9a-f]{7,40}$ ]] || S=$(git -C "$R" rev-parse -q --verify "$1^{commit}" || true)
[ -n "$S" ] || { git -C "$R" fetch -q gh "$1" >&2 && S=$(git -C "$R" rev-parse "FETCH_HEAD^{commit}"); }
git -C "$R" fetch -q gh "+$BENCH_REF:refs/fastloop/bench" alex/np_split_main1202_39_dbg alex/np_split_cb_a8d1e0_39_dbg >&2
BS=$(git -C "$R" rev-parse --short=10 refs/fastloop/bench)
B=$F/bin/${S:0:12}-$BS.test
if [ ! -x "$B" ]; then
	WT=$F/wt-${S:0:12}
	[ ! -e "$WT" ] || git -C "$R" worktree remove --force "$WT"
	git -C "$R" worktree add -q --detach "$WT" "$S" >&2
	trap 'cd "$F" && git -C "$R" worktree remove --force "$WT"' EXIT
	cd "$WT"
	if ! grep -q '\[np-split\] np"' execution/engineapi/engine_server.go; then
		for t in "$TIMERS" "$TIMERS_OLD" ""; do
			[ -n "$t" ] || { echo "NO_TIMERS ${S:0:12}" >&2; break; }
			git -c user.name=fl -c user.email=fl@x cherry-pick -n $t > /dev/null 2>&1 && break
			git cherry-pick --abort 2>/dev/null; git reset -q --hard
		done
	fi
	git checkout refs/fastloop/bench -- execution/engineapi/engineapitester/engine_x_bench_test.go execution/engineapi/engineapitester/engine_x_test_runner.go
	go test -c -ldflags=-funcalign=64 -o "$B.tmp" ./execution/engineapi/engineapitester/ >&2
	mv "$B.tmp" "$B"
fi
echo "BIN ${S:0:12} sha256=$(sha256sum "$B" | cut -c1-16) EVM.run%64=$(( 0x$(go tool nm "$B" 2>/dev/null | awk '/vm\.\(\*EVM\)\.run$/{print $1; exit}') % 64 ))" >&2
echo "$B"
