#!/bin/bash
# run.sh BASE HEAD [HEAD_ENV]: interleaved A/B of BenchmarkEngineXFixtures (Benchmarkoor engine-x fixtures, in-process newPayload).
# HEAD_ENV (e.g. "STUB_X=true") applies to the HEAD arm only, so BASE=HEAD gives an env A/B. See README.md.
# Env: BAL=off|on, RUN=<test name regex>|gap, COUNT (rounds, default 6), BASE_ENV, CPUS (default 8-15), PROCS (default 8),
# FIXTURES_OFF / FIXTURES_ON (engine-x fixture dirs), FASTLOOP_HOME (default ~/fastloop), FASTLOOP_LOCK (default /tmp/n5bench.lock).
set -euo pipefail
[ -n "${FL_LOCKED:-}" ] || exec env FL_LOCKED=1 flock "${FASTLOOP_LOCK:-/tmp/n5bench.lock}" "$(readlink -f "$0")" "$@"
D=$(dirname "$(readlink -f "$0")") F=${FASTLOOP_HOME:-$HOME/fastloop} BAL=${BAL:-off} COUNT=${COUNT:-6} T0=$(date +%s)
case $BAL in
off) DIR=${FIXTURES_OFF:-$HOME/eest-bench-v0.0.9/fixtures/blockchain_tests_engine_x/for_osaka_at_0150M} ;;
on) DIR=${FIXTURES_ON:-$HOME/bench/balfix/fixtures/blockchain_tests_engine_x/for_amsterdam_at_0150M} ;;
*) echo "BAL=off|on"; exit 1 ;;
esac
DEF='test_ether_transfers\[.*warm_access_(True|False)-non_empty_account-transfer_amount_1-case_id_(a_to_diff_acc|diff_acc_to_diff_acc)-benchmark-gas-value_150M|test_ether_transfers_to_precompile\[.*precompile_0x0+(4|9|c)-.*transfer_amount_[01]-benchmark-gas-value_150M'
RUN=${RUN:-$DEF}
[ "$RUN" != gap ] || RUN="${DEF}|$(cat "$D/gap.re")"
A=$("$D/build.sh" "$1") B=$("$D/build.sh" "$2")
O=$F/runs/$(date -u +%m%d-%H%M%S)-${1:0:10}-${2:0:10}-$BAL; mkdir -p "$O"
echo "run $O base=$1 head=$2 head_env='${3:-}' base_env='${BASE_ENV:-}' BAL=$BAL COUNT=$COUNT cpus=${CPUS:-8-15} procs=${PROCS:-8} build=$(( $(date +%s) - T0 ))s"
arm() { # arm BIN OUT ENV
	rm -rf /dev/shm/fastloop; mkdir -p /dev/shm/fastloop
	taskset -c "${CPUS:-8-15}" env GOMAXPROCS="${PROCS:-8}" NEWPAYLOAD_PHASES=true TMPDIR=/dev/shm/fastloop FASTLOOP_DIR="$DIR" FASTLOOP_RUN="$RUN" $3 \
		"$1" -test.run '^$' -test.bench BenchmarkEngineXFixtures -test.benchtime=1x -test.count=1 -test.timeout 15m \
		> "$O/$2.raw" 2> "$O/$2.err" || { echo "ARM_FAIL $2"; tail -20 "$O/$2.err" "$O/$2.raw"; exit 1; }
	grep -E '^(goos|goarch|pkg|cpu|Benchmark)' "$O/$2.raw" >> "$O/$2.txt"
}
for i in $(seq "$COUNT"); do
	if [ $((i % 2)) = 1 ]; then arm "$A" base "${BASE_ENV:-}"; arm "$B" head "${3:-}"; else arm "$B" head "${3:-}"; arm "$A" base "${BASE_ENV:-}"; fi
	echo "round $i $(( $(date +%s) - T0 ))s"
done
rm -rf /dev/shm/fastloop
"${BENCHSTAT:-$HOME/go/bin/benchstat}" "$O/base.txt" "$O/head.txt" > "$O/benchstat.txt" || true
python3 -I "$D/summary.py" "$O/base.txt" "$O/head.txt" | tee "$O/summary.txt"
echo "FASTLOOP_DONE $O $(( $(date +%s) - T0 ))s"
