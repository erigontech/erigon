#!/bin/bash
# mfl.sh NAME BASE HEAD [HEAD_ENV] (n0): mainnet A/B of two SHAs on the decision set (set.tsv).
# One node at a time, each run on a fresh clone of mainnet39_v3_src via ~/lab/replay/run.sh: a discarded warm-up run, then
# base head head base per round. Two nodes at once do not fit n0's page cache (two 22G chaindata copies).
# Env: ROUNDS (default 1), CPUS (default 3-7,11-15). Output ~/mfl/NAME.txt, ledger tag NAME-mfl.
set -uo pipefail
export PATH=$HOME/sdk/go1.27.1/bin:$PATH
N=$1 BASE=$2 HEAD=$3 HENV=${4:-} M=$HOME/mfl ROUNDS=${ROUNDS:-1} CPUS=${CPUS:-3-7,11-15} T0=$SECONDS
until t=$(date -u +%H:%M); [[ $t < 14:20 || ! $t < 18:00 ]] || [ -e ~/boxq/calls-done-"$(date -u +%F)" ]; do sleep 60; done
exec 8>/tmp/vmbench-calls.lock; flock 8

bash ~/lab/replay/bzb.sh "$BASE" && bash ~/lab/replay/bzb.sh "$HEAD" || exit 1
for s in "$BASE" "$HEAD"; do
  b=$HOME/bz/bin/erigon-${s:0:12} a=$(go tool nm "$HOME/bz/bin/erigon-${s:0:12}" | awk '/vm\.\(\*EVM\)\.run$/{print $1}')
  echo "BIN ${s:0:12} sha256=$(sha256sum "$b" | cut -c1-16) EVMrun%64=$((16#$a % 64))"
done > "$M/$N.bins"
[ -n "$HENV" ] && echo "HEAD_ENV $HENV" >> "$M/$N.bins"

bash ~/lab/v3n0.sh pause
trap 'bash ~/lab/v3n0.sh resume' EXIT
LAST=$(awk 'NR > 1 && $1 - 26478428 > m {m = $1 - 26478428} END {print m}' "$M/set.tsv")
[ -f "$M/blocks.jsonl" ] && [ "$(wc -l < "$M/blocks.jsonl")" = "$LAST" ] || head -n "$LAST" ~/bz/blocks-v3.jsonl > "$M/blocks.jsonl"
[ -f "$M/warm.jsonl" ] || head -n 300 "$M/blocks.jsonl" > "$M/warm.jsonl"
run() { # run LABEL SHA BLOCKS [ENV=V...]
  local l=$1 s=$2 in=$3; shift 3
  SRC=/erigon-data/mainnet39_v3_src CPU=$CPUS bash ~/lab/replay/run.sh "$l" "$HOME/bz/bin/erigon-${s:0:12}" "$in" NEWPAYLOAD_PHASES=true "$@" > "$M/$l.out" 2>&1 \
    || { echo "RUN_FAIL $l"; tail -5 "$M/$l.out"; exit 1; }
}
run "$N-w" "$BASE" "$M/warm.jsonl"
LABELS="" i=0
for _ in $(seq 1 "$ROUNDS"); do
  for a in b h h b; do
    i=$((i + 1))
    # shellcheck disable=SC2086 # HEAD_ENV may hold several K=V words
    if [ $a = b ]; then run "$N-$i$a" "$BASE" "$M/blocks.jsonl"; else run "$N-$i$a" "$HEAD" "$M/blocks.jsonl" $HENV; fi
    LABELS="$LABELS $N-$i$a"
  done
done
# shellcheck disable=SC2086
{ cat "$M/$N.bins"; python3 -I "$M/mfl.py" $LABELS; } > "$M/$N.txt" || exit 1
t=$(date -u +%FT%T); grep -E "^(BIN|HEAD_ENV|GEOMEAN)" "$M/$N.txt" | while read -r l; do printf "%s\t%s\t%s\n" "$t" "$N-mfl" "$l"; done >> ~/labq/ledger.tsv
echo "MFL_DONE $M/$N.txt $((SECONDS - T0))"
