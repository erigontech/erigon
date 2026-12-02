#!/bin/bash
# mfl.sh NAME BASE HEAD [HEAD_ENV] (n0): paired mainnet A/B of two SHAs on the decision set (set.tsv).
# One round = one ~/lab/replay/run.sh pair on fresh clones of mainnet39_v3_src: every block goes to both nodes, the first node alternating per block.
# Odd rounds node A = BASE, even rounds node A = HEAD, so each pair of rounds sends every block first from each arm once.
# Env: ROUNDS (even, default 2), CPUS (both nodes, they never execute at the same time; default 3-7,11-15). Output ~/mfl/NAME.txt, ledger tag NAME-mfl.
set -uo pipefail
export PATH=$HOME/sdk/go1.27.1/bin:$PATH
N=$1 BASE=$2 HEAD=$3 HENV=${4:-} M=$HOME/mfl ROUNDS=${ROUNDS:-2} CPUS=${CPUS:-3-7,11-15} T0=$SECONDS
[ $((ROUNDS % 2)) = 0 ] || { echo "ROUNDS must be even"; exit 1; }
until t=$(date -u +%H:%M); [[ $t < 14:20 || ! $t < 18:00 ]] || [ -e ~/boxq/calls-done-$(date -u +%F) ]; do sleep 60; done
exec 8>/tmp/vmbench-calls.lock; flock 8

bash ~/lab/replay/bzb.sh "$BASE" && bash ~/lab/replay/bzb.sh "$HEAD" || exit 1
arm() { # arm SHA ENV TAG: prints the node command of one arm; an env stub gets a wrapper script
  local b=$HOME/bz/bin/erigon-${1:0:12}
  [ -z "$2" ] && { echo "$b"; return; }
  printf '#!/bin/sh\nexec env %s %s "$@"\n' "$2" "$b" > "$M/arm-$N-$3" && chmod +x "$M/arm-$N-$3" && echo "$M/arm-$N-$3"
}
BA=$(arm "$BASE" "" base) HA=$(arm "$HEAD" "$HENV" head)
for s in "$BASE" "$HEAD"; do
  b=$HOME/bz/bin/erigon-${s:0:12} a=$(go tool nm "$HOME/bz/bin/erigon-${s:0:12}" | awk '/vm\.\(\*EVM\)\.run$/{print $1}')
  echo "BIN ${s:0:12} sha256=$(sha256sum "$b" | cut -c1-16) EVMrun%64=$((16#$a % 64))"
done > "$M/$N.bins"
[ -n "$HENV" ] && echo "HEAD_ENV $HENV" >> "$M/$N.bins"

bash ~/lab/v3n0.sh pause
trap 'bash ~/lab/v3n0.sh resume' EXIT
LAST=$(awk 'NR > 1 && $1 - 26478428 > m {m = $1 - 26478428} END {print m}' "$M/set.tsv")
[ "$(wc -l < "$M/blocks.jsonl" 2>/dev/null)" = "$LAST" ] || head -n "$LAST" ~/bz/blocks-v3.jsonl > "$M/blocks.jsonl"
for r in $(seq 1 "$ROUNDS"); do
  if [ $((r % 2)) = 1 ]; then A=$BA B=$HA; else A=$HA B=$BA; fi
  SRC=/erigon-data/mainnet39_v3_src CPU=$CPUS CPU_B=$CPUS BIN_B=$B bash ~/lab/replay/run.sh "$N-r$r" "$A" "$M/blocks.jsonl" NEWPAYLOAD_PHASES=true > "$M/$N-r$r.out" 2>&1 \
    || { echo "RUN_FAIL $N-r$r"; tail -5 "$M/$N-r$r.out"; exit 1; }
done
{ cat "$M/$N.bins"; python3 -I "$M/mfl.py" "$N" "$ROUNDS"; } > "$M/$N.txt" || exit 1
t=$(date -u +%FT%T); grep -E "^(BIN|HEAD_ENV|GEOMEAN|ORDER)" "$M/$N.txt" | while read -r l; do printf "%s\t%s\t%s\n" "$t" "$N-mfl" "$l"; done >> ~/labq/ledger.tsv
echo "MFL_DONE $M/$N.txt $((SECONDS - T0))"
