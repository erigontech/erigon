#!/usr/bin/env bash
# manifest-only-start-modes.sh — does a node come up clean with no
# preverified, in each of the three states a datadir can be in?
#
#   mode 1  fresh        no files, no database
#   mode 2  restart      files and database
#   mode 3  db removed   files, no database
#
# The three are one process over different data, so the check is the same
# in each: the node answers eth_blockNumber above the floor it stopped at.
# Preverified is off for every start, so the publisher's manifest is the
# only source a file can come from.
#
# Runs beside a soak: PORT_BASE shifts every port and DATADIR is its own.
#
#   PUBLISHER_ENR   required — from scripts/publisher-info.sh master
#   DATADIR         default /erigon/tmp/erigon-hoodi-manifest-modes
#   PORT_BASE       default 200
#   TIP_DEADLINE_SEC / RECOVERY_DEADLINE_SEC   bounds per mode
set -uo pipefail

DATADIR="${DATADIR:-/erigon/tmp/erigon-hoodi-manifest-modes}"
PORT_BASE="${PORT_BASE:-200}"
LOG="${LOG:-/tmp/erigon-hoodi-manifest-modes.log}"
LAUNCH_CMD="${LAUNCH_CMD:-scripts/erigon-launch-hoodi-soak.sh}"
TIP_DEADLINE_SEC="${TIP_DEADLINE_SEC:-3600}"
RECOVERY_DEADLINE_SEC="${RECOVERY_DEADLINE_SEC:-2700}"
RPC="http://127.0.0.1:$((19545 + PORT_BASE))"

if [[ -z "${PUBLISHER_ENR:-}" ]]; then
    echo "FAIL: PUBLISHER_ENR is required — this check is about the manifest route"
    exit 2
fi

ELPID=""
LAST_TAG=""
stage() { echo; echo "===== $(date -u +%H:%M:%S) :: $* ====="; }

eth_block_number() {
    curl -s -m 10 -X POST -H 'Content-Type: application/json' \
        --data '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}' \
        "$RPC" 2>/dev/null | sed -n 's/.*"result":"\([^"]*\)".*/\1/p'
}

hex_to_dec() { [[ -n "${1:-}" ]] && printf '%d\n' "$1" 2>/dev/null || echo 0; }

node_alive() { [[ -n "$ELPID" ]] && kill -0 "$ELPID" 2>/dev/null; }

# launch <tag> — archives the finished run's log under the tag it was
# launched with, so $LOG.<tag> is that mode's own log and not the next one's.
launch() {
    local tag="$1"
    [[ -e "$LOG" && -n "$LAST_TAG" ]] && mv "$LOG" "$LOG.$LAST_TAG"
    LAST_TAG="$tag"
    PORT_BASE="$PORT_BASE" DATADIR="$DATADIR" LOG="$LOG" \
        PUBLISHER_ENR="$PUBLISHER_ENR" BOOTSTRAP_FROM_PREVERIFIED=false \
        nohup $LAUNCH_CMD </dev/null >/dev/null 2>&1 &
    ELPID=$!
    echo "  launched pid=$ELPID (preverified off, PORT_BASE=$PORT_BASE)"
}

stop() {
    [[ -z "$ELPID" ]] && return 0
    kill "$ELPID" 2>/dev/null
    local end=$(( $(date +%s) + 120 ))
    while [[ $(date +%s) -lt $end ]] && kill -0 "$ELPID" 2>/dev/null; do sleep 2; done
    kill -9 "$ELPID" 2>/dev/null
    wait "$ELPID" 2>/dev/null
    ELPID=""
}
trap stop EXIT

# wait_for_head <label> <floor> <deadline> — a start is clean when the node
# answers and has reached the floor. A node that exited says so at once;
# that is the point of the check, not a timeout.
wait_for_head() {
    local label="$1" floor="$2" deadline="$3"
    local end=$(( $(date +%s) + deadline )) head last=-1 stagnant=0
    while [[ $(date +%s) -lt $end ]]; do
        if ! node_alive; then
            echo "FAIL [$label]: erigon exited during start — see $LOG"
            return 1
        fi
        head=$(hex_to_dec "$(eth_block_number)")
        if [[ $head -gt 0 && $head -ge $floor ]]; then
            echo "  OK [$label]: head=$head floor=$floor"
            return 0
        fi
        [[ $head -eq $last ]] && stagnant=$((stagnant + 1)) || stagnant=0
        last=$head
        echo "  $(date -u +%H:%M:%S) [$label] head=$head floor=$floor stagnation=$stagnant"
        sleep 30
    done
    echo "FAIL [$label]: head=${head:-0} did not reach $floor within ${deadline}s"
    return 1
}

stage "mode 1: fresh — no files, no database"
stop
rm -rf "$DATADIR"
mkdir -p "$DATADIR"
launch mode1
wait_for_head "fresh" 1 "$TIP_DEADLINE_SEC" || exit 1
FLOOR=$(hex_to_dec "$(eth_block_number)")

stage "mode 2: restart — files and database"
stop
launch mode2
wait_for_head "restart" "$FLOOR" "$RECOVERY_DEADLINE_SEC" || exit 1
FLOOR=$(hex_to_dec "$(eth_block_number)")

stage "mode 3: db removed — files, no database"
stop
rm -rf "$DATADIR/chaindata"
echo "  removed $DATADIR/chaindata"
launch mode3
wait_for_head "db removed" "$FLOOR" "$RECOVERY_DEADLINE_SEC" || exit 1

stop
[[ -e "$LOG" && -n "$LAST_TAG" ]] && mv "$LOG" "$LOG.$LAST_TAG"
stage "all three modes came up clean with no preverified"
