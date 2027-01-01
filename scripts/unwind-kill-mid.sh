#!/usr/bin/env bash
# unwind-kill-mid.sh — fire debug_setHead, SIGKILL erigon mid-unwind, restart,
# verify recovery. Directed repro at a fixed depth; the soak exercises the same
# interruption across every unwind mode when UNSTABLE_PROCESS=1.
#
# Usage:
#   scripts/unwind-kill-mid.sh [--rpc URL] [--log PATH] [--datadir PATH]
#                              [--depth N] [--kill-after SEC] [--iter N]
#                              [--launch CMD] [--out CSV]

set -u

LIB="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib"
# shellcheck source=scripts/lib/consumer-restart.sh
source "$LIB/consumer-restart.sh"

RPC="${RPC:-http://127.0.0.1:19545}"
LOG="${LOG:-/tmp/erigon-hoodi.log}"
DATADIR="${DATADIR:-/erigon/tmp/erigon-hoodi-soak.continuous}"
DEPTH="${DEPTH:-5000}"
KILL_AFTER_SEC="${KILL_AFTER_SEC:-15}"
ITER="${ITER:-3}"
LAUNCH_CMD="${LAUNCH_CMD:-scripts/erigon-launch-hoodi-soak.sh}"
RPC_READY_TIMEOUT_SEC="${RPC_READY_TIMEOUT_SEC:-900}"
RECOVERY_TIMEOUT_SEC="${RECOVERY_TIMEOUT_SEC:-5400}"
INTER_ITER_SLEEP_SEC="${INTER_ITER_SLEEP_SEC:-120}"
OUT="${OUT:-/tmp/unwind-kill-mid-$(date -u +%Y-%m-%dT%H%M%S).csv}"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --rpc) RPC="$2"; shift 2 ;;
        --log) LOG="$2"; shift 2 ;;
        --datadir) DATADIR="$2"; shift 2 ;;
        --depth) DEPTH="$2"; shift 2 ;;
        --kill-after) KILL_AFTER_SEC="$2"; shift 2 ;;
        --iter) ITER="$2"; shift 2 ;;
        --launch) LAUNCH_CMD="$2"; shift 2 ;;
        --out) OUT="$2"; shift 2 ;;
        -h|--help) sed -n '2,10p' "$0"; exit 0 ;;
        *) echo "unknown flag: $1" >&2; exit 2 ;;
    esac
done

# Run standalone there is no leg driver to inherit the pid from, so resolve it
# once by datadir — the publisher runs from a different one and must survive.
CONSUMER_PID_FILE="${CONSUMER_PID_FILE:-$LOG.pid}"
stale=$(consumer_pid_read)
if [[ -z "$stale" ]] || ! kill -0 "$stale" 2>/dev/null; then
    found=$(pgrep -f -- "--datadir=$DATADIR" | head -1 || true)
    if [[ -z "$found" ]]; then
        echo "FAIL: no erigon running on --datadir=$DATADIR" >&2
        exit 1
    fi
    consumer_pid_write "$found"
    echo "resolved consumer pid=$found from --datadir=$DATADIR"
fi

hex_to_dec() { printf '%d\n' "$1"; }
dec_to_hex() { printf '0x%x\n' "$1"; }

[[ -s "$OUT" ]] || echo "iter,pre_head,target,killed_at_head,post_restart_head,final_head,duration_sec,note" >"$OUT"
echo "unwind-kill-mid: rpc=$RPC datadir=$DATADIR depth=$DEPTH kill_after=${KILL_AFTER_SEC}s iter=$ITER out=$OUT"

OVERALL_RC=0
for ((i = 1; i <= ITER; i++)); do
    PRE_HEX=$(consumer_rpc_head)
    if [[ "$PRE_HEX" == "null" || -z "$PRE_HEX" ]]; then
        echo "iter $i: ABORT — eth_blockNumber null at start"
        echo "$i,,,,,,0,abort:no-head" >>"$OUT"
        OVERALL_RC=1
        break
    fi
    PRE=$(hex_to_dec "$PRE_HEX")
    TARGET=$((PRE - DEPTH))
    START_TS=$(date +%s)
    echo "iter $i: $(date +%T) pre_head=$PRE depth=$DEPTH target=$TARGET"

    curl -s --max-time 1800 -X POST -H "Content-Type: application/json" \
        --data "{\"jsonrpc\":\"2.0\",\"method\":\"debug_setHead\",\"params\":[\"$(dec_to_hex "$TARGET")\"],\"id\":1}" \
        "$RPC" >/dev/null 2>&1 &
    SETHEAD_PID=$!

    sleep "$KILL_AFTER_SEC"
    KILLED_HEAD=$(hex_to_dec "$(consumer_rpc_head)")
    echo "iter $i: killing at $(date +%T) head=$KILLED_HEAD"
    consumer_stop hard || OVERALL_RC=1
    wait "$SETHEAD_PID" 2>/dev/null || true

    consumer_relaunch
    POST_HEX=""
    rpc_end=$(($(date +%s) + RPC_READY_TIMEOUT_SEC))
    while [[ $(date +%s) -lt $rpc_end ]]; do
        POST_HEX=$(consumer_rpc_head)
        [[ -n "$POST_HEX" && "$POST_HEX" != "null" ]] && break
        sleep 5
    done
    if [[ -z "$POST_HEX" || "$POST_HEX" == "null" ]]; then
        echo "iter $i: ABORT — RPC didn't come back within ${RPC_READY_TIMEOUT_SEC}s"
        echo "$i,$PRE,$TARGET,$KILLED_HEAD,,,${RPC_READY_TIMEOUT_SEC},abort:rpc-timeout" >>"$OUT"
        OVERALL_RC=1
        break
    fi
    POST_HEAD=$(hex_to_dec "$POST_HEX")
    echo "iter $i: RPC alive at $(date +%T) post_restart_head=$POST_HEAD"

    NOTE="ok"
    if ! consumer_wait_head_above "$((PRE + 1))" "$RECOVERY_TIMEOUT_SEC" "iter $i recovery"; then
        NOTE="fail:recovery-timeout"
        OVERALL_RC=1
    fi
    FINAL_HEAD=$(hex_to_dec "$(consumer_rpc_head)")
    DURATION=$(($(date +%s) - START_TS))
    echo "$i,$PRE,$TARGET,$KILLED_HEAD,$POST_HEAD,$FINAL_HEAD,$DURATION,$NOTE" >>"$OUT"
    echo "iter $i: $NOTE duration=${DURATION}s final_head=$FINAL_HEAD"

    if [[ $OVERALL_RC -ne 0 ]]; then
        echo "iter $i: ABORTING further iters"
        break
    fi
    [[ $i -lt $ITER ]] && sleep "$INTER_ITER_SLEEP_SEC"
done

echo "=== unwind-kill-mid complete: rc=$OVERALL_RC csv=$OUT ==="
cat "$OUT"
exit "$OVERALL_RC"
