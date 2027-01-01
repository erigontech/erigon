#!/usr/bin/env bash
# consumer-restart.sh — stop, relaunch and re-verify the soak's own node.
#
# Both the leg driver and the soak it runs interrupt the consumer, so the pid
# lives in a file rather than a shell variable: the driver's exit trap has to
# keep protecting the datadir across a restart its child performed, or a failed
# cycle leaves an orphan erigon writing to the datadir we meant to preserve.
#
# Callers set CONSUMER_PID_FILE, RPC, LOG, DATADIR and LAUNCH_CMD.

CONSUMER_PID_FILE="${CONSUMER_PID_FILE:-}"

consumer_pid_write() {
    [[ -n "$CONSUMER_PID_FILE" ]] || return 0
    printf '%s\n' "$1" >"$CONSUMER_PID_FILE"
}

consumer_pid_read() {
    [[ -n "$CONSUMER_PID_FILE" && -s "$CONSUMER_PID_FILE" ]] || return 0
    tr -dc '0-9' <"$CONSUMER_PID_FILE"
}

consumer_rpc_head() {
    curl -s --max-time 10 -X POST -H "Content-Type: application/json" \
        --data '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}' \
        "$RPC" | jq -r '.result // "null"'
}

# consumer_stop <graceful|hard> — SIGKILL is the point of the hard mode, so it
# never escalates from a signal the node can handle.
consumer_stop() {
    local mode="$1" pid
    pid=$(consumer_pid_read)
    if [[ -z "$pid" ]] || ! kill -0 "$pid" 2>/dev/null; then
        echo "  consumer-stop: no live pid (file=${CONSUMER_PID_FILE:-unset} pid=${pid:-none})"
        return 0
    fi
    if [[ "$mode" == "hard" ]]; then
        echo "  consumer-stop: SIGKILL pid=$pid"
        kill -9 "$pid" 2>/dev/null || true
    else
        echo "  consumer-stop: SIGTERM pid=$pid"
        kill "$pid" 2>/dev/null || true
        local _
        for _ in $(seq 1 30); do
            kill -0 "$pid" 2>/dev/null || break
            sleep 1
        done
        if kill -0 "$pid" 2>/dev/null; then
            echo "  consumer-stop: SIGKILL after 30s pid=$pid"
            kill -9 "$pid" 2>/dev/null || true
        fi
    fi
    local _w
    for _w in $(seq 1 60); do
        kill -0 "$pid" 2>/dev/null || return 0
        sleep 1
    done
    echo "  consumer-stop: pid=$pid still alive 60s after SIGKILL"
    return 1
}

# consumer_wait_rpc_down <sec> — the old process has to release the port before
# the next one binds it.
consumer_wait_rpc_down() {
    local end=$(($(date +%s) + $1)) r
    while [[ $(date +%s) -lt $end ]]; do
        r=$(consumer_rpc_head)
        if [[ "$r" == "null" || -z "$r" ]]; then
            return 0
        fi
        sleep 5
    done
    echo "  consumer-stop: previous erigon still answering RPC after ${1}s"
    return 1
}

consumer_relaunch() {
    # shellcheck disable=SC2086
    DATADIR="$DATADIR" LOG="$LOG" \
        nohup $LAUNCH_CMD </dev/null >/dev/null 2>&1 &
    local pid=$!
    consumer_pid_write "$pid"
    echo "  consumer-relaunch: pid=$pid"
}

# consumer_wait_head_above <floor> <deadline-sec> <label> — a node that cannot
# replay the block its files end in refuses to start rather than stalling, so
# the process check is the real verdict and the deadline only a backstop.
consumer_wait_head_above() {
    local floor="$1" deadline_sec="$2" label="$3"
    local end=$(($(date +%s) + deadline_sec))
    local pid h_hex head last=-1 stagnant=0
    local limit="${RECOVERY_STAGNATION_POLL_LIMIT:-80}"
    local poll="${CONSUMER_POLL_SEC:-30}"
    pid=$(consumer_pid_read)
    while [[ $(date +%s) -lt $end ]]; do
        if [[ -n "$pid" ]] && ! kill -0 "$pid" 2>/dev/null; then
            echo "  $label: erigon (pid $pid) exited — see $LOG"
            return 1
        fi
        h_hex=$(consumer_rpc_head)
        if [[ "$h_hex" == "null" || -z "$h_hex" ]]; then
            sleep 5
            continue
        fi
        head=$(printf '%d' "$h_hex")
        if [[ $head -ge $floor ]]; then
            echo "  $label: recovered head=$head floor=$floor"
            return 0
        fi
        if [[ $head -eq $last ]]; then
            stagnant=$((stagnant + 1))
        else
            stagnant=0
        fi
        last=$head
        echo "  $(date -u +%H:%M:%S) $label head=$head floor=$floor stagnation=$stagnant/$limit"
        if [[ $stagnant -ge $limit ]]; then
            echo "  $label: stagnated at head=$head (floor=$floor)"
            return 1
        fi
        sleep "$poll"
    done
    echo "  $label: did not reach head=$floor within ${deadline_sec}s (last head=${head:-none})"
    return 1
}
