#!/usr/bin/env bash
# unwind-fresh-sync-then-soak.sh — wipe the datadir, sync from scratch
# to live tip, then run the standard 3-scenario soak. Catches
# first-time-bootstrap interactions the running-datadir soak misses
# (initial OtterSync + manifest exchange + first Inventory snapshot +
# first retire/merge cycle into the new setHead path).
#
# Usage:
#   scripts/unwind-fresh-sync-then-soak.sh [--datadir PATH] [--rpc URL]
#                                          [--log PATH] [--iter N]
#                                          [--depths CSV] [--launch CMD]
#                                          [--sync-timeout SEC]
#
# Phases:
#   0. Stop any running erigon owning the datadir.
#   1. Wipe the datadir (rm -rf, then recreate empty).
#   2. Launch erigon (uses the standard launcher).
#   3. Wait for sync to live tip — head growth must slow to
#      ~chain-tip cadence (delta < 5 over a 30-second poll).
#   3a. Restart from the manifest the node holds, preverified disabled.
#   3b. The same restart with chaindata removed, so the node's own files
#       alone decide where execution resumes.
#   4. Run the standard 3-scenario soak with the configured depths.
#
# Designed to be a one-shot CI-equivalent — exit non-zero on any failure
# stage so a hands-off run produces a clear pass/fail.

set -u

# shellcheck source=scripts/lib/sync-liveness.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/sync-liveness.sh"
# shellcheck source=scripts/lib/unstable-process.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/unstable-process.sh"
# shellcheck source=scripts/lib/consumer-restart.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/consumer-restart.sh"
# shellcheck source=lib/regime-plan.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/regime-plan.sh"

DATADIR="${DATADIR:-/erigon/tmp/erigon-hoodi-soak.bkzAnZ}"
REBUILD_STAGNATION_POLL_LIMIT="${REBUILD_STAGNATION_POLL_LIMIT:-24}"
# PORT_BASE shifts every port this leg owns, the launcher's included, so a
# second leg can run beside a campaign. Phase 0 frees its required ports by
# killing whoever holds them, so a leg sharing ports with a running one takes
# that node down; the offset is what keeps the two apart. The node log is
# offset with them: two legs polling one log file each read the other's node
# and call their own dead.
export PORT_BASE="${PORT_BASE:-0}"
RPC="${RPC:-http://127.0.0.1:$((19545 + PORT_BASE))}"
if [[ "$PORT_BASE" -eq 0 ]]; then
    LOG="${LOG:-/tmp/erigon-hoodi.log}"
else
    LOG="${LOG:-/tmp/erigon-hoodi-p$PORT_BASE.log}"
fi
LAUNCH_CMD="${LAUNCH_CMD:-scripts/erigon-launch-hoodi-soak.sh}"
SOAK_CMD="${SOAK_CMD:-scripts/unwind-soak.sh}"
ITER="${ITER:-4}"
# DEPTHS: when unset (the common case), post-sync `integration regime-depths`
# computes them from the live commitment .kv file layout so each iter
# hits a distinct regime:
#   1. in changeset  — mode-A window (target above CanUnwindToBlockNum)
#   2. in mdbx       — mode-B, target step has no .kv file yet
#   3. volatile      — mode-B, target step is the one below the newest
#                      boundary, where files are still churning
#   4. per-step file — mode-B, target step in a settled .kv width==1
#   5. multi-step    — mode-B, target step in a merged .kv width>1
# The subcommand fails loudly if regime 4 or 5 is unreachable — never
# silently downgrades coverage. Regime 3 may be absent; the rest keep
# their numbers. Set DEPTHS to override (CSV).
# Slots each unwind regime gets per leg. Each regime draws its own count in
# [1, REGIME_REPEATS_MAX], so a leg can stack one regime deep enough to meet
# the files its own earlier unwinds rebuilt more than once — a flat count fixes
# the longest reachable run in advance. Set REGIME_REPEATS to pin a flat count
# instead (1 restores the single sweep); reproducers rely on that.
REGIME_REPEATS_MAX="${REGIME_REPEATS_MAX:-5}"
REGIME_REPEATS="${REGIME_REPEATS:-}"
# Re-read the regime bands before each iteration instead of trusting the
# plan drawn at leg start: merges and retires move them while the leg runs,
# and a stale band mislabels the mode in the CSV.
REGIME_REMEASURE="${REGIME_REMEASURE:-1}"
DEPTHS="${DEPTHS:-}"
# integration binary path — used by Phase 3.5 to compute regime targets.
INTEGRATION_BIN="${INTEGRATION_BIN:-./build/bin/integration}"
# Bounds for the regime-4 rebuild unwind (see
# force_perstep_commitment_rebuild). The unwind is a handful of steps,
# far shallower than any soak iteration, so these are safety nets.
REBUILD_SETHEAD_TIMEOUT_SEC="${REBUILD_SETHEAD_TIMEOUT_SEC:-3600}"
REBUILD_SETHEAD_LEASE_SEC="${REBUILD_SETHEAD_LEASE_SEC:-300}"
REBUILD_RECOVERY_TIMEOUT_SEC="${REBUILD_RECOVERY_TIMEOUT_SEC:-7200}"

# UNSTABLE_PROCESS=1 spreads a fixed budget of process interruptions over the
# leg instead of restarting twice at the same point, so across cycles every
# unwind mode meets every kind. Off by default: while a baseline defect is
# still being hunted, a failure has to be attributable without asking whether
# the harness caused it. The seed is recorded so a plan that does cause one
# can be replayed exactly.
UNSTABLE_PROCESS="${UNSTABLE_PROCESS:-0}"
UNSTABLE_BUDGET="${UNSTABLE_BUDGET:-2}"
UNSTABLE_SEED="${UNSTABLE_SEED:-$RANDOM}"
UNSTABLE_PLAN=""
UNSTABLE_SLOT0=""
# The soak interrupts the node too, so the live pid lives in a file: this
# script's exit trap has to keep protecting the datadir across a restart its
# child performed.
CONSUMER_PID_FILE="${CONSUMER_PID_FILE:-$LOG.pid}"
rm -f "$CONSUMER_PID_FILE"
SYNC_TIMEOUT_SEC="${SYNC_TIMEOUT_SEC:-1800}"
# Aggregator step size in txnums. Phase 5's disk-clean assertion needs
# this to convert v4 raw-txnum filenames to step indices for the shared
# partition check. Default is hoodi/mainnet (390625). If the launcher
# targets a chain with a different step size, override via env.
STEP_SIZE="${STEP_SIZE:-390625}"
SNAP_DIR_DEFAULT="$DATADIR/snapshots"
SNAP_DIR="${SNAP_DIR:-$SNAP_DIR_DEFAULT}"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --datadir) DATADIR="$2"; shift 2 ;;
        --rpc) RPC="$2"; shift 2 ;;
        --log) LOG="$2"; shift 2 ;;
        --iter) ITER="$2"; shift 2 ;;
        --depths) DEPTHS="$2"; shift 2 ;;
        --launch) LAUNCH_CMD="$2"; shift 2 ;;
        --sync-timeout) SYNC_TIMEOUT_SEC="$2"; shift 2 ;;
        --snap-dir) SNAP_DIR="$2"; shift 2 ;;
        -h|--help) sed -n '2,30p' "$0"; exit 0 ;;
        *) echo "unknown flag: $1" >&2; exit 2 ;;
    esac
done

# Track the erigon PID launched in Phase 2 so we kill it on any exit
# path (success, failure, or interrupt). Without this, a failed cycle
# leaves the erigon nohup'd and it keeps mutating the datadir we
# meant to preserve for post-mortem. Datadir mutating for hours after
# rc=1 is exactly what happened twice on 2026-07-30 before this trap.
ELPID=""
cleanup_erigon() {
    local filed
    filed=$(consumer_pid_read)
    [[ -n "$filed" ]] && ELPID="$filed"
    if [[ -n "$ELPID" ]] && kill -0 "$ELPID" 2>/dev/null; then
        echo "  cleanup: killing erigon pid=$ELPID"
        kill "$ELPID" 2>/dev/null || true
        for _ in 1 2 3 4 5 6 7 8 9 10; do
            kill -0 "$ELPID" 2>/dev/null || break
            sleep 1
        done
        if kill -0 "$ELPID" 2>/dev/null; then
            echo "  cleanup: SIGKILL erigon pid=$ELPID"
            kill -9 "$ELPID" 2>/dev/null || true
        fi
    fi
}
trap cleanup_erigon EXIT INT TERM

eth_block_number() {
    curl -s --max-time 10 -X POST -H "Content-Type: application/json" \
        --data '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}' \
        "$RPC" | jq -r '.result // "null"'
}
hex_to_dec() { printf '%d\n' "$1"; }

# Bounds for the Phase 3a/3b restarts. A restart with the database intact
# returns at once; one without it re-executes from the files frontier.
# The stagnation bound sits above the node's own storage-gate bound so the
# node names which gate is shut before the harness gives up on it.
RECOVERY_DEADLINE_SEC="${RECOVERY_DEADLINE_SEC:-5400}"
RECOVERY_STAGNATION_POLL_LIMIT="${RECOVERY_STAGNATION_POLL_LIMIT:-80}"

# The launcher truncates its stdout capture, so a restart moves the
# previous start's copy aside. Erigon's own rotating log under
# $DATADIR/logs survives a restart and is untouched.
rotate_launch_log() {
    local tag="$1"
    [[ -f "$LOG" ]] && mv "$LOG" "$LOG.$tag"
    return 0
}

# wait_for_rpc_down <deadline-sec> — the old process must have released
# the RPC port before the next one binds it.
wait_for_rpc_down() {
    local end=$(( $(date +%s) + $1 )) r
    while [[ $(date +%s) -lt $end ]]; do
        r=$(eth_block_number)
        if [[ "$r" == "null" || -z "$r" ]]; then
            return 0
        fi
        sleep 5
    done
    echo "FAIL: previous erigon still answering RPC after ${1}s"
    exit 1
}

# relaunch_consumer — bring the node back up through the same launcher with
# the same environment as the first launch. --snap.bootstrap-from-preverified
# is persisted in the datadir and the node refuses a restart that changes it,
# so what distinguishes a restart from a first start is the data, not a flag:
# the node holds a manifest and its own files, and the preverified list adds
# nothing it does not already have.
relaunch_consumer() {
    # shellcheck disable=SC2086
    DATADIR="$DATADIR" LOG="$LOG" \
        nohup $LAUNCH_CMD </dev/null >/dev/null 2>&1 &
    ELPID=$!
    consumer_pid_write "$ELPID"
    echo "  relaunched pid=$ELPID"
}

# wait_for_recovery <label> <floor-head> <deadline-sec> — a restarted node
# has recovered when it answers again and has executed back to where it
# stopped. The exit check is the point: a node that cannot replay the
# block its files end in refuses to start rather than stalling.
wait_for_recovery() {
    local label="$1" floor="$2" deadline_sec="$3"
    local end=$(( $(date +%s) + deadline_sec ))
    local h_hex head last=-1 stagnant=0
    while [[ $(date +%s) -lt $end ]]; do
        if ! liveness_node_alive "$ELPID"; then
            echo "FAIL: erigon (pid $ELPID) exited during $label — see $LOG"
            exit 1
        fi
        h_hex=$(eth_block_number)
        if [[ "$h_hex" == "null" || -z "$h_hex" ]]; then
            sleep 5
            continue
        fi
        head=$(hex_to_dec "$h_hex")
        if [[ $head -ge $floor ]]; then
            echo "  $label recovered: head=$head floor=$floor"
            return 0
        fi
        if [[ $head -eq $last ]]; then
            stagnant=$((stagnant + 1))
        else
            stagnant=0
        fi
        last=$head
        echo "  $(date -u +%H:%M:%S) $label head=$head floor=$floor stagnation=$stagnant/$RECOVERY_STAGNATION_POLL_LIMIT"
        if [[ $stagnant -ge $RECOVERY_STAGNATION_POLL_LIMIT ]]; then
            echo "FAIL: $label stagnated at head=$head (floor=$floor)"
            exit 1
        fi
        sleep 30
    done
    echo "FAIL: $label did not reach head=$floor within ${deadline_sec}s (last head=${head:-none})"
    exit 1
}

# restart_consumer <label> <log-tag> [--drop-chaindata]
restart_consumer() {
    local label="$1" tag="$2" drop="${3:-}"
    local floor
    floor=$(hex_to_dec "$(eth_block_number)")
    echo "  head before restart: $floor"
    cleanup_erigon
    wait_for_rpc_down 60
    if [[ "$drop" == "--drop-chaindata" ]]; then
        rm -rf "$DATADIR/chaindata"
        echo "  removed $DATADIR/chaindata"
    fi
    rotate_launch_log "$tag"
    relaunch_consumer
    wait_for_recovery "$label" "$floor" "$RECOVERY_DEADLINE_SEC"
}

# force_perstep_commitment_rebuild <target_block>
# A bootstrap whose commitment files all arrive merged has no per-step
# file, and at chain cadence the node is hours from the next step
# boundary that would build one. Unwinding into the shallowest merged
# boundary trims it; forward re-execution then lays the range down one
# step at a time. Returns non-zero if the node does not get back past
# where it started.
force_perstep_commitment_rebuild() {
    local target=$1
    local target_hex pre_head_hex pre_head op_id resp deadline remaining
    local last_head stagnation
    pre_head_hex=$(eth_block_number)
    if [[ "$pre_head_hex" == "null" || -z "$pre_head_hex" ]]; then
        echo "  rebuild: eth_blockNumber returned null"
        return 1
    fi
    pre_head=$(hex_to_dec "$pre_head_hex")
    if [[ $target -ge $pre_head ]]; then
        echo "  rebuild: target $target is not below head $pre_head"
        return 1
    fi
    target_hex=$(printf '0x%x' "$target")
    op_id="regime3-rebuild-${target}"
    echo "  rebuild: setHead $pre_head -> $target (depth $((pre_head - target)))"
    deadline=$(( $(date +%s) + REBUILD_SETHEAD_TIMEOUT_SEC ))
    while :; do
        remaining=$(( deadline - $(date +%s) ))
        [[ $remaining -le 0 ]] && break
        # The op id makes the node own the unwind: re-issuing the same
        # call re-attaches instead of starting a second one, so a reply
        # lost to the write deadline costs a round trip, not the run.
        # The lease must outlast the gap between asks, which is the node's
        # own attach wait of about two minutes.
        resp=$(curl -s --max-time "$remaining" -X POST -H "Content-Type: application/json" \
            --data "{\"jsonrpc\":\"2.0\",\"method\":\"debug_setHead\",\"params\":[\"$target_hex\",\"$op_id\",\"$(printf '0x%x' "$REBUILD_SETHEAD_LEASE_SEC")\"],\"id\":1}" \
            "$RPC")
        echo "$resp" | grep -q '"code":-32002' && continue
        [[ -z "$resp" ]] && { sleep 5; continue; }
        break
    done
    if echo "$resp" | grep -q '"error"'; then
        echo "  rebuild: setHead refused — $resp"
        return 1
    fi
    last_head=$target
    stagnation=0
    local last_dl=0 dl_now
    deadline=$(( $(date +%s) + REBUILD_RECOVERY_TIMEOUT_SEC ))
    while [[ $(date +%s) -lt $deadline ]]; do
        sleep 30
        local now_hex now
        now_hex=$(eth_block_number)
        if [[ "$now_hex" == "null" || -z "$now_hex" ]]; then
            if ! liveness_node_alive "$ELPID"; then
                echo "  rebuild: erigon (pid $ELPID) exited — see $LOG"
                return 1
            fi
            continue
        fi
        now=$(hex_to_dec "$now_hex")
        # The CL refetches the unwound gap before the EL can execute any
        # of it, so head sits still while real work happens. Credit that
        # or the guard fires on a healthy recovery.
        dl_now=$(liveness_work_count "$DATADIR/snapshots")
        if [[ $now -gt $last_head || $dl_now -ne $last_dl ]]; then
            stagnation=0
        else
            stagnation=$((stagnation + 1))
            # Same bound as Phase 3: stay above Caplin's 5-minute
            # stale-progress handover so its own recovery goes first.
            if [[ $stagnation -ge $REBUILD_STAGNATION_POLL_LIMIT ]]; then
                echo "  rebuild: no head or download progress for $((REBUILD_STAGNATION_POLL_LIMIT * 30))s (head=$now dl=$dl_now)"
                return 1
            fi
        fi
        last_dl=$dl_now
        last_head=$now
        echo "  rebuild: head=$now dl=$dl_now (back to $pre_head)"
        [[ $now -ge $pre_head ]] && return 0
    done
    echo "  rebuild: did not return to $pre_head within ${REBUILD_RECOVERY_TIMEOUT_SEC}s (reached $last_head)"
    return 1
}

stage() {
    local msg="$1"
    echo
    echo "===== $(date -u +%H:%M:%S) :: $msg ====="
}

# Phase 0: stop any running erigon on OUR datadir AND anything hogging
# the ports we need. Without the port check, a leftover erigon from an
# earlier run on a DIFFERENT datadir goes undetected here — the new
# launcher then fails to bind (address already in use), silently dies,
# and the driver ends up talking to the leftover erigon, producing
# results attributed to the wrong code/state.
stage "Phase 0: stop any running erigon owning $DATADIR + free required ports"
existing_pids=$(pgrep -af "build/bin[^/]*/erigon.*$(basename "$DATADIR")" | awk '{print $1}' || true)
if [[ -n "$existing_pids" ]]; then
    echo "  killing datadir-owning pids: $existing_pids"
    echo "$existing_pids" | xargs -r kill 2>/dev/null || true
    sleep 5
    still=$(pgrep -af "build/bin[^/]*/erigon.*$(basename "$DATADIR")" | awk '{print $1}' || true)
    if [[ -n "$still" ]]; then
        echo "  SIGKILL stragglers: $still"
        echo "$still" | xargs -r kill -9 2>/dev/null || true
        sleep 3
    fi
else
    echo "  no datadir-owning erigon"
fi

# Ports used by scripts/erigon-launch-hoodi-soak.sh. Every one must be
# free before Phase 2, and an unclearable port aborts the run: the
# launcher would fail to bind and die quietly, leaving the driver
# talking to whichever node already owns the port and attributing its
# results to this build.
#
# This waits rather than sampling once. A SIGKILLed node releases its
# listening socket some time after it stops being a process, so right
# after a preceding leg's cleanup the port is still bound with no pid
# left to kill.
REQUIRED_PORTS=()
for _p in 19545 19551 11590 43369 31503 4750 4751 8490 6260 9260; do
    REQUIRED_PORTS+=($((_p + PORT_BASE)))
done
PORT_FREE_TIMEOUT_S="${PORT_FREE_TIMEOUT_S:-60}"

# ports_held prints one "<port> <pid>" line per still-bound required
# port, with pid "-" when the socket has outlived its process. TCP and
# UDP share the field layout: $4 local address, $6 process.
ports_held() {
    local bound port pid
    bound=$( { ss -ltnp 2>/dev/null; ss -lunp 2>/dev/null; } )
    for port in "${REQUIRED_PORTS[@]}"; do
        pid=$(awk -v p=":$port\$" '$4 ~ p {n=split($6,a,","); for(i=1;i<=n;i++) if(a[i] ~ /pid=/){split(a[i],b,"="); print b[2]; exit}}' <<<"$bound")
        if [[ -n "$pid" ]]; then
            echo "$port $pid"
        elif awk -v p=":$port\$" '$4 ~ p {found=1} END{exit !found}' <<<"$bound"; then
            echo "$port -"
        fi
    done
}

port_wait_deadline=$((SECONDS + PORT_FREE_TIMEOUT_S))
port_wait_pass=0
while :; do
    held=$(ports_held)
    if [[ -z "$held" ]]; then
        break
    fi
    while read -r port pid; do
        [[ -z "$port" ]] && continue
        if [[ "$pid" == "-" ]]; then
            (( port_wait_pass % 10 == 0 )) && echo "  port $port bound with no owning process — waiting for teardown"
        else
            cmd=$(ps -p "$pid" -o comm= 2>/dev/null || echo "unknown")
            echo "  port $port held by pid=$pid ($cmd) — killing"
            kill -9 "$pid" 2>/dev/null || true
        fi
    done <<<"$held"
    if (( SECONDS >= port_wait_deadline )); then
        echo "FAIL: required ports still held after ${PORT_FREE_TIMEOUT_S}s of Phase 0 cleanup — aborting"
        while read -r port pid; do
            [[ -z "$port" ]] && continue
            cmd=$(ps -p "$pid" -o comm= 2>/dev/null || echo "-")
            echo "  port $port held by pid=$pid ($cmd)"
        done <<<"$(ports_held)"
        exit 1
    fi
    port_wait_pass=$((port_wait_pass + 1))
    sleep 1
done
echo "  ports clear"

# Phase 1: wipe.
stage "Phase 1: wipe $DATADIR"
if [[ "${SKIP_WIPE:-0}" == "1" ]]; then
    echo "  SKIP_WIPE=1 — reusing existing datadir"
else
    if [[ ! -d "$DATADIR" ]]; then
        echo "  datadir does not exist; creating fresh"
    fi
    rm -rf "$DATADIR"
    mkdir -p "$DATADIR"
    echo "  wiped + recreated"
fi

# Phase 2: launch.
stage "Phase 2: launch erigon ($LAUNCH_CMD)"
# shellcheck disable=SC2086
DATADIR="$DATADIR" LOG="$LOG" nohup $LAUNCH_CMD </dev/null >/dev/null 2>&1 &
ELPID=$!
consumer_pid_write "$ELPID"
echo "  launched pid=$ELPID"

# Phase 3: wait for sync to live tip. Strategy:
#   a. wait for RPC alive (head > 0).
#   b. record the first non-zero head as the "bootstrap floor" — this
#      is typically the snapshot tip the EL bootstraps to BEFORE
#      Caplin starts pushing forward blocks. A stable-at-bootstrap-floor
#      head is NOT "live tip"; it's "EL wedged waiting for Caplin."
#   c. poll head every 30s; require head > bootstrap_floor + LIVE_TIP_FORWARD
#      AND delta in [0, 5] for 2 consecutive polls — i.e., EL has
#      actually executed past the snapshot tip into Caplin-delivered
#      territory and the chain is now at live cadence.
#
# LIVE_TIP_FORWARD default = 10000: must exceed the deepest mode_a
# unwind depth AND give Caplin's BlockCollector cache enough forward
# window to bridge the recovery. Live-caught 2026-06-14: with
# LIVE_TIP_FORWARD=100, mode_a depth=50 unwind succeeded but recovery
# wedged because Caplin's BlockCollector cache started ABOVE the
# post-unwind head and the gap blocks weren't in snapshots. See
# memory pin 2026-06-14-gate1-soak-architectural-fixes (bug 6).
# Liveness: head or the snapshot file count must advance between polls.
# Stagnation = no advancement for SYNC_STAGNATION_POLL_LIMIT consecutive
# polls. The fail signal is stagnation, NOT a wall-clock timeout —
# slow-but-progressing sync (e.g. 1k blk/min catching up from snapshot
# tip to live) should be tolerated, not false-failed.
# SYNC_HARD_DEADLINE_SEC is the backstop for a wedge the stagnation gate
# somehow misses. See scripts/lib/sync-liveness.sh.
#
# The limit must stay above Caplin's own stale-progress recovery, which
# abandons ForwardSync for ChainTipSync after 5 minutes of a frozen slot
# on a pre-Gloas chain (forward_sync.go). At 10 polls the two were equal
# and the harness won by 14 seconds, reporting a wedge the node was
# about to clear by design. A stall only counts as a failure once the
# node's own recovery has had its turn and still not moved.
SYNC_STAGNATION_POLL_LIMIT="${SYNC_STAGNATION_POLL_LIMIT:-24}"

# While the head still sits on the snapshot tip the node is downloading
# execution history between that tip and the live tip. The head cannot move
# during it and no snapshot file lands, so neither liveness input advances and
# the gate counts a working node as stagnant. Observed 2026-12-08: a 46917
# block gap ran at ~100 blk/s and reached 13 of 24 polls before the head moved.
# The gap is however stale the preverified set is, which rolls about twice a
# week, so a larger one exceeds the bound and fails a healthy node.
#
# A log line is deliberately not used as a third input — see
# scripts/lib/sync-liveness.sh on why — and the chaindata size advances on a
# spinning node as readily as on a working one, so it would weaken the gate
# rather than inform it. Bound the phase instead: the limit is finite, so a
# node genuinely wedged on the snapshot tip is still caught, only later.
SYNC_BOOTSTRAP_STAGNATION_POLL_LIMIT="${SYNC_BOOTSTRAP_STAGNATION_POLL_LIMIT:-60}"

# stagnation_limit_for_phase returns the poll bound for the phase the sync is
# in: the backfill bound while the head has not advanced past the snapshot tip,
# the steady bound after.
stagnation_limit_for_phase() {
    local past_floor=$1
    if [[ $past_floor -le 0 ]]; then
        echo "$SYNC_BOOTSTRAP_STAGNATION_POLL_LIMIT"
    else
        echo "$SYNC_STAGNATION_POLL_LIMIT"
    fi
}
SYNC_HARD_DEADLINE_SEC="${SYNC_HARD_DEADLINE_SEC:-14400}"
stage "Phase 3: wait for live tip (chain-cadence gate: delta in [1,5] for 2 consecutive polls, past_floor>0; stagnation stall=${SYNC_STAGNATION_POLL_LIMIT} polls)"
bootstrap_floor=0
stable_count=0
sync_end=$(( $(date +%s) + SYNC_HARD_DEADLINE_SEC ))
liveness_reset
while [[ $(date +%s) -lt $sync_end ]]; do
    h_hex=$(eth_block_number)
    if [[ "$h_hex" == "null" || -z "$h_hex" ]]; then
        # An unreachable node prints nothing on this path, so a crash
        # would read as a slow poll until the hard deadline.
        if ! liveness_node_alive "$ELPID"; then
            echo "FAIL: erigon (pid $ELPID) exited during sync — see $LOG"
            exit 1
        fi
        sleep 5
        continue
    fi
    head=$(hex_to_dec "$h_hex")
    dl_progress_now=$(liveness_work_count "$DATADIR/snapshots")
    if [[ $LIVENESS_HAVE_BASELINE -eq 0 ]]; then
        liveness_tick "$head" "$dl_progress_now"
        echo "  $(date -u +%H:%M:%S) initial head=$head"
        if [[ $head -gt 0 ]]; then
            bootstrap_floor=$head
            echo "  bootstrap_floor=$bootstrap_floor (snapshot tip; not yet live tip)"
        fi
        sleep 30
        continue
    fi
    delta=$((head - LIVENESS_PREV_HEAD))
    liveness_tick "$head" "$dl_progress_now"
    if [[ $bootstrap_floor -eq 0 && $head -gt 0 ]]; then
        bootstrap_floor=$head
        echo "  bootstrap_floor=$bootstrap_floor (snapshot tip; not yet live tip)"
    fi
    past_floor=$((head - bootstrap_floor))
    stagnation_limit=$(stagnation_limit_for_phase "$past_floor")
    echo "  $(date -u +%H:%M:%S) head=$head delta=$delta past_floor=$past_floor stagnation=${LIVENESS_STAGNANT}/${stagnation_limit}"
    # Live tip = block advancing at chain cadence (delta in [1,5]) for
    # two consecutive polls. Historic gate was `past_floor >=
    # LIVE_TIP_FORWARD` (default 10k) which is unreachable when the
    # preverified snapshot tip is close to live tip — as it is between
    # preverified rolls (twice/week). Anchor on cadence, not absolute
    # advance-past-bootstrap.
    if [[ $delta -ge 1 && $delta -le 5 && $past_floor -gt 0 ]]; then
        stable_count=$((stable_count + 1))
        if [[ $stable_count -ge 2 ]]; then
            echo "  live tip reached: head=$head delta=$delta past_floor=$past_floor (chain cadence for 2 polls)"
            break
        fi
    else
        stable_count=0
    fi
    if [[ $LIVENESS_STAGNANT -ge $stagnation_limit ]]; then
        echo "FAIL: sync stagnated — nothing has advanced for $((stagnation_limit * 30))s (last head=$head, past_floor=$past_floor); process likely wedged"
        exit 1
    fi
    sleep 30
done

if [[ $(date +%s) -ge $sync_end ]]; then
    echo "FAIL: sync did not reach live tip within hard deadline ${SYNC_HARD_DEADLINE_SEC}s (last head=$head, stagnation=${LIVENESS_STAGNANT}/${stagnation_limit:-$SYNC_STAGNATION_POLL_LIMIT})"
    exit 1
fi

# Phase 3a / 3b: a start is a resume. The set a node assembled for itself
# is not the set a supplier advertised, and dropping chaindata puts the
# question to the files alone: execution then
# resumes inside the block the values frontier lands in, and that block's
# prefix is replayable only if the history of the step below the frontier
# is held — the rule in Storage.Startability. A set that fails it does not
# stall, it refuses to start.
if [[ "$UNSTABLE_PROCESS" == "1" ]]; then
    UNSTABLE_SLOT0=$(unstable_bootstrap_kind "$UNSTABLE_SEED")
    stage "Phase 3a/3b: unstable-process bootstrap (seed=$UNSTABLE_SEED kind=$UNSTABLE_SLOT0)"
    case "$UNSTABLE_SLOT0" in
        restart)
            restart_consumer "restart" "start1"
            ;;
        restart-dropdb)
            restart_consumer "restart without chaindata" "start1" --drop-chaindata
            ;;
        *)
            echo "  plan places no interruption before the first unwind"
            ;;
    esac
else
    stage "Phase 3a: restart from the files the node holds"
    restart_consumer "restart" "start1"

    stage "Phase 3b: restart with chaindata removed"
    restart_consumer "restart without chaindata" "start2" --drop-chaindata
fi

# Phase 3.5: compute DEPTHS from live file layout via `integration
# regime-depths`. Requires regimes 1, 2, 4 and 5 to be reachable — a per-step
# commitment .kv file must exist for regime 4. When the bootstrap set
# has none, unwind into the shallowest merged boundary so forward
# re-execution builds one; waiting cannot help, since at chain cadence
# the next step boundary is hours away. The cap covers the case where
# a retire is genuinely in flight.
if [[ -z "$DEPTHS" ]]; then
    stage "Phase 3.5: compute DEPTHS from live commitment .kv file layout"
    if [[ ! -x "$INTEGRATION_BIN" ]]; then
        echo "FAIL: integration binary not found at $INTEGRATION_BIN"
        echo "  build with: make integration"
        exit 1
    fi
    # A regime mismatch is a binary mismatch until proven otherwise, so say
    # which binary answered rather than leaving it to be inferred.
    echo "  regime-depths binary: $INTEGRATION_BIN (built $(date -r "$INTEGRATION_BIN" '+%F %T'))"
    RD_OUT="$(mktemp)"
    RD_START=$(date +%s)
    RD_HARDCAP_SEC=${RD_HARDCAP_SEC:-5400}
    RD_POLL_SEC=${RD_POLL_SEC:-30}
    RD_ATTEMPT=0
    RD_REBUILT=false
    while true; do
        RD_ATTEMPT=$((RD_ATTEMPT + 1))
        if "$INTEGRATION_BIN" regime-depths --datadir="$DATADIR" --chain=hoodi >"$RD_OUT" 2>&1; then
            break
        fi
        # Read reason. regime-depths returns the error, so main prints it bare;
        # older binaries logged it with an [EROR] prefix.
        REASON=$(grep -E 'regime [0-9]+ unreachable' "$RD_OUT" | head -1 | sed 's/.*\[EROR[^]]*\] //')
        if ! echo "$REASON" | grep -q 'regime 4 unreachable'; then
            echo "FAIL: integration regime-depths returned nonzero (non-regime-4 reason)"
            cat "$RD_OUT"
            rm -f "$RD_OUT"
            exit 1
        fi
        # Whether the bootstrap set ships a per-step commitment file is
        # the producer's merge policy, not ours, and polling cannot
        # change it. When regime-depths names an unwind that would build
        # one, take it — once.
        REBUILD_TARGET=$(grep -oE '^REBUILD_TARGET=[0-9]+' "$RD_OUT" | tail -1 | cut -d= -f2)
        if [[ "$RD_REBUILT" == "false" && -n "$REBUILD_TARGET" ]]; then
            RD_REBUILT=true
            echo "  no per-step commitment file in the bootstrap set — forcing one via setHead to $REBUILD_TARGET"
            if ! force_perstep_commitment_rebuild "$REBUILD_TARGET"; then
                echo "FAIL: could not rebuild a per-step commitment file for regime 4"
                cat "$RD_OUT"
                rm -f "$RD_OUT"
                exit 1
            fi
            continue
        fi
        ELAPSED=$(( $(date +%s) - RD_START ))
        if [[ $ELAPSED -ge $RD_HARDCAP_SEC ]]; then
            echo "FAIL: regime-depths timed out after ${RD_HARDCAP_SEC}s waiting for a per-step commitment .kv file (regime 4)"
            cat "$RD_OUT"
            rm -f "$RD_OUT"
            exit 1
        fi
        echo "  attempt $RD_ATTEMPT: $REASON — waiting ${RD_POLL_SEC}s for next retire (elapsed ${ELAPSED}s / cap ${RD_HARDCAP_SEC}s)"
        sleep "$RD_POLL_SEC"
    done
    echo "  regime-depths output (attempt $RD_ATTEMPT):"
    grep -E '^regime=|^DEPTHS=|^REGIMES=' "$RD_OUT" | sed 's/^/    /'
    DEPTHS="$(grep -E '^DEPTHS=' "$RD_OUT" | tail -1 | sed 's/^DEPTHS=//')"
    # regime-depths now states the regimes rather than leaving them to be
    # inferred from position: regime 3 can be absent, and inferring would
    # relabel a settled per-step file as a volatile one.
    BASE_REGIMES="$(grep -E '^REGIMES=' "$RD_OUT" | tail -1 | sed 's/^REGIMES=//')"

    if [[ "${RANDOMIZE_DEPTHS:-false}" == "true" ]]; then
        # Randomized soak: shuffle regime order + pick random block within
        # each regime's [lo, hi] range. Non-aligned targets surface bugs
        # that only fire when writable-shadow-fill doesn't align with step
        # boundaries (see [[2026-06-20-88-gas-diff-root-cause]]).
        RANDOM_SEED="${RANDOM_SEED:-$(openssl rand -hex 16)}"
        echo "  RANDOMIZE_DEPTHS=true RANDOM_SEED=$RANDOM_SEED"
        declare -A R_LO R_HI
        while read -r line; do
            r=$(echo "$line" | grep -oE 'regime=[0-9]+' | cut -d= -f2)
            lo=$(echo "$line" | grep -oE ' lo=[0-9]+' | cut -d= -f2)
            hi=$(echo "$line" | grep -oE ' hi=[0-9]+' | cut -d= -f2)
            if [[ -n "$r" && -n "$lo" && -n "$hi" ]]; then
                R_LO[$r]=$lo
                R_HI[$r]=$hi
            fi
        done < <(grep -E '^regime=' "$RD_OUT")
        # Regimes 1, 2, 4 and 5 are mandatory. Regime 3 — the volatile
        # snapshot range — is absent when no step sits below the newest
        # boundary, and the rotation simply runs without it rather than
        # renumbering the others.
        for _r in 1 2 4 5; do
            if [[ -z "${R_LO[$_r]:-}" ]]; then
                echo "FAIL: regime-depths did not emit lo/hi for mandatory regime $_r"
                cat "$RD_OUT"
                rm -f "$RD_OUT"
                exit 1
            fi
        done
        AVAIL_REGIMES=()
        for _r in 1 2 3 4 5; do
            [[ -n "${R_LO[$_r]:-}" ]] && AVAIL_REGIMES+=("$_r")
        done
        echo "  regimes available: ${AVAIL_REGIMES[*]}"
        head_hex=$(eth_block_number)
        HEAD_NOW=$(hex_to_dec "$head_hex")
        if [[ -n "$REGIME_REPEATS" ]]; then
            SHUFFLED=$(regime_multiset "$REGIME_REPEATS" "${AVAIL_REGIMES[@]}" \
                | regime_shuffle "$RANDOM_SEED-order")
            _repeats_desc="repeats=$REGIME_REPEATS (flat)"
        else
            SHUFFLED=$(regime_repeats_multiset "$RANDOM_SEED" "$REGIME_REPEATS_MAX" "${AVAIL_REGIMES[@]}" \
                | regime_shuffle "$RANDOM_SEED-order")
            _repeats_desc="repeats<=$REGIME_REPEATS_MAX (per-regime draw:$(for _r in "${AVAIL_REGIMES[@]}"; do
                printf ' %s=%s' "$_r" "$(grep -c "^$_r\$" <<< "$SHUFFLED")"; done))"
        fi
        ITER=$(grep -c . <<< "$SHUFFLED")
        echo "  regime $_repeats_desc iters=$ITER order=$(tr '\n' ',' <<< "$SHUFFLED" | sed 's/,$//')"
        DEPTHS=""
        _iter=0
        while read -r regime; do
            [[ -z "$regime" ]] && continue
            _iter=$((_iter + 1))
            lo=${R_LO[$regime]}
            hi=${R_HI[$regime]}
            if [[ "$lo" -gt "$hi" ]]; then
                echo "FAIL: iter=$_iter regime=$regime has inverted range lo=$lo > hi=$hi (regime-depths emitter bug); refusing to pick a random target (would silently pick depth=HEAD → target near genesis → mode-B WSP-window rejection)"
                exit 1
            fi
            target=$(shuf -i "$lo-$hi" -n 1 \
                --random-source=<(openssl enc -aes-256-ctr -pass "pass:$RANDOM_SEED-depth-$_iter" -nosalt < /dev/zero 2>/dev/null))
            if [[ -z "$target" ]]; then
                echo "FAIL: iter=$_iter regime=$regime shuf returned empty from lo=$lo hi=$hi (invalid range not caught upstream)"
                exit 1
            fi
            depth=$((HEAD_NOW - target))
            DEPTHS="${DEPTHS:+$DEPTHS,}$depth"
            echo "    iter=$_iter regime=$regime lo=$lo hi=$hi target=$target depth=$depth"
        done <<< "$SHUFFLED"
        rm -f "$RD_OUT"
        if [[ -z "$DEPTHS" ]]; then
            echo "FAIL: randomized DEPTHS is empty"
            exit 1
        fi
        # REGIMES parallels DEPTHS — regime index (1..5) per iter.
        # The soak driver maps regime → mode for the CSV label, db-outwards:
        #   regime 1 = mode-a (target in changeset, no unwind)
        #   regime 2 = mode-b (target past changeset, in MDBX writable-shadow)
        #   regime 3 = mode-c (target in the volatile snapshot range)
        #   regime 4 = mode-d (target in a settled per-step retired .kv)
        #   regime 5 = mode-e (target in a merged/multi-step .kv — split-emit case)
        REGIMES=""
        _iter=0
        while read -r regime; do
            [[ -z "$regime" ]] && continue
            _iter=$((_iter + 1))
            REGIMES="${REGIMES:+$REGIMES,}$regime"
        done <<< "$SHUFFLED"
        echo "  DEPTHS=$DEPTHS (randomized, seed=$RANDOM_SEED)"
        echo "  REGIMES=$REGIMES"
        # FORCE_REGIME=N overrides every iter's regime to N (e.g. 3 for
        # mode-C, 4 for mode-D). Depths stay per-regime (each iter uses
        # the FORCE_REGIME's [lo, hi] band). Used to reproduce a single
        # class of failure without wasting iters on other regimes.
        if [[ -n "${FORCE_REGIME:-}" ]]; then
            fr="$FORCE_REGIME"
            REGIMES=""
            DEPTHS=""
            lo=${R_LO[$fr]}
            hi=${R_HI[$fr]}
            for ((_i=1; _i<=ITER; _i++)); do
                target=$(shuf -i "$lo-$hi" -n 1 \
                    --random-source=<(openssl enc -aes-256-ctr -pass "pass:$RANDOM_SEED-fr-$_i" -nosalt < /dev/zero 2>/dev/null))
                depth=$((HEAD_NOW - target))
                DEPTHS="${DEPTHS:+$DEPTHS,}$depth"
                REGIMES="${REGIMES:+$REGIMES,}$fr"
            done
            echo "  FORCE_REGIME=$fr overrode DEPTHS=$DEPTHS REGIMES=$REGIMES"
        elif [[ -n "${REGIME_CYCLE:-}" ]]; then
            # REGIME_CYCLE=a,b,c,... cycles per-iter regimes through the
            # given CSV pattern (iter 1 → a, iter 2 → b, ..., wrapping at
            # end). Depths stay per-regime — each iter picks a random
            # target in its regime's [lo, hi] band. Used by the mode-C
            # v4 history-family verify (REGIME_CYCLE=3,3,2) to exercise
            # the write path (mode-C emits paired v4 .v/.ef) alongside
            # the read path (subsequent mode-C and mode-B read them back)
            # without spending iters on regimes 1/4 that aren't under test.
            IFS=',' read -ra RC_ARR <<< "$REGIME_CYCLE"
            REGIMES=""
            DEPTHS=""
            for ((_i=1; _i<=ITER; _i++)); do
                idx=$(( (_i - 1) % ${#RC_ARR[@]} ))
                r=${RC_ARR[$idx]}
                lo=${R_LO[$r]}
                hi=${R_HI[$r]}
                target=$(shuf -i "$lo-$hi" -n 1 \
                    --random-source=<(openssl enc -aes-256-ctr -pass "pass:$RANDOM_SEED-rc-$_i" -nosalt < /dev/zero 2>/dev/null))
                depth=$((HEAD_NOW - target))
                DEPTHS="${DEPTHS:+$DEPTHS,}$depth"
                REGIMES="${REGIMES:+$REGIMES,}$r"
            done
            echo "  REGIME_CYCLE=$REGIME_CYCLE overrode DEPTHS=$DEPTHS REGIMES=$REGIMES"
        fi
    else
        rm -f "$RD_OUT"
        if [[ -z "$DEPTHS" ]]; then
            echo "FAIL: regime-depths did not emit DEPTHS= line"
            exit 1
        fi
        # If ITER exceeds the 4-regime depth count, cycle the pattern so
        # every iter still targets a distinct regime (r1,r2,r3,r4,r1,...).
        BASE_DEPTHS="$DEPTHS"
        BASE_COUNT=$(echo "$BASE_DEPTHS" | tr ',' '\n' | wc -l)
        if [[ $ITER -gt $BASE_COUNT ]]; then
            DEPTHS=""
            for ((_i=0; _i<ITER; _i++)); do
                _idx=$((_i % BASE_COUNT + 1))
                _d=$(echo "$BASE_DEPTHS" | cut -d, -f$_idx)
                DEPTHS="${DEPTHS:+$DEPTHS,}$_d"
            done
            echo "  cycled $BASE_COUNT depths to fill ITER=$ITER"
        fi
        echo "  DEPTHS=$DEPTHS"
        # REGIMES comes from regime-depths' own REGIMES= line, cycled the same
        # way as DEPTHS. Never inferred from position: regime 3 can be absent,
        # and inferring would relabel a settled per-step file as volatile.
        REGIMES=""
        for ((_i=0; _i<ITER; _i++)); do
            _idx=$((_i % BASE_COUNT + 1))
            _r=$(echo "$BASE_REGIMES" | cut -d, -f$_idx)
            REGIMES="${REGIMES:+$REGIMES,}${_r:-$_idx}"
        done
        echo "  REGIMES=$REGIMES"
    fi
fi

# Phase 4: soak.
if [[ "$UNSTABLE_PROCESS" == "1" ]]; then
    UNSTABLE_PLAN=$(unstable_plan "$UNSTABLE_SEED" "$ITER" "$UNSTABLE_BUDGET")
    echo "  unstable plan over $ITER iters (budget=$UNSTABLE_BUDGET): $(echo "$UNSTABLE_PLAN" | tr '\n' ' ')"
fi

stage "Phase 4: run soak (iter=$ITER depths=$DEPTHS)"
SOAK_OUT="/tmp/unwind-fresh-then-soak-$(date -u +%Y-%m-%dT%H%M%S).csv"
SOAK_DRIVER_LOG="/tmp/unwind-fresh-then-soak-driver.log"
set -o pipefail
# The soak polls the consumer for liveness. Name it by pid: a bare
# process-name match also sees the publisher, which outlives any crash.
ERIGON_PID="$ELPID" UNSTABLE_PLAN="$UNSTABLE_PLAN" \
    DATADIR="$DATADIR" LAUNCH_CMD="$LAUNCH_CMD" CONSUMER_PID_FILE="$CONSUMER_PID_FILE" \
    REGIME_REMEASURE="$REGIME_REMEASURE" INTEGRATION_BIN="$INTEGRATION_BIN" \
    REGIME_SEED="${RANDOM_SEED:-}" \
    "$SOAK_CMD" --rpc "$RPC" --log "$LOG" --iter "$ITER" \
    --depths "$DEPTHS" --regimes "${REGIMES:-}" \
    --snap-dir "$SNAP_DIR" --out "$SOAK_OUT" \
    2>&1 | tee "$SOAK_DRIVER_LOG"
SOAK_RC=${PIPESTATUS[0]}
set +o pipefail

# Phase 5: disk-clean assertion. After all iters + forward-recovery,
# domain .kv files for each domain must form a partition (sorted by
# fromStep, each file's fromStep = previous file's toStep — no gaps,
# no overlaps). Every sidecar (.torrent) and accessor (.kvi, .bt,
# .kvei) must have a matching .kv. Failures indicate Provider.Unwind
# cleanup didn't fully run.
#
# V4 files (v4.0-<domain>.<fromTxN>-<toTxN>.kv, mode-C emit) encode
# raw txnums in the filename per TxNumNamingPivot. The check converts
# their endpoints to step indices via STEP_SIZE so the partition rule
# applies uniformly with legacy step-indexed files. A mid-step endTxN
# rounds UP for the "next file starts at" comparison, so an overlap
# with a per-step successor still surfaces (this is the follow-up-2
# retire-supersede gap; the driver reports it, doesn't hide it).
# A separate V4_TRANSIENT count tracks how many v4 files remain post
# quiescence — non-zero means a wider merge hasn't superseded them.
stage "Phase 5: disk-clean assertion"
if [[ "$SOAK_RC" -eq 0 ]]; then
    # Wait for an idle window before measuring, so a merge mid-publish
    # is not read as a leak. The question is only whether a merge is
    # running: the node logs a merge's start and its completion, and an
    # unmatched start is one still going.
    #
    # It is NOT "have the v4 files gone". Under the launcher's
    # ERIGON_MERGE_MIN_AGE_STEPS=6 the merger holds a v4 pair until the
    # frontier is 6 steps past it, which no Phase 5 cap can outwait, so
    # waiting on the count burns the whole cap every leg and still ends
    # with v4 files present. The verdict below already treats them as
    # informational for that reason.
    MERGE_QUIESCE_CAP_SEC="${DISK_CLEAN_MERGE_QUIESCE_SEC:-900}"
    QUIESCE_POLL_SEC="${DISK_CLEAN_MERGE_POLL_SEC:-15}"
    NODE_FILE_LOG="$DATADIR/logs/erigon.log"
    MERGE_QUIESCE_TIMED_OUT=0
    # Erigon rotates logs/erigon.log mid-run, so the live file can hold only the
    # last minutes of a multi-hour leg. Reading one file turns a rotation into an
    # absence of evidence.
    node_log_cat() {
        local f
        for f in "$DATADIR/logs"/erigon-*.log.gz "$DATADIR/logs"/erigon-*.log "$NODE_FILE_LOG"; do
            [[ -e "$f" ]] || continue
            case "$f" in
                *.gz) gzip -cd "$f" ;;
                *) cat "$f" ;;
            esac
        done
        return 0
    }
    merge_in_flight() {
        local last
        last=$(grep -hE "snapshots\] merge state |snapshots\] state merge done " \
            "$NODE_FILE_LOG" 2>/dev/null | tail -1)
        [[ "$last" == *"] merge state "* ]]
    }
    QUIESCE_START=$(date +%s)
    while true; do
        V4_KV_COUNT=$(ls "$SNAP_DIR"/domain/v[4-9]*.kv 2>/dev/null | wc -l)
        if merge_in_flight; then MERGING=1; else MERGING=0; fi
        if [[ "$MERGING" -eq 0 ]]; then
            break
        fi
        ELAPSED=$(( $(date +%s) - QUIESCE_START ))
        if [[ "$ELAPSED" -ge "$MERGE_QUIESCE_CAP_SEC" ]]; then
            MERGE_QUIESCE_TIMED_OUT=1
            echo "  merge-quiesce: cap ${MERGE_QUIESCE_CAP_SEC}s hit with $V4_KV_COUNT v4 .kv on disk, merge_in_flight=$MERGING"
            break
        fi
        if [[ "$ELAPSED" -gt 0 && $(( ELAPSED % 60 )) -lt "$QUIESCE_POLL_SEC" ]]; then
            echo "  merge-quiesce: waiting ($V4_KV_COUNT v4 .kv on disk, merge_in_flight=$MERGING, elapsed=${ELAPSED}s cap=${MERGE_QUIESCE_CAP_SEC}s)"
        fi
        sleep "$QUIESCE_POLL_SEC"
    done
    # A merge publishes its output before unlinking its inputs, so for a
    # few seconds the wide file and the files it subsumes are all on disk.
    # Nothing here can stop the node merging — merge-quiesce only confirms
    # an idle window, and a merge may start the moment it returns — so a
    # single measurement races it. Re-measure instead: a transient clears
    # when the inputs go, a real leak does not.
    DISK_CLEAN_SETTLE_TRIES="${DISK_CLEAN_SETTLE_TRIES:-6}"
    DISK_CLEAN_SETTLE_SEC="${DISK_CLEAN_SETTLE_SEC:-20}"
    DISK_CLEAN_TRY=0
    while true; do
    DISK_CLEAN_TRY=$((DISK_CLEAN_TRY + 1))
    OVERLAP_COUNT=0
    GAP_COUNT=0
    ORPHAN_COUNT=0
    V4_TRANSIENT_COUNT=0
    SHORTFALL_COUNT=0
    for DOMAIN in accounts storage code commitment receipt rcache; do
        # Collect (fromStep, toStep, name, isV4) tuples for this
        # domain, sorted by fromStep. For v4.* files, from/to are raw
        # txnums → divide by STEP_SIZE; for legacy files they're step
        # indices already.
        LAYOUT=$(ls "$SNAP_DIR"/domain/v*-"$DOMAIN".*.kv 2>/dev/null \
            | while read -r f; do
                name=$(basename "$f")
                ver=$(echo "$name" | grep -oE '^v[0-9]+\.[0-9]+' | head -1)
                major=$(echo "$ver" | sed -E 's/^v([0-9]+)\..*/\1/')
                range=$(echo "$name" | grep -oE '\.[0-9]+-[0-9]+\.kv$' | sed 's/^\.\(.*\)\.kv$/\1/')
                from=$(echo "$range" | cut -d- -f1)
                to=$(echo "$range" | cut -d- -f2)
                [[ -z "$from" || -z "$to" ]] && continue
                if [[ -n "$major" && "$major" -ge 4 ]]; then
                    # v4: raw-txnum filename. Convert to step indices.
                    from_step=$(( from / STEP_SIZE ))
                    to_step=$(( (to + STEP_SIZE - 1) / STEP_SIZE ))
                    echo "$from_step $to_step $name v4 $to"
                else
                    echo "$from $to $name legacy 0"
                fi
            done | sort -n)
        if [[ -z "$LAYOUT" ]]; then
            continue
        fi
        # Check consecutive files: prev.toStep must equal cur.fromStep.
        # OVERLAPs that involve a v4 file (either prev or cur) are
        # legitimate transient state — mode-C emits a v4 whose endTxN
        # rounds up to the same step boundary as the per-step successor
        # that retire will later produce; both coexist until a wider
        # merge supersedes v4 (see commit 906f8f3de1 filesCoverBackwardTo).
        # Under ERIGON_MERGE_MIN_AGE_STEPS=6 that merge is intentionally
        # delayed by several steps so we always see the transient here.
        # Only count OVERLAPs between two legacy files as failures — that
        # is a real invariant violation.
        prev_to=""
        prev_kind=""
        while read -r from to name kind _raw_to; do
            [[ "$kind" == "v4" ]] && V4_TRANSIENT_COUNT=$((V4_TRANSIENT_COUNT + 1))
            if [[ -n "$prev_to" && "$prev_to" != "$from" ]]; then
                if [[ "$prev_to" -gt "$from" ]]; then
                    if [[ "$prev_kind" == "v4" || "$kind" == "v4" ]]; then
                        echo "  V4_OVERLAP: $DOMAIN — prev.toStep=$prev_to > cur.fromStep=$from ($name kind=$kind, prev_kind=$prev_kind) [expected transient, awaiting merge]"
                    else
                        echo "  OVERLAP: $DOMAIN — prev.toStep=$prev_to > cur.fromStep=$from ($name kind=$kind, prev_kind=$prev_kind)"
                        OVERLAP_COUNT=$((OVERLAP_COUNT + 1))
                    fi
                else
                    echo "  GAP: $DOMAIN — prev.toStep=$prev_to < cur.fromStep=$from ($name kind=$kind, prev_kind=$prev_kind)"
                    GAP_COUNT=$((GAP_COUNT + 1))
                fi
            fi
            prev_to=$to
            prev_kind=$kind
        done <<< "$LAYOUT"

        # The partition check above converts a v4 endTxN with a ceiling, so a
        # file stopping short of its step boundary reads as reaching it. The
        # ceiling is deliberate — it keeps an overlap with a per-step successor
        # visible — so the shortfall is asked separately instead of trading one
        # for the other: unless another file covers that step whole, the tail
        # of it is in no file at all. Only a file that covers whole steps can
        # answer, which is why another partial v4 does not count, and why the
        # file itself does not.
        SHORT=$(awk -v S="$STEP_SIZE" -v dom="$DOMAIN" '
            { from[NR]=$1; to[NR]=$2; fname[NR]=$3; kind[NR]=$4; raw[NR]=$5; n=NR }
            END {
              for (i = 1; i <= n; i++) {
                if (kind[i] != "v4" || raw[i] % S == 0) continue
                s = int(raw[i] / S); covered = 0
                for (j = 1; j <= n; j++) {
                  if (j == i) continue
                  if (kind[j] == "v4" && raw[j] % S != 0) continue
                  if (from[j] <= s && to[j] >= s + 1) { covered = 1; break }
                }
                if (!covered)
                  printf "  SHORTFALL: %s — %s ends at txNum %d, inside step %d; no file covers that step, so [%d, %d) is in nothing\n", \
                    dom, fname[i], raw[i], s, raw[i], (s + 1) * S
              }
            }' <<< "$LAYOUT")
        if [[ -n "$SHORT" ]]; then
            echo "$SHORT"
            SHORTFALL_COUNT=$((SHORTFALL_COUNT + $(grep -c . <<< "$SHORT")))
        fi
    done

    # Orphan-sidecar check: every .torrent, .kvi, .bt, .kvei must map
    # to an existing .kv by <domain>.<from>-<to>. Version prefixes may
    # differ between primary and accessor (e.g. accessor .bt uses v1.1
    # while its .kv primary uses v2.0) — matching keys on
    # <domain>.<range> ignores the version prefix.
    declare -A PRIMARIES
    for f in "$SNAP_DIR"/domain/v*.kv; do
        [[ -e "$f" ]] || continue
        name=$(basename "$f")
        key=$(echo "$name" | sed -E 's/^v[0-9.]+-([a-z]+\.[0-9]+-[0-9]+)\.kv$/\1/')
        PRIMARIES[$key]=1
    done
    for f in "$SNAP_DIR"/domain/*.torrent "$SNAP_DIR"/domain/*.kvi "$SNAP_DIR"/domain/*.bt "$SNAP_DIR"/domain/*.kvei; do
        [[ -e "$f" ]] || continue
        name=$(basename "$f")
        key=$(echo "$name" | sed -E 's/^v[0-9.]+-([a-z]+\.[0-9]+-[0-9]+)\.(kv|kvi|bt|kvei)(\.torrent)?$/\1/')
        if [[ -z "${PRIMARIES[$key]:-}" ]]; then
            echo "  ORPHAN: $name (no .kv matching key $key)"
            ORPHAN_COUNT=$((ORPHAN_COUNT + 1))
        fi
    done

    # Block .seg triple completeness (recent-range only): every range
    # that has a transactions.seg MUST also have matching bodies+headers.
    # The reverse direction (bodies+headers without transactions) is
    # NOT flagged: under --prune.mode=minimal older transactions.seg
    # are legitimately absent (only kept for recent retention window).
    # A missing bodies OR headers alongside a present transactions is a
    # real invariant violation because retire always builds the triple
    # together; if any member is present others must be too.
    # The 2026-08-06 run-1 retire race produced bodies+headers WITHOUT
    # transactions for 003230-003240 (index build refused, phantom-tail
    # body); this check DOES NOT catch that specific case — see
    # docs/plans/20260806-block-straddler-truncation.md for the block-
    # side design that would prevent it at source.
    declare -A BLOCK_KINDS
    for f in "$SNAP_DIR"/v*-*-*-transactions.seg; do
        [[ -e "$f" ]] || continue
        name=$(basename "$f")
        range=$(echo "$name" | sed -E 's/^v[0-9.]+-([0-9]+-[0-9]+)-transactions\.seg$/\1/')
        [[ -z "$range" ]] && continue
        BLOCK_KINDS[$range]="transactions"
    done
    for range in "${!BLOCK_KINDS[@]}"; do
        bodies_pattern="$SNAP_DIR/v*-${range}-bodies.seg"
        headers_pattern="$SNAP_DIR/v*-${range}-headers.seg"
        # shellcheck disable=SC2086
        if ! compgen -G "$bodies_pattern" >/dev/null; then
            echo "  ORPHAN: block .seg triple for $range has transactions but missing bodies"
            ORPHAN_COUNT=$((ORPHAN_COUNT + 1))
        fi
        # shellcheck disable=SC2086
        if ! compgen -G "$headers_pattern" >/dev/null; then
            echo "  ORPHAN: block .seg triple for $range has transactions but missing headers"
            ORPHAN_COUNT=$((ORPHAN_COUNT + 1))
        fi
    done

    TOTAL=$((OVERLAP_COUNT + GAP_COUNT + ORPHAN_COUNT))
    if [[ $TOTAL -gt 0 && $DISK_CLEAN_TRY -lt $DISK_CLEAN_SETTLE_TRIES ]]; then
        echo "  disk-clean: overlaps=$OVERLAP_COUNT gaps=$GAP_COUNT orphans=$ORPHAN_COUNT shortfalls=$SHORTFALL_COUNT on try $DISK_CLEAN_TRY/$DISK_CLEAN_SETTLE_TRIES — re-measuring in ${DISK_CLEAN_SETTLE_SEC}s in case a merge is mid-publish"
        sleep "$DISK_CLEAN_SETTLE_SEC"
        continue
    fi
    break
    done

    TOTAL=$((OVERLAP_COUNT + GAP_COUNT + ORPHAN_COUNT))
    if [[ $TOTAL -gt 0 ]]; then
        echo "FAIL: disk-clean assertion — overlaps=$OVERLAP_COUNT gaps=$GAP_COUNT orphans=$ORPHAN_COUNT v4_transient=$V4_TRANSIENT_COUNT (persisted across $DISK_CLEAN_TRY measurements ${DISK_CLEAN_SETTLE_SEC}s apart, merge_quiesce_timed_out=$MERGE_QUIESCE_TIMED_OUT)"
        # An overlap means a file the node holds is not the one it reads from.
        # The node answers why: a file inside the covered range that it cannot
        # read is neither retired by the idle reconcile (which takes only what a
        # visible file covers) nor skipped by the merge planner (which reads
        # dirtyFiles), so it stays and the range gets rebuilt beside it.
        dump_node_lines() {
            local label="$1" needle="$2" empty="$3" found
            found=$(node_log_cat | grep -F "$needle" | tail -20)
            echo "  --- node: $label ---"
            if [[ -n "$found" ]]; then echo "$found"; else echo "  ($empty)"; fi
        }
        dump_node_lines "files inside coverage that cannot be read" \
            "a file inside the covered range cannot be read" \
            "none — the overlapping files were readable, so visibility is not the cause"
        dump_node_lines "coordinates claimed from more than one manifest generation" \
            "coordinate spans manifest generations" "none"
        echo "  --- end dump ---"
        SOAK_RC=2
    elif [[ $V4_TRANSIENT_COUNT -gt 0 ]]; then
        # Under the launcher's default ERIGON_MERGE_MIN_AGE_STEPS=6
        # the merger holds v4 pairs until current_max_endTxN is 6 steps
        # past the pair's endTxN — the last-iter v4s cannot converge
        # within any reasonable Phase 5 wait cap. Reported informationally
        # rather than as a hard failure; the semaphore-split follow-up
        # will let aggressive merges coexist with SetHead so we can
        # revisit this as a real assertion later.
        echo "  disk-clean: partition+orphan OK, $V4_TRANSIENT_COUNT v4 file(s) still on disk (awaiting merge — informational)"
    else
        echo "  disk-clean: OK (partitions clean, no orphan sidecars, no v4 residue, shortfalls=$SHORTFALL_COUNT)"
    fi
fi

# Phase 6: commitment verify. The disk-clean assertion reads the file set;
# it says nothing about the records inside it, and an unwind that corrupts
# the commitment trie leaves a partition that is still clean. Run it on
# every leg, passing or failing: the next leg wipes the datadir, so this is
# the only window in which the question can be asked at all.
stage "Phase 6: commitment verify"
COMMITMENT_VERIFY_LOG="/tmp/unwind-fresh-then-soak-commitment-verify-$(date -u +%Y-%m-%dT%H%M%S).log"
# Verify reads the state files only, but a merge can unlink one mid-read,
# so take the node down first. Nothing past this point needs it.
cleanup_erigon
if "$INTEGRATION_BIN" commitment verify --datadir="$DATADIR" >"$COMMITMENT_VERIFY_LOG" 2>&1; then
    grep -E "\[commitment verify\] (ok|done)" "$COMMITMENT_VERIFY_LOG" | sed 's/^/  /' || true
    echo "  commitment-verify: OK (log=$COMMITMENT_VERIFY_LOG)"
else
    echo "FAIL: commitment verify — records do not fold to the roots their own state stores (log=$COMMITMENT_VERIFY_LOG)"
    tail -5 "$COMMITMENT_VERIFY_LOG" | sed 's/^/  /' || true
    if [[ "$SOAK_RC" -eq 0 ]]; then
        SOAK_RC=3
    fi
fi

stage "Result"
echo "soak rc=$SOAK_RC csv=$SOAK_OUT driver=$SOAK_DRIVER_LOG"
exit "$SOAK_RC"
