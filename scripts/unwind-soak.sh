#!/usr/bin/env bash
# unwind-soak.sh — drive debug_setHead repeatedly against a running erigon to
# soak the mode-B unwind + recovery cycle on a live datadir.
#
# Usage:
#   scripts/unwind-soak.sh [--rpc URL] [--log PATH] [--iter N] [--out CSV]
#                          [--depths "30000,60000,..."]
#
# Defaults match the locally-running hoodi node from the 2026-06-08 session.
#
# Per-iteration:
#   1. record pre_head = eth_blockNumber
#   2. target = pre_head - depth[i]
#   3. call debug_setHead(target, op_id, lease), re-asking under the same id
#      until it answers, which also renews the lease
#   4. poll eth_blockNumber every 30s until > target + 1000 OR 30 min elapses
#   5. grep log since iteration start for forbidden patterns
#   6. append CSV row; abort on error/timeout
#
# Forbidden log patterns abort the soak immediately:
#   - parent's total difficulty not found
#   - Could not start execution service
#   - invalid block
#   - halting process
#   - snapshot step misalignment (G7 exec-side invariant check)

set -u  # not -e; we want explicit handling per step

RPC="${RPC:-http://127.0.0.1:19045}"
LOG="${LOG:-/tmp/hoodi-fresh.log}"
ITER="${ITER:-5}"
DEPTHS_DEFAULT="30000,60000,90000,60000,30000"
DEPTHS_CSV="${DEPTHS:-$DEPTHS_DEFAULT}"
OUT_DEFAULT="/tmp/unwind-soak-$(date -u +%Y-%m-%dT%H%M%S).csv"
OUT="${OUT:-$OUT_DEFAULT}"
RECOVERY_WINDOW_BLOCKS=1000
# shellcheck source=scripts/lib/sync-liveness.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/sync-liveness.sh"
# shellcheck source=scripts/lib/unstable-process.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/unstable-process.sh"
# shellcheck source=scripts/lib/consumer-restart.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/consumer-restart.sh"
# shellcheck source=lib/regime-plan.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/regime-plan.sh"

RECOVERY_TIMEOUT_SEC="${RECOVERY_TIMEOUT_SEC:-1800}"   # default 30 min; scenario 3 (mode_b/c/d) scales by depth via recovery_timeout_for_depth
DL_CREDIT_MAX_SEC="${DL_CREDIT_MAX_SEC:-3600}"         # ceiling on CL-backfill credit, so the hard ceiling always eventually fires
SOFT_WEDGE_POLL_LIMIT="${SOFT_WEDGE_POLL_LIMIT:-3}"    # consecutive polls of wedge-signal lines AND no gap-refetch progress before declaring a spin
SETHEAD_CALL_TIMEOUT_SEC="${SETHEAD_CALL_TIMEOUT_SEC:-1800}" # 30 min floor on the whole setHead attach loop
# How long the node holds the unwind without this script asking about it again.
# It has to outlast the longest gap between asks — the node answers an attach
# with -32002 after about 2 min and we re-issue at once — or the node drops the
# unwind between telling us to ask again and us asking.
SETHEAD_LEASE_SEC="${SETHEAD_LEASE_SEC:-300}"

# Interruptions this leg performs, as the "slot:kind" lines unstable_plan emits.
# Empty is the default: the soak then runs exactly as it does without the flag,
# so a campaign hunting a baseline defect can rule the disturbances out.
# Re-read the regime bands before each unwind. The plan fixes which regime
# an iteration runs; where inside it the target lands is drawn from the
# layout as it stands, so a repeat aims at the files the earlier unwind
# rebuilt rather than replaying the same block.
REGIME_REMEASURE="${REGIME_REMEASURE:-0}"
INTEGRATION_BIN="${INTEGRATION_BIN:-./build/bin/integration}"
REGIME_SEED="${REGIME_SEED:-soak}"
REGIME_CHAIN="${REGIME_CHAIN:-hoodi}"
UNSTABLE_PLAN="${UNSTABLE_PLAN:-}"
UNSTABLE_KILL_AFTER_SEC="${UNSTABLE_KILL_AFTER_SEC:-20}"
UNSTABLE_RPC_READY_SEC="${UNSTABLE_RPC_READY_SEC:-900}"
UNSTABLE_RECOVERY_SEC="${UNSTABLE_RECOVERY_SEC:-5400}"

# Log lines that abort an iteration. The first group is a wedged or
# halted node; "append with gap" is the txnum index refusing a head that
# skips blocks, which spins without ever recovering. The next three are
# snapshot files whose content does not match the range their name
# claims — corruption that retire/merge reports but recovers from, so
# head keeps advancing and no other gate would notice. The last two are
# a recovery stuck on a block it cannot fetch, and the txNums append
# refusing to pretend it made progress — either one freezes the head for
# good, so fail the cycle at once instead of burning the whole timeout.
#
# "Execution failed" is the stage giving up on a block for any reason. It
# retries from the same place and fails the same way, so the committed head
# never moves while the log keeps growing with unrelated stats — which is
# invisible to both the liveness and soft-wedge gates. A deep mode_d spent
# 31 minutes in that loop on 2026-12-07 and would have reached the hard
# ceiling, hours later, as its first report.
FORBIDDEN_PATTERNS="Could not start execution service|invalid block|halting process|snapshot step misalignment|append with gap|negative txs count|sparse in requested range|unexpected amount after segments merge|exec blocks error: nil block|txNums stuck at|Execution failed"

# SPEC_FATAL_PATTERNS — structural violations, derived from spec/lean rather
# than from incident history. Each line here is the observable form of a rule
# the spec states, so the harness checks the rule and not the symptom that
# happened to be noticed first:
#
#   visibleEnd=0            a lookup level collapsed — LOOKUP.md's one rule,
#                           that a lookup must never turn unreadable into absent
#   panic:/fatal error:     a crash, usually incoherent parts of one set (R8).
#                           Named as a crash: without this the harness reports
#                           it as "eth_blockNumber returned null"
#   salt retries/duplicate  a produced set whose content is wrong — the
#     transaction keys      2026-12-08 segment of 204 distinct txns
#   Empty Code              a miss reported as a value, which is how the
#                           visibility collapse surfaced as a consensus error
#   diverge …(.kv|.seg)     a primary that differs from canonical is missing or
#                           altered content, not packaging. Accessors stay a
#                           watch below, because some published ones are
#                           unreproducible by any current build.
#
# Kept out of FORBIDDEN_PATTERNS deliberately: that list also feeds the
# soft-wedge heuristic, which exists to tolerate benign spam during a healthy
# recovery. These are not spam, and one occurrence is a failure.
SPEC_FATAL_PATTERNS="visibleEnd=0|^panic:|fatal error:|salt retries all collided|duplicate transaction keys|Empty Code|diverge from canonical.*\.kv: own=|diverge from canonical.*\.seg: own="

# WEDGE_ONLY_PATTERNS — lines that mean a wedge only when they persist and
# nothing is advancing. They feed the soft-wedge gate and NOT the error tally,
# because one occurrence is normal: the node reports a gap in its visible files
# while an unwind is still republishing them, and recovers. Sustained, with the
# head frozen, the same line is a node refusing every forkchoice update — a
# state the stagnation gate cannot see, because the refusal spam is itself what
# keeps the log growing.
#
# A missing total difficulty belongs here for the same reason. Every recovery
# leaves the consensus layer offering a block whose parent the execution layer
# has not reached, and the execution layer answers that it holds no total
# difficulty for it. A deep recovery spends the whole refetch in that state; a
# shallow one emits it while the final block of the catch-up is still
# executing. It resolves itself, so one line says nothing; what says a wedge is
# the line persisting while neither the refetch nor the head advances, which
# liveness_recovery_advancing already decides.
WEDGE_ONLY_PATTERNS="a gap in files|Cannot update chain head|parent's total difficulty not found"
SOFT_WEDGE_PATTERNS="${FORBIDDEN_PATTERNS}|${WEDGE_ONLY_PATTERNS}"

# SPEC_WATCH_PATTERNS — counted and reported, never fatal. What a run showed:
# the divergence self-check reports two kinds of thing under one message. An
# accessor whose published copy no build can reproduce repeats forever and
# means nothing, so it is watched. A primary carries content, so it is fatal
# above. A leg once passed while a regeneration had dropped two accounts,
# because both kinds were only watched.
SPEC_WATCH_PATTERNS="diverge from canonical"

# recovery_timeout_for_depth scales the scenario-3 recovery window with
# unwind depth. Empirically (2026-06-28 hoodi soaks) the post-setHead
# recovery splits roughly into:
#   1. DownloadHistoricalBlocks  — refetches the gapped slots from CL
#      peers (~50 blk/sec).
#   2. EL catch-up forward exec  — re-executes the gap with the new
#      commitment-anchored state (~comparable rate, sometimes slower).
# Combined throughput maps to ~depth/15 sec end-to-end. The formula
# `max(600, depth/10)` adds ~50% headroom on top of that and a
# floor of 10 min so shallow depths still get a reasonable wait.
# Concrete values:
#   depth 5_000   → 600s   (10 min) — observed ~3-5 min recovery
#   depth 10_000  → 1000s  (16 min) — observed ~5-8 min recovery
#   depth 30_000  → 3000s  (50 min) — observed ~15-20 min recovery
#   depth 60_000  → 6000s  (100 min) — observed ~60-70 min recovery
recovery_timeout_for_depth() {
    local depth=$1
    local scaled=$(( depth / 10 ))
    if [[ $scaled -lt 600 ]]; then
        echo 600
    else
        echo "$scaled"
    fi
}

# sethead_timeout_for_depth scales the deep-unwind setHead call the way
# recovery_timeout_for_depth scales the window after it. A deep mode-B/C/D
# setHead recomputes commitment by folding from the newest commitment file at
# or below the target step; when the published snapshot set is coarse that
# baseline can sit tens of steps back, and the fold dominates the call.
# SETHEAD_CALL_TIMEOUT_SEC stays the floor so shallow depths are unaffected.
sethead_timeout_for_depth() {
    local depth=$1
    local scaled=$(( depth / 15 ))
    if [[ $scaled -lt $SETHEAD_CALL_TIMEOUT_SEC ]]; then
        echo "$SETHEAD_CALL_TIMEOUT_SEC"
    else
        echo "$scaled"
    fi
}
POLL_INTERVAL_SEC=30
INTER_ITER_SLEEP_SEC=60

while [[ $# -gt 0 ]]; do
    case "$1" in
        --rpc) RPC="$2"; shift 2 ;;
        --log) LOG="$2"; shift 2 ;;
        --iter) ITER="$2"; shift 2 ;;
        --out) OUT="$2"; shift 2 ;;
        --depths) DEPTHS_CSV="$2"; shift 2 ;;
        --regimes) REGIMES_CSV="$2"; shift 2 ;;
        --snap-dir) SNAP_DIR="$2"; shift 2 ;;
        --stress) STRESS_MODE=1; shift ;;
        --scenario2-depth) SCENARIO2_DEPTH="$2"; shift 2 ;;
        -h|--help)
            sed -n '2,30p' "$0"
            exit 0
            ;;
        *) echo "unknown flag: $1" >&2; exit 2 ;;
    esac
done

IFS=',' read -r -a DEPTHS <<< "$DEPTHS_CSV"
if [[ ${#DEPTHS[@]} -lt ITER ]]; then
    echo "ERROR: --iter=$ITER but only ${#DEPTHS[@]} depths provided" >&2
    exit 2
fi
# REGIMES parallels DEPTHS. Each entry is 1..5 mapping to the target's
# storage tier (see regime2mode below). Optional — when unset, the
# scenario-3 CSV label falls back to "mode_bcd" (ambiguous).
IFS=',' read -r -a REGIMES <<< "${REGIMES_CSV:-}"

# regime2mode maps the regime index (from `integration regime-depths`) to the
# mode taxonomy used in the CSV phase column. Both run db-outwards, so the
# letters follow the regimes:
#   regime 1 → mode-a : target in retained changeset (no unwind)
#   regime 2 → mode-b : target past changeset, still in MDBX writable-shadow
#   regime 3 → mode-c : target in the volatile snapshot range — the step below
#                       the newest boundary, where files are still being built,
#                       merged and published
#   regime 4 → mode-d : target lands in a settled per-step retired .kv
#   regime 5 → mode-e : target lands in a merged/multi-step .kv (split-emit case)
regime2mode() {
    case "$1" in
        1) echo mode_a ;;
        2) echo mode_b ;;
        3) echo mode_c ;;
        4) echo mode_d ;;
        5) echo mode_e ;;
        *) echo mode_bcd ;; # unknown regime — ambiguous label
    esac
}

rpc_call() {
    # rpc_call METHOD PARAMS_JSON
    curl -s --max-time 10 -X POST -H "Content-Type: application/json" \
        --data "{\"jsonrpc\":\"2.0\",\"method\":\"$1\",\"params\":$2,\"id\":1}" \
        "$RPC"
}

eth_block_number() {
    rpc_call eth_blockNumber '[]' | jq -r '.result // "null"'
}

# sethead_landed reports whether a setHead whose reply was lost nevertheless
# took effect, by waiting for the head to move below where it started. A node
# that never unwound keeps following the chain upwards; one that is gone stops
# answering, which fails immediately rather than burning the budget.
sethead_landed() {
    local iter=$1 phase=$2 pre_head=$3 budget=$4
    local deadline now head_hex head
    if [[ $budget -lt 60 ]]; then
        budget=60
    fi
    deadline=$(( $(date +%s) + budget ))
    echo "iter $iter $phase: setHead reply lost; asking the node whether it unwound (up to ${budget}s)"
    while :; do
        head_hex=$(eth_block_number)
        if [[ "$head_hex" == "null" || -z "$head_hex" ]]; then
            echo "iter $iter $phase: node is not answering eth_blockNumber"
            return 1
        fi
        head=$(hex_to_dec "$head_hex")
        if [[ $head -lt $pre_head ]]; then
            echo "iter $iter $phase: setHead landed — head=$head is below pre_head=$pre_head"
            return 0
        fi
        now=$(date +%s)
        if [[ $now -ge $deadline ]]; then
            echo "iter $iter $phase: head=$head never fell below pre_head=$pre_head"
            return 1
        fi
        sleep "$POLL_INTERVAL_SEC"
    done
}

hex_to_dec() {
    printf '%d\n' "$1"
}

dec_to_hex() {
    printf '0x%x\n' "$1"
}

# Three unwind scenarios per iter (per user direction 2026-06-12):
#   1. Within changeset            (target >= minUnwindableBlock)  -> Mode A
#   2. Past changeset, within DB   (target above frozenBlocks tip) -> Mode B lite (no snapshot trim)
#   3. Within snapshots            (target <= frozenBlocks tip)    -> Mode B full
#
# SCENARIO1_DEPTH ceiling matches hoodi's writable-shadow extent (< 96).
# SCENARIO2_DEPTH should land past the changeset retention but above the
# snapshot tip. SCENARIO3_DEPTH (per-iter --depths flag) drops the head
# into snapshot territory.
SCENARIO1_DEPTH="${SCENARIO1_DEPTH:-${MODEA_DEPTH:-50}}"
SCENARIO2_DEPTH="${SCENARIO2_DEPTH:-300}"
# SETHEAD_PREFLIGHT_TIMEOUT_SEC bounds the mode_a #1 setHead curl call.
# It has to cover the worst case where the previous iter's mode-B/C
# post-commit wave (v4 boundary emit + retire + merge) is still holding
# the exec-module semaphore when mode_a #1 fires. That wave can run
# 5-10 min on hoodi at step boundaries; 120s was too tight and produced
# false-fail iter-4-mode_a-hangs (cycle 9/10 signature). 600s gives
# enough headroom for the v4 retire path without masking a real wedge.
# See chaintoml-as-canonical-inventory-followup + v4-retire-cost-audit
# memos for the underlying cost.
SETHEAD_PREFLIGHT_TIMEOUT_SEC="${SETHEAD_PREFLIGHT_TIMEOUT_SEC:-${MODEA_SETHEAD_TIMEOUT_SEC:-600}}"
PREFLIGHT_RECOVERY_TIMEOUT_SEC="${PREFLIGHT_RECOVERY_TIMEOUT_SEC:-${MODEA_RECOVERY_TIMEOUT_SEC:-900}}"

# Forward-progress requirement: per-iter recovery must reach pre_head+N,
# not just target+1000. Set FORWARD_PROGRESS_MARGIN=0 to require
# strictly post_head > pre_head (no margin).
FORWARD_PROGRESS_MARGIN="${FORWARD_PROGRESS_MARGIN:-1}"

# Stress mode: when set, don't wait for full recovery between iters —
# fire the next iter's setHead while the prior one's recovery is still
# climbing. Verifies the system handles overlapping unwinds.
STRESS_MODE="${STRESS_MODE:-0}"
STRESS_INTER_ITER_SEC="${STRESS_INTER_ITER_SEC:-90}"

# Inventory check: after each setHead, compare chain.toml's listed
# block-snapshot files against what's actually on disk. SNAP_DIR
# resolves from --datadir; pass --snap-dir explicitly to override.
SNAP_DIR="${SNAP_DIR:-}"
INVENTORY_CHECK="${INVENTORY_CHECK:-1}"

# waitForMergeQuiescence polls the erigon log tail for background
# retire/merge activity and returns once the merger has been idle for
# QUIESCE_IDLE_SEC seconds OR the cap MERGE_QUIESCE_CAP_SEC is hit.
# Both a starting "merge file=" / "Compression start" and a matching
# "Stat blocks=" completion must be balanced before we consider it
# idle — an in-flight merge that started but hasn't completed keeps
# the wait alive.
#
# Rationale: chain.toml can advertise a merged file the moment the
# merger integrates the output into Inventory, before the physical
# file's rename lands. Firing inventory_drift during that window
# false-fails as inv_missing — the file is on its way but not yet
# on disk. Cycle 16 iter 5 aborted on exactly this race with a
# merger that had 3 files in flight and one still compressing when
# the driver killed erigon.
QUIESCE_IDLE_SEC="${QUIESCE_IDLE_SEC:-20}"
MERGE_QUIESCE_CAP_SEC="${MERGE_QUIESCE_CAP_SEC:-300}"
waitForMergeQuiescence() {
    if [[ ! -r "$LOG" ]]; then
        return
    fi
    local start_ts=$(date +%s)
    local last_activity_ts=$start_ts
    while true; do
        local now=$(date +%s)
        local elapsed=$((now - start_ts))
        if [[ $elapsed -ge $MERGE_QUIESCE_CAP_SEC ]]; then
            echo "  merge-quiesce: cap ${MERGE_QUIESCE_CAP_SEC}s reached — proceeding anyway"
            return
        fi
        # Window covers only the last 60 seconds of log — we don't care
        # about ancient merge events; only whether the merger is CURRENTLY
        # doing work. `tail -c 200000` reads the most recent ~200KB which
        # covers a busy erigon's last several minutes.
        local starts completes tail_out
        tail_out=$(tail -c 200000 "$LOG" 2>/dev/null || true)
        starts=$(echo "$tail_out" | grep -cE "\[snapshots\] Compression start|\[snapshots\] merge " || true)
        completes=$(echo "$tail_out" | grep -cE "\[snapshots:merge\] Stat|\[snapshots\] Stat" || true)
        local in_flight=$((starts - completes))
        if [[ $in_flight -le 0 ]]; then
            local idle_for=$((now - last_activity_ts))
            if [[ $idle_for -ge $QUIESCE_IDLE_SEC ]]; then
                if [[ $elapsed -gt 5 ]]; then
                    echo "  merge-quiesce: idle for ${idle_for}s (waited ${elapsed}s total)"
                fi
                return
            fi
        else
            last_activity_ts=$now
        fi
        sleep 5
    done
}

# inventory_drift: returns "missing_on_disk on_disk_not_in_toml" pair.
# Used to compute before/after deltas around a setHead so transient
# steady-state drift (mid-retire files not yet advertised, normal in
# a busy node) doesn't fire false positives. The setHead-induced
# regression we care about is *new* drift introduced by the unwind —
# captured by the delta, not the absolute.
inventory_drift() {
    if [[ "$INVENTORY_CHECK" != "1" ]]; then
        # Escape valve for runs where the toml/disk delta is dominated
        # by pipelines the check can't reason about — e.g. under
        # --prune.mode=minimal chain.toml legitimately advertises files
        # the local node deliberately doesn't download, producing large
        # baseline drift and any advertise-side republish flakes.
        echo "0 0"
        return
    fi
    if [[ -z "$SNAP_DIR" || ! -r "$SNAP_DIR/chain.toml" ]]; then
        echo "0 0"
        return
    fi
    # Scope: top-level block snapshots (v1.1-*.seg) only. chain.toml
    # also lists consensus-layer state under caplin/ but the disk scan
    # is non-recursive so those never match — every caplin entry looks
    # "missing" and drift deltas fire spuriously when Caplin advertises
    # a new state-slot boundary during a run (routine, unrelated to
    # setHead). setHead's assertion cares about EL block snapshots, so
    # filter both sides to that scope with a matching predicate.
    local toml_files disk_files missing_on_disk on_disk_not_in_toml
    toml_files=$(grep -oE '^"[^"]+\.seg"' "$SNAP_DIR/chain.toml" 2>/dev/null \
        | tr -d '"' | grep -v '/' | sort -u || true)
    disk_files=$(ls "$SNAP_DIR" 2>/dev/null | grep -E '\.seg$' | sort -u || true)
    missing_on_disk=$(comm -23 <(echo "$toml_files") <(echo "$disk_files") | wc -l)
    on_disk_not_in_toml=$(comm -13 <(echo "$toml_files") <(echo "$disk_files") | wc -l)
    echo "$missing_on_disk $on_disk_not_in_toml"
}

# inventory_drift_names: prints the actual filenames of extras + missing
# to stderr. Used at every measurement point so we can attribute deltas
# to specific files rather than just count them. Enable with
# INVENTORY_DRIFT_NAMES=1 (default off — noisy but the only way to
# tell WHICH files caused the drift).
inventory_drift_names() {
    if [[ "${INVENTORY_DRIFT_NAMES:-0}" != "1" ]]; then
        return
    fi
    if [[ "$INVENTORY_CHECK" != "1" ]]; then
        return
    fi
    if [[ -z "$SNAP_DIR" || ! -r "$SNAP_DIR/chain.toml" ]]; then
        return
    fi
    local tag="$1"
    local toml_files disk_files
    toml_files=$(grep -oE '^"[^"]+\.seg"' "$SNAP_DIR/chain.toml" 2>/dev/null \
        | tr -d '"' | grep -v '/' | sort -u || true)
    disk_files=$(ls "$SNAP_DIR" 2>/dev/null | grep -E '\.seg$' | sort -u || true)
    local extras missing
    extras=$(comm -13 <(echo "$toml_files") <(echo "$disk_files"))
    missing=$(comm -23 <(echo "$toml_files") <(echo "$disk_files"))
    if [[ -n "$extras" ]]; then
        echo "  [inv-drift $tag] EXTRAS (on disk, not in chain.toml):" >&2
        echo "$extras" | sed 's/^/    /' >&2
    fi
    if [[ -n "$missing" ]]; then
        echo "  [inv-drift $tag] MISSING (in chain.toml, not on disk):" >&2
        echo "$missing" | sed 's/^/    /' >&2
    fi
}

# erigon_alive matches on process name, not command line: pgrep -f also
# matches any shell whose arguments happen to quote the pattern. It cannot
# tell this soak's node from another erigon on the box, so it only makes
# the common case fail fast — the caller's hard timeout is the guarantee.
# ERIGON_PID is the consumer the caller launched. Without it a bare
# process-name match answers for any erigon on the box — the publisher
# runs throughout, so a crashed consumer still looked alive and the
# dead-node branch below never fired.
erigon_alive() {
    if [[ -n "${ERIGON_PID:-}" ]]; then
        kill -0 "$ERIGON_PID" 2>/dev/null
        return
    fi
    pgrep -x erigon >/dev/null 2>&1
}

# capture_diag snapshots erigon state and writes an abort row. The shared
# log is overwritten by the next fresh sync, so post-mortem cannot wait.
# Args: iter, phase, kind (CSV note suffix), reason (printed).
capture_diag() {
    local iter=$1 phase=$2 kind=$3 reason=$4
    local diag="$OUT.abort-${kind}.iter${iter}-${phase}.diag"
    echo "iter $iter $phase: ABORT — $reason"
    {
        echo "=== abort:${kind} at $(date -Iseconds) iter=$iter phase=$phase ==="
        echo "reason: $reason"
        echo "--- pgrep erigon ---"
        pgrep -af "build/bin[^/]*/erigon" 2>&1 || true
        echo "--- last 200 lines of erigon log ($LOG) ---"
        tail -n 200 "$LOG" 2>&1 || true
        echo "--- panic markers in full log ---"
        grep -nE "panic:|fatal error:|Killed|OOM" "$LOG" 2>&1 | tail -n 40 || true
    } > "$diag" 2>&1
    echo "  captured post-mortem: $diag"
    echo "$iter,$phase,,,,0,0,abort:${kind}+diag=$(basename "$diag")" >> "$OUT"
}

# scenario_test: run one setHead test and write a CSV row. Args:
#   $1 phase label — mode-A/B/C/D taxonomy:
#      mode_a  target in retained changeset (no unwind)
#      mode_b  target past changeset but in MDBX writable-shadow
#      mode_c  target in the volatile snapshot range (files still churning)
#      mode_d  target in a settled per-step retired .kv (mid-step regen, no split)
#      mode_e  target in a merged/multi-step retired .kv (split emit fires)
#      mode_bcd  regime unknown (fallback when --regimes not passed)
#   $2 iter number
#   $3 depth (blocks below current head)
#   $4 sethead curl timeout (seconds)
#   $5 recovery timeout (seconds)
#   $6 forward-progress required (1=must exceed pre_head, 0=just hit target+1000)
# Sets:
#   PHASE_RC=0 on success, 1 on failure (sets OVERALL_RC=1 too)
#   PHASE_POST_HEAD = post-test head
scenario_test() {
    local phase=$1 iter=$2 depth=$3 sethead_timeout=$4 recovery_timeout=$5 require_forward=$6
    local pre_head_hex pre_head target target_hex log_offset start_ts resp duration sethead_dur
    local post_head_hex post_head recovery_ok elapsed errors inv_drift note
    PHASE_RC=0
    PHASE_POST_HEAD=0
    pre_head_hex=$(eth_block_number)
    if [[ "$pre_head_hex" == "null" || -z "$pre_head_hex" ]]; then
        echo "iter $iter $phase: ABORT — eth_blockNumber returned null"
        capture_diag "$iter" "$phase" "no-head" "eth_blockNumber returned null"
        PHASE_RC=1
        OVERALL_RC=1
        return
    fi
    pre_head=$(hex_to_dec "$pre_head_hex")
    target=$((pre_head - depth))
    if [[ $target -lt 1 ]]; then
        echo "iter $iter $phase: ABORT — target $target below 1 (pre_head=$pre_head depth=$depth)"
        echo "$iter,$phase,$target,$pre_head,,0,0,abort:target-too-low" >> "$OUT"
        PHASE_RC=1
        OVERALL_RC=1
        return
    fi
    target_hex=$(dec_to_hex "$target")
    log_offset=$(stat -c %s "$LOG" 2>/dev/null || echo 0)
    start_ts=$(date +%s)
    # Inventory baseline BEFORE the setHead. The delta after recovery
    # tells us whether the unwind introduced new chain.toml/disk drift.
    local pre_missing pre_extras
    read -r pre_missing pre_extras <<< "$(inventory_drift)"
    inventory_drift_names "iter=$iter $phase pre"
    echo "iter $iter $phase: $(date +%T) pre_head=$pre_head depth=$depth target=$target ($target_hex)"
    # debug_setHead takes an optional operation id and a lease. With an id, the
    # node owns the unwind instead of this connection: re-issuing the same call
    # with the same id attaches to the unwind already running rather than
    # starting a second one, so a lost reply costs a round trip and not the run.
    # -32002 means "still going, ask again"; an empty body means the reply was
    # lost. Both re-attach, and each ask renews the lease. Stopping drops it.
    local op_id="soak-${iter}-${phase}-${target}" deadline=$(( start_ts + sethead_timeout )) remaining
    local lease_hex
    lease_hex=$(dec_to_hex "$SETHEAD_LEASE_SEC")
    while :; do
        remaining=$(( deadline - $(date +%s) ))
        if [[ $remaining -le 0 ]]; then
            break
        fi
        resp=$(curl -s --max-time "$remaining" -X POST -H "Content-Type: application/json" \
            --data "{\"jsonrpc\":\"2.0\",\"method\":\"debug_setHead\",\"params\":[\"$target_hex\",\"$op_id\",\"$lease_hex\"],\"id\":1}" \
            "$RPC")
        if echo "$resp" | grep -q '"code":-32002'; then
            continue
        fi
        if [[ -z "$resp" ]]; then
            sleep 5
            continue
        fi
        break
    done
    sethead_dur=$(( $(date +%s) - start_ts ))
    if ! echo "$resp" | grep -q '"result":'; then
        # An empty body is a lost reply, not a verdict: the server closes the
        # socket when its write deadline expires, and the unwind keeps running
        # to completion behind it. Ask the node what happened instead of
        # guessing. A JSON error is a real refusal and still fails here.
        if [[ -n "$resp" ]] || ! sethead_landed "$iter" "$phase" "$pre_head" \
            $(( sethead_timeout - sethead_dur )); then
            echo "iter $iter $phase: FAILED setHead — $resp"
            echo "$iter,$phase,$target,$pre_head,,${sethead_dur},0,fail:setHead-$resp" >> "$OUT"
            PHASE_RC=1
            OVERALL_RC=1
            return
        fi
        sethead_dur=$(( $(date +%s) - start_ts ))
    fi
    # Recovery polling. Success requires:
    #   (a) head reached at least target + RECOVERY_WINDOW_BLOCKS, AND
    #   (b) if require_forward=1, head exceeded pre_head + FORWARD_PROGRESS_MARGIN.
    #
    # Failure (stagnation): head hasn't advanced for STAGNATION_POLLS
    # consecutive polls (default 6 * 30s = 3 min of zero progress). This
    # is the liveness gate — the hard recovery_timeout becomes a safety
    # net rather than the fail signal, so slow-but-progressing recoveries
    # (e.g. deep mode-B over the network) don't false-fail when they're
    # still making real progress. A node that is genuinely stuck (no
    # head movement) fails fast at STAGNATION_POLLS * 30s regardless of
    # how much total wall-clock we have left.
    recovery_ok=0
    local last_head=$pre_head stagnation_polls=0
    local STAGNATION_POLL_LIMIT="${STAGNATION_POLL_LIMIT:-6}"
    local last_log_progress=0
    # Counted per poll, not from the start of the recovery: the gate must ask
    # whether the signal is still being emitted, not whether it ever was.
    local soft_wedge_errors=0 wedge_offset=$log_offset
    # The consensus client refetches the unwound gap before the EL can
    # execute any of it, at a rate set by how many CL peers will serve
    # history — 4 blk/s some nights, 68 blk/s others. That is not part of
    # what the depth-scaled budget sizes, so every poll that sees the
    # download advance credits its own duration back. A download that
    # stops advancing stops earning credit and the budget applies again.
    local dl_last=-1 dl_credit=0 recovery_advancing=0 soft_wedge_polls=0
    # A growing log is not progress. A node refusing every forkchoice update
    # writes hundreds of lines a minute with the head frozen, which held this
    # gate open for 2h36m on 2026-12-28 before the hard deadline caught it.
    # The files on disk are the work, so they decide; log growth still buys
    # time for a phase that moves nothing else, but a bounded amount of it.
    # The longest such phase measured is a 26-minute commitment fold.
    local LOG_STALL_CREDIT_MAX_POLLS="${LOG_STALL_CREDIT_MAX_POLLS:-80}"
    local log_stall_polls=0 last_work dl_prev
    last_work=$(liveness_work_count "$SNAP_DIR")
    local last_rpc_gap_report=0
    while true; do
        sleep 5
        post_head_hex=$(eth_block_number)
        if [[ "$post_head_hex" == "null" || -z "$post_head_hex" ]]; then
            # A crashed erigon answers no RPC, so this branch would poll
            # forever — the hard timeout below is unreachable from here.
            if [[ $(( $(date +%s) - last_rpc_gap_report )) -ge 30 ]]; then
                echo "  t+$(( $(date +%s) - start_ts ))s RPC unanswered (process $( erigon_alive && echo up || echo gone ))"
                last_rpc_gap_report=$(date +%s)
            fi
            if ! erigon_alive; then
                capture_diag "$iter" "$phase" "dead-node" \
                    "erigon process gone while polling for recovery"
                PHASE_RC=1
                OVERALL_RC=1
                return
            fi
            if [[ $(( $(date +%s) - start_ts )) -gt $((recovery_timeout * 2)) ]]; then
                echo "  HARD TIMEOUT — RPC unanswered for $(( $(date +%s) - start_ts ))s while the process is up"
                post_head=0
                break
            fi
            continue
        fi
        post_head=$(hex_to_dec "$post_head_hex")
        elapsed=$(( $(date +%s) - start_ts ))
        local advanced=0
        if [[ $require_forward -eq 1 ]]; then
            if [[ $post_head -gt $((pre_head + FORWARD_PROGRESS_MARGIN)) ]]; then
                advanced=1
            fi
        else
            if [[ $post_head -gt $((target + RECOVERY_WINDOW_BLOCKS)) ]]; then
                advanced=1
            fi
        fi
        if [[ $advanced -eq 1 ]]; then
            recovery_ok=1
            break
        fi
        # Liveness check: did head OR Caplin's BlockCollector progress
        # advance since the last 30s window? During mode-B recovery,
        # Caplin fetches the gapped history (DownloadHistoricalBlocks
        # progress=N/M lines) and inserts blocks into EL in chunks
        # (BlockCollector Inserted blocks progress=N) before EL's
        # forward exec catches up — eth_blockNumber only updates once
        # FCU lands, so head-only liveness false-fails the whole
        # download-and-exec window. Count log progress as a liveness
        # signal too.
        if [[ $((elapsed % 30)) -lt 6 ]]; then
            # Liveness signal = log byte growth since test start.
            # Replaces the granular dl/bc/ex/ct stack because shallow
            # scenario-2 (mode_a, depth ≤ 1000) recoveries go through the FCU
            # path and emit none of those specific markers for the
            # full ~3 min recovery window, even when the system is
            # actively re-executing. Any new bytes (mem stats, txpool
            # stats, retire/merge, exec, chain.toml — anything) count
            # as alive. The grep-based forbidden-pattern check + hard
            # timeout catch genuine wedges; this gate only catches
            # "erigon has stopped writing logs entirely."
            local log_progress_now=0
            if [[ -r "$LOG" ]]; then
                log_progress_now=$(stat -c %s "$LOG" 2>/dev/null || echo 0)
            fi
            # The gap refetch counter. It is empty during initial sync,
            # where there is no gap to refetch, and only fills once an
            # unwind has made one — which is the only place this loop
            # runs.
            # Read this iteration's whole slice, not a fixed tail: error
            # spam pushed the last refetch line 1MB back on the mode_c
            # iteration of 2026-12-06, so a 200KB window went blind at
            # 89% refetched and the gate below called a near-complete
            # recovery stuck.
            local dl_now
            dl_now=$(tail -c +"$((log_offset + 1))" "$LOG" 2>/dev/null \
                | grep -oE "Downloading Execution History +progress=[0-9]+" \
                | tail -1 | grep -oE "[0-9]+$" || true)
            # The refetch counter stops at its total when the CL finishes its
            # phase, and the EL then re-executes the gap for far longer. Asking
            # only about the refetch called that whole phase stalled.
            if liveness_recovery_advancing "$dl_last" "${dl_now:-}" "$last_head" "$post_head"; then
                # Capped, because the credit is spent against elapsed time and
                # grows at the same 30s per poll: uncapped, nothing would ever
                # reach the ceiling.
                if [[ $dl_credit -lt $DL_CREDIT_MAX_SEC ]]; then
                    dl_credit=$((dl_credit + 30))
                fi
                recovery_advancing=1
            else
                recovery_advancing=0
            fi
            dl_prev=$dl_last
            if [[ -n "${dl_now:-}" ]]; then
                dl_last=$dl_now
            fi
            local work_now
            work_now=$(liveness_work_count "$SNAP_DIR")
            if liveness_recovery_progressing "$dl_prev" "${dl_now:-}" \
                   "$last_head" "$post_head" "$last_work" "$work_now"; then
                stagnation_polls=0
                log_stall_polls=0
            elif [[ $log_progress_now -gt $last_log_progress \
                    && $log_stall_polls -lt $LOG_STALL_CREDIT_MAX_POLLS ]]; then
                stagnation_polls=0
                log_stall_polls=$((log_stall_polls + 1))
            else
                stagnation_polls=$((stagnation_polls + 1))
            fi
            echo "  t+${elapsed}s head=$post_head log_bytes=${log_progress_now} stagnation=${stagnation_polls}/${STAGNATION_POLL_LIMIT} files=${work_now} log_only=${log_stall_polls}/${LOG_STALL_CREDIT_MAX_POLLS} cl_dl=${dl_last}/+${dl_credit}s $( [[ $require_forward -eq 1 ]] && echo "pre_head+${FORWARD_PROGRESS_MARGIN}=$((pre_head + FORWARD_PROGRESS_MARGIN))" || echo "target+1000=$((target + RECOVERY_WINDOW_BLOCKS))")"
            last_head=$post_head
            last_log_progress=$log_progress_now
            last_work=$work_now
            if [[ $stagnation_polls -ge $STAGNATION_POLL_LIMIT ]]; then
                echo "  STAGNATION: head, refetch and files all stopped for $((STAGNATION_POLL_LIMIT * 30))s (log-only credit ${log_stall_polls}/${LOG_STALL_CREDIT_MAX_POLLS}) — declaring stuck"
                break
            fi
            # Soft-wedge check: forbidden error patterns during
            # recovery mean the unwind path is spinning (e.g. iter-4
            # 2026-06-29 had errors=36 invalid-block retries across
            # 34min before head movement caught the wedge). The
            # log-bytes gate above does NOT catch these because the
            # error spam keeps the log growing. Abort the iter
            # immediately on the FIRST forbidden line so the soak
            # surfaces the wedge in <30s instead of waiting hours
            # for the hard timeout.
            # A deep unwind leaves the EL tens of thousands of blocks
            # behind, so the CL keeps offering the live tip and the EL
            # keeps answering that it has no total difficulty for a
            # parent it has never executed. That spam accompanies a
            # healthy recovery, so it means a spin only while it is
            # still being emitted and the recovery has also stopped
            # advancing. Both halves are needed: the refetch counter
            # stops when its phase succeeds, so "not advancing" alone
            # is what a completed phase looks like.
            local wedge_now
            wedge_now=$(stat -c %s "$LOG" 2>/dev/null || echo "$wedge_offset")
            soft_wedge_errors=$(liveness_wedge_lines_since "$LOG" "$wedge_offset" "$SOFT_WEDGE_PATTERNS")
            wedge_offset=$wedge_now
            if [[ ${soft_wedge_errors:-0} -gt 0 && $recovery_advancing -eq 0 ]]; then
                soft_wedge_polls=$((soft_wedge_polls + 1))
                if [[ $soft_wedge_polls -ge $SOFT_WEDGE_POLL_LIMIT ]]; then
                    echo "  SOFT-WEDGE: ${soft_wedge_errors} new wedge-signal line(s) per poll, and neither the gap refetch nor the head moved for $((SOFT_WEDGE_POLL_LIMIT * 30))s (cl_dl=${dl_last} head=${post_head}) — declaring stuck"
                    break
                fi
                echo "  soft-wedge watch ${soft_wedge_polls}/${SOFT_WEDGE_POLL_LIMIT}: ${soft_wedge_errors} new forbidden line(s), cl_dl=${dl_last}"
            elif [[ ${soft_wedge_errors:-0} -gt 0 ]]; then
                soft_wedge_polls=0
                echo "  tolerating ${soft_wedge_errors} new wedge-signal line(s): recovery advancing (cl_dl=${dl_last} head=${post_head})"
            else
                soft_wedge_polls=0
            fi
        fi
        # Hard safety net: only fires if the system is making forward
        # progress but the unwind/recovery genuinely takes longer than
        # the depth-scaled budget. Bumped 2x vs the prior hard timeout
        # since the liveness gate is the primary fail mechanism now.
        #
        # Credit only ever cancels the polls it was earned in, so it
        # cannot outrun elapsed: a backfill slow enough to need more
        # than ~3x the budget hits the net however healthy it is. One
        # leg-P mode_b died that way at 9325/9420 blocks, minutes from
        # done. So hold the net back while the backfill is still
        # advancing — a backfill that stops advancing stops being
        # exempt, and the stagnation and soft-wedge gates keep catching
        # the wedges this net is not for. The ceiling below still bounds
        # the pathological case.
        if [[ $elapsed -gt $((recovery_timeout * 2 + dl_credit)) && $recovery_advancing -eq 0 ]]; then
            echo "  HARD TIMEOUT after ${elapsed}s — exceeded 2x recovery_timeout + ${dl_credit}s of consensus-client backfill (system progressing but extremely slow)"
            break
        fi
        if [[ $elapsed -gt $((recovery_timeout * 4 + dl_credit)) ]]; then
            echo "  HARD CEILING after ${elapsed}s — 4x recovery_timeout + ${dl_credit}s of backfill credit, cl_dl=${dl_last}"
            break
        fi
    done
    PHASE_POST_HEAD=$post_head
    duration=$(( $(date +%s) - start_ts ))
    errors=$(tail -c +"$((log_offset + 1))" "$LOG" 2>/dev/null \
        | grep -cE "$FORBIDDEN_PATTERNS" \
        || true)
    local spec_errors spec_watch
    spec_errors=$(tail -c +"$((log_offset + 1))" "$LOG" 2>/dev/null \
        | grep -cE "$SPEC_FATAL_PATTERNS" \
        || true)
    spec_watch=$(tail -c +"$((log_offset + 1))" "$LOG" 2>/dev/null \
        | grep -cE "$SPEC_WATCH_PATTERNS" \
        || true)
    # Let background retire+merge finish before measuring inventory —
    # otherwise a merge that Inventory has already registered but whose
    # physical file rename is still in flight false-fires as inv_missing.
    waitForMergeQuiescence
    local post_missing post_extras
    read -r post_missing post_extras <<< "$(inventory_drift)"
    inventory_drift_names "iter=$iter $phase post"
    local d_missing=$((post_missing - pre_missing))
    local d_extras=$((post_extras - pre_extras))
    note="ok"
    if [[ $recovery_ok -ne 1 ]]; then
        note="fail:recovery-timeout"
        PHASE_RC=1
        OVERALL_RC=1
    fi
    if [[ $errors -gt 0 ]]; then
        note="${note}+errors=${errors}"
        PHASE_RC=1
        OVERALL_RC=1
    fi
    if [[ ${spec_errors:-0} -gt 0 ]]; then
        note="${note}+spec=${spec_errors}"
        PHASE_RC=1
        OVERALL_RC=1
        tail -c +"$((log_offset + 1))" "$LOG" 2>/dev/null \
            | grep -nE "$SPEC_FATAL_PATTERNS" | head -5 >&2 || true
    fi
    if [[ ${spec_watch:-0} -gt 0 ]]; then
        note="${note}+watch=${spec_watch}"
    fi
    # missing-on-disk delta is always a hard regression (toml advertises
    # files that aren't there → next setHead reads stale view).
    # extras-on-disk delta is informational only — a busy node retiring
    # / merging in the background routinely shows transient extras.
    if [[ $d_missing -gt 0 ]]; then
        note="${note}+inv_missing+=${d_missing}"
        PHASE_RC=1
        OVERALL_RC=1
    fi
    if [[ $d_extras -ne 0 ]]; then
        note="${note}+inv_extras=${d_extras}"
    fi
    echo "$iter,$phase,$target,$pre_head,$post_head,$duration,$errors,$note" >> "$OUT"
    echo "iter $iter $phase: $note post_head=$post_head duration=${duration}s errors=$errors inv_missing=$post_missing/+$d_missing inv_extras=$post_extras/$d_extras"
    # SNAPSHOT_BETWEEN_ITERS_DIR: when set, hardlink-snapshot SNAP_DIR
    # into a per-iter subdir immediately after this scenario's CSV row.
    # `cp -al` shares inodes with the live datadir, so unchanged files
    # cost only their dirent — a full snapshot is ~seconds and tens of
    # KB. Files that erigon later rewrites keep their old-inode copy in
    # the snapshot, giving us a byte-exact "as it was at this iter's
    # end" record. Errors on the copy (races with in-flight renames)
    # are tolerated — the snapshot is a diagnostic, not a barrier.
    if [[ -n "${SNAPSHOT_BETWEEN_ITERS_DIR:-}" && -d "$SNAP_DIR" ]]; then
        local snap_dst="$SNAPSHOT_BETWEEN_ITERS_DIR/iter-${iter}-${phase}-post-${post_head}"
        mkdir -p "$snap_dst"
        cp -al "$SNAP_DIR"/. "$snap_dst"/ 2>/dev/null || true
    fi
}

# emit CSV header if file is empty/new
if [[ ! -s "$OUT" ]]; then
    echo "iter,phase,target,pre_head,post_head,duration_sec,error_count,note" > "$OUT"
fi

# unstable_restart <label> [drop] — a graceful stop and relaunch between
# unwinds. With "drop" the chaindata goes too, so the node's own files alone
# decide where execution resumes.
unstable_restart() {
    local label="$1" drop="${2:-}" floor_hex floor
    floor_hex=$(eth_block_number)
    if [[ "$floor_hex" == "null" || -z "$floor_hex" ]]; then
        echo "  $label: no head to restart from"
        return 1
    fi
    floor=$(hex_to_dec "$floor_hex")
    echo "  $label: head before restart=$floor"
    consumer_stop graceful || return 1
    consumer_wait_rpc_down 180 || return 1
    if [[ "$drop" == "drop" ]]; then
        rm -rf "$DATADIR/chaindata"
        echo "  $label: removed $DATADIR/chaindata"
    fi
    consumer_relaunch
    consumer_wait_head_above "$floor" "$UNSTABLE_RECOVERY_SEC" "$label"
}

# scenario_kill_mid <phase> <iter> <depth> — SIGKILL the node with an unwind in
# flight, then require it back past where it started. An unwind is two durable
# acts and only the block half resumes, so the question here is whether the node
# restarts at all; the mode's own verification runs afterwards on the node this
# brought back.
scenario_kill_mid() {
    local phase=$1 iter=$2 depth=$3
    local pre_head_hex pre_head target target_hex log_offset start_ts
    local killed_head_hex killed_head sethead_pid post_head_hex
    local duration errors spec_errors note rc=0
    PHASE_RC=0
    pre_head_hex=$(eth_block_number)
    if [[ "$pre_head_hex" == "null" || -z "$pre_head_hex" ]]; then
        echo "iter $iter $phase+kill: ABORT — eth_blockNumber returned null"
        capture_diag "$iter" "$phase+kill" "no-head" "eth_blockNumber returned null"
        PHASE_RC=1
        OVERALL_RC=1
        return
    fi
    pre_head=$(hex_to_dec "$pre_head_hex")
    target=$((pre_head - depth))
    if [[ $target -lt 1 ]]; then
        echo "iter $iter $phase+kill: ABORT — target $target below 1"
        echo "$iter,$phase+kill,$target,$pre_head,,0,0,abort:target-too-low" >> "$OUT"
        PHASE_RC=1
        OVERALL_RC=1
        return
    fi
    target_hex=$(dec_to_hex "$target")
    log_offset=$(stat -c %s "$LOG" 2>/dev/null || echo 0)
    start_ts=$(date +%s)
    echo "iter $iter $phase+kill: $(date +%T) pre_head=$pre_head depth=$depth target=$target ($target_hex) kill_after=${UNSTABLE_KILL_AFTER_SEC}s"

    # No operation id: the lease exists so a lost reply can re-attach to the
    # unwind the node owns, which is the opposite of what this measures.
    curl -s --max-time "$SETHEAD_CALL_TIMEOUT_SEC" -X POST -H "Content-Type: application/json" \
        --data "{\"jsonrpc\":\"2.0\",\"method\":\"debug_setHead\",\"params\":[\"$target_hex\"],\"id\":1}" \
        "$RPC" >/dev/null 2>&1 &
    sethead_pid=$!

    sleep "$UNSTABLE_KILL_AFTER_SEC"
    killed_head_hex=$(eth_block_number)
    killed_head=$(hex_to_dec "${killed_head_hex:-0x0}")
    echo "iter $iter $phase+kill: killing at $(date +%T) head=$killed_head"

    if ! consumer_stop hard; then
        rc=1
    fi
    wait "$sethead_pid" 2>/dev/null || true

    consumer_relaunch
    post_head_hex=""
    local rpc_end=$(( $(date +%s) + UNSTABLE_RPC_READY_SEC ))
    while [[ $(date +%s) -lt $rpc_end ]]; do
        post_head_hex=$(eth_block_number)
        [[ -n "$post_head_hex" && "$post_head_hex" != "null" ]] && break
        sleep 5
    done
    if [[ -z "$post_head_hex" || "$post_head_hex" == "null" ]]; then
        duration=$(( $(date +%s) - start_ts ))
        echo "iter $iter $phase+kill: RPC did not return within ${UNSTABLE_RPC_READY_SEC}s"
        echo "$iter,$phase+kill,$target,$pre_head,,$duration,0,fail:kill-rpc-timeout" >> "$OUT"
        capture_diag "$iter" "$phase+kill" "kill-rpc-timeout" "no RPC after relaunch"
        PHASE_RC=1
        OVERALL_RC=1
        return
    fi
    post_head=$(hex_to_dec "$post_head_hex")
    echo "iter $iter $phase+kill: RPC back at $(date +%T) head=$post_head"

    if ! consumer_wait_head_above "$((pre_head + 1))" "$UNSTABLE_RECOVERY_SEC" \
        "iter $iter $phase+kill recovery"; then
        rc=1
    fi
    post_head_hex=$(eth_block_number)
    post_head=$(hex_to_dec "${post_head_hex:-0x0}")
    PHASE_POST_HEAD=$post_head
    duration=$(( $(date +%s) - start_ts ))

    errors=$(tail -c +"$((log_offset + 1))" "$LOG" 2>/dev/null | grep -cE "$FORBIDDEN_PATTERNS" || true)
    spec_errors=$(tail -c +"$((log_offset + 1))" "$LOG" 2>/dev/null | grep -cE "$SPEC_FATAL_PATTERNS" || true)
    note="ok"
    if [[ $rc -ne 0 ]]; then
        note="fail:kill-recovery"
    fi
    if [[ ${errors:-0} -gt 0 ]]; then
        note="${note}+errors=${errors}"
        rc=1
    fi
    if [[ ${spec_errors:-0} -gt 0 ]]; then
        note="${note}+spec=${spec_errors}"
        rc=1
        tail -c +"$((log_offset + 1))" "$LOG" 2>/dev/null | grep -nE "$SPEC_FATAL_PATTERNS" | head -5 >&2 || true
    fi
    echo "$iter,$phase+kill,$target,$pre_head,$post_head,$duration,${errors:-0},$note" >> "$OUT"
    echo "iter $iter $phase+kill: $note post_head=$post_head duration=${duration}s errors=${errors:-0}"
    if [[ $rc -ne 0 ]]; then
        PHASE_RC=1
        OVERALL_RC=1
    fi
}

echo "soak: rpc=$RPC log=$LOG iter=$ITER out=$OUT depths=$DEPTHS_CSV"
echo "       scenario1_depth=$SCENARIO1_DEPTH scenario2_depth=$SCENARIO2_DEPTH stress=$STRESS_MODE snap_dir=$SNAP_DIR"
echo

OVERALL_RC=0
# Pre-loop baseline: capture the fresh-sync state before any setHead runs.
if [[ -n "${SNAPSHOT_BETWEEN_ITERS_DIR:-}" && -d "$SNAP_DIR" ]]; then
    baseline_dst="$SNAPSHOT_BETWEEN_ITERS_DIR/iter-0-baseline-freshsync"
    mkdir -p "$baseline_dst"
    cp -al "$SNAP_DIR"/. "$baseline_dst"/ 2>/dev/null || true
    echo "snapshot-between-iters: baseline captured to $baseline_dst"
fi
# regime_fresh_depth <regime> <iter> — a depth whose target is drawn from the
# regime's band as it stands now. Fails when the regime has no band at this
# moment, which regime 3 (the volatile range) legitimately does.
regime_fresh_depth() {
    local regime="$1" iter="$2" out band lo hi target head_hex head
    out=$(mktemp)
    if ! "$INTEGRATION_BIN" regime-depths --datadir="$DATADIR" --chain="$REGIME_CHAIN" >"$out" 2>&1; then
        rm -f "$out"
        return 1
    fi
    band=$(regime_bands "$out" | awk -v r="$regime" '$1 == r { print $2, $3; exit }')
    rm -f "$out"
    [[ -z "$band" ]] && return 1
    read -r lo hi <<< "$band"
    target=$(regime_draw "$REGIME_SEED-iter-$iter" "$lo" "$hi") || return 1
    head_hex=$(eth_block_number)
    [[ "$head_hex" == "null" || -z "$head_hex" ]] && return 1
    head=$(hex_to_dec "$head_hex")
    [[ "$head" -le "$target" ]] && return 1
    echo $((head - target))
}

# mode_for_depth <depth> — the mode a target this far below the head lands in,
# read from the live bands rather than asserted. The changeset window is ~96
# blocks, so a fixed 300 is not mode_a; calling it one overcounted mode_a by
# half and hid the same number of mode_b runs.
mode_for_depth() {
    local depth="$1" out head_hex head target regime=""
    head_hex=$(eth_block_number)
    if [[ "$head_hex" == "null" || -z "$head_hex" ]]; then
        echo mode_bcd
        return
    fi
    head=$(hex_to_dec "$head_hex")
    target=$((head - depth))
    out=$(mktemp)
    if "$INTEGRATION_BIN" regime-depths --datadir="$DATADIR" --chain="$REGIME_CHAIN" >"$out" 2>&1; then
        regime=$(regime_classify "$out" "$target")
    fi
    rm -f "$out"
    regime2mode "$regime"
}

# Leg-start probes. Scenario 1 is the preflight: a shallow unwind cheap enough
# to catch a wedged node before the leg spends hours on deep regimes. Scenario
# 2 aims just past the changeset window, a boundary the per-regime draws rarely
# hit exactly. Running them once a leg rather than once an iteration stops two
# fixed depths outnumbering every measured regime ten to one.
if [[ "${SKIP_SCENARIOS_1_2:-0}" != "1" ]]; then
    scenario_test "$(mode_for_depth "$SCENARIO1_DEPTH")" 0 "$SCENARIO1_DEPTH" \
        "$SETHEAD_PREFLIGHT_TIMEOUT_SEC" "$PREFLIGHT_RECOVERY_TIMEOUT_SEC" 1
    if [[ $OVERALL_RC -ne 0 ]]; then
        echo "leg: ABORTING — preflight probe (depth $SCENARIO1_DEPTH) regression"
        ITER=0
    fi
    if [[ $OVERALL_RC -eq 0 ]]; then
        scenario_test "$(mode_for_depth "$SCENARIO2_DEPTH")" 0 "$SCENARIO2_DEPTH" \
            "$SETHEAD_CALL_TIMEOUT_SEC" "$PREFLIGHT_RECOVERY_TIMEOUT_SEC" 1
        if [[ $OVERALL_RC -ne 0 ]]; then
            echo "leg: ABORTING — past-changeset probe (depth $SCENARIO2_DEPTH) regression"
            ITER=0
        fi
    fi
fi

for ((i=1; i<=ITER; i++)); do
    DEPTH=${DEPTHS[$((i-1))]}
    # Regime for scenario 3 comes from Phase 3.5 (regime-depths). Absent
    # when --regimes wasn't passed — fall back to mode_bcd (ambiguous).
    S3_REGIME=""
    if [[ ${#REGIMES[@]} -ge $i ]]; then
        S3_REGIME=${REGIMES[$((i-1))]}
    fi
    S3_MODE=$(regime2mode "$S3_REGIME")
    if [[ "$REGIME_REMEASURE" == "1" && -n "$S3_REGIME" ]]; then
        if S3_FRESH=$(regime_fresh_depth "$S3_REGIME" "$i"); then
            echo "iter $i: regime=$S3_REGIME bands re-read, depth $DEPTH -> $S3_FRESH"
            DEPTH=$S3_FRESH
        else
            # The planned depth was drawn against a layout that has since moved,
            # so the mode it claims is no longer provable. Run it under the
            # ambiguous label rather than record coverage we cannot stand behind.
            echo "iter $i: regime=$S3_REGIME has no band now - keeping depth $DEPTH, label ambiguous"
            S3_MODE=mode_bcd
        fi
    fi

    # SKIP_SCENARIO_3=1 leaves the loop with nothing to do, so the leg runs
    # only its two leg-start probes. Used when narrowing to
    # mode-B failures without spending time on mode-C/D regen paths.
    if [[ "${SKIP_SCENARIO_3:-0}" == "1" ]]; then
        continue
    fi

    # SCENARIO_3_MAX_ITER=N limits scenario 3 to iters ≤ N. Used for
    # the mode-C-then-mode-B experiment: set to 1 so iter 1 runs
    # scenario 3 (a single mode-C or mode-D unwind) and iters 2..ITER
    # run scenario 1+2 only (mode-B regression tests). If mode-B
    # starts failing after iter 1's scenario 3, direct evidence that
    # the mode-C/D path corrupts state that mode-B then reads.
    if [[ -n "${SCENARIO_3_MAX_ITER:-}" && "$i" -gt "$SCENARIO_3_MAX_ITER" ]]; then
        continue
    fi

    # This iteration's slot in the plan. A kill-mid runs the crash and then
    # falls through to the scenario below, so the mode is still verified in
    # full on the node the crash brought back.
    UNSTABLE_KIND=$(unstable_kind_for_slot "$UNSTABLE_PLAN" "$i")
    case "$UNSTABLE_KIND" in
        restart | restart-dropdb)
            echo "iter $i: unstable plan — $UNSTABLE_KIND before $S3_MODE"
            UNSTABLE_DROP=""
            [[ "$UNSTABLE_KIND" == "restart-dropdb" ]] && UNSTABLE_DROP="drop"
            if ! unstable_restart "iter $i $UNSTABLE_KIND" "$UNSTABLE_DROP"; then
                echo "$i,$S3_MODE+$UNSTABLE_KIND,,,,0,0,fail:unstable-restart" >> "$OUT"
                echo "iter $i: ABORTING — $UNSTABLE_KIND did not recover"
                OVERALL_RC=1
                break
            fi
            echo "$i,$S3_MODE+$UNSTABLE_KIND,,,,0,0,ok" >> "$OUT"
            ;;
        kill-mid)
            echo "iter $i: unstable plan — kill-mid during $S3_MODE"
            scenario_kill_mid "$S3_MODE" "$i" "$DEPTH"
            if [[ $OVERALL_RC -ne 0 ]]; then
                echo "iter $i: ABORTING — kill-mid recovery regression"
                break
            fi
            ;;
    esac

    # Scenario 3: regime-driven depth from Phase 3.5. Target may land
    # in changeset / MDBX / per-step file / merged file — the CSV label
    # (S3_MODE) reflects that. mode-D is the target-in-merged-file case
    # that exercises the split emit (aligned wide + stub v4). Stress
    # mode uses a shorter recovery polling — the *eventual* recovery
    # gets verified at the end of the loop, after the next iter's
    # setHead has already fired.
    if [[ "$STRESS_MODE" == "1" ]]; then
        scenario_test "$S3_MODE" "$i" "$DEPTH" \
            "$SETHEAD_CALL_TIMEOUT_SEC" "$STRESS_INTER_ITER_SEC" 0
    else
        MODEB_RECOVERY_TIMEOUT=$(recovery_timeout_for_depth "$DEPTH")
        MODEB_SETHEAD_TIMEOUT=$(sethead_timeout_for_depth "$DEPTH")
        scenario_test "$S3_MODE" "$i" "$DEPTH" \
            "$MODEB_SETHEAD_TIMEOUT" "$MODEB_RECOVERY_TIMEOUT" 1
    fi

    if [[ $OVERALL_RC -ne 0 ]]; then
        if [[ "${CONTINUE_ON_SCENARIO_3_FAIL:-0}" == "1" ]]; then
            echo "iter $i: scenario 3 failed but CONTINUE_ON_SCENARIO_3_FAIL=1 — proceeding to iter $((i+1))"
        else
            echo "iter $i: ABORTING — scenario 3 (within-snapshots) regression"
            LOG_OFFSET=0  # show full recent tail on abort
            echo "--- last 200 non-noise log lines ---"
            tail -c +"$((LOG_OFFSET + 1))" "$LOG" 2>/dev/null | \
                grep -vE "Downloader.*Syncing|publishing DownloadComplete|forced bond|Handshake transport|peerSelector|stop force.bonding|sentry.*PeerEvent|chaintoml|storage-lifecycle|GossipManager|method=eth_|p2p.*GoodPeers|Forward Sync.*progress=" \
                | tail -200
            break
        fi
    fi

    if [[ $i -lt $ITER ]]; then
        if [[ "$STRESS_MODE" == "1" ]]; then
            echo "iter $i: stress mode — proceeding to iter $((i+1)) without waiting for full recovery"
        else
            echo "iter $i: sleeping ${INTER_ITER_SLEEP_SEC}s before next iteration..."
            sleep "$INTER_ITER_SLEEP_SEC"
        fi
    fi
done

# In stress mode the per-iter scenario-3 only polled briefly. The full
# recovery still needs to land before we call the soak passed: head
# must reach AT LEAST the last iter's pre_head + FORWARD_PROGRESS_MARGIN.
# Use a generous timeout because the EL is recovering from multiple
# overlapping setHeads.
if [[ "$STRESS_MODE" == "1" && $OVERALL_RC -eq 0 ]]; then
    echo
    echo "stress mode: final-recovery wait (must exceed iter-$ITER pre_head)"
    FINAL_DEADLINE=$(( $(date +%s) + RECOVERY_TIMEOUT_SEC ))
    FINAL_OK=0
    while [[ $(date +%s) -lt $FINAL_DEADLINE ]]; do
        sleep 30
        FINAL_HEAD_HEX=$(eth_block_number)
        FINAL_HEAD=$(hex_to_dec "${FINAL_HEAD_HEX:-0x0}")
        printf "  final-recovery head=%d\n" "$FINAL_HEAD"
        # Reuse last PRE_HEAD captured by scenario_test via CSV.
        LAST_PRE=$(tail -1 "$OUT" | cut -d, -f4)
        if [[ -n "$LAST_PRE" && $FINAL_HEAD -gt $((LAST_PRE + FORWARD_PROGRESS_MARGIN)) ]]; then
            FINAL_OK=1
            break
        fi
    done
    if [[ $FINAL_OK -ne 1 ]]; then
        echo "stress mode: FINAL-RECOVERY TIMEOUT"
        echo "$((ITER + 1)),final_recovery,,${LAST_PRE},$FINAL_HEAD,${RECOVERY_TIMEOUT_SEC},0,fail:final-recovery-timeout" >> "$OUT"
        OVERALL_RC=1
    else
        echo "stress mode: final-recovery OK head=$FINAL_HEAD"
        echo "$((ITER + 1)),final_recovery,,${LAST_PRE},$FINAL_HEAD,0,0,ok" >> "$OUT"
    fi
fi

echo
echo "=== soak complete: rc=$OVERALL_RC csv=$OUT ==="
cat "$OUT"
exit "$OVERALL_RC"
