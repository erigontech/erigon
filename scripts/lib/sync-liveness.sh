#!/usr/bin/env bash
# sync-liveness.sh — liveness bookkeeping for a sync wait loop.
#
# Source this and call liveness_tick once per poll. It answers one
# question: has anything changed since the last poll? The EL head stays
# at 0 for the whole initial snapshot download, so a second input is
# needed, and it must not be a log line: a wording change there would
# disarm the gate silently. liveness_work_count reads the snapshot dir
# instead, which is the work itself.
#
# A node wedged at head 0 is stagnant from its second poll. Head 0 is a
# value the node can report for hours, so it must not double as the
# "no baseline yet" sentinel.

liveness_reset() {
    LIVENESS_PREV_HEAD=0
    LIVENESS_PREV_DL=0
    LIVENESS_HAVE_BASELINE=0
    LIVENESS_STAGNANT=0
}

liveness_tick() {
    local head="$1" dl="${2:-0}"
    if [[ $LIVENESS_HAVE_BASELINE -eq 0 ]]; then
        LIVENESS_HAVE_BASELINE=1
        LIVENESS_PREV_HEAD=$head
        LIVENESS_PREV_DL=$dl
        LIVENESS_STAGNANT=0
        return 0
    fi
    if [[ $head -gt $LIVENESS_PREV_HEAD || $dl -ne $LIVENESS_PREV_DL ]]; then
        LIVENESS_STAGNANT=0
    else
        LIVENESS_STAGNANT=$((LIVENESS_STAGNANT + 1))
    fi
    LIVENESS_PREV_HEAD=$head
    LIVENESS_PREV_DL=$dl
}

# Counts the files a sync has landed. A merge deletes files, so this is
# not monotone, which is why liveness_tick takes any change as progress.
liveness_work_count() {
    local snapdir="$1"
    if [[ ! -d "$snapdir" ]]; then
        echo 0
        return 0
    fi
    find "$snapdir" -type f 2>/dev/null | wc -l | tr -d ' '
}

# True while the node may still answer. An empty RPC reply alone is not a
# death — the server is unreachable for a moment during startup too — so a
# caller that sees one asks this before giving up. An empty pid means the
# caller does not know which process to watch, which is not a death either.
liveness_node_alive() {
    local pid="$1"
    if [[ -z "$pid" ]]; then
        return 0
    fi
    kill -0 "$pid" 2>/dev/null
}

# True while a post-unwind recovery is still doing work. The recovery runs in two
# phases — the CL refetches the gap, then the EL re-executes it — and the refetch
# counter necessarily stops at its total when the first phase ends, so watching it
# alone reports the whole execution phase as stalled. The head is the only progress
# that phase makes. An empty refetch counter means the CL has not reported one yet,
# which is not a stall either. Args: prev_refetch cur_refetch prev_head cur_head.
liveness_recovery_advancing() {
    local prev_refetch="$1" cur_refetch="$2" prev_head="$3" cur_head="$4"
    if [[ -n "$prev_refetch" && -n "$cur_refetch" && "$prev_refetch" -ge 0 && "$cur_refetch" -gt "$prev_refetch" ]]; then
        return 0
    fi
    [[ "$cur_head" -gt "$prev_head" ]]
}

# Counts wedge-signal lines written past <offset>, so the caller advances the
# offset every poll and asks whether the signal is still being emitted. A count
# taken from the start of the recovery cannot answer that: the spam a healthy
# deep recovery emits early then latches the gate for the rest of the run.
# Args: log offset patterns.
liveness_wedge_lines_since() {
    local log="$1" offset="$2" patterns="$3"
    tail -c +"$((offset + 1))" "$log" 2>/dev/null | grep -cE "$patterns" || true
}

# True while a post-unwind recovery is still doing work, reading only signals
# that are measured rather than parsed. liveness_recovery_advancing answers for
# the head and the refetch; a commitment fold moves neither for many minutes
# while it writes files, and a node refusing every forkchoice update moves
# neither while it writes nothing but log lines. The file count separates them.
# Any change counts, in either direction: a merge deletes files.
# Args: prev_refetch cur_refetch prev_head cur_head prev_work cur_work.
liveness_recovery_progressing() {
    local prev_refetch="$1" cur_refetch="$2" prev_head="$3" cur_head="$4"
    local prev_work="$5" cur_work="$6"
    if liveness_recovery_advancing "$prev_refetch" "$cur_refetch" "$prev_head" "$cur_head"; then
        return 0
    fi
    [[ "$cur_work" -ne "$prev_work" ]]
}
