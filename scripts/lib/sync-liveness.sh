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
