#!/usr/bin/env bash
# Tests for sync-liveness.sh. Run directly; exits non-zero on failure.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")" || exit 1
# shellcheck source=scripts/lib/sync-liveness.sh
source ./sync-liveness.sh

fails=0
check() {
    local want="$1" got="$2" what="$3"
    if [[ "$want" != "$got" ]]; then
        echo "FAIL: $what — want $want, got $got"
        fails=$((fails + 1))
    fi
}

# A node wedged at head 0 reports the same value every poll. The gate
# must count that, or the wedge runs until the hard deadline.
liveness_reset
for _ in 1 2 3 4 5 6 7 8 9 10 11; do liveness_tick 0 0; done
check 10 "$LIVENESS_STAGNANT" "wedged at head 0 for 11 polls"

# A node wedged above zero is the case the gate already caught.
liveness_reset
for _ in 1 2 3; do liveness_tick 500 0; done
check 2 "$LIVENESS_STAGNANT" "wedged at head 500 for 3 polls"

# An advancing head clears the count.
liveness_reset
liveness_tick 100 0
liveness_tick 100 0
liveness_tick 101 0
check 0 "$LIVENESS_STAGNANT" "head advanced"

# Caplin filling its buffer counts as progress while head sits still.
liveness_reset
liveness_tick 0 10
liveness_tick 0 20
check 0 "$LIVENESS_STAGNANT" "download progress advanced"

# The first poll only establishes the baseline.
liveness_reset
liveness_tick 0 0
check 0 "$LIVENESS_STAGNANT" "first poll"


# A merge deletes files, so a working node's file count can fall. Any
# change means the node is doing something; only a static one is wedged.
liveness_reset
liveness_tick 0 244
liveness_tick 0 240
check 0 "$LIVENESS_STAGNANT" "work counter fell (merge)"

# The work probe reads the disk, not a log line, so no log-format change
# can silently disarm the gate.
liveness_reset
probe_dir=$(mktemp -d)
mkdir -p "$probe_dir/domain"
touch "$probe_dir/a.kv" "$probe_dir/domain/b.kv"
check 2 "$(liveness_work_count "$probe_dir")" "work count includes subdirs"
check 0 "$(liveness_work_count "$probe_dir/nope")" "work count of a missing dir"
rm -rf "$probe_dir"


# A dead node answers nothing, and the sync loop's empty-response path
# prints nothing, so a crash reads as a slow poll until the hard deadline.
liveness_node_alive $$ && echo "pass" >/dev/null || check alive dead "live pid reads alive"
liveness_node_alive 999999 && check dead alive "dead pid reads dead"
liveness_node_alive "" && echo "pass" >/dev/null || check alive dead "empty pid is not a death"

# A post-unwind recovery has two phases: the CL refetches the gap, then the EL
# re-executes it. The refetch counter stops at its total when it completes, so a
# gate that only watches it calls the whole execution phase stalled.
liveness_recovery_advancing 100 140 5000 5000 && echo ok >/dev/null || check advancing stalled "refetch advancing counts"
liveness_recovery_advancing 140 140 5000 5200 && echo ok >/dev/null || check advancing stalled "head advancing counts once the refetch is done"
liveness_recovery_advancing 140 140 5200 5200 && check stalled advancing "neither advancing is stalled"
liveness_recovery_advancing "" "" 5000 5200 && echo ok >/dev/null || check advancing stalled "a head that advances counts with no refetch counter yet"
liveness_recovery_advancing 140 100 5000 5000 && check stalled advancing "a refetch counter that falls back is not progress"

# A wedge signal only means a spin while it is still being emitted. Counted from
# the start of the recovery it latches on a transient and never clears, so a
# healthy node reads as wedged for the rest of the recovery.
wedge_log=$(mktemp)
printf 'no total difficulty for parent\nsomething benign\n' > "$wedge_log"
check 1 "$(liveness_wedge_lines_since "$wedge_log" 0 'no total difficulty')" "a wedge line past the offset counts"
latched_offset=$(stat -c %s "$wedge_log")
printf 'still working, nothing forbidden\n' >> "$wedge_log"
check 0 "$(liveness_wedge_lines_since "$wedge_log" "$latched_offset" 'no total difficulty')" "a signal that stopped being emitted counts zero"
printf 'no total difficulty for parent\n' >> "$wedge_log"
check 1 "$(liveness_wedge_lines_since "$wedge_log" "$latched_offset" 'no total difficulty')" "a signal still being emitted keeps counting"
rm -f "$wedge_log"

# liveness_recovery_progressing — the recovery gate's reset. A refusal spin
# keeps the log growing while nothing moves, so the gate reads measured
# signals only: the head, the refetch counter, and the files on disk.
liveness_recovery_progressing 100 140 5000 5000 7 7 || check progressing stalled "refetch advancing counts"
liveness_recovery_progressing 140 140 5000 5200 7 7 || check progressing stalled "head advancing counts"
liveness_recovery_progressing 140 140 5000 5000 7 9 || check progressing stalled "files landing counts when head and refetch are still"
liveness_recovery_progressing 140 140 5000 5000 9 7 || check progressing stalled "a merge deleting files is still work"
liveness_recovery_progressing 140 140 5000 5000 7 7 && check stalled progressing "head, refetch and files all still is a stall"

if [[ $fails -gt 0 ]]; then
    echo "$fails failure(s)"
    exit 1
fi
echo "sync-liveness: ok"
