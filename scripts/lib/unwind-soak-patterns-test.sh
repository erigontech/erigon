#!/usr/bin/env bash
# Tests for unwind-soak.sh's log-pattern classification. Run directly; exits
# non-zero on failure. The variables are read out of the script the same way
# verify-modec-mini-soak.sh reads them, so the test breaks if either the names
# or the single-line form change.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1

extract() {
    sed -n "s/^$1=\"\(.*\)\"$/\1/p" unwind-soak.sh
}
FORBIDDEN_PATTERNS=$(extract FORBIDDEN_PATTERNS)
WEDGE_ONLY_PATTERNS=$(extract WEDGE_ONLY_PATTERNS)
[[ -n "$FORBIDDEN_PATTERNS" && -n "$WEDGE_ONLY_PATTERNS" ]] || {
    echo "FAIL: could not read the pattern lists out of unwind-soak.sh"; exit 1; }
SOFT_WEDGE="${FORBIDDEN_PATTERNS}|${WEDGE_ONLY_PATTERNS}"

fails=0
matches() { grep -qE "$2" <<<"$1" && echo yes || echo no; }
check() {
    local want="$1" got="$2" what="$3"
    if [[ "$want" != "$got" ]]; then
        echo "FAIL: $what — want $want, got $got"
        fails=$((fails + 1))
    fi
}

# The consensus layer offers a block whose parent the execution layer is still
# executing, so it answers that it has no total difficulty for it. It
# accompanies every healthy recovery and resolves itself, so it is a wedge
# signal only while nothing advances — never a hard error on one line.
td_line='[WARN] OnBlock: failed to process pending envelope blockRoot=0x8777 local=false err="ignore: newPayload returned no status\nparent'"'"'s total difficulty not found with hash 31be and height 4292273: not stored"'
check no  "$(matches "$td_line" "$FORBIDDEN_PATTERNS")" "a td-not-found line is not a hard error"
check yes "$(matches "$td_line" "$SOFT_WEDGE")" "a td-not-found line still feeds the soft-wedge gate"

# The stage giving up on a block is a hard error on the first line: it retries
# from the same place and the head never moves.
exec_line='[EROR] Execution failed block=4292273'
check yes "$(matches "$exec_line" "$FORBIDDEN_PATTERNS")" "Execution failed is a hard error"

# The existing wedge-only category keeps its meaning.
gap_line='[WARN] a gap in files from=4260000'
check no  "$(matches "$gap_line" "$FORBIDDEN_PATTERNS")" "a gap in files is not a hard error"
check yes "$(matches "$gap_line" "$SOFT_WEDGE")" "a gap in files feeds the soft-wedge gate"

if [[ $fails -gt 0 ]]; then
    echo "unwind-soak-patterns: $fails failure(s)"
    exit 1
fi
echo "unwind-soak-patterns: ok"
