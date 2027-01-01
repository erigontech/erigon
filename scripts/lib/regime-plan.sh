#!/usr/bin/env bash
# regime-plan.sh — choose which unwind regime each soak iteration runs, and
# where in that regime's range it aims.
#
# One slot per regime only ever unwinds a regime's files in the shape forward
# sync left them. A regime that appears twice meets its own rebuild output the
# second time, which is the shape no single-sweep leg reaches.
#
# Bands come from `integration regime-depths` and move as files merge and
# retire, so a plan drawn once at leg start goes stale. Callers re-read them
# per iteration and draw with a per-iteration tag; the seed is what makes a
# failing leg replayable, so callers record it.

# regime_multiset <repeats> <regime>... — emits the slots, one regime per line.
regime_multiset() {
    local repeats="$1"
    shift
    local r n
    for r in "$@"; do
        for ((n = 0; n < repeats; n++)); do echo "$r"; done
    done
}

# regime_classify <bands-file> <target> — the regime whose band holds the
# target, or empty. A label asserted from a fixed depth goes stale when the
# window it assumed moves, so callers name the mode from the measurement.
regime_classify() {
    regime_bands "$1" | awk -v t="$2" '$2 <= t && t <= $3 { print $1; exit }'
}

_regime_rand_source() {
    openssl enc -aes-256-ctr -pass "pass:$1" -nosalt < /dev/zero 2>/dev/null
}

# regime_shuffle <seed> — deterministically reorders the slots on stdin.
regime_shuffle() {
    shuf --random-source=<(_regime_rand_source "$1")
}

# regime_bands <regime-depths-output> — emits "<regime> <lo> <hi>" per band.
regime_bands() {
    sed -nE 's/^regime=([0-9]+).*[[:space:]]lo=([0-9]+)[[:space:]]+hi=([0-9]+).*/\1 \2 \3/p' "$1"
}

# regime_draw <tag> <lo> <hi> — a block inside the band, replayable from the tag.
regime_draw() {
    local tag="$1" lo="$2" hi="$3"
    [[ "$lo" -gt "$hi" ]] && return 1
    shuf -i "$lo-$hi" -n 1 --random-source=<(_regime_rand_source "$tag")
}
