#!/usr/bin/env bash
# unstable-process.sh — plan where a soak leg interrupts its own node.
#
# A restart pinned to one point in the leg only ever tests that point. The
# plan spreads a fixed budget of interruptions over the leg's slots instead,
# so across cycles every unwind mode meets every kind of interruption without
# the leg paying for one per mode.
#
# Slots 1..N are that iteration's regime-driven unwind. The gap between the
# sync gate and the first unwind is decided separately, by
# unstable_bootstrap_kind: it runs before the regime plan fixes how many
# iterations the leg has, so folding it into a slot space sized by that count
# left the back of a long leg unreachable.
#
# Kinds: restart (graceful, files kept), restart-dropdb (graceful, chaindata
# removed so the files alone decide where execution resumes), kill-mid
# (SIGKILL with the unwind in flight).

UNSTABLE_ITER_KINDS=(restart restart-dropdb kill-mid)
UNSTABLE_BOOTSTRAP_KINDS=(restart restart-dropdb)

# unstable_plan <seed> <iter> <budget> — emits "slot:kind" lines, slot-ascending.
# The seed is what makes a failure replayable, so it is recorded by the caller.
unstable_plan() {
    local seed="$1" iter="$2" budget="$3"
    [[ "$budget" -le 0 ]] && return 0

    local -a slots=()
    local n
    for ((n = 1; n <= iter; n++)); do slots+=("$n"); done

    RANDOM=$seed
    local i j tmp
    for ((i = ${#slots[@]} - 1; i > 0; i--)); do
        j=$((RANDOM % (i + 1)))
        tmp=${slots[i]}
        slots[i]=${slots[j]}
        slots[j]=$tmp
    done

    local take=$budget
    ((take > ${#slots[@]})) && take=${#slots[@]}

    local -a chosen=()
    local slot kind
    for ((i = 0; i < take; i++)); do
        slot=${slots[i]}
        kind=${UNSTABLE_ITER_KINDS[$((RANDOM % ${#UNSTABLE_ITER_KINDS[@]}))]}
        chosen+=("$slot:$kind")
    done

    printf '%s\n' "${chosen[@]}" | sort -t: -k1,1n
}

# unstable_kind_for_slot <plan> <slot> — the kind planned for that slot, or empty.
unstable_kind_for_slot() {
    local plan="$1" slot="$2"
    [[ -z "$plan" ]] && return 0
    awk -F: -v s="$slot" '$1 == s { print $2; exit }' <<<"$plan"
}

# unstable_bootstrap_kind <seed> — the interruption before the first unwind.
# No kill-mid: there is no unwind in flight to interrupt there.
unstable_bootstrap_kind() {
    RANDOM=$(($1 + 10007))
    echo "${UNSTABLE_BOOTSTRAP_KINDS[$((RANDOM % ${#UNSTABLE_BOOTSTRAP_KINDS[@]}))]}"
}
