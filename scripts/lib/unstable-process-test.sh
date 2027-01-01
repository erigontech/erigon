#!/usr/bin/env bash
# Tests for unstable-process.sh. Run directly; exits non-zero on failure.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")" || exit 1
# shellcheck source=scripts/lib/unstable-process.sh
source ./unstable-process.sh

fails=0
check() {
    local want="$1" got="$2" what="$3"
    if [[ "$want" != "$got" ]]; then
        echo "FAIL: $what — want [$want], got [$got]"
        fails=$((fails + 1))
    fi
}

# A plan has to be replayable from its seed, or a failure it caused cannot
# be reproduced.
a=$(unstable_plan 12345 5 2)
b=$(unstable_plan 12345 5 2)
check "$a" "$b" "same seed replays the same plan"

# A different seed is allowed to agree by chance, but not every seed may.
differs=0
for s in 1 2 3 4 5 6 7 8; do
    [[ "$(unstable_plan "$s" 5 2)" != "$a" ]] && differs=1
done
check 1 "$differs" "the seed changes the plan"

# The budget is the whole point: the campaign pays for a fixed number of
# disturbances however many slots there are to spend them on.
check 0 "$(unstable_plan 7 5 0 | grep -c .)" "budget 0 plans nothing"
check 1 "$(unstable_plan 7 5 1 | grep -c .)" "budget 1 plans one"
check 3 "$(unstable_plan 7 5 3 | grep -c .)" "budget 3 plans three"

# More budget than slots takes every slot once and stops.
check 5 "$(unstable_plan 7 5 99 | grep -c .)" "budget past the slot count saturates"

# Two disturbances in one slot would nest a restart inside a restart.
for s in 1 2 3 4 5 6 7 8 9 10; do
    plan=$(unstable_plan "$s" 5 3)
    dup_slots=$(echo "$plan" | cut -d: -f1 | sort | uniq -d)
    check "" "$dup_slots" "seed $s plans each slot at most once"
done

# The bootstrap interruption is decided on its own. It runs between the sync
# gate and the first unwind, before the leg knows how many iterations it will
# run, so it must not depend on that count.
check "$(unstable_bootstrap_kind 7)" "$(unstable_bootstrap_kind 7)" "bootstrap kind replays from its seed"
check 0 "$(for s in $(seq 1 80); do unstable_bootstrap_kind "$s"; done | grep -c kill-mid)" \
    "bootstrap never plans a kill-mid (no unwind in flight there)"
check 2 "$(for s in $(seq 1 80); do unstable_bootstrap_kind "$s"; done | sort -u | grep -c .)" \
    "both bootstrap kinds occur across seeds"

# The plan must cover the whole leg. It used to be built before ITER was
# final, so a longer leg got interruptions only in its opening slots.
check "" "$(for s in $(seq 1 60); do unstable_plan "$s" 10 3 | cut -d: -f1; done | awk '$1<1 || $1>10')" \
    "every planned slot lies in 1..iter"
check yes "$(for s in $(seq 1 60); do unstable_plan "$s" 10 3 | cut -d: -f1; done | awk '$1>5{f=1} END{print f?"yes":"no"}')" \
    "a 10-iteration leg can place an interruption in its back half"

# The point of randomising placement is that every mode eventually gets
# every kind. Neither a slot nor a kind may be unreachable.
slots_seen=$(for s in $(seq 1 200); do unstable_plan "$s" 5 2 | cut -d: -f1; done | sort -u | tr '\n' ' ')
check "1 2 3 4 5 " "$slots_seen" "every slot is reachable across seeds"
kinds_seen=$(for s in $(seq 1 200); do unstable_plan "$s" 5 2 | cut -d: -f2; done | sort -u | tr '\n' ' ')
check "kill-mid restart restart-dropdb " "$kinds_seen" "every kind is reachable across seeds"

# The soak reads its own slot out of the plan it was handed.
plan="0:restart
3:kill-mid"
check "kill-mid" "$(unstable_kind_for_slot "$plan" 3)" "slot with a disturbance"
check "" "$(unstable_kind_for_slot "$plan" 2)" "slot without one"
check "restart" "$(unstable_kind_for_slot "$plan" 0)" "bootstrap slot"
check "" "$(unstable_kind_for_slot "" 1)" "empty plan"

if [[ $fails -ne 0 ]]; then
    echo "$fails check(s) failed"
    exit 1
fi
echo "all unstable-process checks passed"
