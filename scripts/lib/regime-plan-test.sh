#!/usr/bin/env bash
# regime-plan-test.sh — checks for the regime plan builder.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")" || exit 1
# shellcheck source=./regime-plan.sh
source ./regime-plan.sh

fails=0
check() {
    local label="$1" want="$2" got="$3"
    if [[ "$want" == "$got" ]]; then
        echo "  ok   $label"
    else
        echo "  FAIL $label"
        echo "       want: $want"
        echo "       got:  $got"
        fails=$((fails + 1))
    fi
}

echo "regime_multiset:"
check "repeats=1 is a single sweep" \
    "1 2 3 4 5" "$(regime_multiset 1 1 2 3 4 5 | sort -n | tr '\n' ' ' | sed 's/ $//')"
check "repeats=2 gives 10 slots" \
    "10" "$(regime_multiset 2 1 2 3 4 5 | wc -l | tr -d ' ')"
check "repeats=2 doubles every regime, regime 1 included" \
    "2 2 2 2 2" "$(for r in 1 2 3 4 5; do regime_multiset 2 1 2 3 4 5 | grep -c "^$r\$"; done | tr '\n' ' ' | sed 's/ $//')"
check "a missing regime 3 does not renumber the rest" \
    "1 1 2 2 4 4 5 5" "$(regime_multiset 2 1 2 4 5 | sort -n | tr '\n' ' ' | sed 's/ $//')"
check "repeats=3 gives 15 slots" \
    "15" "$(regime_multiset 3 1 2 3 4 5 | wc -l | tr -d ' ')"

echo "regime_repeats_multiset:"
counts() { local seed="$1" max="$2" r; for r in 1 2 3 4 5; do
    regime_repeats_multiset "$seed" "$max" 1 2 3 4 5 | grep -c "^$r\$"; done | tr '\n' ' ' | sed 's/ $//'; }
check "same seed replays the same counts" "$(counts seed-r 5)" "$(counts seed-r 5)"
[[ "$(counts seed-r 5)" != "$(counts seed-s 5)" ]] && echo "  ok   a different seed redraws the counts" || { echo "  FAIL seed-s matched seed-r"; fails=$((fails+1)); }
# A regime drawn zero times is coverage silently lost, not a lighter leg.
zero=$(for s in $(seq 1 200); do counts "z$s" 5; echo; done | tr ' ' '\n' | grep -c '^0$')
check "no regime is ever drawn zero times" "0" "$zero"
over=$(for s in $(seq 1 200); do counts "o$s" 5; echo; done | tr ' ' '\n' | grep -v '^$' | awk '$1>5' | wc -l | tr -d ' ')
check "no regime exceeds the max" "0" "$over"
check "max=1 degenerates to a single sweep" "1 1 1 1 1" "$(counts fixed 1)"
# The point of a randomized max: a run long enough to meet its own rebuild
# output repeatedly. A flat 2 can never produce three in a row.
runs=$(for s in $(seq 1 200); do regime_repeats_multiset "q$s" 5 1 2 3 4 5 | regime_shuffle "q$s-ord" \
    | tr '\n' ' ' | grep -oE '([2-5]) \1 \1'; done | wc -l | tr -d ' ')
[[ "$runs" -gt 0 ]] && echo "  ok   three of a mode in a row is reachable ($runs over 200 seeds)" || { echo "  FAIL no run of three in 200 seeds"; fails=$((fails+1)); }

echo "regime_shuffle:"
a=$(regime_multiset 2 1 2 3 4 5 | regime_shuffle seed-x | tr '\n' ' ')
b=$(regime_multiset 2 1 2 3 4 5 | regime_shuffle seed-x | tr '\n' ' ')
c=$(regime_multiset 2 1 2 3 4 5 | regime_shuffle seed-y | tr '\n' ' ')
check "same seed replays the same order" "$a" "$b"
[[ "$a" != "$c" ]] && echo "  ok   a different seed reorders" || { echo "  FAIL seed-y matched seed-x"; fails=$((fails+1)); }
check "shuffling preserves the multiset" \
    "$(regime_multiset 2 1 2 3 4 5 | sort -n | tr '\n' ' ')" \
    "$(echo "$a" | tr ' ' '\n' | grep -v '^$' | sort -n | tr '\n' ' ')"
# An order that always opened on the same regime would hide ordering defects.
firsts=$(for s in $(seq 1 60); do regime_multiset 2 1 2 3 4 5 | regime_shuffle "s$s" | head -1; done | sort -u | tr '\n' ' ' | sed 's/ $//')
check "every regime can open a leg" "1 2 3 4 5" "$firsts"
# The point of repeats=2: a mode must be able to follow itself.
adj=$(for s in $(seq 1 200); do regime_multiset 2 1 2 3 4 5 | regime_shuffle "s$s" | tr '\n' ' ' \
    | grep -oE '([2-5]) \1' ; done | wc -l | tr -d ' ')
[[ "$adj" -gt 0 ]] && echo "  ok   a mode can repeat back-to-back ($adj over 200 seeds)" || { echo "  FAIL no back-to-back repeat in 200 seeds"; fails=$((fails+1)); }

echo "regime_bands:"
sample=$(mktemp)
cat > "$sample" <<'SAMPLE'
regime=1 depth=49 target=4324377 in=changeset lo=4324330 hi=4324425
regime=2 depth=3913 target=4320513 in=mdbx lo=4316698 hi=4324328
regime=4 depth=23942 target=4300484 in=per-step:v3.0-commitment.414-415.kv lo=4295117 hi=4305852
DEPTHS=49,3913,23942
SAMPLE
check "parses regime/lo/hi, skipping non-regime lines" \
    "1 4324330 4324425|2 4316698 4324328|4 4295117 4305852" \
    "$(regime_bands "$sample" | tr '\n' '|' | sed 's/|$//')"
check "an absent regime is simply absent" "" "$(regime_bands "$sample" | awk '$1==3')"
rm -f "$sample"

echo "regime_classify:"
bsample=$(mktemp)
cat > "$bsample" <<'SAMPLE'
regime=1 depth=49 target=4327233 in=changeset lo=4327186 hi=4327281
regime=2 depth=5341 target=4321941 in=mdbx lo=4316698 hi=4327184
regime=4 depth=23942 target=4300484 in=per-step lo=4295117 hi=4305852
SAMPLE
check "a shallow target is regime 1" "1" "$(regime_classify "$bsample" 4327232)"
# The 300-deep probe: the whole point is that it is NOT regime 1.
check "a 300-deep target is regime 2, not 1" "2" "$(regime_classify "$bsample" 4326982)"
check "band edges belong to their band" "1|1" \
    "$(regime_classify "$bsample" 4327186)|$(regime_classify "$bsample" 4327281)"
check "a target in a file-backed band classifies" "4" "$(regime_classify "$bsample" 4300484)"
check "a gap between bands is unclassified" "" "$(regime_classify "$bsample" 4310000)"
check "a target above every band is unclassified" "" "$(regime_classify "$bsample" 4327999)"
rm -f "$bsample"

echo "regime_draw:"
d1=$(regime_draw tag-1 100 200); d2=$(regime_draw tag-1 100 200)
check "same tag replays the same target" "$d1" "$d2"
[[ "$d1" -ge 100 && "$d1" -le 200 ]] && echo "  ok   target lands inside the band" || { echo "  FAIL $d1 outside 100-200"; fails=$((fails+1)); }
check "a single-block band is allowed" "7" "$(regime_draw tag-2 7 7)"
regime_draw tag-3 200 100 >/dev/null 2>&1
check "an inverted band is refused, not silently drawn" "1" "$?"
# Two draws of one regime must differ, or a repeat re-runs the same unwind.
u=$(for i in $(seq 1 40); do regime_draw "iter-$i" 4200002 4232532; done | sort -u | wc -l | tr -d ' ')
[[ "$u" -gt 30 ]] && echo "  ok   per-iteration tags spread the target ($u/40 distinct)" || { echo "  FAIL only $u/40 distinct"; fails=$((fails+1)); }

echo
if [[ "$fails" -eq 0 ]]; then echo "regime-plan: ok"; else echo "regime-plan: $fails FAILED"; exit 1; fi
