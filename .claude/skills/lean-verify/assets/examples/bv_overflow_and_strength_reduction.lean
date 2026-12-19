import Std.Tactic.BVDecide

-- Sample bug: overflow in an unsigned average
def avgBad (a b : BitVec 32) : BitVec 32 := (a + b) >>> 1
def avgGood (a b : BitVec 32) : BitVec 32 := (a &&& b) + ((a ^^^ b) >>> 1)
def avgSpec (a b : BitVec 32) : BitVec 32 :=
  ((a.zeroExtend 33 + b.zeroExtend 33) >>> 1).truncate 32

theorem good_ok (a b : BitVec 32) : avgGood a b = avgSpec a b := by
  unfold avgGood avgSpec; bv_decide

-- Expected to FAIL: bv_decide reports the counterexample a = b = 0xFFFFFFFF
theorem bad_ng (a b : BitVec 32) : avgBad a b = avgSpec a b := by
  unfold avgBad avgSpec; bv_decide

-- Equivalence for performance work: x*8 + x*2 == x*10 ; x%8 == x&&&7
theorem mul10 (x : BitVec 32) : (x <<< 3) + (x <<< 1) = x * 10 := by bv_decide
theorem mod8 (x : BitVec 32) : x % 8 = x &&& 7 := by bv_decide

-- Mutation check: change one constant/operator and confirm bv_decide now finds a counterexample.
-- If a mutant were still proved, the original proof could be vacuous (wrong model, trivially true property).
-- Expected to FAIL: x*4 + x*2 is x*6, not x*10 (counterexample found: x = 0xFFFFFFFF)
theorem mul10_mutant_ng (x : BitVec 32) : (x <<< 2) + (x <<< 1) = x * 10 := by bv_decide
-- Expected to FAIL: x &&& 6 drops bit 0 (counterexample found: x = 0xFFFFFFFF)
theorem mod8_mutant_ng (x : BitVec 32) : x % 8 = x &&& 6 := by bv_decide
