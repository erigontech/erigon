/-
  Who counts: the quorum roster, and where age may sit.

  The population a promotion is measured against is **agreed or configured**.
  Changing it is a separate protocol — the equivalent of a fork — not something
  that follows from who happens to be reachable. Today's implementation derives
  the denominator from whoever it has observed (`issuers` is filled by
  `Observe`), so the population is incidental rather than agreed. That is the
  defect this file is about.

  Two candidate denominators are compared below, and the comparison settles
  where the concept of **age** can and cannot be used. The high-water floor was
  rejected for its liveness cost, which is proved in `Quorum.lean`; age is the
  proposed discriminator instead. The result here is that age cannot sit in the
  arithmetic — it belongs in the governance act.
-/
import Archival.Quorum

namespace Archival

/-- The agreed roster. `size` is a configured parameter, changed only by an
    explicit act; `live` is how many of them have been heard from recently. -/
structure Roster where
  size     : Nat
  live     : Nat
  live_le  : live ≤ size

/-- A strict-majority floor over a given denominator. -/
def floorOver (denominator : Nat) : Nat := denominator / 2 + 1

/-- A tally clears the floor computed over some denominator. -/
def clears (denominator tally : Nat) : Prop := floorOver denominator ≤ tally

/-! ## Which denominator

  The question is whether the floor is computed over the agreed roster or over
  the subset currently heard from. -/

/-- **The agreed roster as denominator admits no manufactured quorum.** A tally
    short of the floor stays short however many members fall silent, because the
    figure it is compared against does not move. -/
theorem agreed_denominator_is_stable
    (r : Roster) (t : Nat) (hshort : ¬ clears r.size t) (r' : Roster)
    (hsame : r'.size = r.size) : ¬ clears r'.size t := by
  rw [hsame]; exact hshort

/-- **The live subset as denominator manufactures quorum.** Ten agreed members
    and a floor of six reject a tally of four; with six still heard from the
    floor is four and the same four votes decide. So age cannot be allowed to
    move the denominator: a partition would promote a minority view, and a
    consumer holding the old binding would disagree with it for ever. -/
example : ¬ clears 10 4 ∧ clears 6 4 := by
  unfold clears floorOver
  omega

/-- **The agreed roster has a liveness cost, and this is it.** If fewer members
    are heard from than the floor requires, nothing can be promoted at all.
    That cost is why the high-water floor was rejected, and it does not go away
    by moving to an agreed roster — it is the price of a stable denominator. -/
theorem agreed_denominator_can_stall
    (r : Roster) (t : Nat) (hlive : r.live < floorOver r.size) (ht : t ≤ r.live) :
    ¬ clears r.size t := by
  unfold clears
  omega

/-! ## Where age belongs

  Age cannot move the denominator, and a stable denominator stalls when members
  fall silent. What remains is to let age drive the **agreed act** that changes
  the roster, rather than the arithmetic that reads it. -/

/-- A proposal to change the roster: a new size, and the tally backing it. -/
structure RosterChange where
  newSize : Nat
  backing : Nat

/-- **A roster change must clear the floor of the roster it replaces.**

    This is the rule that makes "agreed" mean something. Without it a minority
    could shrink the roster and then promote whatever it liked — the same
    manufactured quorum, one level up, and a far cheaper attack than winning a
    vote. Age may be the evidence that a member has gone, and the reason to
    propose its removal; it may not be the mechanism that enacts it. -/
def changeAgreed (r : Roster) (c : RosterChange) : Prop := clears r.size c.backing

/-- **A roster change is subject to the floor it is changing.** Shrinking the
    roster is therefore exactly as hard as promoting a binding under it, which
    is what makes the change a protocol act rather than a side effect of
    someone switching a node off. -/
theorem shrink_needs_the_old_floor
    (r : Roster) (c : RosterChange) (hshort : ¬ clears r.size c.backing) :
    ¬ changeAgreed r c := hshort

/-- **An agreed shrink lowers the floor, so promotion becomes possible again.**
    This is how liveness is recovered: not by a timeout, and not by the
    denominator drifting, but by an act that clears the old floor and then
    leaves a smaller one behind. The archive stalls between the members going
    and the change being agreed, and that window is the protocol's visible
    cost. -/
theorem agreed_shrink_lowers_the_floor
    (r : Roster) (c : RosterChange) (hsmaller : c.newSize < r.size) :
    floorOver c.newSize ≤ floorOver r.size := by
  unfold floorOver
  omega

end Archival
