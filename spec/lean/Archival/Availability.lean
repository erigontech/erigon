/-
  Availability: what a level may answer about a coordinate, and what it may
  blame when it answers short.

  The archive is a hierarchy of lookup levels, and every level answers one of
  three things about a coordinate: the value, that it is absent, or that it
  cannot be read. The rule that matters is the one the prose spec states and
  the code keeps breaking: **unreadable is not absent**. A level that turns one
  into the other does not fail, it invents a fact, and everything downstream
  treats the invention as state.

  This file is about the three ways that invention gets in:

  * **Retirement makes a short listing correct.** Members below the retire
    frontier are gone on purpose. A listing that begins at the frontier is
    complete, and reading it as holed is the first mistake. Worse, admitting
    one member back from below the frontier turns a correct listing into a
    holed one — one arriving file is enough.
  * **A transient is not a verdict.** A member being written or fetched is
    neither readable nor missing. A level that counts it as either reports a
    conclusion about a state that is about to change.
  * **A consequence is not a cause.** Levels share one cap, so the first level
    to cut it makes every other level cut too. Naming the last one to cut is
    naming a consequence, and it sends whoever reads the report to the wrong
    files.

  What is deliberately not here: the lookup hierarchy itself, and repair. This
  states what one level may conclude, which is what the cap-lowering code was
  silently assuming.
-/
import Archival.Residency

namespace Archival

/-- A coordinate boundary. Steps, not transactions: the boundary is the unit a
    listing's members are named by. -/
abbrev Boundary := Nat

/-- One member of a listing: the half-open span of boundaries it covers. -/
structure Span where
  start : Boundary
  stop  : Boundary
  deriving DecidableEq

/-- A listing's members, lowest first. -/
abbrev Listing := List Span

/-- Where coverage reaches from a boundary already reached, and whether it
    stops at a hole. A later member the coverage does not reach is a hole; one
    that is simply not there yet is not. -/
def reaches (from_ : Boundary) : Listing → Boundary × Bool
  | [] => (from_, false)
  | s :: rest => if s.start = from_ then reaches s.stop rest else (from_, true)

/-- Where a listing's coverage ends, and whether it ends at a hole. -/
def coverage : Listing → Boundary × Bool
  | [] => (0, false)
  | s :: rest => reaches s.stop rest

/-- A listing is holed when a member above its coverage exists. -/
def holed (l : Listing) : Bool := (coverage l).2

/-- The retire frontier. Members below it were removed on purpose, so a
    listing that starts here is complete and not short. -/
abbrev Frontier := Boundary

/-- **A member below the frontier is refused.** `admit` is the only way a
    member joins a listing, and retirement has already decided that what sits
    below the frontier is not there. Fetching it, or opening it because it
    happens to still be on disk, re-admits it. -/
def admit (f : Frontier) (l : Listing) (s : Span) : Listing :=
  if f ≤ s.start then l ++ [s] else l

/-- **A member below the frontier is refused even when its bytes are present.**
    Presence on disk is not admissibility: the frontier, not the directory, says
    what the listing has. -/
theorem a_member_below_the_frontier_is_refused
    (f : Frontier) (l : Listing) (s : Span) (h : s.start < f) :
    admit f l s = l := by
  simp [admit, Nat.not_le.mpr h]

/-- **A member below the frontier holes the listing retirement had made
    correct.** This is why the refusal above has to be the only door: the
    listing was contiguous, and one member from below the frontier is enough to
    make every level that shares the cap read short. -/
theorem a_member_below_the_frontier_holes_the_listing
    (s t : Span) (rest : Listing) (hgap : s.stop < t.start) :
    holed (s :: t :: rest) = true := by
  simp [holed, coverage, reaches, (Nat.ne_of_lt hgap).symm]

/-- **Members that meet are not holed, however high the listing starts.** A
    listing that begins at the frontier has run out of members below, which is
    retirement working; lowering the cap to it makes execution read values from
    before the frontier. -/
theorem members_that_meet_are_not_holed (s t : Span) (hmeet : t.start = s.stop) :
    holed [s, t] = false := by
  simp [holed, coverage, reaches, hmeet]

/-- What a level may answer about a coordinate. `unreadable` is not `absent`:
    the first says the level could not tell, the second says it could. -/
inductive Answer where
  | value
  | absent
  | unreadable
  deriving DecidableEq

/-- A member's state. `arriving` is one being written or fetched: it is neither
    readable nor missing, and it is about to change. -/
inductive Presence where
  | present
  | arriving
  deriving DecidableEq

/-- A listing as it sits, transients included. -/
abbrev Staged := List (Span × Presence)

/-- The members a verdict may rest on. A member in flight is not yet a
    member. -/
def settled (st : Staged) : Listing :=
  (st.filter (fun m => m.2 == Presence.present)).map Prod.fst

/-- What the level reports. -/
def verdict (st : Staged) : Answer :=
  if (settled st).isEmpty then Answer.absent
  else if holed (settled st) then Answer.unreadable
  else Answer.value

/-- A member in flight is not part of what a verdict rests on. -/
theorem an_arriving_member_is_not_settled (st : Staged) (s : Span) :
    settled (st ++ [(s, Presence.arriving)]) = settled st := by
  simp [settled]

/-- **A member still arriving does not change the verdict.** The question a
    level answers has to be invariant across transients, or the answer is a
    statement about timing rather than about the archive. -/
theorem an_arriving_member_does_not_change_the_verdict
    (st : Staged) (s : Span) :
    verdict (st ++ [(s, Presence.arriving)]) = verdict st := by
  simp [verdict, an_arriving_member_is_not_settled]

/-- **A hole reads unreadable, never absent.** The members below the hole are
    there; a level that answers `absent` has reported on bytes it holds. -/
theorem a_hole_reads_unreadable_not_absent (st : Staged)
    (hne : (settled st).isEmpty = false) (hh : holed (settled st) = true) :
    verdict st = Answer.unreadable := by
  simp [verdict, hne, hh]

/-- Where a read ends up. `faulted` blames the archive, `rejected` blames what
    the caller was given; the two send whoever reads the report to different
    places. -/
inductive Outcome where
  | answered
  | faulted
  | rejected
  deriving DecidableEq

/-- What a reader may conclude from a level's answer. -/
def outcome : Answer → Outcome
  | Answer.value => Outcome.answered
  | Answer.absent => Outcome.answered
  | Answer.unreadable => Outcome.faulted

/-- **An unreadable level faults; it never rejects.** A reader that carries on
    past `unreadable` computes from state the level could not show, and then
    blames the input for the disagreement — a fault in the archive reported as
    a fault in the chain. -/
theorem an_unreadable_level_faults_rather_than_rejects (st : Staged)
    (h : verdict st = Answer.unreadable) :
    outcome (verdict st) = Outcome.faulted ∧ outcome (verdict st) ≠ Outcome.rejected := by
  simp [h, outcome]

/-- The cap every level shares, and what one level does to it. -/
abbrev Cap := Boundary

/-- A level lowers a cap when it reports stopping below it. -/
def lowers (stops : Cap → Cap) (c : Cap) : Prop := stops c < c

/-- **A level may be blamed only for lowering the cap the view started from.**
    Levels are folded to a fixpoint, so after the first cut every other level
    cuts too; the one that cut last is a consequence of the one that cut
    first. -/
def blameable (stops : Cap → Cap) (start : Cap) : Prop := lowers stops start

/-- A level holed in the middle: it cuts any cap above the hole. -/
def holedLevel (at_ : Cap) : Cap → Cap := fun c => if at_ < c then at_ else c

/-- A level whose top member ends at `top`: contiguous on its own, so it cuts
    nothing until something else has already cut below `top`. -/
def shortenedLevel (top floor : Cap) : Cap → Cap := fun c => if c < top then floor else c

/-- **The level that lowers last need not be a cause at all.** The shortened
    level leaves the starting cap alone and only cuts once the holed level has
    cut below its top — so a report naming the last lowerer names a level whose
    own listing is intact. -/
theorem the_level_that_lowers_last_need_not_be_a_cause :
    ¬ lowers (shortenedLevel 392 384) 402 ∧ lowers (shortenedLevel 392 384) (holedLevel 390 402) := by
  constructor
  · simp [lowers, shortenedLevel]
  · simp [lowers, shortenedLevel, holedLevel]

/-- **The cause named is the level that lowers the starting cap.** -/
theorem the_cause_is_the_level_that_lowers_the_starting_cap :
    blameable (holedLevel 390) 402 ∧ ¬ blameable (shortenedLevel 392 384) 402 := by
  constructor
  · simp [blameable, lowers, holedLevel]
  · simp [blameable, lowers, shortenedLevel]

end Archival
