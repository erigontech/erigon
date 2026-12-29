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
    holed one — one arriving file is enough. A gap between two members that are
    both below the frontier is not a hole either: what a verdict rests on is
    the listing from the frontier up.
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

/-- A coordinate boundary: the unit a listing's members are named by.

    Steps today, transactions where this is going - `Storage.Coordinates.Span`
    is already keyed in txNums, and the two meet when the archival side moves.
    The rules below are about where coverage reaches and where it stops, which
    hold of either unit, so nothing here should start depending on the boundary
    being a step. -/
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

/-- **A member entirely below the frontier is refused.** `admit` is the only way
    a member joins a listing, and retirement has already decided that what sits
    below the frontier is not there. Fetching it, or opening it because it
    happens to still be on disk, re-admits it.

    Entirely, not partly: retirement removes a member only when the whole of it
    is below the frontier, so a member that straddles the frontier is still
    there and still read from. Admission has to draw the line in the same place
    or the straddling member is refused by one and kept by the other. -/
def admit (f : Frontier) (l : Listing) (s : Span) : Listing :=
  if f < s.stop then l ++ [s] else l

/-- **A member below the frontier is refused even when its bytes are present.**
    Presence on disk is not admissibility: the frontier, not the directory, says
    what the listing has. -/
theorem a_member_below_the_frontier_is_refused
    (f : Frontier) (l : Listing) (s : Span) (h : s.stop ≤ f) :
    admit f l s = l := by
  simp [admit, Nat.not_lt.mpr h]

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

/-- The members a verdict may rest on, once the frontier has had its say. A
    listing read without this filter is a listing of whatever the directory
    happens to hold. -/
def readable (f : Frontier) (l : Listing) : Listing :=
  l.filter (fun s => decide (f < s.stop))

/-- What retirement left behind: the members entirely below the frontier. Their
    presence is the only evidence a listing carries that a retire pass ever ran
    on it, which is what tells a lost range from one never held. -/
def remnants (f : Frontier) (l : Listing) : Listing :=
  l.filter (fun s => decide (s.stop ≤ f))

/-- Where a listing read from a frontier reaches, and whether it stops at a
    hole. Two cases `coverage` cannot see on its own, because it is told nothing
    about retirement: a listing with nothing above the frontier reaches the
    frontier rather than zero — everything below is gone on purpose, so there is
    nothing left for it to be short of — and a listing whose lowest member begins
    *above* the frontier has a gap the reader would otherwise read straight
    through, but only where a remnant shows the listing once reached down there. -/
def coverageFrom (f : Frontier) (l : Listing) : Boundary × Bool :=
  match readable f l with
  | [] => (f, false)
  | s :: rest =>
      if f < s.start && !(remnants f l).isEmpty then (f, true) else reaches s.stop rest

/-- **A gap between two members below the frontier does not stop the reader.**
    This is the shape retirement leaves behind and the shape the cap fold kept
    reading as a hole: two remnants with a gap between them, and above both the
    member the node actually reads from. -/
theorem a_gap_below_the_frontier_does_not_stop_the_reader
    (f : Frontier) (s t u : Span)
    (hs : s.stop ≤ f) (ht : t.stop ≤ f) (hu : f < u.stop) (hmeet : u.start ≤ f) :
    coverageFrom f [s, t, u] = (u.stop, false) := by
  simp [coverageFrom, readable, reaches, Nat.not_lt.mpr hs, Nat.not_lt.mpr ht, hu,
    Nat.not_lt.mpr hmeet]

/-- **A listing with nothing above the frontier reaches the frontier.** Its
    members are all remnants, so it is not behind and it is not holed — it has
    answered everything it was ever going to be asked. Reading it as reaching
    zero makes a node refuse its own correct datadir. -/
theorem a_listing_entirely_below_the_frontier_reaches_it
    (f : Frontier) (s t : Span) (hs : s.stop ≤ f) (ht : t.stop ≤ f) :
    coverageFrom f [s, t] = (f, false) := by
  simp [coverageFrom, readable, Nat.not_lt.mpr hs, Nat.not_lt.mpr ht]

/-- **A gap that spans the frontier is a hole at the frontier.** The refusal
    below the frontier is not a licence to start reading wherever the next
    member happens to begin: the range between the frontier and that member is
    one the node answers from and does not have. -/
theorem a_gap_spanning_the_frontier_is_a_hole
    (f : Frontier) (s t : Span) (hs : s.stop ≤ f) (ht : f < t.stop)
    (hgap : f < t.start) :
    coverageFrom f [s, t] = (f, true) := by
  simp [coverageFrom, readable, remnants, Nat.not_lt.mpr hs, hs, ht, hgap]

/-- **A listing that never reached the frontier is behind it, not holed.** With
    no member below the frontier nothing on the disk says a retire pass ever ran,
    so the range between the frontier and the lowest member is one the node has
    never held rather than one it lost. A bounded node starts at its newest
    member and fills forward, never backward, so its window reaches below its
    members from the first block it executes; reading that as a hole makes every
    such node unreadable for as long as the window is wider than its data. -/
theorem a_listing_that_never_reached_the_frontier_is_behind
    (f : Frontier) (s t : Span)
    (hs : f < s.start) (hsstop : f < s.stop) (ht : f < t.stop)
    (hmeet : t.start = s.stop) :
    coverageFrom f [s, t] = (t.stop, false) := by
  simp [coverageFrom, readable, remnants, reaches, hs, hsstop, ht, hmeet,
    Nat.not_le.mpr hsstop, Nat.not_le.mpr ht]

/-- **A gap above the frontier still holes it.** The refusal is not a licence to
    stop looking: a member the node reads from, missing, is unreadable however
    many remnants sit below. -/
theorem a_gap_above_the_frontier_still_holes
    (f : Frontier) (s t : Span)
    (hs : f < s.stop) (ht : f < t.stop) (hgap : s.stop < t.start) :
    holed (readable f [s, t]) = true := by
  simp [readable, holed, coverage, reaches, hs, ht, (Nat.ne_of_lt hgap).symm]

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

/-- Whether a member covers the coordinate a read asks about. -/
def covers (s : Span) (c : Boundary) : Bool :=
  decide (s.start ≤ c) && decide (c < s.stop)

/-- What the level reports **about a coordinate**, which is the question this
    file opens by naming and `verdict` does not take. Dropping a transient is
    sound only for a coordinate the transient does not cover; for one it does,
    the settled listing looks complete and answers from state that is about to
    change, which is the invention in a third form. -/
def verdictAt (st : Staged) (c : Boundary) : Answer :=
  if st.any (fun m => m.2 == Presence.arriving && covers m.1 c) then Answer.unreadable
  else verdict st

/-- **A transient the read does not reach does not change the verdict.** This is
    the coordinate-bearing form of `an_arriving_member_does_not_change_the_verdict`,
    and the hypotheses are what that statement left implicit. -/
theorem an_arriving_member_clear_of_the_coordinate_does_not_change_the_verdict
    (st : Staged) (s : Span) (c : Boundary)
    (hclear : covers s c = false)
    (hnone : st.any (fun m => m.2 == Presence.arriving && covers m.1 c) = false) :
    verdictAt (st ++ [(s, Presence.arriving)]) c = verdictAt st c := by
  simp [verdictAt, List.any_append, hnone, hclear,
    an_arriving_member_does_not_change_the_verdict]

/-- **A transient covering the coordinate reads unreadable.** A level asked
    about a coordinate a member is still arriving at cannot answer from the
    settled listing: that listing is contiguous below the transient, so it
    reports `value` for a coordinate no level can show. Refusing is the only
    answer that is not an invention. -/
theorem an_arriving_member_covering_the_coordinate_is_unreadable
    (st : Staged) (s : Span) (c : Boundary) (hcov : covers s c = true) :
    verdictAt (st ++ [(s, Presence.arriving)]) c = Answer.unreadable := by
  simp [verdictAt, hcov]

/-- **A level still answers below the span it cannot show.** The corollary a
    listing end has to respect: a coordinate under the start of an arriving
    member is clear of it, so the level answers as it did before that member
    landed. A level that stops lower refuses coordinates it can show, and on a
    node whose only member above the frontier is the one that just landed,
    stopping at nothing refuses them all. -/
theorem a_level_answers_below_the_span_it_cannot_show
    (st : Staged) (s : Span) (c : Boundary)
    (hbelow : c < s.start)
    (hnone : st.any (fun m => m.2 == Presence.arriving && covers m.1 c) = false) :
    verdictAt (st ++ [(s, Presence.arriving)]) c = verdict st := by
  have hstart : ¬ (s.start ≤ c) := Nat.not_le.mpr hbelow
  have hclear : covers s c = false := by
    simp [covers, hstart]
  simp [verdictAt, List.any_append, hnone, hclear,
    an_arriving_member_does_not_change_the_verdict]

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

/-- Waiting, as the archive does it: every member that was arriving has landed.
    Nothing joins the listing and nothing leaves it — only the archive's own
    work finishes. -/
def settle (st : Staged) : Staged := st.map (fun m => (m.1, Presence.present))

/-- Settling leaves exactly the spans that were staged, in the order they were
    staged in. -/
theorem settle_settles_every_span (st : Staged) :
    settled (settle st) = st.map Prod.fst := by
  induction st with
  | nil => rfl
  | cons _ t ih => simpa [settle, settled] using ih

/-- **A wait resolves an arriving member.** A level whose spans tile is
    unreadable only for as long as some member is still arriving, so waiting is
    an answer: the archive's own work ends it, with nothing asked of whoever is
    waiting. -/
theorem waiting_resolves_an_arriving_member (st : Staged)
    (hne : (st.map Prod.fst).isEmpty = false)
    (hh : holed (st.map Prod.fst) = false) :
    verdict (settle st) = Answer.value := by
  simp [verdict, settle_settles_every_span, hne, hh]

/-- **A wait never resolves a hole.** The hole is in the spans themselves, so
    it survives every member landing: a level short of a member answers
    unreadable however long it is left, and a reader told to wait is told to
    wait forever. The two unreadables are one answer to a reader and two to
    whoever must decide what to do about it. -/
theorem waiting_does_not_resolve_a_hole (st : Staged)
    (hne : (st.map Prod.fst).isEmpty = false)
    (hh : holed (st.map Prod.fst) = true) :
    verdict (settle st) = Answer.unreadable := by
  simp [verdict, settle_settles_every_span, hne, hh]

/-- What a node has to go on about supply: whether it has read a catalogue at
    all, and what that catalogue names. The two are separate because an empty
    listing is ambiguous on its own -- nothing read and nothing to find are the
    same emptiness from the inside. -/
structure Supply where
  read  : Bool
  names : Listing

/-- What a coordinate the node cannot cover locally means, given what it has
    read about supply. -/
def supplyAnswer (s : Supply) (c : Boundary) : Answer :=
  if !s.read then Answer.unreadable
  else if s.names.any (fun m => covers m c) then Answer.value
  else Answer.absent

/-- **An unread catalogue answers unreadable, never absent.** Both are the empty
    listing, so a node reading absence off one it never read reports on supply it
    has not consulted -- and names the steps as unoffered when what it knows is
    only that it has not asked. -/
theorem an_unread_catalogue_is_not_an_empty_one (c : Boundary) :
    supplyAnswer ⟨false, []⟩ c = Answer.unreadable ∧
    supplyAnswer ⟨true, []⟩ c = Answer.absent := by
  constructor <;> simp [supplyAnswer]

/-- **So it faults rather than rejects.** The refusal belongs to the archive
    that has not been read, not to the caller that asked. -/
theorem an_unread_catalogue_faults_rather_than_rejects (c : Boundary) :
    outcome (supplyAnswer ⟨false, []⟩ c) = Outcome.faulted ∧
    outcome (supplyAnswer ⟨false, []⟩ c) ≠ Outcome.rejected := by
  constructor <;> simp [supplyAnswer, outcome]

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

/-- The first absent range in a listing: where coverage stops, and where the next
    member begins. `none` when the listing is contiguous. -/
def gapAfter : Listing → Option (Boundary × Boundary)
  | [] => none
  | [_] => none
  | s :: t :: rest => if s.stop = t.start then gapAfter (t :: rest) else some (s.stop, t.start)

/-- **A gap is named by the range that is absent, not by the members that bound
    it.** Both neighbours are present and whole, so a report naming them sends the
    reader to members that are not the problem — the cause-and-consequence fault
    one coordinate below the level. What a reader needs is the absent range, and
    for each member on the disk that intersects it, why that member was refused. -/
theorem a_gap_is_named_by_the_absent_range (s t : Span) (hgap : s.stop ≠ t.start) :
    gapAfter [s, t] = some (s.stop, t.start) := by
  simp [gapAfter, hgap]

/-- A contiguous listing names no gap, however high it starts. -/
theorem a_contiguous_listing_names_no_gap (s t : Span) (hmeet : s.stop = t.start) :
    gapAfter [s, t] = none := by
  simp [gapAfter, hmeet]

end Archival
