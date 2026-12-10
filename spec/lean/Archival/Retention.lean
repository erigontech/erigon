/-
  Retention: what a node keeps, as against what the population holds.

  `Quorum.mayRetire` answers retirement as a **permission** — when a publisher
  may stop offering a set. This file answers the other half, which the model
  never had: what one node is supposed to keep in the first place. Without it
  the retire frontier in `Availability` is a boundary with no origin, and a
  consumer has nothing to measure a catalogue against.

  That gap is not theoretical. A `minimal` consumer took the canonical
  catalogue as its wanted set and fetched an archive publisher's deep history,
  because nothing said the catalogue describes the *population's* holdings and
  not the node's own obligations. Each file landed below the node's own
  frontier, holed a listing retirement had made correct, and stopped the
  readable view 18 steps below the files.

  A node answers to **two** retentions at once, and conflating them is what
  produced the failure:

  * **Read retention** is the range it must answer reads from. It fixes the
    frontier in `Availability`, and nothing below it belongs in a read
    listing.
  * **Serve retention** is what it holds for the population. The archive's
    defining property is that the whole canonical set is available though every
    supplier holds a part, so a node is *expected* to hold ranges it never
    reads from.

  So the three rules below. A span is below the frontier only when the whole of
  it is: retirement removes a file that way, and admission that drew the line
  anywhere else would refuse a straddling file retirement keeps. The frontier
  comes from the policy and the tip, never from the disk — files present below
  it do not move it and files missing above it do not either, and a frontier
  inferred from what happens to be on disk cannot tell a remnant from a hole.
  An offer does not widen read
  retention: the catalogue names what the *population* has. And holding is not
  reading — a span the node serves is legitimate to fetch and still refused by
  the read listing, which is the case the code has to carry rather than
  collapse.

  Who owns what. The **chain and its tip** are execution's. The **local disk** is
  storage's: which spans are held, retired, reclaimed. The **population's
  holdings** are the archive's, learned from the catalogue. Retention sits across
  the three, which is why it names its inputs rather than reaching for them — a
  frontier computed from the disk is storage answering a question only execution
  can answer.

  Naming them is also how this stays small. `Tip` below is the whole of what
  retention takes from execution: two numbers and the invariant between them.
  This file does not model a chain, a stage loop or a datadir, and should not
  grow to — a spec that followed its inputs to their owners would end up
  specifying the system.

  What is deliberately not here: how a class is chosen, when a node moves
  between classes, and which spans a node is asked to serve. This states what
  the two retentions oblige once they are known.
-/
import Archival.Availability

namespace Archival

/-- What a node is for, as retention sees it. The distinctions that matter are
    how far back it answers from, so classes that keep the same range are the
    same class here. -/
inductive Class where
  | minimal
  | full
  | archive
  deriving DecidableEq

/-- How far back each class keeps, counted below the tip. `none` is unbounded:
    an archive keeps everything, which is the property the archive exists for. -/
structure Policy where
  window : Class → Option Nat

/-- The frontier a policy puts a node at. A function of the policy and the tip
    only: nothing on disk is an input, so the same policy and tip give the same
    frontier however different two nodes' files are. -/
def frontierOf (p : Policy) (c : Class) (tip : Boundary) : Frontier :=
  match p.window c with
  | none => 0
  | some w => tip - w

/-- **An archive's frontier is zero.** It retires nothing, so no listing of its
    is ever legitimately short at the bottom. -/
theorem an_archive_keeps_everything (p : Policy) (tip : Boundary)
    (h : p.window Class.archive = none) :
    frontierOf p Class.archive tip = 0 := by
  simp [frontierOf, h]

/-- **A bounded class keeps its window and no more.** -/
theorem a_bounded_class_keeps_only_its_window (p : Policy) (c : Class) (tip w : Boundary)
    (h : p.window c = some w) :
    frontierOf p c tip = tip - w := by
  simp [frontierOf, h]

/-- What retention needs from execution, and nothing more: where the chain is
    now, and the highest it has ever been. This is a **boundary**, not a model
    of the chain — execution owns both numbers, retention reads them and never
    sets them, and anything else about a chain belongs where that lives.

    Both are needed because retention spans the two. The policy is stated
    against the current tip, but retirement acted at the frontier the tip had
    reached when it ran, and that act cannot be undone. A rewind moves `now`;
    `high` is a fact about the past and cannot move. -/
structure Tip where
  now : Boundary
  high : Boundary
  rewound : now ≤ high

/-- The frontier a *reader* measures against: the policy applied to the chain's
    high-water tip, not to its current one. Retirement already happened there,
    so a rewind moves what the node executes and not what it can read from.

    This is the distinction the model did not have. `frontierOf` is the policy's
    instruction to the retire pass, recomputed every time the tip moves.
    `readFrontierOf` is what retirement has actually removed, which only ever
    rises. Reading the first where the second belongs makes a rewind re-admit
    members that are gone, which holes a listing retirement had made correct. -/
def readFrontierOf (p : Policy) (c : Class) (t : Tip) : Frontier :=
  frontierOf p c t.high

/-- **A rewind does not lower the read frontier.** Retirement is irreversible,
    so the frontier the reader measures against cannot follow the tip down. -/
theorem a_rewind_does_not_lower_the_read_frontier (p : Policy) (c : Class) (t : Tip) :
    frontierOf p c t.now ≤ readFrontierOf p c t := by
  unfold readFrontierOf frontierOf
  cases p.window c with
  | none => simp
  | some w => exact Nat.sub_le_sub_right t.rewound w

/-- What a rewind target gets from the archive. Below the read frontier the
    members it would execute from are gone on purpose, so the level cannot read
    them — and `unreadable` is not `absent`. -/
def rewindAnswer (f : Frontier) (target : Boundary) : Answer :=
  if target < f then Answer.unreadable else Answer.value

/-- **A rewind below the read frontier faults; it does not reject.** The node
    cannot serve the range, and the reason is its own retention rather than
    anything wrong with the target it was given. A rewind that proceeds anyway
    executes from state no level could show. -/
theorem a_rewind_below_the_read_frontier_faults (f : Frontier) (target : Boundary)
    (h : target < f) :
    outcome (rewindAnswer f target) = Outcome.faulted := by
  simp [rewindAnswer, h, outcome]

/-- A node's two retentions. `serves` need not relate to `readFrom` at all:
    that independence is the archive's defining property, not an oversight. -/
structure Retention where
  readFrom : Frontier
  serves : Span → Bool

/-- A span joins the read listing only if it reaches above the read frontier.
    What the node serves does not enter here. Reaches above, not starts above:
    the frontier is a boundary a span may straddle, and `Availability.admit`
    draws the line in the same place retirement does. -/
def mayAdmit (r : Retention) (s : Span) : Bool := decide (r.readFrom < s.stop)

/-- A node may fetch what it serves for the population, or what its own reads
    reach. Both doors are open, and they are different doors. -/
def mayFetch (r : Retention) (s : Span) : Bool := r.serves s || mayAdmit r s

/-- **Holding is not reading.** A span the node serves below its read frontier
    is legitimate to fetch and still refused by the read listing. This is the
    state the code has to carry: a fetch that must complete and a listing that
    must not change. Collapsing the two either starves the archive or holes the
    reader. -/
theorem holding_is_not_reading (r : Retention) (s : Span)
    (hserve : r.serves s = true) (hbelow : s.stop ≤ r.readFrom) :
    mayFetch r s = true ∧ mayAdmit r s = false := by
  refine ⟨?_, ?_⟩
  · simp [mayFetch, hserve]
  · simp [mayAdmit, Nat.not_lt.mpr hbelow]

/-- **A served span is still absent from the listing.** Stated against
    `Availability.admit` so the two files cannot drift: whatever the node holds,
    the listing is what the frontier says it is. -/
theorem a_served_span_is_not_in_the_read_listing
    (r : Retention) (l : Listing) (s : Span) (hbelow : s.stop ≤ r.readFrom) :
    admit r.readFrom l s = l :=
  a_member_below_the_frontier_is_refused r.readFrom l s hbelow

/-- **What a supplier holds does not widen what a consumer reads.** An archive
    publisher is expected to name ranges a bounded consumer has retired; that is
    the archive working, not a reason to read from them. A consumer whose read
    frontier follows the catalogue has adopted the publisher's retention. -/
theorem an_offer_does_not_widen_read_retention
    (p : Policy) (c : Class) (tip w : Boundary) (s : Span) (serves : Span → Bool)
    (hclass : p.window c = some w) (hbelow : s.stop ≤ tip - w) :
    mayAdmit ⟨frontierOf p c tip, serves⟩ s = false := by
  have hfrontier : frontierOf p c tip = tip - w :=
    a_bounded_class_keeps_only_its_window p c tip w hclass
  have hle : s.stop ≤ frontierOf p c tip := by rw [hfrontier]; exact hbelow
  simp [mayAdmit, Nat.not_lt.mpr hle]

end Archival
