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

  So the three rules below. The frontier comes from the policy and the tip,
  never from the disk — files present below it do not move it and files missing
  above it do not either, and a frontier inferred from what happens to be on
  disk cannot tell a remnant from a hole. An offer does not widen read
  retention: the catalogue names what the *population* has. And holding is not
  reading — a span the node serves is legitimate to fetch and still refused by
  the read listing, which is the case the code has to carry rather than
  collapse.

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

/-- A node's two retentions. `serves` need not relate to `readFrom` at all:
    that independence is the archive's defining property, not an oversight. -/
structure Retention where
  readFrom : Frontier
  serves : Span → Bool

/-- A node may fetch what it serves for the population, or what its own reads
    reach. Both doors are open, and they are different doors. -/
def mayFetch (r : Retention) (s : Span) : Bool :=
  r.serves s || decide (r.readFrom ≤ s.start)

/-- A span joins the read listing only at or above the read frontier. What the
    node serves does not enter here. -/
def mayAdmit (r : Retention) (s : Span) : Bool := decide (r.readFrom ≤ s.start)

/-- **Holding is not reading.** A span the node serves below its read frontier
    is legitimate to fetch and still refused by the read listing. This is the
    state the code has to carry: a fetch that must complete and a listing that
    must not change. Collapsing the two either starves the archive or holes the
    reader. -/
theorem holding_is_not_reading (r : Retention) (s : Span)
    (hserve : r.serves s = true) (hbelow : s.start < r.readFrom) :
    mayFetch r s = true ∧ mayAdmit r s = false := by
  refine ⟨?_, ?_⟩
  · simp [mayFetch, hserve]
  · simp [mayAdmit, Nat.not_le.mpr hbelow]

/-- **A served span is still absent from the listing.** Stated against
    `Availability.admit` so the two files cannot drift: whatever the node holds,
    the listing is what the frontier says it is. -/
theorem a_served_span_is_not_in_the_read_listing
    (r : Retention) (l : Listing) (s : Span) (hbelow : s.start < r.readFrom) :
    admit r.readFrom l s = l :=
  a_member_below_the_frontier_is_refused r.readFrom l s hbelow

/-- **What a supplier holds does not widen what a consumer reads.** An archive
    publisher is expected to name ranges a bounded consumer has retired; that is
    the archive working, not a reason to read from them. A consumer whose read
    frontier follows the catalogue has adopted the publisher's retention. -/
theorem an_offer_does_not_widen_read_retention
    (p : Policy) (c : Class) (tip w : Boundary) (s : Span) (serves : Span → Bool)
    (hclass : p.window c = some w)
    (hbelow : s.stop ≤ tip - w) (hspan : s.start < s.stop) :
    mayAdmit ⟨frontierOf p c tip, serves⟩ s = false := by
  have hfrontier : frontierOf p c tip = tip - w :=
    a_bounded_class_keeps_only_its_window p c tip w hclass
  have hlt : s.start < frontierOf p c tip := by
    rw [hfrontier]; exact Nat.lt_of_lt_of_le hspan hbelow
  simp [mayAdmit, Nat.not_le.mpr hlt]

end Archival
