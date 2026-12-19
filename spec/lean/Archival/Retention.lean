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

  Naming them is also how this stays small. The tip is a single `Boundary`
  parameter to `frontierOf` and nothing else: this file does not model a chain, a
  stage loop or a datadir, and should not grow to — a spec that followed its
  inputs to their owners would end up specifying the system.

  One read obligation is not a range at all. A node resuming execution from
  published values resumes **inside** the block its values frontier lands in and
  replays that block's prefix from history, so it owes the one step below the
  frontier whatever its window is. That step is a coordinate, not a width, and
  it is the population's to hold: a supplier whose own retention left it no
  history advertises values and owes nothing, and the node asks whoever serves
  the step. A node missing it has an unmet need, not a bad set — which is why
  nothing here judges a file list startable.

  What is deliberately not here: how a class is chosen, when a node moves
  between classes, and which spans a node is asked to serve. This states what
  the two retentions oblige once they are known.

  Also not here: what a rewind does about a target below the frontier. Whether
  it can be read from is this file's question and is answered above; refusing it
  is execution's, and execution has no formal spec yet. `spec/METADATA.md`
  carries that as a requirement.

  And not here: the tip's own history. An earlier draft had the reader measure
  against the policy applied to the tip's high-water mark, which needs execution
  to keep one more number. It is also wrong — see
  `a_wider_window_lowers_the_answer`.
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

/-- The frontier a reader measures against, recorded rather than recomputed.
    `frontierOf` is the policy's instruction to the retire pass and is recomputed
    every time the tip moves; this is the highest it has ever asked for, which is
    where the members actually start. Retirement is irreversible, so only this
    one may be read from.

    A bounded answer raises the record and never lowers it. An unbounded answer
    clears it, because a node that keeps everything has no frontier at all. -/
def applyFrontier (recorded answer : Frontier) : Frontier :=
  if answer = 0 then 0 else max recorded answer

/-- **The record does not follow the answer down.** The answer falls for two
    different reasons and neither returns a member retirement removed, so a
    reader that followed it would read a range the node cannot answer from. -/
theorem the_record_does_not_follow_the_answer_down (recorded answer : Frontier)
    (hbounded : answer ≠ 0) (hlower : answer ≤ recorded) :
    applyFrontier recorded answer = recorded := by
  simp [applyFrontier, hbounded, hlower]

/-- **A rewind lowers the answer.** The first of the two reasons: the policy is
    stated against the tip, and a rewind moves the tip down. -/
theorem a_rewind_lowers_the_answer (p : Policy) (c : Class) (now high : Boundary)
    (hrewound : now ≤ high) :
    frontierOf p c now ≤ frontierOf p c high := by
  unfold frontierOf
  cases p.window c with
  | none => simp
  | some w => exact Nat.sub_le_sub_right hrewound w

/-- **A wider window lowers the answer too.** The second reason, and the one
    that rules out measuring against the policy applied to the highest tip
    instead: widening is permitted and does not bring retired members back, so
    the wider window's answer names a range the node has nothing for. Only the
    record knows where the members start. -/
theorem a_wider_window_lowers_the_answer (p q : Policy) (c : Class) (tip w v : Boundary)
    (hp : p.window c = some w) (hq : q.window c = some v) (hwider : w ≤ v) :
    frontierOf q c tip ≤ frontierOf p c tip := by
  simp only [frontierOf, hp, hq]
  exact Nat.sub_le_sub_left hwider tip

/-- **An unbounded answer clears the record.** A node that keeps everything has
    no frontier, so holding it at the old boundary would refuse a range it is now
    obliged to answer from — and the range retirement already took then reads as
    the hole it genuinely is for such a node. -/
theorem an_unbounded_answer_clears_the_record (recorded : Frontier) :
    applyFrontier recorded 0 = 0 := by
  simp [applyFrontier]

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

/-- The offer, narrowed to what this node will fetch. A consumer records the
    whole offer — that is how it knows who serves what — and fetches a part of
    it. -/
def fetchable (r : Retention) (l : Listing) : Listing := l.filter (mayFetch r)

/-- **A consumer that serves nothing fetches nothing below its frontier.** The
    disk and the bandwidth are the cost of the other reading: a span neither
    door opens for is one the node pays to hold and can never answer from. -/
theorem a_consumer_fetches_nothing_below_its_frontier (f : Frontier) (s : Span)
    (hbelow : s.stop ≤ f) :
    mayFetch ⟨f, fun _ => false⟩ s = false := by
  simp [mayFetch, mayAdmit, Nat.not_lt.mpr hbelow]

/-- **Narrowing the fetch keeps every readable member.** The bar on the fetch
    may not become a hole in the read listing: whatever the frontier admits is
    fetched, so filtering the offer and then reading it gives the same listing
    as reading the offer whole. This is what makes the saving safe rather than
    merely cheap. -/
theorem narrowing_the_fetch_keeps_every_readable_member (r : Retention) (l : Listing) :
    readable r.readFrom (fetchable r l) = readable r.readFrom l := by
  simp only [readable, fetchable, mayFetch, mayAdmit, List.filter_filter]
  congr 1
  funext s
  cases h : decide (r.readFrom < s.stop) <;> simp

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

/-- A member as a supplier spelled it. One file reaches a consumer under more
    than one name — a catalogue carries a bare basename for some entries and a
    layout-relative path for others — and `canon` is what the name denotes. The
    two fields are all the model needs: which span the name names, and whether
    the spelling carried its directory. -/
structure Spelling where
  span : Span
  prefixed : Bool

/-- A decision answers from the member, not the spelling. `fetchable` filters by
    `mayFetch` on a span, so this is the hypothesis its safety proof already
    assumes; naming it is what lets a reader check a filter against it. -/
def decidesByMember (keeps : Spelling → Bool) : Prop :=
  ∀ a b : Spelling, a.span = b.span → keeps a = keeps b

/-- **A decision that reads the spelling is not a decision about the member.**
    A filter free to answer two ways about one span is outside `fetchable`'s
    form, so none of its guarantees carry — including the one that says the
    saving cannot become a hole. -/
theorem a_decision_that_reads_the_spelling_is_not_about_the_member
    (keeps : Spelling → Bool) (s : Span)
    (hsplit : keeps ⟨s, true⟩ ≠ keeps ⟨s, false⟩) :
    ¬ decidesByMember keeps :=
  fun h => hsplit (h ⟨s, true⟩ ⟨s, false⟩ rfl)

/-- **Refusing one member of a run holes it.** This is what a spelling-borne
    refusal costs. The whole run covers to its end and is not holed; drop the
    middle member and the neighbours remain, so coverage stops at the first of
    them and reports a hole. A filter that refused the whole run would have cost
    nothing — the frontier would simply sit above it. -/
theorem refusing_one_member_of_a_run_holes_it (s t u : Span)
    (hmeet : t.start = s.stop) (hnext : u.start = t.stop) (hgap : u.start ≠ s.stop) :
    coverage [s, t, u] = (u.stop, false) ∧ coverage [s, u] = (s.stop, true) := by
  constructor
  · simp [coverage, reaches, hmeet, hnext]
  · simp [coverage, reaches, hgap]

/-- The step the block straddling a values frontier begins in. A frontier is a
    boundary and a block is far shorter than the span between two, so the block
    always begins in the step below. -/
def resumeStep (f : Frontier) : Boundary := f - 1

/-- **Asking at the frontier refuses every listing.** The off-by-one that looks
    like the rule: a member named `start-stop` covers to `stop - 1`, and no
    member reaches above the frontier, so nothing covers the frontier itself. A
    reader written one step high does not mis-handle an edge, it fails closed on
    every listing in existence. -/
theorem asking_at_the_frontier_refuses_every_listing (f : Frontier) (l : Listing)
    (hbounded : ∀ s ∈ l, s.stop ≤ f) :
    l.any (fun s => covers s f) = false := by
  simp only [List.any_eq_false, covers, Bool.and_eq_true, decide_eq_true_eq, not_and]
  intro s hs _
  exact Nat.not_lt.mpr (hbounded s hs)

/-- **The obligation is a step, not a window.** One step of the right history
    answers it and a window four times as wide stopping one step short does not,
    so a retention phrased as a width cannot express it whatever width is
    chosen. -/
theorem the_obligation_is_a_step_not_a_window :
    ∃ (f : Frontier) (near wide : Span),
      covers near (resumeStep f) = true ∧ covers wide (resumeStep f) = false ∧
        wide.stop - wide.start > near.stop - near.start :=
  ⟨7, ⟨6, 7⟩, ⟨2, 6⟩, by decide, by decide, by decide⟩

/-- **A moved frontier owes a different step.** The obligation dates itself: once
    the values reach further the old step is owed by nobody, so when it may be
    released is readable from the frontier and needs no execution state. -/
theorem a_moved_frontier_owes_a_different_step :
    ∃ (f f' : Frontier) (s : Span),
      f < f' ∧ covers s (resumeStep f) = true ∧ covers s (resumeStep f') = false :=
  ⟨7, 8, ⟨6, 7⟩, by decide, by decide, by decide⟩

/-- **An unreadable resume step is a fetch, not a verdict on a set.** The member
    carrying it reaches above the read frontier of any node that must read it, so
    `mayAdmit` already opens the door. What a node lacks it may ask for, and no
    property of the list it was offered decides that — which is what a predicate
    judging a list unstartable got wrong. -/
theorem the_resume_step_is_always_fetchable (r : Retention) (f : Frontier) (s : Span)
    (hcovers : covers s (resumeStep f) = true) (hreads : r.readFrom ≤ resumeStep f) :
    mayFetch r s = true := by
  simp only [covers, Bool.and_eq_true, decide_eq_true_eq] at hcovers
  exact by simp [mayFetch, mayAdmit, Nat.lt_of_le_of_lt hreads hcovers.2]

end Archival
