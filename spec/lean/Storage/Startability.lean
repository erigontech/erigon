/-
  Startability: whether a set of files can be executed from at all.

  `Coordinates` states where published files hand over to the writable store.
  This file states the one thing that handover needs from the set itself: a
  store whose values end part-way through a block can only be executed from if
  it can also read that block's prefix.

  Values are named per step and a block is far shorter than a step, so a values
  frontier almost never falls on a block boundary. Execution resumes inside the
  block the frontier lands in and replays that block's leading transactions from
  **state history** — accounts, storage and code, which is what
  `StateHistoryDomains` enumerates in the implementation. The block begins in
  the step immediately below the frontier, so one step of history is the whole
  requirement, and it is a property of the file names alone: no head, no
  bodies, no local state, no execution progress.

  That makes startability a **completeness property of a file set**, in the
  same category as a block segment missing one member of its triple — not a
  retention policy and not a start-up special case. The same predicate reads
  three different sets, because all three are file lists:

  * the manifest a supplier **advertises** — advertising values at a frontier
    whose step history is withheld advertises a set nobody can start from;
  * the subset a consumer **selects** out of it — a narrowing is free to be
    cheap and is not free to be unstartable;
  * the set a node **holds** — if it is not startable, that is a repair to
    name, not a start to attempt.

  The predicate also dates itself, which is what answers how long the step is
  kept. The history of the resume step is constitutive while that frontier
  stands and stops being so the moment the frontier moves, so the release
  condition is readable from the file set and needs no execution state. A node
  holding it past that point is holding a reclaimable file, not a second
  retention policy.

  What is deliberately not here: which types instantiate `values` and
  `history`, how a set is repaired once found unstartable, and who supplies the
  missing step. The first is a naming question, the second belongs to the
  processing loop, and the third to `Archival`.
-/
import Storage.Coordinates

namespace Storage

/-- The only distinction the rule turns on. `values` carry the state as at a
    step's end and so fix the frontier; `history` carries the changes made
    within a step and so answers a replay. Everything else in a manifest —
    accessors, blocks, consensus data — is `other`. -/
inductive Kind where
  | values
  | history
  | other
  deriving DecidableEq

/-- One entry as its name denotes it: the kind of file, and the step range the
    name carries. `stop` is exclusive, matching `Coverage`. -/
structure Entry where
  kind : Kind
  start : Nat
  stop : Nat

/-- A file list. A supplier's advertisement, a consumer's selection from it and
    a node's own holdings are all this shape, which is why one predicate reads
    all three. -/
abbrev Manifest := List Entry

def isValues (e : Entry) : Bool :=
  match e.kind with | Kind.values => true | _ => false

def isHistory (e : Entry) : Bool :=
  match e.kind with | Kind.history => true | _ => false

/-- The frontier a file list describes: the highest step its values reach. -/
def frontier (m : Manifest) : Nat :=
  m.foldl (fun f e => if isValues e then max f e.stop else f) 0

/-- The step the resumed block begins in. A frontier is a step boundary and a
    block is shorter than a step, so the block straddling the frontier starts in
    the step below it. -/
def resumeStep (f : Nat) : Nat := f - 1

/-- Whether the list carries history covering a step. Covering, not naming: a
    step is covered by the entry whose range contains it. -/
def historyCovers (m : Manifest) (s : Nat) : Bool :=
  m.any fun e => isHistory e && decide (e.start ≤ s) && decide (s < e.stop)

/-- **The rule.** A file list can be executed from when the history of the step
    its values end in is readable. A list with no values describes no frontier
    and so nothing to resume into. -/
def startable (m : Manifest) : Bool :=
  decide (frontier m = 0) || historyCovers m (resumeStep (frontier m))

/-- A consumer's narrowing of a list. -/
def selected (keeps : Entry → Bool) (m : Manifest) : Manifest :=
  m.filter keeps

/-- **A list with no values is startable.** There is no frontier to resume
    into, so nothing is owed. This is the genesis case, and it is why the rule
    cannot be stated as "history is present". -/
theorem a_list_with_no_values_is_startable (m : Manifest) (h : frontier m = 0) :
    startable m = true := by
  simp [startable, h]

/-- **Asking for history at the frontier refuses every set.** The off-by-one
    that looks like the rule: a file named `from-to` covers up to `to - 1`, so
    nothing covers the frontier step itself once history is bounded by the
    frontier — which it always is, since no file reaches above it. A check
    written one step high does not merely mis-handle an edge, it fails closed on
    every set in existence. -/
theorem asking_for_history_at_the_frontier_refuses_every_set (m : Manifest)
    (hbounded : ∀ e ∈ m, isHistory e = true → e.stop ≤ frontier m) :
    historyCovers m (frontier m) = false := by
  simp only [historyCovers, List.any_eq_false, Bool.and_eq_true, decide_eq_true_eq,
    not_and]
  intro e he hhist hlt
  exact absurd (hbounded e he hhist.1) (Nat.not_le.mpr hlt)

/-- The smallest startable set at a frontier: the values, and the history of the
    one step the resumed block begins in. -/
def minimalStartable : Manifest :=
  [⟨Kind.values, 6, 7⟩, ⟨Kind.history, 6, 7⟩]

/-- The same values with a far deeper history window that stops one step short
    of the frontier. -/
def deepWindowStoppingShort : Manifest :=
  [⟨Kind.values, 6, 7⟩, ⟨Kind.history, 2, 6⟩]

/-- The same values after the frontier has moved on, carrying only the new
    resume step's history. -/
def frontierMovedOn : Manifest :=
  [⟨Kind.values, 7, 8⟩, ⟨Kind.history, 7, 8⟩]

/-- **Startability is not a quantity of history.** One step of the right history
    starts; four steps of the wrong history do not. So a rule phrased as a
    window — how far back history is kept — cannot express it, whatever width is
    chosen. -/
theorem startability_is_not_a_quantity_of_history :
    startable minimalStartable = true ∧ startable deepWindowStoppingShort = false := by
  decide

/-- **A selection can unstartable a startable list.** The narrowing is the
    defect's whole mechanism: the supplier advertised a startable set and the
    consumer kept the half that cannot be started from. A filter free to decide
    the history axis for itself is free to produce this. -/
theorem a_selection_can_unstartable_a_startable_list :
    startable minimalStartable = true ∧
      startable (selected (fun e => !isHistory e) minimalStartable) = false := by
  decide

/-- **The resume step's history is required only while its frontier stands.**
    Once the values reach further, the old resume step is covered by nothing and
    the set is startable regardless — so the step fetched to start is
    reclaimable from the moment the frontier moves, and when to release it is
    readable from the file set rather than from execution. -/
theorem the_resume_step_is_required_only_while_its_frontier_stands :
    startable frontierMovedOn = true ∧ historyCovers frontierMovedOn 6 = false := by
  decide

end Storage
