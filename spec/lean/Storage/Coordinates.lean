/-
  Coordinates: the storage model, and where the writable store hands over to
  published files.

  The archival modules talk about spans and boundaries without saying what a
  boundary is. In the implementation it is a txNum, while files are named and
  sized in **steps** of `stepSize` txNums — so two spellings of the same
  arithmetic run through the code, and the conversions between them are where
  this session's defects lived. Nothing wrote the conversions down, so each site
  re-derived them and two sites derived them differently.

  This file sits below the archive, not inside it. It states the coordinate
  arithmetic and the handover rule storage owes the archive; `Availability`,
  `Retention` and `Reclamation` express their spans in these terms.

  **The hierarchy.** A node holds the same sequence at four depths, and which
  one a coordinate lands in is already named by the setHead mode taxonomy
  (`integration regime-depths` computes the thresholds, regime N ↔ mode N):

  * **mode A** — at or above the retained-changeset floor. Nothing is unwound.
  * **mode B** — below that floor but above the files frontier: the writable
    store alone answers there, so an unwind touches no file.
  * **mode C** — inside a per-step file (one step wide). The straddler regens in
    place and takes a mid-step name.
  * **mode D** — inside a merged, multi-step file. Needs the split emit: an
    aligned wide file plus a stub for the head step's remainder.

  So the modes are not four code paths that happen to exist; they are the four
  regions the thresholds cut, and A/B move no coverage while C/D move it to a
  coordinate that is not step-aligned.

  **The handover.** A coverage end `e` divides the sequence: published files
  answer `[0, e)`, the writable store answers `[e, ∞)`. The division is total and
  disjoint per txNum, which is what makes it an interface rather than a
  convention.

  **Why it needs stating.** The division is per txNum, but files are named per
  step, and a step is the unit almost every decision in the code reaches for.
  When `e` falls inside a step — every mode C or D unwind — that step holds
  txNums on both sides of the handover at once, so no step-granular decision can
  implement the boundary. Five concrete ways that bit:

  * A coverage end is **exclusive**. A file named `from-to` answers up to
    `to-1`; a stamp claiming `to` claims a txNum the file does not hold.
  * **"Not fully covered" and "not in files" are different steps.** For mid-step
    `e`, `lastFullyCovered e = e/ss - 1` and `firstStepNotInFiles e = e/ss`. The
    step between is covered in part. Treating them as one step drops it;
    treating them as unrelated double-counts it.
  * **A step's last txNum is not its first.** An ordering stamp must bound what
    a source can answer. For the straddled step the step's first txNum sits at
    or below what the file already answers, so a writable-store row stamped with
    it ranks *behind* the file entry it supersedes and the read returns a stale
    value. The step's last txNum ranks it ahead.
  * **Coverage does not only rise.** Mode C and D lower `e` to a non-aligned
    coordinate, returning a filed step to straddled. Anything assuming a
    monotone frontier assumes those modes away.
  * **A frontier is where coverage ends, not where a file begins.** The tail
    retire writes for a straddled step must start at the frontier. Locating it by
    asking which file *starts* inside the step misses the wide span a mode D split
    emit produces, and the tail then re-declares a range that span already holds.

  What is deliberately not here: which spans a node holds, when files are built
  or merged, and what a read returns once a source is chosen. Those belong to
  `Retention`, `Reclamation` and `Availability`.
-/

namespace Storage

/-- The dense counter over the canonical chain's transactions. It is a running
    count, so it closes every hole an orphaned body leaves. -/
abbrev TxNum := Nat

/-- The identifier a transaction is handed when its body is written, before the
    chain has said whether that body is canonical. It only ever rises and is
    never reused.

    It is not a position in the canonical count and must not be used as one. The
    canonical coordinate for the same transaction is its `TxNum`, which is a
    different number: the two differ by every span the chain has stopped
    counting. -/
abbrev UnsafeTxNum := Nat

abbrev Step := Nat

/-- Coverage is an **exclusive** upper bound: end `e` covers `[0, e)`. -/
abbrev Coverage := Nat

def stepOf (ss : Nat) (t : TxNum) : Step := t / ss

def firstTxNum (ss : Nat) (s : Step) : TxNum := s * ss

def lastTxNum (ss : Nat) (s : Step) : TxNum := (s + 1) * ss - 1

/-- Whether a coverage end falls on a step boundary. -/
def aligned (ss : Nat) (e : Coverage) : Bool := e % ss == 0

/-- The highest step whose whole range is covered, or none. -/
def lastFullyCovered (ss : Nat) (e : Coverage) : Option Step :=
  if e < ss then none else some (e / ss - 1)

/-- The lowest step the files do not wholly cover. For a mid-step end this is
    the straddled step, which the files cover in part. -/
def firstStepNotInFiles (ss : Nat) (e : Coverage) : Step := e / ss

/-- The last txNum a source with coverage end `e` answers for. -/
def lastCovered (e : Coverage) : TxNum := e - 1

/-- The handover: files answer below the coverage end. -/
def answeredByFiles (e : Coverage) (t : TxNum) : Bool := t < e

/-- The handover: the writable store answers at and above it. -/
def answeredByWritable (e : Coverage) (t : TxNum) : Bool := e ≤ t

/-- How much of one step a coverage end accounts for. -/
inductive StepCoverage where
  | unfiled
  | straddled
  | filed
  deriving DecidableEq, Repr

def coverageOf (ss : Nat) (s : Step) (e : Coverage) : StepCoverage :=
  if e ≤ firstTxNum ss s then StepCoverage.unfiled
  else if lastTxNum ss s < e then StepCoverage.filed
  else StepCoverage.straddled

/-- The setHead modes, in depth order. -/
inductive Mode where
  | a
  | b
  | c
  | d
  deriving DecidableEq, Repr

/-- The thresholds that cut the four regions. The nesting is a field rather
    than a note: merged multi-step files sit below the per-step ones, and a
    hierarchy that says otherwise cuts the regions in the wrong order. -/
structure Hierarchy where
  stepSize : Nat
  changesetFloor : TxNum
  filesEnd : Coverage
  mergedEnd : Coverage
  nested : mergedEnd ≤ filesEnd

/-- Which region a target lands in. -/
def modeFor (h : Hierarchy) (target : TxNum) : Mode :=
  if h.changesetFloor ≤ target then Mode.a
  else if h.filesEnd ≤ target then Mode.b
  else if h.mergedEnd ≤ target then Mode.c
  else Mode.d

/-- Coverage after an unwind to `target`: A and B touch no file, C and D cut the
    files back to just above the target. -/
def coverageAfterUnwind (h : Hierarchy) (target : TxNum) : Coverage :=
  match modeFor h target with
  | Mode.a | Mode.b => h.filesEnd
  | Mode.c | Mode.d => target + 1

end Storage

namespace Storage

/-- The step window. `e / ss * ss` is the first txNum of `e`'s step, so `e` sits
    at or above it and strictly below the next step's first txNum. Proved once:
    `omega` drops any hypothesis holding a product of two unknowns, so the
    product is generalised to a variable before it is called. -/
theorem step_window (ss e : Nat) (hss : 0 < ss) :
    e / ss * ss ≤ e ∧ e < e / ss * ss + ss := by
  refine ⟨Nat.div_mul_le_self e ss, ?_⟩
  have hdm : ss * (e / ss) + e % ss = e := Nat.div_add_mod e ss
  have hmod : e % ss < ss := Nat.mod_lt _ hss
  rw [Nat.mul_comm (e / ss) ss]
  generalize ss * (e / ss) = A at hdm ⊢
  omega

/-- A coverage end that is not step-aligned sits strictly inside its step. -/
theorem a_mid_step_end_is_strictly_inside_its_step (ss e : Nat) (_hss : 0 < ss)
    (hmid : e % ss ≠ 0) : e / ss * ss < e := by
  have hdm : ss * (e / ss) + e % ss = e := Nat.div_add_mod e ss
  rw [Nat.mul_comm (e / ss) ss]
  generalize ss * (e / ss) = A at hdm ⊢
  omega

/-- The two spellings of a step's upper edge agree. -/
theorem lastTxNum_is_before_next_first (ss : Nat) (s : Step) :
    lastTxNum ss s = firstTxNum ss (s + 1) - 1 := rfl

/-- Each txNum is answered by exactly one side of the handover. -/
theorem the_handover_is_total_and_disjoint (e : Coverage) (t : TxNum) :
    answeredByFiles e t = ! answeredByWritable e t := by
  simp only [answeredByFiles, answeredByWritable]
  rcases Nat.lt_or_ge t e with h | h
  · simp [h, Nat.not_le.mpr h]
  · simp [h, Nat.not_lt.mpr h]

/-- A txNum lies within the step that contains it. -/
theorem step_contains_its_txNums (ss : Nat) (t : TxNum) (hss : 0 < ss) :
    firstTxNum ss (stepOf ss t) ≤ t ∧ t ≤ lastTxNum ss (stepOf ss t) := by
  obtain ⟨hlo, hhi⟩ := step_window ss t hss
  simp only [firstTxNum, lastTxNum, stepOf, Nat.add_mul, Nat.one_mul]
  exact ⟨hlo, Nat.le_sub_one_of_lt hhi⟩

/-- A mid-step coverage end leaves its step straddled: the step holds txNums the
    files answer for and txNums only the writable store answers for. -/
theorem a_mid_step_end_straddles_its_step (ss : Nat) (e : Coverage)
    (hss : 0 < ss) (hmid : e % ss ≠ 0) :
    coverageOf ss (firstStepNotInFiles ss e) e = StepCoverage.straddled := by
  obtain ⟨_, hhi⟩ := step_window ss e hss
  have hlo := a_mid_step_end_is_strictly_inside_its_step ss e hss hmid
  have h1 : ¬ (e ≤ firstTxNum ss (firstStepNotInFiles ss e)) :=
    Nat.not_le.mpr hlo
  have h2 : ¬ (lastTxNum ss (firstStepNotInFiles ss e) < e) := by
    have hle : e ≤ e / ss * ss + ss - 1 := Nat.le_sub_one_of_lt hhi
    simp only [lastTxNum, firstStepNotInFiles, Nat.add_mul, Nat.one_mul]
    exact Nat.not_lt.mpr hle
  simp [coverageOf, h1, h2]

/-- The straddled step sits one above the last fully covered one: the two
    helpers name adjacent steps, not the same step. -/
theorem straddler_sits_above_the_last_fully_covered_step (ss : Nat) (e : Coverage)
    (hbig : ss ≤ e) :
    lastFullyCovered ss e = some (firstStepNotInFiles ss e - 1) := by
  simp [lastFullyCovered, firstStepNotInFiles, Nat.not_lt.mpr hbig]

/-- The ordering rule. For the straddled step the step's first txNum is at or
    below what the file already answers for, while the step's last txNum is
    above it — so only the step's last txNum ranks a writable-store row ahead of
    the file entry it supersedes. -/
theorem a_writable_row_outranks_the_file_only_when_stamped_with_the_steps_last_txNum
    (ss : Nat) (e : Coverage) (hss : 0 < ss) (hmid : e % ss ≠ 0) :
    firstTxNum ss (firstStepNotInFiles ss e) ≤ lastCovered e ∧
      lastCovered e < lastTxNum ss (firstStepNotInFiles ss e) := by
  obtain ⟨_, hhi⟩ := step_window ss e hss
  have hlo := a_mid_step_end_is_strictly_inside_its_step ss e hss hmid
  have hone : 1 ≤ e := Nat.lt_of_le_of_lt (Nat.zero_le (e / ss * ss)) hlo
  simp only [firstTxNum, lastTxNum, lastCovered, firstStepNotInFiles, Nat.add_mul, Nat.one_mul]
  exact ⟨Nat.le_sub_one_of_lt hlo, Nat.sub_lt_sub_right hone hhi⟩

/-- Modes A and B move no coverage. -/
theorem modes_a_and_b_leave_coverage_alone (h : Hierarchy) (target : TxNum)
    (hab : modeFor h target = Mode.a ∨ modeFor h target = Mode.b) :
    coverageAfterUnwind h target = h.filesEnd := by
  rcases hab with hm | hm <;> simp [coverageAfterUnwind, hm]

/-- Modes C and D cut coverage back into a step: the target's step goes from
    filed to straddled. A monotone-frontier assumption assumes these two modes
    away.

    Strictness is a hypothesis, not a consequence: the thresholds alone allow a
    target at `filesEnd - 1`, where the cut removes nothing. A target that lands
    strictly inside a file satisfies it. -/
theorem modes_c_and_d_cut_coverage_into_a_step
    (h : Hierarchy) (target : TxNum) (hss : 0 < h.stepSize)
    (hcd : modeFor h target = Mode.c ∨ modeFor h target = Mode.d)
    (hmid : (target + 1) % h.stepSize ≠ 0)
    (hstrict : target + 1 < h.filesEnd) :
    coverageAfterUnwind h target < h.filesEnd ∧
      coverageOf h.stepSize (firstStepNotInFiles h.stepSize (target + 1))
        (coverageAfterUnwind h target) = StepCoverage.straddled := by
  have hcov : coverageAfterUnwind h target = target + 1 := by
    rcases hcd with hm | hm <;> simp [coverageAfterUnwind, hm]
  rw [hcov]
  exact ⟨hstrict, a_mid_step_end_straddles_its_step h.stepSize (target + 1) hss hmid⟩

/-- A published file's span, `[startTxNum, endTxNum)`. The bound is a field, not
    a convention: an empty or inverted span is not a file, and every rule below
    would otherwise have to restate the bound as a hypothesis. -/
structure Span where
  startTxNum : Nat
  endTxNum : Nat
  wf : startTxNum < endTxNum

/-- Two spans share at least one txNum. -/
def spansOverlap (a b : Span) : Bool :=
  decide (a.startTxNum < b.endTxNum) && decide (b.startTxNum < a.endTxNum)

/-- Whether a span's coverage end falls strictly inside step `s`. This is the
    test that locates a straddled step's frontier. -/
def endsInsideStep (ss : Nat) (s : Step) (f : Span) : Bool :=
  decide (firstTxNum ss s < f.endTxNum) && decide (f.endTxNum < firstTxNum ss (s + 1))

/-- The file retire writes for the remainder of step `s`, anchored at
    `fromTxNum` and running to the step's end. The anchor has to sit below the
    step's end for the result to be a span at all, so the caller supplies that. -/
def tail (ss : Nat) (s : Step) (fromTxNum : Nat)
    (h : fromTxNum < firstTxNum ss (s + 1)) : Span :=
  { startTxNum := fromTxNum, endTxNum := firstTxNum ss (s + 1), wf := h }

/-- **A frontier is where coverage ends, not where a file begins.** A span whose
    end falls inside a step is that step's frontier however far below the step
    it starts, so the test may not ask where it starts — a regeneration emits one
    wide span ending mid-step, and requiring an aligned start hides it. -/
theorem the_frontier_test_does_not_look_at_where_a_span_begins
    (ss : Nat) (s : Step) (f g : Span) (hend : f.endTxNum = g.endTxNum) :
    endsInsideStep ss s f = endsInsideStep ss s g := by
  simp [endsInsideStep, hend]

/-- **A tail must be anchored at the frontier.** Both bounds are in it: anchored
    at the step's first txNum the tail re-declares a range the span ending inside
    that step already holds, and anchored at that end it does not. Overlap is not
    merely untidy - the tail supersedes the file holding the range, and prune has
    already dropped the writable store's copy. -/
theorem a_tail_must_be_anchored_at_the_frontier_not_the_step_start
    (ss : Nat) (s : Step) (f : Span)
    (hin : endsInsideStep ss s f = true)
    (hstep : firstTxNum ss s < firstTxNum ss (s + 1))
    (hfront : f.endTxNum < firstTxNum ss (s + 1)) :
    spansOverlap (tail ss s (firstTxNum ss s) hstep) f = true ∧
      spansOverlap (tail ss s f.endTxNum hfront) f = false := by
  simp only [endsInsideStep, Bool.and_eq_true, decide_eq_true_eq] at hin
  obtain ⟨hlo, _⟩ := hin
  have hstart : f.startTxNum < firstTxNum ss (s + 1) := Nat.lt_trans f.wf hfront
  refine ⟨?_, ?_⟩
  · simp [tail, spansOverlap, hlo, hstart]
  · simp [tail, spansOverlap]

/-- The end of a span list's contiguous prefix, seeded at `acc`, and whether it
    stopped short. Mirrors `coverageEnd` in `db/state/history.go`: a span must
    begin exactly where the previous one ended, so one test refuses a gap and an
    overlap alike. -/
def coverageEndFrom : List Span → Coverage → Coverage × Bool
  | [], acc => (acc, false)
  | f :: rest, acc =>
      if f.startTxNum = acc then coverageEndFrom rest f.endTxNum else (acc, true)

/-- The contiguous coverage end of a span list, seeded by the first span. A
    bounded node's oldest file need not begin at zero, so the seed is not fixed
    at zero; but neither is the oldest file the floor the node serves from, and
    seeding there is what `publishedRun` refuses. -/
def coverageEnd : List Span → Coverage × Bool
  | [] => (0, false)
  | f :: rest => coverageEndFrom rest f.endTxNum

/-- Span completeness: the list tiles up to `frontier` with no gap and no
    overlap. -/
def tiles (fs : List Span) (frontier : Coverage) : Bool :=
  !(coverageEnd fs).2 && decide ((coverageEnd fs).1 = frontier)

/-- The contiguous prefix itself, seeded at `acc`. `coverageEnd` reports where
    such a walk stops; this is what it kept. -/
def prefixFrom : List Span → Coverage → List Span
  | [], _ => []
  | f :: rest, acc =>
      if f.startTxNum = acc then f :: prefixFrom rest f.endTxNum else []

/-- The spans that reach above a floor. One lying entirely below it serves no
    coordinate the node answers for, so it cannot seed the walk. -/
def atOrAbove (floor : Coverage) (fs : List Span) : List Span :=
  fs.filter (fun f => decide (floor < f.endTxNum))

/-- **The run a generation publishes is seeded at the floor it serves from, not
    at the oldest file it holds.** Only some constituents are prunable, so a
    bounded node holds the unprunable ones below that floor and holds them
    alone, acquiring them in no particular order. Seeding on whichever of those
    arrived lowest publishes that island and hides every span above the hole it
    leaves, which reports a coordinate the node holds as absent. -/
def publishedRun (floor : Coverage) (fs : List Span) : List Span :=
  match atOrAbove floor fs with
  | [] => []
  | f :: rest => f :: prefixFrom rest f.endTxNum

/-- **An island below the floor does not displace the run above it.** The
    oldest-file walk stops at the hole the island leaves and keeps only the
    island; the floor-seeded walk keeps the run that covers what the node
    serves. -/
theorem an_island_below_the_floor_does_not_displace_the_run
    (floor : Coverage) (i f g : Span)
    (hi : i.endTxNum ≤ floor)
    (hhole : i.endTxNum < f.startTxNum)
    (hf : floor < f.endTxNum)
    (hjoin : g.startTxNum = f.endTxNum) :
    publishedRun floor [i, f, g] = [f, g] ∧ (coverageEnd [i, f, g]).2 = true := by
  have hgs : floor < g.startTxNum := by rw [hjoin]; exact hf
  have hg : floor < g.endTxNum := Nat.lt_trans hgs g.wf
  have hinot : ¬ floor < i.endTxNum := Nat.not_lt.mpr hi
  have hatOr : atOrAbove floor [i, f, g] = [f, g] := by
    simp [atOrAbove, hinot, hf, hg]
  refine ⟨?_, ?_⟩
  · simp [publishedRun, hatOr, prefixFrom, hjoin]
  · simp [coverageEnd, coverageEndFrom, (Nat.ne_of_lt hhole).symm]

/-- The tip rule, as `fileset.StalePastTip` states it. -/
def pastTip (tip : TxNum) (f : Span) : Bool := decide (tip < f.endTxNum)

/-- The maximality rule, as `fileset.StaleNonMaximal` states it: `f` is stale
    when some wider `g` contains it, one inequality strict. -/
def properSubsetOf (f g : Span) : Bool :=
  decide (g.startTxNum ≤ f.startTxNum) && decide (f.endTxNum ≤ g.endTxNum) &&
    (decide (g.startTxNum < f.startTxNum) || decide (f.endTxNum < g.endTxNum))

/-- **A partial overlap is neither past tip nor a proper subset.** A staggered
    pair - one span beginning inside the other and ending above it - overlaps,
    yet both cull predicates keep it. So the shape survives culling and is
    refused later by contiguity, which names a gap rather than the overlap that
    caused it. Stating it here keeps the hole in the cull rules a fact of the
    model instead of an assumption in the package that does the culling. -/
theorem a_partial_overlap_is_neither_past_tip_nor_a_proper_subset
    (f g : Span) (tip : TxNum)
    (hf : f.endTxNum ≤ tip) (hg : g.endTxNum ≤ tip)
    (hlo : f.startTxNum < g.startTxNum)
    (hmid : g.startTxNum < f.endTxNum)
    (hhi : f.endTxNum < g.endTxNum) :
    spansOverlap f g = true ∧
      pastTip tip f = false ∧ pastTip tip g = false ∧
      properSubsetOf f g = false ∧ properSubsetOf g f = false := by
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  · simp only [spansOverlap, Bool.and_eq_true, decide_eq_true_eq]
    exact ⟨Nat.lt_trans hlo g.wf, hmid⟩
  · simp [pastTip, Nat.not_lt.mpr hf]
  · simp [pastTip, Nat.not_lt.mpr hg]
  · simp [properSubsetOf, Nat.not_le.mpr hlo]
  · simp [properSubsetOf, Nat.not_le.mpr hhi]

/-- One span sitting inside another, equal ends allowed - the non-strict reading
    of `properSubsetOf`. -/
def containedIn (f g : Span) : Bool :=
  decide (g.startTxNum ≤ f.startTxNum) && decide (f.endTxNum ≤ g.endTxNum)

/-- Two spans a set may hold at once: disjoint, or one nesting the other. -/
def comparable (f g : Span) : Bool :=
  !spansOverlap f g || containedIn f g || containedIn g f

/-- **A staggered pair is refusable only by its producer.** Disjoint spans tile
    and nested ones cull, so those are the shapes a reader can resolve; a pair
    that is neither survives every reader rule
    (`a_partial_overlap_is_neither_past_tip_nor_a_proper_subset`) and is then
    refused by contiguity, naming a gap rather than the overlap behind it. The
    one place the shape can still be named for what it is, is where it is
    published. -/
theorem a_staggered_pair_is_not_comparable
    (f g : Span)
    (hlo : f.startTxNum < g.startTxNum)
    (hmid : g.startTxNum < f.endTxNum)
    (hhi : f.endTxNum < g.endTxNum) :
    comparable f g = false := by
  have hov : spansOverlap f g = true := by
    simp only [spansOverlap, Bool.and_eq_true, decide_eq_true_eq]
    exact ⟨Nat.lt_trans hlo g.wf, hmid⟩
  simp [comparable, hov, containedIn, Nat.not_le.mpr hlo, Nat.not_le.mpr hhi]

/-- **An anchored tail preserves tiling.** Anchored at the frontier the tail
    meets the span that ends there, so the pair tiles; anchored at the step's
    first txNum it does not, and the list is refused where coverage stops rather
    than where the tail was written. -/
theorem an_anchored_tail_preserves_tiling
    (ss : Nat) (s : Step) (f : Span)
    (hin : endsInsideStep ss s f = true)
    (hstep : firstTxNum ss s < firstTxNum ss (s + 1))
    (hfront : f.endTxNum < firstTxNum ss (s + 1)) :
    (coverageEnd [f, tail ss s f.endTxNum hfront]).2 = false ∧
      (coverageEnd [f, tail ss s (firstTxNum ss s) hstep]).2 = true := by
  simp only [endsInsideStep, Bool.and_eq_true, decide_eq_true_eq] at hin
  obtain ⟨hlo, _⟩ := hin
  refine ⟨?_, ?_⟩
  · simp [coverageEnd, coverageEndFrom, tail]
  · simp [coverageEnd, coverageEndFrom, tail, Nat.ne_of_lt hlo]

/-- `g` covers `f`: the same range, or a wider one. -/
def covers (g f : Span) : Bool :=
  decide (g.startTxNum ≤ f.startTxNum) && decide (f.endTxNum ≤ g.endTxNum)

/-- The overlap period, as `fileset.LagsBehind` states it: the node's own spans
    tile to its own frontier, and every one of them sits inside a span the
    catalogue offers. -/
def lagsBehind (held offered : List Span) (heldFrontier : Coverage) : Bool :=
  tiles held heldFrontier && held.all (fun f => offered.any (fun g => covers g f))

/-- **A lagging set is complete against its own frontier.** After a cut the
    catalogue still offers the merged span while the node holds only the pieces
    below the cut, so local coverage is a subset of what is available. That is a
    sound transient, not a hole: completeness is asked of a held set against the
    frontier the set reaches, and asking it against the offered frontier refuses
    a healthy node for being behind. -/
theorem a_lagging_set_is_complete_against_its_own_frontier
    (held : List Span) (g : Span) (heldFrontier : Coverage)
    (htiles : tiles held heldFrontier = true)
    (hcov : held.all (fun f => covers g f) = true)
    (hbehind : heldFrontier < g.endTxNum) :
    lagsBehind held [g] heldFrontier = true ∧ tiles held g.endTxNum = false := by
  simp only [tiles, Bool.and_eq_true, Bool.not_eq_true', decide_eq_true_eq] at htiles
  obtain ⟨hholed, hend⟩ := htiles
  refine ⟨?_, ?_⟩
  · simp only [lagsBehind, Bool.and_eq_true]
    refine ⟨?_, ?_⟩
    · simp [tiles, hholed, hend]
    · simpa using hcov
  · simp [tiles, hholed, hend, Nat.ne_of_lt hbehind]

/-- No span supersedes itself: maximality needs a strictly wider span. -/
theorem no_span_is_a_proper_subset_of_itself (f : Span) : properSubsetOf f f = false := by
  simp [properSubsetOf]

/-- A span, paired with whether the node only knows of it. `true` is offer-only:
    a span the catalogue names and the node does not hold. -/
abbrev Offered := Span × Bool

def heldOnly (xs : List Offered) : List Span :=
  (xs.filter (fun x => !x.2)).map (fun x => x.1)

/-- Maximality asked against the held spans alone, as
    `fileset.StaleNonMaximalHeld` states it. -/
def staleAgainstHeld (xs : List Offered) (f : Span) : Bool :=
  (heldOnly xs).any (fun g => properSubsetOf f g)

/-- **An unheld span may not supersede a held one.** A span is retired because a
    wider one takes over the range; a span the node does not hold takes over
    nothing, so judging maximality against the catalogue would drop the only copy
    of a range during the overlap period. The same pair with both spans held
    retires the narrower one, which is the rule still doing its job. -/
theorem an_unheld_span_may_not_supersede_a_held_one
    (f g : Span) (hsub : properSubsetOf f g = true) :
    staleAgainstHeld [(f, false), (g, true)] f = false ∧
      staleAgainstHeld [(f, false), (g, false)] f = true := by
  refine ⟨?_, ?_⟩
  · simp [staleAgainstHeld, heldOnly, no_span_is_a_proper_subset_of_itself]
  · simp [staleAgainstHeld, heldOnly, no_span_is_a_proper_subset_of_itself, hsub]

/-- The files one span is made of. `data` is the span's own content; the rest
    mirror the accessor bits a type declares in `statecfg.Accessors`. -/
inductive Constituent where
  | data
  | btree
  | hashMap
  | existence
  deriving DecidableEq, Repr

/-- What a type requires every one of its spans to carry. -/
abbrev Declared := List Constituent

/-- What the set holds for one span. -/
abbrev Held := List Constituent

/-- Type completeness: the span carries everything its type declares. -/
def complete (d : Declared) (h : Held) : Bool := d.all (fun c => h.contains c)

/-- What the reader is left with: a span missing a declared constituent cannot
    be read, so it is dropped rather than reported. -/
def visible (d : Declared) (fs : List (Span × Held)) : List Span :=
  (fs.filter (fun fh => complete d fh.2)).map (fun fh => fh.1)

/-- **An incomplete span is not an absent one.** A span missing a declared
    constituent is unusable, so the reader hides it - and a hidden span leaves a
    list that no longer tiles. The refusal then names where coverage stops
    rather than the constituent that is missing, putting the report several
    layers from the cause. The companion to never turning unreadable into
    absent: incomplete is its own answer, not absence. -/
theorem an_incomplete_span_is_not_an_absent_one
    (f g : Span) (d : Declared) (heldF heldG : Held)
    (hgood : complete d heldF = true)
    (hbad : complete d heldG = false)
    (htile : tiles [f, g] g.endTxNum = true) :
    visible d [(f, heldF), (g, heldG)] = [f] ∧
      tiles (visible d [(f, heldF), (g, heldG)]) g.endTxNum = false := by
  have hvis : visible d [(f, heldF), (g, heldG)] = [f] := by
    simp [visible, hgood, hbad]
  refine ⟨hvis, ?_⟩
  rw [hvis]
  simp only [tiles, coverageEnd, coverageEndFrom, Bool.and_eq_true,
    Bool.not_eq_true'] at htile ⊢
  by_cases hst : g.startTxNum = f.endTxNum
  · simp only [hst] at htile
    have : f.endTxNum < g.endTxNum := hst ▸ g.wf
    simp [Nat.ne_of_lt this]
  · simp [hst] at htile

/-- **An incomplete span lowers the frontier to its own start.** A span the cap
    admits and the reader cannot use is dropped, so coverage ends where the span
    begins rather than where it ends. A file being fetched or indexed is in
    exactly that state, so the frontier falls for as long as the window lasts.
    It is a sound lowering and a distinct one from an unwind's: anything holding
    the frontier to be monotone must either permit it or hold nothing yet. -/
theorem an_incomplete_span_lowers_the_frontier_to_its_start
    (d : Declared) (f g : Span) (hf : Held) (hg : Held)
    (hjoin : g.startTxNum = f.endTxNum)
    (hgood : complete d hf = true) (hbad : complete d hg = false) :
    visible d [(f, hf), (g, hg)] = [f] ∧
      (coverageEnd (visible d [(f, hf), (g, hg)])).1 = g.startTxNum := by
  have hvis : visible d [(f, hf), (g, hg)] = [f] := by
    simp [visible, hgood, hbad]
  refine ⟨hvis, ?_⟩
  rw [hvis]
  simp only [coverageEnd, coverageEndFrom]
  exact hjoin.symm

/-- A (type, range) being retrieved: the constituents it asked for, and the ones
    that have arrived. The pair is the unit of download as well as the unit of
    type completeness. -/
structure Retrieval where
  span : Span
  asked : Declared
  arrived : Held

/-- Entry: the retrieval asked for the whole constituent set its type declares.
    An entry short of that can never exit complete. -/
def entered (d : Declared) (r : Retrieval) : Bool := d.all (fun c => r.asked.contains c)

/-- Exit: everything asked for has arrived. -/
def exited (r : Retrieval) : Bool := r.asked.all (fun c => r.arrived.contains c)

/-- Coverage counts the ranges that have exited, and nothing else. -/
def retrieved (rs : List Retrieval) : List Span := (rs.filter exited).map (fun r => r.span)

/-- **A range in flight does not lower coverage.** Between entry and exit a
    (type, range) contributes nothing, so its arrival cannot move a frontier
    computed over the ranges that have exited. Visibility is reached by this
    transition, which is what makes the frontier monotone between unwinds: an
    implementation that instead recomputes coverage over everything on disk
    lowers it whenever an incomplete range lands, and then has to treat a sound
    transient as a fault. -/
theorem an_in_flight_range_does_not_lower_coverage
    (rs : List Retrieval) (r : Retrieval) (hin : exited r = false) :
    retrieved (rs ++ [r]) = retrieved rs := by
  simp [retrieved, List.filter_append, hin]

/-- **A range exits type-complete, or it does not exit.** Entry fixes what must
    arrive and exit waits for all of it, so the two conditions together are
    exactly the type-completeness predicate - the span needs no separate check
    once it has exited. What does need watching is an entry with no exit: a
    download or a build that never finishes leaves the range in flight forever,
    and the frontier simply never advances over it. -/
theorem a_range_exits_type_complete
    (d : Declared) (r : Retrieval)
    (hentered : entered d r = true) (hexit : exited r = true) :
    complete d r.arrived = true := by
  simp only [entered, List.all_eq_true] at hentered
  simp only [exited, List.all_eq_true] at hexit
  simp only [complete, List.all_eq_true]
  intro c hc
  exact hexit c (List.mem_of_elem_eq_true (hentered c hc))

/-- The reach a list lends a ceiling: its highest end, zero when it holds
    nothing. Presence, as `DirtyFiles.EndTxNumMax` takes it. -/
def reachOf (fs : List Span) : Coverage := fs.foldl (fun acc f => max acc f.endTxNum) 0

/-- **A ceiling bounds the candidates, not the coverage.** A list holding nothing
    and a list holding one unreadable span answer a reader alike - nothing - yet
    their reach differs, so a ceiling taken from reach moves on the first arrival
    while coverage stays where it was. The two are separate questions and do not
    fold into one: exempting a list that holds nothing is what lets a partly
    populated set be read at all, and stopping at an unreadable span's start is
    what keeps a list from claiming what it cannot answer. A frontier combining
    them is therefore not monotone across a list's first arrival, so such a
    lowering is a correction to report, not a fault to forbid. -/
theorem a_ceiling_is_not_a_coverage_claim
    (d : Declared) (g : Span) (heldG : Held) (hbad : complete d heldG = false) :
    visible d [] = visible d [(g, heldG)] ∧ reachOf [] < reachOf [g] := by
  have hpos : 0 < g.endTxNum := Nat.lt_of_le_of_lt (Nat.zero_le _) g.wf
  refine ⟨?_, ?_⟩
  · simp [visible, hbad]
  · simp [reachOf, hpos]

/-- How far a namespace's files reach. -/
abbrev Reach := Coverage

/-- Dependency completeness: a derived namespace may claim a range only where
    every namespace it reads covers it. -/
def boundedBySources (sources : List Reach) (claim : Coverage) : Bool :=
  sources.all (fun r => decide (claim ≤ r))

/-- The same question asked of any source rather than every one. Named so the
    difference can be stated; nothing should use it. -/
def boundedByAnySource (sources : List Reach) (claim : Coverage) : Bool :=
  sources.any (fun r => decide (claim ≤ r))

/-- The bound as the implementation states it today - whether the source is held
    at all, with no coordinate in the question. -/
def heldAtAll (sources : List Reach) : Bool := sources.all (fun r => decide (0 < r))

/-- **A derived range is bounded by every source, not any.** A namespace reading
    two sources is bounded by the shorter: one source reaching the claim says
    nothing about the other, and the range between is derived from data the node
    does not hold. -/
theorem a_derived_range_is_bounded_by_every_source
    (claim : Coverage) (covered short : Reach)
    (hcov : claim ≤ covered) (hshort : short < claim) :
    boundedBySources [covered, short] claim = false ∧
      boundedByAnySource [covered, short] claim = true := by
  constructor
  · simp [boundedBySources, Nat.not_le.mpr hshort]
  · simp [boundedByAnySource, hcov]

/-- **Releasing a source strands what reads it.** The claim that stood while the
    source reached past it is refused once the source is lowered below it -
    nothing about the derived files changed, so the strand is a property of the
    source's reach alone. This is the retention rule approached from the
    coverage side: withdraw before releasing. -/
theorem releasing_a_source_strands_what_reads_it
    (claim : Coverage) (before after : Reach)
    (hbefore : claim ≤ before) (hafter : after < claim) :
    boundedBySources [before] claim = true ∧
      boundedBySources [after] claim = false := by
  constructor
  · simp [boundedBySources, hbefore]
  · simp [boundedBySources, Nat.not_le.mpr hafter]

/-- **Presence does not bound a range.** A source held but reaching short of the
    claim passes a presence test and fails the coverage one, so a predicate
    asking only whether a namespace is held cannot refuse a claim that overruns
    it. `Lookup.a_derived_namespace_cannot_be_produced_past_its_source` asserts
    the coverage reading; `Producible` takes a `Bool` per namespace and can state
    only the presence one. -/
theorem presence_does_not_bound_a_range
    (claim : Coverage) (r : Reach) (hpos : 0 < r) (hshort : r < claim) :
    heldAtAll [r] = true ∧ boundedBySources [r] claim = false := by
  constructor
  · simp [heldAtAll, hpos]
  · simp [boundedBySources, Nat.not_le.mpr hshort]

/-- **Alignment must not gate the offer.** Modes C and D are the normal way a
    coverage end stops being step-aligned, so a publisher that emits only
    step-aligned ranges stops offering its own frontier exactly when an unwind
    has just produced it: the bytes are held and seedable, and no consumer is
    told. Shape may decide what the catalogue counts - `Quorum`'s
    `offer_does_not_confer_quorum` is the converse - never what may be fetched. -/
theorem alignment_must_not_gate_the_offer
    (h : Hierarchy) (target : TxNum)
    (hcd : modeFor h target = Mode.c ∨ modeFor h target = Mode.d)
    (hmid : (target + 1) % h.stepSize ≠ 0) :
    aligned h.stepSize (coverageAfterUnwind h target) = false := by
  have hcov : coverageAfterUnwind h target = target + 1 := by
    rcases hcd with hm | hm <;> simp [coverageAfterUnwind, hm]
  rw [hcov]
  simp [aligned, hmid]


/-! ### The two counters over a block's transactions

    A stored transaction is reached by a txnID, and the aggregator counts in
    txNum. They are two counters, not one.

    A txnID comes from a sequence that only ever rises, so a block keeps the
    identifiers it was given for as long as its body exists, and a block that
    stops being canonical keeps them too. A txNum is a dense count over the
    canonical chain, re-derived from each body's transaction count, so it closes
    any hole up. The two agree only on a chain where no body at or below the
    block has ever been orphaned, which a set-up seeding establishes and nothing
    afterwards maintains.

    Both are removed by the same act: whoever removes a body removes the
    identifiers it owns, because the body's own range is the only description of
    which rows are its. That is why the counters can disagree without anything
    leaking - a prune walks every body at a height, canonical or not. -/

/-- The `UnsafeTxNum` range a body was given: `base` is its first internal
    identifier and `count` the number it takes, the two system identifiers a
    block brackets its transactions with included. Nat rather than a named
    abbreviation because `omega` cannot see through one. -/
structure Assigned where
  base : Nat
  count : Nat

/-- One past the last identifier a body uses - the assignment point it leaves. -/
def anchorAfter (x : Assigned) : UnsafeTxNum := x.base + x.count

/-- The identifier a transaction at position `p` of a block is given. -/
def idOf (x : Assigned) (p : Nat) : UnsafeTxNum := x.base + 1 + p

/-- Whether an identifier is one the body was given. -/
def assignedTo (x : Assigned) (i : UnsafeTxNum) : Bool := decide (x.base ≤ i ∧ i < x.base + x.count)

/-- The dense counter: it counts the canonical chain's transactions and knows
    nothing of what an orphan took. -/
def denseEnd : List Assigned → TxNum
  | [] => 0
  | x :: xs => x.count + denseEnd xs

/-- **A bound from the dense counter is short by every orphaned span.** The
    identifiers an orphan holds are still between the blocks around it, and the
    dense count skips them, so the two answers for where the chain ends differ
    by exactly what was orphaned. Truncating this table at the dense answer
    therefore cuts into rows the surviving chain owns. A bound on identifiers
    has to be read off the body that owns them. -/
theorem a_dense_bound_is_short_by_the_orphaned_span
    (genesis orphan surviving : Assigned)
    (hgenesis : genesis.base = 0)
    (horphan : orphan.base = anchorAfter genesis)
    (hsurviving : surviving.base = anchorAfter orphan) :
    anchorAfter surviving = denseEnd [genesis, surviving] + orphan.count := by
  have horphan' : orphan.base = genesis.base + genesis.count := horphan
  have hsurviving' : surviving.base = orphan.base + orphan.count := hsurviving
  show surviving.base + surviving.count = genesis.count + (surviving.count + 0) + orphan.count
  omega

/-- The set-up seeding of the assignment point. It answers from the files, and
    runs only while the db's blocks stop below them. -/
def seedFromFiles (progress filesBlockEnd : Nat) (filesAnchor current : UnsafeTxNum) : UnsafeTxNum :=
  if progress < filesBlockEnd then filesAnchor else current

/-- **The set-up seeding is the only thing that makes the counters agree, and it
    is a one-off.** It is gated on the db's blocks stopping below the files,
    because the files cannot see the db's rows and seeding above them would put
    the point back underneath rows that are still there. An unwind to a target
    above the files leaves the db on the far side of that gate and leaves it
    there on every later start, so nothing re-establishes the agreement. Code
    that wants the two to agree has to check, not assume. -/
theorem the_setup_seeding_cannot_repair_an_unwound_anchor
    (target filesBlockEnd filesAnchor stale : Nat)
    (habove : filesBlockEnd ≤ target) :
    seedFromFiles target filesBlockEnd filesAnchor stale = stale := by
  have hgate : ¬ (target < filesBlockEnd) := by omega
  simp [seedFromFiles, hgate]

/-- Where a transaction sat before an unwind, and where the re-supplied block
    puts it - `none` when the re-supplied block does not carry it. -/
structure Resupplied where
  before : Nat
  after : Option Nat

/-- **A transaction's identifier does not survive an unwind.** The identifier is
    the position its body hands out, so re-supplying the block with the
    transaction moved gives it a different one, and re-supplying without it
    gives it none. An identifier is a name inside the chain that assigned it. -/
theorem an_identifier_does_not_survive_an_unwind :
    (∃ x : Assigned, ∃ r : Resupplied,
        r.after = some (r.before + 1) ∧ r.after.map (idOf x) ≠ some (idOf x r.before))
    ∧ (∃ x : Assigned, ∃ r : Resupplied,
        r.after = none ∧ r.after.map (idOf x) ≠ some (idOf x r.before)) := by
  constructor
  · exact ⟨⟨100, 5⟩, ⟨0, some 1⟩, by decide, by decide⟩
  · exact ⟨⟨100, 5⟩, ⟨0, none⟩, by decide, by decide⟩

/-- **An absent range is not the next block's.** A read that positions itself by
    seeking to the first identifier it wants cannot tell "they are gone" from
    "here they are": it lands on the first that survives above the hole and
    walks forward, returning a full count of another block's transactions, which
    no length check catches. A read has to get the identifiers it asked for, or
    the absence has to be reported as an absence. -/
theorem walking_past_a_hole_reads_another_block
    (gone next : Assigned)
    (hseq : next.base = anchorAfter gone) :
    assignedTo gone next.base = false := by
  simp [assignedTo, anchorAfter, hseq]


/-- The dump's re-basing: each body is opened on a running count of the
    transactions written before it, and the span it carried in the db is
    discarded. -/
def rebase (at0 : UnsafeTxNum) : List Assigned → List Assigned
  | [] => []
  | x :: xs => { base := at0, count := x.count } :: rebase (at0 + x.count) xs

/-- **Re-basing closes every hole.** A segment addresses its entries as
    `identifier - base`, so it has no way to hold one. Each re-based body opens
    exactly where the one before it ends, whatever spans the db handed out, so a
    segment spans exactly the transactions it holds and the db is free to stay
    sparse. -/
theorem rebase_opens_each_body_where_the_last_ended (at0 : Nat) (x : Assigned) (xs : List Assigned) :
    rebase at0 (x :: xs) = { base := at0, count := x.count } :: rebase (anchorAfter { base := at0, count := x.count }) xs := by
  simp [rebase, anchorAfter]

/-- The first identifier no body in a set holds. -/
def freeAbove : List Assigned → UnsafeTxNum
  | [] => 0
  | x :: xs => max (anchorAfter x) (freeAbove xs)

/-- **A bound has to clear every body that survives, not just the new head.** A
    span follows the order its body was written and not its height, so a body at
    or below the head can hold identifiers above the head's. Bounding by the
    head drops that body's rows and then hands the same identifiers out again,
    which is the one way two live bodies come to claim one identifier -
    allocation alone cannot, because it only rises. -/
theorem a_head_bound_falls_under_a_later_survivor
    (head survivor : Assigned)
    (hholds : 0 < survivor.count)
    (hlate : anchorAfter head ≤ survivor.base) :
    anchorAfter head < anchorAfter survivor := by
  have hlate' : head.base + head.count ≤ survivor.base := hlate
  show head.base + head.count < survivor.base + survivor.count
  omega

/-- **The bound taken over the survivors clears all of them.** -/
theorem the_surviving_bound_clears_every_span (xs : List Assigned) :
    ∀ x ∈ xs, anchorAfter x ≤ freeAbove xs := by
  intro x hx
  induction xs with
  | nil => cases hx
  | cons y ys ih =>
    show anchorAfter x ≤ max (anchorAfter y) (freeAbove ys)
    cases List.mem_cons.mp hx with
    | inl h => subst h; exact Nat.le_max_left _ _
    | inr h => exact Nat.le_trans (ih h) (Nat.le_max_right _ _)

/-- What a reader of a half-written block can see. -/
structure Published where
  body : Bool
  rows : Bool
  deriving DecidableEq

/-- A body that names rows nothing holds. -/
def shortOfItsRows (p : Published) : Bool := p.body && !p.rows

/-- **The rows are published before the body that names them.** Within one write
    transaction the order is invisible; the insertion overlay is read while it is
    being written, and there it is not. Writing the rows first makes the state in
    between "a block that is not there yet", which a reader already handles,
    instead of "a block short of its transactions", which it cannot tell from a
    real one. -/
theorem rows_before_the_body_is_the_only_safe_order :
    (∀ p ∈ [Published.mk false false, Published.mk false true, Published.mk true true],
        shortOfItsRows p = false)
    ∧ (∃ p ∈ [Published.mk false false, Published.mk true false, Published.mk true true],
        shortOfItsRows p = true) := by
  constructor
  · decide
  · exact ⟨Published.mk true false, by decide, by decide⟩

end Storage
