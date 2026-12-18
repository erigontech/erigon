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

abbrev TxNum := Nat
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

/-- The thresholds that cut the four regions. `mergedEnd ≤ filesEnd`: merged
    multi-step files sit below the per-step ones. -/
structure Hierarchy where
  stepSize : Nat
  changesetFloor : TxNum
  filesEnd : Coverage
  mergedEnd : Coverage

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

/-- A published file's span, `[startTxNum, endTxNum)`. -/
structure Span where
  startTxNum : Nat
  endTxNum : Nat

/-- Two spans share at least one txNum. -/
def spansOverlap (a b : Span) : Bool :=
  decide (a.startTxNum < b.endTxNum) && decide (b.startTxNum < a.endTxNum)

/-- Whether a span's coverage end falls strictly inside step `s`. This is the
    test that locates a straddled step's frontier. -/
def endsInsideStep (ss : Nat) (s : Step) (f : Span) : Bool :=
  decide (firstTxNum ss s < f.endTxNum) && decide (f.endTxNum < firstTxNum ss (s + 1))

/-- The file retire writes for the remainder of step `s`, anchored at
    `fromTxNum` and running to the step's end. -/
def tail (ss : Nat) (s : Step) (fromTxNum : Nat) : Span :=
  { startTxNum := fromTxNum, endTxNum := firstTxNum ss (s + 1) }

/-- **A frontier is where coverage ends, not where a file begins.** A span whose
    end falls inside a step is that step's frontier however far below the step
    it starts, so the test may not ask where it starts — a regeneration emits one
    wide span ending mid-step, and requiring an aligned start hides it. -/
theorem the_frontier_test_does_not_look_at_where_a_span_begins
    (ss : Nat) (s : Step) (a b e : Nat) :
    endsInsideStep ss s ⟨a, e⟩ = endsInsideStep ss s ⟨b, e⟩ := rfl

/-- **A tail must be anchored at the frontier.** Both bounds are in it: anchored
    at the step's first txNum the tail re-declares a range the span ending inside
    that step already holds, and anchored at that end it does not. Overlap is not
    merely untidy - the tail supersedes the file holding the range, and prune has
    already dropped the writable store's copy. -/
theorem a_tail_must_be_anchored_at_the_frontier_not_the_step_start
    (ss : Nat) (s : Step) (f : Span)
    (hwf : f.startTxNum < f.endTxNum)
    (hin : endsInsideStep ss s f = true) :
    spansOverlap (tail ss s (firstTxNum ss s)) f = true ∧
      spansOverlap (tail ss s f.endTxNum) f = false := by
  simp only [endsInsideStep, Bool.and_eq_true, decide_eq_true_eq] at hin
  obtain ⟨hlo, hhi⟩ := hin
  have hstart : f.startTxNum < firstTxNum ss (s + 1) := Nat.lt_trans hwf hhi
  refine ⟨?_, ?_⟩
  · simp [tail, spansOverlap, hlo, hstart]
  · simp [tail, spansOverlap]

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


end Storage
