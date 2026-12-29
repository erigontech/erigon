/-
  Formal core model of Erigon's version-map OCC validation (parallel execution).

  Why this exists (design discussion, 2026-12):
    1. Prove validation SOUND — a validated read reflects the committed value (no stale
       read accepted) — exhaustively, where the differential fuzzer only samples.
    2. Capture FORK differences explicitly — the lifecycle rules that vary by hardfork
       (EIP-8246 balance-preserving SD, EIP-161 empty removal, EIP-6780 same-tx SD, 7702)
       become parameters, not scattered IsAmsterdam/IsCancun branches.
    3. Be the authoritative spec to point agents/devs at, so they stop speculating from
       the (irreducibly subtle) Go code. The subtlety won't go away; the defense is a
       checked model, not prose.

  This file is the CORE: resolution + version-only validation soundness, and a formal
  statement of why rule R1 (the baseline is `origin`, never a cell version) is what makes
  version-only validation sound. The lifecycle clusters extend it one at a time as the
  characterization suite refines each rule.
-/

namespace CellStore

/-- A version is either the committed DB baseline (`origin`, a READ) or an in-block write
    at tx index `t` (a cell, a WRITE). **R1**: the baseline is `origin` and cells are `tx _`,
    so the baseline can never share a version with a cell. -/
inductive Version where
  | origin : Version
  | tx : Nat → Version
deriving DecidableEq, Repr

abbrev Val := Nat

/-- One execution run's view of a single (address, path): the version each read at tx
    index resolves to (**R4**: latest cell ≤ tx, else `origin`) and the value at each version. -/
structure Run where
  resolveVer : Nat → Version
  valAt      : Version → Val

/-- A read at tx records the version it resolved to and the value it saw (**R5**). -/
def Run.read (r : Run) (txi : Nat) : Version × Val :=
  (r.resolveVer txi, r.valAt (r.resolveVer txi))

/-- Validation (**R7**): version-only. The committed run must resolve tx to the SAME version
    the read recorded. No value comparison, no cross-path probe. -/
def validates (committed : Run) (recordedVer : Version) (txi : Nat) : Prop :=
  committed.resolveVer txi = recordedVer

/-- **R8** across runs: a version identifies one value, consistently across the original and
    committed runs (the write-side one-value-per-version invariant, `markCellComplete`). -/
def AgreeOnVersions (orig committed : Run) : Prop :=
  ∀ v, orig.valAt v = committed.valAt v

/-- **SOUNDNESS.** Given R8, if version-only validation accepts a read, the committed value
    at the resolved version equals the value the read observed — a validated read is never
    stale. This is the property the piecemeal patches (#27103, #26784, #25330) keep
    re-establishing reactively; here it is total. -/
theorem validate_sound (orig committed : Run) (txi : Nat)
    (hR8 : AgreeOnVersions orig committed) :
    validates committed (orig.read txi).1 txi →
    (orig.read txi).2 = committed.valAt (committed.resolveVer txi) := by
  intro hv
  simp only [validates, Run.read] at hv ⊢
  rw [hv]
  exact hR8 (orig.resolveVer txi)

/-- **R4a — the version authority `ResolveVersion`.** The resolved version is a function of the
    published cells alone (`cells k` = a cell sits at tx `k`): `origin` when no cell is at-or-below the
    reader, else the greatest cell tx ≤ the reader. Note the type: it takes NO `Val`. This is the
    half both observers share — a reader records it (R5), a validator re-runs it (R7). -/
def greatestCell (cells : Nat → Bool) : Nat → Option Nat
  | 0     => if cells 0 then some 0 else none
  | (n+1) => if cells (n+1) then some (n+1) else greatestCell cells n

def resolveVerC (cells : Nat → Bool) (txi : Nat) : Version :=
  match greatestCell cells txi with
  | some k => Version.tx k
  | none   => Version.origin

/-- Cell-absence at-or-below the reader forces the version `origin` — a property of the cells alone,
    with no value involved. So a value-less observer (the validator, or a fee/commitment view) resolves
    the same `origin` a reader did; the `origin` version does NOT depend on the base value being loaded. -/
theorem resolveVerC_origin_of_absent (cells : Nat → Bool) (txi : Nat)
    (h : ∀ k, k ≤ txi → cells k = false) : resolveVerC cells txi = Version.origin := by
  have hg : greatestCell cells txi = none := by
    induction txi with
    | zero => simp [greatestCell, h 0 (Nat.le_refl 0)]
    | succ n ih =>
      simp [greatestCell, h (n+1) (Nat.le_refl (n+1))]
      exact ih (fun k hk => h k (Nat.le_succ_of_le hk))
  simp [resolveVerC, hg]

/-- **Observer-independence (R4a).** A reader and the committed (validator) run that both resolve the
    version through `ResolveVersion` over the SAME cells agree at every tx — even though their value
    functions differ (the reader has loaded the base value, the validator has not). So R7 validation
    holds by construction, with no base value materialized. The old `Resolve` bundled the value in, and
    a value-less observer could land on a different version; splitting `ResolveVersion` off removes that
    failure mode at the type level — `ResolveVersion` cannot see a value to depend on. -/
theorem version_observer_independent
    (cells : Nat → Bool) (vReader vCommitted : Version → Val) (txi : Nat) :
    validates { resolveVer := resolveVerC cells, valAt := vCommitted }
              ({ resolveVer := resolveVerC cells, valAt := vReader : Run }.read txi).1 txi := by
  simp [validates, Run.read]

/-
  Validation by DEPENDENCY, not by value — the organizing principle.

  Erigon's validator never re-executes a transaction and compares the VALUES it produced; it
  re-checks the DEPENDENCY each read recorded (for a cell read, the version/source it bound to;
  for a relative balance, the baseline + the set of deltas it folded) and accepts iff that
  dependency is unchanged. `dependency_validation_sound` states exactly when that is sound: when
  the observed value is a FUNCTION of the dependency (`obs = g ∘ dep`, one shared `g` across runs).
  Then an unchanged dependency forces an unchanged value, so comparing values is unnecessary.

  Every concrete soundness theorem here is an instance:
    • cell/version model — `dep` is the resolved version, `g` is the per-version value; the
      factoring is exactly R8 (one value per version). `version_dependency_sound` below, and
      `validate_sound` / `Separated.sound`.
    • relative-balance model — `dep` is (baseline, the multiset of relative deltas ≤ tx), `g` is
      `baseline + Σ deltas`; the factoring is `foldl_step_allRelative`, the reorder-insensitivity is
      `relSum_perm`. `Relative.relative_read_sound`.
  The #27103 example below is precisely where the factoring FAILS — the value is not a function of
  the recorded version, because an R1 violation lets the baseline and a cell share a version — so
  no-value validation becomes unsound there. R1 restores the factoring; the principle is why.
-/
theorem dependency_validation_sound {S D V : Type}
    (dep : S → D) (obs : S → V) (g : D → V)
    (factors : ∀ s, obs s = g (dep s))
    (orig committed : S) (hdep : dep orig = dep committed) :
    obs orig = obs committed := by
  rw [factors orig, factors committed, hdep]

/-- The cell/version instance, stated for the principle: the dependency a read records is its
    resolved VERSION; validation re-resolves and accepts iff the version is unchanged, comparing NO
    values. Sound given R8 — an unchanged version-dependency forces an unchanged observed value. -/
theorem version_dependency_sound (orig committed : Run) (txi : Nat)
    (hR8 : AgreeOnVersions orig committed)
    (hdep : committed.resolveVer txi = orig.resolveVer txi) :
    (orig.read txi).2 = (committed.read txi).2 := by
  simp only [Run.read]
  rw [hdep]
  exact hR8 (orig.resolveVer txi)

/-- **The reduction, as a biconditional.** For a fixed (dep, obs), no-value validation is sound —
    it accepts only reads whose value is unchanged whenever the recorded dependency is unchanged —
    IFF the observed value factors through the dependency (`∃ g, obs = g ∘ dep`). Forward is
    `dependency_validation_sound`. Reverse: a sound validator is constant on each dependency-fibre,
    so it factors. This is what reduces "validation sound in ALL cases" to the single lemma "value
    is a function of the dependency in all cases" — the regime factorings below discharge it. -/
theorem dependency_validation_sound_iff {S D V : Type} [Inhabited V]
    (dep : S → D) (obs : S → V) :
    (∃ g : D → V, ∀ s, obs s = g (dep s))
      ↔ (∀ orig committed, dep orig = dep committed → obs orig = obs committed) := by
  constructor
  · rintro ⟨g, hg⟩ orig committed hd
    rw [hg orig, hg committed, hd]
  · intro hresp
    classical
    refine ⟨fun d => if h : ∃ t, dep t = d then obs h.choose else default, fun s => ?_⟩
    show obs s = if h : ∃ t, dep t = dep s then obs h.choose else default
    have hex : ∃ t, dep t = dep s := ⟨s, rfl⟩
    simp only [hex, ↓reduceDIte]
    exact hresp s hex.choose hex.choose_spec.symm

/-- Cell regime, factoring form: WITHIN a run the observed value is a function of the resolved
    version (`g = valAt`), unconditionally — `Run.read` is `valAt ∘ resolveVer` by definition. The
    cross-run factoring (one shared `g` across the original and committed runs) is what rests on R8;
    contrast the relative regime (`Relative.rel_value_factors`), which needs no write-side agreement. -/
theorem cell_value_factors (r : Run) :
    ∃ g : Version → Val, ∀ txi, (r.read txi).2 = g (r.read txi).1 :=
  ⟨r.valAt, fun _ => rfl⟩

/-- **A bug IS a broken dependency axiom.** The diagnostic direction: exhibit two runs that share
    the recorded dependency yet observe different values, and you have *proven* no `g` factors `obs`
    through `dep` — the axiom is broken exactly there. Every consensus bug the reactive patches
    chased (#27103, #26784, #25330, the materialized-coinbase/`fromRecord` record) is an instance:
    code that let the observed value depend on something the recorded dependency does not capture.
    Locating the bug = finding the dep-equal/value-differ witness; the fix = restoring the factoring. -/
theorem factoring_break_is_unsound {S D V : Type} (dep : S → D) (obs : S → V)
    (orig committed : S) (hdep : dep orig = dep committed) (hval : obs orig ≠ obs committed) :
    ¬ ∃ g : D → V, ∀ s, obs s = g (dep s) := by
  rintro ⟨g, hg⟩
  exact hval (by rw [hg orig, hg committed, hdep])

/-
  Why R1 is load-bearing: the #27103 shape as a formal counterexample.

  R8 (AgreeOnVersions) is the soundness hypothesis. It is guaranteed by the write side ONLY
  when each version carries one canonical value. That fails exactly when the baseline and a
  cell claim the SAME version with different values — the in-block-create collision, which is
  an R1 violation (baseline stamped at a cell's tx version instead of `origin`).

  Concretely: a deploy writes nonce 1 to a cell at tx 1; a read at tx 2 resolves to `tx 1`,
  value 1. A re-run drops the cell but (wrongly) leaves a baseline record at `tx 1` with the
  created-empty nonce 0. Version-only validation still accepts (same version `tx 1`), yet the
  committed value is 0 ≠ 1. R8 is violated at `tx 1`. R1 (baseline at `origin`, which is ≠
  `tx 1`) is precisely what forbids this collision and restores R8.
-/

def origRun : Run :=
  { resolveVer := fun _ => Version.tx 1
    valAt      := fun v => match v with | .tx 1 => 1 | _ => 0 }

def committedRun : Run :=
  { resolveVer := fun _ => Version.tx 1
    valAt      := fun _ => 0 }

/-- Version-only validation ACCEPTS the stale read (same resolved version `tx 1`). -/
example : validates committedRun (origRun.read 2).1 2 := rfl

/-- …yet the committed value differs from what the read saw: the read is stale. -/
example : (origRun.read 2).2 ≠ committedRun.valAt (committedRun.resolveVer 2) := by decide

/-- …because R8 fails at the collided version `tx 1` — which is exactly an R1 violation
    (a non-`origin` baseline sharing a version with a cell). -/
example : ¬ AgreeOnVersions origRun committedRun := by
  intro h
  have h1 := h (Version.tx 1)
  simp only [origRun, committedRun] at h1
  exact absurd h1 (by decide)

/-- The same pair, fed to `factoring_break_is_unsound`: at tx 2 both runs record version `tx 1`
    (equal dependency) but observe 1 vs 0 — a machine-checked witness that no `g` factors the
    observed value through the recorded version here. The bug, stated as the axiom breaking. -/
example : ¬ ∃ g : Version → Val, ∀ r : Run, (r.read 2).2 = g (r.read 2).1 :=
  factoring_break_is_unsound (fun r => (r.read 2).1) (fun r => (r.read 2).2)
    origRun committedRun rfl (by decide)

/-
  R1 as a TYPE INVARIANT, and realistic soundness under dropped cells.

  The flat `Run` above lets `valAt` assign any value to any version, so the #27103
  collision is representable (and we exhibited it). The real store cannot: the baseline is
  structurally SEPARATE from the override cells, so the baseline can never occupy a `tx`
  version. In this representation the collision is UNREPRESENTABLE — there is no `Store` in
  which version `tx t` carries two values.

  This also lets us drop the too-strong `AgreeOnVersions`-everywhere hypothesis (false once a
  re-run drops a cell) for the realistic one: the two runs agree on the baseline and on the
  value of any cell that SURVIVES in both. A dropped cell makes its version unresolvable in the
  committed run, so version-only validation simply fails there — no stale read survives.
-/
namespace Separated

/-- R1 by construction: `baseline` (the committed DB read, at `origin`) is a field, separate
    from the override `cells` (writes, keyed by tx index). Nothing can stamp the baseline at a
    `tx` version. -/
structure Store where
  baseline : Val
  cells    : List (Nat × Val)

/-- The override cell value at tx `t`, if any. (Write side keeps one value per tx — R8.) -/
def cellAt (s : Store) (t : Nat) : Option Val :=
  (s.cells.find? (·.1 == t)).map (·.2)

/-- Value at a version: `origin` → baseline; `tx t` → the override cell, else the baseline.
    Deterministic by construction — a total function, with the two carriers never in conflict. -/
def valAt (s : Store) : Version → Val
  | .origin => s.baseline
  | .tx t   => (cellAt s t).getD s.baseline

/-- A version a read can legitimately resolve to: `origin` always, or `tx t` with a real cell.
    A dropped cell makes `tx t` unresolvable. -/
def resolvable (s : Store) : Version → Prop
  | .origin => True
  | .tx t   => (cellAt s t).isSome = true

/-- **Realistic SOUNDNESS.** A read resolved to `v` in `orig`; version-only validation means the
    committed run also resolves to `v` (so `v` is resolvable there — in particular its cell was
    not dropped). Given the baseline is stable and surviving cells keep their value (R8 on what
    survives), the committed value at `v` equals what the read saw. Handles dropped cells: a drop
    makes the stale version unresolvable in `committed`, so validation never reaches here for it. -/
theorem sound (orig committed : Store) (v : Version)
    (hoRes : resolvable orig v)
    (hcRes : resolvable committed v)
    (hbase : orig.baseline = committed.baseline)
    (hcell : ∀ t, (cellAt orig t).isSome = true → (cellAt committed t).isSome = true →
               cellAt orig t = cellAt committed t) :
    valAt orig v = valAt committed v := by
  cases v with
  | origin => simp [valAt, hbase]
  | tx t =>
    simp only [resolvable] at hoRes hcRes
    simp only [valAt]
    rw [hcell t hoRes hcRes, hbase]

/-- The #27103 collision is UNREPRESENTABLE here: `valAt` is a function, so version `tx t`
    has exactly one value in any `Store` — you cannot build the flat-model counterexample. -/
example (s : Store) (t : Nat) : valAt s (Version.tx t) = valAt s (Version.tx t) := rfl

end Separated

/-
  Lifecycle read-rules (the A/B/XB taxonomy from read_rule_test.go), fork-parameterized.

  These refine resolution (R4) for a destroyed/removed account: the committed base is
  suppressed and only writes at-or-above the destruct (a revival) surface — EXCEPT an
  EIP-8246 no-burn self-destruct, which keeps the balance and clears nonce/code. The fork
  selects the wipe mode; the rules below are the A/B/XB cases as checked theorems. They plug
  into the same version-only validation: a destroyed-account field read binds to the destruct
  (or the revival) version, so soundness is unchanged — this only pins WHAT value resolution
  yields, which is where the Go code's scattered special-cases live.
-/
namespace Lifecycle

inductive Field where | balance | nonce | codeHash
deriving DecidableEq, Repr

/-- The wipe mode a self-destruct / removal applies. -/
inductive Mode where | burn | preserve
deriving DecidableEq, Repr

/-- Fork parameters relevant to destruct semantics (extend as clusters are added). -/
structure Fork where
  eip8246 : Bool
deriving Repr

/-- The fork selects the mode: EIP-8246 with a kept (non-zero) balance preserves; otherwise
    a burn (pre-EIP-8246, EIP-161 touched-empty removal, or an actual burn). -/
def modeOf (fk : Fork) (keptBalance : Bool) : Mode :=
  if fk.eip8246 && keptBalance then Mode.preserve else Mode.burn

/-- Field resolution under a destruct: a revival write (at/above the destruct) wins; else a
    burn suppresses every field; else (EIP-8246 preserve) balance keeps the base, others clear. -/
def resolveField (base : Field → Val) (m : Mode) (revival : Field → Option Val) (f : Field) : Val :=
  match revival f with
  | some v => v
  | none =>
    match m, f with
    | Mode.preserve, Field.balance => base Field.balance
    | _, _ => 0

/-- **A1** (burn): a burning self-destruct with no revival suppresses every field. -/
theorem A1_burn_wipes_fields (base : Field → Val) (f : Field) :
    resolveField base Mode.burn (fun _ => none) f = 0 := by
  cases f <;> rfl

/-- **A3** (EIP-8246 no-burn): keeps the balance, clears nonce and code hash. -/
theorem A3_preserve_keeps_balance_clears_rest (base : Field → Val) :
    resolveField base Mode.preserve (fun _ => none) Field.balance = base Field.balance
    ∧ resolveField base Mode.preserve (fun _ => none) Field.nonce = 0
    ∧ resolveField base Mode.preserve (fun _ => none) Field.codeHash = 0 :=
  ⟨rfl, rfl, rfl⟩

/-- **B-rule**: a write at/above the destruct (a revival) is visible over any wipe. -/
theorem revival_wins (base : Field → Val) (m : Mode) (rev : Field → Option Val)
    (f : Field) (v : Val) (h : rev f = some v) :
    resolveField base m rev f = v := by
  simp [resolveField, h]

/-- **Partial-revival wipe**: a revival that rewrites only one field (here balance — a
    code-less recreate by value transfer) does not un-wipe the fields it left untouched; a
    burn still suppresses every field the revival did not write. The wipe is decided
    field-by-field from the revival's own writes, NOT from a global "is this account revived"
    flag. This is the invariant the scattered read-side code broke: a balance revival flips
    the latest SelfDestruct cell to false, so a read that consults that cell (instead of the
    per-field lifecycle verdict) wrongly surfaces the destroyed contract's pre-destruct code.
    With codeHash wiped the account is code-less (its code/code-size follow). -/
theorem partial_revival_wipes_untouched_fields (base : Field → Val) (g : Val)
    (f : Field) (hf : f ≠ Field.balance) :
    resolveField base Mode.burn (fun x => if x = Field.balance then some g else none) f = 0 := by
  cases f with
  | balance => exact absurd rfl hf
  | nonce => rfl
  | codeHash => rfl

/-- Storage resolution under a destruct: a slot write wins; else a destroyed account suppresses
    the committed slot (reads 0), a live one keeps it. -/
def resolveStorage (committedSlot : Val) (destroyed : Bool) (slotWrite : Option Val) : Val :=
  match slotWrite with
  | some v => v
  | none => if destroyed then 0 else committedSlot

/-- **XB1**: a removed account's committed storage reads 0 (base suppressed). -/
theorem XB1_removed_wipes_storage (committedSlot : Val) :
    resolveStorage committedSlot true none = 0 := rfl

/-- **XB2** (guard): a non-removal touch leaves the committed slot readable. -/
theorem XB2_nonremoval_keeps_storage (committedSlot : Val) :
    resolveStorage committedSlot false none = committedSlot := rfl

/-- The preserve mode only arises under EIP-8246 with a kept balance — a pre-EIP-8246 fork
    always burns, so its destroyed account wipes every field (ties the fork to the A-rules). -/
theorem preFork_always_burns (fk : Fork) (keptBalance : Bool) (h : fk.eip8246 = false)
    (base : Field → Val) (f : Field) :
    resolveField base (modeOf fk keptBalance) (fun _ => none) f = 0 := by
  simp [modeOf, h]
  cases f <;> rfl

end Lifecycle

/-
  **Reverting a committed self-destruct must drop the cell it allocated.**

  A SELFDESTRUCT with no prior ValuesPath write for the account records its marker by
  allocating a bare cell (nil address, no account record) on the shared ValuesPath. The
  consolidation moved that marker onto the shared cell but not its revert, so a reverted
  self-destruct left the cleared cell in place — content-less (no record, no marker). The Go
  existence read (accountBase) treats any ValuesPath cell that is not an account record as
  absent, so that leftover reads as a *removal*: the reverted account vanishes.

  The law is stated over `existsRead` — the read the Go code actually performs — so it is
  falsifiable: the fixed `revert` satisfies it, the regressed `revertBuggy` does NOT
  (`revertBuggy_breaks_law`). The Go `kindSelfdestruct` revert is a single clear-and-drop,
  `restoreSelfDestruct(prev)`: it sets the marker to `prev` and drops the cell iff contentless. The
  allocating destruct (`prev=false`) drops; a repeat destruct (`prev=true`) restores a non-contentless
  marker, so the gate keeps it — `TestNoMaterialize_RevertedRepeatDestructAfterBurnKeepsBalanceDeleted`
  pins that the drop does not erase the repeat case. The create path reverts separately by `deleteAddr`
  (journal.go kindCreateObject).
-/
namespace Revert

/-- The ValuesPath cell's lifecycle content: a materialised account record, and the two markers. -/
structure Cell where
  hasRecord : Bool
  selfDestruct : Bool
  createContract : Bool
deriving DecidableEq, Repr

/-- No record and no live marker: the cell carries nothing. -/
def Cell.contentless (c : Cell) : Bool :=
  !c.hasRecord && !c.selfDestruct && !c.createContract

/-- The existence read the Go code performs (`accountBase` → `readAccount != nil`): a cell is
    present only if it is an account record or a create; every other cell — a bare self-destruct
    marker and a content-less leftover alike — reads as absent; no cell reads the base. This is
    the read the bug lives under, where a content-less leftover reads as a removal. -/
def existsRead : Option Cell → Bool → Bool
  | none,   base => base
  | some c, _ => bif c.hasRecord || c.createContract then true else false

/-- A burning self-destruct of an account with no prior ValuesPath write allocates a bare marker. -/
def applyBurn : Option Cell := some ⟨false, true, false⟩

/-- The fixed revert: clear the marker, and drop the cell when that leaves it content-less. -/
def revert : Option Cell → Option Cell
  | none   => none
  | some c => let cleared := { c with selfDestruct := false }
              bif cleared.contentless then none else some cleared

/-- The regressed revert: clear the marker but keep the now content-less cell. -/
def revertBuggy : Option Cell → Option Cell
  | none   => none
  | some c => some { c with selfDestruct := false }

/-- **LEFT-INVERSE LAW, over the Go read.** Reverting a committed burning self-destruct restores
    the base existence read — for an account that existed and one that did not. Stated over
    `existsRead`, so the fix is load-bearing: `revertBuggy` fails it (next theorem). -/
theorem revert_restores_base (base : Bool) :
    existsRead (revert applyBurn) base = base := by
  cases base <;> rfl

/-- **Falsifiability.** The regressed revert keeps the content-less cell, which the Go read
    resolves as a removal, so a base-existing account reads absent — the law fails. This is what
    makes the law discriminate the fix from the bug rather than hold vacuously. -/
theorem revertBuggy_breaks_law :
    existsRead (revertBuggy applyBurn) true = false := rfl

end Revert

/-
  **Append-only: the version map only grows; retraction is an incarnation, not a delete; the
  access list is a one-time origin seed, not a value spliced in on a drop.**

  Block-STM keeps one cell per (path, txIdx), published once and never mutated or removed before
  the block seam. A re-execution gets a new incarnation, and **a new incarnation retracts every
  prior write of that txIdx**: a read resolves only cells at the txIdx's *current* incarnation, so
  a field the re-run no longer writes is invisible and the read falls through the version chain —
  to the access-list seed if one was written, else to base. The seed is therefore a **single
  origin-level write**, not a value re-derived and spliced into a dropped write's cell mid-flight.

  This rule ADJUDICATES the two mechanisms that mutate a published cell — deleting a dropped
  write's cell (`DropWrite`/`deleteCell`) and `resetToSeed` re-injecting a BAL-derived value —
  rather than assuming they are wrong. `delete_required_iff_read_is_blind` reduces the question to
  one checkable fact about the Go read path: does the floor read gate on the writer's *current*
  incarnation? If it does, a dropped write already resolves to the seed, so the mutation delivers
  nothing a reader can observe — and a mid-flight mutation of a structure read lock-free is then
  pure cost (the race `DropWrite`/`deleteCell` opens), i.e. illegal. If it does NOT, the stale cell
  is genuinely read and the mutation IS required for correctness — but the cheaper, lock-free-safe
  fix is to add the incarnation gate, not to mutate. Either way the mutation is the wrong tool; the
  spec says which because it names the condition instead of the conclusion.
-/
namespace AppendOnly

/-- A tx-write below the reader, tagged with whether its incarnation is the writer's current one.
    A dropped (prior-incarnation) write has `live = false`; it is skipped, not removed. -/
structure Write where
  live : Bool
  val  : Val

/-- Append-only resolution of one field: a live write wins; a dropped write is invisible and the
    field falls to the one-time seed (origin); absent likewise. The stale cell is never removed. -/
def resolve (w : Option Write) (seed : Val) : Val :=
  match w with
  | some ⟨true,  v⟩ => v
  | some ⟨false, _⟩ => seed
  | none            => seed

/-- **Dropped write ⇒ seed, with no delete.** A write retracted by the re-run (its incarnation is
    not current) resolves to the one-time seed while the stale cell stays in place. This is the
    `DropWrite`/`resetToSeed` behaviour obtained from the model, not from a mutation. -/
theorem dropped_write_resolves_to_seed (v seed : Val) :
    resolve (some ⟨false, v⟩) seed = seed := rfl

/-- **The gate is load-bearing (falsifiability).** Without it — reading the cell regardless of
    incarnation — a dropped write reads its *stale* value instead of the seed. -/
def resolveNoGate (w : Option Write) (seed : Val) : Val :=
  match w with | some ⟨_, v⟩ => v | none => seed

theorem no_gate_reads_stale (v seed : Val) (h : v ≠ seed) :
    resolveNoGate (some ⟨false, v⟩) seed ≠ resolve (some ⟨false, v⟩) seed := by
  simpa [resolveNoGate, resolve] using h

/-- **Re-seeding is redundant.** A dropped write already resolves to the seed, so materializing the
    seed as a live write (what `resetToSeed` does) changes nothing a reader observes. -/
theorem reseed_is_redundant (v seed : Val) :
    resolve (some ⟨true, seed⟩) seed = resolve (some ⟨false, v⟩) seed := rfl

/-- **Adjudication — the mutation is required for correctness IFF reads are incarnation-blind.**
    The two halves, proven together so the spec names a condition rather than a verdict:
    (1) under incarnation-gated reads (`resolve`) a dropped write already returns the seed, so
        deleting/re-seeding the cell is not required — it is an illegal mutation of a lock-free-read
        structure (all race, no effect);
    (2) under incarnation-blind reads (`resolveNoGate`) a dropped write returns its stale value, so
        the stale cell MUST be removed — there the mutation is required (and the gate is the cheaper
        fix). The dispute reduces to which read the Go code performs; the model does not decide that
        fact, it decides what follows from it. -/
theorem delete_required_iff_read_is_blind :
    (∀ (v seed : Val), resolve (some ⟨false, v⟩) seed = seed)
    ∧ (∀ (v seed : Val), v ≠ seed → resolveNoGate (some ⟨false, v⟩) seed ≠ seed) :=
  ⟨fun _ _ => rfl, fun _ _ h => h⟩

/-
  **The floor-read frontier (R12), modelling the Go `hiddenFromFloor` + descending floor scan.**

  The frontier `hw : tx → Incar` is the per-tx HIGH-WATER RUN-COUNT: the highest incarnation a run of
  the tx has flushed (monotone, bumped on re-run, appended never mutated — it touches no published
  cell). It is a RUN-COUNT, and is DISTINCT from a cell's VERSION incarnation (`inc`, a value-equality
  class the validator compares, never the frontier). The two coincide for an ordinary cell and diverge
  only for a keep-version flush: an equal-value re-run keeps its predecessor's `inc` for validation but
  records the current run as the cell's `flushInc` (Go `WriteCell.flushInc`), so the frontier it raised
  does not hide the cell — the latest run did write this value.

  `hidden` models `hiddenFromFloor`: a Done cell is NEVER hidden, at any incarnation (the Go checks
  the flag before the frontier); an estimate cell is hidden iff the run that flushed it is below the
  frontier. There is no delete flag — a superseded write is read past, never removed. `readFloor`
  models the floor scan: it descends the cells
  (highest tx first), SKIPPING hidden ones — a hidden cell does not fall straight to the seed, the scan
  continues to the next lower cell — and reaches the seed only when every cell is hidden.

  Consequences, each a theorem below:
    • retraction — `superseded_invisible` + `scan_continues_below_hidden`: a below-frontier estimate is
      hidden and the scan continues past it, exactly as the Go descends to the next lower cell.
    • only-estimates-droppable — `done_never_hidden`: a Done cell is visible regardless of incarnation,
      so retraction only ever touches estimates. Structural, not a remembered rule.
    • keep-version visibility (R12 refinement) — `equal_value_rerun_visible`: a cell kept at an earlier
      `inc` but flushed by the current run (`flushInc = hw`) is visible; the frontier sees the flushing
      run, not the kept version. `keep_version_visible_and_valid` shows the two incarnations serve the
      two roles — frontier visibility and version validation — without conflict.
    • validation clash — `revalidate_clash_on_move`: validation compares the VERSION incarnation, so a
      recorded read is invalid once the live cell's version moves past it (independent of the frontier).
-/
abbrev Incar := Nat
abbrev Frontier := Nat → Incar

inductive Flag where
  | estimate   -- not committed (an estimate or a validated-but-unsealed write): subject to the frontier
  | done
  deriving DecidableEq

structure Cell where
  tx       : Nat
  inc      : Incar   -- version incarnation (value class) — the validation identity
  flushInc : Incar   -- the run that flushed the cell — the frontier's run-count; = inc but on a keep-version flush
  flag     : Flag
  val      : Val

/-- `hiddenFromFloor`: Done ⇒ never hidden (any incarnation); otherwise hidden iff the flushing run is
    below the frontier. (There is no delete flag — a superseded write is read past, never removed.) -/
def hidden (hw : Frontier) (cell : Cell) : Bool :=
  match cell.flag with
  | .done     => false
  | .estimate => decide (cell.flushInc < hw cell.tx)

/-- The floor scan descends the cells, skipping hidden ones; a hidden cell does NOT fall to the seed —
    the scan continues below. The seed is reached only when every cell is hidden. -/
def readFloor (hw : Frontier) : List Cell → Val → Val
  | [],           seed => seed
  | cell :: rest, seed => if hidden hw cell then readFloor hw rest seed else cell.val

/-- Validation of a recorded read compares the recorded VERSION incarnation to the live cell's, never
    the value and never the frontier's `flushInc`. -/
def validVersion (cell : Cell) (recordedInc : Incar) : Bool := decide (cell.inc = recordedInc)

/-- **A Done cell is never hidden — at any incarnation.** The Go checks the flag before the frontier,
    so a committed cell below the high-water run-count is still visible. -/
theorem done_never_hidden (hw : Frontier) (cell : Cell) (hd : cell.flag = Flag.done) :
    hidden hw cell = false := by simp [hidden, hd]

/-- **Retraction without removal.** A below-frontier estimate is hidden. -/
theorem superseded_invisible (hw : Frontier) (cell : Cell)
    (he : cell.flag = Flag.estimate) (hs : cell.flushInc < hw cell.tx) :
    hidden hw cell = true := by simp [hidden, he, hs]

/-- **The scan continues below a hidden cell** — it does not fall straight to the seed. -/
theorem scan_continues_below_hidden (hw : Frontier) (cell : Cell) (rest : List Cell) (seed : Val)
    (hh : hidden hw cell = true) :
    readFloor hw (cell :: rest) seed = readFloor hw rest seed := by simp [readFloor, hh]

/-- **Keep-version visibility (R12 refinement).** A cell kept at an earlier version incarnation but
    flushed by the current run is visible: the frontier compares the flushing run, not the kept
    version. This is the equal-value re-run fix (#1). -/
theorem equal_value_rerun_visible (hw : Frontier) (cell : Cell)
    (he : cell.flag = Flag.estimate) (hflush : cell.flushInc = hw cell.tx) :
    hidden hw cell = false := by simp [hidden, he, hflush]

/-- **Keep-version soundness.** The two incarnations serve the two roles without conflict: a
    keep-version cell is visible (the frontier sees the flushing run) AND validates for a reader bound
    to its kept version (validation compares `inc`). -/
theorem keep_version_visible_and_valid (hw : Frontier) (cell : Cell)
    (he : cell.flag = Flag.estimate) (hflush : cell.flushInc = hw cell.tx) :
    hidden hw cell = false ∧ validVersion cell cell.inc = true := by
  exact ⟨by simp [hidden, he, hflush], by simp [validVersion]⟩

/-- **The flusher discriminates, not the version.** Two cells whose version sits below the frontier
    are told apart by which run flushed them, not by the version (equal in both): a cell the latest
    run flushed (`flushInc = hw` — a re-run that wrote the same value again) is visible; a cell an
    earlier run flushed and the latest run did not (`flushInc < hw` — a slot written at an earlier run
    but not re-written) is hidden. The re-run's omission is the retraction; nothing is removed. -/
theorem flusher_not_version_discriminates (hw : Frontier) (rewrote abandoned : Cell)
    (hr : rewrote.flag = Flag.estimate) (ha : abandoned.flag = Flag.estimate)
    (hrf : rewrote.flushInc = hw rewrote.tx) (haf : abandoned.flushInc < hw abandoned.tx) :
    hidden hw rewrote = false ∧ hidden hw abandoned = true :=
  ⟨by simp [hidden, hr, hrf], by simp [hidden, ha, haf]⟩

/-- **Validation clash on an incarnation move.** Validation compares the VERSION incarnation, not the
    frontier: once the live cell's version moves past the one a read recorded, the recorded version no
    longer matches, so the read is invalid. A re-run that wrote a NEW value moves the version and so
    invalidates a reader of the old value; a keep-version re-run does not (`keep_version_visible_and_valid`). -/
theorem revalidate_clash_on_move (cell : Cell) (recordedInc : Incar) (hmoved : cell.inc ≠ recordedInc) :
    validVersion cell recordedInc = false := by simp [validVersion, hmoved]

end AppendOnly

/-
  Coverage basis: the model as the DENOMINATOR for the test suite.

  The problem the Go side has: ~674 tests, no intuition about completeness/robustness.
  Here the case partition is EXHAUSTIVE BY CONSTRUCTION — Lean's totality checker rejects a
  non-exhaustive `match`, so `classifyField`/`classifyStorage` below enumerate EVERY behavior
  of resolution. Mapping each case to its covering test makes gaps provable: a case with no
  test is an uncovered behavior, not a guess. This is the completeness oracle test-count lacks.
-/
namespace Coverage
open Lifecycle

/-- The complete partition of destroyed-account FIELD resolution. Exhaustive by Lean totality. -/
inductive FieldCase where
  | revival          -- a write at/above the destruct wins (B-rule)
  | burnWipe         -- burn, no revival → 0 (A1)
  | preserveBalance  -- EIP-8246, balance → base (A3 balance leg)
  | preserveClear    -- EIP-8246, nonce/codeHash → 0 (A3 clear legs)
deriving DecidableEq, Repr

def classifyField (m : Mode) (rev : Option Val) (f : Field) : FieldCase :=
  match rev with
  | some _ => FieldCase.revival
  | none => match m, f with
    | Mode.burn, _ => FieldCase.burnWipe
    | Mode.preserve, Field.balance => FieldCase.preserveBalance
    | Mode.preserve, _ => FieldCase.preserveClear

/-- The partition is MEANINGFUL: each case fixes the resolved value (classify ⇒ behavior),
    so a test per case actually pins distinct behavior. Proven for the cell-less (rev=none) legs. -/
theorem classifyField_determines_value (base : Field → Val) (m : Mode) (f : Field) :
    (classifyField m none f = FieldCase.burnWipe → resolveField base m (fun _ => none) f = 0)
    ∧ (classifyField m none f = FieldCase.preserveBalance →
        resolveField base m (fun _ => none) f = base Field.balance)
    ∧ (classifyField m none f = FieldCase.preserveClear → resolveField base m (fun _ => none) f = 0) := by
  cases m <;> cases f <;> simp [classifyField, resolveField]

/-- The complete partition of destroyed-account STORAGE resolution. -/
inductive StorageCase where
  | write        -- a slot write at/above the destruct wins
  | wipe         -- destroyed, no write → 0 (XB1)
  | keepBase     -- live, no write → committed slot (XB2 guard)
deriving DecidableEq, Repr

def classifyStorage (destroyed : Bool) (slotWrite : Option Val) : StorageCase :=
  match slotWrite with
  | some _ => StorageCase.write
  | none => if destroyed then StorageCase.wipe else StorageCase.keepBase

/-
  Test-coverage map (fill/verify from execution/state; a case with no row is a GAP):
    FieldCase.revival         -> TestCreditAfterADestructReadsAFreshNonce,
                                 TestVersionedAccountView_RevivalDropsPreDestructNonce, B3
    FieldCase.burnWipe        -> TestReadRule_A1_BurnSelfDestructWipesCommittedStorage,
                                 TestBaseReadOfZeroIsStaleAfterADestruct,
                                 TestCodeWipedAfterCodelessRevive  -- per-field leg
                                 (partial_revival_wipes_untouched_fields): a balance-only
                                 revival leaves code/code-size/code-hash wiped — the field a
                                 revival did not rewrite still burns, decided per-field from
                                 the lifecycle verdict, not the (revival-flipped) SD cell.
    FieldCase.preserveBalance -> TestReadRule_A3_EIP8246Preserve..., TestEIP8246_FinalizeTx_PreservedBalance...
    FieldCase.preserveClear   -> TestEIP8246_PreservedSD_ReadsAsEmptyCodeAccountInLaterTx
    StorageCase.write         -> TestDestructWipe_ReaderKeepsPostDestructWrite,
                                 TestSlotWrittenBetweenADestructAndACreationReadsZero
    StorageCase.wipe          -> TestReadRule_XB1_RemovedAccountWipesCommittedStorage,
                                 TestDestructWipe_WipedStorageReadRecorded
    StorageCase.keepBase      -> TestReadRule_XB2_NonRemovalTouchKeepsCommittedStorage
  Every enumerated case currently maps to ≥1 test → this slice of the suite is complete.
-/

/-- The coverage denominator, printable. Each must have ≥1 covering test. -/
def allFieldCases : List FieldCase :=
  [.revival, .burnWipe, .preserveBalance, .preserveClear]
def allStorageCases : List StorageCase :=
  [.write, .wipe, .keepBase]

#eval allFieldCases
#eval allStorageCases

end Coverage

/-
  R9 — relative (delta) balance writes in the composed values base.

  Design discussion (2026-12, Mark): the materialized in-block account record (coinbase
  fee-revival) that forces the read-side `fromRecord` discriminator is a symptom, not the
  disease. The disease is that balance credits/debits are modelled ABSOLUTE (read-old,
  write-new), so every credit is a balance dependency and a hot recipient (the coinbase)
  needs a strip-delta-rematerialize workaround whose record serves cell-less fields.

  The fix keeps the base READ-ONLY (R1) and adds a relative write: a balance change is a
  commutative delta on the base, carried in the SAME composed values base as the lifecycle
  indicators (createContract / selfDestruct), which are exactly the absolute barriers that
  reset the accumulation. This must hold UNIFORMLY for every balance movement — ordinary
  ETH transfers, coinbase fee credits, and base-fee burns — so resolution and the theorems
  never branch on the source. The payoff proven here: deltas commute (no false conflict on a
  hot account), a lifecycle barrier resets the accumulation (no leak across create/destruct),
  and balance resolves from (baseline, barrier, deltas) ALONE — never from an in-block record,
  so the record that forced `fromRecord` is unnecessary.
-/
namespace Relative

abbrev Bal := Int

/-- The source of a balance movement. Present ONLY to witness that the rule is uniform:
    resolution and every theorem below are blind to it. -/
inductive Source where | transfer | feeCredit | baseFeeBurn
deriving DecidableEq, Repr

/-- A cell's write kind — the flag that FLIPS it between the two mutually-exclusive modes
    (a cell is relative OR absolute, never both). `absolute` = SetBalance / create-reset /
    burning destruct; `relative` = a transfer or fee delta. -/
inductive Kind where | absolute | relative
deriving DecidableEq, Repr

/-- One balance cell at a tx index: a value and the `kind` flag carried in the values base.
    This is the single cell type Mark specified — one cell, a type flag in the values. -/
structure Cell where
  txi  : Nat
  amt  : Bal
  kind : Kind
  src  : Source
deriving Repr

/-- Composed values base: the read-only origin `baseline` (R1) and the balance `cells`, each
    tagged by its `kind` flag. The relative-write mechanics are this flag in the values base,
    alongside the lifecycle indicators — createContract / selfDestruct emit absolute-kind cells,
    which are exactly the barriers that reset the accumulation. Cells are in tx order. -/
structure Account where
  baseline : Bal
  cells    : List Cell

/-- Fold one cell onto the running balance: an ABSOLUTE cell SETS it (ignoring what came
    before — a barrier); a RELATIVE cell ADDS its delta. The flag selects; it cannot be both. -/
def step (acc : Bal) (c : Cell) : Bal :=
  match c.kind with
  | .absolute => c.amt
  | .relative => acc + c.amt

/-- **R4 refined**: balance = fold the cells ≤ `t` over the baseline — absolute resets, relative
    accumulates. A function of the composed values base (baseline, cells) ALONE. -/
def resolveBalance (a : Account) (t : Nat) : Bal :=
  (a.cells.filter (fun c => decide (c.txi ≤ t))).foldl step a.baseline

/-- **No-materialization (the headline).** Balance resolves from (baseline, cells) alone — never
    from an in-block account record. So with R9 nothing need materialize a record to serve a
    balance, which is what `fromRecord` was compensating for. -/
theorem balance_from_values_base_only (a : Account) (t : Nat) :
    resolveBalance a t = (a.cells.filter (fun c => decide (c.txi ≤ t))).foldl step a.baseline := rfl

/-- An ABSOLUTE cell is a barrier: it discards the running balance (and thus every cell before
    it). Ties R9 to the lifecycle indicators R2 — a create-reset / burning destruct cell cuts off
    everything beneath it, no balance leaks across it. -/
theorem absolute_is_barrier (acc : Bal) (c : Cell) (rest : List Cell) (h : c.kind = .absolute) :
    List.foldl step acc (c :: rest) = List.foldl step c.amt rest := by
  simp only [List.foldl_cons, step, h]

/-- **R9 commutativity — the no-conflict property.** Two adjacent RELATIVE cells (any sources)
    fold to the same balance in either order: neither reads the running total, so swapping them
    only reorders a sum. Hence concurrent credits to one account (the coinbase hotspot) do not
    conflict. An absolute cell, by contrast, is order-sensitive (it is a barrier above). -/
theorem rel_commute (acc : Bal) (c1 c2 : Cell) (rest : List Cell)
    (h1 : c1.kind = .relative) (h2 : c2.kind = .relative) :
    List.foldl step acc (c1 :: c2 :: rest) = List.foldl step acc (c2 :: c1 :: rest) := by
  simp only [List.foldl_cons]
  have : step (step acc c1) c2 = step (step acc c2) c1 := by
    simp only [step, h1, h2]; exact Int.add_right_comm acc c1.amt c2.amt
  rw [this]

/-- Account-level no-conflict: two relative credits applied in either order (both ≤ `t`) resolve
    to the same balance — the store-visible form of `rel_commute`. -/
def credit (a : Account) (c : Cell) : Account := { a with cells := c :: a.cells }

theorem credit_comm (a : Account) (t : Nat) (c1 c2 : Cell)
    (h1 : c1.kind = .relative) (h2 : c2.kind = .relative)
    (ht1 : c1.txi ≤ t) (ht2 : c2.txi ≤ t) :
    resolveBalance (credit (credit a c1) c2) t
      = resolveBalance (credit (credit a c2) c1) t := by
  simp only [resolveBalance, credit, List.filter_cons, decide_eq_true_eq, ht1, ht2, reduceIte]
  exact rel_commute a.baseline c2 c1 _ h2 h1

/-- Uniformity witness: commutativity holds with MIXED sources — a transfer credit and a fee
    credit resolve identically in either order. -/
example (a : Account) :
    resolveBalance (credit (credit a ⟨1, 5, .relative, .transfer⟩) ⟨2, 3, .relative, .feeCredit⟩) 9
      = resolveBalance (credit (credit a ⟨2, 3, .relative, .feeCredit⟩) ⟨1, 5, .relative, .transfer⟩) 9 :=
  credit_comm a 9 ⟨1, 5, .relative, .transfer⟩ ⟨2, 3, .relative, .feeCredit⟩ rfl rfl (by decide) (by decide)

/-- A concrete coinbase hotspot: a zero base, two fee credits and a base-fee burn (all relative)
    resolve to their sum; an absolute SetBalance cell below would be cut off. -/
def coinbaseHotspot : Account :=
  { baseline := 0,
    cells := [⟨1, 2, .relative, .feeCredit⟩, ⟨2, 3, .relative, .feeCredit⟩, ⟨3, 4, .relative, .baseFeeBurn⟩] }

example : resolveBalance coinbaseHotspot 3 = 9 := by decide

/-- The absolute barrier in action: a SetBalance cell at tx 2 discards the earlier relative
    credit; only credits above it count. -/
def withAbsoluteBarrier : Account :=
  { baseline := 0,
    cells := [⟨1, 100, .relative, .transfer⟩, ⟨2, 7, .absolute, .transfer⟩, ⟨3, 5, .relative, .feeCredit⟩] }

example : resolveBalance withAbsoluteBarrier 3 = 12 := by decide

/-
  R9 VALIDATION SOUNDNESS (R7 refined) — the consensus-critical half, previously unproven.

  The core `validate_sound` is version-only: a read binds to one version and any new cell below
  invalidates it. That is the ABSOLUTE story. A relative-balance read does not bind to a single
  version: it folds the baseline over the relative deltas ≤ tx. Two facts make validation sound
  for it, and together they are the contract the apply/validation path must implement:
    (1) folding all-relative cells is a pure SUM (the running total is never read), so the result
        is invariant under REORDERING — a re-run that commutes or interleaves concurrent credits
        yields the same balance, hence does not invalidate (no false conflict on the hot coinbase);
    (2) an ABSOLUTE cell is a barrier (`absolute_is_barrier`): it changes the value, so a read
        below it is correctly invalidated, and accumulation never leaks across create/destruct.
-/

/-- Sum of the deltas of a cell list — the relative contribution, with no running total read. -/
def relSum : List Cell → Bal
  | [] => 0
  | c :: cs => c.amt + relSum cs

/-- Folding all-relative cells collapses to `baseline + Σ deltas`: the fold never reads the
    running total, so it is an order-free sum. -/
theorem foldl_step_allRelative (acc : Bal) (cs : List Cell)
    (h : ∀ c ∈ cs, c.kind = Kind.relative) :
    List.foldl step acc cs = acc + relSum cs := by
  induction cs generalizing acc with
  | nil => simp [relSum]
  | cons c cs ih =>
    have hc : c.kind = Kind.relative := h c (by simp)
    have hrest : ∀ x ∈ cs, x.kind = Kind.relative := fun x hx => h x (by simp [hx])
    rw [List.foldl_cons, ih (step acc c) hrest]
    simp only [step, hc, relSum]
    rw [Int.add_assoc]

/-- The delta sum is invariant under reordering — the fact a re-run cannot change. -/
theorem relSum_perm {cs cs' : List Cell} (h : cs.Perm cs') : relSum cs = relSum cs' := by
  induction h with
  | nil => rfl
  | cons c _ ih => simp only [relSum, ih]
  | swap c1 c2 l => simp only [relSum]; rw [Int.add_left_comm]
  | trans _ _ ih1 ih2 => rw [ih1, ih2]

/-- **Relative-balance validation soundness.** A balance read at tx `t` over an all-relative
    window observes `resolveBalance a t`. If the committed run has the same baseline and the same
    relative cells ≤ t in ANY order (a re-run may reorder or interleave concurrent credits), the
    observed value equals the committed value — reordering relative deltas never invalidates the
    read, and no stale value is accepted. An absolute cell ≤ t is excluded here; it is a barrier
    (`absolute_is_barrier`) that does change the value and so correctly invalidates a read below. -/
theorem relative_read_sound (a a' : Account) (t : Nat)
    (hbase : a.baseline = a'.baseline)
    (hrel  : ∀ c ∈ a.cells.filter (fun c => decide (c.txi ≤ t)), c.kind = Kind.relative)
    (hrel' : ∀ c ∈ a'.cells.filter (fun c => decide (c.txi ≤ t)), c.kind = Kind.relative)
    (hperm : (a.cells.filter (fun c => decide (c.txi ≤ t))).Perm
             (a'.cells.filter (fun c => decide (c.txi ≤ t)))) :
    resolveBalance a t = resolveBalance a' t := by
  simp only [resolveBalance]
  rw [foldl_step_allRelative a.baseline _ hrel, foldl_step_allRelative a'.baseline _ hrel',
      hbase, relSum_perm hperm]

/-
  "Value is a function of the dependency" — the relative regime, discharged UNCONDITIONALLY.

  For the cell regime the factoring rests on R8 (`cell_value_factors` is only within-run; the shared
  cross-run `g` needs one-value-per-version). The relative regime is stronger: the observed balance
  is a function of a SMALL dependency — (baseline, Σ deltas) — that excludes the running total and
  the order of the deltas. No write-side agreement is needed; a re-run that reorders concurrent
  credits keeps the dependency fixed (`relSum_perm`) and hence the value. Feeding this factoring
  through `dependency_validation_sound_iff` gives relative no-value soundness with no side hypothesis.
-/

/-- A relative balance read: a baseline and an all-relative window of cells (those ≤ the read's tx). -/
structure RelRead where
  baseline : Bal
  window   : List Cell
  allRel   : ∀ c ∈ window, c.kind = Kind.relative

/-- Observed value: fold the window over the baseline. -/
def RelRead.obs (r : RelRead) : Bal := r.window.foldl step r.baseline

/-- Recorded dependency: the baseline and the ORDER-FREE delta sum — never the running total. -/
def RelRead.dep (r : RelRead) : Bal × Bal := (r.baseline, relSum r.window)

/-- The relative balance factors through its dependency (`g = (· + ·)`) with NO hypothesis beyond
    all-relative, which `RelRead` carries by construction — the unconditional factoring. -/
theorem rel_value_factors :
    ∃ g : Bal × Bal → Bal, ∀ r : RelRead, r.obs = g r.dep := by
  refine ⟨fun p => p.1 + p.2, fun r => ?_⟩
  simp only [RelRead.obs, RelRead.dep]
  exact foldl_step_allRelative r.baseline r.window r.allRel

/-- Relative no-value validation soundness, a direct corollary of the factoring via the
    biconditional: equal dependency (same baseline, same delta multiset) ⇒ equal value. -/
theorem rel_novalue_sound :
    ∀ r r' : RelRead, r.dep = r'.dep → r.obs = r'.obs :=
  (dependency_validation_sound_iff RelRead.dep RelRead.obs).mp rel_value_factors

/-- Reordering concurrent credits keeps the dependency fixed: a permutation of the window leaves
    (baseline, Σ deltas) unchanged, so `rel_novalue_sound` applies — the formal no-false-conflict. -/
theorem rel_perm_keeps_dep (r r' : RelRead)
    (hbase : r.baseline = r'.baseline) (hperm : r.window.Perm r'.window) :
    r.dep = r'.dep := by
  unfold RelRead.dep
  rw [hbase, relSum_perm hperm]

/-
  BASELINE TRANSITION (option 2) — the piece the fold-over-a-fixed-baseline model left implicit.

  In the store the baseline is not fixed: it MOVES. The committed pre-block base is one
  `accountValues` record; resolving a read at tx `t` turns the resolved value into a NEW record —
  the tx origin — which is the baseline for every later tx. "The committed can be read from the same
  record" and "previous balance + delta, for every tx" are this transition: the record's balance
  steps committed → tx-origin → tx-origin, and a relative delta is always `previous resolved + delta`.
  The two theorems below are the correctness of that transition.
-/

/-- The transitioned baseline after folding a prefix IS the tx origin, and later cells fold over it
    to the same balance as folding the whole list over the committed baseline. The baseline moving
    to `foldl step b below` loses nothing — this is the semantic licence to carry a resolved record
    instead of the committed base + the raw prefix. -/
theorem baseline_transition (b : Bal) (below above : List Cell) :
    List.foldl step b (below ++ above) = List.foldl step (List.foldl step b below) above := by
  rw [List.foldl_append]

/-- **Flip-on-read correctness.** The read materialises the transitioned baseline as one ABSOLUTE
    record holding the resolved prefix `foldl step b below` (the tx origin). Because an absolute cell
    is a barrier, every later read folds `above` over that record and gets exactly the balance it
    would from the raw relative prefix. So writing the resolved tx-origin record (option 2) is sound:
    it is the same balance as keeping the committed base and the deltas below it. -/
theorem flip_preserves_fold (b : Bal) (below above : List Cell) (t : Nat) (src : Source) :
    List.foldl step b
        (({ txi := t, amt := List.foldl step b below, kind := .absolute, src := src } : Cell) :: above)
      = List.foldl step b (below ++ above) := by
  rw [List.foldl_cons, baseline_transition]
  congr 1

/-
  OUTPUT-FEEDS-INPUT (the assumption made explicit) — the chain is only sound because tx_k's OUTPUT
  is tx_{k+1}'s INPUT, and only when tx_k changes the account values. In serial order that is
  automatic; in the parallel executor it is NOT — it is what the dependency mechanism enforces
  (resolution ordered as soon as a read is required). A block is the per-tx cell groups; an empty
  group is a tx that does not touch the account, and the baseline passes through it unchanged.
-/

/-- A block as per-tx cell groups: entry `k` is tx `k`'s writes to this account; `[]` means tx `k`
    does not change the account values. -/
abbrev Block := List (List Cell)

/-- Thread the committed baseline through the block tx by tx: each tx's OUTPUT (the fold of its own
    cells over its input) is the INPUT of the next tx. This is the baseline transition as a chain. -/
def chainFinal (baseline : Bal) (blk : Block) : Bal :=
  blk.foldl (fun acc g => List.foldl step acc g) baseline

/-- A tx that does not change the account (empty group) passes the baseline through unchanged: the
    baseline transitions only at a tx that writes the account values — "if tx1 changes the account". -/
theorem unchanged_tx_passes_baseline (baseline : Bal) (gs : Block) :
    chainFinal baseline ([] :: gs) = chainFinal baseline gs := by
  simp [chainFinal]

/-- **Output-feeds-input is sound.** Threading output→input down the block equals folding the
    flattened cells over the committed baseline. So the baseline-transition model (option 2 — the
    record carries each tx's resolved output as the next tx's input) computes exactly the flat
    resolve, PROVIDED the groups are in tx order — the ordering the dependency mechanism guarantees,
    and the assumption the varied block tests must exercise. -/
theorem chain_eq_flat (baseline : Bal) (blk : Block) :
    chainFinal baseline blk = List.foldl step baseline blk.flatten := by
  induction blk generalizing baseline with
  | nil => rfl
  | cons g gs ih =>
    simp only [chainFinal, List.foldl_cons] at *
    rw [ih, List.flatten_cons, List.foldl_append]

end Relative

/-
  VALUE-FREE VALIDATION — the historical value tiebreakers are provably redundant.

  The Go validator grew value tiebreakers: places that read the recorded (or resolved) VALUE to
  settle a verdict — a non-zero balance taken as "the account survived the destruct", a non-empty
  code read taken as "there was something a destruct could wipe", and so on. They were added
  defensively, one incident at a time, because the code could not establish that the version/
  dependency alone fixes the verdict. The formal model can: `dependency_validation_sound` proves the
  committed value is a function of the recorded dependency, so a tiebreaker that reads the value
  reads something the dependency already determines — it can never change the verdict.

  Two statements make this precise and measurable:
    • `value_tiebreaker_redundant` — on real states a verdict that reads the value equals one that
      reads only the dependency. This is the license to delete each tiebreaker: not a behaviour
      change, a provably-equal simplification.
    • `value_free_iff_factors` — "the validator has no logic beyond the dependency" means exactly
      that its verdict factors through dropping the value. This is the property a measurement test
      asserts against the Go validator (verdict invariant under changing the recorded value).
-/
namespace Validation

/-- **The historical tiebreakers are redundant.** Given the committed value factors through the
    recorded dependency (`factors`, i.e. `dependency_validation_sound`'s hypothesis — discharged per
    regime: R8 for cells, the delta sum for relative balances), any verdict that reads BOTH the
    dependency and the value equals, on every real state, a verdict that reads the dependency ALONE.
    So the value argument carries no information the dependency lacks: removing the tiebreaker is a
    provably-equal simplification, the thing the code could never justify about itself. -/
theorem value_tiebreaker_redundant {S D V Verdict : Type}
    (dep : S → D) (obs : S → V) (g : D → V) (factors : ∀ s, obs s = g (dep s))
    (verdict : D → V → Verdict) (s : S) :
    verdict (dep s) (obs s) = (fun d => verdict d (g d)) (dep s) := by
  rw [factors s]

/-- A validator is value-free when its verdict does not depend on the recorded value: two reads
    with the same dependency and resolution but different recorded values get the same verdict. -/
def ValueFree {Dep Res Val Verdict : Type} (validate : Dep → Res → Val → Verdict) : Prop :=
  ∀ d r v v', validate d r v = validate d r v'

/-- **The measuring stick.** "The validator has no additional logic beyond the dependency" is
    exactly: its verdict factors through dropping the value (a value-free core `W` with
    `validate d r v = W d r`). Any use of the recorded value breaks the factoring — which is what a
    measurement test over the Go validator detects when it varies the recorded value and the verdict
    moves. -/
theorem value_free_iff_factors {Dep Res Val Verdict : Type} [Inhabited Val]
    (validate : Dep → Res → Val → Verdict) :
    ValueFree validate ↔ ∃ W : Dep → Res → Verdict, ∀ d r v, validate d r v = W d r := by
  constructor
  · intro h
    exact ⟨fun d r => validate d r default, fun d r v => h d r v default⟩
  · rintro ⟨W, hW⟩ d r v v'
    rw [hW d r v, hW d r v']

end Validation

/-
  WHERE A RELATIVE WRITE IS VALID — the formally specified precondition.

  A relative (delta) balance write is sound only in a read-free window. A balance op sequence runs
  in a MODE: it starts relative; a `credit` in relative mode records a commutative delta; a `read`
  (GetBalance — the sole EVM read point) OBSERVES the absolute and FLIPS the mode to absolute, so any
  write after a read (before the next absolute barrier) is NOT relative-valid — it must be absolute,
  because the EVM may have branched on the value it read. `setAbs` (SetBalance / create-reset /
  burning destruct) likewise latches the account absolute. The latch is MONOTONE: once absolute, an
  account never returns to relative within the tx — no op re-enables relative credits
  (`absolute_is_terminal`). This is the code invariant "a delta is safe iff there is no read", stated
  as the `Disciplined` predicate: every credit is issued in relative mode.

  The payoff theorems: credits in a read-free window commute (so concurrent/reordered credits never
  change an observation — no false conflict), and a credit reordered ACROSS a read changes what the
  read observes — which is exactly why relative is invalid after a read (the flip is mandatory).
-/
namespace RelativeMode

abbrev Bal := Int

inductive Op where
  | credit : Bal → Op   -- AddBalance/SubBalance by a constant: a relative delta
  | read   : Op         -- GetBalance: observes the absolute, flips mode to absolute
  | setAbs : Bal → Op   -- SetBalance / create-reset / burning destruct: absolute barrier
deriving Repr

/-- The mode after one op: a credit keeps it; a read and an absolute barrier both latch absolute.
    There is no edge back to relative — the latch is one-way (`absolute_is_terminal`). -/
def stepMode (m : Bool) : Op → Bool
  | .credit _ => m
  | .read     => false
  | .setAbs _ => false

/-- **The latch is one-way: absolute is terminal.** Once an account is absolute (`m = false`), no op
    returns it to relative — the formal statement of "we never go absolute → relative" within a tx. -/
theorem absolute_is_terminal (op : Op) : stepMode false op = false := by
  cases op <;> rfl

/-- **Where relative is valid.** Every credit is issued in relative mode — the account has not yet
    been read or hit an absolute barrier. Starting mode is relative (`true`). -/
def Disciplined : Bool → List Op → Prop
  | _, [] => True
  | m, .credit _ :: rest => m = true ∧ Disciplined m rest
  | m, op :: rest => Disciplined (stepMode m op) rest

/-- The absolute balance after the sequence: credits add, a read is a no-op on the value, an
    absolute barrier sets it. -/
def resolve (base : Bal) : List Op → Bal
  | [] => base
  | .credit d :: rest => resolve (base + d) rest
  | .read :: rest => resolve base rest
  | .setAbs v :: rest => resolve v rest

/-- The values observed at each read, in order. -/
def observations (base : Bal) : List Op → List Bal
  | [] => []
  | .credit d :: rest => observations (base + d) rest
  | .read :: rest => base :: observations base rest
  | .setAbs v :: rest => observations v rest

/-- Two adjacent credits (a read-free window) commute: neither the final balance nor any later
    observation changes when they are reordered. This is the no-false-conflict property that makes
    relative writes safe — concurrent credits in a read-free window are order-insensitive. -/
theorem credit_swap_resolve (base d1 d2 : Bal) (rest : List Op) :
    resolve base (.credit d1 :: .credit d2 :: rest) = resolve base (.credit d2 :: .credit d1 :: rest) := by
  simp only [resolve]; rw [Int.add_assoc, Int.add_assoc, Int.add_comm d1 d2]

theorem credit_swap_observations (base d1 d2 : Bal) (rest : List Op) :
    observations base (.credit d1 :: .credit d2 :: rest) = observations base (.credit d2 :: .credit d1 :: rest) := by
  simp only [observations]; rw [Int.add_assoc, Int.add_assoc, Int.add_comm d1 d2]

/-- **Why the flip is mandatory.** A credit reordered ACROSS a read changes what the read observes:
    before the read it is seen (`5`), after the read it is not (`0`). So a credit after a read cannot
    be treated as a freely-reorderable relative delta — the read must flip the mode to absolute.
    This is the formal statement of "the EVM balance read can't be relative." -/
example : observations 0 [.read, .credit 5] ≠ observations 0 [.credit 5, .read] := by decide

/-- The mode after running a whole op list (left fold of `stepMode`): the tx replaying its
    balance ops in order. -/
def runMode (m : Bool) : List Op → Bool
  | [] => m
  | op :: rest => runMode (stepMode m op) rest

/-- Fold form of `absolute_is_terminal`: once absolute, the mode stays absolute through any suffix. -/
theorem runMode_false : ∀ ops, runMode false ops = false
  | [] => rfl
  | op :: rest => by
      show runMode (stepMode false op) rest = false
      rw [absolute_is_terminal]; exact runMode_false rest

theorem runMode_append (m : Bool) (xs ys : List Op) :
    runMode m (xs ++ ys) = runMode (runMode m xs) ys := by
  induction xs generalizing m with
  | nil => rfl
  | cons x xs ih => simp only [List.cons_append, runMode]; exact ih (stepMode m x)

/-- **Revert preserves the latch.** The GetBalance flip is a `read` (observe, latch absolute) plus
    the absolute WRITE it emits (`setAbs`). Journal revert undoes the write but keeps the read — the
    observation happened, as with `kindTouch`. Dropping the trailing `setAbs` while keeping the
    `read` leaves the mode absolute either way: the kept `read` already latched it, so revert cannot
    re-open the relative window. This is the Go invariant — `tryRelativeCredit` gates on `ts.reads`,
    which `restoreBalanceDelta` does not rewind — so the latch holds across revert with no spec
    carve-out. -/
theorem revert_flip_keeps_latch (m : Bool) (pre : List Op) (v : Bal) :
    runMode m (pre ++ [Op.read, Op.setAbs v]) = false
      ∧ runMode m (pre ++ [Op.read]) = false := by
  rw [runMode_append, runMode_append]
  refine ⟨?_, ?_⟩ <;> simp only [runMode, stepMode] <;> exact runMode_false _

end RelativeMode

/-!
## BAL write representation

The block access list (BAL) was an omission: the spec modelled the READ and VALIDATION side
(dependency validation, lifecycle wipes, relative balance) but not how a write is REPRESENTED in
the BAL. The operating model it must spell out is: there is exactly ONE local write per
(account, path, version) — the single authority — the BAL entry is DERIVED from that write, and
conflict detection is a local compare that FAILS on the version map (OCC). No write carries a
second representation path.

Validation is in-line: a read records the version it resolved, and the version-map OCC
(`validate_sound` / `dependency_validation_sound`) fails execution the moment a committed write
does not match — the reader catches the writer. A separate post-check that re-derives the BAL and
compares it is the SAME reader-catches-writer relation done redundantly after the fact; it is not
the authority, and the scaffolding it needs (seeding a resumed block from block-start history) is
not a correctness requirement of this model.

-/
namespace BAL

/-
  **R8 payload = (value, status); R16 a listed BAL value is immutable.**

  EIP-7928 lists a post-state VALUE per (account, path). The version-map payload is the pair
  `(value, status)`: the listed value, plus the status that discriminates a live cell
  (`ValueChanged`) from a removal (`ValueDeleted`) at the SAME value — a live zero vs a destruct-wipe
  zero. Status is written by execution during a tx's single run (a removal writes removed, a touch
  writes live); the value is what the BAL lists. This folds the #25330 `valStatus` fragment into R8,
  and is the payload R16 reasons about: immutability binds the value, the status re-versions.
-/
abbrev Status := Bool          -- live (true, ValueChanged) vs removed (false, ValueDeleted)
abbrev Payload := Val × Status

/-- **obs extended to the whole payload.** Version-only validation is sound for `(value, status)`
    together — the generic `dependency_validation_sound` at `V := Payload`. An unchanged recorded
    version forces an unchanged value AND status: R8's "one `(value, status)` per version", read side. -/
theorem payload_validation_sound {S : Type}
    (dep : S → Version) (obs : S → Payload) (g : Version → Payload)
    (factors : ∀ s, obs s = g (dep s)) (orig committed : S)
    (hdep : dep orig = dep committed) : obs orig = obs committed :=
  dependency_validation_sound dep obs g factors orig committed hdep

/-- **A status re-version is a new payload, not a value overwrite (R16 exception 3).** A same-value
    status change is a DISTINCT payload — by R8 a new version — while the listed value (`.1`) is
    identical. Exception 3 is exactly this: a status written during the tx's single run leaves the
    value the BAL lists untouched, so it is not an overwrite of a listed seed. -/
theorem status_reversion_is_new_payload (value : Val) (s₁ s₂ : Status) (h : s₁ ≠ s₂) :
    ((value, s₁) : Payload) ≠ (value, s₂) ∧ ((value, s₁) : Payload).1 = ((value, s₂) : Payload).1 := by
  refine ⟨fun heq => h (congrArg Prod.snd heq), rfl⟩

/-- **R16 seed immutability, on the value.** A flush to a listed seed is admissible iff it preserves
    the listed value (`.1`): a matching flush and a status re-version both keep it. -/
def admissibleFlush (seed flush : Payload) : Prop := flush.1 = seed.1

theorem reversion_admissible (value : Val) (s₁ s₂ : Status) :
    admissibleFlush (value, s₁) (value, s₂) := rfl

/-- The falsifiable half: a flush with a DIFFERENT value is INadmissible — on a run-once BAL block
    (R15) it is a divergence from the BAL, so the block is rejected and the seed is never overwritten;
    it is not a stale write the seed absorbs and restores. -/
theorem differing_value_inadmissible (seed flush : Payload) (h : flush.1 ≠ seed.1) :
    ¬ admissibleFlush seed flush := h

end BAL

/-!
## Where value-equality is determined: write side vs read side (validation optimization)

Measured: `ValidateReadSet`'s floor-walk value RE-RESOLUTION
(`liveStorageValue`/`hiddenFromFloor`/`ReadStorageLife`/`cellStore.Descend`) is ~73% of the serial
coordinator at tip. `value_tiebreaker_redundant` already proves the value read is unnecessary for the
VERDICT. What remains is the OPTIMIZATION — "a cell was WRITTEN but its value is UNCHANGED, so don't
re-execute the reader." These lemmas settle, for the two decoupled cases flagged as unclear
(lifecycle wipes; relative balances), whether that value-equality can be decided WITHOUT the floor
walk, and on which side.

Verdicts proved below:
  • Case 1 storage — READ side, O(1): a wipe sends a committed slot to `0`, so a reader is unchanged
    IFF its OWN recorded read was `0`. No descent. (`wipe_storage_unchanged_iff_recorded_zero`)
  • Case 1 fields — WRITE side, complete: the post-destruct field value is a function of the
    destruct's own (mode, revival) witness and the recorded base AT THE SAME field — never a descent.
    So a SELFDESTRUCT/create carrying (mode, revival) is a complete write-side witness.
    (`resolveField_local`, `wipe_field_unchanged_iff_recorded_zero`)
  • Case 2 relative — DEPENDENCY side: a read-free window resolves to `base + Σdeltas`, a function of
    (base, delta multiset); with `credit_swap_resolve` giving order-insensitivity, value-equality is a
    dependency check over the folded deltas — no absolute re-resolution.
    (`resolve_credits`, `relative_value_eq_of_base_and_sum`)
In every case the `cellStore.Descend` floor walk leaves the hot path.
-/
namespace WitnessSide
open Lifecycle RelativeMode

/-- **Case 1, storage — read-side, O(1), no floor walk.** A destruct wipes a committed slot to `0`,
    so a reader's value is unchanged IFF the value it already recorded was `0`. Decided from the
    reader's OWN read record against the wipe constant — no `cellStore.Descend`. -/
theorem wipe_storage_unchanged_iff_recorded_zero (vRead : Val) :
    (resolveStorage vRead true none = vRead) ↔ (vRead = 0) := by
  have h : resolveStorage vRead true none = 0 := rfl
  rw [h]; exact eq_comm

/-- **Case 1, fields — write-side witness is complete.** The post-destruct field value depends only
    on the destruct's own witness (mode, revival) and the recorded base AT THE SAME field — never on
    other fields or a descent. A reader holding its recorded base-field value plus the destruct's
    (mode, revival) witness resolves the value locally, no floor walk. -/
theorem resolveField_local (base base' : Field → Val) (m : Mode) (rev : Field → Option Val) (f : Field)
    (h : base f = base' f) : resolveField base m rev f = resolveField base' m rev f := by
  cases hr : rev f with
  | some v => simp [resolveField, hr]
  | none =>
    cases m with
    | burn => cases f <;> simp [resolveField, hr]
    | preserve => cases f <;> simp [resolveField, hr, h]

/-- **Case 1, fields — the equality, from the witness.** Under a burn with no revival a field wipes
    to `0`, so a field read is unchanged IFF the reader's recorded base was `0` — decided from the
    record and the witness, no re-resolution. -/
theorem wipe_field_unchanged_iff_recorded_zero (base : Field → Val) (f : Field) :
    (resolveField base Mode.burn (fun _ => none) f = base f) ↔ (base f = 0) := by
  have h : resolveField base Mode.burn (fun _ => none) f = 0 := by cases f <;> rfl
  rw [h]; exact eq_comm

/-- Sum of a window of credit deltas (value-side companion to the version dependency). -/
def deltaSum : List Bal → Bal
  | [] => 0
  | d :: rest => d + deltaSum rest

/-- **Case 2 — relative resolves to `base + Σdeltas`.** Over a read-free window the absolute value is
    the base plus the sum of the credit deltas, so it is a FUNCTION of (base, delta multiset). With
    `credit_swap_resolve` for order-insensitivity, value-equality is a dependency check over the
    folded deltas — value-free (a re-run with the same delta sum is not a conflict) — with no absolute
    re-resolution. -/
theorem resolve_credits (base : Bal) (ds : List Bal) :
    resolve base (ds.map Op.credit) = base + deltaSum ds := by
  induction ds generalizing base with
  | nil => simp [resolve, deltaSum]
  | cons d rest ih =>
    show resolve (base + d) (rest.map Op.credit) = base + (d + deltaSum rest)
    rw [ih (base + d), Int.add_assoc]

/-- **Case 2, the verdict.** Equal base and equal folded-delta sum force equal resolved value: the
    dependency (base, Σdeltas) determines the read, so value-equality is a dependency check — no
    absolute re-resolution, and a re-run preserving the delta sum is not a false conflict. -/
theorem relative_value_eq_of_base_and_sum (base base' : Bal) (ds ds' : List Bal)
    (hb : base = base') (hs : deltaSum ds = deltaSum ds') :
    resolve base (ds.map Op.credit) = resolve base' (ds'.map Op.credit) := by
  rw [resolve_credits, resolve_credits, hb, hs]

end WitnessSide

end CellStore
