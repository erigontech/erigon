/-! Visible files in db/state, checked with Lean 4 (core only, no Mathlib).

    lean spec/visiblefiles/VisibleFiles.lean

`CalcVisible`: `calcVisibleFiles` (db/state/dirty_files.go). Dirty files arrive sorted by
`filesItemLess` with no two equal ranges (the btree is keyed by it); each pops the newest
visible files that are proper subsets of it, then is pushed.
- Every visible file is a dirty file (`build_sub`).
- Visible files are strictly sorted, and none is a proper subset of a dirty file
  (`visible_sorted`, `visible_maximal`). These need only the input order.
- Visible files never overlap (`build_desc`) only if each dirty file has start ≤ end
  (scanDirtyFiles drops start > end) and any two dirty files are nested or disjoint
  (`Laminar`). Nothing in the Go checks `Laminar`: merges keep it only by aligning to
  power-of-two step spans and clipping to visible files (merge.go), and a partly
  overlapping dirty file makes two overlapping files visible (the third `example`).
The filters before the loop (toTxNum, canDelete, accessors, checker) drop input files
and keep every hypothesis, so the theorems hold for the files that pass them: a visible
file may be a proper subset of a dirty file that failed a filter (a merged file
whose index is not built yet).

`Readers`: a live reader's files are never closed or deleted (db/state/aggregator.go:
acquireVisibleFiles, releaseVisibleFiles, recalcVisibleFiles, reclaimRetiredLocked, Pin).
Generations 0..cur are published bundles; `cur` is `a.visible`. A reader pins with
Load, refcnt.Add(1), re-Load, and releases and retries on a mismatch. `Pin` and
`AggregatorFilesPin.BeginFilesRo` add a holder to a generation the caller already holds.
A file removed from dirty files is retired with the generation current at removal and
closed once `oldestVisible` walks past it. Steps fire in any order, so every
reader/writer interleaving is covered. Assumed, not modeled: a removed `FilesItem` never
comes back and is retired once (retire skips items no longer in dirty files); no file
is closed outside reclaim (DirtyFiles.CloseIf/CloseItems close directly).

`TestCalcVisibleFilesLean` (db/state/dirty_files_test.go) checks the `CalcVisible`
theorems on the real `calcVisibleFiles`; `FuzzAggregatorModel` checks the visible files
and the `Readers` theorem on a running aggregator. -/

namespace CalcVisible

structure F where
  s : Nat
  e : Nat
deriving DecidableEq, Repr

/-- `isProperSubsetOf` -/
def F.sub (i j : F) : Bool :=
  decide (j.s ≤ i.s) && decide (i.e ≤ j.e) && (i.s != j.s || i.e != j.e)

/-- pop the newest visible files while they are proper subsets of `x` -/
def popSubs (x : F) : List F → List F
  | [] => []
  | v :: vs => if v.sub x then popSubs x vs else v :: vs

/-- visible files, newest first -/
def build : List F → List F → List F
  | acc, [] => acc
  | acc, x :: xs => build (x :: popSubs x acc) xs

def visible (dirty : List F) : List F := (build [] dirty).reverse

-- merge: the covering file replaces its parts
example : visible [⟨0,2⟩, ⟨2,4⟩, ⟨0,4⟩] = [⟨0,4⟩] := by decide
-- a gap stays (the Go only warns)
example : visible [⟨0,2⟩, ⟨4,6⟩] = [⟨0,2⟩, ⟨4,6⟩] := by decide
-- partly overlapping dirty files are both visible: `Laminar` below rules this out
example : visible [⟨0,4⟩, ⟨2,6⟩] = [⟨0,4⟩, ⟨2,6⟩] := by decide
-- an empty range under a file is popped like any proper subset
example : visible [⟨2,2⟩, ⟨0,4⟩] = [⟨0,4⟩] := by decide

/-! ## Preconditions -/
/-- scanDirtyFiles drops start > end -/
def Valid (f : F) : Prop := f.s ≤ f.e
/-- `filesItemLess`, strict: the btree keeps one file per range -/
def Before (a b : F) : Prop := a.e < b.e ∨ (a.e = b.e ∧ b.s < a.s)
/-- any two dirty files are nested or disjoint; the Go never checks it -/
def Laminar (a b : F) : Prop :=
  a.e ≤ b.s ∨ b.e ≤ a.s ∨ (b.s ≤ a.s ∧ a.e ≤ b.e) ∨ (a.s ≤ b.s ∧ b.e ≤ a.e)

/-- newest first, each file ends where-or-before the newer one starts -/
def Desc : List F → Prop
  | a :: b :: rest => b.e ≤ a.s ∧ Desc (b :: rest)
  | _ => True

theorem desc_tail {a : F} {t : List F} (h : Desc (a :: t)) : Desc t := by
  cases t with
  | nil => trivial
  | cons b r => exact h.2

theorem popSubs_mem {x f : F} : ∀ {acc : List F}, f ∈ popSubs x acc → f ∈ acc
  | [], h => h
  | v :: vs, h => by
    unfold popSubs at h
    split at h
    · exact List.mem_cons_of_mem _ (popSubs_mem h)
    · exact h

theorem popSubs_desc {x : F} : ∀ {acc : List F}, Desc acc → Desc (popSubs x acc)
  | [], _ => trivial
  | v :: vs, h => by
    unfold popSubs
    split
    · exact popSubs_desc (desc_tail h)
    · exact h

/-- the top survivor is not a subset of `x` -/
theorem popSubs_head {x : F} : ∀ {acc : List F} {v : F} {r : List F},
    popSubs x acc = v :: r → v.sub x = false
  | [], _, _, h => by simp [popSubs] at h
  | w :: ws, v, r, h => by
    unfold popSubs at h
    split at h
    · exact popSubs_head h
    · rename_i hn; injection h with h1; subst h1; simpa using hn

/-- the one real lemma: a survivor older than `x` ends where-or-before `x` starts -/
theorem survivor_before {v x : F} (_hv : Valid v) (hx : Valid x) (hb : Before v x)
    (hl : Laminar v x) (hn : v.sub x = false) : v.e ≤ x.s := by
  simp only [F.sub, Bool.and_eq_false_iff, decide_eq_false_iff_not,
    Bool.or_eq_false_iff, bne_eq_false_iff_eq] at hn
  unfold Valid at hx; unfold Before at hb; unfold Laminar at hl
  omega

/-- Visible files never overlap and come out sorted. -/
theorem build_desc : ∀ (xs acc : List F),
    (∀ f ∈ acc, Valid f) → (∀ f ∈ xs, Valid f) →
    Desc acc →
    (∀ v ∈ acc, ∀ x ∈ xs, Before v x ∧ Laminar v x) →
    xs.Pairwise (fun a b => Before a b ∧ Laminar a b) →
    Desc (build acc xs)
  | [], _, _, _, hd, _, _ => hd
  | x :: xs, acc, hva, hvx, hd, hacc, hp => by
    simp only [build]
    have hx : Valid x := hvx x (List.mem_cons_self ..)
    have hp' := List.pairwise_cons.mp hp
    apply build_desc xs
    · intro f hf
      cases List.mem_cons.mp hf with
      | inl h => exact h ▸ hx
      | inr h => exact hva f (popSubs_mem h)
    · intro f hf; exact hvx f (List.mem_cons_of_mem _ hf)
    · have hpd := popSubs_desc (x := x) hd
      revert hpd
      cases h : popSubs x acc with
      | nil => intro _; trivial
      | cons v r =>
        intro hpd
        have hvm : v ∈ acc := popSubs_mem (h ▸ List.mem_cons_self ..)
        have ⟨hb, hl⟩ := hacc v hvm x (List.mem_cons_self ..)
        exact ⟨survivor_before (hva v hvm) hx hb hl (popSubs_head h), hpd⟩
    · intro v hv y hy
      cases List.mem_cons.mp hv with
      | inl h => exact h ▸ hp'.1 y hy
      | inr h => exact hacc v (popSubs_mem h) y (List.mem_cons_of_mem _ hy)
    · exact hp'.2

/-- Every visible file is a dirty file. -/
theorem build_sub : ∀ (xs acc : List F) (f : F), f ∈ build acc xs → f ∈ acc ∨ f ∈ xs
  | [], _, _, h => .inl h
  | x :: xs, acc, f, h => by
    simp only [build] at h
    rcases build_sub xs _ f h with h | h
    · rcases List.mem_cons.mp h with h | h
      · exact .inr (h ▸ List.mem_cons_self ..)
      · exact .inl (popSubs_mem h)
    · exact .inr (List.mem_cons_of_mem _ h)

/-! ## Sorted and maximal: these need only the input order, not `Laminar` -/

/-- `a` newer than `b` on the stack: starts and ends both grow -/
def Inc (a b : F) : Prop := b.s < a.s ∧ b.e < a.e

/-- a file older than `x` and not a proper subset of it starts and ends before `x` -/
theorem not_sub_inc {v x : F} (hb : Before v x) (hn : v.sub x = false) : Inc x v := by
  simp only [F.sub, Bool.and_eq_false_iff, decide_eq_false_iff_not,
    Bool.or_eq_false_iff, bne_eq_false_iff_eq] at hn
  unfold Before at hb; unfold Inc
  omega

/-- no survivor of `popSubs x` is a proper subset of `x` -/
theorem popSubs_not_sub {x : F} : ∀ {acc : List F}, acc.Pairwise Inc →
    (∀ v ∈ acc, Before v x) → ∀ v ∈ popSubs x acc, v.sub x = false
  | [], _, _, v, h => by simp [popSubs] at h
  | w :: ws, hp, hb, v, hv => by
    unfold popSubs at hv
    split at hv
    · exact popSubs_not_sub (List.pairwise_cons.mp hp).2
        (fun u hu => hb u (List.mem_cons_of_mem _ hu)) v hv
    · rename_i hw
      have hw : w.sub x = false := by simpa using hw
      rcases List.mem_cons.mp hv with h | h
      · exact h ▸ hw
      · have ⟨h1, h2⟩ := (List.pairwise_cons.mp hp).1 v h
        have ⟨h3, h4⟩ := not_sub_inc (hb w (List.mem_cons_self ..)) hw
        simp only [F.sub, Bool.and_eq_false_iff, decide_eq_false_iff_not]
        omega

theorem popSubs_pairwise {x : F} : ∀ {acc : List F}, acc.Pairwise Inc → (popSubs x acc).Pairwise Inc
  | [], _ => List.Pairwise.nil
  | v :: vs, h => by
    unfold popSubs
    split
    · exact popSubs_pairwise (List.pairwise_cons.mp h).2
    · exact h

/-- Visible files are maximal and strictly sorted. `done` are the dirty files already
pushed: no visible file is a proper subset of any dirty file. -/
theorem build_max : ∀ (xs acc done : List F),
    xs.Pairwise Before →
    (∀ v ∈ acc, ∀ x ∈ xs, Before v x) →
    (∀ y ∈ done, ∀ x ∈ xs, Before y x) →
    acc.Pairwise Inc →
    (∀ v ∈ acc, ∀ y ∈ done, v.sub y = false) →
    (build acc xs).Pairwise Inc ∧ ∀ v ∈ build acc xs, ∀ y ∈ done ++ xs, v.sub y = false
  | [], acc, done, _, _, _, hi, hm => ⟨hi, by simpa [build] using hm⟩
  | x :: xs, acc, done, hp, hacc, hdone, hi, hm => by
    simp only [build]
    have hp' := List.pairwise_cons.mp hp
    have hbx : ∀ v ∈ acc, Before v x := fun v hv => hacc v hv x (List.mem_cons_self ..)
    have hns := popSubs_not_sub hi hbx
    have ⟨hi', hm'⟩ := build_max xs (x :: popSubs x acc) (x :: done) hp'.2
      (fun v hv y hy => by
        rcases List.mem_cons.mp hv with h | h
        · exact h ▸ hp'.1 y hy
        · exact hacc v (popSubs_mem h) y (List.mem_cons_of_mem _ hy))
      (fun v hv y hy => by
        rcases List.mem_cons.mp hv with h | h
        · exact h ▸ hp'.1 y hy
        · exact hdone v h y (List.mem_cons_of_mem _ hy))
      (List.pairwise_cons.mpr ⟨fun v hv => not_sub_inc (hbx v (popSubs_mem hv)) (hns v hv),
        popSubs_pairwise hi⟩)
      (fun v hv y hy => by
        rcases List.mem_cons.mp hv with h | h
        · subst h
          rcases List.mem_cons.mp hy with h | h
          · subst h; simp [F.sub]
          · have hb := hdone y h v (List.mem_cons_self ..)
            simp only [F.sub, Bool.and_eq_false_iff, decide_eq_false_iff_not]
            unfold Before at hb; omega
        · rcases List.mem_cons.mp hy with h' | h'
          · exact h' ▸ hns v h
          · exact hm v (popSubs_mem h) y h')
    refine ⟨hi', fun v hv y hy => hm' v hv y ?_⟩
    simp only [List.mem_append, List.mem_cons] at hy ⊢
    rcases hy with h | h | h
    · exact .inl (.inr h)
    · exact .inl (.inl h)
    · exact .inr h

/-- No visible file is a proper subset of a dirty file. -/
theorem visible_maximal {xs : List F} (hp : xs.Pairwise Before) :
    ∀ v ∈ visible xs, ∀ x ∈ xs, v.sub x = false := by
  intro v hv x hx
  have := (build_max xs [] [] hp (by simp) (by simp) .nil (by simp)).2
  exact this v (List.mem_reverse.mp hv) x (by simpa using hx)

/-- Visible files are strictly sorted by start and by end, so by `filesItemLess` too. -/
theorem visible_sorted {xs : List F} (hp : xs.Pairwise Before) :
    (visible xs).Pairwise (fun a b => a.s < b.s ∧ a.e < b.e) :=
  List.pairwise_reverse.mpr (build_max xs [] [] hp (by simp) (by simp) .nil (by simp)).1

end CalcVisible

namespace Readers

structure S where
  cur       : Nat
  oldest    : Nat                -- a.oldestVisible
  files     : Nat → List Nat     -- visible files of each generation
  retiredIn : Nat → Option Nat   -- none: still a dirty file
  refcnt    : Nat → Nat          -- pinned readers, including not-yet-checked ones
  active    : Nat → Nat          -- readers that passed the re-Load

def upd {α} (h : Nat → α) (g : Nat) (v : α) : Nat → α := fun x => if x = g then v else h x

def S.closed (s : S) (f : Nat) : Prop := ∃ r, s.retiredIn f = some r ∧ r < s.oldest

def init : S := ⟨0, 0, fun _ => [], fun _ => none, fun _ => 0, fun _ => 0⟩

inductive Step : S → S → Prop
  /-- merge/prune drops `f` from dirty files -/
  | remove (s f) (h : s.retiredIn f = none) :
      Step s { s with retiredIn := upd s.retiredIn f (some s.cur) }
  /-- recalcVisibleFiles: any dirty files become generation cur+1 -/
  | publish (s) (L : List Nat) (h : ∀ f ∈ L, s.retiredIn f = none) :
      Step s { s with cur := s.cur + 1, files := upd s.files (s.cur + 1) L }
  /-- Load + refcnt.Add(1); the Load may already be stale -/
  | pin (s g) (h : g ≤ s.cur) :
      Step s { s with refcnt := upd s.refcnt g (s.refcnt g + 1) }
  /-- re-Load still sees g: the reader starts -/
  | checkOk (s g) (hp : s.active g < s.refcnt g) (hc : g = s.cur) :
      Step s { s with active := upd s.active g (s.active g + 1) }
  /-- re-Load sees a newer generation: release and retry -/
  | checkFail (s g) (hp : s.active g < s.refcnt g) (hc : g ≠ s.cur) :
      Step s { s with refcnt := upd s.refcnt g (s.refcnt g - 1) }
  /-- Pin, AggregatorFilesPin.BeginFilesRo: a holder of g adds a holder, no re-Load -/
  | hold (s g) (ha : 0 < s.active g) :
      Step s { s with active := upd s.active g (s.active g + 1),
                      refcnt := upd s.refcnt g (s.refcnt g + 1) }
  /-- RoTx.Close, AggregatorFilesPin.Close -/
  | close (s g) (ha : 0 < s.active g) :
      Step s { s with active := upd s.active g (s.active g - 1),
                      refcnt := upd s.refcnt g (s.refcnt g - 1) }
  /-- one iteration of reclaimRetiredLocked -/
  | reclaim (s) (h1 : s.oldest < s.cur) (h2 : s.refcnt s.oldest = 0) :
      Step s { s with oldest := s.oldest + 1 }

inductive Reachable : S → Prop
  | init : Reachable init
  | step {s t} : Reachable s → Step s t → Reachable t

structure RInv (s : S) : Prop where
  oldest_le : s.oldest ≤ s.cur
  counts    : ∀ g, s.active g ≤ s.refcnt g
  active_ok : ∀ g, 0 < s.active g → s.oldest ≤ g
  future    : ∀ g, s.cur < g → s.files g = []
  retired   : ∀ g f r, f ∈ s.files g → s.retiredIn f = some r → g ≤ r

theorem inv_step {s t : S} (i : RInv s) (hs : Step s t) : RInv t := by
  obtain ⟨i1, i2, i3, i4, i5⟩ := i
  cases hs with
  | remove f h =>
    refine ⟨i1, i2, i3, i4, fun g x r hx hr => ?_⟩
    by_cases hxf : x = f
    · subst hxf; simp [upd] at hr; subst hr
      exact Nat.not_lt.mp fun hlt => by simp [i4 g hlt] at hx
    · simp [upd, hxf] at hr; exact i5 g x r hx hr
  | publish L h =>
    refine ⟨by simp; omega, i2, i3, fun g hg => ?_, fun g f r hf hr => ?_⟩
    · simp only at hg; simp [upd, show g ≠ s.cur + 1 by omega, i4 g (by omega)]
    · by_cases hg : g = s.cur + 1
      · subst hg; simp [upd] at hf; simp [h f hf] at hr
      · simp [upd, hg] at hf; exact i5 g f r hf hr
  | pin g h =>
    refine ⟨i1, fun x => ?_, i3, i4, i5⟩
    have := i2 x; by_cases hx : x = g
    · subst hx; simp [upd]; omega
    · simp [upd, hx]; omega
  | checkOk g hp hc =>
    refine ⟨i1, fun x => ?_, fun x hx' => ?_, i4, i5⟩
    · have := i2 x; by_cases hx : x = g
      · subst hx; simp [upd]; omega
      · simp [upd, hx]; omega
    · by_cases hx : x = g
      · subst hx; simp only; omega
      · simp [upd, hx] at hx'; exact i3 x hx'
  | checkFail g hp hc =>
    refine ⟨i1, fun x => ?_, i3, i4, i5⟩
    have := i2 x; by_cases hx : x = g
    · subst hx; simp [upd]; omega
    · simp [upd, hx]; omega
  | hold g ha =>
    refine ⟨i1, fun x => ?_, fun x hx' => ?_, i4, i5⟩
    · have := i2 x; by_cases hx : x = g
      · subst hx; simp [upd]; omega
      · simp [upd, hx]; omega
    · by_cases hx : x = g
      · subst hx; exact i3 x ha
      · simp [upd, hx] at hx'; exact i3 x hx'
  | close g ha =>
    refine ⟨i1, fun x => ?_, fun x hx' => ?_, i4, i5⟩
    · have := i2 x; by_cases hx : x = g
      · subst hx; simp [upd]; omega
      · simp [upd, hx]; omega
    · by_cases hx : x = g
      · subst hx; simp [upd] at hx'; exact i3 x (by omega)
      · simp [upd, hx] at hx'; exact i3 x hx'
  | reclaim h1 h2 =>
    refine ⟨by simp; omega, i2, fun g hg => ?_, i4, i5⟩
    simp only at hg ⊢
    have := i3 g hg; have := i2 g
    have : g ≠ s.oldest := fun he => by subst he; omega
    omega

theorem inv_reachable {s : S} (h : Reachable s) : RInv s := by
  induction h with
  | init => exact ⟨Nat.le_refl _, by simp [init], by simp [init], by simp [init], by simp [init]⟩
  | step _ hs ih => exact inv_step ih hs

/-- No file of a live reader's generation is ever closed or deleted. -/
theorem reader_files_alive {s : S} (h : Reachable s) {g f : Nat}
    (ha : 0 < s.active g) (hf : f ∈ s.files g) : ¬ s.closed f := by
  have i := inv_reachable h
  intro ⟨r, hr, hlt⟩
  have := i.active_ok g ha; have := i.retired g f r hf hr
  omega

end Readers
