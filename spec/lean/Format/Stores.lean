/-
  Format: the two stores a key lives in, and the move from one to the other.

  `Layers` says how a stack of answers resolves. This file says what the stack
  is made of, because the two halves are not the same shape.

  **The writable store keys by step.** A domain's values table is keyed
  `^step || key`, so one key has a row per step it was written in, newest step
  first. The rows are not a history a read may walk: a read answers from the
  newest row at or above the floor - the first step the files do not cover -
  and the rows below that floor are superseded, present and answering nothing.

  **A file keys by range.** One entry per key per range the file covers. So
  publishing is not a copy: the rows of a range fold into one entry, and only
  the newest of them survives. That fold is why an unwind cannot reach into a
  published range - not a policy, a property of the format.

  **The move has to preserve the answer.** Before the publish, a read is served
  by the rows; after it, by the entry and a raised floor. Those two have to say
  the same thing, and the case that breaks it is a delete: a tombstone left out
  of the file lets the layer beneath answer, which is the deletion undone.
-/

import Format.Layers

namespace Format

/-- What the writable store holds for one key: one answer per step it was
    written in. The `Nat` is the step. -/
abbrev Rows := List (Nat × Said)

/-- What the files hold for one key: one answer per range, newest first. The
    `Nat` is the step the range ends at. -/
abbrev Entries := List (Nat × Said)

/-- The rows a read may see: those at or above the floor. A row below it is in
    the table and answers nothing, because a file covers its step. -/
def answering (floor : Nat) (rows : Rows) : Layers :=
  (rows.filter (fun row => decide (floor ≤ row.1))).map Prod.snd

/-- The stack a read resolves: the rows that still answer, then the files. -/
def stack (floor : Nat) (rows : Rows) (entries : Entries) : Layers :=
  answering floor rows ++ entries.map Prod.snd

def answer (floor : Nat) (rows : Rows) (entries : Entries) : Said :=
  resolve (stack floor rows entries)

/-- **A row below the floor does not answer.** Its step is covered by a file,
    so the read is served from there however the row reads. -/
theorem a_row_below_the_floor_does_not_answer
    (floor step : Nat) (said : Said) (rows : Rows) (entries : Entries)
    (hbelow : step < floor) :
    answer floor ((step, said) :: rows) entries = answer floor rows entries := by
  have : ¬ (floor ≤ step) := by omega
  simp [answer, stack, answering, this]

/-- **A row at or above the floor does answer.** The converse, so the floor
    cannot be read as "the table is stale": above it the table is the top
    layer and decides. -/
theorem a_row_at_the_floor_answers
    (floor : Nat) (said : Said) (rows : Rows) (entries : Entries)
    (hheld : said ≠ Said.nothing) :
    answer floor ((floor, said) :: rows) entries = said := by
  cases said <;> simp_all [answer, stack, answering, resolve]

/-- What a file entry carries for a range: the newest row of that range. -/
def collate (upto : Nat) (rows : Rows) : Said :=
  resolve ((rows.filter (fun row => decide (row.1 ≤ upto))).map Prod.snd)

/-- **Publishing a step preserves what the stack answers.** The entry carries
    what the rows said and the floor rises past them, so the read that was
    served by the table is served by the file with the same answer. -/
theorem publishing_a_step_preserves_the_answer
    (step : Nat) (said : Said) (entries : Entries) :
    answer (step + 1) [(step, said)] ((step, collate step [(step, said)]) :: entries)
      = answer step [(step, said)] entries := by
  cases said <;> simp [answer, stack, answering, collate, resolve]

/-- **A delete has to cross into the file.** Leaving a tombstone out of the
    entry lets the layer beneath answer - the one case where a file must carry
    a key it holds no value for. -/
theorem a_tombstone_left_out_of_the_file_undoes_the_delete
    (step older : Nat) (below : Said) (entries : Entries)
    (hbelow : below ≠ Said.nothing) :
    answer (step + 1) [(step, Said.tombstone)] ((older, below) :: entries) = below ∧
    answer (step + 1) [(step, Said.tombstone)]
      ((step, Said.tombstone) :: (older, below) :: entries) = Said.tombstone := by
  cases below <;> simp_all [answer, stack, answering, resolve]

/-- **Publishing keeps only the newest row of its range.** Several rows fold
    into one entry, so what the older ones said is not in the file. -/
theorem publishing_keeps_only_the_newest_row :
    ∃ (rows : Rows) (older : Said),
      collate 1 rows = Said.record ∧ older ≠ Said.record ∧ older ∈ rows.map Prod.snd := by
  exact ⟨[(1, Said.record), (0, Said.tombstone)], Said.tombstone, by decide, by decide, by decide⟩

/-- An unwind drops the rows above its target. -/
def unwind (target : Nat) (rows : Rows) : Rows :=
  rows.filter (fun row => decide (row.1 < target))

theorem unwound_rows_inside_a_published_range_answer_nothing
    (target floor : Nat) (rows : Rows) (hinside : target ≤ floor) :
    answering floor (unwind target rows) = [] := by
  induction rows with
  | nil => simp [answering, unwind]
  | cons row rest ih =>
    by_cases habove : row.1 < target
    · have : ¬ (floor ≤ row.1) := by omega
      simp [answering, unwind, habove, this] at *
      simpa using ih
    · simp [answering, unwind, habove] at *
      simpa using ih

/-- **An unwind cannot reach into a published range.** Dropping rows is all an
    unwind does to the table, and every row it leaves inside the range is below
    the floor, so the entry still answers. Reaching further needs the range
    rebuilt, not rows removed. -/
theorem an_unwind_cannot_reach_a_published_range
    (target step : Nat) (said : Said) (rows : Rows) (entries : Entries)
    (hinside : target ≤ step + 1) (hheld : said ≠ Said.nothing) :
    answer (step + 1) (unwind target rows) ((step, said) :: entries) = said := by
  have hnone := unwound_rows_inside_a_published_range_answer_nothing target (step + 1) rows hinside
  cases said <;> simp_all [answer, stack, resolve]

end Format
