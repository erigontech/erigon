/-
  Format: what a stored file says, and what a reader may conclude from it.

  The archival modules talk about whether a node holds a range; `Coordinates`
  says where the writable store hands over to published files. Neither says
  what a file's *contents* mean, and that is a third subject: a domain stores a
  delete as a zero-length value, files are read as a stack with the newest
  first, and a commitment record claims children that some layer of that stack
  must supply. Three separate facts, and every one of them has been read wrongly
  in code at least once.

  This file is deliberately standalone. It is not yet cited by the traceability
  table, because its first job is to say what a reproduction should assert.

  **A tombstone is data.** `len(value) == 0` is how a delete is written, so a
  layer holding one has *answered*. Treating it as absence sends the read down
  to an older layer that still has the value, which is the deletion undone.

  **A claim is a statement about the store, not a cache of it.** A commitment
  record carries a hash per child nibble. The hash asserts that a record exists
  at that child path — so a reader finding nothing there, or finding a
  tombstone, has found a disagreement rather than an empty subtree. Accepting
  either would recompute the parent over a child it does not have while the
  stored hash still claims one: wrong roots instead of a loud error.

  **A delta belongs to the layer beneath it.** A file emitted over another
  holds only what its compute found to differ. "Differ from what" is the whole
  question: a key omitted because it matches some baseline further down is
  answered by whatever the layer immediately beneath holds, which is a
  different point in time whenever that layer was itself emitted as a delta.
-/

namespace Format

/-- What one layer says about one key. `tombstone` is a zero-length value, the
    way a domain records a delete; `nothing` is the layer not carrying the key
    at all. The distinction is the whole of this file. -/
inductive Said where
  | record
  | tombstone
  | nothing
deriving DecidableEq, Repr

/-- A store as a read sees it: its layers, newest first. -/
abbrev Layers := List Said

/-- A read takes the first layer that says anything. Only `nothing` descends. -/
def resolve : Layers → Said
  | [] => Said.nothing
  | Said.nothing :: rest => resolve rest
  | said :: _ => said

/-- **A tombstone answers; it does not descend.** -/
theorem a_tombstone_stops_the_descent (rest : Layers) :
    resolve (Said.tombstone :: rest) = Said.tombstone := by
  simp [resolve]

/-- **Only absence descends.** The converse of the above, so the two readings
    cannot be collapsed: a layer that says nothing is the only one a read looks
    past. -/
theorem only_absence_descends (rest : Layers) :
    resolve (Said.nothing :: rest) = resolve rest := by
  simp [resolve]

/-- **A tombstone hides a record beneath it, and that is its purpose.** Stated
    so a reproduction does not read the shadowing as the defect: a top layer
    tombstone over a lower layer record is a deletion working. -/
theorem a_tombstone_hides_a_record_beneath_it :
    resolve [Said.tombstone, Said.record] = Said.tombstone ∧
    resolve [Said.nothing, Said.record] = Said.record := by decide

/-- The children one record claims, as the answers a read gets for them. A
    claim is a hash in the parent, so each must be met by a record. -/
def honoured (answers : List Said) : Bool :=
  answers.all (fun s => decide (s = Said.record))

/-- **A claim is broken by a tombstone exactly as it is by absence.** Both say
    the parent disagrees with the store, so neither may be accepted; the
    remedies differ but the fault is one. -/
theorem both_ways_a_claim_breaks :
    honoured [Said.record, Said.tombstone] = false ∧
    honoured [Said.record, Said.nothing] = false ∧
    honoured [Said.record, Said.record] = true := by decide

/-- **The top layer alone decides whether a claim holds.** Same key, same lower
    layer: a tombstone above breaks the parent's claim, absence above honours
    it. So a broken claim is a question about which layer supplied the answer,
    and a reproduction must name that layer rather than the key. -/
theorem the_top_layer_alone_decides_a_claim :
    honoured [resolve [Said.tombstone, Said.record]] = false ∧
    honoured [resolve [Said.nothing, Said.record]] = true := by decide

/-- What an emitted layer carries for one key: its value at its own horizon,
    unless that equals the value it measured against, in which case it carries
    nothing and the layer beneath answers. -/
def emit (atHorizon against : Said) : Said :=
  if atHorizon = against then Said.nothing else atHorizon

/-- **A delta measured against anything but the layer beneath answers a past
    value.** Omitting a key because it matches a baseline leaves the read to
    the layer immediately below, whose value is the baseline's only when that
    layer is the state at this one's start. -/
theorem a_delta_against_a_baseline_answers_a_past_value :
    ∃ atHorizon below baseline : Said,
      resolve [emit atHorizon baseline, below] ≠ atHorizon ∧
      resolve [emit atHorizon below, below] = atHorizon := by
  exact ⟨Said.record, Said.tombstone, Said.record, by decide, by decide⟩

/-- **Measuring against the layer beneath is right for every value the layer
    holds.** The converse, so the rule cannot be met by choosing a different
    baseline: there is one correct layer to measure against and it is the one a
    read consults next. The hypothesis is the next rule's subject. -/
theorem measuring_against_the_layer_beneath_answers_the_horizon
    (atHorizon below : Said) (hheld : atHorizon ≠ Said.nothing) :
    resolve [emit atHorizon below, below] = atHorizon := by
  cases atHorizon <;> cases below <;> simp_all [emit, resolve]

/-- **A layer cannot say "not here" by omitting the key.** Where its value at
    its own horizon is absence, omission leaves the read to the layer beneath,
    which still holds the value — so absence has to be written, as a tombstone.
    This is the one case where a layer carries a key it does not hold, and
    forgetting it is a deletion silently undone. -/
theorem absence_at_the_horizon_cannot_be_written_by_omission
    (below : Said) (hbelow : below ≠ Said.nothing) :
    resolve [emit Said.nothing below, below] = below ∧
    resolve [Said.tombstone, below] = Said.tombstone := by
  refine ⟨?_, by simp [resolve]⟩
  cases below <;> simp_all [emit, resolve]

end Format
