# TLA+ specs

Lean states what a predicate decides. These specs state what states are
reachable and in what order, which is the half Lean cannot express: there is no
"eventually" in a decision function, and no way to say "no reachable state has a
wait with no exit". Crash and restart are ordinary actions here, so the
interleavings a restart produces are explored rather than soaked for.

## Where a module comes from

[`../PROPERTIES.md`](../PROPERTIES.md) states what the system must guarantee and
names, per property, the entities a model has to carry to express it. A module
exists because a property needs it. One with no property behind it has nothing to
answer and will rot the way an unexercised claim does.

## Naming

A module is named for the entity whose states it covers and the question it
answers, never "lifecycle": a file has one, so does a namespace, a dependency, a
(type, range) and the manifest, so the word picks out a shape rather than a
subject. `FirstManifestPublish` covers per-file import states because the
question — whether the first advertisement is ever made — is answered by them.

The shape repeats, and so does the property. "Every entry has an exit" is
`GateAlwaysDecides` here; it is also what a (type, range) needs when it becomes
visible, what a namespace needs when it is torn down, and what a name removed
locally needs when nothing can refetch it. Each of those is a module worth
having, and each will want that same property under a different name.

What has states here and is not yet modelled: the namespace teardown order
(refusal recorded, offer withdrawn, writing stopped, files gone), a dependency
resolved as held / fetched / produced, visibility entry and exit per
(type, range), and anything about the archive — belief against residency,
leases, the retention frontier.

## What is modelled

`FirstManifestPublish.tla` — the storage file lifecycle as the sweep driver
(`node/components/storage/lifecycle/driver.go`) and the first-publish gate
(`node/components/storage/initial_validation_watcher.go`) run it.

- Declared → Downloaded → Indexed → Advertisable. The in-progress states the Go
  enum carries are collapsed: a sweep dispatches a handler and sees its outcome,
  so nothing observes the file in between.
- The three handler outcomes — success, failure, pause — with their different
  effects on the failure counter, the quarantine and the pause record.
- A restart keeps the persisted flags and loses the in-memory maps, so an
  Indexed file returns as Downloaded and the gate starts waiting again.
- The gate's exits, with the pause exit behind `StuckPauseFix`.

`FirstManifestPublish_Defect_NoPauseExit.cfg` sets `StuckPauseFix = FALSE`, which is the
gate before that exit existed. TLC reports a `GateAlwaysDecides` violation there
— the defect `0944e080b8` fixed, as a counterexample in a second rather than a
16-hour soak and a 45G reproducer.

A config named `<Module>_Defect_<what>.cfg` is one the model must keep refusing,
so a violation is its pass. Break the fix and that config starts passing, which
fails `make tla`: the fix stays proven rather than asserted.

`OwedRangeSettles.tla` — the governed set of ranges as the prune point and the
two tips move it, which is what P6's two edges need.

- The governed set is derived from chain position and the prune point, never
  carried. A range therefore cannot stop being expected by ceasing to be held,
  which is the whole content of the top edge.
- Coverage is derived the same way, as the lowest governed range the node does
  not hold. Both markers only rise; coverage is the one quantity an unwind moves
  backwards, so carrying it as a third marker would mean an unwind had to
  remember to lower it.
- An unwind is a perturbation the node suffers rather than work it owes, so it
  is not fair. The recovery is the actions, and there are two: below the
  boundary only the network can answer, inside the span the replay produces it.
  `Rebuild` restores every in-span range in one step, because re-execution
  recovers a set and cannot replay a span while skipping one range inside it.
- The exit is a standing re-evaluation, not an effect of the step that moved
  the floor. Whether a range is withdrawable depends on what else is going on,
  so the question has to be asked again rather than answered once as the floor
  goes by.

This is the retention set. A cache set sits beside it - available while an
operation needs it, discardable afterwards - and none of it is modelled here.
A cache member is not owed, not advertised, and its eviction is not a gap, so
folding it into a derived governed set would make correct eviction read as a
range gone missing. Its sizing is a requirement we have stated and not built: a
minimum equal to the disk reservation temporary operations need, plus a
user-defined excess available for general use. The minimum is computed from what
an operation requires rather than chosen, so a configuration below it does not
shrink the cache - it makes recovery impossible.

Two of its three arms are anchored in code. `WithholdCutRange` is the
withholding fix, and `SweepKeepsOwed` is what
`TestSweep_KeepsDeclaredEntryNotYetOnDisk` pins. `PruneExit` is not: no exit for
a range that falls below the floor exists in Go, and the prune point is not a
concept the code names. So the TRUE arm in the main config is a requirement the
model states rather than behaviour it describes, and
`OwedRangeSettles_Defect_NoPruneExit` is today's code rather than a defect
already fixed. Both still have to keep their verdicts, so the inversion costs
nothing and the gap is now concrete instead of a sentence in a property
document.

`OwedRangeSettles_Defect_MergeRebuildsCutName` is the worst open defect as a
counterexample, and splitting the recovery into its two arms is what makes it
bite for the right reason. The unwind's boundary falls inside one range, so that
range starts below it and the replay never reaches its start: the network is its
only arm. Every range above it is wholly in the span and `Rebuild` restores them.
With the name rebuilt from other pieces the bytes cannot match, so the straddler
has one arm and it is broken, and it stays owed while the ranges either side of
it recover. Before the split the model said no arm could answer, which overstated
a real defect.

## What writing it changed

Two things were wrong in the first draft, and TLC found both.

**A pause modelled as one outcome a handler might pick hides the defect.** With
the three outcomes drawn freshly each sweep, weak fairness obliges the handler
to eventually pick a different one, and the saturated pause counter makes the
pause arm a stuttering step — not a step at all. The no-fix model passed. A
pause is not a coin flip: it reports state that is not coming, so it is a
property of the file, which is what `wedged` now carries.

**An action with no modelled cause says nothing about the system.** The first
draft had `ChangeSet` as a free action: it cleared the driver's three per-file
records at any moment, for any file, leaving `state` unchanged. TLC drove
fail/clear/fail/clear until the quarantine threshold was unreachable and even
the fixed gate waited forever. That counterexample was about the model.

Every notify in the inventory is guarded by the change having actually happened
— `AdvanceTo` returns early when the entry is already at the target, `MarkLocal`
when it is already local, `RecordAttestation` when the value is the same. So a
ChangeSet is an effect of an entry changing and never an event in its own right.
There is no `ChangeSet` action here now; the clearing it causes belongs to each
action that changes the entry, and `ClearIsNeverFree` pins the consequence:
outside a restart, nothing clears a failure count without the file's state
changing.

`PartialSpanReplacement.tla` — the third class of file, beside the retention
set and the cache set: the partial span a trim leaves behind.

An unwind cuts a canonical range at its target and emits a stub for the head
step under a name of its own, so the stub cannot be mistaken for the aligned
file it replaces and is never offered under the canonical name. What the class
was missing is the rule for what comes next. The merge ladder takes the stub as
an ordinary input and assembles the canonical name out of it, and those bytes
are not the ones that name promises anywhere else in the fleet.

Whether the node notices is the whole of it, and the model says where the
current answer runs out. Provenance answers from the file itself; comparing the
advertised name against a canonical set answers only for a name that set holds.
`PartialSpanReplacement_CanonicalKnows` is today's guard inside its own domain
and passes. `PartialSpanReplacement_Defect_NoProvenancePastHorizon` is the same
guard where no canonical set holds the name — past the preverified horizon, or
for a name canonical never had — and `AdvertisedMeansDeliverable` fails there.
The hole is not in the comparison but in relying on one.

Withholding is also not an answer, only a refusal to give a wrong one.
`_Defect_NoAdoption` removes the way back and the name stays withheld for ever,
which is the node quietly dropping a range it is still expected to cover.

## What the second model changed

Two requirements collided, and TLC found it rather than a reading of the code.
The prune exit is a read-side release and the replay's set is not the read side's
to shrink, so a range the replay still owes is not withdrawable when the floor
crosses it. With the exit written as an effect of the step that moved the floor,
nothing ever came back to it and `EveryPrunedRangeExits` failed in the main
config - the requirements as stated were inconsistent. Making the exit a standing
question rather than a one-shot effect resolves it: the range is withdrawn once
the replay is done with it. That is also where the exit has to live in Go, and
the model is the reason rather than taste.

`OwedRangeSettles_Defect_WithdrawInSpan` keeps the other half honest. Lean's
`reacquire` asks whether a range is wanted before it asks which side of the
boundary it falls, so an unwanted in-span range comes out `withdrawn` - retention
reaching inside the replay's set. That config is that ordering, and it violates
`ExecutionRecoversACompleteSet`.

## Withholding is not withdrawal

Writing the third module turned up a word doing two jobs. `Reacquisition.withdrawn`
is the retention exit: the node stops wanting a range, so it stops claiming it.
Withholding is a deliverability refusal: the node still wants the range and still
expects to cover it, but cannot serve the bytes this name promises. Different
cause, different exit — a withdrawn range is gone from the node's obligations, a
withheld one is still owed and has to come back through adoption.

Lean carries the first and has no rule for the second, so the ordering question
in `reacquire` is about the retention exit alone and must not be answered as
though it governed the publish gate.

## What the models say

| Model | Result |
|---|---|
| `FirstManifestPublish` | no error, 11,296 states |
| `FirstManifestPublish_Defect_NoPauseExit` | `GateAlwaysDecides` violated |
| `FirstManifestPublish_Defect_UntrackedRefetch` | `GateAlwaysDecides` violated |
| `OwedRangeSettles` | no error, 326 states |
| `OwedRangeSettles_Defect_MergeRebuildsCutName` | `EveryOwedRangeSettles` violated |
| `OwedRangeSettles_Defect_NoPruneExit` | `EveryOwedRangeSettles` and `EveryPrunedRangeExits` violated |
| `OwedRangeSettles_Defect_SweepDropsOwed` | `AnOwedRangeIsNeverDropped` violated |
| `OwedRangeSettles_Defect_WithdrawInSpan` | `ExecutionRecoversACompleteSet` violated |
| `PartialSpanReplacement` | no error, 45 states |
| `PartialSpanReplacement_CanonicalKnows` | no error — today's guard in its own domain |
| `PartialSpanReplacement_Defect_NoProvenancePastHorizon` | `AdvertisedMeansDeliverable` violated |
| `PartialSpanReplacement_Defect_NoAdoption` | `EveryWithheldNameBecomesDeliverable` violated |

The third one is worth reading closely, because it is what the retracted
starvation claim turns into once the cause is modelled. The gate's self-healing
arm demotes a rejected file and fetches it again, which is a real entry change
and so clears the failure count the quarantine exit depends on. The watcher
spends that attempt once per file (`status[name] = settleRedownloading`) and then
concludes. With `OneShotRedownload = FALSE` — the same arm without that tracking
— a file whose handler cannot succeed is demoted, re-fetched and re-rejected for
ever, and the gate never decides.

So the one-shot tracking is load-bearing rather than bookkeeping, and that is
now pinned by a model rather than asserted in a comment. The original claim, that
the live code can be starved this way, was wrong and is withdrawn.

## What is not modelled

Several files' handlers interacting (each file's handler outcome is independent
here), the redownload policy arm, the merge ladder, and anything about what a
file *contains*. Those belong to other specs or to Lean.

## Running

    make tla

`make tla-tools` installs TLC and a JVM under `build/`, the way `protoc` is
installed, so nothing has to be on the developer's PATH and nothing is
committed. `make clean` covers both. TLC's own run artifacts land in
`spec/tla/` and are gitignored.

## Traceability

Not yet wired into `spec/lean/implementations.json`. What it needs, so a TLA+
claim cannot rot the way an unexercised Lean claim can:

- Rule ids unique across both models. Lean keys on the file basename; a TLA+
  module has to key the same way, so `Lookup.foo` and `Lifecycle.foo` stay
  distinct.
- A `model` field per claim. A rule claimed in both models must state the
  relationship between them, or the two drift — the same failure as two
  functions answering one question, one level up.
- An "exercised" notion for TLA+: the model-checking run is the evidence, so the
  entry records the config, the invariants and properties checked, and the state
  count. A claim whose model has not been checked is refused.
- Where an action is guarded by a predicate Lean proves, TLA+ takes it as a
  `CONSTANT` and the ledger records the cross-link, so renaming the Lean rule
  breaks the TLA+ claim loudly.
- The forward ratchet applies to both: a rule losing its last claim is refused.
