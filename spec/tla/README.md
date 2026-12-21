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

## What the models say

| Model | Result |
|---|---|
| `FirstManifestPublish` | no error, 11,296 states |
| `FirstManifestPublish_Defect_NoPauseExit` | `GateAlwaysDecides` violated |
| `FirstManifestPublish_Defect_UntrackedRefetch` | `GateAlwaysDecides` violated |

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
