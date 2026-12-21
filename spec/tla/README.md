# TLA+ specs

Lean states what a predicate decides. These specs state what states are
reachable and in what order, which is the half Lean cannot express: there is no
"eventually" in a decision function, and no way to say "no reachable state has a
wait with no exit". Crash and restart are ordinary actions here, so the
interleavings a restart produces are explored rather than soaked for.

## What is modelled

`Lifecycle.tla` — the storage file lifecycle as the sweep driver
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

`Lifecycle_Defect_NoPauseExit.cfg` sets `StuckPauseFix = FALSE`, which is the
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

**An action with no modelled cause says nothing about the system.** `ChangeSet`
here clears the driver's three per-file records — which is what the wake handler
does — but nothing in the model says when one arrives, and it leaves `state`
unchanged, so it is a clear with no progress available at any moment. TLC drove
fail/clear/fail/clear until the quarantine threshold was unreachable and even
the fixed gate waited forever.

That counterexample was about the model. In the code, ChangeSets come from
inventory mutations and the dominant ones *are* progress — `AdvanceTo` notifies
on every transition — and the one arm that re-fetches a failing file is one-shot
per file, so there is no retry loop to ride. Bounding the action keeps the model
finite, but the real repair is to tie it to its emitters so it accompanies
progress rather than floating free. Until then it is the weakest part of this
module.

It remains true of the code that the pause exit counts sweeps, which nothing
resets, while the quarantine exit counts failures, which any ChangeSet clears.
That is a difference worth knowing and not a known defect.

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
