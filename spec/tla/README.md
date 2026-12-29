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

## Vocabulary

A model may not coin a word for something the spec has already named.
[`../lean/VOCABULARY.md`](../lean/VOCABULARY.md) fixes the terms, and a module
that invents one around them states its claims about a mechanism nothing else
in the spec recognises. A variable standing in for a Lean definition carries
that definition's name: `promoted` for a binding clearing the floor, `learned`
for the consumer's canonical latch, `matches` for holding the generation a
binding names. Ordinary English keeps its ordinary meaning — a range *settles*
when it comes to rest — but a noun for a mechanism comes from the table.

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
(type, range), belief against residency, and leases.

## The anchor and the refinements

`Chain.tla` is the base, and every other module refines it. It carries the three
positions a forkchoice update carries — head, safe, finalized — plus one bound on
reorgs and one on whether a reorg may go below finality, and nothing else about
consensus. Its transitions are the *most permissive* relation that contract
allows, which is what makes it extensible: a model with epochs, attestations and
a fault bound in it refines this one by constraining them, and checks
`Chain!ChainSpec` to show it still only does what the contract permits. Nothing
downstream changes when that arrives, because nothing downstream may read more
than these three.

`Chain_Defect_ReorgBelowFinality` sets `ReorgRespectsFinality = FALSE` and
violates `FinalityIsOneWay`. That assumption is what every one-way exit
downstream rests on, so it is a checked guard rather than a sentence.

A refinement follows one shape. The chain steps on its own and leaves the
refining module's variables `UNCHANGED`, so a module learns a marker moved
through a step of its own rather than reacting inside the chain's step — one
input, no feedback into it. Markers are derived with `Behind(d)` and never
carried, so an unwind or a prune structurally cannot move one. Each module checks
`RefinesChain == C!ChainSpec`.

Writing the refinements found two things a model carrying its own notion of
position could not express. `PartialSpanReplacement` started from a steady state —
everything held, promoted and advertised — that no chain history can reach, because
the chain starts at block zero and climbs; it now starts from a node that covers
nothing. And in it a binding could clear the floor at a coordinate the chain had
not produced yet, a rule the module stated in `Init` and nowhere else.

Composition costs. A module's state space multiplies by the chain's, and the
leads-to properties are checked over the product, so `PartialSpanReplacement`
went from 4,826 states to roughly a hundred thousand. Constants cannot buy that
back — `MaxBlock = 2` and `MaxReorgs = 1` are both floors, and with no reorg the
cut can never fire at all. What does buy it back is state the refinement made
redundant: `Cut` is now taken above the head and `Unwind` at or below it, so the
two can no longer be the same step, and the `replacedBy` history variable that
existed to tell them apart came out for a 4.6× reduction. Bounding roster churn
was tried and made it worse — the counter is itself a state variable, and it cost
more than the cycles it pruned.

## What is modelled

`NodeReachesTheTip.tla` — how a node joins, starts, falls behind and catches up,
and where an archive fits.

- A fresh join and a restart behind the last flush are one action. `Start` resets
  the tip forward-only to what the files already cover, so a node with nothing on
  disk begins at genesis and one with files resumes from them. Unwind, wipe,
  restart-behind-flush and start-from-scratch are then one shape — a gap — with
  four causes, and syncing is derived (`live /\ tip < head`) rather than carried.
- The archive is a sync optimization and is configured as one. `ArchiveAssists`
  turns seeding off, `_NoArchive` has to pass, and both configs reach the same
  49,917 distinct states from fewer generated ones: the archive adds edges to the
  same graph, so it can shorten the route and cannot change the destination.
- An unwind is two acts, `UnwindCut` and `UnwindTrim`, because that is how many
  durable acts it is: the tip commits, and the files above it come off
  afterwards. The window between them is where a stop lands, and the staged list
  of what to remove is this process's own — it dies with it. `unwindTo` is the
  same target written to the datadir, so a resume has something to go on; the
  cut writes both and the trim discharges both.
- `Execute` is strongly fair and `Start` weakly fair; stopping, wiping, cutting
  and seeding are not fair at all. An archive that had to be used would not be an
  optimization. `UnwindTrim` is fair without being a choice — the cut made the
  choice, and a node that owes the trim owes it until it is done.

`NodeReachesTheTip_Defect_UnwindWithoutTrim` sets `TrimInsideUnwind = FALSE` and
violates `EveryCutIsEventuallyTrimmed`. That is the prose claim below — leave the
archive head above the tip and the forward-only reset undoes the unwind at the
next start — as a checked property.

`NodeReachesTheTip_Defect_NoUnwindIntent` sets `RecordUnwindIntent = FALSE` and
violates `FilesNeverAboveTip` at the cut itself. It is the sharper half of the
same claim: trimming in the same process is not enough, because the staged list
is not durable and the cut is. With no record, the files sit above the tip with
nothing saying so, and `Start` cannot tell that range from coverage — it reads
the frontier and raises the tip back over everything the cut removed.

`FirstManifestPublish.tla` — the storage file lifecycle as the sweep driver
(`node/components/storage/lifecycle/driver.go`) and the first-publish gate
(`node/components/storage/initial_validation_watcher.go`) run it.

- The file set is derived, not given. A file covers a position and exists because
  retirement reached it, so the set the gate waits on grows behind the anchor
  instead of arriving as a constant. A file declared while the gate is still
  waiting joins the wait, because the sweep reads the inventory each pass rather
  than a set snapshotted at startup.
- Absent → Declared → Downloaded → Indexed → Advertisable. The in-progress states
  the Go enum carries are collapsed: a sweep dispatches a handler and sees its
  outcome, so nothing observes the file in between.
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

All three arms are anchored in code. `WithholdCutRange` is the withholding fix,
`SweepKeepsOwed` is what `TestSweep_KeepsDeclaredEntryNotYetOnDisk` pins, and
`PruneExit` is `Driver.withdrawUnretained`. The exit came the other way round
from the rest: the model stated it as a requirement while no Go carried it, and
the shape it had to take came out of checking the model rather than out of
reading the code. Making the exit an effect of `Prune` fails the main config,
which is why the sweep asks a standing question instead.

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
set and the cache set: the partial span a trim leaves behind, and what replaces
it.

An unwind cuts a canonical range at its target and emits a stub for the head
step under a name of its own, so the stub is never offered under the canonical
name. The merge ladder then assembles that name out of the stub plus re-collated
pieces, so the binding it would offer names a generation no issuer voted for.

Holding a generation of its own is not by itself a fault, and getting that wrong
was the first draft's mistake. While no binding at the coordinate has quorum,
this node's copy is a candidate, and offering it is how a candidate comes to be
considered at all — a node that withheld every file it had assembled would never
put one forward, and nothing there could ever clear the floor. What the class
needs is not a stricter gate but a replacement process: once a binding there is
promoted on a generation this node does not hold, its copy has to go and the
canonical one has to come in.

Two things can answer a losing copy, and the first draft had them as peers,
which was the second mistake and a bigger one. They are not the same kind of
thing.

The fetch is a replacement: the canonical generation arrives and one file is
swapped for it, per coordinate, and afterwards the node holds what the roster
promoted.

The unwind is a construct above it. Following `SetHead`: it is exclusive, it is
taken against a block target rather than a name, and it can be refused outright
by the weak-subjectivity and gap guards. What it does is remove the data, set
the tip, restart consensus, and exit — four parts, and getting the data back is
not one of them. The call returns at the commit, the unwind notifications and
`publishUnwindCompleted`; the catch-up happens afterwards on the node's ordinary
forward path. It does contain fetches of its own, and those are not this
module's other arm — they supply what a checkpoint at the target needs, and
which range comes from a peer rather than from the replay is `reacquire`'s
question, asked per range inside the one act. That is where the Lean rules sit
relative to this module: inside the unwind, not beside the swap.

Two consequences follow, and neither is visible while the arms look like peers.
Re-executing fixes what the data is and never how this node tiles it — the
tiling comes from its own step boundaries and merge schedule, which running
again does not change — so the replay cannot close a tiling difference at all,
let alone cheaply. And because the act is one, choosing it for a single name
drags every name above the target through the same removal and replay.

So the routing rule is not "prefer the cheap arm". It is that a tiling
difference may be collateral to an unwind some other name needed, but may never
be its reason. `_Defect_UnwindForAnyDifference` makes it the reason and violates
`AMergeOnlyDifferenceIsSwapped`. The property names `~mergeOnly` itself rather
than reusing the routing guard, because a guard that routes on nothing would
satisfy a property written in terms of itself.

### Syncing is the node's mode, not the archive's

Because the unwind exits, the catch-up is a separate action here — `Follow`,
against the one-step `Unwind`. It is not the unwind's third part. Syncing is a
mode of the node, entered whenever it sits below the chain tip however it got
there, and the node's own model is phase-driven: initial download, initial sync,
tip processing. The archive has no catching-up state of its own and no target of
its own; it covers a range once the node's tip has reached it. One level up the
relation repeats — a node behind the chain tip has an archive behind the chain's
archive and catches up to that.

Which way the arrow points is what the phases decide. Starting from an empty db
it runs the other way: the node takes the archive's head as its tip and syncs
from there, which is `FillDBFromSnapshots` advancing stage progress to
`FrozenBlocks()`, and only forward. After an unwind it runs the usual way,
because the tip was deliberately placed below the archive. The two cannot
collide only because the files above the tip come off — leave the archive head
above the tip and that forward-only reset undoes the unwind at the next start.
The trim cannot be in the same act as the cut, though: the cut is a db commit
and the trim is file removal that follows it. So what closes the window is the
record. That last step is no longer prose: `NodeReachesTheTip` carries it as
`FilesNeverAboveTip` and `EveryCutIsEventuallyTrimmed`, and the configs that
drop the record or the trim violate one each.

`CoverageFollowsTheTip` is what makes this checkable, and it replaced a weaker
form that asked only for a range to stop being `Removed`. A node that stopped at
the cut satisfied that and left every range above it uncovered for good. The
destination is `Held`.

`Follow` is now bounded by the chain as well: a name cannot be covered before the
chain has produced it. That turns the initial build and the recovery after an
unwind into the same action with two causes, the way a fresh join and a restart
behind the last flush are one `Start`, and it makes the coverage property rest on
the chain's own fairness rather than on an unconditional promise to catch up.

### The cheap arm is also the probe

Nothing tells the two differences apart before the fetch. The node has to pull
the agreed bytes and check them against what it derived; the code's check is
`validateStagedBatch`, which runs after `FetchCanonicalBatch`. An earlier draft
read `mergeOnly` as something the node already knew, which is a fact no
implementation has, so the fetch is now three outcomes rather than one:
`FetchSwapsIt`, `FetchFindsTheDataDiffers`, and `FetchCannotTell`.

The third is not padding. A check that could not run compared nothing, so it
says nothing about whose data is right — taking it for an answer latches a
transient and the name is never fetched again. It is bounded by
`MaxInconclusive` so liveness stays checkable, which states the assumption
plainly: the model assumes the check eventually answers.

The probe's answer is about one binding. Promoting another at the coordinate
makes it stale, so `Promote` clears it, and so does the replay — what it
established was about data the replay has just replaced. The code already
carries this: an adoption request names the canonical version it was checked
against.

What the probe does not get is a property of its own. Not fetching again once
the answer is in is the guard on `Probing`, and no behaviour can violate it, so
it is not asserted — a config that cannot fail is not named a defect, and nor is
an assertion nothing can break. The harm when a node has no second arm is
already `ALosingCopyIsReplaced`.

`_Defect_NoReplacement` removes the process altogether and `ALosingCopyIsReplaced`
fails: a losing copy that is merely withheld is a range the node has quietly
dropped while still being expected to cover it.

`_NoWithholding` passes, and that is worth saying plainly. Withholding is not
what makes the system converge — the replacement is. Its value is in not serving
wrong bytes during the window, which needs a fetching peer to express and is not
modelled here. A config that cannot fail is not named a defect.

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

Writing the module also took four passes over fairness, each one a statement
rather than a tweak. Promoting a binding and letting its tally fall are the
roster's actions, so they are not fair: obliging them would say the environment
owes the node something, and a fair promote/lose cycle lets the roster churn a
coordinate for ever instead of the node ever replacing its copy. The node's own
learning and replacing are strongly fair, because each is enabled only while the
latched binding names a generation the node does not hold, and churn keeps
taking that away — under weak fairness a coordinate churned often enough is
never replaced, which makes the replacement process conditional on the
roster holding still. Bounding the replacement by the same counter as the cut was
a third mistake: the node ran out of budget to recover from a perturbation it
had already suffered. The arm taken is now recorded rather than counted, which
is what the property wanted to know anyway.

## What the models say

| Model | Result |
|---|---|
| `Chain` | no error, 105 states |
| `Chain_Defect_ReorgBelowFinality` | `FinalityIsOneWay` violated |
| `NodeReachesTheTip` | no error, 49,917 states |
| `NodeReachesTheTip_NoArchive` | no error, 49,917 states — the same reachable set, fewer generated |
| `NodeReachesTheTip_Defect_UnwindWithoutTrim` | `EveryCutIsEventuallyTrimmed` violated |
| `NodeReachesTheTip_Defect_NoUnwindIntent` | `FilesNeverAboveTip` violated |
| `FirstManifestPublish` | no error, 86,144 states |
| `FirstManifestPublish_Defect_NoPauseExit` | `GateAlwaysDecides` violated |
| `FirstManifestPublish_Defect_UntrackedRefetch` | `GateAlwaysDecides` violated |
| `OwedRangeSettles` | no error, 840 states |
| `OwedRangeSettles_Defect_MergeRebuildsCutName` | `EveryOwedRangeSettles` violated |
| `OwedRangeSettles_Defect_NoPruneExit` | `EveryOwedRangeSettles` and `EveryPrunedRangeExits` violated |
| `OwedRangeSettles_Defect_SweepDropsOwed` | `AnOwedRangeIsNeverDropped` violated |
| `OwedRangeSettles_Defect_WithdrawInSpan` | `ExecutionRecoversACompleteSet` violated |
| `PartialSpanReplacement` | 113,163 states; four leads-to properties over them, and the liveness pass is the suite's whole cost |
| `PartialSpanReplacement_NoWithholding` | no error — withholding is not what converges |
| `PartialSpanReplacement_Defect_NoReplacement` | `ALosingCopyIsReplaced` violated |
| `PartialSpanReplacement_Defect_UnwindForAnyDifference` | `AMergeOnlyDifferenceIsSwapped` violated — unwinds without probing |

`PartialSpanReplacement` is the one module whose cost is worth knowing before
running the suite: state generation is under a minute, and checking its four
leads-to properties over the product with the chain takes far longer than
everything else combined. Run it niced if anything else on the machine matters.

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
