# System properties

[`METADATA.md`](METADATA.md) says what each component owns and the invariant it
owes. That is the inside-out view, and `spec/lean` continues it: what a predicate
decides, proved per function.

This is the outside-in counterpart — what the system as a whole must guarantee,
without naming the component that guarantees it. It exists because the defects
that cost the most do not live inside a component. They live between two, and
nothing that reasons about one component at a time can state them.

These are the acceptance criteria the `spec/tla` modules discharge. Each property
names the entities a model must carry to express it, which is how the modelling
order is decided: a module exists because a property needs it, never because a
subsystem looked interesting.

## What everything is relative to

**The finalized tip** — the anchor. It cannot retreat, and on a live network it
must keep advancing. Both halves are load-bearing: the first makes every exit
one-way, the second is what stops every liveness property below from being
vacuous, because a marker that may stall for ever obliges nothing.

This is an assumption, not something the storage layer provides, and keeping it
an assumption is the whole scope boundary. Consensus enters as **the three
positions a forkchoice update carries — head, safe and finalized — plus one
fairness condition on finalized**, never as a mechanism. Nothing here models
epochs, attestations, validators or the fault bound, and the test for whether
scope has leaked is mechanical: a model may compare positions against those
three and do nothing else with them. The moment anything needs to know *why* a
block finalized, the boundary has been crossed.

A network that has stopped finalizing is out of scope. The storage layer's
correct behaviour there is to publish nothing new, which costs it nothing to
satisfy.

**The archive runs at an offset to it.** Not just the prune point and the archive
point — every position the archive maintains is the finalized tip less a policy
distance. The structure is rigid: it translates along behind the anchor, it does
not deform. So there is **one input**, a single monotone scalar, plus a set of
static offsets. Retention is not a second input; it is one of the offsets.

Every marker inherits both halves of the anchor: monotone because it is,
advancing because it does. That is why they are sound to model as monotone
markers without finality itself appearing as a variable — finality justifies the
shape, it is not an element of it.

It also moves a class of error out of the state space entirely. The offsets are
ordered, and the ordering is a property of the constants, not of any reachable
state: if the prune distance sits inside the publish distance, the archive
publishes ranges it then prunes, and that is a configuration check costing no
exploration at all.

The anchor reaches the code through one interface. A forkchoice update carries
head, safe and finalized together, all three are persisted, and an unwind clears
the latter two above the new head. So the scope boundary is not a line drawn for
the model's convenience — it is an API boundary that already exists, and
`execfinality` is where the archive reads across it.

Every position the fleet shares therefore moves one way, and keeps moving.

**The node tip** — where one node's coverage ends; what it holds and can answer
for. It advances by syncing and retreats by unwinding, by restarting behind the
last flush, or by starting from scratch.

It is not the only non-monotone quantity, which an earlier draft of this said. A
node's *view* of finality is the second: `clearFinalityAbove` zeroes the safe and
finalized markers when an unwind goes below them rather than lowering them to the
new head, and only the next forkchoice update re-establishes them. The chain's
finalized tip stays monotone; what a node believes it to be does not. The
consequence is not a lower bound but a different one — with finalized zeroed,
`RetireToBlock` leaves its `finalized - 1` branch for `head - MaxReorgDepth - 1`,
so what files may hold is computed from another input until the CL speaks again.

An unwind is consequently not a position moving backward. It is a **gap** between
the node tip and the chain head — the same state as a node syncing from genesis, a
consumer lagging, and a node restarting behind its last flush. One shape, four
causes. The head itself is non-monotone and nothing is derived from it; only the
finalized tip carries policy.

With the anchor outside and the tips named, the system closes to one input. Every
node action that lowers a node tip — unwind, restart, start from scratch — is an
ordinary transition, not a fault injected from outside, so the chaos the soak
injects is in the state space by construction instead of one action at a time as
someone remembers to add it. What remains outside is the forkchoice's three
positions with no feedback into them, of which only finalized carries policy,
which is close to the cheapest environment there is: a nodes' high-water mark
would have been *worse*, because nodes would then advance the quantity that
bounds them.

It also says what the soak's two legs are. Both start a node from scratch, so both
open the same maximal gap; they differ in the **route** by which it closes —
preverified versus manifest — not in the state they close from.

Everything else derives from these: which files a node is expected to hold, which
it does hold, which namespaces it can answer for, which `(type, range)` instances
exist at all. An entity set is never a given.

Two of those sets move differently, and collapsing them is a mistake. The
**governed** set — what a node is expected to hold — loses entries only at the
bottom, as the prune point advances past them, so the finalized tip's monotonicity makes
that a one-way exit. The **held** set is non-monotone, because an unwind removes
files the node is still expected to hold.

An unwind does not shrink what is governed. It shrinks what is held and leaves
the difference **owed**. That is the class a constant instance set cannot express:
not instances leaving, but instances becoming owed and absent while their
lifecycle is still in progress.

## The properties

### P1 — Every entry has an exit

Nothing the node begins waiting on waits for ever.

An entry is anything entering a managed state: a file entering the import
lifecycle, a `(type, range)` becoming visible, a namespace beginning teardown, a
name removed locally and awaiting refetch. An exit is finishing, being given up
on, **or the range it covers leaving the governed set**.

Where it comes from: a validator pause that never cleared and so held the first
manifest publish; a visibility entry with no exit; a name neither held nor
fetchable after a local removal.

Entities a model needs: at least two — the waiter and the thing waited on. A
single-entity model cannot see this, because the missing exit is always the
outer entity's.

Status: `FirstManifestPublish.GateAlwaysDecides` instantiates it for the
manifest against files. Every other entity is unclaimed.

### P2 — A read is answered, refused, or faulted, never answered wrongly

Unreadable faults. Absent refuses. A read the node cannot answer is never
answered with a plausible value instead.

A consequence worth stating separately: several empty sources merged still means
*I have not asked*, which is not *nothing exists*. The read/unread distinction
has to be carried, never inferred from a count.

Where it comes from: empty catalogues read as absent ones; a declared read whose
check was restated more loosely than the predicate it stood for; an archive level
answering "unreadable" as "absent".

Entities: the read, and the layers that answer it.

Status: mostly Lean (`Lookup.Answer` and the acquisition rules). What is owed in
TLA+ is the *ordering* — a read issued while a namespace is being torn down, or
during an unwind.

### P3 — What is offered can be honoured, or it is withdrawn first

An advertised range is servable from named, verified bytes, or the advertisement
comes off before the bytes do.

Withdrawal is ordered, not atomic: the refusal is recorded, then the offer comes
off, then the files go. Any other order leaves a window where the node is still
advertising what it can no longer serve.

A filter over an offer may only subtract from it. A value held out of a tally is
erased by any downstream filter that reads that tally, which turns a narrowing
into a withholding.

Where it comes from: a jagged range published; exclusion composed with
filter-by-exclusion; a file made visible before it was verified.

Entities: offer/manifest, file, archive.

Status: Lean has the teardown order (`Lookup.Teardown`) and the offer rules. No
model checks the ordering against interleavings.

The two halves of "can be honoured" are carried in different places and the
join is not formal. Lean's `Reclamation.honest` is `advertised → held`, keyed by
span, and a span has no bytes — so a node holding a generation of its own at a
coordinate whose canonical binding names another satisfies it. "Named, verified
bytes" is the other half, and `spec/tla/PartialSpanReplacement.tla` is what
carries it: a coordinate whose canonical binding names a generation this node
does not hold is undeliverable however honestly it holds something. Lean cannot state that condition at all at its current
granularity, which is a gap in the formalisation and not in the property.

One word does three jobs across the two. `Reclamation.withdraw` drops a span
from the advertisement and keeps the bytes, which is structurally the model's
`Withhold`. `Reacquisition.withdrawn` is the retention exit. The model's
`Withhold` is the deliverability refusal. Only the first two are Lean's, and
they are not the same act.

### P4 — Holding is not reading

Retention bounds what a node **holds**. It never bounds what the node can
**answer for**. A node that does not hold a range answers by obtaining it, and
where it cannot, it escalates rather than answering from what it happens to have.

Holding is therefore the cheap case of obtaining, not a precondition for it.

Where it comes from: a rebuild that required its own history locally and so
refused every range an offer would have answered.

Entities: the prune point and the node tip, the dependency, the offer.

Status: Lean carries the acquisition rules. The unwind path's use of them is not
modelled. Which answer a node gives for a range it does not hold — refuse,
obtain, or ask a peer — is policy, and there is none yet: an unwind obtains
because it has to complete, and every other read refuses with ErrPruned.

### P5 — An unwind leaves the frontier where the node says it is

After an unwind, interleaved with restarts and with the merge ladder running,
coverage ends where the node reports it ends, and the node claims no range it
cannot serve.

Where it comes from: an unwind cutting a canonical range whose name the merge
ladder then rebuilds from other pieces; a frontier lowered across three phases
with the real one after commit; a cache and an unwind that were never reconciled.

Entities: the node tip against the chain head, range, producer, offer — four,
which makes this the hardest to keep checkable. It almost certainly has to be split before it can be modelled,
and the split is itself a design decision.

Status: partly modelled. `spec/tla/PartialSpanReplacement.tla` is the first
slice of the split this property asks for, and it is the half about what the
node claims: range and offer, with the ledger's promotion and the node's
canonical latch standing in for `Archival/Quorum.lean`'s vote counting.
A cut name, what replaces it, and which of the two constructs that can answer a
losing copy applies. The other half — coverage ending where the node reports it
ends — keeps the node tip against the chain head and the producer, and is still
unmodelled. So "the node claims no range it cannot serve" has a model and
"coverage ends where the node says" does not.

What that slice found, which no reading of the code had: the two answers to a
losing copy are not peers. A fetch replaces one file; an unwind is a construct
above it, taken against a block target, and the fetches inside it build the
checkpoint its replay starts from rather than replacing anything. Re-executing
fixes what the data is and never how this node tiles it, so the replay cannot
close a tiling difference at all.

Two gaps between that model and the code remain open, both recorded rather than
worked around. The code routes nothing: every undeliverable name goes to the
fetch arm. And it could not route as the model does even if it tried — the
model knows at replacement time whether a difference is merge-only, while the
only thing that can tell is `validateStagedBatch`, which runs after the fetch.
So in the code the cheap arm is also the probe, and the model does not say so.

The second reading of that slice corrected what the unwind is. It is not one
step and not a recovery either: it removes the data, sets the tip, restarts
consensus and exits. Getting the data back is not among its parts — the call
returns before any of it (`SetHead` ends at the commit, the unwind
notifications and `publishUnwindCompleted`), and what follows is the node coming
forward again on its ordinary path towards the tip consensus gives it. Modelling
the replay as instantaneous hid that the recovery has duration at all; modelling
it as the unwind's third step put a node mode inside an archive rule.

Syncing is a mode of the node, not of the archive. A node is in it whenever it
sits below the chain tip, however it got there, and the node's own model is
phase-driven: initial download, initial sync, tip processing (the first two are
`snapDownloading` and `snapHandoff` in `node/shards/sync_state.go`). The archive
has no catching-up state of its own and no target of its own — it follows the
node's current tip. One level up the same relation holds again: a node behind
the chain tip has an archive behind the chain's archive and catches up to it,
which is the pair `OwedRangeSettles` carries as node tip against fleet tip.

Which way the follow arrow points is what the phases decide, and this is the
piece the models did not have. Starting from an empty db the arrow runs the other
way: the node takes the archive's head as its tip and syncs from there —
`FillDBFromSnapshots` advances the stage progress to `blockReader.FrozenBlocks()`,
and only forward. After an unwind it runs the usual way: the tip was deliberately
placed below the archive, so coverage comes down to it and then follows it back
up. The two collide whenever the archive head is left above the tip: the
forward-only reset pulls the node back up to it at the next start, undoing the
unwind. The trim is what stops that, and it cannot be in the same act as the
cut — the cut is a db commit and the trim is file removal that can only follow
it. So the two are separate durable acts with a window between them, and what
closes the window is a record of the target written with the cut and cleared
with the trim: while it stands, the files above the tip are accounted for and
the reset is bounded by it rather than by the frontier. An unwind therefore
returns the node from tip processing to initial sync, never to initial
download.

The rest of the property is still what the soak tests by brute force.

### P6 — The governed set tracks the prune point, and a gap stays owed

Two halves, because the set has two edges.

At the bottom: when the prune point advances past an instance's range, that
instance reaches an exit and is not left stranded mid-lifecycle. The marker is
monotone, so this is a one-way exit — an instance that has left never returns.

At the top: when an unwind opens a gap, every range between the node tip and the
chain head stays governed and stays owed. Nothing silently stops being expected
just because it stopped being held.

And the gap closes. An unwind is transitory — not a state the node settles in but
a perturbation it recovers from, by refilling what it owes until its coverage
reaches the fleet's tip again. That is the liveness half of the top edge, and it
has to be stated per range rather than against the chain head itself, which
advances forever, so "the node tip equals the head" is a moving target no node
holds for long, while "every range that became owed is eventually held" is a property a
model can actually check.

Stated that way it also names our worst open defect exactly. When an unwind cuts
a canonical range and the merge ladder rebuilds that name from other pieces, the
name no longer determines its bytes, so the gap cannot be closed by fetching from
a peer. The defect *is* an unwind that was not transitory.

The second half is why the driver's reconciliation against disk skips entries
that are not yet local: an owed-but-not-held entry must survive a sweep, and
`TestSweep_KeepsDeclaredEntryNotYetOnDisk` pins exactly that. Under a model where
an unwind lowered the position, that skip looked like a missing exit; under this
one it is the correct behaviour, and the question it raised dissolves.

The other edge is now wired: `Driver.withdrawUnretained` re-asks the narrowing,
once per sweep, for every entry that is a bare declaration, so one whose range
the floor has risen past reaches an exit. The prune point is still not a concept
the code names — it exists as retention flags and derived frontiers rather than
as a marker, and the exit reads it through the orchestrator's answer instead.

This composes with P1 rather than replacing it. "Every entry has an exit" has to
include exiting because the range fell below the floor, not only because the work
finished.

Entities: both tips, the prune point, and the file lifecycle.

Status: modelled by `spec/tla/OwedRangeSettles.tla`. Both edges are checked, and
the unwind that is not transitory comes out as a counterexample. The bottom
edge's exit was stated there as a requirement before any Go carried it; the
sweep now does, so `PruneExit`'s FALSE arm describes the code as it was rather
than as it is.

Checking it settled two things the prose had left open. The exit cannot be an
effect of the step that moves the floor, because a range the replay still owes
is not withdrawable at that moment and nothing would come back to it; it is a
standing question the sweep asks. And retention releases reads only — execution
recovers a set and cannot replay a span while skipping one range inside it, so
the floor has no say inside the span. Lean's `reacquire` asks whether a range is
wanted before it asks which side of the boundary it falls on, which gets that
backwards.

The set this property governs is the retention set. A cache set sits beside it,
holding what an operation needs while it needs it, and later a proportion of the
pruned region under a size budget: a minimum equal to the reservation temporary
operations require, plus a user-defined excess. A cache member is not owed and
not advertised, so its eviction is not a gap and it is not governed here.

### P7 — A requirement is declared by whatever reads it

What a run requires is the union of the declared reads of the producers it runs.
No other site restates that set. A second list is a second answer, and two
answers to one question diverge without anything noticing — they are not even
wrong at the same time.

A producer that rebuilds a type from that type's own history declares exactly
that, so the history it reads is the one it is being run for. That is a fact
about the run, not membership of a global set. A constant naming every type such
a producer might ever be run for demands history for consumers a given run never
invokes.

This is the sibling of P2: there, a check restated a predicate more loosely than
the one it stood for; here, a gate restates a requirement the producer already
declared. Both answer from a copy instead of the authority.

Where it comes from: two hardcoded domain sets, one in the download filter and
one in the unwind gate, restating producer reads — disagreeing by one domain, and
refusing an unwind for want of history its target geometry would never have read.

Entities: the producer, its reads, the dependency, and the run.

Status: the declaration exists (`snapshot.Producer.Reads`, `ReadsOwnHistory`) and
the resolver consumes it. The unwind gate and the download filter do not, and two
producers under-declare their reads. Unclaimed.

## Properties that need more than one node

Everything above is written in the singular. These cannot be, and they are where
the costliest defects have been.

### F1 — A name determines its bytes

Two nodes that arrive at the same `(type, range)` by different routes produce the
same bytes for it, or the name is withheld rather than published.

This is unstatable with one node: alone, a name trivially determines its own
bytes. It needs a second producer that reached the range another way.

Where it comes from: an unwind cuts a canonical range and the merge ladder
rebuilds that name from other pieces. The current mitigation is to withhold.

### F2 — A range is published only once its bytes cannot be contradicted

An earlier draft of this said the publish frontier belongs at or below an unwind
floor. There is no unwind floor. An unwind moves the local tip, and that is all
it does — `RetireToBlock`'s own comment says a block an unwind can still reach
is simply not collated or retired, and that changesets kept for deep unwinds
allow an unwind below it. The guards an unwind does have — the
weak-subjectivity depth, the changeset window that selects mode B — are about
Caplin reanchoring and what the DB can replay, not about peers.

Nor is a peer harmed by this node moving its tip: the bytes it downloaded are
still those bytes. So there is no distinct harm here, and this is not a tenth
property. It is the condition under which F1 is holdable, and the two harms it
guards against are already stated:

* the node can no longer serve a name it still advertises — P3, which is why
  the offer comes off before the bytes do; and
* the node later produces different bytes under a name it has already published
  — F1, whether because it rebuilt a cut range from other pieces or because the
  range was never canonical to begin with.

What makes the second avoidable is publishing nothing whose bytes a reorg can
still contradict, and that bound lives on the producing side rather than the
publishing side: a name can only be advertised if a file exists, and
`RetireToBlock` returns `finalized - 1` as the last block files may hold,
falling back to `head - MaxReorgDepth - 1` without finality or on the initial
cycle, with `CollateToTxNum` lowering it further below the lowest block that
still has a changeset.

Retire and merge are then often compared, and they answer different questions.
`MergeMinAgeSteps` holds ranges back near the frontier so peers can finish
downloading a narrow file before a wide one consolidates it away — its own
comment says so — and it is off by default because the bound it is given is
advisory. That is availability, not finality, and reading it as the merge-side
equivalent of the retire floor is what produced the floor that does not exist.

Open, and not answered by either: an unwind writes files of its own — the stub
for the head step, the v4 pair — above where the retire bound stood. Whether
everything a node can publish inherits the finality bound transitively, by way
of there being no file above it, is the thing to check, and it is the real
content of what this property was reaching for.

### F3 — An owed range can be obtained from someone

P6's liveness half only holds if some peer offers what a node owes. A gap closes
because another node serves it, so the property spans both.

Where it comes from: a restarted consumer that lost its manifest for minutes; a
restarted publisher that never cleared its first-publish gate. In both the gap was
real and the route to closing it was not there.

### F4 — An archive shortens the route and never changes the destination

A node joining from genesis syncs to the tip on its own. An archive makes that
cheaper, and is never what makes it possible: every state a fleet with archives
can reach, a fleet without them reaches as well, and the difference is only how
long the route is.

This is the one property that has to be checked twice — with the optimization and
without it — because a property checked only in the configuration that has the
optimization cannot tell an optimization from a precondition.

Where it comes from: a holding gate that turned out to be the resolver's only
ordering, so removing it removed the ordering; a seed memo that defeated the
reconcile it was supposed to speed up. Both read "a local copy is there" into a
path that has to work when it is not.

Entities: two nodes, what each holds, and the chain both follow.

Status: `NodeReachesTheTip` carries it. `EveryLiveNodeReachesTheTip` is checked
with the archive on and off, the `_NoArchive` config has to pass, and the two
reach the same distinct-state count — the archive adds edges to the same graph.

## Deriving a module from a property

1. Pick the property.
2. Take the smallest entity set that can express it, and never fewer than two —
   a seam has to be in scope from the first module or the model cannot see the
   defect class.
3. Derive the instance set from the finalized tip and the offsets to it. Do not
   declare it as a constant unless the property genuinely involves none of them.
4. Name the module for the entity whose states it carries and the question it
   answers. Not "lifecycle": a file has one, so does a namespace, a dependency, a
   `(type, range)` and the manifest, so the word names a shape and not a subject.

A module with no property above has nothing to answer, and will rot the way an
unexercised claim does.

## The modelling order

Each module answers one question about one entity, which is what the procedure
above asks for. What that leaves out is the composition: the chain, the archive
behind it and the nodes following it in one state space, so a property can span
them. Four pieces close that, in this order; the first two are built.

**1. Chain mechanics.** The anchor as the three positions a forkchoice carries,
with `Extend`, `Reorg`, `MarkSafe` and `Finalize` as its transitions, and the
offsets derived from it. Its transitions are the most permissive relation the
forkchoice contract allows, so a model with real consensus in it refines this one
by constraining them rather than replacing it. Shared by everything below, so the
archive's prune point stops being a free marker and the offset ordering stays a
configuration check. `Chain.tla`, checked standalone and as `RefinesChain` by
every module below it.

**2. The functional model.** One `Next` over three transition families — chain,
archive (`Collate`, `Merge`, `Publish`, `Prune`, `Withdraw`) and node (`Join`,
`Sync`, `Unwind`, `Restart`, `Leave`, `Fetch`, `Serve`, `Attest`) — over at least
two nodes, because the manifest is what moves between them and a carrier needs
two ends. The node side comes first: a node joins from genesis and syncs, and the
archive only makes that cheaper, so the archive is the refinement and not the
floor. `NodeReachesTheTip.tla` carries the node transitions; the three earlier
modules are refinements of piece 1 rather than peers of each other.

Composition is not free. A module's own state space multiplies by the chain's,
and the leads-to properties are checked over the product, so a model whose
entities are already near their combinatorial limit pays for the anchor in
minutes of model checking. Where that bites, the answer is to find state the
refinement made redundant rather than to drop a property: a position guard can
do the work a history variable was carrying.

**3. The dependency model for auxiliary types.** Separate, because it runs on a
different clock: a type is registered and torn down by configuration, not by the
chain. It reads per-range coverage from the functional model as a parameter and
never writes back, the same one-way relation by which consensus enters here.
`Register` differs by accumulation kind, and `Deregister` is where the teardown
order — refusal recorded, offer withdrawn, writing stopped, files gone — is
stated. What earns it a module of its own spans the two: an unwind removes the
inputs under a derived range that was dependency-complete, and neither model
alone can see it.

**4. Forking.** Not yet designed, and held open deliberately. It belongs in the
chain family, a fork being a second anchor branching from the first, which is not
what `VOCABULARY.md` currently steers the word towards.

A fleet that produces the chain rather than following it is a fifth piece and a
refinement of piece 1 on the other side of the same interface: the same node set,
writing the three positions instead of reading them. It stays its own module
because a model where one fleet both produces and follows loses the one input
with no feedback into it, which is what makes the rest cheap to explore.

### What the model is for

A data flow requirement: per transition, who moves what to whom, carried by the
manifest, with the rule that decides whether it may. Two things have to change
for that to mean anything. The manifest becomes a **definition** rather than a
parameter — `Archival/Ownership.lean` says in as many words that it is one —
because it is the thing being moved. And each transition names the Lean rule
guarding it, taken as a `CONSTANT` and cross-linked in the ledger, so an action
with no rule behind it reads as a hole instead of passing unnoticed.

### Building is a model of its own

How bytes are produced — collation, the merge ladder, re-execution — belongs to a
separate model. Here a build is one transition: its inputs, and a range's bytes
existing under a name afterwards.

The seam between them is whether this node holds the generation the canonical
binding names.
That cannot be derived without a building model, so here it is a parameter, which
is what `PartialSpanReplacement` already does by carrying `matches` free. The
building model is what derives it. Keeping the seam at that one question is what
stops the two from drifting, and it means any property about *why* two producers
diverge is the building model's to state, never this one's.

## What this document is not

Not a list of component invariants — that is `METADATA.md`. Not a statement of
what a function decides — that is `spec/lean`. If a statement here can be settled
by reading one component, it belongs in one of those instead.
