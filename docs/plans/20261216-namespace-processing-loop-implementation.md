# Implementing the namespace processing loop

Specification: [namespace-processing-loop.md](../design/namespace-processing-loop.md).

Supersedes the reacquisition work in `810a3eb83b` and revises the single-source
dependency model in `50e96bc7aa`.

Each phase builds, tests and lints on its own. Phases A–C are ordered by
dependency, not by size. The soak unblocks at the end of C.

## Divergence budget

The model is a structural move and will take time to merge back. Until it does,
every phase is reconciled against main, so the diff must stay narrow where main
is busy.

Rules for every phase below:

- **Declare new facts in our own packages.** Namespace, sources, producers,
  coverage and core live beside the code that reads them, not inside
  `db/snaptype` or `db/state/statecfg`.
- **Derive from the base registries, do not substitute them.**
  `snaptype.registeredTypes` and `statecfg.Schema` stay the source of truth for
  what they already own; the new registry reads them and adds what they do not
  carry.
- **Additive over renaming in base code.** Where a base change is unavoidable,
  add a field or method; never rename or re-signature something main also
  touches. A rename is the expensive conflict, and the ratchet reads it as a
  retraction besides.
- **Top up from main little and often**, not once per phase.

This costs a layer of indirection the end state does not need. That is the price
of merging back in one piece rather than reconciling a fork.

## A — the declaration

No behaviour change in this phase. Everything added is read by nothing until B.

### A1 — one registry keyed by type

`extension_path.go` currently holds three tables consulted in sequence:
`extensionNamespaces`, `coreNamespaces` built from the snaptype lists, and a
`domainFromTypeString` fallthrough. Replace them with a single registration per
type declaring its namespace and the namespaces it reads.

The source becomes a **set**, not one entry: `namespaceSources map[string]string`
cannot express a producer reading several sources. Acyclicity is still enforced
at declaration, now over a branching graph.

Lean: `abbrev Source := Section -> Option Section` becomes a relation over sets.
`a_namespace_that_reads_itself_never_reaches_a_source` and
`a_cycle_of_two_never_reaches_a_source` are restated over the branching graph —
they do not extend as written. Re-record claims; the rename must be applied to
`implementations.json` in the same change or the ratchet reads it as a
retraction.

Verify: the existing namespace tests keep passing unchanged, since grouping
behaviour does not move. New tests cover a producer with two sources and a cycle
through a branch.

### A2 — core, and receipt leaving `domains`

Add `core` to the registration, defined as *required for execution to succeed*.

`receipt` is not core: execution produces receipts and never reads a historical
one. Move it out of `domains` into one optional namespace with `rcache`, which
is what the unwind planner already assumes by naming `ReceiptDomain` and
`RCacheDomain` as a single case.

Verify: a test that asserts the core set is exactly `domains`, `blocks`,
`consensus`, and that `receipt` and `rcache` share a namespace. The existing
withholding test — withholding a namespace withholds every type in it — must
hold for the new namespace without modification.

### A3 — producers

A producer declares the **external** namespaces it reads. It declares nothing
about its own type's other members: those are in the same atomic set, so
rebuilding a primary from its own history is internal to the producer and not an
edge. Acyclicity constrains external reads only.

This is what makes `ixCoversTarget` a producer precondition rather than a
planner special case: "my history reaches the target" is a question about one
producer's ability to run, asked where the producer is declared.

Add producers to the registration: sources, outputs, map version, requirements,
cost, coverage.

Block side: populate from what `snaptype.RegisterType` already carries —
`RangeExtractor` for the data, `IndexBuilder` for the indexes.

Domain side: create the registration that does not exist. Three producers are
already implemented and need naming, not writing:

| producer | sources | outputs | coverage |
| --- | --- | --- | --- |
| per-key lookup against history | the domain's own history | that domain | whole |
| commitment captured branches | the compute's branches plus an encoded anchor | `commitment` | whole |
| forward execution | `blocks` | `domains`, and the six below as it advances | whole |
| `stage_custom_trace` | `blocks` | `receipt`, `rcache`, `logs/addrs`, `logs/topics`, `traces/from`, `traces/to` | whole |

Read off the code rather than assumed, as spec §9 requires. Two corrections to
what the model first claimed:

- **`domains` is not an output of the backfill producer.** Forward execution
  writes state as it advances; `stage_custom_trace` emits only the six optional
  outputs. They are two producers with overlapping outputs, which is the
  disjunction the spec describes rather than one producer emitting everything.
- **The six outputs are already selectable.** `stagedsync.Produce` is a struct
  of six booleans built by `NewProduce` from type tokens, so a caller can ask for
  exactly the outputs that are missing. Coalescing the request without coalescing
  the write is supported by the existing producer, not something to add.

Carry the map version as data from the start, constant for now.

Verify: every registration declares at least one producer or declares itself a
source; a registration naming an output no producer emits fails at declaration.

## B — the loop

### B1 — resolution

Resolve `(type, range)` to a plan: a conjunction over a producer's sources and a
disjunction over a type's producers, recursing up the graph. Returns the ordered
steps, not a boolean — `Producible` returning yes or no is the wrong shape once
verbs differ per level.

A namespace resolves only when every type in it resolves.

Verify: a chain two deep resolves bottom-up; a missing source at the bottom
makes the top unresolvable; a type with two producers falls back to the second
when the first's source is absent; a partial producer is refused for a range
that will be published.

### B2 — coalescing

Several types needing one producer over one range are satisfied by a single run.
The run is shared; the **write is not** — an output whose range is already held
and valid is not rewritten, both because the work is wasted and because nothing
may rewrite bytes another party holds open.

Verify: one execution run requested for a range that three types need; outputs
already present are left untouched, including their mtimes.

The plan half of this is what B2 delivers: a produce step names the types the
run is for, and a type already held never enters a plan, so the write set
excludes it. The mtime half is only observable once a producer actually runs
from a plan, which is C1's wiring, and the check belongs there.

## C — invalidation, and the defect

### C1 — the planner asks the registry, a set at a time

The unwind classifies one file at a time, so it removes a whole set only while
every constituent shares the set's range. The measured failure is not a broken
set — the soak reported `orphans=0`, and the orphan count exists to catch
constituents left without a primary — it is a set removed whole and never
refilled. Breaking a set is a latent fault for the case where constituent widths
differ, and invalidation should be per atomic set regardless; `Inventory`'s
eleven verbs exist for this and have no production caller.

`overrideActionForDomain` decides refill with a `switch domain` whose premise —
"forward-exec restores every value" — is true only above the boundary. Both
regen actions apply to files with content below it, so the premise is false
exactly where it is used. Delete the switch; the planner asks which producer can
refill the range.

**Respec, from reading the code the plan is aimed at.** Two declarations in A3
were wrong, and both change what C1 can do:

- **Re-execution reads the state history, not only the blocks.** The backfill
  producer runs every transaction against a `HistoryReaderV3` positioned at that
  transaction's own txNum (`execution/exec/historical_trace_worker.go`), so the
  range's state history is as much an input as the blocks are. A read therefore
  names a source **and the form it is needed in**; holding a namespace's values
  says nothing about whether a map that runs as-of can run.
- **A producer that extends its own frontier cannot fill a hole below it.**
  Forward execution stands where its outputs already reach and goes on from
  there; standing at the bottom of a hole means restoring the state the hole is.
  So the model now refutes the switch's premise rather than merely replacing it.

With both declared, the measured failure resolves to a definite answer rather
than to a refill: rcache's straddler cannot be regenerated (no own history below
the boundary) and cannot be refilled either (re-execution needs the state
history over that range, which this node does not hold and the publisher does
not offer). That is §6 — optional, irreproducible, so **wipe and disable** — and
the availability half of it is D3. C1 makes the planner reach that answer from
the registry; C2 carries it out.

The straddler is cut at the **file boundary at or below** the unwind point.
Snapping forward retains keys re-execution will rewrite. How much that discards
is set by the merge level, not the unwind depth: a boundary inside a 128-step
file costs 128 steps.

The refill is produced **on the ladder's grid**, as aligned sets that merge
upward by the ordinary route. A single file shaped to the gap would leave the
ladder to build the canonical name from different pieces later, which is the
name-with-different-bytes defect the withholding fix already had to work around.

Verify: regenerating a gap produces the same file names, at the same widths, that
an uninterrupted run would have produced over that span.

Checked, and it found one: `BuildFiles2` builds a file per step and the merge
ladder combines them by the ordinary route, so the grid comes for free — but the
build's **start** came from `FirstStepNotInFiles`, which is `files.EndTxNum() /
stepSize`, the step *after* the last covered one. A hole below that end is not
"not in files" by that measure, so the run's output would have stayed in the DB
and never reached disk. The build now starts at the earlier of that step and the
step the run was asked to start at.

Red first: a straddler of a type with no history and a block-sourced producer is
regenerated, not removed. That test fails today with the gap the soak hit —
`rcache` cut from `256-384` to a hole below `379`.

**The backfill producer cannot yet be asked for a range.** `stage_custom_trace`
derives its start from the minimum progress across the outputs it was asked for,
via `progressOfDomains` and `firstStepNotInFiles`. It is forward-only from
wherever those already reach, so pointing it at a gap below the tip — which is
what a straddler leaves — has no expression. Giving it an explicit range is the
wiring this phase turns on.

**Done.** The mapper is extracted and has a production caller: `FinalizeUnwind`
publishes `flow.RangeRefillNeeded` once the cut is committed, and
`Ethereum.produceRefillRange` converts the txNum range to blocks and runs
`ProduceCustomTraceRange`. The subscription is async because producing a range
re-executes blocks and the unwind's caller is an admin RPC. Note that the
backfill producer had **no production caller at all** before this: the
`default_stages.go` entries are commented out and only `cmd/integration` drove
it.

**The mapper is extracted, not written.** `customTraceBatchProduce` already
takes `fromBlock, toBlock`, so the range-taking map exists one level down and no
new mapping code is needed. `SpawnCustomTrace` splits into a stage that derives
the range and a service entry that takes it: the rcache enable, `unalignProduced`,
the batch loop, the build-and-merge wait and the progress validation all move
below the split; `progressOfDomains`, `firstStepNotInFiles` and the exec-progress
read stay above it as the stage's own caller.

Checked for impact before planning the move: `integrity.ValidateDomainProgress`
compares the output's progress against `accounts` and only **warns** when it is
behind, so a mid-range refill — which legitimately leaves the output behind the
tip — does not turn into a failure at the service boundary.

Base code already flags the weakness: both functions carry
`// TODO: need better way to detect start point. What if domain/index is sparse
(has rare events).` A single-key domain is the sparse case that TODO describes,
so the detection is least reliable exactly where the defect appeared.

### C1b — tighten the read before carrying the answer out

Review of C1 found the declaration too loose to be worth having: it restated, at
a coarser grain, checks the storage layer already answers exactly, and nothing
connected the two.

**Storage is local plus archive** (user). The archive is the files: each carries
a name, the name determines its bytes, and what one node holds another can
verify and fetch. The local half is the database: no names, nobody else can
supply it, an unwind over its range deletes it, and only execution puts data
there. `Held` collapsed both into one boolean, which is three faults at once:

- **Coverage alone does not answer a history read.** `HistoryCoverageStart`
  reports the end of the *values* files when the history lives only in the
  database, so a range above that end passes the coverage check with nothing
  behind it. `RequireStateHistory` already has the second limb — a record in the
  range — and the condition was not asking for it. A `GetAsOf` whose history
  seek misses falls through to the latest value, so the replay would have
  completed and written values for a state it never saw.
- **An offered result may not rest on the local half.** An offer the node cannot
  honour from named, verifiable bytes is not an offer, and nobody else can
  supply the local half in its place. This is the availability rule stated where
  the plan is made rather than only in D3.
- **The read over-demanded.** It required every state domain including the
  commitment, where a replay reads accounts, storage and code. The storage layer
  knows which, so the condition asks it rather than listing them.

**The producer did not check what it declared.** `RequireStateHistory` has two
call sites in the parallel executor and had none on the backfill path, so the
range C1 wired could be re-executed with no history behind it. Measured: a range
with no state history ran for the full 90s test bound and failed with `nil block
23`, naming the missing block rather than the missing history. With the gate it
is refused in 0.02s. That had been true since before this work; C1 gave it a
production caller and so exposed it.

Done: `StorageHalf` (not held / local only / archived) with `Conditions.satisfies`
closing an offered plan to the local half; `stateHistoryResidency` deriving both
halves from `RequireStateHistory` and `TxNumsInFiles`; `requireReplayableRange`
gating `ProduceCustomTraceRange`; `StateHistoryProbe` narrowed from
`kv.TemporalDebugTx` to the three methods the question needs.

### C2 — wipe and disable

When an optional namespace cannot be produced or obtained over the invalidated
range: wipe to the boundary at or below, turn the namespace off, persist that it
is off, and withdraw the offer before deleting the files. A core namespace in
the same position fails instead of narrowing.

Verify: a restart does not re-enable the namespace; the resulting on-disk shape
is contiguous-then-nothing, so the existing gap check passes with **no new
tolerance** — a tolerance for gaps is a tolerance for the defect it catches.

**Done, except the measurement.** The planner's decision is a value the caller
can act on (`unwindDecision`), because cutting a file back and cutting it back
for good leave the same shape on disk: a caller that could not tell them apart
would either wipe what a refill was about to restore or keep offering what
nothing will bring back. `FinalizeUnwind` acts on it in order — record the
refusal in the datadir, withdraw the offer, stop the store writing, and only
then let the files go — and the order is now a rule rather than a comment
(`Lookup.Teardown`). The off-switch is a `kvcfg` key both startup sites consult
before enabling, so the datadir outranks the configuration: the range is no more
recoverable on the next boot than on this one.

Two things turned up on the way. `Aggregator` had `EnableDomain` and no
counterpart, so there was no way to stop the store writing a namespace that had
just been turned off. And `Disposition.Produce` has no reader anywhere, so
setting it records the decision where dispositions live but enacts nothing; the
enacting goes through `DisableDomain`. That field predates this work and is
named in the TODO rather than wired here.

**Not done: the on-disk shape is reasoned, not measured.** Removals cover the
straddler and everything above it, and the alignment checks skip a disabled
domain, so the result should be contiguous-then-nothing and the gap check should
pass untouched. Nothing has been run that shows it. The soak is what shows it.

**The soak unblocks here.** Restart the campaign at cycle 1 leg P, never at the
leg that failed.

## D — the manifest

### D1 — documents per namespace

Move `logs`, `traces`, `receipt` and `rcache` out of the core document's
sections into their own namespace documents.

### D2 — initialization from `preverified.toml`

`preverified.toml` is the ground truth before any manifest exists: written once
per datadir, read-only, fsynced, a flat sorted list of names with hashes, its
existence already the completion marker for the initial download.

Derive the documents by partitioning that list — name to type, type to
namespace. Total and deterministic; an unrecognised name becomes its own
namespace, so nothing joins core by omission. No network access, no file
renamed, no file reclassified by location.

Migration is the same operation: an existing datadir is brought forward by
re-deriving its documents from the list.

Verify: partitioning a real chain list reproduces the current core document's
membership minus exactly the types that moved.

### D3 — a source must be offered wherever what reads it is offered

Measured on the hoodi publisher: `rcache`, `receipt` and the state domains are
offered as values from step 0, with history and indexes only from step 397.
Everything below 397 is offered without its source, so on-demand reconstruction
has nothing to pull and the straddler could not have been trimmed by any node.

Either the archive offers the sources over the ranges it offers derived data
for, or it declares the derived data's availability as bounded at the point its
source ends. Both are expressible; silently offering the one without the other
is not.

Verify: a document whose derived range exceeds its source's range is refused at
generation, with the publisher's current output as the test case.

### D4 — already-published documents

A published core document naming a type that now belongs elsewhere is right
about the bytes and wrong about the grouping. Whether it stays valid, is
re-derived, or is refused is a decision to make, not to default. **Blocked on
that decision**; do not infer one.

## E — produce and publish

Split the two call sites so that producing does not entitle advertising. Cheap
now, and unpickable later if they start fused.

## TODO — rules named but not claimed here

- **The preverified list is narrowed twice.** It reaches the orchestrator as a
  synthetic manifest, so both paths already converge there, but the items are
  narrowed once as a list and again as manifest entries. The two agree by
  construction and a test now pins their frontier derivations to each other,
  so this is one rule applied twice rather than two rules. Removing the first
  application means rescoping the startup settle-watcher, which takes its
  initial set from the filtered manifest and would otherwise wait on files the
  node never fetches. Left as scope for whoever rescopes that watcher.

- **A producer reads externally only with its own-set requirement stated
  separately.** A3's declaration carries that distinction in `NeedsOwnHistory`
  and no rule says it. The other two producer rules are now written and claimed:
  coverage (`coverageAdmits`) in B1 and run sharing (`runsFor`, `writes`) in B2.

- **A read names its range.** `Read` names a source and a form; the range it is
  wanted over lives in whatever closure built the `Conditions`, so the same
  declaration means different things per caller. The conditions are built per
  unwind today, which keeps it honest, but nothing enforces that. Carrying the
  range on the read changes the `shareRuns` key and the Lean `Read`, so it is
  named here rather than done.

- **Nothing reads `Disposition.Produce`.** The produce horizon is declared,
  stored and never consulted, so a namespace's production is stopped at the
  store rather than at the disposition. Pre-existing; the reader belongs with
  whatever next consults a horizon to decide whether to build.

- **Nameability of a produced file.** Whether a regenerated or remapped file may
  be advertised and attested under the name it reconstructs. Evolving
  requirement; the structure carries the map version and keeps produce and
  publish apart so either answer lands without a rename.
- **Whether `map` grants production on request** or only the right to have
  produced. Only the first supports a remap request, so remap stays unbuilt
  until it is settled.
- **Remap transport.** §4 of the spec specifies the request; nothing here
  implements it. Local regeneration covers every case the unwind needs.

- **A mid-block resume cannot validate the straddling block's access list.**
  Blocking the soak this plan is verified by, so it is named here rather than
  worked around. A minimal-prune node resumes at a step frontier, which is
  txNum-aligned and so lands inside a block, and from Amsterdam on
  `exec3_parallel.go` requires that block's prefix history before execution may
  start. A minimal-prune node holds no history below its frontier, and nothing
  can supply it: offering it is what minimal prune means not doing, and
  step-aligned files cannot be block-aligned. The guard is upstream's and is
  deliberately tested, so whether the one straddling block may go unjudged is
  upstream's call, not this plan's.

## Not in scope

- Commitment v3 update pass — axis unspecified, ask first.
- Caplin barrier and the main merge — sequenced after a stable soak.
