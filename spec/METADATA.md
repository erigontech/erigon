# Storage and execution: requirements

Storage and execution both need a specification, and neither has one. This is
the **requirements and informal spec** for them: what each component owns, and
the invariant it owes.

What the system as a whole must guarantee, as opposed to what each component
owes, is in [`PROPERTIES.md`](PROPERTIES.md). The two are counterparts: this
document reasons about one component at a time, and that one states what no
single component can.

One part of it has since been formalised. The coordinate system — txNum against
step, and where the writable store hands over to published files — is now
`spec/lean/Storage/Coordinates.lean`, described in
[`lean/COORDINATES.md`](lean/COORDINATES.md), with rules and traceability rows
like any archival module. It was taken first because the conversions were the
arithmetic every site re-derived and two sites derived differently. The rest of
the requirements below stay informal; formalising more of them is a separate
decision each time, not something this document anticipates.

## What the work actually is

It is a **metadata refactoring**. None of the behaviour below is missing: a node
prunes, retires, reclaims, rewinds and reads, and has done for releases. What is
wrong is the *metadata* — which component computes each piece, which component
owns it, whether it is written down at all, and which invariants it owes. Every
defect in this area so far has been one component deriving a fact another
component owns, usually from the directory.

So the deliverable is not new mechanism. It is an inventory, an owner per entry,
and the invariant each entry has to hold.

## The inventory

| Metadata | What it means | Computed by | Persisted | Owner it needs | Invariant it owes |
|---|---|---|---|---|---|
| chain tip | where the chain is now | execution (`stages.Execution` progress) | DB; falls on unwind | execution | — |
| highest frontier the policy has asked for | where the members actually start | `db/state` `Aggregator.SetReadFrontier` | DB, `PruningValsProgress` | storage | raised by a bounded answer, cleared by an unbounded one |
| retention policy | class and window — how far back the node keeps | config (`prune.Mode`) | datadir config | node config | fixed for a run |
| retire cutoffs | the txNum below which files may be retired | `execution/stagedsync` `historyRetireCutoffs` | not persisted | storage applies the policy; execution supplies the tip | equals f(policy, tip) |
| read frontier | where reads are answered from | `db/state` `Aggregator.readFrontier`, in memory | derived from the row below | storage | never falls for a given policy |
| DB prune progress | how far history tables were pruned | `db/state` `GetPruneValProgress` | DB, per table | storage | at or below the read frontier |
| visible end, files end | what a view can reach, and what is on disk | `db/state` `recalcVisibleFiles` | in memory | storage | — |

Every entry now has an owner and a home. Two did not when this was written: how
far retirement got, and the tip's high-water mark. The first is now storage's
recorded state. The second turned out not to be needed, and not to be the right
number either — see requirement 1.

## Requirements

1. **Execution owns the chain tip and publishes it.** One number, and no history
   of it. *Done, and narrower than it started.*

   This asked for the tip's high-water mark as well, on the reasoning that a
   reader needs a frontier that survives a rewind. It does, but the high-water
   tip is the wrong way to get one. `prune.EnsureNotChanged` permits retention
   window changes in both directions, and widening does not bring already-retired
   members back — so the policy applied to the highest tip names a range the node
   has nothing for, and a reader measuring against it reopens the hole it was
   meant to close. What a reader needs is where the members *start*, which is the
   highest answer the policy has ever given. That is requirement 3, and it leaves
   execution with nothing extra to keep.

2. **Storage owns the read frontier**, and derives it from the retention policy
   and what retirement has already applied. Not from the current tip alone,
   because retirement ran at the higher frontier and cannot be undone. Not from
   the directory, because the same listing shape is either a remnant below the
   frontier or a hole above it and only the policy says which. *Done* —
   `Aggregator.SetReadFrontier`.

3. **Where the members start is storage's state and has to be recorded.** It used
   to be implied by which files are absent, which is exactly the inference that
   cannot distinguish a remnant from a hole. *Done* — the highest frontier the
   policy has asked for, recorded per entity in `PruningValsProgress`, raised
   only, cleared by a policy that retires nothing, and restored at `OpenFolder`
   before the gap check reads it. A rewind keeps it, a restart keeps it, a
   widened window keeps it, a narrowed one raises it.

4. **DB prune progress never exceeds the read frontier.** A node that pruned its
   history tables past what its files can answer has a gap, and it is a fault in
   the datadir rather than in anything it is asked.

5. **A rewind below the read frontier is unreadable, not absent.** The members it
   would execute from are gone on purpose, so execution must refuse the target as
   a datadir fault rather than proceed and compute from state no level could
   show. This is the retention form of an invariant Erigon already holds — no
   unwind beyond the data in the snapshots.

6. **No component derives another's metadata.** A frontier computed from the disk
   is storage answering a question only execution can answer, and that is the
   shape every defect here has taken.

7. **A read at an admitted coordinate is reproducible.** Two reads of one
   coordinate, from inputs that have not changed, give one answer. The archival
   rules model every level's answer as a function of its inputs, so this is
   assumed throughout and stated nowhere, and nothing measures it. *Not done* —
   and it is the requirement a soak failure has already exercised: after a
   shallow unwind, re-execution computed two different state roots for one block
   while the read frontiers were whole, so the fault was in the value computed at
   an admitted coordinate rather than in which coordinates were admitted.

   This is execution's requirement, not storage's. The archival rules say which
   coordinates a level may answer about and what it may say; they have nothing to
   say about whether the value computed at an admitted coordinate is right, or
   the same twice. Until execution has a spec, a determinism violation cannot be
   stated as a rule violation at all, which is why this sits here rather than in
   `spec/lean/`.

## What is deliberately not here

The formal rules. Also: how a node changes class, which spans it is asked to
serve, the retirement pipeline's step ownership, and anything about the stage
loop. `spec/lean/RETENTION.md` carries the archival half of this — the two
retentions, the frontier, reclamation — bounded by the archive's own question,
and names the tip as an input rather than modelling it.
