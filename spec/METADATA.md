# Storage and execution: requirements

Storage and execution both need a specification, and neither has one. This is
the **requirements and informal spec** for them, and deliberately stops there.
No formal rules, no traceability rows, no ledger entries — formalising is a
separate decision about when there is time for it, not something this document
anticipates.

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
| tip high-water mark | the highest the tip has been | **nobody** | **nowhere** | execution | never falls |
| retention policy | class and window — how far back the node keeps | config (`prune.Mode`) | datadir config | node config | fixed for a run |
| retire cutoffs | the txNum below which files may be retired | `execution/stagedsync` `historyRetireCutoffs` | not persisted | storage applies the policy; execution supplies the tip | equals f(policy, tip) |
| read frontier | where reads are answered from | `db/state` `Aggregator.readFrontier`, in memory | not persisted | storage | never falls for a given policy |
| retirement applied-to | how far retirement actually got | nothing — only implied by which files are absent | not persisted | storage | monotone |
| DB prune progress | how far history tables were pruned | `db/state` `GetPruneValProgress` | DB, per table | storage | at or below the read frontier |
| visible end, files end | what a view can reach, and what is on disk | `db/state` `recalcVisibleFiles` | in memory | storage | — |

Two entries have no owner and no home at all: the tip's high-water mark, and how
far retirement got. Both are facts about the past, both are needed to read the
present correctly, and neither is written down.

## Requirements

1. **Execution owns the chain tip and its high-water mark, and publishes both.**
   The high-water mark must survive a rewind and a restart; a tip that only ever
   reports where the chain is now cannot answer anything about what has already
   been removed.

2. **Storage owns the read frontier**, and derives it from the retention policy
   and the high-water mark. Not from the current tip, because retirement already
   ran at the higher frontier and cannot be undone. Not from the directory,
   because the same listing shape is either a remnant below the frontier or a
   hole above it and only the policy says which.

3. **How far retirement got is storage's state and has to be recorded.** Today
   it is implied by which files are absent, which is exactly the inference that
   cannot distinguish a remnant from a hole.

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

## What is deliberately not here

The formal rules. Also: how a node changes class, which spans it is asked to
serve, the retirement pipeline's step ownership, and anything about the stage
loop. `spec/lean/RETENTION.md` carries the archival half of this — the two
retentions, the frontier, reclamation — bounded by the archive's own question,
and names the tip as an input rather than modelling it.
