# Retention

What a node keeps. `Archival/Retention.lean` is the formal half; this is the
description it was written against.

The model had retirement as a *permission* — `Quorum.mayRetire` says when a
publisher may stop offering a set — and no notion of what a node is supposed to
keep in the first place. So the retire frontier in `AVAILABILITY.md` was a
boundary with no origin, and a consumer had nothing to measure a catalogue
against. That gap is where soak cycle-006 leg M came through.

## Two retentions

A node answers to two at once, and they are independent.

**Read retention** is the range it must answer reads from. It fixes the
frontier: nothing below it belongs in a read listing, and a listing that begins
at it is complete rather than short. It follows from the node's class —
`minimal`, `full`, `archive` — and the chain tip, and from nothing else.

**Serve retention** is what the node holds for the population. The archive's
defining property is that the whole canonical set is available though every
supplier holds a part, so a node is *expected* to hold ranges it never reads
from. A node contributing an old range is the archive working.

**Holding is not reading.** A span the node serves below its read frontier is
legitimate to fetch and still refused by the read listing. The code has to
carry that state — a transfer that must complete and a listing that must not
change — because collapsing the two either starves the archive or holes the
reader. Leg M holed the reader: a `minimal` consumer took the catalogue as its
wanted set, fetched an archive publisher's deep `code` history, and each
arriving file joined the read listing below the frontier. One accessor was
enough to turn a correct short listing into a holed one and stop the readable
view 18 steps below the files.

## The frontier comes from the policy, not the disk

A frontier inferred from what happens to be on disk cannot tell a **remnant**
from a **hole**: the same listing shape — a file, then a gap, then files — is
either a leftover below the frontier or a missing span above it, and only the
policy says which. Every reading that got this wrong got it wrong by asking the
directory.

So the frontier is a function of the class and the tip. Files present below it
do not move it. Files missing above it do not either — those are a hole, and a
hole is a fault.

## What the catalogue is for

The canonical catalogue names what the **population** has. It is not a node's
wanted set and it is not its read range. A publisher advertising a range a
bounded consumer has retired is correct behaviour on both sides. A consumer
whose read frontier follows the catalogue has adopted the publisher's retention
in place of its own.

## The retirement process

Retirement is the mechanism that moves the read frontier, and it is a pipeline.
Each step is specified elsewhere or not at all; this names them so the frontier
has a provenance.

| Step | What it does | Where the frontier moves |
| --- | --- | --- |
| **collate** | turns committed DB records for a step into `.kv` / `.v` / `.ef` files | not yet — the DB still holds them |
| **build** | writes the accessors a file needs to be readable (`.bt`, `.kvei`, `.vi`, `.efi`) | not yet — an unindexed file is not readable |
| **publish** | renames from the `.unverified` namespace once verified | not yet — but the file becomes visible and seedable here |
| **merge** | replaces a run of narrow files with one wider file | not at all — coverage is unchanged |
| **retire** | detaches files a merge subsumed, or that a scan no longer finds | not at all for a merge; this is bookkeeping |
| **prune** | deletes the DB records the files now cover, bounded by `KeepRecentTxnInDB` | **DB side only** |
| **drop below frontier** | deletes history and index files below the read frontier | **this is the move** |

Two things that process must guarantee, and one it does not yet state:

- **A merge must not move the frontier.** Merging is re-packaging; a listing's
  coverage before and after must be the same span.
- **Dropping below the frontier must leave the listing contiguous above it.**
  The result is a legitimately short listing, which is why a short listing is
  not a fault. Dropping a file from the *middle* is a hole and must not be
  reachable by this step at all.
- **Unspecified:** which step owns the drop, and whether the frontier is
  recorded anywhere durable. Today it is not, which is why a restart cannot
  tell a remnant from a hole without re-deriving the policy. The formal model
  takes the frontier as given; nothing yet proves the pipeline maintains it.

## What is modelled and what is not

`Archival/Retention.lean` has the class, the policy, the frontier derived from
them, the two fetch doors, and the rule that holding is not reading. It does
not have: how a class is chosen, when a node moves between classes, which spans
a node is asked to serve, or any step of the pipeline above. Those are the next
increment, and the pipeline is the part with no formal home at all.
