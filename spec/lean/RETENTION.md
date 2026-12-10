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

Below the frontier means *entirely* below. Retirement removes a file only when
all of it sits below the cutoff, so a file straddling the frontier is still
read from, and admission has to draw the line in the same place. A frontier
that refused the straddler would refuse what retirement keeps, and the file
would be dropped by one pass and held by the other for as long as it exists.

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

**But a reader does not measure against the policy's current answer.** That
answer falls for two different reasons and neither returns a member retirement
has removed. A rewind lowers it, because the policy is stated against the tip.
Widening the window lowers it too, and widening is permitted — the default bump
from 100k to 262144 applies itself. A reader that followed the answer down would
read a range the node has nothing for, and hole a listing retirement had made
correct.

So the frontier is **recorded**: the highest answer the policy has ever given,
which is where the members actually start. A bounded answer raises it and never
lowers it. An unbounded one clears it, because a node that keeps everything has
no frontier at all — and the range retirement already took then reads as the
hole it genuinely is for such a node.

This is not the same as the policy applied to the tip's high-water mark, and that
difference is the whole reason the record exists rather than one more number
about the tip. After a widening the two disagree, and the high-water tip is the
one that is wrong.

The tip is execution's. The disk is storage's. Retention reads both and
owns neither, which is why it names them rather than deriving them: a frontier
computed from the directory is storage answering a question only execution can
answer. A rewind to a target below the read frontier is therefore **unreadable**
rather than absent — the node cannot serve the range, and the reason is its own
retention rather than anything wrong with the target.

## What the catalogue is for

The canonical catalogue names what the **population** has. It is not a node's
wanted set and it is not its read range. A publisher advertising a range a
bounded consumer has retired is correct behaviour on both sides. A consumer
whose read frontier follows the catalogue has adopted the publisher's retention
in place of its own.

**So the offer narrows the fetch, not the other way round.** A span the node
neither serves nor reads is one it pays disk and bandwidth to hold and can never
answer from, so both doors stay shut: `mayFetch` is `serves || mayAdmit`, and a
consumer with nothing to serve fetches only what it reads. The saving has to be
safe as well as cheap, which is the second half of the rule — narrowing the
fetch keeps every member the frontier would admit, so refusing a file can never
become a hole in the listing.

A window is placed against a tip, and a node bootstrapping has none of its own.
The tip it uses is the highest the offer reaches: its own window, measured
against a boundary the offer names. That is not the same as adopting the
publisher's retention, and the difference is the whole of this section.

## One file, one decision

A retention decision is about a file, so it has to answer from what a name
denotes and not from how the name was spelled. One file reaches a consumer under
more than one spelling: a V2 peer manifest carries a bare basename for some
entries and a layout-relative path for others, and both name the same bytes.

A filter that reads the spelling is outside the form `fetchable` has, so none of
its guarantees carry — including the one that says the saving cannot become a
hole. The cost is specific and is not a lost saving. Refusing a whole contiguous
run costs nothing, because the frontier then sits above it and no read reaches
it. Refusing *part* of one leaves the neighbours in place, so the listing is
contiguous either side and absent in the middle, coverage stops at the refusal
instead of at the frontier, and the shared cap drags the current state down with
it.

So the decision normalises the name first, through the one place that already
owns the layout. A second copy of which directory a file belongs in is how the
two spellings got different answers in the first place.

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

## Reclamation is node-local

Everything above is about ranges the chain gives meaning to. Reclamation is the
other thing a node does with its disk: give space back because it has run out.

It is **node-local configuration**, not part of the archive manifest. The
manifest describes what the population holds. What one node has decided to keep
is its own business and no peer reads it — but it has an impact there all the
same, because the node's offer is bounded by what it still holds.

Today's erigon prune modes are one such policy. A node type that has never
heard of them will still fill its disk, so the spec constrains the **effect** of
reclaiming and says nothing about the choice. `Archival/Reclamation.lean` keeps
the policy opaque for exactly that reason.

**An advertisement follows the bytes and never leads them.** Reduce the offer,
then delete. The other order leaves a window in which a peer is pointed at
bytes that are gone — the publishing rule, *a visible file is a verified file*,
read backwards.

**Reclaiming interleaves.** It is not a protocol phase and nothing sequences it
against a peer's read or against another reclamation. So the ordering above is
the whole safety argument: the window is not theoretical, it is one a peer can
land in, and it is as long as the gap between the two steps.

**Reclaiming may not take what reading needs.** Read retention is the node's own
floor, and a policy free to cross it starves the node of its own state, which no
amount of population availability repairs. A sound policy only ever offers back
spans already below the read frontier — which the read listing would have
refused anyway, so reclaiming cannot change what the node can read.

**A node may always reclaim.** The archive's guarantee is a property of the
population, maintained by leases that lapse on their own, so no node has to
decide another has failed before giving space back. Making reclamation
conditional on what peers still hold would put the failure decision inside the
node, which `AVAILABILITY.md` and `Residency` exist to avoid. That is why
soundness mentions the node's own retention and nothing else.

## What is modelled and what is not

`Archival/Retention.lean` has the class, the policy, the frontier derived from
them, the two fetch doors, and the rule that holding is not reading.
`Archival/Reclamation.lean` has the offer against the disk, the ordering that
keeps them honest, and soundness against read retention.

Neither has: how a class is chosen, when a node moves between classes, which
spans a node is asked to serve, what drives a reclamation (capacity, age, a
request), or any step of the retirement pipeline above. Those are the next
increment, and the pipeline is the part with no formal home at all.
