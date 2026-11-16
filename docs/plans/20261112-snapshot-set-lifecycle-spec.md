# Snapshot file sets — existence lifecycle spec

| | |
| --- | --- |
| Component | `node/components/storage/snapshot`, `db/state` |
| Status | Implementation in progress. The model, the conformance baseline and the set lifecycle have landed; the component's producers and removers are being routed through it. |
| Completes | [`20260501-storage-lifecycle-spec.md`](20260501-storage-lifecycle-spec.md) |
| Executable model | `node/components/storage/snapshot/setmodel` |
| Audience | Contributors to storage and snapshot distribution |

The key words MUST, MUST NOT, SHOULD and MAY are used as defined in RFC 2119.
Sections marked *(informative)* are non-normative.

## 1. Scope

This document specifies the existence of a snapshot **file set**: how a set
comes into being, how it is read, and how it is destroyed. It covers the
primary, the accessors built from its bytes, and the metainfo that hashes
them, as one unit with one identity.

It does not change the on-disk format, the file naming, the manifest, or the
import lifecycle of `20260501-storage-lifecycle-spec.md`. That lifecycle stays
exactly as it is; this one sits beside it.

## 2. Why a second lifecycle *(informative)*

`LifecycleState` models a file's **import**: Declared → Downloading →
Downloaded → Indexing → Indexed → Validating → Advertisable. It is monotonic,
per file, and has no terminal state. The words *retire*, *destroy*,
*invalidate*, *generation* and *replace* appear three times in that entire
specification.

So destruction never got a model. It got mechanisms, one per incident:
`producing`, `building`, `retired`, `FilesItem.canDelete`,
`refcount`/`pendingDeletes`, and the driver's `clearRetiredGoneFiles` sweep.
Six answers to one question, each keyed by **filename**, while every invariant
they are defending is a property of a **set**. That granularity mismatch is the
defect. Each fix in the 2026-10/11 series was a per-file workaround for a
set-level rule, which is why the failure moved later each cycle without
stopping.

The requirements below are not proposals. Each one was bought by a soak cycle.

## 3. The set

### 3.1 Identity

**R1.** A set is identified by its `Coordinate` — `(type, from, to)` — and a
**generation**. A replacement of the same coordinate is a new generation, never
a mutation of the old one.

The coordinate is what the name encodes, never the name itself: members carry
independent version prefixes, so `v2.2-commitment.330-331.kv` pairs with
`v2.1-commitment.330-331.kvi`.

### 3.2 Membership

**R2.** Membership MUST be declared once, by the type that produces the set,
and MUST NOT be re-derived from a file name at a call site.

**R3.** The metainfo is a member. A `.torrent` sidecar belongs to the set as
much as the bytes it hashes do, and there is one per member that has bytes —
not one per set.

R3 is not a tidiness rule. A sidecar left behind condemns the replacement of
the file it described, and a sidecar that exists stops a new one being minted,
so nothing heals it.

### 3.3 States

```
  Absent ──► Establishing ──► Complete ──┬─► Retiring     ──► Absent
                   │                     └─► Invalidating ──► Absent
                   └──────────────────────► Invalidating ──► Absent
```

A set is readable in `Complete` and in no other state.

## 4. Requirements

**R4 (atomic establish).** A set MUST become readable in one step, with every
declared member present. No reader and no peer may observe a partial set.

**R5 (atomic destroy).** A set MUST be destroyed in one step, leaving no
member — accessor or metainfo — behind.

**R6 (no birth during death).** Nothing may create a member of a set that is
being destroyed, or of a set that does not exist.

**R7 (no rewrite under a reader).** Nothing may rewrite the bytes of a member
that anything holds open. A peer serving the file counts as holding it open.

**R8 (generation binding).** A reader is bound to the generation it opened. It
MUST NOT see a member written by any other generation, and a generation MUST
NOT be destroyed while a reader holds it.

**R9 (an actor owns each verb).** Each transition belongs to exactly one kind
of actor. An observer — the directory sweep in particular — MUST NOT mutate.

R9 is the rule the others rest on: a verb with no owner is a verb anyone may
call, and that is how four separate code paths came to create accessors.

## 5. Verbs

| Verb | Actor | Meaning |
| --- | --- | --- |
| Establish | Builder, Downloader | begin a generation; fixes the declared membership |
| Add | Builder, Downloader | a member's bytes have reached the disk |
| Publish | Builder, Downloader | the only way into `Complete`; refused unless complete |
| Retire | Merger | begin destroying a superseded set |
| Invalidate | Validator | begin discarding a set whose bytes were rejected |
| Remove | Merger, Validator | unlink one member during destruction |
| Finish | Merger, Validator | end destruction; refused while a member or a reader remains |
| Open / Read / Close | Reader | take, use and release a hold that pins the generation |
| Rewrite | Builder, Downloader | replace a member's bytes in place |

A caller that cannot name every member of the set it is about to create cannot
call Establish. That is the point: `Aggregator.BuildKVAccessors` takes two path
strings and has nowhere to ask whether the primary still lives, so under this
specification it cannot exist in its present form.

## 6. What this supersedes

Three design decisions were left open for a ruling. All three are answered
here, by the same structure rather than by three separate mechanisms.

### 6.1 Generation mixing between primary and accessor

A publisher rebuilt a tip step between a consumer's two downloads. The consumer
took the accessor from generation A and the primary from generation B, and died
in `seg.Getter` indexing past the end of the file. The open question was
publisher-side hold versus consumer-side generation binding.

**Answered by R1 and R8.** Binding is not a choice between two sides: the
reader's hold names the generation, so a mixed pair is not representable. A
publisher-side hold remains available as an optimisation, not as the
correctness mechanism.

### 6.2 Index rebuilt over a registered torrent

Driving the global `BuildMissedIndices` from a per-file lifecycle event
rewrote `.idx` files 79 seconds after their `.torrent` was made from the
downloaded bytes. Fifty of seventy-four were newer than their sidecar,
`infohash_match` rejected them, and the publisher advertised nothing. Three
directions were on the table: gate the builder on download completion, make the
builder adopt a file that is already present, or re-register the torrent after
a rebuild.

**Answered by R6 and R7.** The rebuild was a write to a member of a set that
was already established and already being served. The third direction —
re-register after the fact — is detection, and is rejected. The second is
correct but incidental: a present complete file is not a missed index, which
follows from R6 rather than needing its own rule.

### 6.3 Atomic establishment needs state, not a visibility bound

Every atomic-set mechanism so far gated *visibility*: readers do not see the
set until all members are present. That is a barrier at the end, not mutual
exclusion during construction. While the set is being established two producers
can still act on the same bytes — one minting a sidecar from them, another
rewriting them — and neither is "visible", so the bound is satisfied and the
inconsistency happens anyway.

**Answered by the `Establishing` state and R6.** The set has state *during*
construction, which producers must respect, and membership of a set in
`Establishing` is the mutual exclusion that visibility alone never gave.

The in-tree comment that states the wrong assumption outright, at
`DirtySegment.OpenIdxIfNeed` (`db/snapshotsync/snapshots.go`) — "an unindexed
segment is never visible … so building its index races nobody" — is false for a
publisher, and goes when this lands.

## 7. Implementation

### 7.1 The set becomes the unit `Inventory` manages

`Inventory` already holds the right machinery: `refcount`, `pendingDeletes`,
`subs []chan ChangeSet`, a per-entry `LifecycleState`. All of it is keyed by
filename string. The work is to key it by set:

- state, refcount and deferred-delete move from filename to `(Coordinate,
  generation)`;
- `producing`, `building` and `retired` — three mark maps answering one
  question — collapse into the set's state;
- a reader takes a handle on the set, so refcounting the primary pins the
  accessors with it.

**The lifecycle has landed** (`snapshot/set.go`). A coordinate is not a set:
the key is the coordinate plus the kind of primary, because a domain's `.kv`,
its history `.v` and its index `.ef` cover the same range and none is a member
of another. `SetKeyOf` names the set any member belongs to, including a
segment index, which is named after the index rather than the segment.

The eight verbs are on `Inventory`, each refusing under the requirement it
enforces: `Establish`, `AddMember`, `PublishSet`, `Retire`, `Invalidate`,
`RemoveMember`, `FinishSet`, and `OpenSet`/`ReadSet`/`CloseSet`/`RewriteMember`.
`Establish` takes the primary and asks §7.2 what the set contains, so a caller
cannot declare a membership of its own.

What remains is to route the component through it: the producers of §7.3 and
the removers of §7.4. Until that lands the registry is a model the component
agrees with rather than one it obeys, and the three mark maps are still there.

### 7.2 One membership function — done

The cheapest step paid immediately: one membership function, plus a test that
the existing derivations agree with it. There were three and they disagreed —

| Derivation | Said |
| --- | --- |
| `FileEntry.Dependencies` | `.kv → .kvi` only; dead in production, nothing sets it |
| `accessorExtsByPrimary` | `.kv → .kvi .bt .kvei` |
| `AccessorIndex.Has` | true if *any* one of them was present |

— and none of them included the metainfo.

`Members(primary)` answers from `statecfg.Schema` and
`snaptype.Type.Indexes()`. What it found, which no static map could have said:
**which accessors a set has is per-entity.** Accounts, storage, code and
receipt carry a btree and an existence filter; commitment and rcache carry a
hashmap. The union is correct for no entity in particular, so `AccessorsOf`
claimed a stray `.kvi` as a member of an accounts set, and `AccessorIndex.Has`
— whose caller advances an entry to `LifecycleIndexed` — answered true on a
`.kvei` alone, advancing a set whose btree was never built.

A txNum-named set carries `v4.0` throughout rather than the schema's current
version, which is what its builders do.

### 7.3 The creation sites

**Two have landed.** The v4 emit's accessors now stage beside the primary's
`.regen` and move with it: published when the rename lands, discarded when the
unwind rolls back or the rename fails. Before, they went straight to their live
names while the primary was still staged, and an abandoned unwind left them
there for good.

`publishAccessors` now asks both liveness questions. Being in `dirtyFiles` does
not mean being on disk: the 2026-11-12 orphans were written 0.6s *after* an
unwind unlinked their primaries, by a build whose mmap still read the deleted
inode and whose gate only checked the btree.


**The verb has landed.** `BuildKVAccessors` was itself added to fix an earlier
incident: the regular path never fired for mode-C v4 emits and left a `.kv`
with no accessors. The remedy for one incident created a second creation path
outside the aggregator's bookkeeping, and that path went on to produce the
orphans. Gating each site in turn would have been the third patch of the same
invariant, and nothing would have stopped a sixth site being added for the next
incident — the spec counted four, and routing them found a fifth.

Under R2 and R9 these are not sites to gate. They are one verb with one owner,
and `buildAccessorSet` is now it:

| Site | Through the verb |
| --- | --- |
| `Domain.BuildMissedAccessors` | yes — one sweep per set, not per accessor kind |
| `Aggregator.BuildKVAccessors` | yes |
| collate/build in `domain.go` | yes |
| the v4-tail retire builder in `domain.go` | yes — the fifth site |
| post-merge accessors in `merge.go` | yes |

The verb reads the entity's declared accessors, writes each at a staging path
and returns them as one set, so no caller names a membership of its own or
publishes half of one.

**The primary stages with them.** A collated or merged `.kv` used to appear at
its live name when the compressor renamed it and its accessors minutes later;
a scan landing in that window sees a primary with no accessors and schedules a
global rebuild — §6.2's mechanism. The primary now takes the same staging name
and publishes with the set, primary first, so an interruption leaves a primary
whose accessors can be rebuilt rather than accessors with nothing to index. A
member left staged by a dead process is dropped when the aggregator opens.

### 7.4 The removal sites

In `node/components/storage` today: 11 `Inventory.RemoveFile` call sites, one
`RetireFile`, one `Drain`, and 37 `dir.RemoveFile` unlinks. The inventory half
routes through Retire/Invalidate/Remove/Finish; the disk half becomes Remove,
which is refused outside a destruction.

**The cascade has landed.** `RemoveFile` and `RetireFile` of a *primary* take
the set built from it, so the inventory cannot hold an accessor whose primary
it has dropped — the orphan the disk-clean assertion counts, at the inventory
level. The cascade runs one way: an accessor may still be dropped on its own,
to be rebuilt, and a coordinate's other sets are untouched. What remains is to
route the call sites through the named verbs, so a removal declares which
destruction it belongs to. That waits on §7.1: a call site can only name
`Retire` or `Invalidate` once the set registry is the authority rather than a
model kept alongside the three mark maps.

**Advertising is already gated on the set**, and a second gate was tried and
removed. Every production path to Advertisable goes through `AdvanceTo`: for a
primary that means first passing the Indexed gate, which asks the disk for
every accessor §7.2 declares, and the aggregator's own callback is later still
— a file is visible there only once its accessors opened. `MarkAdvertisable`,
where the extra gate was put, has no production caller at all.

Two findings worth keeping for anyone who revisits this:

- Producers disagree on the spelling of a state file's name — the lifecycle
  scan registers layout paths, `Provider` normalises to the bare basename —
  so any membership check must match by basename or a present member reads as
  missing.
- A refusal has to be retried. `BuildOnValidation` discards `AdvanceTo`'s
  result, so a file refused once advances only when the sweep dispatches it
  again. A gate that is not certainly retried is the publisher-silent failure
  mode.

### 7.5 Staging

Staging already works and stays. A member is written at a staging path and
renamed into place as the publish step, so a file in flight is invisible to the
directory scan and to the harness. Every accessor writer already writes a temp
and renames, so no writer needs changing.

## 8. Conformance

`setmodel` is an executable model of this specification. It imports nothing
from the storage component, so it can say what the component ought to do
without inheriting what it does. Eleven scenarios, each drawn from an observed
failure, must be refused citing the requirement that failure bought, and must
be reachable when the rules are switched off. A seeded interleaving search
checks that the rules imply five state properties written independently of
them.

The scenarios are data, so the same eleven drive the model and the real
`Inventory`. The baseline was measured at `2799c7df8a` and is re-measured by
the same tests as each step lands:

| Measurement | At `2799c7df8a` | Now |
| --- | --- | --- |
| R2, R3 — the set production declares | **met** | **met** |
| Verbs the `Inventory` has no counterpart for | 4 of 11: Establish, Retire, Invalidate, Finish | none |
| Scenarios the `Inventory` refuses | 0 of 11 | 11 of 11 |
| Retiring a primary | leaves both accessors — the Phase 5 failure, at unit scale | `FinishSet` refuses while either survives |
| Invalidating a set | leaves all three sidecars | `FinishSet` refuses while any sidecar survives |
| Publishing | a primary is advertisable with none of its accessors present | `PublishSet` refuses a partial set |
| A held view | pins a clone of the record, not the bytes | a hold pins the generation; destroying it is refused |

One scenario is not refused but **unrepresentable**: a set cannot be declared
without the metainfo that hashes it, because `Establish` takes a primary and
reads the membership from the schema. That is a stronger answer than a refusal
and the conformance suite distinguishes the two, so a verb lost from the API
cannot pass itself off as conformance.

A `.torrent` is still filed as a *primary* of the coordinate it hashes by the
file-entry half. `SetKeyOf` places it correctly; `PopulateFromName` does not,
and that is part of routing the component through the registry.

## 9. Out of scope

- The global E2+E3 index scan is still driven from a per-file lifecycle event.
  This specification makes the resulting races illegal; it does not make the
  scan cheaper or rarer. Narrowing the trigger is separate work.
- Caplin's beacon archive is not yet a set under this model.
- Block files carry a block range and acquire a step range only once a
  commitment-derived binding maps them. Their coordinate is unaffected, but the
  alignment rules of the import lifecycle continue to apply unchanged.
