# The archival spec process — what exists, what is wired, what to build

*2026-12-08. Written to be argued with, not to be accepted. Every claim below
is a grep or a measurement, and the commands are named so they can be re-run.*

## 1. Where this is going

Four artefacts, for the archival process as a whole:

1. a **written spec** — prose, the thing a person disagrees with;
2. a **manifest format** — the data contract;
3. an **operational spec in Lean** — kept separate from the code, checked for
   consistency in its own right;
4. an **observable event trace** — so a running implementation can be shown to
   match, or not match, the spec.

The result must be **implementation-independent**: another client should be able
to build the archival protocol from artefacts 1, 2 and 4 without reading this
one's source. The target is the **release-2** model; today's code is a waypoint,
not the subject.

## 2. The finding: the spec is written, modelled, implemented — and not wired

`20261112-snapshot-set-lifecycle-spec.md` already specifies the file-set
lifecycle. It carries nine requirements, each, in its own words, *bought by a
soak cycle*. `setmodel` is an executable model of it — 1336 lines, eleven
scenarios drawn from observed failures, refusing eleven of eleven. `Inventory`
implements all eleven verbs.

No production code calls any of them.

| Verb | On `Inventory` | Production callers |
| --- | --- | --- |
| `Establish` | yes | 0 |
| `AddMember` | yes | 0 |
| `PublishSet` | yes | 0 |
| `Retire` / `Invalidate` | yes | 0 |
| `RemoveMember` | yes | 0 |
| `FinishSet` | yes | 0 |
| `OpenSet` / `CloseSet` / `ReadSet` | yes | 0 |
| `RewriteMember` | yes | 0 |

Two sites do issue actors — `flow/orchestrator.go` as `Downloader`,
`ops/merge.go` as `Merger` — but use them only as attribution: a `ProducedBy`
field and a log key. Identity without action.

So the specification is enforced between the model and the `Inventory`'s own
tests. The components that actually create and destroy files — block retire,
the index builders, the downloader's install and invalidate paths — mutate the
disk directly and are not party to it.

## 3. Both of today's failures are requirements this spec already states

Neither is a gap in the specification. Both are conformance gaps, and the spec
named each class a month before it happened.

| Failure | Requirement | The spec's own section |
| --- | --- | --- |
| Canonical `.seg` installed over a locally built `.idx`; every header lookup but the first read mid-word and the node panicked | **R8** — a reader is bound to the generation it opened and must not see a member written by another | §6.1 *Generation mixing between primary and accessor* |
| Block retire produced a name the downloader had in flight; whichever copy landed second sat beside the other's accessor | **R6** — nothing may create a member of a set being destroyed; **R9** — each verb belongs to exactly one actor | §6.2 *Index rebuilt over a registered torrent* |

This is the argument for artefact 4 in one line: **the tests could not have
caught either, because the model and the `Inventory` agree with each other and
production bypasses both.** A trace is the only check that fails when a
component declines to participate. A conformant trace must contain
`Establish`/`Add`/`Publish` for every set that appears on disk; a node that
never emits them is visibly non-conformant, however green its tests are.

## 4. What the spec already decides, that we had been treating as open

**Does a name determine its bytes?** It must, and today it does not. The
compressor itself is deterministic - measured byte-identical across repeated
runs and across worker counts of 1, 4 and 8 - so every difference below is a
difference of *inputs or settings*, not of the compressor.

**An uncompressed file is not itself a defect.** `dumpRange` sets `noCompress`
for ranges shorter than `Erigon2MergeLimit` and writes them with
`AddUncompressedWord`; that decision reads only the range length in the name,
so it is deterministic and intended - build fast, merge later. The soak node's
`v1.1-4000000-4030096-transactions.seg` is byte-identical by sha256 to the
`AddUncompressedWord` encoding of its own content, which is the rule working,
not failing.

The violation is narrower: **whether a given name is compressed depends on
which producer wrote it.**

- `noCompress` makes a 10,000-block range uncompressed when the dump writes it.
- The merger applies no such rule and compresses whatever target it produces,
  including a 10,000-block one.

Both encodings of that name exist: the publisher holds a compressed
`v1.1-003440-003450-transactions.seg`, and the soak node held an uncompressed
`v1.1-004130-004140-transactions.seg`. Re-compressing the publisher's own
316110 words reproduces its size exactly under `seg.DefaultCfg` (33,372,847)
and not under the dump's `BlockCompressCfg` (34,269,745), which identifies it
as merger output. The claim here is about the encoding chosen for a name, so
the two files holding different content does not weaken it.

What would settle it beyond doubt is producing one range both ways on one node -
a direct dump against a merge of its sub-ranges - and comparing the bytes.

So the earlier reading was wrong in both directions. Divergence between
generations is legal under R7 and R8, but that licence was being used to excuse
a file whose bytes depend on which code path assembled it. **Determinism of the
bytes written for a given name is a requirement**, and the fix is to key both
the compress decision and the settings to the file's type and coordinate - what
its name already says - rather than to the producer that happened to run. Until
then the `chain.toml` comparison cannot distinguish a real divergence from an
assembly difference, which is the sense in which its "retire bug" message
misleads.

## 4a. Parts until confirmed — the mechanism already in the tree

R4 and R5 say a set becomes readable in one step and is destroyed in one step.
The downloader already implements that, and does it by naming: the torrent
client is given `UsePartFiles` (`db/downloader/downloader.go:2664`), so it
writes `<name>.part` and renames to the final name on completion. A reader
never sees a partial file under a real name, and a part cannot be mistaken for
the artefact.

The local producers do not. `dumpRange` passes `f.Path` - the final `.seg`
name - straight to `seg.NewCompressor`, and on failure calls
`RemoveFile(f.Path)`. Index builders do the same: the destination is derived
from the primary's own directory (`db/snaptype/type.go:557`,
`db/snaptype2/block_types.go:257`), so an accessor is written over whatever
sits at that name. Partial artefacts are therefore created under real names and
cleaned up afterwards, rather than never existing.

**The model to follow is the torrent one: every constituent is a part until the
set is confirmed.** That is the same statement as `establishing(by, gen)`
holding members until `finish`, so the spec state would be expressed by the
filesystem rather than tracked beside it. What it buys, beyond atomicity:

- A verifying rebuild is just a part that is never confirmed. No copy of the
  primary, and no way to clobber the accessor being checked - which is what
  makes the offset-level conformance check affordable instead of slow.
- Two producers racing one coordinate collide at confirmation, where ownership
  is already decided, instead of in the bytes of a live file. That is the shape
  of 2026-12-08's panic: retire wrote a canonical `.seg` name while the
  downloader owned it, and a reader got one producer's primary beside the
  other's accessor.
- Destruction gets the same handle: a set being destroyed is no longer at its
  real name, so R6 (nothing may create a member of a set being destroyed)
  stops needing a guard per producer.

### One part namespace per filler

A producer must not reuse `.part`. That suffix belongs to the torrent client
and the tree is written around it: `db/datadir/reset/reset.go:384` strips it to
recover the final name, treating `X.part` as "X, incomplete";
`node/components/storage/provider_unwind_finalize.go:139` *clears* `.part`
files; `node/components/storage/flow/orchestrator.go:1090` reasons about a
concurrent `.part` to final rename. A retire or index build writing
`<name>.part` would be deleted mid-build by the unwind finaliser and misread by
reset as a half-downloaded file. `.tmp` is no better: it is swept or skipped by
the file scanners (`db/snaptype/files.go:501`, `db/version/file_version.go:301`)
and already carries unrelated meanings in `db/state/squeeze.go` and
`db/state/commitment_convert.go`.

So a local producer needs its own suffix, and the rule behind that is worth
stating rather than treating as a naming accident: **a part namespace belongs to
exactly one filler.** The model allows several actors to establish, and each
needs incomplete state that no other actor's cleanup can touch. A shared part
namespace puts two fillers in one namespace, which is the same shape as the
cache line with two fillers in `spec/lean/LOOKUP.md` - the whole of
2026-12-08's panic. One filler per line, one namespace per filler.

The suffix for a local producer's parts is **`.unverified`**, which names the
state rather than the shape: the file is written and not yet confirmed, and
**verification is what promotes it**. That puts the entry-against-contents
checks (`20261205-snapshot-distribution-and-manifest.md` §9.1) on the critical
path instead of in an offline command - a producer writes
`<name>.unverified`, the checks run, and the rename to the final name is the
confirmation. `publish` in the model is that rename.

**The invariant: a visible file is a verified file.** The suffix has to be
invisible to the scanners that build the visible-file set, so a part is never a
candidate member - the downloader's `.part` already has that property and
`.unverified` must be given it.

Stating it that way is worth more than the safety it buys. `recalcVisibleFiles`
is dense - aligned minimax, dependency presence, `stoppedBy` labels, holes -
and a reader currently has to work out for themselves whether a half-written
file could enter the set. Once visibility presupposes verification, the first
rule is trivial and everything after it operates only over verified
candidates, so none of that complexity is load-bearing for safety any more.
It decides *which* verified files are visible, not whether an unfinished one
might be.

This is a mechanism, not a new requirement - R4 to R6 already say it. It is
listed here because the gap analysis's answer to ownership was "wire the
verbs", and the verbs are cheaper to wire against parts than against live
names.

## 5. The one thing the spec does not settle

Both `Builder` and `Downloader` hold `Establish`, `Add`, `Publish` and
`Rewrite` in the verb table. The spec says each verb has exactly one actor
*kind*; it does not say which of the two owns a **given** coordinate at a given
moment, nor what the other must do when it does not.

That is the question `75ff6cf9da` and `cdecb74a02` answered by hand, in
`dumpRange`, with two local guards. Three producers now behave differently:
the index builder asks about index names, retire asks about data names, and the
merge paths and `db/state` ask nothing. Deciding this by hand once per producer
is how `6be5cda747`'s deferral ring was built — three guards each deferring to
another until a file was left to nobody.

**Ownership is the first thing to model in Lean**, because it is the one
question where hand-written guards have already produced a cycle, and a cycle
is exactly what a model finds and a test does not.

## 6. Plan

1. **Wire the verbs.** The gap is not specification and not modelling; it is
   that no producer calls them. Until then every requirement is advisory.
2. **Model ownership in Lean.** States, actors, verbs, and the ownership
   relation; show that the rules exclude both of today's failures and admit no
   deferral cycle. Keep it readable as an argument — named invariants with
   stated intent, not a dense encoding.
3. **Define the trace.** Event names and fields, implementation-independent,
   sufficient to decide each requirement. One prerequisite is already known: a
   trace cannot decide R8 today, because the lifecycle line
   `advanced file=…idx to=Indexed` never says which generation of the primary
   the accessor was built from.
4. **Check real logs against the model**, as a post-leg gate in the soak, so a
   failure is localised to the first illegal transition rather than to the
   crash that follows it.

Steps 2 to 4 are independent of the code and can proceed while a soak runs.
Step 1 is a code change and belongs with the next rebuild.

## 7. Out of scope here

- The written spec and manifest format already exist in part
  (`20261112-snapshot-set-lifecycle-spec.md`, `20261201-snapshot-name-rules.md`,
  `20261205-snapshot-distribution-and-manifest.md`). This document does not
  restate or supersede them; it records what they already decide and where
  conformance is missing.
- Why a body carried a stale `BaseTxnID` after a deep unwind, which produced a
  transactions segment holding 204 distinct transactions repeated once per
  block. Guarded at `0c5215e08e`; the cause needs the chaindata from the moment
  and is not a specification question.
