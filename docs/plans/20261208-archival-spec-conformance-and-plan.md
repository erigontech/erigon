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

**Does a name determine its bytes?** No — and that is deliberate. R7 and R8 are
written in terms of *generations*: one coordinate may have successive
generations with different bytes, and the rule is that a reader is pinned to
one. So a re-retire producing bytes that differ from the publisher's is **not**
a violation. Measured on the soak datadir: a locally retired file holds exactly
the records canonical holds — headers 10000 against 10000, transactions 284456
against 284456 — and is 1.7 to 1.9 times larger, because canonical is the
publisher's compression and a local build does not reproduce it.

What *would* violate the spec is publishing a local generation under a
published name, or letting a reader straddle two. The `chain.toml` self-check
reporting "28 entries diverge from canonical (retire bug)" is therefore
misnamed: divergence between generations is legal, and the question it should
be asking is which generation is advertised.

**But the answer differs between a set's members, and that is new.** A primary
is not reproducible: its bytes come out of the compressor, and a local build
does not reproduce the publisher's. An accessor now is — `0a170d6aa5` made the
transactions indexes read the datadir salt, which was the last builder drawing
a random one, and that salt is distributed with the snapshots rather than
generated locally. So every accessor is a function of the primary it indexes
and a value the whole population shares.

That asymmetry decides what a comparison between two nodes can mean. Comparing
primaries can never agree and should not be attempted. Comparing accessors can
agree, and a disagreement is then real information: either the primaries differ
or the salts do. It also means an **accessor** can be content-addressed while
the set it belongs to cannot, so if any member of a set is to carry a hash in
the catalogue, the accessors are the members that can.

It does not settle whether accessors *should* be compared, or built locally
inside a published range at all. It settles that the comparison is now capable
of a meaningful answer, which it was not before.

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
