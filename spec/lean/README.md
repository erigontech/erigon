# The archival operational spec, in Lean

This models the archival file-set lifecycle **separately from the code**, so the
rules can be argued about without reading any implementation. It is one of four
artefacts:

1. a written spec — `docs/plans/20261112-snapshot-set-lifecycle-spec.md` and
   friends;
2. a manifest format — `docs/plans/20261205-snapshot-distribution-and-manifest.md`;
3. **this** operational spec;
4. an observable event trace, so a running implementation can be shown to match
   it, or not.

The target is the **release-2** model. Today's code is a waypoint.

This set covers the **archive**, bounded by the components that implement it,
plus one module **below** it: `Storage/Coordinates.lean` states the coordinate
system — txNums, steps and the handover from the writable store to published
files — that the archival modules all express their spans in and none of them
defines. See [`COORDINATES.md`](COORDINATES.md).

The rest of storage and execution is still informal: `spec/METADATA.md` holds
their requirements, which component owns each piece of metadata, and the
invariant each owes.

That list is the model's **scope** — which questions are specified where. It is
not the document **layering**, which runs informal spec → formal spec →
traceability → notes and is described in [`READING.md`](READING.md) and in
`AGENTS.md` § Spec-Driven Development. Start at `READING.md` if you have not
read this set before.

## Status

**Checked.** Builds clean under Lean 4.36.0 with no `sorry`: every theorem in
`Archival/Ownership.lean` and `Storage/Coordinates.lean` is proved.

```sh
cd spec/lean && lake build
```

Needs `lean`/`lake` on `PATH` (elan installs both). The first draft of this
model was written without a toolchain and did not compile — an opaque `Prop`
used in an `if`, doc comments between match arms, and a `where` block that
could not elaborate. Worth remembering before trusting an unchecked model: the
errors were in the parts that looked most like prose.

## Two layers

`20261112`'s file-set lifecycle is the **inner workflow**: what one node does to
its own files, where the actors are a builder, a downloader, a merger and a
validator, and the question is who may touch a set and when.

`Archival/Quorum.lean` is the **outer workflow**: what a population of nodes
agrees, what a node says about itself, and what a consumer does while the
agreement moves. The inner rules are its preconditions — a node cannot advertise
a set the inner workflow has not published, and a canonical transition cannot
retire a set the inner workflow still holds open.

| File | Layer | Covers |
| --- | --- | --- |
| `Archival/Ownership.lean` | inner | set states, verbs, ownership of a coordinate, generation binding |
| `Archival/Quorum.lean` | outer | quorum and its transitions, quorum growth and shrinkage, the offer, consumer timing |
| `Archival/Roster.lean` | outer | who counts: the agreed roster, roster change as a protocol act, and where age may sit |
| `Archival/Residency.lean` | outer | who holds the bytes: pieces, leases, availability as a property of the population |
| `Archival/Admission.lean` | outer | which population a count is measured against: who may admit to the archive, pinned to the coordinate's era |
| `Storage/Coordinates.lean` | below both | txNum against step, the files/writable-store handover, and what each setHead mode does to coverage |

## What residency added, and what it corrected

The outer layer originally had two documents — the catalogue and the offer —
and treated "someone can serve this" as the offer's business. The offer is a
property of **one node's whole disk**: `mayAdvertise` demands `setComplete`.
That cannot express the thing the archive actually needs, which is that every
*piece* is held by *someone* whose lease still stands. `Residency.lean` adds
that axis, and `availability_needs_no_complete_holder` is the theorem the older
model could not state: an archive can be whole when no single node is.

It also states the direction `offer_does_not_confer_quorum` did not cover.
Holding the bytes confers no belief, and — the one worth writing down — belief
implies nothing about residency: a binding can hold quorum with not one piece
of it held anywhere. That is a real failure mode the prose spec defers rather
than rules out, so the model should be able to say it.

## Contradictions the model has already found

Writing the outer layer forced out two things the existing material does not
settle. Both are recorded here rather than quietly resolved in code.

**1. "Canonical" names two different things.** The settled answers say
promotion is *monotonic — a latch*, and also that *the old set stays canonical
until the new one earns quorum*. Separately, a strict-majority floor means at
most one binding per coordinate can hold quorum **at a time**. Those are only
consistent if "canonical" means the consumer's **latched belief**, not the
current tally: a binding can be latched-canonical while its tally has fallen
below the floor. The model separates `Ledger` (tallies, now) from `View`
(belief, latched) and the two need distinct words in the prose.

**2. Shrinkage can manufacture quorum, which the "never legitimate
post-quorum" rule assumed away.** Departures lower the denominator, so a
binding that never had majority support can clear the floor with no further
vote cast — ten issuers and a floor of six reject a tally of four; after four
non-voters leave, six issuers and a floor of four accept the same four votes.
Then an existing consumer holds the old binding latched while a new consumer
promotes the new one, and they disagree permanently. That is precisely the fork
the no-tiebreak rule exists to prevent, reached without anyone acting
illegitimately.

`floorAtHighWater` is one barrier: take the floor from the high-water
population so a departure cannot lower the bar. Its cost is proved too — a
genuinely smaller quorum then freezes, unable to promote anything.

**Resolved differently, 2026-12-08.** The high-water floor was rejected for
exactly that liveness cost. The population a promotion is measured against is
**agreed or configured**; changing it is a separate protocol, the equivalent of
a fork. `Archival/Roster.lean` models that, and it names a defect in the
implementation: the denominator today is *discovered*, not agreed — `issuers`
is filled by whoever the node has `Observe`d, so the population is incidental.

Age was proposed as the discriminator. The model says where it can go:

- `agreed_denominator_is_stable` — an agreed roster admits no manufactured
  quorum, because the figure a tally is compared against does not move.
- the worked example — a **live-subset** denominator manufactures quorum
  (10 agreed, floor 6, tally 4 short; 6 heard from, floor 4, same 4 decide), so
  **age must not move the denominator**: a partition would promote a minority
  and a consumer holding the old binding would disagree for ever.
- `agreed_denominator_can_stall` — and a stable denominator stalls when members
  fall silent. That cost does not disappear by agreeing the roster.
- `shrink_needs_the_old_floor` — so age belongs in the **governance act**: it is
  the evidence that a member has gone and the reason to propose removing it,
  never the mechanism that enacts it. A roster change must clear the floor of
  the roster it replaces, or a minority could shrink the roster and then promote
  whatever it liked — the same attack, one level up, and far cheaper than
  winning a vote.
- `agreed_shrink_lowers_the_floor` — liveness returns by an act, not a timeout.

## Why ownership first

`20261112` says each verb belongs to exactly one kind of actor, and lists both
Builder and Downloader against Establish, Add, Publish and Rewrite. It never
says which of the two owns a given coordinate. Three producers answer that
differently in the implementation today, and an earlier attempt to settle it
guard-by-guard produced a deferral ring — three guards each waiting on another
until a file was left to nobody.

A cycle is what a model finds and a test does not. So ownership is modelled
before anything else.

## What is proved

| Theorem | Says |
| --- | --- |
| `owner_exists`, `owner_unique` | ownership is total and single valued — the property the deferral ring lacked |
| `published_is_the_downloaders` | a coordinate the manifest publishes belongs to the publisher |
| `builder_may_not_establish_published` | a builder may not produce a published range — what `cdecb74a02` implements, here as a consequence rather than a guard someone remembered |
| `rewrite_needs_no_reader` | R7: no rewrite while a reader holds the generation — the requirement the 2026-12-08 panic violated |
| `open_requires_complete` | a reader cannot observe a partial set |
| `no_reader_sees_a_part` | a part is never the whole: while a coordinate holds parts it is not readable at any generation, which is what a `.part` name enforces by construction |
| `release_is_group_wise` | one declared member missing denies publish, so no step releases a part on its own — the group becomes the whole in one move |
| `idle_owner_blocks_everyone` | if the owner does not act, nobody may: the stall single ownership costs, and it needs no hypothesis about the manifest, so the cost is inherent rather than specific to publishing |
| `at_most_one_quorum_per_coord` | a strict-majority floor admits one binding per coordinate at a time, which is why no tiebreak rule is needed |
| `split_vote_promotes_nothing` | a binding short of the floor is not canonical, so a split vote is simply not used |
| `learn_touches_one_coord` | a transition is range scoped, never an archive-wide flip |
| `learn_never_forgets` | the latch never regresses, so the old set stays usable while a replacement earns votes |
| `held_set_survives_a_transition` | a transition never strands a reader |
| `no_retirement_without_quorum` | the retirement rule left residual in 2026-11-16: the old set goes only once the new one has quorum |
| `advertised_is_complete`, `advertised_is_readable` | an offer never claims a partial or unreadable set |
| `offer_does_not_confer_quorum` | what a node can serve never decides what is canonical — the hypothesis is unused, which is the content |
| `below_minimum_promotes_nothing` | a collapsed population freezes the archive instead of deciding it |
| `high_water_blocks_shrink_promotion` | with the barrier, departures promote nothing new |
| `high_water_can_freeze_a_smaller_quorum` | and the barrier's cost, proved rather than asserted |

## Mapping to the code

[`MAPPING.md`](MAPPING.md) is the condition on all of the above: spec
vocabulary may differ from the code's, provided every term maps to something in
the implementation with a stated **level of support** — full, partial, unwired,
implicit or absent. It is the table to read before citing any term here as
describing what Erigon does.

## Soundness, and what is borrowed

[`SOUNDNESS.md`](SOUNDNESS.md) says what these proofs establish and what
someone trusts on top of them. It names one gap that is wide open: **nothing
checks the running code against this model.** That is the gap the observable
event trace exists to close.

The structure of that document is borrowed as **methodology** from
[EthLib](https://github.com/ethereum/EthLib), the Lean library of formally
verified Ethereum primitives. This model does **not** depend on it, shares no
code with it, and proves nothing from primitives upward — archival
distribution is not in EthLib's layers, and a bottom-up proof is not the
intent here. What is taken is the discipline of naming each gap between a proof
and its use, and some vocabulary. The toolchain is pinned to the same version,
`v4.36.0`, which keeps the option of alignment open and stops `stable` drifting
under the proofs.

## The model, in eight documents

| Document | Covers |
| --- | --- |
| [`LOOKUP.md`](LOOKUP.md) | the operative description: a read descends levels until one answers, each replying **value**, **absent** or **unreadable** |
| [`CACHING.md`](CACHING.md) | the local tier as a cache, transitions in both directions, the remote read tier, and why state is a value at a point rather than a record |
| [`AVAILABILITY.md`](AVAILABILITY.md) | what the archive must guarantee as a population, coverage, and why availability is not canonicity |
| [`ANCHORING.md`](ANCHORING.md) | how a decision becomes a permanent verifiable record: a postbox at the cost of a write |
| [`RETENTION.md`](RETENTION.md) | what a node keeps: read retention against serve retention, the retirement pipeline that moves the frontier, and reclamation as node-local config |
| [`COORDINATES.md`](COORDINATES.md) | below the archive: txNum against step, the handover the files and the writable store divide, and what each setHead mode does to coverage |
| [`OWNERSHIP.md`](OWNERSHIP.md) | who may establish a coordinate: ownership as a function of the manifest rather than a race, why publication and not a live transfer is the question, and the stall single ownership accepts |
| [`OPERATIONS.md`](OPERATIONS.md) | above the archive: what a node owes a caller for work that outlives the request asking for it — why a connection is not interest, and why the wait is a floor on the lease |

The contract the whole thing rests on is one rule, in `LOOKUP.md`: *a lookup
must never convert `unreadable` into `absent`*. That rule is the whole of
2026-12-08's quieter failure, where a collapsed cold level reported absence and
the node halted on an EIP-7002 consensus error instead of a storage one.

Two findings in those documents are worth reading before the rest. **A domain
needs to be available, not resident** — latency is the cost of a coordinate that
is not held locally — and because there is no remote *read* level for state, the
implementation must insist on local completeness, which is what makes the
visibility rules load-bearing and where six fixes have landed. And **nodes are
expected to be partial**, so the catalogue cannot be a union of offers: the
archive's defining property is that the whole canonical set is available though
every supplier holds a part of it.

## Vocabulary

[`VOCABULARY.md`](VOCABULARY.md) fixes the terms that carry more than one
meaning. Writing it found one genuine collision — **binding**, with
established Ethereum usage (a language binding, a commitment's binding
property).

**canonical** and **retire** turned out not to be collisions but general words
used consistently at two layers, each needing its object named. Canonical means
*adopted by majority vote*, and the archival work has two majorities: validators decide which chain
is canonical, and the issuer roster decides which packaging of that chain's
history is canonical. The same idea at two layers, which is why the archive's
answer is subordinate to the chain's — and why "adopted" is a settled state
rather than a running count, so canonical is the latch and a tally needs other
words.

Retire means *take out of active service because the data now lives
elsewhere*: Erigon retires block data out of the DB into a snapshot so the DB
can be pruned, and the set lifecycle retires a superseded set whose files go
because the merged set already holds the data. Neither destroys data.

## What is deliberately not modelled

- Bytes, compression, paths and versions. A coordinate is a kind and a range.
  The requirements are written in terms of *generations*, which already says a
  name does not determine its bytes.
- Erigon's types and package names. If a statement here cannot be made about
  another implementation, it belongs in the written spec instead.
