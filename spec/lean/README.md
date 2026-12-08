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

## Status

**Checked.** Builds clean under Lean 4.36.0 with no `sorry`: every theorem in
`Archival/Ownership.lean` is proved.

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

`floorAtHighWater` is the barrier: take the floor from the high-water
population so a departure cannot lower the bar. Its cost is proved too — a
genuinely smaller quorum then freezes, unable to promote anything. Choosing the
barrier is choosing a freeze over a minority deciding history, and lowering the
high-water mark has to be a deliberate act rather than a consequence of someone
switching a node off.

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

## What is deliberately not modelled

- Bytes, compression, paths and versions. A coordinate is a kind and a range.
  The requirements are written in terms of *generations*, which already says a
  name does not determine its bytes.
- Erigon's types and package names. If a statement here cannot be made about
  another implementation, it belongs in the written spec instead.
