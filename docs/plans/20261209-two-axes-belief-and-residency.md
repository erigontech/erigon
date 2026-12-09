# Two axes: belief and residency

A revision of the advertisement model. The current one has a single list and
two readings of it, which is why three things we now want to say cannot be
said. This states the two axes, checks the implementation against them, and
names what the format has to carry.

**Supersedes in part:** the one-document reading in
[20261205-snapshot-distribution-and-manifest.md](20261205-snapshot-distribution-and-manifest.md)
§6.3a and the open question in `20260520-chaintoml-ucan-flow-spec.md`.
**Depends on:** §8's data-availability design, whose carrier role already needs
this separation and says so.

## The two axes

| axis | the claim | granularity | how it is checked | who counts it |
| --- | --- | --- | --- | --- |
| **belief** | "(name, root) is the canonical artefact" | per file, binary | counting support across issuers against a floor | the canonical view / quorum |
| **residency** | "I hold these bytes of (name, root) and will serve them" | per piece, partial | challenging the holder to produce pieces, which parity makes possible | a consumer choosing where to fetch from |

They are independent, and all four combinations are real:

| | holds | does not hold |
| --- | --- | --- |
| **believes** | an ordinary serving node | **a node behind the archive consensus tip** |
| does not believe | holds a superseded or forked copy it still serves | nothing to say |

Only the top-left is expressible today. The top-right - the common case after
any unwind, and the normal state of a node that is catching up - can only be
expressed as silence.

## What the implementation does with them

| concept | where | support | note |
| --- | --- | --- | --- |
| one document for both axes | `chain.toml.v2` | **full** | the format has one entry list |
| belief, counted | `CanonicalView.Observe` + `ChainTomlV2ToCanonicalItems` | **full** | an issuer backs one hash per name; a vote moves only when that issuer advertises a *different* hash, so absence is neutral |
| residency, claimed | listing the entry at all | **implicit** | listing means both "canonical" and "mine to serve", inseparably |
| residency, partial | - | **absent** | §8.2 gives carriers any subset of data and parity pieces and leaves which subset open; the format cannot express a subset |
| residency, verified | - | **absent** | a listing is an unchecked assertion. §8.3's sampling could check it, but only against a claim that says which pieces |
| believes but cannot serve | - | **absent** | the node falls silent on the name (`00ad577d9d`), which is safe but mute |
| authority to publish | Authority UCAN, `snapshot.publish:<chain>` | **full** | per chain, not per axis |
| this document is mine | Content UCAN, `chain.v2:hash:<sha256>` | **full** | covers the whole document, not either axis |

Both UCANs cover the whole document, so neither distinguishes the axes. That is
the root of it: authentication is per document, while the claims inside it are
of two different kinds.

## What goes wrong because of the conflation

1. **A node catching up must lie or fall silent.** It believes canonical's
   `accounts.256-384` and does not hold it. Listing it promises bytes it cannot
   deliver; omitting it says nothing about belief. Silence is what we chose
   (`00ad577d9d`), and it is correct only because `Observe` happens to treat
   absence as neutral rather than as dissent.
2. **A carrier cannot advertise at all.** §8.2's carrier holds a subset of
   pieces. The format offers no way to say so, so a carrier either lists the
   file - claiming the whole of it - or stays invisible and is never asked for
   the pieces it does have. The DA layer's whole point is partial holders, and
   the advertisement cannot describe one.
3. **Residency is unfalsifiable.** Listing a file is a claim no consumer can
   test before fetching. Parity plus sampling (§8.3) makes it testable, but a
   challenge needs a claim with structure - which pieces, which stripes - and
   today there is nothing to challenge against.
4. **A consumer cannot plan a fetch.** Choosing where to get a file from wants
   residency, not belief. It currently has to infer the first from the second.

## What the format has to carry

Stated as requirements, not as a serialization:

- **R-A1. The axes are separate claims.** An entry's canonical claim and its
  residency claim are distinct, and either may be present without the other.
  "I believe X is canonical and hold none of it" must be sayable.
- **R-A2. Residency is per piece.** It describes a subset - of data pieces, of
  parity pieces, or both - because the carrier role in §8.2 is defined by
  holding a subset. A whole-file holder is the special case where the subset is
  everything.
- **R-A3. Residency is challengeable.** A residency claim names what a
  challenger may ask for and verify against the entry's `root` or
  `parity_root`. An unverifiable residency claim is worth nothing and should
  not be counted as availability.
- **R-A4. Belief stays per file and binary.** Quorum counts support for
  (name, root). Partial residency must not fragment or weight a vote: a node
  holding one piece believes exactly as much as one holding all of them.
- **R-A5. Absence of either claim is neutral.** Not claiming residency is not
  dissent; not claiming belief is not a vote against. This already holds for
  belief and must survive the split.
- **R-A6. Availability is a population property.** What matters is that every
  piece of a canonical artefact is resident *somewhere* and challengeable. No
  single node's residency claim is required to be complete - which is the
  archive's defining property, and is only measurable once residency is a
  claim in its own right.

## Consequences for what is already built

- **Withholding (`00ad577d9d`) stays correct but becomes a stopgap.** Under
  R-A1 the node would keep its belief claim and drop only its residency claim,
  instead of removing the entry.
- **The fatal self-check was asking the wrong question.** "Own hash differs
  from canonical" conflates "I disagree" with "I hold something else". Under
  the split, the first is a belief mismatch and genuinely alarming; the second
  is a residency statement about a local artefact and ordinary.
- **§9.1's entry-against-contents checks are residency checks.** They verify
  what a node holds. They say nothing about belief, and labelling them as
  conformance against *canonical* confused the two.
- **`PendingReplacement` is a belief-axis flag** - it excludes an entry from
  canonical promotion while leaving it listed. That is the shape R-A1 wants,
  applied to the other axis, which suggests the format can carry this without a
  second document.

## Residency failure: what the swarm learns, and why

A residency claim that nobody can act on failing is a slower lie. But the
reason to propagate a failure is **not punishment - it is repair**. If a piece's
only claimed holders cannot produce it, that piece is under-held *now*, and the
swarm needs to re-seed it. Banning falls out of that: a holder whose claims do
not count is one whose pieces must be covered by someone else.

### Two kinds of failure, and only one is evidence

| failure | third party can verify? | consequence |
| --- | --- | --- |
| **wrong bytes** - a piece that does not verify against `root` / `parity_root` | **yes**, against the agreed root | a proof: one honest reporter is enough |
| **no answer** - timeout, offline, refusal | **no** | a report: weight only by independent reporters, and decay |

This asymmetry has to drive the mechanism, because the two invite opposite
abuse. Wrong bytes are self-evidently bad to anyone holding the root, so the
holder cannot deny them - **provided the response is attributable**, which
means a challenge response has to be signed by the holder's issuer key.
Without that, "node X sent me this bad piece" is unfalsifiable and the proof
is worthless. Silence is the mirror image: unprovable in either direction, so
a single reporter must never be able to impose a consequence, or an attacker
reports honest holders into exclusion.

### What a verdict does

The minimal, precise consequence: **its residency claims stop counting toward
availability.** Not disconnection - that conflates transport with accounting,
and a node that cannot serve snapshots may be a perfectly good peer for blocks.
R-A6 makes availability a property of the population, so the only thing a
verdict needs to change is who is counted in it.

Belief is untouched. A node that serves bad bytes has not thereby changed its
mind about what is canonical, and R-A4 keeps residency out of the vote. A
holder can be excluded from availability while its vote still stands.

### Requirements

- **R-B1. A challenge response is attributable.** Signed by the holder's
  issuer key over (name, root, piece index, bytes), or wrong-bytes evidence
  cannot be transferred and the whole mechanism rests on hearsay.
- **R-B2. Proof needs one reporter; silence needs many.** A verifiable
  wrong-bytes proof stands alone. A non-response counts only as one issuer's
  observation, and a verdict needs support from several independent ones,
  measured the same way quorum measures belief.
- **R-B3. Only issuers that may vote may report.** Otherwise reporting is a
  free griefing primitive. Reuses the authority the Authority UCAN already
  establishes.
- **R-B4. Verdicts expire, and success clears them.** A node offline for a day
  must return. A permanent consequence from an unprovable signal is an attack,
  not a safeguard.
- **R-B5. A verdict names a holder and a scope.** "Cannot serve these pieces of
  this artefact", not "is bad". A holder that lost one file still serves the
  rest.
- **R-B6. A verdict is a repair trigger.** When it drops the counted holders of
  a piece below the redundancy the DA layer wants, that piece is scheduled for
  re-seeding. Finding out is the point; the ban is the bookkeeping.

### What exists

| concept | where | support |
| --- | --- | --- |
| per-peer ban and penalty | `BanPeer`, `BanPeerForInvalidData`, `PenalizePeer` on the sentinel and sentry clients | **full**, but transport-level, local, and about block/consensus peers |
| signed challenge response | - | **absent** |
| propagated residency verdict | - | **absent** |
| verdict feeding repair | - | **absent**; §8.3 has sampling and repair, with nothing to trigger it from |
| reporter authority | Authority UCAN establishes who may publish | **partial**: the identity exists, the reporting capability does not |

## Open, deliberately

- Which subset a carrier holds: deterministic from identity, or free (§8.2's
  own open question). R-A2 does not settle it.
- Whether belief needs the root at all, or whether a name plus a generation
  suffices once residency carries the bytes.
- Whether a residency claim expires. A holder that leaves should stop counting
  toward availability, which argues for a lease rather than a standing claim.
