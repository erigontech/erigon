# Two axes: belief and residency

**Status.** The two axes and the conformance check below are the revision, and
they stand. Everything under "Residency failure" is a **follow-up, not a
design**: it records the shape of the problem and what other platforms do, so
whoever picks it up does not start from nothing. It is scheduled with the DA
work, because residency proofs and erasure coding are the same piece of work,
and the consequence - economic, exclusionary, or none - is a decision for then.
What must be settled when it is picked up: whether a verdict exists at all
(Sia needs none), whether judgement stays local, and what a report costs.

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

## Residency failure belongs on the chain, not in the node

A residency claim nobody can act on failing is a slower lie, so the model needs
a failure path. It is unlikely to be a node mechanism: it should be an
**availability contract on chain**, which is also the first step towards paying
for availability. The node's job is then to produce evidence, not to keep a ban
list, and the swarm learns by reading chain state rather than by gossiping
verdicts.

Framing it as a contract changes the design rather than relocating it.

### Storage is provable; delivery is not

An earlier draft claimed silence cannot be evidence and needs no mechanism,
because a holder that proves nothing earns nothing. Half right, and the wrong
half matters.

**Storage can be proved** - show that you hold piece *i* of (name, root), and a
contract can pay on that. **Delivery cannot**: nothing proves a holder served,
or refused to serve, a request. Filecoin's Spark work starts from that premise
rather than trying to solve it. So a contract can pay for storage and still not
adjudicate non-delivery, which is why every platform that cares about retrieval
ends up with statistics.

### How other platforms make silence usable

Three patterns, differing in what the consequence *is*:

| platform | evidence | consequence |
| --- | --- | --- |
| Storj | satellite audits; a withholding node is re-audited **for the same piece** against a reverify counter, while offline runs a separate, much longer clock | exclusion - suspension, then disqualification |
| Filecoin / Spark | randomly **sampled** retrievals by many checkers, aggregated into per-provider success rates; a success requires the bytes to hash to the declared CID | reputation only; no proof of delivery is attempted |
| Sia | on-chain storage proofs against posted collateral | **economic** - collateral forfeited, payout missed; `hostd` even skips a proof when the missed payout beats the valid one |

What to take from them:

- Silence is usable evidence, but only **sampled and aggregated on a long
  clock**, with **containment** - re-asking for the same piece - separating
  "not yet" from "not ever".
- A success means **verified bytes against the root**, not a response.
- The consequence can be economic rather than exclusionary. Sia needs no ban
  state machine at all: a holder that cannot prove simply is not paid. That is
  the strongest argument that we may never implement banning.
- Nothing proves a *checker* did the work it reports, so Spark scores checkers
  too. That is the price of propagating reports, and the best reason to keep
  judgement local for now: a node trusting only its own observations has no
  checker problem.

**Out of scope here.** A contract or arbiter will need reporting to carry a
cost, so accusation is not free and therefore not cheap to abuse. That is
contract design, not this model's business - noted so it is not forgotten, and
left alone.

Specifics in these systems have moved and much of what is public is design
drafts, so the patterns are what to take, not the numbers.

### Near term: the state machine stays local, and slow

Before any contract exists, each node keeps its own view of which holders are
worth asking. That is the same shape as the existing peer penalties, with two
differences that matter:

- **A much longer time constant.** A transport penalty resolves in seconds: a
  bad message, a disconnect. Absence of data resolves in hours or days - a
  holder may be mid-download, throttled, or restarting, and a holder that has
  genuinely lost a file takes as long again to re-acquire it. A residency
  judgement made on a p2p timescale would be wrong almost every time.
- **"In flight" is not "absent".** The same distinction the index builder
  already makes - an index the downloader has been asked for is in flight, not
  missing - applies to judging a holder. A node that does not have a piece yet
  is not a node that will not have it.

What makes this safe to run without any of the proof machinery is that it is
**only a scheduling hint**: it changes which holder this node asks first, and
nothing else. It does not exclude anyone from availability, does not affect
belief, and is not propagated, so being wrong costs a slower fetch rather than
someone else's standing. The requirements below are what a verdict would need
to be worth more than that - and they are what the contract, not the node,
would provide.

### What that requires of the model

- **R-B1. Residency is proved against an anchored root.** A proof is only
  checkable on chain if the root it is checked against is on chain. This is
  what the recent-roots anchor is for: the archive's postbox at the cost of a
  write.
- **R-B2. A proof is about pieces, not files.** It answers "I hold piece *i* of
  (name, root)", which is why R-A2 makes residency per piece. A whole-file
  claim cannot be sampled cheaply.
- **R-B3. A challenge response is attributable.** Signed by the holder's issuer
  key over (name, root, piece index, bytes). Without it, wrong-bytes evidence
  cannot be transferred and a fault proof is hearsay.
- **R-B4. A verdict's consequence is narrow.** Residency claims stop counting
  toward availability, and payment stops. Not disconnection, which conflates
  transport with accounting; and not belief, since a holder serving bad bytes
  has not changed its mind about what is canonical (R-A4).
- **R-B5. Failure is a repair trigger.** When the counted holders of a piece
  fall below the redundancy the DA layer wants, that piece is scheduled for
  re-seeding. This is the point of finding out; the accounting is secondary.
- **R-B6. The node contributes evidence, not judgement.** It signs challenge
  responses, keeps its own proofs, and may submit a fault proof. It maintains
  no ban list, and no node's opinion of another needs to be propagated.

### What exists

| concept | where | support |
| --- | --- | --- |
| per-peer ban and penalty | `BanPeer`, `BanPeerForInvalidData`, `PenalizePeer` on the sentinel and sentry clients | **full**, but transport-level, local, and about block and consensus peers |
| an anchored root to prove against | EIP-8272 recent roots, in the model as the postbox | **upstream**: specified here, needs a chain feature that does not exist yet |
| signed challenge response | - | **absent** |
| periodic residency proof | - | **absent** |
| fault proof and its verification | - | **absent** |
| proof feeding repair | - | **absent**; §8.3 has sampling and repair with nothing to fire from |
| availability contract, payment | - | **absent**, and deliberately outside the node |
| local, slow holder-preference state | - | **absent**; the near-term step, and only a scheduling hint |

## Open, deliberately

- Which subset a carrier holds: deterministic from identity, or free (§8.2's
  own open question). R-A2 does not settle it.
- Whether belief needs the root at all, or whether a name plus a generation
  suffices once residency carries the bytes.
- Whether a residency claim expires. A holder that leaves should stop counting
  toward availability, which argues for a lease rather than a standing claim.
