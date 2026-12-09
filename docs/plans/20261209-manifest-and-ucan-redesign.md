# Manifest and UCAN redesign, for two axes

Applies [20261209-two-axes-belief-and-residency.md](20261209-two-axes-belief-and-residency.md)
to the format. The current shape is one document, two UCANs over the whole of
it, and one entry list read two ways. Each of those three is now wrong for a
different reason.

**Decisions here are format proposals, not implemented.** Section 6 checks them
against the model's requirements; section 7 lists what is still open.

## 1. What forces a change

- **A carrier cannot speak.** One capability, `snapshot.publish:<chain>`, gates
  both voting on canonical and offering to serve. §8.2's carrier holds a subset
  of pieces and has no business voting; today it either claims publish
  authority it should not have, or stays silent and is never asked for the
  pieces it holds.
- **Cadence.** Belief is latched and slow - a generation. Residency churns as
  pieces arrive, are pruned, or are lost. One signed document covering both
  means re-signing the catalogue every time a piece lands.
- **Nothing is challengeable.** Listing a file asserts residency with no
  structure to test, so §8.3's sampling has nothing to sample against.
- **A node catching up must lie or fall silent** - the case that cannot be
  said at all today.

## 2. Two documents

| document | carries | cadence | capability |
| --- | --- | --- | --- |
| **catalogue** `chain.v2.<enr-fp>.<genID>.toml` | belief: (name, root) this issuer attests is canonical, plus the chain metadata, forks, anchors and DA parameters it already carries | per generation | `snapshot:advertise` |
| **residency** `residency.<enr-fp>.<seq>.toml` | what this issuer holds and will serve: per (name, root), which pieces, data and parity | fast, re-issued on change or lease renewal | `snapshot:serve` |

Two documents rather than two sections of one, because the thing that differs
is not only the content but **who may sign it and how often**. Sections would
still share a signer and a signing cadence, which is the problem.

The catalogue keeps its current name and shape minus the implied residency -
not for compatibility, but because that content is already right.

## 2a. This is a cutover, not a migration

An earlier draft treated backwards compatibility as a constraint. It is not one,
and saying so changes what the design is allowed to do.

- **Nothing has shipped.** Release 1 is 3.11/3.12; the snapshot-flow work is
  flag-gated and unreleased.
- **Every manifest is ours, and a foreign one is an error.** `chain.toml.v2` is
  written by our publishers and read by our nodes, rebuilt from the same commit
  together. This is an invariant, not a passing fact: a manifest from a producer
  we do not control is a fault to report, not an input to accommodate.
- **The precedent here is a hard cutover.** `.sig` was replaced by the Content
  UCAN in one commit with "no migration window", on the grounds that it had no
  production users. The same grounds apply.
- **The external document is a different one.** What we must keep reading is
  the upstream *preverified* `chain.toml` fetched by `LoadRemotePreverified`.
  That format is untouched by this redesign.

So the format can change cleanly: no reserved-but-unused fields for the sake of
old readers, no dual read paths, no carrying the fused shape forward. The only
real constraint is operational - a publisher and a consumer must be rebuilt
together, because a mixed pair is the only way to produce a version skew at
all.

The **auxiliary section** decision survives, but on weaker grounds than I first
gave it. With no reader that predates the section, "an unknown section is
skipped while an unknown field looks canonical" protects nobody - every reader
is ours and current. What is left is clarity: derived data is not chain data,
and a separate section says so where a flag on a chain-data entry would not.
A flag would have been equally safe. It is a readability choice, and worth
saying so rather than keeping a safety argument that no longer holds.

### A consequence: tolerant parsing now works against us

`toml.Unmarshal` accepts unknown sections and fields silently - measured, not
assumed. Under the invariant above that is a liability rather than a feature:
the two things it hides are exactly the two the invariant calls errors - a
manifest from a producer we do not control, and a skewed pair where one side
writes fields the other does not know.

`go-toml/v2` can decode strictly, so surfacing this is cheap. Deciding to is a
behaviour change on the consumer path and is left as a decision, not made here:
**strict decoding would turn a silently half-read manifest into a reported
fault.** The existing leniency test is kept as a record of current behaviour,
not as an endorsement of it.

## 3. The split already exists, and is already enforced

Two earlier drafts got this wrong, each less wrong than the last. The first
proposed inventing `snapshot.vote` / `snapshot.serve`. The second noticed
`snapshot:advertise` / `snapshot:serve` already existed and said the
authorisation layer was two-axis but unenforced. Both were wrong: the split is
enforced, through UCAN **commands** rather than those constants.

`node/components/manifest_exchange/consumer_gate.go` admits a peer on one of
three authorities:

| command | effect |
| --- | --- |
| `/snapshot/advertise` (`RequiredCommand`) | vote-capable: this peer's manifest counts toward quorum |
| `/activate/snapshot` (`ServeCommand`) | **serve-only**: admitted as a download source, and in the gate's own words "its manifest is used for what it can serve and never counted as a vote" |
| `/activate/track` (`TrackCommand`) | may be told what we hold; checked separately, because "a peer worth downloading from is not thereby worth telling what we hold" |

So at the **peer** level the two axes are implemented: a node can offer
residency without belief, and a serve-only peer's entries never become votes.
R-A1 and R-A4 hold there already.

The `CapAdvertise` / `CapServe` constants, by contrast, have **no non-test
callers** - they are vestigial, and reading them was what produced the second
wrong draft.

**What is actually missing is per-entry and per-piece.** Peer-level separation
cannot express:

- *this* name is canonical but I hold none of it - a node publishes one
  manifest, and withholding (`00ad577d9d`) removes the entry from both readings
  at once;
- I hold *part* of this artefact, which is §8.2's carrier and R-A2;
- here is what you may challenge me to produce, which is R-A3 and what §8.3
  needs.

So the residency document needs no new authorisation concept. A serve-only peer
already exists and is already admitted; what it lacks is a document with
per-piece granularity. That narrows this work considerably.

## 4. UCANs: one per document, plus the unchanged authority chain

- **Authority UCAN** - unchanged in shape (`chain.ucan.authority.<enr-fp>.<rev>.bin`,
  content-addressed `<rev>`, long-lived, fetched by info-hash). It now
  delegates `snapshot:advertise` and/or `snapshot:serve`, which it can already
  express. A carrier's authority UCAN carries only `snapshot:serve`.
- **Catalogue content UCAN** - as today: operator → self,
  `chain.v2:hash:<sha256_of_toml>`, per generation.
- **Residency content UCAN** - new: operator → self,
  `residency:hash:<sha256>`, **short-lived with an explicit expiry**, re-minted
  whenever the residency document is re-issued.

Three UCANs, but no new trust channel: the residency UCAN is the same sidecar
plumbing, parented by hash to the same authority UCAN.

## 5. Residency entries, and the lease

A residency entry is per artefact and per piece:

```
[[residency]]
name        = "domain/v2.0-accounts.256-384.kv"
root        = "<content root §4>"
data        = "<piece set>"          # which data pieces
parity      = "<piece set>"          # which parity pieces, if any
expires     = <time or seq>          # the lease
```

Two things follow from the lease, and it is the most useful part of this
design:

1. **A holder that leaves stops counting without anyone judging it.** No
   verdict, no accusation, no propagated ban - the claim simply expires. That
   is why the failure mechanism can stay a follow-up: expiry covers the common
   case, and only a holder that keeps renewing while serving nothing needs
   anything stronger.
2. **Renewal is the proof-of-life.** A node that cannot renew is, by its own
   silence, not claiming availability. This is Sia's shape - stop proving and
   stop earning - without needing payment to exist yet.

A whole-file holder is the case where the piece set is everything.

### Optionality that was undefined, and now is not

Walking the combinations the format permits - rather than writing one test per
requirement - turned up eight states it could express whose meaning was never
decided. **An optionality that leaves a state undefined is a specification
fault**, not something for an implementation to resolve quietly, so each is now
forbidden:

| permitted combination | what was undefined | resolved |
| --- | --- | --- |
| `expires` absent | a claim that never expires, which **defeats the lease** the whole failure model rests on | a lease is mandatory |
| `data` and `parity` both empty | an entry claiming nothing | an entry claims at least one piece |
| a range `[5,5)` or `[5,3)` | half-open, so it covers nothing; matched nothing silently | `from < to` |
| unsorted or overlapping ranges | the same claim in two serialisations, while the Content UCAN binds **bytes** | canonical: sorted, non-overlapping; adjacent is allowed |
| two entries for one (name, root) | an implicit union | one entry per generation |
| `seq` unset | how a consumer orders an issuer's documents, so a stale one could pass for current | `seq` must be set and increase per issuer |
| `root` empty | which generation of the name is claimed | required |
| `name` empty | nothing identifiable | required |

The first is the one that matters: an implementation reading an absent expiry as
"never" would have silently removed the mechanism that lets a departed holder
stop counting - and that is the reason the failure model can stay a follow-up.

The piece-set encoding is settled by the same exercise: **half-open ranges**,
canonical. A bitmap was the alternative; ranges win because the common claim is
contiguous, a whole file is one range, and a range set degrades gracefully as
holdings fragment.

## 6. Against the model's requirements

| requirement | met how |
| --- | --- |
| R-A1 claims are separate, either may stand alone | two documents; a node publishes a catalogue with no residency, or residency with no catalogue |
| R-A2 residency is per piece | `data` / `parity` piece sets |
| R-A3 residency is challengeable | entry names (name, root, piece), so a challenge is "produce piece *i*", verified against `root` or `parity_root` |
| R-A4 belief stays per file and binary | residency lives in a different document that quorum does not count |
| R-A5 absence of either claim is neutral | unchanged for belief; a missing or expired residency claim says only that this node is not offering those bytes |
| R-A6 availability is a population property | residency claims across issuers are what makes piece coverage measurable at all |

## 7. What a CDN cache advertises, and what it cannot

CDNs have solved the "what does this cache hold, and how well does it serve
it" problem in the open, and the vocabulary maps closely. It also shows which
parts we do not need.

| CDN mechanism | what it says | our equivalent |
| --- | --- | --- |
| `CF-Cache-Status`: HIT / MISS / EXPIRED / STALE / UPDATING / REVALIDATED / DYNAMIC / BYPASS | **which level answered** | residency, per piece. `LOOKUP.md` already says a level answers value, absent or unreadable - this is the same report, and the single most useful thing a consumer can be told |
| `Age` | how long this cache has held the object | how long this holder has held the piece - a stability signal, since a piece acquired a minute ago is less proven than one held for weeks |
| `Cache-Control: immutable` | skip revalidation; the bytes for this name never change | **our normal case.** Snapshot files are content-addressed and immutable, so there is nothing to revalidate |
| `stale-while-revalidate` | serve the stale copy while refreshing behind it | serve the superseded generation while its replacement earns quorum - which is `learn_never_forgets`, already proved in `spec/lean/Archival/Quorum.lean` |
| `Surrogate-Control` taking precedence over `Cache-Control` | the intermediary's own policy, distinct from the origin's | a carrier's residency and lease are its own statement, not the publisher's |
| `Server-Timing` | how long this cache took | the responsiveness measure Otto wants |

**Immutability collapses most of it.** `ETag`, `Last-Modified`, `Vary`,
conditional revalidation and the whole freshness axis exist because an origin's
bytes change under a stable name. Ours do not: (name, root) is the artefact.
What survives is exactly three things - *do you hold it*, *how long have you
held it*, and *how fast do you serve it*.

### Claimed versus observed - and only the first can be a UCAN property

The split matters more than the vocabulary:

- **Claimed** properties are what a holder asserts and can sign: which pieces,
  the lease, and scope such as a region or a chain. These belong in the serve
  grant as caveats - a grant with conditions, not a flag.
- **Observed** properties are what a consumer measures: hit or miss in
  practice, latency, throughput, how often a claim held up. **These cannot be
  self-attested.** A holder signing "I am fast" means nothing; a CDN's timing
  headers are credible only because the client is talking to that cache
  directly and can time it itself.

So responsiveness is not a manifest field and not a UCAN caveat. It is measured
by whoever cares, held locally, and never propagated - the same shape, and for
the same reason, as the local slow residency hint: a measurement nobody can
prove to a third party must not become a claim anybody has to trust.

### Otto's element

Otto wants base availability *plus* a responsiveness measure, to choose where
to read from. This design gives it the first as a claim it can check and the
second as a measurement it takes:

- the residency document says who claims to hold which pieces - a candidate set
  Otto can compute against, instead of discovering holders by trying them;
- a challenge (produce piece *i*, verify against `root`) turns a claim into a
  confirmed hit, which is also a timing sample;
- Otto keeps its own per-holder scores, exactly as a CDN client would, and no
  score needs to leave the node.

That is why the same mechanism serves both: availability wants to know *whether*
the bytes exist somewhere, Otto wants to know *which holder to ask first*, and
both are answered by a per-piece claim plus a local measurement.

## 7a. Auxiliary data: where the cache semantics actually apply

One difference the CDN analogy hides. For a canonical artefact **there is no
origin**: (name, root) is content-addressed, every holder's copy is the same
bytes, and a consumer verifies rather than trusts. That is why immutability
collapsed the freshness machinery - with no origin, there is nothing to be
stale relative to.

**Auxiliary data breaks that, and it is where the CDN vocabulary belongs.**
Derived data - analytics extracts, app datasets, anything Otto produces rather
than holds - has a deriver, may be regenerated, and may be *updated*. So it has
a genuine origin and genuine freshness, and a node serving it is a cache in the
full sense, not a peer holding identical bytes.

This is not in the spec today. It is included now as an **extension, reserved
and unimplemented**, because the format and the capability namespace are being
revised here and will not be revised again soon; adding a claim kind later is a
format break, whereas leaving room for one is nearly free.

### Provenance replaces belief

The axes generalise rather than multiply:

| artefact kind | agreement axis | residency axis | freshness |
| --- | --- | --- | --- |
| canonical chain data | **belief** - quorum agrees (name, root) | per piece, challengeable against the root | none; immutable |
| auxiliary derived data | **provenance** - who derived it, from which canonical inputs, with which code version | per piece, challengeable against its own root | **real** - a newer derivation supersedes, and a holder may be behind the deriver |

Nobody votes auxiliary data canonical. A consumer either trusts the deriver, or
recomputes from the canonical inputs the provenance names - which is only
possible because the inputs are themselves canonical and content-addressed.
That is the whole value of putting derived data in the same framework: its
trust reduces to a named derivation over agreed inputs.

### What the format needs now so this is additive later

Only three things, none of which does any work yet:

1. **Auxiliary entries live in their own section**, not as a flag on an
   existing one. `Kind` is already taken on a domain entry - it means the
   file's type (`kv`, `history`, `idx`, `accessor`) - and more importantly a
   consumer that ignores an unknown *field* still parses the entry and treats
   it as canonical, where one that ignores an unknown *section* skips it
   entirely. Safe-by-default decides this.
2. **Provenance is an optional block.** Inputs as (name, root) references, the
   transformation's identity and version, and the deriver. Absent on canonical
   entries.
3. **The capability namespace admits a third right.** `aux:serve` alongside
   `snapshot:advertise` and `snapshot:serve`, so serving derived data is not
   accidentally granted by either. The package rejects unrecognised
   capabilities at parse time, so this has to be added before it can ever be
   delegated - reserved now, delegated to nobody.

Freshness fields are deliberately *not* reserved. They only mean anything once
there is a deriver to be fresh relative to, and the CDN work above says what
they will look like when there is - cache status, age, and a lease that already
exists for residency.

### Honesty about this section

Nothing here is implemented, and a consumer that ignores all of it behaves
correctly today: every entry is canonical, no provenance block appears, and no
`aux.serve` grant exists. The reason it is written down is the cost of the
alternative - a second format revision - not a belief that it is needed yet.

## 8. Sequencing

**Foundational, and before the first release.** The format carries the
distinction; a release that ships the fused shape has to be migrated later,
and every consumer written against it inherits the conflation. The failure and
payment mechanisms stay a follow-up (§ in the two-axes doc) - what is needed
pre-release is that belief and residency are *separable claims*, so the rest
can be added without a format break.

## 9. Open

- **Lease length and renewal cost.** Short leases mean churn and frequent
  re-signing; long ones mean stale availability. The number wants measuring,
  not guessing.
- **Locators.** The ENR `chain-toml` entry carries the catalogue's content
  UCAN hash. A second document needs a second locator, or the entry gains a
  field. Either is additive but neither is free.
- **Whether `serve` is chain-scoped at all.** A carrier holding pieces of many
  chains may want one grant, not one per chain.
- **Nothing about migration.** See the cutover note above: there is nothing to
  migrate from.
