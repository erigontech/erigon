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
| **catalogue** `chain.v2.<enr-fp>.<genID>.toml` | belief: (name, root) this issuer attests is canonical, plus the chain metadata, forks, anchors and DA parameters it already carries | per generation | `snapshot.vote:<chain>` |
| **residency** `residency.<enr-fp>.<seq>.toml` | what this issuer holds and will serve: per (name, root), which pieces, data and parity | fast, re-issued on change or lease renewal | `snapshot.serve:<chain>` |

Two documents rather than two sections of one, because the thing that differs
is not only the content but **who may sign it and how often**. Sections would
still share a signer and a signing cadence, which is the problem.

The catalogue keeps its current name and shape, minus the implied residency.
That matters for migration: an existing consumer reading a catalogue sees what
it saw before, less a claim it was already unable to verify.

## 3. Capabilities: vote and serve are different rights

`snapshot.publish:<chain>` splits:

- **`snapshot.vote:<chain>`** - may issue a catalogue whose entries count
  toward quorum. Held by authorities; this is the existing right, renamed to
  say what it does.
- **`snapshot.serve:<chain>`** - may issue a residency document. Should be
  **cheap to hold and widely delegated**: a carrier contributing pieces is
  useful without being trusted about canonical. A holder with no vote still
  makes the archive more available, which is the property §8 exists for.

The separation is the point: availability wants many participants, agreement
wants few and accountable. Fusing them means every would-be carrier needs
authority over the canonical set, so there are no carriers.

A node that does both holds both, and that is the ordinary publisher today.

## 4. UCANs: one per document, plus the unchanged authority chain

- **Authority UCAN** - unchanged in shape (`chain.ucan.authority.<enr-fp>.<rev>.bin`,
  content-addressed `<rev>`, long-lived, fetched by info-hash). It now
  delegates `snapshot.vote` and/or `snapshot.serve` rather than one fused
  `publish`. A carrier's authority UCAN carries only `serve`.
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

A whole-file holder is the case where the piece set is everything. The piece
set's encoding is open (§7).

## 6. Against the model's requirements

| requirement | met how |
| --- | --- |
| R-A1 claims are separate, either may stand alone | two documents; a node publishes a catalogue with no residency, or residency with no catalogue |
| R-A2 residency is per piece | `data` / `parity` piece sets |
| R-A3 residency is challengeable | entry names (name, root, piece), so a challenge is "produce piece *i*", verified against `root` or `parity_root` |
| R-A4 belief stays per file and binary | residency lives in a different document that quorum does not count |
| R-A5 absence of either claim is neutral | unchanged for belief; a missing or expired residency claim says only that this node is not offering those bytes |
| R-A6 availability is a population property | residency claims across issuers are what makes piece coverage measurable at all |

## 7. Open

- **Piece-set encoding.** A bitmap is compact and awkward past a few thousand
  pieces; ranges suit the common contiguous case. Not decided.
- **Lease length and renewal cost.** Short leases mean churn and frequent
  re-signing; long ones mean stale availability. The number wants measuring,
  not guessing.
- **Locators.** The ENR `chain-toml` entry carries the catalogue's content
  UCAN hash. A second document needs a second locator, or the entry gains a
  field. Either is additive but neither is free.
- **Whether `serve` is chain-scoped at all.** A carrier holding pieces of many
  chains may want one grant, not one per chain.
- **Migration.** A consumer that knows only the catalogue must keep working,
  seeing residency as absent rather than as a parse error. The catalogue's
  shape is unchanged, so this should hold, but it needs stating as a
  compatibility rule and testing.
