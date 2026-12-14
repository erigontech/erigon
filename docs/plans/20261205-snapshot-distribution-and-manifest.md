# Snapshot distribution and manifest — content roots and a data-availability layer

**Status:** design. Part A is the spec; Part B is the delivery plan.

**Prerequisite (upstream):** Erigon creates and serves BitTorrent v2 **hybrid** torrents
(BEP 52 + v1). The v1 half is dropped in a later release. This branch keeps soaking on v1
until that transition is merged in.

**Release target:** the first release of this model, Erigon 3.11 or 3.12. Nothing of it has
been released yet, so release 1 defines the format; there is no installed base to migrate.

**Docs and code:** the model was built iteratively and the older docs disagree with the code in
places. Where they disagree, §2 (read from the code) is the reference, not the older docs.

**Supersedes:**
- [Proposal 2](20260613-proposal-2-content-addressed-names.md) — the identity scheme and its
  BEP 52 / MICE / HTTP claims (see §10 Errata).
- [Proposal 3](20260613-proposal-3-chain-definition-transports-split.md) — the file entry.
  The idea that locators are advisory stays; a separate transports artefact is not required.
- [chain.toml + UCAN flow](20260520-chaintoml-ucan-flow-spec.md) — only the per-file identity
  (`hash` as the identity). Serialization, `<genID>`, the two UCANs and the validity rule stay
  normative.

**Builds on:** [PQ signature strategy](20261203-post-quantum-signature-strategy.md) (a CID names,
an infohash locates), [set lifecycle](20261112-snapshot-set-lifecycle-spec.md) (the set is the
unit), [authority registry](20261130-authority-registry.md),
[Otto build strategy](20261128-otto-build-strategy.md) (virtual datadir), and the qmtree docs
(`execution/commitment/qmtree/docs/` on the `qmtree` branch).

---

# Part A — Spec

## 1. What changes

Two things, in this order:

1. **A file is identified by its content root, not by an infohash.** With v2 every file has a
   SHA-256 Merkle root (`pieces root`) that depends only on its bytes. The manifest names files
   by `(name, size, root)`. Infohashes become locators: they say where to fetch, never what
   is correct.
2. **The swarm becomes a data-availability (DA) layer sourced from Erigon nodes.** Nodes that
   run the chain produce the data and an erasure-coded encoding of it. Proofs travel with the
   data, so holders that do not run the chain can carry, serve, sample and repair it, and
   anyone who receives it can trust what they get.

## 2. Where we are

- File identity is `FileEntry.TorrentHash [20]byte`, the v1 infohash
  (`node/components/storage/snapshot/inventory.go`). Wire entries (`DomainFileEntry`,
  `BlockFileEntry`, `CaplinFileEntry` in `db/downloader/chaintoml_v2.go`) carry `Hash` as hex v1
  infohash. No entry carries a size or a content hash.
- The manifest is signed as a whole: the content UCAN covers `sha256(manifest .toml)`
  (`node/components/snapshotauth/attestation.go`). Files are bound only through the infohashes
  inside it.
- The quorum keys on `(name, hex v1 infohash)` (`db/snapshotsync/canonical_view.go`), seeded
  from `preverified.toml` (`snapcfg.EnsurePinnedGenesis`). The download gate asks the same
  question (`flow/orchestrator.go`, `isCanonicalForDownloadLocked`).
- All torrents are v1 with 2 MiB pieces (`downloadercfg.DefaultPieceSize`, built in
  `db/downloader/util.go`). Manifest torrents reject v2 (`chaintoml_consumer.go`).
  `db/integrity/torrent_verify.go` checks SHA-1 pieces only.
- anacrolix v1.63.0 validates v2 metadata (`metainfo.ValidatePieceLayers`, `merkle` package)
  and decodes BEP 52 hash messages, but has **no v2 torrent builder**: `BuildFromFilePath` is
  v1-only. The upstream prerequisite includes writing one.
- Sidecar documents already follow "CID names, infohash locates" (`cidstore.Ref`,
  `manifest_exchange/sidecar_cid.go`). Data files will follow the same pattern.
- Chain anchors: `ProofRootVerifier` has only a no-op stub (`storage/provider.go`), and
  `manifest_exchange/convert.go` does not copy `ProofRoot/AtBlock/AtTxNum` into peer entries,
  so the hook never fires on the peer path. `ApplyV2AnchorsToInventory` is reached only through
  `ApplyV2Manifest`, which has no production caller.

**Sequencing fact.** Whatever identity release 1 ships becomes the installed base. Shipping it
keyed on v1 infohashes and moving to roots later is a migration of every manifest and every
vote; shipping it keyed on roots costs nothing extra. The root itself can be computed and
recorded on v1 already (Part B, N2), so only the switch of the quorum key waits for v2. (A hybrid info dict also changes every v1
infohash, so v1-keyed votes would not survive the upstream transition either.)

## 3. Roles

| Role | Runs the chain | Holds | Trusted for |
|---|---|---|---|
| Producer | yes | full files | content and encoding — the only point where trust enters |
| Voter (quorum) | yes | full files | nothing beyond what it can recompute; proposes, does not decide belief |
| Full consumer | yes | full files | — |
| Sparse consumer (Otto, virtual node) | partly or not | the ranges it reads | — |
| Carrier | no | any subset of data or parity pieces | — |

Everything below the producer is verifiable. The quorum is a discovery and ratification
mechanism; it is not promoted to consensus.

## 4. Content identity

The root of a file is its BEP 52 `pieces root`, exactly:

- SHA-256 over 16 KiB blocks. The last block is hashed at its real length (not zero-filled).
- The leaf layer is padded to a power of two with **zero hashes** (32 zero bytes), not with
  duplicated leaves and not with hashes of zero blocks.
- Interior node = `SHA-256(left ‖ right)`, no domain-separation byte.

`merkle.NewHash` / `merkle.RootWithPadHash` in anacrolix compute this. The root depends only on
the bytes: no name, no piece length.

**Encoding in the manifest.** Field `root`, 64 hex characters. The manifest format version fixes
the construction. A second construction, if one is ever added, gets its own field, not a tag
inside this one. This avoids the confusion with SRI `sha256-` values, which are flat digests.

**Hash split.** State commitment stays Keccak-256. The distribution root is SHA-256. They are
different objects (see `docs/domain-epoch-unwind.md`).

## 5. Torrent projection and locators

**Pinned conventions**, so that independent producers of the same file produce one swarm, not
several:

- one single-file torrent per data file (no BEP 47 pad files are needed);
- `name` = the file name, no extra info keys;
- `piece length` = **8 MiB** for snapshot files (expected; today's constant is 2 MiB). Other
  object classes may use other powers of two ≥ 16 KiB (§8.5), so the piece length is recorded in
  the entry, not assumed;
- hybrid era: `meta version = 2`, `file tree`, plus the v1 `length` and `pieces`.

**Hybrid era.** The info dict contains the v1 `pieces` (SHA-1 per piece), which cannot be
computed from the manifest. So the infohash is carried as a **locator** (v1 20 B, and the v2
32 B infohash where available). Acceptance rule for a consumer:

> fetch the info dict by locator; accept the torrent only if its `file tree` entry for the file
> has `length == size` and `pieces root == root`.

A wrong or stale locator costs a retry, never a wrong file. The SHA-1 half is inside the info
dict but outside what is voted on.

**v2-only era.** The info dict is `{name, piece length, meta version, file tree}`, which is fully
derivable from `(name, size, root)` under the pinned conventions. The v2 infohash can be computed
by anyone; the locator becomes optional.

**Where locators live.** They may stay in the manifest entry next to the identity. What matters
is that the quorum key, the download gate and the acceptance rule ignore them. A separate
transports artefact (Proposal 3) is allowed but not needed.

## 6. Manifest entry format

Every file entry (domain, block, caplin, accessor) carries:

| Field | Meaning | Voted on |
|---|---|---|
| `name` | file name (rules: `20261201-snapshot-name-rules.md`) | yes |
| `size` | length in bytes | yes |
| `piece_length` | torrent piece length (power of two ≥ 16 KiB) | yes |
| `root` | §4 content root | yes |
| `hash`, `hash_v2` | locators (§5) | no |
| `proof_root`, `at_block`, `at_tx_num`, … | chain anchor (§7) | yes |
| `da` | DA block (§8), optional | yes |
| `encoding` | §6.1 production profile, or `none` | yes |
| `salt` | §6.1, accessors only | yes |

The quorum key becomes `(name, root)`. A set is accepted only when every member is canonical,
as the set lifecycle spec already requires. The serialization rules of the UCAN flow spec
(sorted keys, total order of slices, one encoder) apply unchanged.

**Which fields may stand alone.** Every field above is optional in the wire format, because a v1
file has no root yet — so the format allows combinations the table does not describe. The rule
that resolves them: a field voted under the `(name, root)` key needs the root to be voted at all.
`size`, `piece_length`, `encoding`, `salt` and `da` describe the bytes, so without a root nothing
names what they describe and the entry is refused. `hash` and `hash_v2` are exempt by nature, not
by exception — a locator says where to fetch, not which bytes. So is the chain anchor: it is
checked against the chain without reading the file (§7).

Well-formedness, where the fields are present: `root` and `parity_root` are 64 hex characters
(§4); `piece_length` is a power of two of at least 16 KiB, the block the root is built from; a
`da` block carries all of `parity_root`, `parity_size`, `k`, `m` and the field, because the codec
and the sampler take them from the entry and assume nothing from the file's class (§8).

### 6.1 Production parameters

`(name, size, root)` lets a consumer verify a file it **downloaded**. It does
not let a node decide whether a file it can **build** is the artefact the
manifest names, because the bytes are a function of production parameters the
entry does not state. That is the gap behind the `chain.toml` self-check
reporting divergence it cannot interpret.

Two parameters are known to determine the bytes:

- **`encoding`** — the compression profile the data was written under, or
  `none`. Not all files are compressed: a range shorter than the merge limit is
  written uncompressed by rule, which is intended. And when a file is
  compressed, the settings matter: the same 316110 words of hoodi transactions
  come to 33,372,847 bytes under one profile in use today and 34,269,745 under
  another. A profile is named and fixed by the manifest format version, not
  spelled out as loose parameters whose meaning drifts.
- **`salt`** — for an accessor only. An accessor is a function of the primary's
  bytes and the salt it was built under, and that salt is distributed with the
  snapshots rather than generated per node. Without it in the entry an accessor
  root can be verified by download but never by rebuilding.

`size` discriminates some of this incidentally - an uncompressed file is a
different length - but it does not name the profile, and two profiles can agree
on length.

What this buys is a mismatch that is **attributable**. Today the self-check
sees a root differ and calls it a retire bug, which it has no basis to
conclude. With the parameters stated it can say which one differs - and every
answer is a fault, not an excuse:

- parameters agree, roots differ: the content differs. A real divergence.
- the node's `encoding` differs from the entry's: it is writing bytes the chain
  does not use, and must adopt the stated profile.
- the node's `salt` differs from the entry's: there is one salt per chain, so
  either this node never took the chain's or something published a second one.

None of these is a case for carrying on quietly. The only case with no verdict
is a file with no advertised root yet, which is the absence of a comparison
rather than an inapplicable one.

The profile is per entry, not per manifest: a set can hold files written by
different producers, so a single manifest-wide value would be wrong for some
members.

### 6.2 Constraints the distribution depends on

**These constraints are the difference between a private and a public
archive.** A private archive only has to be self-consistent: one operator, one
copy, and writing the newest format is unambiguously right. A public archive
requires independent suppliers to produce byte-identical artefacts for the same
name, because that is what lets any of them verify, substitute or replace any
other. Every constraint below is a consequence of that, which is why none of
them can be settled by whoever is editing the producer - a locally
self-justified choice can silently return a stretch of history to private
status, where only its original holder can supply the bytes and no one else can
produce them.

Reproducing a file from its content is what lets a node check an advertised
root it did not download, and what lets any node other than the original
producer serve a name. Three things determine the bytes, and all three must be
**observable and agreed** rather than settled in code by whoever touches it
next.

**1. The container format.** A file's first byte is its format version
(`FileCompressionFormatV0 = 0`, `V1 = 1`), with V1 carrying a feature-flag byte
after it. A current binary writes V1, so it cannot reproduce a V0 file at all -
not under any settings. Measured on hoodi: the deep-history 100,000-block
transactions files are V0 and are reproduced by neither profile in the tree
(152,455,190 against 128,635,484 and 131,312,220; 161,151,080 against
123,355,270 and 124,722,596), while the 10,000-block files are V1 and reproduce
exactly under the merge profile (33,372,847 and 40,544,469, both to the byte).
A V0 file is therefore **download-only** for a current node, and that is a
property of the file, not a fault.

**2. Whether the words are compressed, and under which profile, keyed by size
class.** Recent files are not compressed; compression happens when merging. The
rule must be stated as a function of the range length the name carries, so that
whoever writes a given name writes the same bytes. Keying it to the producer
instead - as `dumpRange` and the merger did until `seg.Encoding` - means the
bytes follow the route taken, which the name does not record.

**3. The accessor salt.** Minted once at the origin of a chain's snapshots and
distributed with them, so it is a per-chain constant. An accessor is a function
of its primary's bytes and that salt.

What follows for the system:

- Each of the three is recorded in the manifest entry (§6.1) and so is **agreed
  under the same quorum as the rest of it**. A change to a profile is a new
  named profile the agreement adopts, with the file version bumped; it is not a
  constant a developer edits in place, because editing it silently changes
  every file produced afterwards and breaks reproduction against everything
  produced before.
- Each is **observable**: the container version from the file's own first byte,
  the profile and salt from the entry. A node can therefore say whether a given
  name is one it can reproduce, one it can only verify by download, or one
  whose parameters disagree with the agreement - which is a fault.
- The published set is legitimately heterogeneous across format eras. The
  manifest has to carry that, because "my binary cannot reproduce this file" is
  a normal and permanent state for old history, and must not read as a
  divergence.

### 6.3 The writer must be able to target the era it reproduces

The compatibility model in the tree today is **read-side only**, and that is a
network-integrity gap rather than a cosmetic one.

What exists: `Decompressor.CompressionFormatVersion()` is exported and
`db/state` branches on `FileCompressionFormatV0` in seven places - `history.go`,
`merge.go`, `history_stream.go`, `commitment_convert_v3_history.go` - so a
reader adapts to whichever era a file is in. The era is observable.

What does not exist: any way to write V0. `FileCompressionFormatV0` appears
only in read branches; `Compressor` fixes `version: FileCompressionFormatV1` at
construction with no setter and no Cfg field. `merge.go` will merge V0 inputs,
but emits V1, so merging old history upgrades its era and changes its bytes
against the published file.

The consequence: **a node that syncs from scratch cannot produce publishable
bytes for history published in an earlier era.** It will build V1 files for
names the manifest holds as V0, so its roots cannot match, and it can never
serve or republish that history as the canonical artefact - only re-download
it. The archive's defining property is that the whole canonical set is
available though every supplier holds a part of it; a supplier that can never
reproduce the early part is excluded from supplying it by construction, no
matter how much history it holds.

**Backward compatibility of the swarm is a prerequisite, not a choice.** An
individual node may decline to reproduce an earlier era - it then serves what
it downloaded, or does not serve that part of the set at all. The swarm may not
decline, because if every node declines the early history stops being servable
the moment the last holder leaves.

That distinction matters because of what is missing on the write side: with no
V0 writer, **old-era bytes are unregenerable**. The only source of a V0 file is
a surviving copy. A node holding the full chain cannot rebuild one, so the
swarm's backward compatibility today rests entirely on replication. Erasure
coding and the DA layer (§8) raise the durability of copies; they do not restore
the ability to regenerate, so they cannot substitute for it.

So the requirement is:

- The swarm retains the ability to serve every published era. Where that
  ability comes from regeneration, a writer for that era must exist and be
  kept working. Where it comes only from replication, the set is one unlucky
  loss from a permanent hole, and the manifest should make that visible rather
  than leave it implicit.
- A node may still opt out of reproducing an era. It then does not claim those
  names from a local build, and the self-check reads a mismatch there as "wrong
  era", never as divergence.
- Either way the era belongs in the entry (§6.1) and must be checked, because
  today a node silently advertises bytes it produced in an era the manifest did
  not name.

### 6.3a Withholding is not a vote against

One document carries both roles: `chain.toml.v2` is the offer (what this node
can serve) and, through `ChainTomlV2ToCanonicalItems` at the consumer gate, the
vote (what it attests is canonical). So withholding an entry from it has to be
checked against the vote, not only the offer - a node behind the archive
consensus tip must not look like a node that disagrees.

It does not. `CanonicalView.Observe` moves an issuer's vote off a hash only
when that same issuer advertises a **different** hash for that name:

```go
if h, ok := advertised[k.name]; ok && h != k.hash { delete(set, issuerKey) }
```

An absent name leaves `ok` false, so prior support for the canonical hash
stands. Demotion is only ever an explicit act on rewind, never a consequence of
absence. So omission is neutral: it adds nothing and takes nothing away.

The down-vote was the previous behaviour. Advertising a locally rebuilt hash
under a canonical name moved this node's vote onto a competing binding -
actively voting against canonical while also promising bytes it could not
deliver. Withholding removes the competing vote and keeps the support.

Quorum therefore counts support, not attendance, and being behind costs a node
nothing but its ability to serve that name.

### 6.4 A consumer does not build what the canonical set provides

An accessor is derived, so building one looks free. It is not: the bytes depend
on the salt and on the builder's era, so a local build of a coordinate the
canonical set already names produces a *different artefact under the same
name*. The consumer then advertises bytes nobody else can verify, and the
self-check reports a divergence it has no way to interpret.

The rule, in two branches:

1. **If the canonical set provides the accessor, the consumer does not build
   it.** It fetches it, and waits if it is in flight. This is
   `cdecb74a02`'s "a published range is fetched, never rebuilt", extended from
   primaries to accessors.
2. **If it builds one anyway, it may only use it if the bytes match the
   downloadable hash.** A local build is then an optimisation - avoiding a
   fetch - and never a source of divergence, because a mismatch means the
   build is discarded and the file fetched. This is the same shape as
   verification being the promotion gate (§9.1): a locally built member of a
   canonical coordinate is a part until it matches.

Branch 2 is what makes branch 1 safe to relax. Without it, "build only when the
download is late" silently publishes a second artefact under a canonical name,
which is what a 10-minute wait bound would do if it ever gave up.

**Where the check has to sit, for a merge.** A merge does not choose its output
name from a request: the ladder does, by climbing 1, 2, 4 ... steps until a rung
matches. So a merge cannot apply the first branch as stated - it does not know
its target is canonical until it has decided the rung. Observed on a deep
unwind: the unwind cut canonical's `accounts.256-384` down to `256-380` at its
target, forward re-execution re-collated `380-381` through `383-384`, and the
ladder then merged those back into `256-384` -
`site=merge file=v2.0-accounts.256-384.kv from=100000000 to=150000000` - a name
the canonical set already holds, assembled from a cut file plus re-collated
steps. Its bytes cannot match canonical's, which was built from the unbroken
originals, and the difference is not a bug in the merge: the inputs differ.
Every domain reaches that rung eventually, which is why one divergence grows
into several over successive unwinds.

So the rule for a merge is the **planner's**: a rung whose output name the
canonical set provides is not a rung to merge - that range is fetched. Checking
after the fact (branch 2) still catches it, but only after paying for a
128-step merge of a 386 MB file.

**Measured, 2026-12-09.** On hoodi range 004110-004120 the primary is
byte-identical between publisher and consumer, so it was fetched, while the two
transactions accessors differ. Rebuilding from that primary under the datadir
salt reproduces the consumer's copy exactly, so the consumer built them. The
guarded path is not the one that did it: `indexJobsToBuild` waits indefinitely
on an index the downloader owns and logs every local build, and no such line
exists. The unguarded callers of the index builder are
`db/snapshotsync/merger.go`, `db/snaptype/type.go`'s own helper, and
`node/components/storage/provider_unwind_snapshot_rebuild.go`. Which of them
produced these two files is **not yet established** - a straddle rebuild
creates a new range that cannot be canonical, so it is not the obvious
candidate.

## 7. Chain anchors — is it the right data?

A root proves the bytes are the ones named. It does not prove they are the right chain data.
Anchors do, checked against the verifier's own header chain:

| File | Anchor | Granularity a sparse reader gets |
|---|---|---|
| `.seg` (headers, bodies, txs) | header hash and tx / withdrawals roots per block | per block |
| domain `.kv` at a step boundary | `StateRoot` of the closing block, via commitment | per key, with a commitment proof |
| history `.v` | qmtree root → leaf at txNum → `stateChangeHash` | per (key, txNum) |
| inverted index `.ef` | needs absence proofs ("no write in (T′, T)") | open |
| accessors (`.kvi`, `.bt`, `.idx`, …) | derived; rebuilt locally or covered by the set entry | — |

On mainnet the qmtree root is not in the header. It is still an improvement: every leaf commits
to the transaction's pre-state, writes and transition, so one honest node can **prove** a bad
root wrong by re-executing one transaction. A root asserted by the quorum becomes fraud-provable
instead of believed.

All anchors are checked behind `ProofRootVerifier`.

## 8. Data-availability layer

### 8.1 Encoding

- **Systematic Reed–Solomon over pieces.** A piece (8 MiB) is a shard; a 4 GiB file has 512 of them. The data file is the
  systematic part and stays byte-identical on disk.
- **Striped.** Pieces are grouped into stripes of `k` data pieces with `m` parity pieces each.
  Serving or rebuilding one parity block reads `k` blocks, not the whole file. With
  `k + m ≤ 256`, GF(2^8) is enough (the default `klauspost/reedsolomon` field). One RS code over
  all pieces of a 4 GiB file would need GF(2^16), and serving one parity block would read 8 MiB.
- **Parity is its own file and its own torrent**: `<name>.parity`, single-file, same pinned
  conventions, its own root. Adding parity does not change the data file's torrent, infohash or
  swarm, and a consumer that only wants data never touches it.
- The DA block in the entry: `parity_root`, `parity_size`, `k`, `m`, field, and a reference to
  the encoding proof (§8.4) as CID + locator.

### 8.2 Holding and serving

Producers hold the data file and either store parity or compute it on request. Carriers hold any
subset of data and parity pieces. Which subset a carrier holds (deterministic from its identity,
or random) is open.

### 8.3 Sampling and repair

A stripe is recoverable while any `k` of its `k + m` pieces exist. Sampling therefore runs
**per stripe**: a uniform sample over the whole file can miss one unrecoverable stripe. With
`m = k`, an unrecoverable stripe misses at least half its pieces, so `s` samples on that stripe
detect it with probability `1 − 2^-s`.

**Sampling is at the chunk level.** A sample is one 16 KiB chunk (a v2 leaf block) of a randomly
chosen piece, verified against the data or parity root, never a whole piece. Its proof is
the chunk's path inside the piece (9 hashes for an 8 MiB piece = 2^9 chunks) plus the piece's path to the
root (from the piece layer), about 1 KiB in all for a 4 GiB file. Both come from BEP 52 hash
requests or the piece layer, so chunk-level sampling needs v2 torrents. The choice of samples
stays local to the sampler.

Repair: fetch any `k` pieces of a stripe, decode, re-encode the missing pieces, check them
against the roots, seed them.

Sampling shows presence **now**. A carrier can still withhold later; repeated sampling plus
redundancy is the answer, not proofs.

### 8.4 The encoding proof

Without it, sampling is only meaningful if the parity root is trusted. The proof removes that:

- **What it proves:** for every stripe, the pieces under `root` and `parity_root` form an RS
  codeword. So any `k` pieces of a stripe decode to the same data — the data the producing nodes
  encoded — and pieces rebuilt by a carrier match the roots.
- **What it does not prove:** that the data is correct. That is §7.
- **Form:** a STARK (hash-based, post-quantum). Prover cost and proof size for GiB-scale files
  committed under SHA-256 are unknown; FRI applied directly to the committed codeword avoids
  proving SHA-256 inside the circuit but opens 16 KiB leaves per query. A feasibility gate comes
  before any implementation (Part B, N6).
- **Interim:** until the proof exists, `parity_root` rests on the same trust as the rest of the
  entry: voters hold the full file, recompute parity and vote on it.

### 8.5 Beyond snapshots

The layer is written for snapshot files but must extend to other data, first cocoon's auxiliary
data, which will likely use different piece sizes. What makes that cheap:

- **The root does not depend on the piece size.** It is a tree over 16 KiB chunks (§4), so an
  object keeps its identity whatever piece length it is distributed with.
- **The chunk is fixed, the piece is not.** Sampling and its proofs work on 16 KiB chunks for any
  object; only the proof length changes (`log2(piece_length / 16 KiB)` hashes inside the piece).
- **Coding parameters are per object.** A shard is one piece of that object, and `piece_length`,
  `k`, `m` and the field are recorded in its entry and `da` block, never assumed from the class.
  The `.parity` file uses its data's piece length.

So nothing in §4–§8 may assume 8 MiB or snapshot names; snapshot-specific parts are the piece
length chosen for them and the chain anchors (§7). What stays open for other data:

- the anchor that says it is the *right* data (cocoon defines it; §7 covers only snapshots);
- objects smaller than one stripe (`k` pieces), and objects smaller than one chunk, where
  erasure coding gives little: replication, or packing several objects, which conflicts with
  one torrent per object.

### 8.6 Cocoon components that assume BitTorrent

Read from the cocoon repo (`dark-pools-spec`). Only the content store
(`pocs/services/internal/content`) is code; torrent-ccip, webf, identity, tokens, auth,
proof-pipeline and sparse-snapshots are designs that distribute through Erigon's downloader.

What they assume, and what has to change for them to use this layer:

| Assumption today | Under this spec |
|---|---|
| The v1 infohash is the **identity**: content-store disk key, on-chain registry value (`bytes20`), `torrent:<ih>` claim URIs, access control keyed by `keccak(infohash)`, UCAN `pol` on the infohash | Identity is `(root, size)`; the infohash is a locator. Registries, URIs and policies name the root (`bytes32`). |
| v1 torrents only, own bencode code, 16 KiB pieces | v2 (hybrid while v1 lasts); any power-of-two piece length ≥ 16 KiB is fine (§8.5). |
| A name is re-pointed to new content (registry `publish`, `registry.toml`, `webf-manifest.toml`) | Fine: a name is a mutable pointer in a registry; each version is an immutable object with its own root. DA applies to the objects, not to names. |
| Fetch by infohash with no check of the bytes (`GetByInfohash`; the inscription validator trusts the signer) | The acceptance rule of §5: bytes are checked against the root after every fetch. |
| Three unrelated hashes: keccak `dataHash` on chain, SHA-1 infohash, SHA-256 content CID | One distribution root (SHA-256, checkable on chain via the `0x02` precompile). For payloads ≤ 16 KiB the BEP 52 root **equals** the existing content CID's SHA-256 digest; above that they differ, so the CID form must name the tree, not a flat digest. |

**Encrypted objects.** Carriers need no keys: parity, sampling and repair all work on ciphertext,
and the root covers ciphertext. Two consequences:

- Encryption is not reproducible (random IV, per-recipient wrapped keys), so voters cannot
  recompute such an object. Its root rests on the publisher's signature, and the encoding proof
  (§8.4) is the only part of the DA guarantee a third party can verify. For encrypted data the
  proof matters more than for snapshots.
- Today adding a recipient re-publishes the envelope and changes its identity. Splitting the
  object into a ciphertext body (stable root, large, erasure-coded) and a small key-wrap and
  delegation document (changes with the recipient set) keeps the large object stable. This is a
  cocoon design decision; noted here because the DA layer favours it.

**Small objects.** Envelopes, UCANs and manifests are mostly below 16 KiB, often below one stripe.
Erasure coding gives them little; replication does. An empty object has no BEP 52 `pieces root`,
so it needs a defined root (or is not distributed). Packing small objects conflicts with one
torrent per document (PQ signature strategy); left open (question 8).

**Anchors.** Cocoon objects have no chain anchor beyond a signer attestation (§7 covers only
snapshots). Each component has to define what makes its data the *right* data.

## 9. Verification per role

| Role | Checks | Against | Proof |
|---|---|---|---|
| Full consumer | each piece; whole file | `root` | piece layers |
| Full consumer | content | own headers / state roots | §7 anchors |
| Sparse consumer | each piece it reads | `root` | piece layer, or a BEP 52 hash request |
| Sparse consumer | content it reads | own headers, qmtree root | §7, per block / key / tx |
| Sparse consumer | rest is recoverable | `root`, `parity_root` | per-stripe sampling + encoding proof |
| Carrier | pieces it holds or rebuilds | `root`, `parity_root` | piece layers + encoding proof |
| Voter | everything above, recomputed | the full file | — |

### 9.1 The entry against the file's contents

§9 verifies a file's content against roots and chain anchors. A second,
independent family verifies the **entry's claims** against what the file itself
reports - confirmation that a producer wrote what the manifest says it wrote.
Ordered by cost, because the cheap ones are affordable on every file at startup
and the expensive ones are not:

| check | cost | catches |
| --- | --- | --- |
| `size` against `stat` | O(1) | truncation, a stale entry |
| container era against the file's first byte | O(1) | a file written in an era the entry does not name (§6.2) |
| compression applied, from the header's dictionary size | O(1) | an entry claiming a profile the bytes were not written under |
| the name's range against `wordsCount` | O(1) | a short or long file under a full-range name, for the types `oneEntryPerBlock` covers |
| the name's range against `emptyWordsCount` | O(1) | for transactions: every block carries two system txns, so a clean 100,000-block file reports exactly 200,000 empty words |
| `root` recomputed | O(file) | any byte difference, given the root is agreed |
| accessor rebuilt from its primary and the entry's `salt` | O(rebuild) | an accessor built under a different salt, or from another generation of the primary |

**What they cannot do.** The count checks are necessary, not sufficient:
a file can hold the right number of entries and the wrong content - a dump that
reopened one transaction window per block held 277,292 words of which 204 were
distinct, and every count check passes on it. Only the root catches
substitution, and only where the root is agreed. Likewise the profile cannot be
fully verified from the file: the era and whether compression was applied are
observable, the exact settings are not, so a wrong profile is caught through
the root rather than directly.

**What makes them conformance rather than integrity.** A root mismatch alone
says the bytes differ and nothing about why. These checks say *which claim*
fails, which is what turns an uninterpretable hash difference into an
attributable fault - the same purpose as §6.1, applied per file instead of per
comparison. The cheap rows need no agreement beyond the entry itself, so they
are usable before the quorum work lands.

## 10. Errata for superseded documents

- **BEP 52 padding** pads the leaf layer with zero hashes. It does not duplicate the last leaf
  (Proposal 2, "Merkle structure").
- **v2 pieces are not 16 KiB.** 16 KiB is the block (leaf). A piece is a power of two ≥ 16 KiB
  and is the unit of a piece layer (Proposal 2).
- **MICE is not the same tree.** `mi-sha256` (draft-thomson-http-mice-03, expired February 2019)
  is a linear chain: `proof(rᵢ) = SHA-256(rᵢ ‖ proof(rᵢ₊₁) ‖ 0x01)`, last record
  `SHA-256(r ‖ 0x00)`, record size in the first 8 octets of the body. Its root cannot be derived
  from a BEP 52 root, and a record in the middle cannot be verified without the records before it
  (Proposal 2; `docs/domain-epoch-unwind.md`).
- **`Repr-Digest: sha-256=`** (RFC 9530) is a flat digest of the representation, not a Merkle
  root (Proposal 2).
- **A hybrid infohash cannot be derived from the content root**, because it covers the SHA-1
  `pieces`. Only a v2-only infohash can be (§5).

HTTP transports remain possible but peripheral: a plain HTTP source can serve piece-aligned
ranges that are checked against the piece layer of the same root.

## 11. Open questions

1. Which subset of pieces a carrier holds (§8.2).
2. Stripe width `k` and `m`: cost of serving and of a degraded read versus sampling effort.
3. Whether producers store parity or compute it on request.
4. Encoding proof: prover cost, proof size, field (§8.4).
5. Absence proofs for `.ef` (§7); depends on KeyIndex persistence on the qmtree track.
6. Chunk-level (16 KiB) proofs for sampling and sparse reads: anacrolix decodes BEP 52 hash
   messages, but whether it can serve and request chunk-level proofs, and verify below piece
   size, is unverified. Sampling depends on it.
7. Whether `preverified.toml` carries the v2 infohash, which would make the pinned genesis
   independent of SHA-1 (G2).
8. Extension to cocoon data (§8.5, §8.6): anchors per component, small and empty objects,
   and the CID form of a root.
9. Auxiliary data and the standard set — **resolved, see § 12.** The `auxiliary` section
   bundled two independent properties: what a file is *for*, and how its authenticity is
   *established*. Separating them replaced both "auxiliary" and "the standard set" with one
   capability-extension model, in which the chain's root is a legal value of an extension's root.

---

## 12. Capability extensions

**Release 1 scope — the model has to be in place for the roles we already ship, and a basic Otto
operation has to work against it (N7).** This replaces § 11 item 9's two-set reading. There are not two kinds of
distributed data with two trust models; there is one namespace, and core is the grant at the top
of it.

### 12.1 The line

A role is **core** when the node processes it to follow and validate the chain. It is an
**extension** when the node holds it only because something else will process it — a query, an
analytics run, an extraction. The node's own RPC sits on the extension side: the direction of
travel is that in-node RPC becomes an embedded Otto instance, so an RPC consumer is a component
with the same standing as a standalone one, not a privileged part of the node.

The step-alignment rules already draw this line. `Unalign` panics for accounts, storage and code
because they hold the state a rebuild reads; `mayLagAlignedEnd` already permits only `rcache` to
lag the shared ceiling; the standalone indices have their own lever in `UnalignIdx`. An
extension's files sit outside the ceiling by the same mechanism, so this needs no parallel
machinery.

As of now:

| | Roles |
|---|---|
| **Core** | accounts, storage, code, commitment, receipt, headers, bodies, transactions, transaction-to-block |
| **Extension** | `rcache` (fat receipts); `logaddrs`, `logtopics`, `tracesfrom`, `tracesto` |

`receipt` is core because `kv` marks the tiny receipts required for node-operations: the node
processes them for itself. `rcache` carries the logs a query wants, so it is an extension
alongside the indices it is read with.

Extension is not the same property as auxiliary. This line is about who processes the data; being
auxiliary is about how long it stays available (§ 12.8). The extensions this producer ships are
not auxiliary — they are retained like domains.

### 12.2 One namespace, narrowed

Capability commands already narrow along their path — holding `/snapshot` confers
`/snapshot/advertise`. An extension is a segment:

- `/snapshot/advertise/<ext>` — may offer this extension's files
- `/snapshot/attest/<ext>` — may vouch for them

A root granted the unnarrowed `/snapshot/advertise` covers every extension, which is the case
where the chain's root vouches for the RPC-support extensions this producer ships. So "a
standard-set file is trusted like a domain" and "an auxiliary file declares its own root" are the
same rule read at two depths of one path, rather than two schemes.

### 12.3 Carriage and discovery

One manifest document per extension; the core manifest carries core only. A core node therefore
never parses an extension's entries — which matters because `ParseV2` sets
`DisallowUnknownFields`, so a reader that does not carry a section's schema rejects the whole
manifest rather than skipping the section. `auxiliary` must not ship as a section in v2 for this
reason; extensions are documents named by a capability segment, not a list inside somebody else's
file. Removing it is free while v2 has not shipped and needs the absent breaking-format quorum
afterwards (§ MAPPING.md).

Discovery is the grant: a peer's grant set is the list of extensions it can serve, and the
consumer gate already walks a bundle addressed to the peer's DID. No root index to publish and
keep fresh, no speculative fetch, and an unknown extension is declined without being parsed.

### 12.4 Need

Need is **node-local, runtime and mutable**, and it is a third axis — not trust, not membership.
A config change is detected and turned into work: the delta is a gap to close, which
`onPeerManifestReceived` already computes on every peer manifest rather than only at bootstrap.
Nothing about adding an extension later requires a fresh datadir, because a missing value is
loaded.

Managing need is Otto's product area; this plan provides the interface and one worked example.
The interface must therefore be callable by an embedded consumer while the node runs. A
launch-time flag pinned in the datadir does not satisfy that: `kvcfg.PersistReceipts` is the
example of the declaration, not the shape of the mechanism.

### 12.5 Adding an extension is an operation, not a setting

The closest existing thing is online DDL. Adding an index costs something the first time — a
download, a build, a catch-up — and has to be observable while it runs, but it is not performed
by bouncing the database. Adding a *table* does not require a restart either. Removing one is
`DROP`, equally online, and on this side it is a retention action: withdraw before release.

Our two worked examples are those two shapes. The log and trace indices are `CREATE INDEX` —
derived from data the node already holds, so a node could in principle build them instead of
fetching them. `rcache` is closer to `CREATE TABLE`: values that are not a reordering of
something already present.

Four things follow.

An extension has **progress state**, not a boolean: requested, backfilling, caught up, serving.
The consumer that asked for it has to be able to tell which, because "not yet" and "not wanted"
lead to different behaviour in the thing issuing queries.

A backfill must not read as a stall. The first run is slow by construction, so whatever watches
it needs a bound derived from the work outstanding rather than a fixed deadline.

Nothing refuses to start over a changed extension set. A database does not decline to open
because its indexes differ from last boot, and `EnsureNotChanged` is that refusal. Detecting the
difference is right; making it fatal is what the operation framing removes.

**Adding an extension must not require a new build.** A server does not need a new binary to hold
a new table, and `statecfg.SchemeMinSupportedVersions` is a compiled table — if a new extension
needs an entry in it, "extension" is only a compile-time partition with extra steps. This forces a
split the scheme has to make explicit: **holding, verifying and serving an extension needs only
its name, root and hashes; interpreting its contents needs code.** A node can carry and serve an
extension it cannot read. Only a processing consumer — the embedded Otto, or a standalone one —
needs to understand the format. The carrier mode of N5 is the same property taken further: hold
and serve pieces without running the chain at all.

### 12.6 Where an extension's data comes from

A new source is an addition to the data model, and it is produced in two phases.

**Initialize**, when history is required: a map-reduce over the canonical inputs, mapping ranges
and reducing to the extension's files. This is the `CREATE INDEX` backfill, and it is where
`Provenance` earns its fields — `Inputs`, `Transform`, `Version`, `Deriver` describe a derivation
over a closed range of content-addressed inputs, which is what makes it checkable by recomputing
it. Those fields belong in the extension's own document, not in the core manifest.

**Maintain**, afterwards: participating nodes produce the extension at the tip as blocks arrive.
Production is therefore federated, not single-publisher, and the capability grant is what says who
may do it.

Two consequences the rest of the scheme has to absorb.

**History is optional, so need carries a horizon.** "From now on" is a legal answer — an index
created without a backfill. A need declaration is therefore (extension, from where), not a
boolean, and a tip-only extension is a normal state rather than an incomplete one. But the
consumer's horizon is only a *request*; what it can actually get is bounded by the suppliers'
window (§ 12.8), so progress has three outcomes rather than two: still backfilling, caught up, and
**cannot be satisfied past here**.

**Extension output still has to be reproducible**, for the same reason everything else does: a
name must determine its bytes. Two participants covering the same range must agree, and extension
output inherits the merge-ladder hazard rather than escaping it — a range cut by an unwind and
rebuilt from other pieces produces a name whose bytes cannot match, and the same withhold
discipline applies.

### 12.7 A limited supplier set changes what a vote is worth

App-specific data typically has few suppliers, and that is a difference in kind rather than
degree.

**Counting stops being evidence.** The quorum denominator is the observed issuers, so when the
supplier *is* the population a majority is trivially satisfied, and a floor of three would make
the extension unobtainable instead of safer. So the per-extension root is not a second route to
the same quorum — **it is what replaces counting when there is nothing to count.** The consumer's
decision moves from "how many vouched" to "do I configure this root at all", which is a decision
it makes once, out of band, rather than per file.

This is also why the chain's root is the right one for the RPC-support extensions: their supplier
set is the whole publisher population, so counting works there. The supplier set, not the
purpose, is what selects the mechanism.

**Reproducibility stops being checkable by cross-reference** and becomes checkable only by
recomputation. With one supplier there is no second computation to compare against, so
`Provenance.Inputs` is the whole of the consumer's recourse: trust the deriver, or recompute from
content-addressed inputs. Keeping the derivation reproducible is what preserves the second option,
even though no quorum will exercise it.

**Availability, not just belief, becomes the binding constraint.** Few suppliers means the data
can simply stop being served, and belief-per-file says nothing about that. An extension with a
small supplier set needs residency commitments to be useful at all, which is the axis that is
cheap to ignore for chain data and load-bearing here. It is also where `unreadable` rather than
`absent` does its real work: an app extension nobody is serving right now has not been shown not
to exist.

### 12.8 What makes data auxiliary: a bounded availability guarantee

The horizon is not really the consumer's choice. In practice it is **how long the cooperating
nodes are prepared to keep sharing the data**, and that is typically time-bounded. **That is what
makes data auxiliary** — not that it is derived, and not that consensus does not need it.

This separates two words this document had been using as one:

| | What it is about | Test |
|---|---|---|
| **Extension** | who processes it | the node holds it only because something else will read it |
| **Auxiliary** | how long it is available | it is held for as long as its suppliers choose, which is finite |

The RPC-support extensions are extensions with **chain-grade availability**: their supplier set is
the whole publisher population and they are retained like domains. An app dataset is an extension
with a **window**. Both are extensions; only the second is auxiliary. Being an extension is why it
is carried separately; being auxiliary is why its availability has to be stated rather than
assumed.

Three things the scheme has to carry as a result.

**An extension document declares a window, not only coverage.** Coverage says which ranges exist
now; a window says how much longer they will. The window a consumer reads is the *advertise*
horizon, never the hold horizon — a supplier keeping ten years for its own processing while
offering thirty days is offering thirty days. A consumer deciding whether to configure a root
needs both, and they are different facts — a complete coverage list with a thirty-day window is
not the same offer as the same list with no expiry.

**Expiry is the steady state, not a fault.** For chain data a file leaving the set is a defect; for
an auxiliary extension it is routine. So the consistency checks and the retention machinery have
to treat an extension's aging-out as ordinary — withdraw before release, and nothing alarms.

**This is where `unreadable` rather than `absent` is load-bearing**, not merely correct. Data that
has aged past its suppliers' window has not been shown never to have existed, and a consumer that
reads it as absent will conclude the chain says something it does not. A bounded guarantee makes
that failure the normal case rather than an edge case.

### 12.9 Is the model complete? The cases, and where the state runs out

Enumerated from what we know, rather than from what the mechanism happens to support. Each row
asks whether the model gives a defined outcome, and whether the *state* can represent it.

| Case | Disposition | Covered |
|---|---|---|
| Core validating node | produce all, hold = prune, advertise = hold | yes, today's behaviour |
| Archive publisher | produce all, hold all, advertise all | yes |
| RPC node reading the index extension | hold + read, advertise maybe 0 | model yes, **state no** |
| Private processor | hold, advertise 0 | model yes, **state no** |
| Carrier (N5) | hold + advertise, no produce, cannot interpret | model yes, **validation undefined** |
| Extension initializer (map-reduce over history) | produce deep, hold, advertise | **produce horizon missing** |
| Tip maintainer | produce at tip only | **produce horizon missing** |
| Windowed app-extension supplier | produce + hold + advertise, all expiring | model yes, **state no** |
| Windowed app-extension consumer | hold a window, read | model yes, **state no** |
| Unwinding node | a deeper read class | decided, unwired |
| Embedded Otto / standalone Otto | consume; need declared at runtime | model yes, interface absent |

Four gaps follow, and the first two are the ones that widen the model rather than the code.

**Accumulation decides whether a produce window can be honoured.** The depth a type outputs and
the depth of input it needs are different numbers, because backfilling may be needed to create
initial state irrespective of what is served. A per-range type builds only the window it serves; an
accumulating one needs the inputs from the start to produce anything, so it has no tip-only
producer — the initial state has to be accumulated first. The produce window alone does not say
what producing costs, so **accumulation is a declared property of the type descriptor**, and it is
what says whether a produce horizon means anything. The `produce` inside `hold` containment is
about the type's own output; its inputs are other roles' files under their own horizons, so an
accumulating type's need reaches through to its inputs at full depth.

**Produce is a horizon, not a boolean.** The production model is a map-reduce that initializes
history *if history is required*, then maintenance at the tip. Those are two different produce
depths, so `produce` belongs with `hold` and `advertise` as a window and not a flag — an
initializer produces deep and a tip maintainer produces shallow, and both are correct. The
containment is then `advertise ⊆ hold` and `produce ⊆ hold`, with no relation between `produce`
and `advertise`: a node may advertise depth it fetched rather than produced, which is the carrier,
and produce depth it does not advertise, which is the private initializer.

**The state is per file; the disposition is per role.** The seven lifecycle states — Declared,
Downloading, Downloaded, Indexing, Indexed, Validating, Advertisable — describe one file's import.
Progress toward a horizon (backfilling, caught up, cannot be satisfied past here) is a statement
about a *role*, and there is nowhere to put it. A consumer asking "is the log index usable yet"
is asking a role-level question that no per-file state answers, and rolling it up from the files
cannot distinguish "no files yet because nothing is held" from "no files yet because the backfill
has not started". **This is the state that has to widen**: a role-level disposition and progress
record that the per-file machine reports into.

**`Advertisable` cannot express "held but not offered".** It is one terminal state meaning
readable-here and publishable-at-once, so there is no representation for a file that is readable
and withheld. Every row above marked *state no* is this gap.

**Validation of a type the node cannot interpret — resolved.** The mechanism communicates
validation *state*, not meaning. What validated means for a file is specific to its type and its
trust root and is out of scope here, except for core files where the model is defined. Validation
is a step that may default to a no-op, so a supplier that cannot interpret a type still offers
sound bytes. Integrity — the bytes are the ones the name binds — is the one check that is not
type-specific, and it is never negotiable. A consumer either requires a declared vouching or does
not; what it does when it does not is its own business. Requiring one is what it gives up in order
to use storage nobody vouches for.

The capability namespace already separates the two: `/snapshot/advertise` offers bytes,
`/snapshot/attest` vouches for them, and a carrier holds the first without the second. So the
attestation travels with the offer rather than being implied by it — **and it has to be declared.**
An offer silent about the content check cannot be told from one that was checked, so silence is
refused exactly as an explicit refusal to vouch would be. Entries therefore carry the attestation
state explicitly, and `undeclared` is a distinct value, not a default to vouched.

Two smaller ones, both resolved by one rule: **a grant and a supplier's window bound the offer,
never the holding, because holding is a local decision.** Revoking a grant drops the advertise
horizon to zero and leaves the holding alone — the node becomes a private holder, which is the
same transition as choosing to offer nothing, driven from outside instead of from configuration,
so it needs no state of its own. And a window that moves while a consumer is filling bounds
acquisition rather than retention: a coordinate already held stays held, and `boundedBy` reports
where acquisition stops *now*, so it is not terminal. The failures to avoid are reading a rising
floor as data loss and re-requesting below it forever.

### 12.10 The precondition

A role the node does not hold must read as **unreadable**, never **absent**. Today it does the
opposite: with `Enabled: false`, `DomainRoTx.GetLatest`, `GetAsOf` and `GetLatestValSize` return
`found=false` with a nil error, so a node that does not hold a domain reports that the value does
not exist. That is the `unreadable`-into-`absent` conversion `Lookup.unreachability_never_answers_absent`
forbids, and it is why the existing flag has to be hard — a node whose files have not arrived is
indistinguishable from a chain where the value never existed. Need cannot safely be mutable until
this answer changes.

### 12.11 Open

- ~~The `<ext>` vocabulary and the extension → roles mapping.~~ **Closed: there is no separate
  vocabulary.** An extension is a path over role tokens, not a name needing a mapping table. The
  capability namespace already narrows hierarchically, so grouping is expressed by path depth
  (`/snapshot/advertise/logaddrs`, or `/snapshot/advertise/logs/logaddrs` if a parent is ever
  wanted) and the leaf is the role token the file name already carries. Nothing to invent, nothing
  to keep in step, and classifying a file never needs the extension name because the leaf is the
  role. A real grouping would only be needed for roles that must be adopted together, and there are
  none: `.ef` and `.efi` are file kinds of one role, already covered by its file set, and holding
  `logaddrs` without `logtopics` is legitimate.
- ~~Whether a grant may narrow below an extension to individual roles.~~ **Decided: no.** The role
  is the smallest grantable unit. Finer narrowing would let a publisher serve half a role's file
  set and make every consumer reason about partial sets, and no use case asks for it — revisit if
  one appears rather than carrying the complexity now.
- Caveats finer than path narrowing must fit `EvaluatePolicy`, which understands only equality
  against a named argument.

---

# Part B — Delivery plan

The v1 base has had enough testing to be stable, although it is not released. Most of this plan
is **additive**: new packages, new optional fields, new torrents that older nodes ignore. Additive
work starts now and lands on the branch while the soak continues on v1. Only a few steps change
behaviour the soak already covers; those are listed separately and gated.

Release 1 (3.11 or 3.12) is then a cut of whatever has soaked by that time. The one hard rule for
the cut: anything that would be a migration later must be in it (the root as identity, the
versioning rule below, and the extension carriage of § 12).

Behaviour changes follow TDD (see `CLAUDE.md`).

## Next steps — additive, start now on v1

### N1 — Format room and versioning rule

- Define the optional entry fields now: `root`, `size`, `piece_length`, `hash_v2`, the `da` block (§8.1) and the
  history anchor fields (§7).
- `meta` and `salt` are `name → infohash` maps today; they become entry lists like the others
  (the one shape change, so it goes first).
- Versioning rule: an optional field does not change the format version; only a breaking change
  does. `ParseV2` rejects any version other than its own, so a bump for an additive field would
  cut older nodes off.
- **Why the fields have to exist up front.** `ParseV2` refuses a key it does not know, so a field
  cannot be introduced by one producer and ignored by consumers until they catch up. That is the
  intended posture - every manifest is ours, and an unrecognised key is a producer we do not
  control or a skewed pair - but it means room in the format is made now or not at all.
- **Test:** a manifest naming a field no version defines is refused, and every field this section
  lists round-trips.

### N1a — `meta`/`salt` became entry lists: a total break on v2

`meta` and `salt` were tables of `name = hash`; they are now entry lists, so they can carry a
root like every other section. Under strict parsing the consequence is total rather than local: a
manifest in the old shape is refused whole, because every one of its `meta.*` and `salt.*` keys is
an unknown field. Every v2 manifest published before this change is unreadable by this version,
and the reverse.

This is allowed only because v2 has never shipped - Release 1 is the first - and it is the clearest
case of the N1 premise that format room is made now or not at all. It is written down because the
failure does not look like a format change: a reader seeing `unknown field(s): meta.erigondb.toml`
hunts for a rogue producer. `describeTomlError` now names the shape instead when every refused key
is one of these, so the report says which it is.

Nothing in the field is affected. A mixed fleet across this commit is, totally - rebuild both sides.

### N2 — Record and check the root on v1 — **done**

- Producers compute `root` (§4) with `merkle.NewHash` and write `root`/`size` into entries. No v2
  torrent is needed to compute it. Hashing runs off the publish path: a whole snapshot directory
  is minutes of reading, so a publish round advertises the roots that are ready and the rest
  arrive in a later round. A record is keyed by length and modification time, not path, because an
  adoption cutover rebuilds a file in place under the same name.
- Consumers check the downloaded file against `root` and `size` when present, after the v1 piece
  check. A mismatch demotes the file like any other verification failure.
- The quorum still keys on the v1 infohash. This phase only proves, in the soak, that roots are
  deterministic across producers and that the check holds.
- **Tests:** two producers record the same root for the same file; a file whose bytes do not match
  `root` is demoted.

### N3 — Chain anchors that actually run — **done**

Two checks, at two altitudes, neither of them the orchestrator hook:

- **Acceptance time, claim against chain.** `convert.go` now copies anchors onto peer entries, and
  `AnchorValidator` drops an entry whose claimed root contradicts the header this node already
  holds. A header we do not have yet is not a contradiction — a fresh sync has none of them, so
  rejecting on absence would reject every claim. This needs no bytes, so it runs before the
  download rather than after it.
- **After indexing, file content against chain.** This already existed: `CommitmentDomainValidator`
  Phase B reads the downloaded `commitment.kv` through the aggregator and compares its recorded
  root to `header.Root`, on publisher and consumer alike. It is strictly stronger than checking the
  file against the manifest's claim, which is why no third check was added.

`HashProofVerifierStub` stays a stub, and its own comment says why: file bytes are not
bit-comparable to a state-trie root. The bit-comparable claim is the content root (N2), checked in
`onDownloadComplete`; the state-trie claim is checked by the two above. The hook has no remaining
job, and waits on the segment-proof scheme (N6).

- **Test:** an entry whose anchor contradicts the chain is dropped on the peer path; an entry whose
  anchor block this node lacks is kept.

### N4 — Erasure-coded parity

- Codec package (`klauspost/reedsolomon`, striped, §8.1); the `.parity` file and its own torrent;
  `da` blocks written. Nodes that do not know `da` ignore the block and the parity torrent.
- On v1, `parity_root` is computed the same way as `root` (N2); the parity torrent is located by
  its v1 infohash until v2 arrives.
- Producers compute parity; voters recompute it and vote on `parity_root` (interim trust, §8.4).
- Decide open questions 2 and 3 by measuring serving cost per parity block and degraded-read
  latency at candidate `k`.
- The codec and the sampler take `piece_length`, `k`, `m` and the field from the entry, with no
  snapshot-specific constants, so cocoon data can use them unchanged (§8.5).
- **Tests:** parity is deterministic across producers; a wrong `parity_root` is not ratified;
  decoding any `k` pieces of a stripe restores the data root; the same holds at two different
  piece lengths.

### N5 — Sampling, repair, carriers

- Per-stripe sampling and repair (§8.3), off by default.
- Samples are 16 KiB chunks with Merkle proofs (§8.3). v1 piece hashes cannot verify a chunk, so
  on v1 this step builds and tests the procedure, the per-stripe selection and repair against
  roots recorded in N2, with proofs computed locally in tests. Sampling over the network starts
  with G1, through BEP 52 hash requests (open question 6).
- A carrier mode: hold and serve pieces without running the chain. Decide open question 1.
- **Exit:** a carrier-only fleet keeps a file recoverable after every full seeder leaves.

### N6 — Encoding proof feasibility

- A standalone prototype, outside the node: prover time and memory, proof size and verification
  time for a representative 4 GiB file at candidate `k`, `m` and field. A STARK over the codeword
  and FRI on the committed codeword are both candidates.
- Its result decides whether E1 below goes ahead.

### N7 — Capability extensions in the cut

The model of § 12 has to be **in place for the roles we already ship**, and a basic Otto
operation has to work against it, before release 1. Reserving format room is not enough.

In dependency order:

1. **The read answer** (§ 12.9). A role the node does not hold must read `unreadable`, not
   `absent`. Everything else rests on this: with `Enabled: false` the domain read path returns
   `found=false` and a nil error, so an extension that has not arrived is indistinguishable from
   a chain where the value never existed. Nothing below can be wired safely first.
2. **Need as a runtime interface.** Callable by an embedded consumer while the node runs, with
   progress a consumer can read — backfilling, caught up, cannot be satisfied past here
   (§ 12.5, § 12.6). Not a launch flag; `kvcfg.PersistReceipts` is an example of a declaration,
   not the shape of the mechanism.
3. **Carriage and grants.** `auxiliary` out of `ChainTomlV2`; an extension's files in their own
   document; `/snapshot/advertise/<ext>` and `/snapshot/attest/<ext>` reserved as narrowings.
   These are the migration-afterwards items — free now, needing the absent breaking-format quorum
   once v2 ships.
4. **The two worked examples**, as extensions rather than as special cases: `rcache`, and the
   `logaddrs` / `logtopics` / `tracesfrom` / `tracesto` group. They fail differently, which is the
   point of using both — one is domain-shaped with an existing (hard) declaration, the other
   index-shaped with none.
5. **A basic Otto operation end to end** over one of them. Proposed exit: a log query answered
   from the index extension on a node configured for it, and correctly reported as unreadable
   rather than empty on a node that is not. That is the acceptance test for the whole chain
   above; the format decisions alone cannot demonstrate it.

**This fits the lifecycle we already have.** For core files `produce` is implicit — the node always
builds them — and `hold` is `prune`. An extension is the same lifecycle with those two made
explicit, not a parallel subsystem.

`prune.Mode` is already the right shape for `hold`. Its axes (`History`, `Blocks`,
`CommitmentHistory`, `Receipts`) are `BlockAmount` distances rather than booleans, so it is already
a horizon in the sense of § 12.6. And `prune.EnsureNotChanged` already *accepts* a retention-window
change in either direction, rewriting the persisted value and logging the transition rather than
refusing — only narrowing from `KeepAllBlocks` stays rejected. So the "detect a config change and
turn it into work" behaviour exists on this axis already; `kvcfg.PersistReceipts` was the wrong
precedent to reach for. Under the archive model even prune's remaining caveat, that widening cannot
bring back already-pruned state, lapses: a missing value is fetched.

What is missing is narrower than it looked:

- `prune.Mode` names `Receipts` but has **no axis for the four log and trace indices**, so there is
  no horizon to declare for them.
- `produce` has to become legible outside `db/state`.
- `advertise` needs a per-role gate, a grant check, and **a horizon of its own**. `prune` gives
  `hold` a distance per axis and advertisement then follows the inventory, so today the two are
  forced equal by construction. A node that keeps depth for local processing and offers only a
  recent part of it cannot be expressed at all.

  The conflation is declared rather than incidental. `LifecycleAdvertisable` is documented as
  "the single Ready gate: file is usable for internal reads AND eligible for external
  publication" — one terminal state answering both questions. For core files that is correct,
  because the two answers coincide there.

  **So the state machine stays common and gains a specialization, rather than forking.** The
  terminal state's two meanings separate: readable-here and publishable-to-peers. A core role
  collapses them, which is today's behaviour and remains legal
  (`Lookup.one_window_is_a_legal_disposition`); an extension may hold past what it offers. No new
  machine, no second lifecycle — the role's disposition parameterises the one that exists, the
  way the kind dispatch already parameterises its grouping.

  **A private file falls out of this as an advertise horizon of zero** — held, readable here,
  offered to nobody — with no state of its own. Which gives the acceptance criterion for the
  whole shape: **deciding to publish later must be a configuration change, not a code change.**
  Today it is a code change, because `LifecycleAdvertisable` means both things at once and
  `GenerateV2` emits whatever carries a torrent hash, so there is no way to hold a file and not
  offer it. That also makes the smallest useful red test: hold a role, advertise nothing, and
  assert the published manifest omits it.
- the read answer has to stop saying `absent`.

**Where this leans: auxiliary types become pluggable.** Adding a data type should mean writing a
producer and a consumer, not reasoning about the lifecycle — and the processes and tests around a
new file type should be generated rather than hand-written per type. The generic side is carriage,
validation, advertisement, the horizons, the manifest and the grant check; a type supplies only how
its bytes are derived and how they are read.

The producer end of that boundary already exists in Otto, which is where this is heading. Its
`mapreduce.Runner` is an interface of `Identity()` and `Run(ctx, stdin, stdout)`, implemented by
`Subprocess` and `Container`, so a map or reduce step is an out-of-process plugin fed Arrow on
stdin; and its `schema` package states the boundary directly — "it imports no erigon package, so
that a map built on it links none". `Identity()` is the deriver that `Provenance` names, and
`PartialName(range, id)` already makes a partial's name carry its range and its transform identity,
which is reproducibility by construction.

What is missing is the erigon end: registering a type so a reduce output becomes a named, rooted,
vouched, horizon-governed file the common lifecycle carries. (Otto is a separate branch and not
merged into the reference, so this is the direction rather than a dependency.)

**We write the lifecycle; the plugin writes producer and consumer.** And the instrument that
exercises a lifecycle is the unwind — it stresses produce (boundary regen), hold (trim), advertise
(withhold and re-advertise) and the read answer in one operation, which is why it is what the soak
drives.

By that measure the four indices have no lifecycle at all yet, rather than a faulty one. They are
not in `AllDomains`, so no boundary step is regenerated for them, and they are explicitly excluded
from the mode-B history gate:

> Non-history files (block seg, tracesfrom/tracesto/logaddrs/logtopics) are never consulted by
> either consumer and stay excluded.

That reason is accurate today and expires the moment a consumer queries them — which is what an
Otto operation over the index extension does. So writing their lifecycle means putting them through
unwind, and the unwind legs the soak already runs are the test.

**This is not a requirement for core files.** Core does not need to be pluggable — produce is
implicit and the two horizons coincide. The reason our own auxiliary files matter is that they are
the in-tree instance of the pluggable path: they let the whole flow be exercised before any
third-party type exists. If `rcache` and the log and trace indices can travel the generic path, a
new type can; if they cannot, no amount of plugin interface will help.

**Where the code stands today**, surveyed for the five extension roles. The spec names four
decisions (`LOOKUP.md` § Extension disposition); the code makes two of them, in subsystems that do
not consult each other.

| Decision | Where it is made now | Matches |
|---|---|---|
| produce | `Domain.Enabled`, `Hist.IiCfg.Enabled`, `InvIdxCfg.Enabled` in `statecfg` | partly |
| hold | the flow orchestrator's gap requests, driven by the peer's offer | no |
| advertise | `GenerateV2` emits every inventory file carrying a torrent hash | no |
| read answer | `Enabled: false` returns `found=false` with a nil error | no |

- **Produce is invisible outside `db/state`.** Nothing in `node/`, `execution/` or `rpc/` reads
  `Domain.Enabled`, so the rest of the system cannot tell whether a role is being built. `rcache`
  is the sharper case: its domain block carries no `Enabled` field at all, so the domain defaults
  to false from the zero value, and `EnableHistoricalRCache` only flips the history flags — the
  domain itself is turned on solely by `EnableDomain`, from the custom-trace stage.
- **Advertise has no per-role gate and no grant check.** `GenerateV2` walks the inventory and
  emits whatever has a torrent hash; the only filter is the per-file `LifecycleAdvertisable`
  state, which answers "did this file pass validation", not "may this node offer this role".
- **Hold follows the offer rather than a declaration** for extensions, which is wrong in both
  directions: a node fetches and indexes roles it will never query, and raises no gate for a role
  it needs that no peer offered. For core files hold is already `prune`, and that is the precedent
  to extend rather than a new mechanism — see below.
- **The read answer is the live defect.** Because `rcache`'s domain is off by default, every
  `GetLatest` and `GetAsOf` against it on an ordinary node already reports that the value does not
  exist. This is not a hazard introduced by making need mutable; it ships today.

Otto consumes this rather than contributing it, so the interface has to land on the reference
branch before Otto can exercise it. The § 12.7 window is not exercised by these two examples —
their supplier set is the publisher population and they have no expiry — so bounded availability
stays a model decision, tested by the first extension that actually has a window.

### Owned by other tracks

- **Sparse-read verification** belongs in the Otto spec, which does not exist yet. The rules for
  sparse consumers in §9 are the input to it.
- **History anchors** (§7) come from the qmtree track: twig roots in snapshots, aggregator
  integration, KeyIndex persistence for `.ef` absence proofs.
- **Cocoon alignment** belongs to the cocoon track: identity moves from the v1 infohash to the
  root in the content store, registries, claim URIs and UCAN policies; the content store builds
  v2 torrents; fetches check the root. The §8.6 table and Appendix A are the input.
  **Sequencing:** the Erigon DA layer is expected to release before any non-POC cocoon, so cocoon
  adopts the released format rather than shaping it. Two consequences: Erigon's release must not
  bake in snapshot-only assumptions (§8.5), and cocoon should move to root identity before its
  first release, which avoids an on-chain migration of `bytes20` registry values.

## Gated steps — change soaked behaviour

### G1 — Upstream hybrid torrents merged in (prerequisite)

A v2/hybrid torrent builder (anacrolix has none), hybrid torrents for all data files, and the
downloader accepting them. The soak moves to hybrid torrents here.

### G2 — The quorum keys on the root

- `CanonicalView` keys on `(name, root)`; the download gate and `ValidateAdvertisement` follow.
  N2 has already shown roots to be deterministic, so this is a switch, not new logic.
- Pinned genesis: roots are read from the `file tree` of the hybrid torrents listed in
  `preverified.toml` (open question 7).
- Acceptance rule (§5); manifest torrents stop rejecting v2; `torrent_verify.go` verifies v2
  piece layers.
- **Tests:** a torrent whose `pieces root` differs from the entry is rejected; two entries with
  the same root and different locators count as one vote; a wrong locator leads to a retry.
- **Must be in release 1:** shipping with the v1 key would make this a migration later.

### G3 — Drop v1

Follows the upstream v1 drop. Producers seed the hybrid and the v2-only swarm for an overlap
window (both derivable from the entry); v2 infohashes are computed from entries. Signed entries do
not change, because identity is already the root.

## After the feasibility study

### E1 — Encoding proof

If N6 passes: producers generate the proof, carriers and sparse consumers verify it, and voters
stop vouching for `parity_root`.
**Exit:** a sparse consumer accepts parity with no trust in the quorum.

---

# Appendix A — Cocoon BitTorrent survey (2026-12-05)

Survey of `/erigon/cocoon` on branch `dark-pools-spec`; references are into that repo. Kept as
input for the cocoon alignment track. Only `internal/content` is code; the rest are designs.

| Component (key files) | Distributes | Identity | Construction | Partial reads / encryption |
|---|---|---|---|---|
| content store (`pocs/services/internal/content/{torrent,bencode,cid,store,component}.go`) | UCAN envelopes, a few KB to tens of KB (`torrent.go:8-10`) | v1 infohash: disk key and on-chain inscription value (`store.go:6-8, 66-70`); also CIDv1 0x1e (btv1-ih) + sha1; content CID = CIDv1 raw + sha2-256, bridged in `cidnames.jsonl` | own bencode; v1, single file, fixed 16 KiB pieces, name `envelope.bin` | whole object; `GetByInfohash` does not re-check bytes (`store.go:229`) |
| torrent-ccip (`pocs/torrent-ccip/{README.md,docs/design.md,docs/encryption.md}`, `docs/site/platform/components/data-storage.md`) | arbitrary data, up to 2 GB `.seg` (`design.md:132`), `registry.toml`, encrypted envelopes | `bytes20` v1 infohash; contract maps `keccak(name)` → infohash (`design.md:403,431`); inscriptions `data:application/x-torrent,…` (`:1334`); ACL by `keccak(infohash)` (`encryption.md:311`) | Erigon downloader; v1 per ENR (`design.md:1072`); piece length unspecified | encrypt-then-torrent: AES-GCM ciphertext in a DAG-CBOR UCAN container (`encryption.md:106-140`) |
| webf / web-hosting (`pocs/webf/docs/*`, `docs/site/platform/components/web-hosting.md`) | site zips (1 GB cache default), `webf-manifest.toml`, encrypted TLS certs | name → infohash + version in `WebRegistry` (`design.md:89-124`); ENR carries the manifest infohash (`deployment.md:162`) | via torrent-ccip | whole zip; certs encrypted |
| sparse-snapshots / partial-state (`docs/site/integration/pocs/sparse-snapshots.md`, `pocs/partial-state/docs/*`) | Erigon `.kv`/`.seg` | snapshot torrents via `chain.toml` | anacrolix reader; "256KB pieces" | range reads by piece; BAL-driven prefetch (`geth-mapping.md:104`) |
| proof-pipeline (`pocs/proof-pipeline/docs/design.md`) | proof segments | snapshot naming + `chain.toml` | existing snapshot torrents (`:182, :294`); gossip for live proofs | — |
| identity (`pocs/identity/docs/*`, `docs/site/platform/components/identity.md`) | encrypted claim evidence | `uri = torrent:<infohash>` (`design.md:155-161`); `data = keccak(salt‖plaintext)` | via torrent-ccip | encrypted |
| tokens (`pocs/tokens/docs/{design,distribution}.md`) | fund documents, NAV documents, DVP messages | infohash + `docId`; `dataHash = keccak256(document)` (`design.md:550`) | via torrent-ccip | encrypted |
| auth (`pocs/auth/docs/design.md`, `docs/site/platform/components/authorization.md`) | UCANs and delegation chains | "CID" resolved via BitTorrent (`authorization.md:134`) | via torrent-ccip | — |
| claimapp (`pocs/services/internal/claimapp/evidence.go:9`) | evidence references | opaque hash string, folded with keccak | — | — |
| kms-plan (`pocs/services/docs/kms-plan.md:134,421`) | planned CRDT ciphertext checkpoints | infohash/CID via `internal/content` | as content store | encrypted |

Further findings:

- **Mutable names.** `bulkRegister` overwrites without checking `active` and remove + register
  re-points a name (torrent-ccip `design.md:593-611`); `registry.toml` and `webf-manifest.toml`
  are rebuilt under a fixed name with a new infohash (`design.md:1095`, webf `deployment.md:212`).
- **Recipient changes re-publish.** Adding a recipient yields a new infohash
  (`encryption.md:901-908, 1204-1205`; identity `workflows.md:643`), which contradicts identity
  `design.md:93` ("no on-chain tx").
- **Circular reference.** A delegation inside an envelope would have to name the infohash of the
  envelope that contains it; the pseudocode uses `name` instead (`encryption.md:468`).
- **Security claims rest on SHA-1 per piece** (torrent-ccip `design.md:869-871`), and the
  inscription validator skips the data-to-infohash check (`design.md:1431-1435`).
- **Empty payload.** `torrent.go:74-78` emits a piece for an empty payload; BEP 52 gives empty
  files no `pieces root`.
- **Inconsistent in cocoon's own docs:** sparse-snapshots states 256 KB pieces (`:14, :51`) but a
  2 MiB read-ahead described as "1 piece ahead" (`:61`); auth's "token CID" is
  `keccak256(token)` (`auth design.md:587`), not a CID.
- **ENR keys** `ccip-registry` and `webf` carry v1 infohashes.
- No multi-file torrents or BEP 47 pad files anywhere; webf zips pack many objects inside one
  single-file torrent, and inscriptions attach several infohashes per transaction
  (`design.md:1346-1348`).

