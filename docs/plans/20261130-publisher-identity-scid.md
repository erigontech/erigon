# Publisher identity — SCID revision

**Revises** `20260504-publisher-did-ucan.md`, which was written before the SCID
work. The 2026-05-04 design pins a **key**; this one pins a **document**. Every
other difference follows from that.

Reference for the model: `github.com/erigontech/cocoon` origin/master —
`pocs/services/docs/identity-spec.md` (settled 2026-09-19) and
`pocs/apps/packages/wallet-core/src/didwebvh.ts`. We take the document format
and the append-only log; we do not take the chain registry, and §4 says why
that one omission changes two of cocoon's decisions.

Do the identity work first. It decides how trust is handled. The UCAN 1.0
envelope migration (`ucan10-and-did-format-followup`) is mechanical once the
identity it carries is settled.

---

## 1. Why the 2026-05-04 design does not hold

That design embeds the SHA-256 fingerprint of a `#bootstrap-publisher` public
key as a build-time constant, with `--snapshot.trust-roots` to extend it. The
code built it exactly that way: a `TrustRoot` is a 33-byte compressed
secp256k1 pubkey wearing one of three spellings (`enr:`, `did:key:z…`, raw
hex), and `did:web:` is refused outright (`snapshotauth/trustroots.go`).

Four things it cannot do:

| | Why not |
|---|---|
| **Rotate** | The fingerprint *is* the identity. A new key is a new trust root, so rotation is a release-cadence event for every consumer on every chain. |
| **Revoke** | Same reason. A compromised key stays trusted until operators act out of band. |
| **Survive a transfer** | An identity that is a key cannot change hands without becoming a different identity, losing everything ever signed under it. |
| **Be verified by Otto** | `did:web` was the rotation answer, and it resolves over HTTPS at verification time. Otto has no network. |

The 2026-05-04 doc saw the last one and chose the embedded constant precisely
to avoid a runtime HTTPS dependency — correctly. It then had no rotation story
left, and said so: "key rotation is a release-cadence concern". That is the gap
SCID closes.

## 2. The identifier

```
seed → authority key A → genesis document names A → SCID = sha256(genesis)
```

The SCID commits to the document that names the root authority. That is the
whole self-certifying property: a reader holding the SCID and the document can
check the binding with a hash, offline, with nothing else.

Two surfaces, one object:

- **`did:scid:vh:1:<scid>`** — location-free. For a node, which has no host and
  must not acquire a dependency on one.
- **`did:webvh:<scid>:<host>`** — for a publisher or an org, where the host is
  part of how people find it and stock resolvers can reach it.

The SCID is the same in both. The host is a **resolution hint, not identity** —
which is what makes §5's transfer possible at all.

## 3. The log

An append-only sequence of entries. Entry *n* is authorised by entry *n−1*;
`entryHash` swaps in the previous `versionId` (the SCID for entry 0), and that
is what chains them. **Genesis bootstraps; it does not outrank.**

An entry names an **authority set**, and the set is **any-of-n**: any named key
may act alone, including dropping the others. Three operations fall out of one
primitive, distinguished only by what the new set contains:

- **add** — new set ⊇ old. A second key, a device, an org joins.
- **rotate** — new set omits a member.
- **revoke** — new set omits a *compromised* member.

A threshold never belongs here. Several *holders* is not several
*requirements*; if acting should need two things, that is a property of how one
named key is controlled, and the log sees one entry either way.

## 4. There is no registry, and two of cocoon's decisions turn on that

Cocoon gates every log write on-chain through `IdentityAnchor`. We have no
chain and want none: the operator already pins `--snapshot.trust-roots`, so
those anchors decide who may publish and a registry would add a second,
weaker answer to a question already settled. A snapshot catalogue is a
transport artefact, not a wallet.

Two consequences, both of which invert a cocoon decision:

### 4.1 Pre-rotation is ON

cocoon's §5 turns `nextKeyHashes` off, and is right to, *because the registry
gates every write*: a stolen update key cannot get an entry in at all. Its
stated purpose is "to protect a reader verifying offline, without the chain".

**Our reader is that reader.** Nothing gates our writes. With pre-rotation off,
a stolen update key can append an entry naming any set it likes, and an offline
verifier has no way to refuse it. Pre-rotation is not redundant here; it is the
only thing doing the work.

Correct the cost while importing it. cocoon §5 says pre-rotation "forces
genesis to guess, at create time and irreversibly, who might one day need to
sign". `didwebvh.ts:585-607` says otherwise: every entry re-commits one step
ahead, and entry *n* may name **any** new authority set as long as its own
signer hashes into entry *n−1*'s `nextKeyHashes`. So nothing is decided
irreversibly at genesis.

The real cost is different and sharper: **lose the pre-committed successor and
the log freezes forever.** For a node that is survivable — mint a new identity,
have the org re-delegate (§5). For an org root that every consumer has pinned,
it is not. So the org root commits to a **set** of successor hashes, held
separately, and `nextKeyHashes` is a list for exactly this reason.

### 4.2 The trust root is the anchor

With no registry, `--snapshot.trust-roots` is the only thing that says which
identities matter. It stops naming keys and starts naming SCIDs. A reader
resolves SCID → genesis → log → authority set at the time it cares about, and
does all of it from bytes it already holds.

`--snapshot.trust-roots=any` keeps its current meaning: credentials unchecked,
each peer its own authority, logged as sybil-open.

## 5. Ownership — minted by the node, transferable to an org

This is the part the 2026-05-04 design has no concept for, and the reason to do
the identity work before the envelope.

### 5.1 The node mints its own

At first start a node derives an authority key, writes a genesis document
naming it, and keeps the log. Surface: `did:scid:vh:1:<scid>`. It self-signs an
Authority UCAN, which lets it publish its own files and — by the existing rule
— **never lets it vote**. Self-signed is a bootstrap convenience; counting it
would make the credential circular.

Nothing about this needs an org, a host, or a network.

### 5.2 The org adopts it

Adoption is **an entry in the node's own log**, signed by the node's current
update key, adding the org's authority key to the set. Optionally a second
entry drops the node's own key, after which the org alone may extend it.

What does not change: **the SCID**. The identity, its history, and everything
ever signed under it survive intact. That is exactly what `did:key` could not
do and is the single strongest reason to adopt this model.

What does change:

- who may extend the log — an authority-set operation, nothing more;
- optionally the resolution surface, `did:scid:vh:1:<scid>` →
  `did:webvh:<scid>:<org-host>`, with the old surface recorded in
  `alsoKnownAs`.

### 5.3 Keep two questions apart

The model only stays clean if these never merge again:

| Question | Answered by |
|---|---|
| Which keys **are** this identity, right now? | the DID log |
| What may this identity **do**? | the Authority UCAN, chained to a trust root |

Today both are the same 33 bytes, which is why rotation is impossible: changing
the key changes the identity, which invalidates the delegation. Separate them
and the org can rotate a node's key without reissuing its UCAN, and revoke its
UCAN without touching its identity.

### 5.4 The transfer is what makes the quorum floor honest

`Q_floor = 3` means three distinct **authorities**, not three nodes — otherwise
one operator running a pair satisfies it alone and the floor buys nothing. The
vote currently counts under `res.Chain[0].Audience`, a bare key, so three nodes
run by one operator look like three authorities and the floor is decorative.

Resolving identities through logs gives dedup something real to work with:

> **Two identities whose current authority sets intersect count once.**

Before adoption, three nodes have three disjoint sets and still over-count.
After adoption the org's key is in all three, and they collapse to one — offline,
from the logs, with no registry and nobody asked to self-declare. The transfer
is not an administrative nicety; it is the mechanism that makes the floor mean
what it says.

This does leave an operator free to *not* adopt, keeping three apparently
independent nodes. That is a sybil the floor cannot see, and no scheme short of
an external registry can. It is bounded by the trust root: the root only
delegates to identities it chose to delegate to.

## 6. What a trust root becomes

```go
type TrustRoot struct {
    Kind   TrustRootKind
    Pubkey []byte      // current authority — derived, not configured
    DID    string      // the SCID surface; now load-bearing, not diagnostic
}
```

`Pubkey` stops being the configured input and becomes the **resolved output**:
what the log says the authority set is, right now. `TrustRootsFingerprint` must
therefore cover the SCID rather than the key, or every rotation looks like a
trust-root change to everything downstream that watches that fingerprint.

Spellings accepted by `--snapshot.trust-roots`:

| Spelling | Status |
|---|---|
| `did:scid:vh:1:<scid>` | new, preferred for a node |
| `did:webvh:<scid>:<host>` | new, preferred for a publisher or org |
| raw hex / `did:key:z…` / `enr:` | transitional — a key with no log, no rotation. Keep for the soak and in-house swarms; it is the `any`-adjacent tier. |
| `did:web:` | stays unsupported, now **deliberately**: it resolves over HTTPS at verification time, which §1 rejects and Otto cannot have. Record the reason so nobody implements it as a gap. |

`snapcfg.EmbeddedTrustRoots` keeps its shape and its blank rows — it embeds a
per-chain SCID instead of a per-chain fingerprint, and the pinned value then
never needs to change again for a rotation.

## 7. Otto — the externalized trust root

Otto reads published snapshot files and never joins a swarm, so every
verification input must arrive with the files or on the command line. Three
requirements, and the SCID model is what satisfies them:

1. **The trust root is external.** A flag or a file, not a build-time constant.
   Otto is not erigon and should not grow a copy of `EmbeddedTrustRoots`;
   whoever hands Otto a catalogue also hands it the SCID to check it against.
2. **The catalogue carries a bundle.** Leaf Authority UCAN, every ancestor,
   and for each identity in the chain the genesis plus the log entries needed
   to resolve its keys. One artefact, one fetch, no network. This is already
   decided for delegation chains (`delegation-chain-stops-at-one-hop`:
   bundle, not handle list) — the log makes the bundle larger, not different.
3. **Resolution time is split by UCAN kind.** Authority UCAN ("may this peer
   serve *now*") resolves at **HEAD**, so a rotated-out key stops immediately.
   Content UCAN ("does this attestation over a past generation hold") resolves
   **at issuance**, so a rotation does not retroactively void old tokens. For
   Otto, HEAD means the head of the log *it was given* — which is why the
   bundle must carry the log itself and not a pointer to one.

Keep catalogue verification behind one interface so Otto and erigon share it
rather than growing two verifiers that drift.

## 8. Delta against 2026-05-04

| 2026-05-04 | Revised |
|---|---|
| `did:web:erigon.tech`, HTTPS-resolvable | `did:webvh:<scid>:<host>` and `did:scid:vh:1:<scid>`; never resolved at verification time |
| Embedded SHA-256 fingerprint of a key | Embedded SCID; the key is resolved from the log |
| Rotation = new fingerprint = next release | Rotation = one log entry; consumers need no change |
| Revocation = DID-doc update, "consumers refresh on the next release cycle" | Revocation = one log entry, effective at the next HEAD resolution |
| Three verification methods in one doc (`#bootstrap-publisher`, `#root`, `#release`) | One authority set per entry; hot/cold separation is which key the org keeps offline, not a document slot |
| Tier 1 closed / Tier 2 did:web / Tier 3 cloud-KMS | Tiers survive as **operator** guidance. Tier 1 pins an SCID instead of a fingerprint; Tier 2 adds the `did:webvh` host; Tier 3 is unchanged (KMS custody of a key named in the authority set). |
| Tier 0 webpeers — distribution without identity | Unchanged, and now cleanly stated: distribution needs no log, because serving bytes asserts nothing. |

Tier 0 is worth keeping exactly as written. It is the clearest statement in the
old doc that distribution and trust are orthogonal, and nothing here disturbs
it.

## 9. Decisions needed before building

1. **One curve or two.** Cocoon pairs Ed25519 update keys with secp256k1
   authority addresses because the chain needs addresses. We are secp256k1
   everywhere already — ENR, devp2p, UCAN signatures. Recommend secp256k1
   throughout; a second curve buys nothing without a chain and costs a
   verifier.
2. **Where a node's log lives, and what a datadir wipe does to it.** If the log
   sits under the datadir, every rebuild mints a new SCID and the org must
   re-delegate. The fork-parent launcher already auto-provisions its trust-root
   key per datadir with exactly this property. For a node that is churn; for a
   publisher it is an operational trap. Recommend: outside the chain data,
   alongside the node key.
3. **Does adoption drop the node's key, or keep it?** Dropping it means the org
   can lock a node out of its own identity; keeping it means a compromised node
   can evict the org. Any-of-n makes this a real choice, not a detail.
4. **Does the dedup rule in §5.4 apply to the quorum floor only, or also to
   `N_authorised`?** They are the same count today.

## 10. Build order

1. Mint and verify: genesis document, SCID, log entry format, `verify` over a
   log with pre-rotation on. Offline, no network, no chain.
2. `--snapshot.trust-roots` accepts an SCID; resolution yields the current
   authority set. Transitional raw-key spelling keeps working throughout.
3. Node self-mint at first start; self-signed Authority UCAN publishes and does
   not vote (unchanged rule, new identity).
4. Adoption: an entry adding an org authority, and the dedup rule in §5.4
   plumbed through to where the vote is counted — the same shape the `Coverage`
   gap had.
5. Bundle the chain and the logs into the catalogue; one verification interface
   shared with Otto.
6. Only then the UCAN 1.0 envelope migration.
