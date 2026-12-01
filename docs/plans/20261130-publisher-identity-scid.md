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

### 2.1 The document names the node, not just its authorities

A DID document carries verification methods under distinct relationships, and
we need **two** of them kept apart:

| Relationship | Key | Claim |
|---|---|---|
| authority / `updateKeys` | the identity's authority set | may **extend the log** |
| network binding | the devp2p keys serving this identity (§2.2) | **this ENR is me** |

They are different claims and must not be the same slot. A key that can extend
the log can rewrite the identity; a key that merely says "this peer is that
identity" should never imply that power. The split also survives §5.2: when an
org adopts a node and the node's own key leaves the **authority** set, its ENR
binding is untouched, because the binding was never an authority claim. Derive
the binding from set membership instead and adoption silently breaks every
node's network identity.

**What this buys is a persistent node id.** Today a node's identity *is* its
devp2p key, so rotating that key makes it a stranger — a new peer, reconnecting
and re-earning whatever it had. With the binding in the document the ENR key is
a **changeable attribute of a persistent identity**: rotate it with one log
entry and the SCID, the history, and every delegation issued to it carry over.
The quorum inherits the same property — a node that rotates its p2p key does
not arrive as a new authority.

So **rolling the ENR becomes routine**: a host move, a re-provision, a
suspected key compromise, all one entry, with peer standing and every
delegation issued to the identity carried over. And it runs the other way too
— a **stolen node key can be disowned**. Today it cannot: the key *is* the
node, so whoever holds it is the node, permanently. Once the document names
the binding, the identity can name a different key and the thief is left
holding an ENR that resolves to nothing.

### 2.2 The binding is a set — a node joins without losing the audit trail

The network binding names a **set** of node keys, not one. Several hosts can
then serve one publisher identity, each holding its **own** devp2p key. A new
node joining is an entry adding its key to that set: *"I am in the ENR set for
this SCID."*

This is the multi-region case the 2026-05-04 design reached for and got wrong.
Its Tier 3 ran several publisher instances "using the same KMS-backed key" —
one private key copied across hosts, so a single compromise is every host and
no host can be revoked alone. A binding set gets the same availability with
per-host keys and per-host revocation.

**The audit trail is the point, and it comes from the log being append-only.**
Every membership change carries a signer and a position, so "which node keys
were this identity at time T" is always answerable. That is what makes the
HEAD/issuance split (§7) pay a second time:

- *May this peer advertise now?* → **HEAD**. A removed node stops immediately.
- *Was it part of the identity when it published that manifest?* → **at
  issuance**. Removing a node does not retroactively void what it published
  while it was in, and adding one does not retroactively legitimise what it
  published before.

Two consequences worth stating:

- **A fleet is one voter.** Every host under one SCID counts once, which is
  the honest answer and removes any gain from running more of them.
- **Scaling the fleet stops being a trust event.** Adding a publisher host
  today means a new key, a new delegation, and consumers learning about it.
  Added to the binding set, nothing downstream changes — the SCID is already
  trusted.

⚠️ **Removal is from-now; repudiation needs a date.** If a node key turns out
to have been stolen before anyone noticed, dropping it at HEAD leaves its
past advertisements valid under at-issuance resolution. Saying "this binding
was invalid from T" is a different statement and the log needs a way to carry
it (§11).

### 2.3 Updating the document needs a private key, and that decides where it lives

Appending an entry is key-gated: it takes a current authority key to sign, and
with pre-rotation on (§4.1) the pre-committed successor has to be in hand too.
A node **cannot admit itself** — some holder of an authority key signs it in.

That makes update frequency an architectural question, not an ops detail:

| | Authority key | Cost |
|---|---|---|
| **Ceremony** — cold key, offline or HSM | safe | every fleet change is a scheduled act |
| **Online operations key** | fast | that key can also evict everyone and rewrite the identity |

Any-of-n gives no middle ground: every member of the authority set is
full-power, so there is no "may only touch the network binding" authority to
delegate (§4.3 — a set member is a holder, never a narrowed one).

**So prefer the third option, which the model already has.** Give each node its
own SCID and have the org's identity *delegate* to it by UCAN (§5). Issuing a
UCAN is also key-gated, but a UCAN is a leaf credential — it cannot rewrite an
identity — so the signing key can be online without putting the identity at
risk. Reserve the binding set for hosts that genuinely are **one** publisher
and need to be indistinguishable; use delegation whenever they are several.

### 2.4 Quantities are hex strings, as in the chains' own genesis files

Documents are JSON so they stay human-readable, and quantities follow the
convention the chains already use for exactly this: a `0x`-prefixed hex string,
as `nonce`, `timestamp`, `gasLimit`, `difficulty` and `balance` are written in
every genesis file. Plain JSON numbers appear only for small fork-activation
blocks in chain config, and nothing here is that.

The reason is sharper than consistency. A document is hashed, so it has to
re-serialise to the bytes it arrived as, and **a bare JSON number cannot**:
`1e3` and `1000` are the same value and different documents, and anything above
2^53 does not survive a parse at all. Hex strings remove the hazard rather than
handle it — there is no number for a parser to reinterpret.

It is refused in **both** directions: a canonicaliser that accepts an integer
could produce a document the parser would then have to reject, and a format
whose two ends disagree is worse than one that is merely strict.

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
chain and need none today — §4.3 is what keeps that reversible. The operator already pins `--snapshot.trust-roots`, so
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

### 4.3 Having no registry is a choice, not a closed door

The any-of-n authority set is the extension point. Wanting another layer of
authority later — a chain anchor, a key held at a web origin, a KMS or HSM key,
a second org — is **one log entry adding a member**. No format change, no
migration, nothing for a reader to re-learn. That is the payoff for keeping the
registry out now: we are not choosing between a chain and no chain, we are
deferring a membership decision that stays open.

**But adding an authority adds a HOLDER, not a REQUIREMENT, and the two pull in
opposite directions.** Any-of-n means every named key may act alone — including
evicting the others. So:

| You want | Where it goes |
|---|---|
| another way in (chain key, web key, KMS key, the org) | the authority set — one entry, additive |
| another condition on getting in (chain *and* key must agree) | inside **one** named key: a 2-of-2 signer, an HSM policy, a threshold account |

Putting a second requirement in the set does the reverse of what it looks like:
it widens the identity instead of narrowing it. The registry sees one address
either way, and so does a reader.

One real bound on extension: **a new authority kind is only usable once readers
can verify it.** A key type an older consumer cannot check turns every entry
signed by it into an entry that consumer must reject, which is a flag day. This
is the practical argument for settling the curve question once (§11) rather than
per-authority.

### 4.4 Persistent ids are what make a registry possible later

> **Designed in `20261130-authority-registry.md`** (2026-11-30). It lands as a
> **distributed, quorum-agreed log** rather than a chain contract — same four
> benefits, no chain dependency, so Otto still works. A chain mirror stays
> available later as an extra publication surface. The rest of this section is
> the reasoning that got there.

A registry of **keys** was never viable: keys churn, so every rotation would
need a write, and the registry would be stale between them. A registry of
**SCIDs** is a different proposition — the identifier never changes, so
registration is a one-time act and key rotation never touches it. That is the
sense in which the persistence is the enabling property, not a side effect.

Registering the authorised SCIDs in a contract would buy four things the log
and the trust root cannot:

- **A public membership surface.** `--snapshot.trust-roots` is operator-pinned
  config today, so who may publish is each operator's private knowledge,
  learned out of band. A registry makes it readable and auditable by anyone.
- **A countable denominator.** `N_authorised` is currently derived from what a
  node happens to have heard on the wire. On-chain it is a read.
- **Revocation with a publication guarantee.** A log entry revokes a key, but
  only reaches a reader who fetches that log. A registry is one place that
  definitively reflects it.
- **A cost to sybil.** Registration can be gated or staked, which is the only
  real answer to the gap §5.5 leaves open — an operator who simply declines to
  adopt and presents N disjoint identities.

Three limits on it, each of which is load-bearing:

1. **The chain is the medium, not the authority.** Chain-accepted is not valid;
   readers still verify the document and the chain themselves. The registry
   says who is *listed*, the log says which *keys*, the UCAN says what they
   *may do*. Three questions, three answers, and merging any two of them is
   how this stops working.
2. **It stays optional.** A reader with no chain access must verify exactly as
   it does without one, with a smaller denominator. The moment the registry is
   required, §7 collapses and Otto cannot work at all.
3. **It is not this change.** It is named here so the shape stays compatible
   with it — and so nobody builds the identity layer in a way that forecloses
   it. Cocoon's `IdentityAnchor` and `SubjectRegistry` are the prior art when
   it comes up.

It is, however, what §9 needs: a reader outside the network can only check a
quorum if the denominator is published somewhere it can read. The registry doc
takes that requirement and drops the chain from it.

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

### 5.4 Quorum membership is a set of SCIDs

The voter is the **identity**, not the key that signed for it. The Authority
UCAN's audience becomes a DID; verification resolves the SCID at HEAD and
checks that the signature came from a key in the authority set it names.

Today the vote counts under `res.Chain[0].Audience` — 33 raw bytes. Three
things follow from moving it to the SCID:

- **Membership persists across rotation.** A node that rolls a key currently
  retires a voter and introduces a stranger. At the floor that makes routine
  maintenance a quorum event. Keyed by SCID, the membership does not move when
  a key does.
- **A rotation cannot manufacture a second vote.** One vote per issuer per
  `(name, hash)` is already known to be needed; keyed by SCID rather than by
  key, an operator cannot rotate mid-vote and be counted twice.
- **The floor and `N_authorised` count the same population** — distinct SCIDs,
  deduped by §5.5. They are the same set seen from two ends, which is what
  resolves them being two numbers today.

⚠️ **This stabilises the voter, not the vote.** A quorum is voters × subject,
and the subject half still churns: a file's canonical identity is its torrent
infohash, so repackaging re-earns quorum over content nobody disputes. SCIDs do
nothing for that, and nothing here should be read as having fixed it.

⚠️ **A re-minted identity is a new voter with no standing.** Wipe the datadir,
mint a fresh SCID, and the node has no vote until the root delegates to it
again — which makes §11's question of where the log lives a quorum question,
not only an operational one.

### 5.5 Adoption is what makes the count honest

`Q_floor = 3` means three distinct **authorities**, not three nodes — otherwise
one operator running a pair satisfies it alone and the floor buys nothing.
Counting distinct SCIDs alone does not get there: one operator can mint three.

Resolving identities through logs gives dedup something real to work with:

> **Two identities whose current authority sets intersect count once.**

Before adoption, three nodes have three disjoint sets and still over-count.
After adoption the org's key is in all three, and they collapse to one — offline,
from the logs, with no registry and nobody asked to self-declare. The transfer
is not an administrative nicety; it is the mechanism that makes the floor mean
what it says.

This does leave an operator free to *not* adopt, keeping three apparently
independent nodes. That is a sybil the logs cannot see, and §4.4 is the only
thing that closes it.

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
rather than growing two verifiers that drift. §9 is the same bundle over a
different transport, so it shares that interface too.

## 8. Where the SCID travels

An SCID is self-certifying **given the genesis document**, and only a locator
without it. So each surface has to be clear about which of the two it carries,
and three surfaces are needed because they answer different questions at
different costs.

| Surface | Carries | Answers |
|---|---|---|
| ENR | the SCID, 32 bytes | which identity is behind this peer? |
| Torrent | genesis + log entries | is that identity real, and what are its keys now? |
| RPC | both, read-only | what does this node believe about itself and its peers? |

### 8.1 ENR — the locator, and the other half of the binding

**Its own ENR entry, not a trailing field on `chain-toml`.** Measured against
a live publisher: a record is 255 bytes of the 300 available, `chain-toml`
takes 79 of them with all three info-hashes set, leaving 45. The 32-byte
digest costs 38 as its own entry and fits; the base58 spelling costs about 50
and does not. A separate entry also keeps the immutable name out of a
structure that is rewritten whenever a manifest regenerates.

**The binding is two-sided and both sides are needed.** The ENR carries the
SCID; the document carries the ENR key (§2.1). An ENR is self-asserted, so its
claim alone proves nothing — that is the same discipline that keeps ENRs out of
the authority question. The document is what makes it checkable:

```
ENR says        "my identity is <scid>"      — signed by the node key
document says   "my node key is <that key>"  — committed to by the SCID
```

Resolve the SCID, read the network binding out of the document, check it
against the key that signed the ENR. Offline, no registry, and **independent of
whether that key is in the authority set** — which is what lets an adopted node
keep its network identity after the org takes over the log.

What the ENR field buys is cheapness: the SCID is present before any fetch, so
a consumer that has already resolved this identity skips the bundle entirely,
and one that has not knows what it is about to fetch.

An ENR whose SCID does not resolve, or whose key the document does not name, is
**not a rejected peer** — it is an unbound one. It can still serve bytes, which
is Tier 0 and asserts nothing. Only advertising and voting need the binding.

⚠️ The log never goes in the ENR. The ENR has a 300-byte budget, `ChainToml` is
already eight fields, and the log grows. The headroom measurement that §11
asked for is above; §13 spends the room it frees.

### 8.2 Torrent — the documents

Genesis and log entries travel as part of the bundle beside the Authority UCAN,
through the plumbing that already exists for it: a field in the V2 manifest
naming an infohash, fetched and bound in `manifest_exchange/provider.go`.

**Its own torrent, referenced by hash — not inlined in the manifest.** The
cadences differ by orders of magnitude: a manifest regenerates on retire
(minutes), a log changes on rotation (months). Inlining would copy the slow
artefact into every fast generation, which is the same argument that made
`Delegation.ParentHash` by-hash rather than inline. Content addressing then
does the rest: a new log entry is a new infohash, so consumers refetch exactly
when the identity actually changed and never otherwise.

This is also the surface Otto reads (§7) — one artefact, one fetch, never
partially available.

### 8.3 RPC — what the node believes

`admin_nodeInfo` gains this node's SCID, its current log head, and the surface
it publishes under; `admin_peers` gains the SCID heard from each peer and
whether it resolved. Identity is node metadata, so `admin_`, not `debug_`.

Three things need it, and all three are awkward today:

- **Adoption needs it.** To mint the entry in §5.2 the org must know the
  node's SCID and its current log head. Without an endpoint that is a
  file-scraping exercise on the node's host.
- **Operators need to see what a node decided.** Which identity it runs as,
  which trust roots resolved, how many distinct authorities it counted. A node
  that cannot reach a quorum currently says nothing; this is where it should
  be visible.
- **The harness needs it.** Test and soak scripts scrape ENRs out of log files
  today.

Two limits. It is **read-only and carries no key material** — never the seed,
never a private key. And it is **observational, not a verification input**: a
consumer must not accept an identity because a peer's RPC served it, or the
torrent path stops being the only way trust arrives.

## 9. Where this ends — a resolver that validates a chain.toml

The reader this whole design is for is the one who holds a `chain.toml` and
nothing else: Otto, an indexer, a block explorer, a mirror, a researcher.
They need two answers and today can get neither without joining the swarm.

| Question | Blocked by |
|---|---|
| Who attested this catalogue, and were they authorised? | the Authority UCAN is fetched by infohash over BitTorrent |
| Was it agreed? | the denominator is each node's private tally of what it heard |

The end state is a **service that resolves a chain.toml to the SCIDs behind
it** — the identities that attested it, their genesis documents, the log
entries that resolve their keys at that catalogue's issuance time, and the
delegation chain up to a trust root. In other words it serves the same bundle
Otto consumes (§7, §8.2) over an ordinary request/response channel, for people
who will never run a torrent client. That closes the provenance loop: files →
manifest → attestation → identity → trust root, reachable by someone outside
the network entirely.

### 9.1 It must be a resolver, never an attester

Everything it returns is self-certifying — an SCID is the hash of its genesis,
log entries chain to their predecessors, UCANs are signed, and the bundle is
content-addressed. So the caller verifies all of it locally and the service's
say-so is never an input.

> **A resolver can censor. It must not be able to lie.**

That is the whole trust property, and it is what keeps the service from
becoming the centralised authority §4.4 refuses to let the chain be. If a
caller ever has to believe an answer it cannot check, the design has regressed
to the thing §1 rejected.

### 9.2 Validating the consensus needs the registry first

Authenticity the service can supply from documents alone. **Agreement it
cannot**, because checking a quorum means knowing the denominator — the
authorised set at that time — and a service that simply asserts that number is
an oracle, not a resolver.

So the dependency runs one way and sequences the work:

```
registry (20261130-authority-registry.md)  →  service (§9)  →  external validation
```

With the registry, the service returns the authorised SCID set and the votes,
and the caller recomputes `Q = max(QFloor, ceil(F × N))` itself. Without it,
the service has to be trusted for N, which breaks §9.1. **The registry is not
garnish for this; it is the prerequisite.**

### 9.3 Limits, which are the same three as before

- **Freshness.** At-issuance questions are exact. HEAD questions ("may they
  publish *now*") inherit the service's view, so a caller depending on one is
  as current as the service is.
- **Availability.** For a caller who depends on it, this reintroduces exactly
  the HTTPS dependency §1 rejected. Acceptable only because it stays optional:
  the torrent path remains primary and Otto must still work from a file alone.
- **It is not this change,** and not the next one. It is written down so the
  bundle format and the verification interface stay usable by it, and so that
  nobody solves the external-reader problem by inventing a second, trusted
  path.

## 10. Delta against 2026-05-04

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

## 11. Decisions needed before building

1. **One curve or two.** Cocoon pairs Ed25519 update keys with secp256k1
   authority addresses because the chain needs addresses. We are secp256k1
   everywhere already — ENR, devp2p, UCAN signatures. Recommend secp256k1
   throughout; a second curve buys nothing without a chain and costs a
   verifier.
2. ~~Where a node's log lives, and what a datadir wipe does to it.~~
   **Resolved**: the log lives in the datadir, with a **backup location the
   node actively maintains** and that startup can source, so the datadir can
   be removed safely. The catalogue torrent (§8.2) is how logs are published;
   the backup is what makes a node's own datadir disposable.

   What this does **not** settle: restoring the log restores the SCID and the
   identity's standing as a voter, but *extending* it needs a key the latest
   entry committed to. So either the backup covers key material, or the key
   chain is derivable from one secret the way cocoon derives its identity priv
   from a BIP-39 seed. That is item 3's neighbour and still open.
3. **Does adoption drop the node's key, or keep it?** Dropping it means the org
   can lock a node out of its own identity; keeping it means a compromised node
   can evict the org. Any-of-n makes this a real choice, not a detail.
4. ~~Does the dedup rule apply to the floor only, or also to `N_authorised`?~~
   **Resolved**: both. Membership is a set of SCIDs (§5.4), deduped by §5.5 —
   the two numbers are one population seen from two ends.
5. **How a binding is repudiated from a past date** (§2.2), as distinct from
   removed at HEAD — needed when a node key turns out to have been stolen
   before it was noticed.
6. **How an ENR key rotation is recorded** — an entry updating the network
   binding, and what a consumer does with in-flight connections to the old
   key while it catches up to the new entry.
7. ~~ENR headroom.~~ **Resolved by measurement**: a live publisher's record is
   255 bytes of 300, leaving 45. The SCID costs 38 as its own entry, so it
   fits — but only just, and `MinStep` will take about 3 more when a prune
   floor is set. §13 drops the V1 info-hash, which returns 21.

## 12. Build order

1. ~~Mint and verify: genesis document, SCID, log entry format, `verify` over a
   log with pre-rotation on. Offline, no network, no chain.~~ **Done.**
2. `--snapshot.trust-roots` accepts an SCID; resolution yields the current
   authority set. Transitional raw-key spelling keeps working throughout.
   **Half done**: parsing, the datadir pin and matching-by-identity are live,
   and a bare key becomes a frozen identity that carries its own log.
   Resolution is not: nothing can fetch a log, so a `did:scid` root is refused
   at startup rather than starting a node that turns every peer away.
3. Node self-mint at first start; self-signed Authority UCAN publishes and does
   not vote (unchanged rule, new identity). **In progress**: the node identity
   document exists (§2.1's two slots — authority keys and the ENR binding set
   — kept apart), and a log entry now carries the binding forward so rotating
   an authority does not un-name the peers serving the identity. Persisting
   and reloading the log is next, then the backup of item 2 above.
4. Adoption: an entry adding an org authority, and the dedup rule in §5.4
   plumbed through to where the vote is counted — the same shape the `Coverage`
   gap had.
5. Bundle the chain and the logs into the catalogue as their own torrent,
   referenced by hash from the V2 manifest (§8.2); one verification interface
   shared with Otto.
6. `admin_nodeInfo` / `admin_peers` report the SCID, log head and resolution
   outcome (§8.3). Read-only. This is what adoption and the harness need, and
   it is cheap enough to land early if it unblocks either.
7. The ENR locator field (§8.1), subject to the headroom check.
8. Only then the UCAN 1.0 envelope migration.

## 13. The consumer flow, redesigned for the model

The flow in `manifest_exchange/provider.go` was built before an identity had
any existence of its own. Every artefact therefore carries its own
attestation, because "who vouched for this" had no independent answer: the
Content UCAN exists largely to prove a peer is the peer, and the ENR indexes
three separate artefacts because nothing else could point at them. Once the
identity is a first-class thing, several of those indirections stop paying for
themselves.

### 13.1 Three layers, each answering one question

| Layer | Artefact | Answers |
|---|---|---|
| Identity | SCID + log | who is this, and which keys and peers are it at time T? |
| Authority | UCAN, issuer and audience both DIDs | what may this identity do? |
| Content | manifest, file hashes | what is offered, and do the bytes match? |

The old flow has no identity layer, so the authority layer carries keys and
the content layer carries proof-of-peer. Both are jobs the identity layer does
better.

### 13.2 What collapses

**Delegations address identities, not keys.** With the audience a DID, a key
rotation reissues nothing, a fleet under one SCID is one grantee, and revoking
a host does not touch the delegation. Today the audience is 33 bytes of key,
which is why rotation is a trust event.

**The handshake replaces the Content UCAN on the live path.** Once the log
says this peer's key is in the identity's binding set, and the ENR was signed
by that key, the channel is authenticated as that identity — so a manifest it
serves is from that identity by construction. The Content UCAN stays for
content fetched where no live identity vouches: a webseed, a stranger in the
swarm, an archive read years later. That is the job it is actually good at.

**The record carries one immutable name and one mutable pointer.** The SCID
never changes, so it is written once; everything that churns hangs off the
manifest, which is already mutable and not size-constrained.

### 13.3 The wire

ENR:

| Entry | Bytes | Why there |
|---|---|---|
| `scid` | 38 | immutable; enables rejection before any fetch |
| manifest infohash | ~21 | the one entry point to everything else |
| coverage integers | few | skip a peer lacking the wanted range, without fetching |

The V1 `chain.toml` infohash goes. It is a fallback for V1-only consumers,
which do not exist in this model, and it currently doubles as the
"does this peer advertise anything" gate — a job the SCID does better, since
it also says *who* is advertising.

Manifest gains `identity_log_hash` beside the existing `authority_ucan_hash`.
Both are sidecar torrents fetched by the mechanism that already exists.

The Content UCAN hash cannot move into the manifest, and does not need to go
anywhere: the Content UCAN is minted **over** the manifest bytes, so its hash
inside them would be circular. It leaves the wire instead. On the live path
§13.2 already retires it — an authenticated identity vouches for what it
serves. Off the live path the fetcher holds the bytes, and the sidecar is
name-derivable from the generation beside it
(`chain.v2.<enr-fp>.<genID>.ucan`), which is how it was always meant to be
found.

### 13.4 The sequence

| # | Step | Source | Proves |
|---|---|---|---|
| 1 | read peer key, SCID, manifest hash, coverage | ENR | nothing yet; all self-asserted |
| 2 | reject an untrusted or unwanted identity | local | costs no transfer at all |
| 3 | fetch the manifest | ENR manifest hash | nothing yet |
| 4 | fetch and verify the log | `identity_log_hash` | the identity is real and these are its keys |
| 5 | binding names the ENR key; SCID matches the claim | local | this peer **is** that identity |
| 6 | Authority UCAN traced to a trusted root DID | `authority_ucan_hash` | that identity **may** publish |
| 7 | accept the manifest | — | it came from an authenticated, authorised identity |

Step 2 is the structural win. Today a consumer fetches before it can tell who
it is talking to, so a stranger costs a transfer; here an untrusted identity
costs a comparison. That is the first point in this system where the cost
asymmetry favours the honest side.

Step 4 is what the `LogResolver` has been missing a source for, and therefore
what lets a trust root be an SCID at all.

### 13.5 What this costs that the old flow did not

- **Verifying an Authority UCAN now needs the issuer's log**, resolved at the
  moment of issuance rather than at HEAD. For a trust root that log should be
  pinned or operator-supplied, not fetched from whoever turns up.
- **A cached log can be too old.** At-issuance resolution needs the entries
  covering that moment; a consumer holding a stale copy must refetch rather
  than conclude the signer held no authority.
- **It is a schema break, not an edit.** RLP is positional and the V1 infohash
  sits in the middle of `ChainToml`, so this is a new entry version with the
  old one decodable through a transition.

### 13.6 Built, and what is deliberately not

Built and additive, so a peer that claims no identity is unaffected:
the log published as a sidecar and named by `identity_log_hash`; the
consumer fetch; `VerifyPeerClaim`, which holds a claiming peer to the
identity's binding set at a given moment; `DirLogResolver`, so a
`did:scid` trust root resolves from logs an operator supplied.

Not built, and not to be done piecemeal: DID-addressed delegations,
dropping the V1 info-hash and the Content UCAN hash from the record,
and rejecting an untrusted identity before any fetch. Each is a wire
change, and each is worth little alone — pre-fetch rejection needs the
record change, and the record change needs consumers that read the
SCID. Landing them as optional fields beside the old ones would
reproduce exactly the "this will do for now" shape this section exists
to replace. They go together, against a soak boundary.

### 13.7 What stays exactly as it is

Content addressing, the sidecar fetch, the torrent transport, and the file
hashes in the manifest. None of this changes — what changes is who is asking
and how cheaply they can decide not to.

## 14. Resolving a root whose key never comes online

A trust root must be able to stay cold — a key in a KMS or an air-gapped
wallet, never on a node, never a peer, never asked anything. The log is what
makes that possible: `scid = base58(sha256(genesis doc))` and every entry is
authorised by the previous entry's `nextKeyHashes`, so the log certifies
itself against the identifier and can be carried by anyone.

### 14.1 Why the anchor is not enough on its own

Self-certification defeats **substitution**: a different identity's log does
not hash to the anchor. It does not defeat **truncation**. A prefix of a valid
log is a valid log — every entry still checks against its predecessor — so a
peer that serves the root's log with the last rotation withheld leaves a
consumer believing a retired key is still the authority. A delegation signed
by that stolen key then verifies.

That defeats the one thing rotation exists for, and because the root is
deliberately offline, the usual remedy — ask the authority for its HEAD — is
unavailable by construction.

### 14.2 Two questions, opposite properties

| Question | Answer shape | Sybil |
|---|---|---|
| which identity is the root | majority opinion, nothing self-certifies | **prone** — the swarm cannot settle it |
| how far has its log advanced | take the **maximum**, and it self-certifies | **immune** — one honest peer is enough |

The second is the useful asymmetry. A liar can claim a longer log but cannot
produce the entries; withholding is repaired by any other peer. So freshness
is a question a swarm answers well, and identity is one it cannot answer at
all.

### 14.3 Three channels, each doing only its own job

- **Anchor** — which root, plus a cold-start floor for how far its log had
  advanced. Distributed as a constant: baked in for well-known chains (same
  trust class as the genesis hash, and immutable by construction since
  rotation moves keys and not the identity), or a signed DNS record for
  chains the binary does not know about. Signed content at a DNS location,
  not DNS as an authority.
- **Swarm** — how current, ratcheted to the furthest any peer can prove.
- **Datadir** — that ratchet persisted, so a node cannot be walked backwards
  once it has seen further.

None is sufficient alone: under eclipse the swarm offers nothing, which is
when the floor earns its place; and a floor alone goes stale the first time
the root rotates.

### 14.4 The exchange

A request/response between live chain nodes, because by this point there is a
devp2p connection and the answer is wanted *before* deciding to fetch
anything — which is what makes pre-fetch rejection (§13.4 step 2) real rather
than aspirational.

```
GetIdentityLog(scid, afterVersionId)  ->  IdentityLog(entries[])
```

The response carries the **verifiable delta, not a claim**. Entries are small,
so one round trip yields something that certifies itself; there is no second
"now go fetch it" step for a liar to interfere with. An unknown SCID answers
empty rather than erroring — not holding a log is not a fault.

Bounded in entry count and bytes, and rate limited: an unauthenticated
request that returns data is an amplification surface. `afterVersionId` makes
repeat asks cheap and idempotent.

### 14.5 Where it attaches

`LogResolver` already anticipates this — "where the log comes from — disk, a
peer, a web host — is the caller's concern" — so a swarm resolver is a third
implementation beside `DirLogResolver`, not a new concept.

`ResolveTrustRoots` already binds a resolved log back to the SCID that was
asked for, so no peer can answer with another identity. What a peer can still
do is answer **short**, so the fan-out and the choice of the longest verified
chain belong inside the swarm resolver, where one honest answer can win.

### 14.6 What the ratchet must refuse

Length alone is the wrong test, because an authority that signs two different
successors has forked its own log, and both forks are internally valid. The
mark is therefore a position *and* an identifier, and a candidate log must
**contain the mark it is replacing**:

- shorter than the mark — truncation
- same length, different entry at the mark — equivocation
- longer, but the mark's position holds a different entry — a fork

Each is refused loudly. Only a log that extends what was already accepted
advances the mark.
