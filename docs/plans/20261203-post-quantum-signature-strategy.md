# Post-quantum signatures for the snapshot identity layer

## Scope

Four signature surfaces touch snapshot distribution. Only two are ours.

| Surface | Algorithm | Ours? |
|---|---|---|
| SCID log entry (`scid/log.go`) | secp256k1 ECDSA / SHA-256 | **yes** |
| UCAN envelope (`ucan/varsig.go`) | secp256k1 ECDSA / SHA-256 | **yes** |
| devp2p ENR record (`p2p/enr/enr.go`) | secp256k1, scheme "v4" | no — spec, interop |
| Ethereum txs/blocks, Caplin BLS attestations | protocol | no |

The v2 delegation (`snapshotauth/delegation.go`, `chain.go`) also signs, but it
is the fork-authority cascade with no production caller. It is key-addressed
(`New(issuerPub *ecdsa.PublicKey, ...)`), so it is the one path a PQ migration
would be expensive on. It should be deleted rather than ported.

## What makes this cheap: the identity model is already content-addressed

The migration touches the bytes of signatures and public keys, and nothing else,
because every *name* in the model is a hash:

- A DID is `did:scid:vh:1:<scid>` — the digest of the genesis entry. Changing
  the key algorithm does not change any DID, any trust-root pin, or any config.
- The `scid` ENR entry is the bare 32-byte digest, deliberately not the key and
  not the base58 spelling. **The ENR budget is untouched** by any key size.
- `nextKeyHashes` is `sha256(hex(pubkey))`. The pre-rotation commitment costs
  32 bytes whatever the key is.
- The varsig header sits *inside* the signed body, so the suite cannot be
  swapped without invalidating the signature. The header is already the
  negotiation point; it needs no new field.
- SHA-256 everywhere else is PQ-adequate (Grover halves the exponent: 128-bit).

## The cost, measured

ML-DSA-44 is in the Go 1.27 stdlib as `crypto/mldsa` and builds in this module
today. Measured on this host:

| | secp256k1 | ML-DSA-44 |
|---|---|---|
| public key | 33 B | 1312 B |
| signature | 64 B | 2420 B |
| sign | 151 µs | 1047 µs |
| verify | 244 µs | 342 µs |

Projected onto the real documents (today's sizes measured, PQ sizes derived;
keys and signatures are hex in the log, so they cost twice their binary size
there):

| Document | Today | ML-DSA-44 |
|---|---|---|
| log entry | ~800 B | ~8.1 kB |
| delegation envelope, one hop | 335 B | ~2.7 kB |
| bundle, 1 hop + 2-entry log | 1952 B | ~19 kB |

Verification stays affordable. **Size is the whole problem.**

ML-DSA-44 is the right parameter set: NIST level 2, the stdlib's own
recommended default, and the only PQ signature whose size is survivable here —
SLH-DSA at comparable strength is 7856 B per signature.

One pleasant consequence: `mldsa.NewPrivateKey` takes a 32-byte seed, which is
exactly what `AuthorityKeyAt`'s HKDF already produces, with no rejection
sampling. The keychain gets simpler, and pre-rotation stays reproducible from
the seed alone.

## Where it actually matters: the log, not the grants

A forged grant is worth something only while the grant is live, and grants
expire — revocation *is* expiry. So the usual harvest-now-forge-later pressure
is weak for delegations.

The log is the opposite. Its entire value is that identity history cannot be
rewritten, its SCID is pinned in operator config, and it has no expiry. If
secp256k1 falls, an attacker forks the log at entry 1 under the *same* SCID —
the genesis digest is unchanged — forges the genesis authority's signature on an
alternative entry, and presents a different authority set for an identity
everyone has already pinned. Pre-rotation does not help: the commitment chain is
re-derivable from a broken genesis key.

**If we do one thing, do the log.**

## Status

Landed on `mh/invalidate-by-atomic-set`:

- the signature suite as a parameter, with both verify paths dispatching on it
  and an envelope checked only against keys of the suite its header declares;
- ML-DSA-44, and the hybrid `secp256k1+ml-dsa-44` that requires both halves;
- suite selection on the keyring, defaulting to secp256k1;
- `node/components/cidstore`: a content-addressed store, `(cid, info-hash)`
  refs, publish and fetch through an injected torrent client;
- the ENR `tr` entry and tracker discovery;
- the downloader counting its own torrents rather than everything on the
  client, which is what makes the client safe to share.

Also landed, for discovery:

- `node/components/tracker`: the peer registry, the BEP 15 connection tracker,
  the UDP transport, and a service that owns the socket and reports the port it
  bound;
- `--torrent.tracker.port` to serve one (0 serves none), advertised in the
  `tr` ENR entry, with peers announcing to every tracker they discover;
- `--torrent.dht` to join the DHT, off by default.

Not done: choosing a suite anywhere in node configuration; a predicate on who
may announce to our tracker (the hook exists, nothing sets it); DHT bootstrap
policy beyond the library default.

## Ordering

**0. Make UCAN content self-certifying — this also answers SHA-1.**
Every content binding in the manifest is a torrent v1 infohash: hex 20 bytes,
SHA-1. That includes `IdentityLogHash` and `AuthorityUCANHash`, the two bindings
this whole model rests on. Chosen-prefix collisions against SHA-1 are practical
today, so an ML-DSA signature over a SHA-1-named object buys nothing: the
signature is honest and the content is still substitutable.

The cheap fix is not to migrate every infohash to BitTorrent v2. It is to split
the two jobs the infohash is currently doing (below), so that a UCAN is named
and checked by its CID and the infohash is only a locator. Then SHA-1 is a
routing nuisance, not an authenticity break. Snapshot *data* files are a
separate question — their integrity is the piece hashes, and those do still
want v2.

**1. Make the suite a parameter.** Today it is constants: `signatureLen = 64`,
a fixed `varsigHeader`, `Signer` returning opaque bytes, `AuthorityKeyAt`
returning `*ecdsa.PrivateKey`. Derive the signature length and the verifier from
the varsig header, and let the keychain yield a `Signer` of a named suite. With
one suite registered this has no wire effect — and it is what makes every step
after it small.

**2. Build the UCAN store and the CID addressing** — see the next section. It is
the largest piece of work here, it is a prerequisite for step 3, and it is worth
doing on its own merits.

**3. Add ML-DSA-44 as a second suite, hybrid.** Sign secp256k1 ∥ ML-DSA-44 and
require both where both are present. The classical signature is 64 B against
2420 B — free at this scale — and it means a flaw in either implementation is
not a single point of failure. Land it on the log first, then the UCAN envelope.

**4. Flip the default** once the fleet verifies both, and drop the classical half
on the following wire break.

## Storage and addressing: a CID is not an infohash

The inline proof bundle was the right call at 335 B a hop, where a fetch bought
nothing. At ~2.7 kB a hop and ~8 kB a log entry it is the wrong one: the same
delegation goes to every peer and the same log into every bundle, so we pay per
*presentation* instead of per *document*.

Addressing them by CID means UCANs need a storage medium and a way to be
reached over the torrent. A CID is a hash of the content; an infohash is SHA-1
over the bencoded info dict — piece length, piece hashes, name, length. Two
hashes of two different things, in neither direction computable from the other.
The binding is packaging, not content.

So the mapping is not computed and not looked up either: it is *carried* by
whoever refers to the document.

### Split the two jobs

- **The CID is the name and the integrity check** — a SHA-256 multihash over
  the UCAN bytes.
- **The infohash is a locator.** It answers *where*, never *what*.

After any fetch, by any route, the consumer checks `cid == multihash(bytes)`.
A locator that is wrong, stale or dead then costs a retry and can never produce
a wrong answer. That is what keeps it **a hint rather than consensus state** —
no distributed CID→infohash registry, no DHT extension, no quorum over it — and
it is what defuses SHA-1 for this layer.

### Publishing is registering the torrent; the lib announces it

Publish: write the UCAN, make a single-file torrent of it, register it with the
torrent client. The lib announces to the tracker. That is the whole publish
side.

Consume: `AddTorrentInfoHash(infohash)`, wait on `GotInfo()` — the lib pulls the
metainfo from the swarm over BEP 9 `ut_metadata` — read the bytes, check
`cid == multihash(bytes)`, store under the CID. No `.torrent` file has to be
served by name, and nothing has to derive one hash from the other.

`DownloadChainTomlByInfoHash` already does precisely this, down to adding the
peer directly from its ENR so neither DHT nor tracker is on the critical path.
A UCAN is the same shape of object, so it reuses that path rather than needing
one.

### What a reference carries

A reference to a UCAN therefore carries **both**:

- the **CID** — the name and the integrity check,
- the **infohash** — the locator the client needs to join the swarm.

`AuthorityUCANHash` and `IdentityLogHash` are already exactly this locator, so
they were right; what they lack is the CID beside them. Generalise the pair,
rather than removing the fields as an earlier draft of this document claimed.

A pair is ~56 bytes (36 B CID + 20 B infohash) against ~2.7 kB of inlined
delegation, so the saving stands at roughly fifty to one, and the integrity
check no longer rests on the infohash — which is what makes its SHA-1 a routing
nuisance rather than an authenticity break.

### Inline stays, as the floor

A bundle carries the bytes for a reference whose swarm the consumer cannot
reach. This is what keeps a cross-issuer chain working: an issuer several hops
away may be long gone from the swarm, and requiring otherwise would reintroduce
exactly the half-available chain the inline bundle was chosen to avoid.

So the answer is **CID with inline fallback**. The earlier inline decision was
not wrong; it was the right floor, taken when the ceiling did not yet matter.

### The store

A content-addressed directory in the datadir, keyed by CID. Without it,
CID-addressing is strictly worse than inline — the fetch is pure added cost.
With it, a delegation is fetched once ever instead of once per peer, and the
same log stops arriving inside every bundle.

### One torrent per document, not packs

A UCAN is its own torrent. Packing many into one with an index looks like a
saving and is not:

- **A CID must name one torrent.** Inside a pack a reference becomes
  CID → (pack infohash, offset), so the locator stops being a plain infohash
  the client can simply be handed.
- **It defeats the point of going out-of-line.** A per-document torrent makes
  the document retrievable on its own. If UCANs only lived in packs, fetching
  one means fetching a larger thing the consumer may not want, so it falls back
  to inline more often.
- **Packs churn.** Adding one document makes a new pack under a new infohash,
  so locators change for documents that did not change, the same document ends
  up in several packs, and we would be inventing a set-replacement problem for
  no reason.
- **Seeding granularity should be document granularity.** A node seeds exactly
  the UCANs it holds, with no piece-level reasoning on an index's behalf.

The cost of many small torrents is an announce each plus local client
bookkeeping — not bandwidth; the info dict for a one-piece file is tiny. If the
held count grows large enough for that to matter, measure it then rather than
designing around it now.

The SCID log is already one document — `MarshalLog` renders the whole entry
sequence, and `VerifyLog` walks it from genesis — so it is one torrent for the
same reason, not an exception.

## Discovery: a tracker is a node capability, and it comes before DHT

### Where we are

`torrentConfig.NoDHT = true` — DHT is off, with a standing `TODO: We want DHT`
beside it. Announces go to three **public** trackers (`opentrackr.org`,
`tracker.torrent.eu.org`, `open.stealth.si`). So discovery for our swarm today
rests on infrastructure we do not run, and a private fork's infohashes are
announced to it.

Dev and testing need neither, because `addTorrentPeerFromENR` adds the peer
directly and skips discovery altogether. That is also why this has not hurt yet.

### Trackers first, and not as a DHT substitute

A tracker announce is one or two UDP round trips — tens of milliseconds. A DHT
`get_peers` is an iterative crawl, and it is at its *worst* exactly where we
need it: a UCAN is a rare infohash held by its issuer and whoever cached it, so
there are few announcers and the crawl goes deep. Seconds, sometimes much
worse.

That matters because UCAN resolution sits on the trust gate's decision path. A
peer presents a reference and we must resolve it before deciding whether to
trust them, so a DHT crawl there is seconds of latency per peer.

The two mechanisms are therefore not alternatives; they suit different object
classes:

| | swarm size | latency tolerance | mechanism |
|---|---|---|---|
| snapshot data files | many seeders | long downloads anyway | DHT is fine and useful |
| operational entities (UCANs, logs, manifests) | one or two holders | on the gate path | tracker |

The resolution order for an operational entity falls out of this: the ENR direct
peer when the referrer is the holder (zero discovery, the common case), our own
tracker when it is not (cross-issuer chains, which is where a gate would
otherwise stall), DHT as a slow fallback, inline as the floor. **The tracker is
what keeps the inline floor a floor instead of the common case.**

### What it takes

The library we already pin ships all of it:

- `tracker/server.AnnounceHandler` — announce and scrape logic, including
  augmenting our peer set from upstream trackers.
- `tracker/udp/server.Server` plus `RunSimple(ctx, s, pc, family)` — a complete
  UDP transport over a `net.PacketConn`.
- `tracker/http/server` — the HTTP transport, if we want one.

Our side is two small interfaces and some wiring:

- `AnnounceTracker` — `TrackAnnounce`, `Scrape`, `GetPeers` over a peer store
  with announce expiry.
- `ConnectionTracker` — the UDP connection-id check that stops spoofed source
  addresses.
- A UDP listener, our tracker URL in the published `AnnounceList`, and the
  tracker endpoint advertised in the ENR so peers can find it without
  configuration.

Being a tracker is a node capability in the ordinary sense: it belongs as a
component, and who may announce is a grant, so it gates with a UCAN command
rather than a flag.

### DHT

`anacrolix/dht/v2` is already in the module graph as an indirect dependency, so
enabling it is `NoDHT = false` and promoting the dependency. The work is not the
flag:

- **Bootstrap policy** — the public global bootstrap addresses, or our own
  nodes reached through ENR.
- **Exposure** — a DHT announce publishes which infohashes we hold to anyone
  who asks. For a private fork that is a disclosure decision, not a default.
- **Port and NAT** — DHT shares the torrent UDP port; the port map needs the
  same treatment as the rest.

## Varsig headers: settled, except the hybrid

Varsig keeps its **own** algorithm registry, which is deliberately not the
multicodec table. That distinction is what an earlier reading of this got
wrong, and it changes the answer for each suite:

- **secp256k1 is conformant.** `34 01 | ec 01 | e7 01 | 12 | 71` is varsig v1,
  ECDSA (`0xEC`, varsig's own discriminant), secp256k1 (`0xE7`, multicodec),
  SHA2-256, DAG-CBOR. A previous note here claimed the third field was
  multicodec `x25519-pub` and that the header did not decode. It does; nothing
  was wrong with it.
- **ML-DSA-44 is conformant now.** Its varsig discriminant is `0x1210`, which
  reuses the ML-DSA-44 public-key multicodec code so the wire matches
  deployments made before varsig's multikey restructuring. ML-DSA-44 has no
  sub-code, so it is a single segment: `34 01 | 90 24 | 12 | 71`. We had the
  right value written twice, in the algorithm slot and again where secp256k1
  puts its curve. Corrected.
- **The hybrid has no standard form.** Varsig registers no composite
  construction; the composite-signature work is in X.509 and CMS, where each
  combination gets one registered algorithm identifier. Following that
  precedent, one discriminant stands for the pair.

### The hybrid's discriminant is provisional

`0x300001`, encoded `81 80 c0 01`, from multicodec's private-use range
`0x300000`–`0x3FFFFF`, which the specification will never assign meaning to. A
number chosen outside that range could one day mean something else to someone
else; one inside it cannot. A test asserts the range rather than the number,
because the number is meant to change.

Replacing it with a registered discriminant is a deliberate wire break, and
cheap while nothing is deployed. Upstream request to make: a composite /
PQ-hybrid construction in the varsig algorithm registry, with the concatenated
ordering and per-half lengths that make a composite verifiable without
out-of-band knowledge. See `docs/plans/varsig-composite-request.md`.

## Not in scope

- The ENR record signature. It is devp2p's identity scheme "v4"; changing it
  unilaterally un-peers us from every other client. Our layer does not depend on
  it, because the ENR carries only the 32-byte digest.
- Caplin's BLS attestations and Ethereum transaction signatures. BLS12-381 is
  not PQ-safe either, but that is an Ethereum-wide problem on an Ethereum-wide
  timetable.
- The v2 delegation cascade — delete it, do not port it.
