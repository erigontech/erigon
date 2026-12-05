# Torrent-level authorization

## Why

A snapshot's info-hash is not a secret. It is in every manifest, every ENR
entry, every tracker announce and every peer handshake. On a public chain that
is correct: the data is public and more seeders is strictly better. On a
private rollup or a fork, the snapshots *are* the chain's state, so anyone who
learns an info-hash can read it.

Security now comes from two layers rather than one. Document distribution is
authorized by UCANs — who may advertise a manifest, who may be believed about
canonicity. The transport was not authorized at all.

## What BitTorrent offers

Three mechanisms look like access control and are not:

- **`private=1` (BEP 27)** is containment. It asks well-behaved clients to take
  peers only from the tracker and to disable DHT and PEX. The spec itself notes
  an intruder who knows a peer's address can still connect to it directly.
- **MSE/PE** is obfuscation. Its shared secret is the info-hash, so BEP 8 states
  it gives no security against an eavesdropper who knows it, and an encryption
  downgrade to plaintext is published. It was built against traffic shaping.
- **Tracker passkeys** authorize discovery, not the connection.

One mechanism is real: **SSL torrents**, as libtorrent defines them. The `info`
dict carries the publisher's X.509 root certificate, every peer connection is
TLS, and a peer must present a client certificate signed by that root.
Certificates are issued out of band. The shape of the answer is therefore
settled and proven — mutual authentication on the peer connection, before
BitTorrent speaks. What remains is the choice of credential.

## Decision

A UCAN-authorized QUIC transport beneath BitTorrent, off by default
(`--snapshot.swarm-auth`).

Rejected alternatives:

- **Network isolation alone** (VPN, private subnet). No protocol work, but
  authorization lives outside erigon with nothing to revoke per member, and it
  does not cover members that are identified but not co-located.
- **A pre-shared swarm secret** substituted for the info-hash in MSE. One
  secret for everyone: no identity, no delegation, no per-member revocation.
  The library also swallows a secret-key mismatch and continues in plaintext
  unless header obfuscation is mandatory.
- **SSL torrents.** Interoperable, but the Go library has no TLS in its peer
  path at all, the certificate lives in the `info` dict so every info-hash,
  manifest pin and CID would move, and X.509 becomes a second credential
  system to issue and revoke beside UCANs.

QUIC rather than TCP because QUIC mandates TLS 1.3, so an authorized swarm is
confidential as well as closed, and because one UDP socket serves both
directions — turning authorization on does not widen the process's port
footprint.

## Design

### Why beneath BitTorrent, not in a BEP 10 extension

The extended handshake happens after the BitTorrent handshake, and
`uploadAllowed()` consults only a client-wide `NoUpload`, a per-torrent flag
and `seeding()`. There is no per-peer hook that would keep an unverified peer
choked, so during the round trip that fetches its proof a peer can go
interested, be unchoked and be served. Below BitTorrent there is no such
window: the client's own TCP and uTP sockets are taken away at construction,
so an unauthorized peer has nothing to connect to.

That ordering is also fail-closed. The socket attaches after the client exists,
because the node's identity is settled later; until it attaches the client
holds no socket at all, so a node configured for an authorized swarm that fails
to attach one serves nothing rather than falling back to open TCP.

### Identity is bound to the session, not to a certificate

The TLS certificates are self-signed by a key thrown away at startup. They are
key carriers and prove nothing, and nothing verifies them.

The identity claim rides on the connection's first stream, signed over the TLS
exporter (RFC 9266 channel binding). This follows libp2p's TLS handshake in
spirit but binds more tightly: libp2p signs the certificate's public key, so
the proof is reusable across every session that certificate serves, while a
signature over the exporter is valid for exactly one connection. It also needs
no nonce exchange, since the exporter is already unique and secret to the two
endpoints, and no X.509 extension, so there is no OID to claim.

### Three things must hold, and none implies another

1. The signature over the exporter says the sender holds the key it presents.
2. The sender's own log says its identity binds that key (`VerifyPeerClaim`),
   which is what stops a bundle being a bearer token anyone who saw it could
   present.
3. The chain says a configured trust root granted that identity `/swarm/join`
   (`AcceptBundle`).

The hello carries the proof bundle inline. Fetching it out of band is circular:
it would take an authorized transport to fetch the proof that authorizes the
transport. No new wire field and no new operator step were needed —
`BundleSource` already puts the node's own log first in the bundle it
publishes, so the bundle behind `--snapshot.delegation` is what the handshake
needs, with a `/swarm/join` grant added to it.

`/swarm/join` is deliberately not under `/snapshot`: admission to the transport
and being believed about canonicity are separate questions, and a private fork
grants the first far more widely.

### The listener judges before it says anything about itself

The dialer speaks first; the listener reads, judges, and only then sends its
own hello. A refused peer is refused the same way whichever side it dialed
from, and it learns neither this node's identity nor the chain behind it.

Getting this wrong produced a real flake: with the listener's hello sent before
the verdict, a refused dialer completed its own handshake and raced the peer's
connection close.

## What it costs

- An authorized swarm is **QUIC-only and erigon-only**. Peer addresses from
  trackers and the DHT carry no transport tag, so every member needs the flag.
  For a private rollup that is the point.
- **The DHT is refused alongside it**, rather than quietly disabled. A DHT
  announce publishes which info-hashes this node holds, which is the disclosure
  authorization exists to prevent.
- **No public tracker announce.** Every metainfo erigon renders carried the
  three default public trackers, so a closed swarm would have told their
  operators every info-hash it holds — the same disclosure as the DHT, by
  another route. A closed swarm stamps no tracker list; trackers a peer
  advertises are still added per torrent at runtime, so it keeps its own
  discovery. The announce list is outside the info dict, so this renames
  nothing.
- No interoperability with other BitTorrent clients.

## Not in scope

- A post-quantum *session* key. The identity key is already suite-pluggable, so
  ML-DSA and hybrid identities work here on day one; the TLS session key is
  whatever TLS 1.3 negotiates, and making that hybrid is a separate change
  governed by quic-go's key-exchange support.
- Selecting a signature suite from node configuration. The suites exist and a
  keyring can name one, but nothing in the config reaches it yet.
- `anacrolix/torrent` before v1.63.0 sets `InsecureSkipVerify` unconditionally
  for HTTPS trackers, so an HTTPS tracker can be impersonated. Our tracker
  discovery emits `udp://` and is not on that path, but a `chain.toml` naming
  an HTTPS tracker is. Fixing it means moving the pin.
