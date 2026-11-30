# The authority registry — distributed, quorum-agreed

Companion to `20261130-publisher-identity-scid.md`, which settles **who an
identity is**. This settles **which identities count**, and is the piece that
doc defers in its §4.4 and depends on in its §9.2.

Requirement, stated by the user 2026-11-30: the registry should be
**distributable**, so that it can be **quorum-agreed** rather than held by one
party. That turns out to be achievable, and the result needs no chain at all —
which keeps Otto working and keeps the HTTPS dependency out.

---

## 1. What it answers

One question: **which SCIDs are authorised, at a given time?**

That number is the denominator of every quorum we compute. Today it is each
node's private tally of what it has heard on the wire, which means two nodes
can disagree about whether the same catalogue reached quorum and neither is
wrong. A reader outside the network cannot compute it at all.

It is **not** a record of what was published, who holds which files, or which
catalogue is canonical. Those are the manifest's job and the existing
file-level quorum's job. §10 says why keeping them apart matters.

## 2. This is an addition — the data is the floor

> *"we should be able to get to a model that only needs the data — the trusted
> source of that data ideally will be a live node on the chain."* — user,
> 2026-11-30

Snapshot files **are** the chain's history, and most of what they contain
proves itself against consensus: headers chain by hash, bodies hash to the
transactions and withdrawals roots in those headers, receipts to the receipts
root, state domains to the state root through commitment. A node that follows
the chain can check all of it with no attestation, no identity and no registry.

So be clear about what the whole apparatus in this doc and its companion is
for: **quorum is a proxy for verification you cannot afford, not a substitute
for one you can.** It lets a node decide what to fetch *before* it is in a
position to check it. Everything above the data is an optimisation on that
decision:

```
data verified against the chain     the floor — a live node needs nothing else
 + attestation  (this set is current)
   + membership (who may attest)
     + registry/service             so a reader without the chain can do the same
```

Each layer is removable by anyone who can afford the one below it. A live node
following the chain sits on the floor; Otto and an external reader cannot, which
is the entire reason the layers above exist.

### 2.1 What the data cannot prove about itself

Two things, and naming them says exactly what attestation is still for:

- **Currency.** "Is this the latest published set?" No header answers that.
- **Packaging.** Which infohash holds which files, and whether this bundle is
  the one the publisher meant. The canonical binding is a torrent infohash,
  which is packaging rather than content.

Content is intrinsic; currency and packaging are social. Quorum earns its place
on the second pair and should not be asked to stand in for the first.

### 2.2 The consequence for trust roots

**A trust root gates what you fetch, not what you believe.** Once content is
verified against the chain, pinning the wrong root costs bandwidth, not
correctness — the bad data fails verification and is discarded.

⚠️ That is not how the tree behaves today: startup fails outright without
`--snapshot.trust-roots`, which is correct *given* that nothing is verified
intrinsically yet, and becomes wrong the moment it is. A node that will check
everything it downloads against its own chain should be allowed to run with no
trust root and no registry, paying in discarded downloads instead. Revisit that
startup check when intrinsic verification lands, not before.

### 2.3 A live node is the better authority, and can be asked

Membership in a registry is a statement about *who someone is*. Following the
chain is a statement about *what they can do*, and it is directly testable:
ask a peer for something you already know, check the answer, weight the peer
accordingly. That is how block sync has always treated peers, and it needs no
identity at all.

It does not replace the registry — a peer answering correctly now says nothing
about what it will serve next, and an external reader cannot run the test at
all. But where both are available, the testable one should win, and the
registry should never be the only thing standing between a node and bad data.

### 2.4 And a live node can be reached two ways

The node that holds the chain does not have to be *your* node. The same
answers reach a reader who has none:

- **Proxied to a website.** An HTTPS front end over a live node, for Otto, an
  explorer, a researcher — anyone who will never join the swarm. This is what
  the resolver service in the identity doc's §9 actually is, and saying so
  settles why it cannot lie: it is relaying bytes that check against the chain,
  with a node behind it that can be challenged.
- **Addressable over the network.** A participant finds a live node through
  discovery and asks it directly, with no HTTPS in the path at all. Mostly
  already true — a node advertising `chain-toml` in its ENR is advertising
  that it serves this. What is missing is not the addressing; it is that the
  answers are not yet checkable.

Two properties fall out, and both matter more than the transports do.

**A proxy must pass through the evidence, not the conclusion.** Serving
checkable artefacts — the headers, the bundle, the log entries — makes the
proxy a transport, and a reader that verifies locally never has to trust it.
Serving derived answers — *"N is 7"*, *"this reached quorum"* — makes it an
authority, and the entire design regresses to a party you must believe. The
line is sharp and it is the only rule a proxy really has to follow.

**Addressability is what makes censorship survivable.** A withholding proxy
costs nothing if another node can be found and asked, which is why the
website is a convenience with a fallback rather than a dependency. It also
means a proxy needs no identity of its own: it is serving somebody else's
verifiable data, so it never enters the registry and adds no trust surface.

## 3. The registry is the chain's own identity, anchored to its genesis

> *"the registry could in fact be a chain did — which gives out authorities —
> it should be tied to the chain genesis somehow."* — user, 2026-11-30

The registry does not need to be a new kind of object. **The chain gets an
SCID**, and the registry is that identity's log. "Who may attest catalogues
for hoodi" becomes a question hoodi's own identity answers.

```
SCID_chain = sha256( genesis document naming the chain's GENESIS BLOCK HASH
                     and the initial governance set )
```

### 3.1 Why anchoring to the genesis block is the right move

Because it is the one chain identifier that is **intrinsically verifiable and
already in hand**. §2 said the data is the floor; the genesis hash is the part
of that floor every node has validated before it does anything else. So:

- **The anchor moves from configuration to consensus.** The registry doc
  previously rooted entry 0 in the pinned trust roots — operator config, which
  is outside the quorum loop but also outside anything checkable. Rooting it in
  genesis makes it checkable.
- **Chain confusion becomes impossible.** A catalogue attested under another
  chain's identity cannot be mistaken for yours, because the SCID binds to the
  genesis block.
- **Forks get identity for free.** A fork has its own genesis or its own
  declared cut, so it has its own chain DID — which is what the fork-identity
  work has been reaching for with `fork:transition:<chain>` capabilities, and
  what makes "a version flip is an archive fork" expressible.
- **The blank table becomes fillable.** `snapcfg.EmbeddedTrustRoots` ships
  empty on every chain because it holds a *key*, and nobody wants to embed a
  key that will rotate. A chain SCID never rotates — rotation lives in the log
  — so it can be embedded once and left alone.

### 3.2 Two sets, and conflating them breaks it

"Gives out authorities" is a **delegation**, not a membership change. Keep them
apart exactly as the identity doc's §4.3 does:

| | What it is | Changed by |
|---|---|---|
| **Governance set** | who may extend the chain's identity log | a log entry, majority of the current set (§6) |
| **Publishers** | who may attest catalogues | an Authority UCAN the chain DID issues |

Admitting a publisher is issuing a delegation; it does not make that publisher
part of the chain's governance. This is the same mistake the identity doc warns
against one level down, and it is easier to make here because "authority" names
both things in ordinary speech.

Downstream nothing changes shape: `--snapshot.trust-roots` names the chain DID
instead of a bare pubkey, delegations chain to it as they already do, and
`N_authorised` still counts distinct audiences.

### 3.3 The hole: genesis does not name an authority set

A genesis **block** commits to no publisher. Anyone can author a document that
references hoodi's genesis hash and names themselves, so there are many
candidate chain DIDs per chain and the data alone cannot pick one.

Three ways out, and only one survives:

- ~~Derive the SCID deterministically from the genesis block~~ — then the
  document has no variable content, so it cannot name an initial set, and the
  first entry is signed by nobody.
- ~~Converge on whichever chain DID most peers reference~~ — sybil-open, and
  it is the question the registry exists to answer.
- **Pin the chain SCID per chain.** One constant, embedded, and — unlike
  today's pinned key — **verifiable**: a node checks that the pinned SCID's
  genesis document names the genesis block it already validated. A wrong pin
  is detected rather than silently trusted, and it never needs replacing,
  because every later change is a log entry.

So configuration does not disappear. It shrinks to one value per chain that is
stable for the life of the chain, which is a different thing from the rotating
key fingerprint it replaces — and §4 shows it disappears entirely for chains
whose genesis we author.

### 3.4 The principled answer, and why the pin stands in for it

The honest resolution of §3.3 is that **the chain's own validators should
authorise the document** — a DID document carrying a quorum of validator
signatures is the chain speaking for itself, and it needs no pinned constant
at all.

It is also the only variant that stays on the floor §2 describes. A validator
attestation recorded in chain data *is* data: a reader with the chain verifies
it the same way it verifies everything else, and Otto needs no configuration
whatsoever. Every other option — a pinned SCID, pinned trust roots — is
configuration layered above the data, which is exactly what §2 says to minimise.

Not achievable in the short term **for chains we inherit**, and the reasons are
worth separating because one of them may never go away:

**Engineering.** No mechanism exists: validators have no standard way to sign
out-of-protocol statements, so this needs a signing path in every CL client and
agreement to adopt it. Aggregating a quorum across a set of mainnet's size is
tractable — it is what attestation aggregation already does — but only inside
protocol. And validator keys carry consensus duties, so repurposing them is an
opsec and slashing question before it is a feature.

**Conceptual, and harder.** Validators agree on *chain state*. Who may
distribute archives is **governance**, not consensus, and asking the validator
set to attest it conflates two different authorities. Even granted the
mechanism, the right object for them to attest would be a pointer — "this
chain's archive authority is SCID X" — which is a governance act they happen to
be well placed to witness, not something their consensus role entails.

**Reachable now for chains we author** (§4.1): a fork or an L2 has a validator
set we define, so its document can carry a quorum of their signatures today.
Everything above is about chains we inherit.

**So the pin in §3.3 is an interim that approximates it for those chains, and
is built to be replaced.** If a validator-attested document ever exists, the pinned SCID stops
being an input and becomes a check against it, and then it can be dropped. That
is the only property this design needs to preserve: do not make the pin
load-bearing anywhere that a chain-supplied document could not take over.

## 4. Two tiers — chains we author, and chains we inherit

§3.3's hole only exists for chains whose genesis we did not write. That splits
the work cleanly in two, and the split is permanent rather than a migration
stage.

### 4.1 Chains we author — cocoon L2s and every fork we create

For a chain whose genesis we author, **put the archive governance set in the
genesis itself**. The chain DID is then derived from the genesis block rather
than pinned beside it: a node computes `SCID_chain` from the genesis it
validated, and there is nothing to configure, nothing to embed and nothing to
get wrong. §3.3's "many candidate documents" problem cannot arise, because the
chain states which one is its own.

**A fork is one of these.** Minting a fresh SCID is part of the fork process,
not an optional extra: a fork shares history with its parent, so their
catalogues overlap file for file below the cut, and distinct chain identities
are the only thing stopping one being presented as the other. The fork's
genesis document records its lineage — parent SCID, cut block, parent hash —
so a reader can relate the two without conflating them, which is what makes
"a version flip is an archive fork" expressible rather than merely sayable.

**And a fork has the same property a rollup does: its document can be signed
by its own validators.** We define the fork, so we define its validator set.
That moves §3.4 out of theory for this tier — the principled answer is
buildable here, and the fork path is where it can be exercised end to end
before anyone asks an inherited chain to adopt it.

This is the model the rest of this doc describes with no compromises in it, and
every new chain we define should use it.

### 4.2 Existing chains — an embedded proxy, and who holds the key

Mainnet, hoodi, sepolia, gnosis and the rest have a genesis we cannot change.
The compromise: **Erigon embeds a per-chain genesis key that stands in for what
the genesis would have said**, and that key authors the chain's DID document.

Two things to be clear about, because they pull in opposite directions.

**It is not a new trust assumption.** Nodes already trust the executable for
`preverified.toml` — build-time constants the consumer accepts implicitly. The
2026-05-04 design cited that precedent for embedding a fingerprint and it is
the right one. Embedding a proxy key is the same trust, spent once more.

**It is weaker than §4.1 in exactly one way, and the difference should be
stated rather than blurred.** The proxy document should still reference the
chain's genesis block hash, which is worth doing: it makes cross-chain
confusion impossible, so a document for hoodi cannot be presented as mainnet's.
What it cannot establish is **canonicity** — that this is *the* document for
that chain. That rests on the executable, and no amount of referencing genesis
changes it. §3.4's principled answer is what would, if it ever arrives.

### 4.3 Key custody, and the one rule that matters

The private halves live in a team-private repo. Naming custody at all is more
than the 2026-05-04 design did — it specified an air-gapped ceremony and no
home for the result.

There is no repo called `erigon-devops`; the real candidates under the org are
`erigon-infrastructure-configurations`, `erigon-infra` and
`erigon-aws-devops-images`, all private, against `erigon-documents`. Decide
between them on properties, not on which is nearer to hand:

| | Why it decides the question |
|---|---|
| **Reviewed writes** | erigon-documents has none — doc changes go straight to master by convention, because no review happens there. Key material should not live where a write needs nobody's agreement. |
| **Narrowest access** | custody should not default to everyone who can read docs. |
| **Existing secret handling** | a devops repo usually already has an encrypted-at-rest convention and somewhere to say who may decrypt. |

⚠️ **Private is access control, not encryption.** Whichever repo wins, encrypt
the key material in it, so a clone, a laptop backup or a CI token with read
access is not the same as holding the key.

A git repo is not an HSM either, so shape the usage around what it is:

- **Cold use only.** The embedded key signs the chain's genesis document and,
  later, recovery entries. It never signs day-to-day publication. Publishing
  authority reaches nodes as **delegations** to their own SCIDs — leaf
  credentials that cannot rewrite an identity, so their signing keys can be
  online (identity doc §2.3).
- ⚠️ **Pre-rotation successors must not live beside the current key.** Every
  identity here runs with pre-rotation on, and its entire value is that a
  stolen update key is not enough on its own. Commit both halves to the same
  repo and a repo compromise takes both, buying nothing.
- **A leak is recoverable, which is new.** Today's pinned fingerprint cannot
  be rotated without a release to every consumer. A leaked proxy key is a log
  entry — provided the successor was held elsewhere.

### 4.4 One code path

The two tiers must resolve through the same interface: *given a chain, produce
its DID document and the governance set*. Tier one answers from the genesis
block, tier two from an embedded constant. Nothing above that call should know
which it got, so that a chain moving from tier two to tier one — or to a
validator-attested document — changes one resolver and nothing else.

## 5. The circularity, and how it breaks

Quorum needs the authorised set. If the authorised set is itself agreed by
quorum, the definition eats itself.

It breaks the same way the identity log breaks it — **genesis bootstraps; it
does not outrank**:

1. **The registry is a log, not a document.** Append-only, one entry per
   membership change.
2. **Agreement is over a transition, not over a state.** Nobody votes on "the
   set is X". Entry *n* is signed by a quorum of the set named in entry *n−1*.
3. **Entry 0 is the chain DID's genesis document** (§3), pinned per chain and
   checkable against the genesis block the node already validated. The initial
   governance set is what that document names. A pinned trust root remains as
   an override for an operator running their own swarm, but it is no longer
   the foundation.

A reader with the trust roots and the log computes the authorised set at any
time, offline, with no registry service and no chain. That is the whole design.

## 6. Entries

An entry records an **admission or a removal**, not a snapshot of the set. The
set at any point is the fold of entries up to it.

| Field | Why |
|---|---|
| previous entry hash | chains the log; an entry is only valid in one position |
| effective-from | so a removal can be dated, not only applied at HEAD |
| change | `admit <scid>` or `remove <scid>` |
| signatures | from members of the set in force at the previous entry |

Rules that matter:

- **Vote weight comes from the previous entry.** An identity cannot vote itself
  in, and a removed member cannot vote on its own removal.
- **Strict majority of the set in force**, `floor(N/2) + 1`. Not
  `ceil(F × N)` — at even N that threshold lets two disjoint halves both
  promote, which is the split-vote hazard already identified for file quorum.
- **Removal must not need the removed party's consent.** Majority-of-current
  gives that for free, and it is the property that makes revoking a
  compromised operator possible at all.
- **One signature per member per entry**, keyed by SCID, so a key rotation
  mid-vote cannot be counted twice (identity doc §5.4).

### Dated removal

`effective-from` exists because of the gap the identity doc flags in its §2.2:
removing at HEAD leaves everything the removed party did beforehand valid under
at-issuance resolution. When an operator turns out to have been compromised
earlier than anyone noticed, the set needs to say *from when* it stopped
counting, not merely that it stopped. A reader resolving a past catalogue then
applies the set as the log says it stood at that catalogue's issuance.

## 7. Dedup stays a read-time computation

The registry records **admissions**, not the deduped count. Collapsing SCIDs
whose authority sets intersect (identity doc §5.5) depends on the current state
of each identity's own log, which changes without any registry entry — an org
adopting a node changes the real count while the registry is untouched.

So `N` is computed, not stored:

```
N = |{ admitted SCIDs, effective at time T }  deduped by intersecting authority sets |
```

Storing a precomputed N would go stale silently, which is the worst available
failure for a denominator.

## 8. Distribution

Three surfaces, the same three the identity bundle uses (identity doc §8), for
the same reasons:

- **Torrent** — the log as its own content-addressed artefact, referenced by
  hash. It changes on membership events (rare), so it must not be inlined in
  anything that regenerates on retire.
- **ENR** — the hash of the registry head a node is working from. Cheap, and it
  makes disagreement visible: two peers advertising different heads have
  different denominators, which is worth knowing before debugging a quorum that
  will not form.
- **RPC** — `admin_` reports the head a node holds, the resolved set and the
  computed `N`. A node that cannot reach quorum currently says nothing; this is
  where it should be answerable.

Because the log is content-addressed and every entry is signed, a distributor
can withhold entries but cannot forge one — the same "censor but not lie"
property the resolver service relies on (identity doc §9.1). A reader detects
withholding by hearing a longer head from any honest peer.

## 9. Liveness, and the escape hatch

If more than half the set becomes unavailable — keys lost, operators gone — no
further entry can be signed and the registry freezes. This is the same failure
shape as pre-rotation freezing an identity log (identity doc §4.1), and it
needs the same kind of answer, designed rather than discovered.

**The trust roots can always sign an entry.** They anchor entry 0, and letting
them anchor a later one is the recovery path for a set that can no longer move
itself. It is consistent with what a trust root already is: pinned
configuration that the operator chose and can change.

⚠️ This makes the trust roots a standing authority over membership, not only a
bootstrap. That is a real concentration of power and should be visible — a
trust-root-signed entry is distinguishable from a quorum-signed one in the log,
and a reader can apply its own policy to it.

## 10. Two quorums, and they must not merge

| | Membership quorum | Content quorum |
|---|---|---|
| Over | who is authorised | a `(name, hash)` binding |
| Cadence | rare, high-stakes | continuous |
| Threshold | strict majority of current set | `Q = max(QFloor, ceil(F × N))` |
| Denominator | the previous entry | this registry |
| Voters | SCIDs in the set | SCIDs in the set |

The second consumes the first's output. Collapsing them — letting a catalogue
vote change membership, or requiring a membership quorum per file — breaks both:
membership would churn at file cadence, and a file would need a majority rather
than the configured fraction.

## 11. The chain is now optional even here

The identity doc's §4.4 reached for a chain contract because persistent SCIDs
make one possible. A distributed log gets the same four benefits without one:

| Wanted from a chain registry | Delivered by the log |
|---|---|
| public membership surface | the log is public and self-certifying |
| countable denominator | §7 |
| revocation with a publication guarantee | a removal entry propagates like any other |
| a cost to sybil | ⚠️ **not delivered** — see below |

**The exception is the one that matters.** Nothing in a distributed log makes
registration expensive, so it does not answer the operator who declines to
adopt and presents N disjoint identities (identity doc §5.5). What it does
instead is make admission a **decision by the existing members** rather than an
open write — which is a gate rather than a price, and is probably the better
answer for a network this size.

A chain mirror remains available later as an additional publication surface,
subject to the limit already recorded: the chain is the medium, not the
authority.

⚠️ **Distinguish the chain from a contract on it.** §3 anchors the registry to
the chain's *genesis block* — data every node validates, costing no network
and no deployment. That is not the same as putting the registry *in a
contract*, which remains optional and carries all the dependencies §2 is
trying to avoid. Anchoring to the chain is free; running on it is not.

## 12. Open questions

1. **Does an admitted identity vote immediately, or after a delay?** Immediate
   admission lets a majority admit enough members to carry the next change in
   the same session.
2. **What happens to in-flight content votes when membership changes?**
   `N` changing mid-vote changes `Q`. Resolving at the registry head current
   when the content vote opened is the obvious rule; it needs stating.
3. **How does a reader discover it has a stale head?** Hearing a longer head is
   enough to detect withholding only if something makes it compare.
4. **Is `effective-from` trusted from the entry, or bounded by the entry's own
   position in the log?** An unbounded backdated removal can rewrite a lot of
   history at once.
5. **Where does the initial set come from in practice** — every identity the
   trust roots have delegated to, or an explicit entry 0 listing them? The
   second is auditable; the first needs no ceremony.

## 13. Build order

1. The log format, the fold to a set at time T, and verification from a pinned
   trust root. Offline, no network.
2. `N` computed with read-time dedup, replacing the wire-derived tally.
3. Distribution over the torrent surface; ENR head; `admin_` reporting.
4. Dated removal and the trust-root escape entry.

Steps 1 and 2 are what the resolver service (identity doc §9) needs; nothing
before them makes an external reader able to validate agreement.
