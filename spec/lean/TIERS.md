# The archive as a hierarchical lookup system

`retire` and `prune` are named for what one implementation does to its
database. In tier terms they are ordinary: a **hot to colder transition**, and
the freeing of the hot tier once the colder one holds the data. Saying it that
way is what makes the spec implementation-independent — another client has no
`BlockRetire` and no MDBX, but it has tiers.

## The tiers

| Tier | Holds | Mutable | Who fills it |
| --- | --- | --- | --- |
| Hot | recent blocks and state, in a database | yes | execution |
| Cold, local | immutable file sets on this node's disk | no | retire (write-back from hot), or download (fill from remote) |
| Cold, remote | file sets held by peers and web seeds | no | other nodes |

## Erigon's words, in tier terms

| Erigon | Tier operation |
| --- | --- |
| retire | write back a range from hot to cold, local |
| prune | free the hot tier for a range the cold tier now holds |
| download | fill a cold local line from cold remote |
| merge | compaction within the cold tier |
| seed | serve cold local to cold remote |
| unwind | invalidate hot, and invalidate the cold lines the reorg orphaned |

## Transitions go both ways

The table above is one-directional, and the product is not. Data is also
**promoted** from colder to hot, and for state that already happens: a
fill-enabled `StateCache` sits over the aggregator and admits values read from
the cold tier. `UseStateCache` defaults to **true**.

Promotion is not the mirror image of demotion, because it imposes a condition
on the tier beneath it. The cache's fill admission relies on the cold view's
frontiers **never decreasing** — stated in the aggregator as
`visibilityLoweringForbidden`, armed by `ForbidVisibilityLowering`, and
enforced by a panic rather than a degradation:

> `assert: accounts visible end lowered X -> Y while a fill-enabled StateCache
> is wired — fill admission relies on view frontiers never decreasing`

So a cold-tier visibility lowering is not only a read fault. It removes the
basis on which hot entries were admitted, and every value promoted under the
old frontier becomes unjustified. That gives the requirement promotion adds:

> **Invalidation cascades upward.** Anything promoted from a cold line must go
> when that line's generation changes or stops being readable. A colder tier
> cannot shrink quietly beneath a warmer one that trusted it.

It also explains why the archive's inner workflow cares about frontiers at all,
and why a transition that looks like a pure read-path concern is guarded by an
assertion that stops the process.

### What that says about the soak

Every soak launcher sets `USE_STATE_CACHE=false`, so promotion is **off** there
while production defaults to on, and the guard above is therefore not armed.
2026-12-08's visibility collapse to zero would have hit that assertion under the
default configuration and named the domain and the frontier immediately.
Instead it surfaced as a zero-length code read and was diagnosed through an
EIP-7002 consensus error. The quietest configuration is the one under test.

## The third line: a remote tier you read from, not only fetch from

Today the remote tier is a **fill source**. A read is served from hot or from
cold local, and remote exists to make cold local exist. The archive and Otto
are introducing the line that is missing:

```
  db  ->  local snapshot  ->  remote snapshot
```

with the last one **readable in place**. A client can answer a query from the
swarm without holding a local copy, which is what a light RPC and an analytics
extraction do.

That is a different tier from the other two, and four things follow.

**1. Verification granularity bounds what a remote read can promise.** A whole
file is authenticated by its infohash. Nothing authenticates a *range* of one:
the manifest's `proof_root` is the state-trie root recorded inside a file, which
a consumer checks against its own header's `stateRoot` before downloading — a
state anchor, not a commitment over file content. So a sub-file remote read can
be *correct* but cannot be *canonical*, and a spec that offers range reads has
to say which of the two it is offering.

**2. A read has three outcomes, not two.** Hot and cold local admit "present"
and "absent". Adding a remote tier adds "not resident here" — and conflating
that with "absent" is the miss-as-value fault one tier further out. A client
that cannot distinguish them will report a gap in the chain when it has merely
not fetched something.

**3. Transparency stops being desirable at this boundary.** Within a node,
hiding which tier answered is the point. Across the network it is not: a remote
read is orders of magnitude slower and costs someone else's bandwidth, so a
query that silently reaches the swarm can turn a cheap request into a very slow
one. A reader needs either to know the tier or to bound it. This is the one
place where the hierarchy should **not** be transparent.

**4. A remote reader uses the catalogue, not an offer.** It is asking what
exists, not what one node happens to hold — which is why Otto works from the
canonical manifest rather than from any peer's offer. The offer and catalogue
distinction was drawn for publication; the remote read tier is the reason it
matters for consumption too.

## The lookup contract

Calling it a hierarchy of storage describes where bytes sit. The operative
description is narrower: it is a **hierarchical lookup system**. A read descends
the levels until one answers, and almost everything in this document is a
consequence of that.

Each level, asked for a coordinate, can give one of three answers:

| Answer | Meaning |
| --- | --- |
| **value** | this level holds it, authoritatively for its range |
| **absent** | this level definitively does not cover it |
| **unreadable** | this level should cover it and cannot be consulted |

The contract, in one rule:

> **A lookup must never convert `unreadable` into `absent`.**

That single rule is the whole of 2026-12-08's quieter failure. The cold local
level became unreadable — its visible file set collapsed — and the lookup
reported `absent`, which for code size is indistinguishable from an account
with no code. The node then halted on an EIP-7002 consensus error. Had the
level returned `unreadable`, the fault would have named itself.

Three further properties the lookup needs, each of which is a requirement
elsewhere in this document wearing different clothes:

- **One generation per answer.** A level's reply must come from a single
  consistent view of that level, not from a mixture. This is R8, and the panic
  of 2026-12-08 was a reply assembled from a primary of one generation and an
  accessor of another.
- **An order, and a reason for it.** Nearer levels are more recent and mutable;
  further ones are immutable and shared. The first authoritative answer wins
  because a nearer level is never staler, which holds only while promotion
  respects the frontier rule above.
- **Two key shapes.** A block is looked up by **identity**, a hash or a number.
  State is looked up by **position**, a key at a txnum, against a moving
  frontier. The same hierarchy serves both, and the stopping rules differ: an
  identity lookup can stop at the first level that has the record, while an
  as-of lookup must be sure no nearer level holds a later value within range.

## What the tier reading makes obvious

Several requirements stop looking like separate rules and start looking like one
familiar discipline.

- **A transition must be atomic.** R4 and R5 say a set becomes readable in one
  step and is destroyed in one step. In tier terms: no reader may observe a
  half-filled line.
- **A reference pins a version, not a tag.** R7 and R8 say a reader is bound to
  the generation it opened and nothing may rewrite a member it holds. In tier
  terms: a held line cannot be written back over, and the tag alone does not
  identify the contents — which is the same statement as "a name does not
  determine its bytes".
- **One line, one filler.** 2026-12-08's panic was a cold line filled from two
  sources at once: retire wrote it back from hot while the downloader filled it
  from remote, and the accessor of one ended up beside the primary of the other.
  A cache with two fillers and no owner is the whole of that bug.
- **The catalogue is a directory; the offer is a residency list.** What exists
  in the cold tier globally, against what this node currently holds. Keeping
  them apart is why a node's offer cannot decide what is canonical.

## State is not a record; it is a value at a point

The tiers hold two kinds of thing, and the difference is not a detail of
packaging.

A **block** is a record. Block N is block N, identified by its own hash, and a
reorg means a different block N exists. Fetching it is the only way to have it.

**State** is the value of the world at a txnum, produced by executing a chain.
Nothing in a state coordinate identifies which chain produced it: the step range
is the same whichever history ran, so two executions give two different values
under the same name. That is why generations are load-bearing for state in a way
they are not for blocks, and it is the deeper reason the rewind predicate defers
on state — even given a step-to-block binding, the *name* would not change.

Three consequences.

**The two queries are different, and the code already splits them.** "The
current state" is a read at the frontier; "state as of txnum x" is a historical
read. Domain values answer the first, history and its inverted index answer the
second. So for state, a hot-to-cold transition is not only relocation by age:
the frontier advances, and what was current becomes historical.

**State is recomputable; blocks are not.** A missing state file can be
regenerated by re-execution from blocks. A missing block file can only be
fetched. So *available* means different things on the two axes — for state it
can mean "obtainable or reproducible", and reproducing it costs execution rather
than bandwidth. An availability floor that does not distinguish them will either
over-protect state or under-protect blocks.

**Only the commitment binds state to a chain position.** `proof_root` is the
state-trie root recorded inside a file, which a consumer checks against its own
header's `stateRoot` — populated for commitment-domain primaries at every step
boundary. It is the single thing that ties a state coordinate to the chain whose
execution produced it, which is what makes it the anchor for trusting state
files at all, and why its absence at sub-file granularity bounds what a partial
state read can promise.

## A domain need not be readable, only available

A state file is read as a whole, but **the whole domain does not have to be
readable at any moment**. It has to be *available* — obtainable if asked for —
and the cost of a coordinate that is not resident locally is **latency**, not
failure.

The implementation does not work that way, and the gap is expensive.

Today a hole in a domain's local coverage lowers the visible view, sometimes to
zero, because the lookup has nowhere to descend to: there is no remote **read**
level for state, only a fill source. With no next level, a local hole must be
treated as a correctness problem, so the visibility logic is all-or-nothing and
every absent or unreadable file becomes a cap. Five fixes to that logic through
2026-11 and 2026-12, and a sixth on 2026-12-08, were all made inside that
constraint — each one a different reason why an incomplete list should *not*
have collapsed the view.

Under the availability reading, none of those situations is an error. A
coordinate that is not resident is fetched, and the read is slower.

That is the strongest argument for the missing read level: its absence is what
forces the local tier to be complete, which is what makes the visibility rules
load-bearing, which is where the bugs came from.

### Two completeness requirements, not one

The distinction the current model collapses:

| | Needs | Why |
| --- | --- | --- |
| **Write frontier** | contiguous, resident, readable | execution cannot step forward over a hole in the state it is advancing |
| **Read coverage** | available | a historical or as-of read of an absent coordinate is a fetch, and costs latency |

Both are real. Only the first justifies refusing to proceed, and the current
view applies the first's standard to the second's reads. Separating them is
what lets a node serve history it does not hold, and it is also what lets a
pruned node answer an old query at all — by descending, rather than by
declaring the answer absent.

### The local tier is a cache, and promotion is what cashes availability in

This is why promotion and caching are the right frame rather than a later
feature. If a domain only has to be *available*, then local residency is a
**cache decision**, not a correctness requirement — and promotion is the
mechanism that turns availability into an answer. Without fetch-on-demand there
is no way to spend latency instead of failing, so the system is forced back to
insisting on residency.

Read that way, the operations already have standard names:

| Archive operation | Cache operation |
| --- | --- |
| retire blocks or history into files | write-back, then evict the hot copy |
| prune | eviction |
| download | admission, filling a line from the backing store |
| fill the state cache | admission into a nearer level |
| merge | compaction |
| demote on reorg | invalidation, because the backing store changed |
| the visible file set | the cache directory |

That last row is the category error behind six fixes. A directory that cannot
find a line should produce a **miss**, to be served by descending. Treating it
as a cap on what the whole level may answer is treating a cache miss as a
storage fault.

And the findings of 2026-12-08 stop being six unrelated defects. They are the
standard cache checklist, each item of which the archive currently gets wrong in
one place:

| Cache concern | Where it went wrong |
| --- | --- |
| one filler per line | retire and the downloader both filled one coordinate |
| coherence of a line's parts | a primary of one generation beside an accessor of another |
| miss distinguished from a stored empty value | a collapsed level returned zero-length code |
| invalidation follows the backing store | promotion admits on a frontier that may lower |
| a directory miss is not a fault | an incomplete list capped the level |
| admission needs an owner | nothing decides whether retire or the downloader fills |

Borrowing the vocabulary is not cosmetic. It brings a checklist that is already
complete, instead of discovering each item from a soak failure.

### Line granularity is a parameter, and Otto proves it first

Today a cache line is a **whole set**: a file and the members built from its
bytes, admitted and evicted together. That is not a property of the design, only
its current setting. Eventually a line will be a **range within a file** —
fetching the bits of state a query needs rather than the file that contains
them. That is some way off, and the reason is already in this document: nothing
authenticates a range. A whole file has an infohash; `proof_root` is a state
anchor checked against a header, not a commitment over file content. So a
sub-file line can be **correct without being canonical**, and until a range
commitment exists that is the best it can be.

Which fixes where the work goes first. A read whose granularity cannot be
authenticated belongs where a wrong answer is an analytics error, not a
consensus fault — so it is built in Otto, which is not chain critical, before
anything in the chain path depends on it.

That ordering only holds if the boundary is a rule rather than a habit:

> **A read at a granularity that cannot be authenticated must not cross into a
> chain-critical path.** It may answer a query. It may not feed execution,
> enter the catalogue, or be re-advertised to a peer as canonical.

Writing it down matters because the natural shape of the code will push the
other way: a range read is a cheaper way to get the same bytes, and a cache
does not usually care who asked. Here it must, because the two callers can
tolerate different answers. Keeping the granularity explicit in the model is
what lets the line shrink later without the proofs quietly changing meaning —
every statement about a set applies to whatever the line is, provided
admission, eviction and authentication move together with it.

## Nodes are partial, so the catalogue cannot be a union of offers

Partiality is the normal case, not a degraded one. A node keeps a window, a
cache holds what it was asked for, and pruning is a supported mode. So "what
this node advertises" and "what exists" can never coincide, and the catalogue
and the offer are two documents by necessity rather than by bookkeeping.

The implementation couples them. `CanonicalValidator` takes a peer's
advertisement and feeds it straight in as the vote:

```
view.Observe(issuer, downloader.ChainTomlV2ToCanonicalItems(adv), now)
```

**The vote is the offer.** An issuer votes for exactly what it says it can
serve, so the tally for a coordinate is a count of current holders. Two
consequences follow, and the second is the serious one.

**Entries lose votes as nodes prune.** A coordinate held by fewer nodes over
time has a falling tally. Already-promoted entries survive only because
promotion is latched — the latch is doing the work of remembering history that
the live tally no longer supports.

**A joining node cannot learn old history as canonical.** It starts with an
empty view and can only promote what current offers support. For an archive,
old ranges are held by a minority of nodes by design, so a newcomer's catalogue
is bounded by roughly the recent window — the part a majority still serves. The
latch protects incumbents and does nothing for newcomers. An archive whose
catalogue cannot be learned is an archive only for the nodes that were already
there.

### The catalogue is incremental, and that is why the vote is persisted

The reading above treats the falling tally as the problem. It is not, and the
latch is not a workaround for it.

**The catalogue grows incrementally as the chain stays live.** A range is voted
on while it is at or near the live tip, which is exactly when **almost every
node holds it** — recent data is the part everyone has. So each range is decided
at its moment of maximum participation, and the catalogue is the accumulation of
those decisions. Persisting the vote is therefore the **mechanism**, not an
optimisation: we are remembering what the live chain voted on, at the time it
could.

Three requirements follow, and they replace the single one stated in the earlier
draft of this section.

**There is a vote window.** Participation in a range falls monotonically as the
chain advances and nodes prune. A promotion must be gathered while the range is
still widely held; miss the window and the range may never clear the floor,
because the holders needed to carry it no longer exist. That makes the timing of
promotion a liveness property of the protocol rather than an implementation
detail.

**The record must be portable and self-evidencing.** A joining node cannot
re-derive old decisions from current offers, and it should not have to: it needs
**the record of the vote that already happened**. Today `MarshalState` persists
issuers, observations and promotions as local JSON, trusted because it is our
own disk. For a newcomer to inherit it, the record has to carry its own
evidence — which issuers voted for which binding, and that the floor was met —
so the newcomer checks the quorum rather than trusting whoever handed the file
over.

#### Two tools that do not exist yet

The next two sections describe mechanisms built on **draft EIPs**. They are in
**spec scope, not implementation scope**: design around them, do not plan on
them. `MAPPING.md` marks anything resting on them **upstream** rather than
absent, because "not built" and "not buildable" schedule differently.

Where a requirement has a local fallback, the fallback is named, because a
requirement that waits on a protocol feature when it did not have to is the
expensive kind of mistake.

**Why they are worth reading at all: the archive needs no EIP of its own.**
Both are *general-purpose* primitives whose motivating users are elsewhere —
privacy applications publishing tree roots and sharing a sender. The archive can
ride them. That matters more while the design is still experimental than it
would later:

- **No standards process gates the archive.** We are not shepherding a proposal
  and not waiting on our own.
- **The design can keep moving.** A change to how the archive anchors a decision
  is a change to our code, not to the protocol.
- **Someone else carries the primitive.** It is specified, scrutinised and
  maintained by people who need it for other reasons, so it is not
  archive-specific machinery that only we exercise.

The discipline that keeps the advantage: **use them as given.** The moment the
archive wants a change to EIP-8272 or EIP-8250 for its own sake, the advantage
is gone and we are proposing a protocol change after all — so treat that wish
as a signal to reconsider the design rather than the EIP.

**And most of it is available today.** EIP-8272 says of its own contract: *"The
recent root contract is an ordinary contract deployed at `RECENT_ROOT_ADDRESS`.
It is not installed by the protocol at activation."* Writing a root is a plain
call with 64 bytes of calldata; reading one is a storage read. Neither needs the
fork.

What needs EIP-8141 and EIP-8272 is the **frame-level `VERIFY`** — a frame
transaction checking a root *as part of its own validation*, before account
validation runs. The archive does not need that. It needs to **write** a root
and later **read** it, and both work on any EVM chain now.

So the anchoring mechanism is not upstream at all; only in-protocol verification
is. Which makes **roll-ups the place to adopt it first**:

- a roll-up can carry a recent-root-shaped contract today, with per-event write
  costs that are negligible there;
- roll-ups are already part of the tree the archive covers, so anchoring their
  history on their own chain keeps the decision next to the data it describes;
- and **forward compatibility is free if we use the EIP's own derivations** —
  `source_id = keccak256(source_address || salt)` and the `entry_hash`
  construction — so the entries are already in the standardised shape when the
  contract becomes protocol-recognised. "Adopt now, compatible later" costs
  nothing but discipline about the key derivation.

##### Posting it from the roll-up's system transaction

The likely route on a roll-up is not an issuer paying for a transaction, but
adding the write to the **roll-up's own system transaction** — the one the chain
already emits. That changes four things.

**The cost stops being the archive's.** The system transaction is emitted
anyway, so the anchor is marginal gas paid by the system. The postbox becomes
free at the point of use.

**The anchor cannot be censored separately.** It is part of every node's
required processing rather than a transaction someone must include.

**It needs no permission from anyone outside the roll-up.** A roll-up can change
its own system transaction, which is a shorter path than any L1 change — and the
same reason the archive needs no EIP of its own.

**But the writer is now the system, not an issuer** — and this is the risk.
`source_id` derives from the writing address, so the posting is attested by the
roll-up system, which says only "the sequencer wrote this". If the envelope does
not carry the quorum's own evidence, we have quietly swapped a quorum for a
sequencer:

> **The system is a courier, not the decider.** A root posted from a system
> transaction MUST commit to the quorum evidence behind the decision — the
> issuer signatures, or a commitment to them — so a reader can check that the
> issuers agreed and not merely that the chain carried it.

Without that, anchoring on a roll-up would make the roll-up operator the author
of the archive's history, which is a larger concession than the gas it saves.

**The control comes from the root of trust owning the key.** `source_id` derives
from the writing address, so the question is not "who sent the transaction" but
**whose key authorised the posting**. Give the key to the archive's **trust
root** — the identity `--snapshot.trust-roots` already gates snapshot trust with
— and the postbox entry is a statement by the identity a reader already trusts,
whatever carried it.

That splits the roll-up case cleanly, and the split is about *whose history*:

| Archiving | Can the system be the author? |
| --- | --- |
| the roll-up's **own** history | **Yes.** The chain's own identity is the proper trust root for its own archive, so a system-written anchor is authoritative by construction — courier and authority are the same entity, legitimately. This is the chain tree's rule that trust follows the tree |
| **another** chain's history | **No.** The system identity has no authority over someone else's history, so the envelope must carry the trust root's own evidence and the system is strictly a courier |

So the earlier risk is real but scoped: it applies when the writer is not the
authority for the history being anchored. It is not a reason to avoid the system
transaction for a roll-up's own archive.

The cost of this is the usual one, and it is already on the books: a trust root
that owns a signing key has a key to manage, back up and rotate, and splitting
it from `--nodekey` was the first step rather than the last.

##### Or make the writer a multisig, and the write becomes the vote

Make that key an **m-of-n multisig over the issuers** and several separate
mechanisms collapse into one. The postbox write cannot happen without `m`
signatures, so **the act of writing the anchor is the quorum vote** — the entry
carries its own evidence structurally rather than by convention:

| Requirement elsewhere in this document | What a multisig writer does to it |
| --- | --- |
| the record must be portable and self-evidencing | the on-chain write **is** the record, and the threshold is checked by the contract |
| the roster must be agreed, not discovered | the signer set is configured on chain; nothing is inferred from who was observed |
| a roster change is an agreed act needing the old floor | a multisig configuration change, which by construction requires the current threshold — exactly `shrink_needs_the_old_floor` |
| one vote per issuer per coordinate (`disjoint_at_coord`) | structural: there is one write per decision, authorised by a set, not competing votes to deduplicate |
| a vote window | the window becomes "can `m` signers be gathered", which is concrete and observable |

It also fixes something the single-key route leaves awkward. A multisig is a
contract, so `source_id` derives from **its** address, which does not change
when signers rotate. The postbox stream therefore stays continuous across roster
churn — and continuity is exactly what the chaining requirement needs, since the
walk back follows one `source_id`.

**How the multisig is built is deliberately not specified here.** A plain
contract, an EIP-7702 delegation, or a frame-based scheme under EIP-8141 would
all satisfy the properties above, and choosing between them is detail this level
of the spec does not need. What the spec fixes is the **properties the writer
must have** — a threshold over a configured signer set, a stable address across
signer rotation, and a configuration change that requires the current threshold.
The omission is intentional, not an oversight.

The trade-offs, stated rather than buried:

- **Liveness is signature gathering.** `m` signatures must be collected before a
  write, so the stall that `agreed_denominator_can_stall` proves abstractly
  becomes a concrete operational dependency on signers being reachable.
- **It complicates the system-transaction route.** A system transaction cannot
  itself be `m` issuers, so either it carries an aggregated authorisation or the
  multisig is called separately — which partly gives back the free-at-point-of-use
  property.
- **The threshold is now a contract parameter**, so the floor lives on chain and
  changing it is visible. That is an advantage for auditability and a constraint
  on experimenting with floors.

**And the cadence becomes the system's, not the archive's.** A system
transaction writes on a schedule, so an anchor may carry no new promotion, or
several. That does not break the per-event completeness rule, but it restates
it: completeness is about **no promotion going unanchored**, not about one
anchor per promotion. A scheduled anchor with an unchanged root is a no-op a
reader should be able to recognise cheaply.

The honest limit: **a root anchored on a roll-up inherits that roll-up's
security, not L1's** — there is no L1 security yet. That is sufficient for
experimentation and for archiving that roll-up's own history, and weaker as an
anchor for L1 history. Where the anchor is written is therefore part of what it
attests, not an implementation detail.

The one encouraging part: **the anchor does not have to move to gain strength.**
A roll-up settles to L1, so the same entry becomes as strong as that settlement
once the archive actually verifies it — a later and separable step, with its own
delay depending on the proof system. So the experiment does not have to be
redone somewhere else to become trustworthy; it has to be *checked* further
down. Until that step exists, the claim is "anchored on this roll-up", and the
spec should say so rather than "anchored on chain".

And the staging follows from it. Build the local mechanisms now — tally
enforcement of one vote per issuer, signed vote bundles for portability — so a
**demonstrable archive exists before either EIP lands**, and substitute the
on-chain mechanism when it does. The local path is not a stopgap to be thrown
away; it is what makes the demonstration possible, and what keeps the archive
honest if the drafts change or stall.

#### A postbox, at the cost of a write

Before the detail, the whole mechanism in one line: **it is a postbox the
archive can use at the cost of a write.**

You pay once to post — a single storage slot — and anyone reads it for free,
without a transaction, for as long as the entry survives. Each stream has its own
pigeonhole, since `source_id = keccak256(source_address || salt)` and salts are
yours to allocate. That is the entire economic story: one write per anchored
event, paid by the issuer doing the anchoring.

What the postbox gives:

- **a date** — the slot, taken from consensus rather than a timestamp;
- **an order** — entries are transactions, so they are sequenced by the chain;
- **non-repudiation** — the posting is signed by the source address, and visible;
- **free reading** — by anyone, for ever, without asking the archive.

What it does not give, and must not be mistaken for:

- **truth.** The chain attests that something was posted, when, and by whom. It
  says nothing about whether the quorum behind the posted root existed. The
  quorum makes a decision true; the postbox makes it **dated and undeniable**.
- **protection from our own key.** Whoever controls the source address can post
  anything under its `source_id`. The postbox is tamper-*evident*, not
  tamper-proof.
- **validation.** Nothing checks the content. That is why the archive can choose
  freely what to post — a root committing to a promotion batch, chained to its
  predecessor — and why it needs no EIP of its own: the contract does not care
  what the root means.

Read that way, the sections below are detail about *how to address the postbox*
and *what to put in the envelope*.

#### An on-chain anchor for the recent decision

[EIP-8272](https://eips.ethereum.org/EIPS/eip-8272), *Recent Roots for Frame
Transactions*, is a candidate for the "self-evidencing" half. It defines a
recent root contract whose entries are keyed by `(source_id, slot)`, where
`source_id` derives from a writer address and a salt; root sources write
entries, and an EIP-8141 frame transaction can verify one through a canonical
`VERIFY` frame before account validation runs.

Read as a place to put a quorum decision, the archive's issuers become a **root
source**, and the root is a commitment over a promotion — which binding became
canonical for which range. What that buys:

- **The decision is witnessed by the chain**, so it inherits the chain's
  ordering and availability rather than needing its own.
- **It is inheritable.** A joining node that syncs the chain sees the anchor. It
  checks a root rather than trusting whoever handed it a JSON file.
- **The vote window gets a clock.** `(source_id, slot)` timestamps the decision
  in the same units the window is measured in.
- **Subordination to consensus comes free.** The EIP notes an entry cannot
  change while a transaction may reference it *except after a chain
  reorganisation* — which is precisely the archive's own rule, inherited rather
  than reimplemented.

Two limits, and the first is the reason the user's phrasing says *recent*
history:

- **Two different windows, and they are easy to conflate.** The ring is indexed
  by slot, not by write: the contract computes `i = S mod RECENT_ROOT_LENGTH`,
  so it rolls **per slot**. That gives a *frame-referenceable* window of 8191
  slots, about 27 hours at twelve seconds — the EIP's purpose, since a frame
  transaction verifies a recent root. But an entry is only overwritten when the
  **same source** writes again at a colliding index, so a sparse writer's
  entries survive in storage far longer than the referenceable window. At
  Erigon's archive cadence on hoodi — roughly 10,400 blocks per step, about 35
  hours — consecutive writes land about 2,200 indices apart, so collisions are
  rare and the array accumulates many old entries that are readable from state
  yet no longer frame-referenceable.

  Neither window is a dependable permanent record: the first is too short, and
  the second depends on an accident of arithmetic. That is the argument for
  chaining the anchors, below — the live entry is an entry point, and the chain
  of commitments is what actually carries the series.

- **Nothing is written per slot.** The contract writes only when a source calls
  it; the slot merely selects *which* index of that source's array the entry
  lands in. So the write cost is **one storage slot per anchored event**, not
  one per slot. What advances every slot is the index a *new* write would use,
  and the age of existing entries against the referenceable window.

  For the archive that means one write per set produced — on hoodi roughly one
  per 35 hours, more often on a busier chain — paid in gas by the issuer doing
  the anchoring. The storage footprint is bounded by the EIP at
  `RECENT_ROOT_LENGTH` keys per `source_id`, so one archive source occupies at
  most 8192 slots however long it runs.

  Per-slot writing is a cost the EIP's own motivating users take on — a privacy
  application republishing a tree root every slot — and is not something the
  archive needs. If even per-event writes were too many, the chain-of-commitments
  design already allows **batching**: one root can commit to several promotions,
  since it is a commitment rather than a single value. Fewer writes, coarser
  granularity, and no change to verification as long as the chain has no gaps.
- **It is a Draft, and it requires EIP-8141 frames and EIP-7843.** Any plan
  resting on it inherits their schedule.

So the shape is: anchor each promotion while the range is fresh, inside the
window; keep the accumulated series as the permanent record; and let a newcomer
verify the series against chain history rather than against a peer's good word.

#### What a validation failure costs

Three different costs, and the archive pays none of the expensive ones.

**A failed validation call reverts, with ordinary gas accounting.** The
contract's validation operation takes `n` tuples of 72 bytes, `1 <= n <= 16`,
and "MUST revert if any tuple fails". So a caller that uses it pays for the gas
burned up to the revert, like any failed call.

**A failed frame-level check makes the transaction invalid, so nobody pays.**
EIP-8141: "If the frame fails by reverting or halting exceptionally, the
transaction is invalid. This unrolls any effects of `APPROVE`." An invalid
transaction cannot be included, so no gas is charged to anyone. The cost lands
on the network as wasted validation work, which is why the EIPs bound it —
`MAX_VERIFY_GAS`, at most sixteen tuples per validation, one pending frame
transaction per sender in the public mempool, and "a proof frame is charged its
full `limits.execution`, whatever its verifier consumes" so the accounting is
pre-committed rather than discovered.

**And the archive need use neither path, so its verification is free.** A node
checking a series of anchors is doing it *off chain*. It can compute
`entry_hash` and `storage_key` itself — both are plain keccak256 of published
byte strings — and compare against state it already holds. No transaction, no
gas, no revert.

That has a consequence worth more than the saving:

> **The window is enforced by the validation operation, not by storage.** The
> `current_slot - slot <= RECENT_ROOT_USABLE_WINDOW` check lives in the
> contract's validation path. Storage is an ordinary mapping with no such test,
> so **a direct read is not bound by the 8191-slot window** — only by whether an
> index collision has overwritten the entry.

So the archive's verification escapes the referenceable window entirely. The
window matters to a frame transaction that wants a recent root during its own
validation; it does not constrain a node reading history. Combined with the
chaining requirement, the picture is: anchors chain to the live entry, a node
verifies by recomputing hashes against state and history, and it pays nothing
to do so.

#### Keyed nonces, and discharging the model's one assumption

[EIP-8250](https://eips.ethereum.org/EIPS/eip-8250), *Keyed Nonces for Frame
Transactions*, replaces a frame transaction's single sender nonce with
`(nonce_keys, nonce_seq)`. An empty key set selects the legacy account nonce;
each key selects an independent protocol-managed sequence in a `NONCE_MANAGER`
contract, and **transactions whose key sets do not overlap are
replay-independent**.

Two uses, and the second matters more.

**Independent anchor streams from one sender.** If issuers anchor from a shared
address, or one publisher anchors several streams, a single linear nonce
serialises them: one delayed anchor blocks every later one. Keyed nonces give
each stream its own domain. This is the relayer-shaped case the EIP names.

**At-most-once anchoring, which discharges an assumption rather than adding a
feature.** The EIP ties nonce consumption to the payment-approval step, so that
*if validation requires every selected key to be unused, successful inclusion
makes all selected keys used, regardless of whether later frames revert*. That
is a nullifier: a protocol-level spent-once guarantee.

Choose the key to be derived from `(issuer, coordinate)` and the guarantee
becomes exactly the rule the quorum model assumes but cannot prove —
`Ledger.disjoint_at_coord`, that two bindings at one coordinate share no voter,
which `SOUNDNESS.md` lists under gap A2 as **assumed from the one-vote-per-issuer
rule, not proved from any counting code**. With a keyed nonce the rule stops
being a convention the publishers are trusted to follow and becomes a condition
of inclusion: a second vote by the same issuer for the same coordinate cannot be
included at all.

That is the most useful thing either EIP offers us. It moves the model's one
load-bearing assumption out of the trusted set.

**And there is a local fallback, so this requirement need not wait.** Each node
counts independently, so the *counter* can enforce the rule today: refuse an
issuer's second binding for a coordinate it has already voted on.
`CanonicalView.observed` is keyed `{name, hash}` → issuer, so an issuer
currently counts toward two hashes for one name — the rule the model assumes is
not enforced anywhere. Fixing that is small and needs no protocol change. It
discharges `disjoint_at_coord` for the tally; what it cannot do is stop an
issuer *signing* two, which is what the keyed nonce adds.

Caveats, and they are heavier here than for the recent roots:

- **Draft, with a deeper dependency stack** — it requires EIP-7928, 7976, 8037,
  8038 and 8141. Anything resting on it inherits all of them.
- **It preserves EIP-8141's limit of one pending frame transaction per sender in
  the public mempool**, so the gain is replay-independence rather than unbounded
  parallel submission.
- **The spent-once property is opt-in**: it holds only where validation requires
  the selected keys to be unused, so the archive would have to be written to
  demand it.

#### A breaking format change needs an alternate quorum

The incremental mechanism presumes **freshness**: a range is voted on while it
sits near the live tip, when almost every node holds it. A breaking format
change breaks that presumption. Old ranges are re-packaged, producing **new
bindings for old ranges**, and those cannot be voted on at the moment of
maximum participation because that moment has passed. The holders needed to
carry an ordinary promotion no longer exist.

So a format change cannot earn quorum the ordinary way, and the already-settled
rules are not enough on their own:

- a rebuild **re-earns quorum for the range that changed**, range scoped and
  never an archive-wide flip;
- the **old set stays canonical until the new one earns quorum**, and retires
  only then.

Both still hold. What is missing is **who votes**, when the population that
would ordinarily vote has dispersed.

The answer that fits what is already decided: a breaking format change is an
**agreed act**, like a roster change — the equivalent of a fork — rather than an
accumulation of advertisements. It is measured against the **roster**, not
against whoever still holds the old range, which is the same reasoning that
rejected a residency-derived denominator. Being an act rather than an
accumulation is exactly what frees it from needing participation at the tip.

Two things that follow:

- **The floor should be at least a roster change's, and arguably higher.** A
  format change is the one event that can re-package all of history, so it is
  the largest thing a minority could gain by capturing. A roster change is
  guarded because capturing it would let a minority promote anything; a format
  change is the same prize reached directly.
- **Both formats coexist during the transition**, per the range-scoped rule, and
  the retirement rule decides when the old binding goes. Nothing new is needed
  there.

Anchoring applies here too, with the window read correctly: a re-packaging
decision is not recent, so the recent-root window can anchor the **act at the
time it is taken**, and the accumulated series carries it afterwards. What it
cannot do is let a newcomer check an old format change from current state alone.

#### The roots history *is* the permanent record

The bounded state window looked like a limitation. From the archive's own
perspective it is not, and the reason is almost circular in a useful way:

- quorum decisions are anchored as **transactions**, so they live in chain
  history;
- the archive's job is to make **chain history** available;
- therefore the archive, by doing its job, preserves the record of its own
  decisions.

The permanent catalogue needs no new durable artefact. It is a **derived view**:
replay the anchored roots out of history and you have the sequence of promotions,
each checkable where it was written. `MarshalState` then returns to being what
it should be — a local cache of a conclusion, not the only copy of it.

**The circularity, and how it resolves.** Reading the record needs chain
history; trusting that history needs the record. The way out is the one the
chain already uses: a trust anchor. Below it — trust roots, a weak-subjectivity
checkpoint, preverified — you trust what you were given. Above it the record is
**self-sustaining**, because every decision is in the history the archive is
already serving and fetching. There is no second trust root to establish.

**The link is what makes the supplier untrusted.** The series comes *from the
archive*, and that is only safe if it is tied to the **current revolving root**.
So the anchors must form a chain rather than a set of independent entries:

> **Each anchored root MUST commit to its predecessor**, so that one live entry
> authenticates the whole series behind it.

Without that link the archive could serve any set of anchors for old ranges and
nothing would contradict it — which would put us back to trusting whoever hands
over the record, the exact problem anchoring was meant to remove. With it, a
newcomer needs only three things:

1. a trust anchor for the chain itself — a checkpoint, trust roots, preverified;
2. the **current** recent-root entry, read cheaply from live state;
3. the series, fetched from the archive like any other history.

It then verifies (3) chains to (2). The archive supplies bytes and proves
nothing; the live root does the proving. That is the right division, and it is
the same one the rest of this document keeps arriving at — a supplier's claim
about itself is not evidence.

Two conditions the link imposes:

- **Every archive write must be anchored; the cadence is not a time interval.**
  Churn here is archive write times, not blocks: one anchor per set produced,
  which on hoodi is roughly every 35 hours and on a busier chain far more often.
  So completeness is **per event**, not per interval — a quiet archive writing
  nothing anchors nothing, and that is correct. What breaks verifiability is a
  *skipped* write, because the walk backwards stops at the gap.
- **The tail is subject to reorg, like everything else.** The current entry can
  change, so the newest part of the series inherits the same subordination to
  consensus as the canonical answers it records.

**One corollary, and it is sharper than it looks.** The ranges that carry the
archive's own anchors are self-referentially critical: lose coverage of them and
you lose the record of which bindings were ever canonical, including for ranges
you still hold. So the coverage property has a distinguished subset — the
anchor-bearing ranges — whose loss costs more than their own contents. A
coverage map should know which ranges those are.

**Attestation and residency still want separating**, but for a smaller reason
than the earlier draft claimed. With a portable promotion log the newcomer
problem is solved by inheritance, not by re-attestation. What separation still
buys is honesty in the present: an offer that doubles as a vote cannot say "I
hold this" without also saying "this is canonical", and those are different
claims. The stronger fix is the log; this one keeps the two documents from
lying about each other.

**Availability** is unaffected and remains the join of catalogue and offers —
what exists against who has it.

## The archive's defining property

Everything above serves one requirement, and it is worth stating on its own
because it is the thing that makes this an archive rather than a cache:

> **The archive must be capable of making the whole canonical set available,
> although every supplier is partial.**

It is a property of the **population**, not of any node. No node can satisfy it
and no node can violate it alone. Its correctness condition is coverage: the
union of the offers covers the catalogue, with enough margin that losing a
supplier does not open a hole.

Three things follow, and the first is the one that ties the day's findings
together.

**Coverage can only be measured against a catalogue that does not depend on
holdings.** If the catalogue is a union of offers — which is what feeding
advertisements in as votes makes it — then the union covers the catalogue by
construction, coverage is total by definition, and the measure says nothing. So
separating attestation from residency is not an improvement to the quorum; it is
a **prerequisite for being able to state this property at all**. A catalogue
derived from what is held cannot be the yardstick for what is held.

**It can fail silently today.** Nothing computes the union of offers against the
catalogue, so a coordinate that no reachable supplier holds is indistinguishable
from one nobody has asked for. The archive could already have holes. The first
evidence would be a consumer's failed read, which is the worst possible detector
— late, remote, and easy to misread as a local fault.

**Pruning is decided locally and constrained collectively.** A supplier may drop
a range only while the margin survives it. That is a genuine tension rather than
a rule to impose: nodes are autonomous, and the system still needs its margin
known before members drop ranges. The minimum a spec can do is make the margin
**observable**, so a node can see what its pruning would cost before it prunes.

The artefact those three imply is a **coverage map**: the catalogue joined with
the offers, carrying a replication count per coordinate. That is what an
availability floor would be checked against, and it does not exist.

## Availability is a different axis from canonicity

Once the coldest tier is something you read from, "is this available?" becomes a
real question, and it is not the question the quorum answers. Three questions
get conflated, and the tiers separate them:

| Question | Answered by | Scope |
| --- | --- | --- |
| Does this exist? | the catalogue, by quorum | the whole chain |
| Do I hold it? | residency, this node's own disk | one node |
| Can anyone serve it? | **availability**, derived from the offers | the population |

Canonicity and availability are **independent**. A binding that cleared the
floor and is served by nobody is canonical and unavailable. A binding served by
every node that never cleared the floor is available and not canonical. Neither
combination is a contradiction, and a spec that uses one word for both will
describe a reachable state as impossible.

Three consequences for the state work being built on these concepts.

**Availability is derived, never asserted.** It is a function of the offers, so
no node can declare a coordinate available — it can only declare that *it*
serves it. That is the same discipline as the offer not conferring quorum, one
step out.

**It needs a floor, and the floor has the roster's problem.** "Available" is not
"at least one server" for an archive that intends to survive; it is some
replication count. Counting *reachable* servers makes availability a function of
your vantage point, exactly as counting *observed* issuers made the quorum
denominator a function of who you had met. The lesson transfers: the population
you measure against is agreed or configured, and reachability is evidence about
it rather than the definition of it.

**Sampling is blocked by the same missing commitment as the remote read.**
Availability sampling — asking several nodes for pieces and inferring that a
whole file is retrievable — proves something only if a piece can be tied to the
file it claims to come from. A whole file has an infohash; a range of one has
nothing. So partial availability has the same gap as a canonical sub-file read,
and closing it once closes both.

A pruning mode makes this concrete: a node keeping only recent state offers only
a window, so the availability of old state is a property of **who keeps the
tail**, not of the protocol. The protocol can state the floor; only the
population can meet it.

## The warning the tier reading carries

A storage hierarchy is usually **transparent**: a reader asks for a value and
does not learn which tier answered. Erigon is built that way — reads go through
one view over the hot tier and the visible cold files.

Transparency is what made this morning's failure silent. When the cold tier's
visible set collapsed, a read for the EIP-7002 predeploy's code did not fail; it
returned **zero length**, which is indistinguishable from an account that
legitimately has no code. The node then reported "Empty Code" and halted on
what looked like a consensus fault rather than a storage one.

So the rule a transparent hierarchy needs, and which the current read paths do
not keep:

> **A miss must not be reportable as a value.** "The tier that should hold this
> is not readable" and "the value is empty" are different answers, and a reader
> that cannot tell them apart will blame the chain for a storage fault.

That is a requirement about the read path, not about the quorum, and it belongs
in the written spec alongside the lifecycle rules.
