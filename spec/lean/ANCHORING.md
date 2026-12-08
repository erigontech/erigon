# Recording the quorum decision

How a decision becomes a permanent, verifiable record: a postbox at the cost of
a write. Builds on [AVAILABILITY.md](AVAILABILITY.md).

## The catalogue is incremental, and that is why the vote is persisted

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

## Two tools that do not exist yet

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

## A postbox, at the cost of a write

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

## An on-chain anchor for the recent decision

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

## What a validation failure costs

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

## The roots history *is* the permanent record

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

## A breaking format change needs an alternate quorum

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

## Keyed nonces, and discharging the model's one assumption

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

### Posting it from the roll-up's system transaction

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

### Or make the writer a multisig, and the write becomes the vote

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
