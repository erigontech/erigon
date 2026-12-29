# Availability, coverage, and partial suppliers

What the archive must guarantee as a population, and why availability is not
canonicity. Builds on [CACHING.md](CACHING.md).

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

### The catalogue does not narrow the offer

The independence has a second direction, and it is the one a consumer gets
wrong. An offer not conferring quorum keeps a node from voting itself
canonical; the converse keeps the catalogue from deciding what a node may
fetch. A peer's offer is evidence about bytes, and filtering it down to what
the quorum already agreed answers a question nobody asked.

An entry deliberately kept out of the count makes the error concrete. A
transitional entry -- a jagged-step shape a later retire supersedes -- is
excluded from the vote so the swarm does not latch onto a shape that is about
to be replaced. That exclusion is right. But a filter that then narrows the
offer to canonical entries erases exactly what the exclusion held back, and the
two policies compose to withholding: the node refuses a fetch no peer declined,
for bytes a peer is seeding and advertising.

The fix is to filter the offer on what the node may fetch, not on what the
swarm has agreed. Canonical or transitional is fetchable; a settled entry short
of the floor stays refused, so the gate does not widen for anything else.

## Which population a count is measured against

The denominator is a **granted role, pinned to an era**. Both halves are
load-bearing and `Archival/Admission.lean` states them as rules.

**Admission is granted, not exhibited.** The role names the identities that may
admit content to the archive. It is a UCAN delegation carrying `snapshot:admit`,
with the delegation's `NotBefore`/`Expires` as the window it stands over. An
identity nobody granted is in no denominator however much it advertises. This is
what takes the population off the node's vantage point: a grant set is
enumerable without having met anyone, where an observed-issuer set never can be.
It is also the separation `offer_does_not_confer_quorum` could not reach — that
rule refuses a self-assertion as evidence, but a *population* cannot be
assembled from self-assertions at all, so admission must be a different
capability from `snapshot:advertise` rather than a reading of it.

**A grant names a key, not just an identity.** The identity says **who
counts**, the key says **what may sign**. Naming only the identity would make
every future key of it an admitter by default — authority granted to a key that
did not exist when the grant was made — so a rotation does not inherit the role
until the anchor names the new key. Counting stays per identity: two keys of one
identity are one member of the population, not two.

**UCAN will not carry that reference in the audience.** The Delegation spec's
principal alignment "MUST NOT take into account DID fragments", because
"fragments are only intended to clarify which of a DID's keys was used to sign a
particular UCAN, not to limit which specific key is delegated between", and it
directs anyone wanting delegation to a specific key to use `did:key`. Two
consequences:

* An `aud` fragment is **inert**, not merely unidiomatic. A conformant verifier
  honours a grant addressed to `did#k1` when `did#k2` of the same identity
  presents it, so `a_reference_the_grant_does_not_name_is_refused` cannot be
  implemented by putting the key in the audience.
* `did:key` buys key selection by **giving up rotation** — the identity is the
  key. Taken together the spec admits only one key per identity for delegation
  purposes, which is the degenerate corner: either an identity that can rotate
  and cannot say which of its keys holds the role, or a key that holds the role
  and can never rotate.

**So naming the key is an override, carried in the policy.** A grant is
addressed to an identity; which of its keys may exercise it is optional, and
what absence means is as much part of the rule as what presence means:

| The grant | Who may exercise it |
| --- | --- |
| no key named | the identity's own default — whatever keys its log attests at the time |
| a key named | only that key, so a rotation does not inherit the role |

The override rides where the envelope already carries constraints on *how* a
grant is used: the delegation's `pol` over the invocation's `args`. That is a
place no conformant verifier may ignore, unlike the audience, and it is what
`pol` is for. An audience fragment stays parseable — dropping one silently is
worse than refusing it — but it is not where the binding lives.

The override also only ever narrows: naming a key cannot admit an identity that
was not admitted, so it is a restriction on a grant and never a second way to
obtain one.

The named thing is a key **id**, not key material. The material behind an id is
rolled by a DID document update, so a grant naming the id survives the roll
without being re-issued; what the override excludes is a key of the same
identity presenting under some other id. A content-addressed fragment would pin
the material and silently invalidate every grant naming it on every roll.
Whether a roll must pre-declare its successor is the identity log's rule — it
already demands that of its own authorities — and not this layer's.

**An admission is made once and does not lapse.** The grant's window says when
an admission may be *made*; it says nothing about how long the admission
*holds*. An identity whose grant stood when it admitted has admitted, and the
later expiry, rotation or revocation of that grant does not reach back. The only
thing that undoes an admission is an explicit **revote** by the population.

That is the same shape the quorum already has for a binding — fixed at birth,
with exactly one retraction path — and it is the sharp difference from
residency, where a lease lapses precisely so that nobody has to judge a holder.
Belief is permanent and retracted by an act; residency is temporary and
retracted by time. Giving admission a lease would have the population forget
what it had decided.

**So an admitting key can be one-shot, and anonymous.** Validity is judged at
the time of the admission, so the key need never be presented again: it can be
minted for one admission and destroyed, and a grant open for a single instant
is enough. Nothing about the admitting identity's long-lived keys has to appear.

What anonymity may not reach is the **member**. Counting is by identity, so a
one-shot key cannot enlarge the population — if it could, minting keys would buy
votes, which is the Sybil boundary the whole denominator rests on. The key may
be anonymous; the member it admits for may not.

**The default is that the role sits on the root id.** It is an authority role on
the trust root identity rather than a document the root issues to itself, which
is what lets a fresh chain — and every test — have a population before anything
has been delegated. A single-root deployment then has a denominator of one, and
one holder out of it is a true full reading rather than a degenerate one.

**A denominator belongs to an era, not to now.** A coordinate's population is
the voters the grant set held when that coordinate came into being:

| Coordinate | Pinned to |
| --- | --- |
| an original | the voters granted when its range was **produced** |
| a historical replacement | the voters granted **to its format** when the replacement **appeared**, plus a grace window |

The replacement case needs the format scope because a re-packaging of an old
range is only something a participant on that format can hold or serve, and it
needs the grace window because the holders that will come to that format have
not all come to it at the instant it lands.

Era pinning is what makes the count a margin rather than a ratio of two moving
numbers. A denominator evaluated at the time of asking would shrink alongside
the holders and report full coverage down to the last copy; pinned, the count
falls while the figure it is read against stands still, so the margin is visible
before it is spent. It is the same principle `CanonicalView` already applies to
belief — "a (name, hash) binding is fixed at birth, so a shrinking holder
population is scarcity rather than evidence against it" — carried from the
numerator to the denominator.

**How the role is granted is deliberately out of scope here.** UCAN delegation
is the mechanism, and the root-held role above is the default binding of it; it
will vary — a root delegation, a chain of them,
a configured set, a governance act — and no rule above may move when it does.
`Admission.lean` holds the model to that: `population_depends_only_on_the_grants`
says two anchors handing out the same grants give the same denominator whatever
produced them, and `every_grant_assignment_is_an_anchor` says no granting
scheme is excluded. A mechanism leaking into the denominator is how the
observed-issuer defect arose in the first place.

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

## A level answers three things

Every lookup level answers one of three things about a coordinate: the value,
that it is **absent**, or that it **cannot be read**. The third is not a variety
of the second. `absent` is a statement about the archive; `unreadable` is a
statement about the level's own ability to speak. A level that reports the
second when it means the third has not failed — it has invented a fact, and
everything above it treats the invention as state.

Soak cycle-006 leg M is the worked example, and each of the three ways the
invention gets in showed up there.

**Retirement makes a short listing correct.** Members below the retire frontier
are gone on purpose, so a listing that begins at the frontier is complete. It is
*behind*, not holed, and lowering the shared cap to it makes execution read
values from before the frontier. The converse is the sharper rule: admitting one
member back from below the frontier turns a correct listing into a holed one.
One arriving accessor is enough, and it needs no new bytes — the data file can
have been sitting there all along.

A gap *between* two members that are both below the frontier is not a hole
either. Both are remnants the retire pass has yet to collect, and what a verdict
rests on is the listing from the frontier up — so the filter has to come before
the coverage walk, not after it. "Below the frontier" means the whole member is:
retirement removes a file only when all of it is below, so a member straddling
the frontier is still read from, and admission that drew the line anywhere else
would refuse what retirement keeps.

Two shapes the filter creates and the coverage walk cannot read on its own.
A listing with **nothing** above the frontier reaches the frontier, not zero: its
members are all remnants, it has answered everything it will be asked, and
reading it as empty makes a node refuse its own correct datadir. And a listing
whose lowest member begins **above** the frontier has a gap between the two that
the node does answer from — the refusal below the frontier is not a licence to
start reading wherever the next member happens to begin.

**A verdict is about a coordinate.** This file opens by saying a level answers
*about a coordinate*, and `verdict` did not take one. That made
`an_arriving_member_does_not_change_the_verdict` unconditional, and unconditional
is too strong: dropping a transient is sound for a coordinate the transient does
not cover, and for one it does the settled listing is contiguous below it and
reports `value` for a coordinate no level can show. So `verdictAt` carries the
coordinate, the sound case keeps its hypotheses in the open, and a transient
covering the read reads `unreadable`. A rule that is too strong licenses the
defect it was written to forbid, which is harder to see than a missing rule.

What this still does not reach: whether the value computed at an admitted
coordinate is right, or the same twice. Every answer here is a function of its
inputs, so reproducibility is assumed by the modelling and stated nowhere. That
belongs to execution, which has no formal spec; `spec/METADATA.md` requirement 7
carries it.

**One answer to a reader, two to whoever must act.** `unreadable` tells a
reader the same thing however it arose — stop, do not compute from this. It
does not tell the component deciding what to do next, and that component has
two answers to choose between. A member still arriving ends its own
unreadable: the archive finishes the work and the coverage returns, with
nothing asked of anyone. A hole in the members does not end: it survives every
arrival, so a component told to wait on one waits forever. The two look
identical in the arithmetic — coverage falls short of where the DB was pruned
to — so the cause has to be carried, not re-derived from the shortfall. Who
decides also matters: the cause is a property of the whole file set, because
one list short of a member lowers the shared cap for every other, and a list
asked on its own reports a shortfall whose cause sits elsewhere.

**The remnant is the evidence.** That second shape is a hole only where a member
sits below the frontier, because a remnant is the one sign a listing carries that
a retire pass ever reached down there. Without one the range between was never
held rather than lost: a bounded node starts with its newest member and fills
forward, so its window names a range its listing has not reached yet, and holing
that leaves such a node unreadable for as long as the window is wider than its
data. From the listing alone the two are otherwise indistinguishable — the
frontier comes from the policy and the tip, so it cannot be asked how far
retirement got.

**A transient is not a verdict.** A member being written or fetched is neither
readable nor missing, and it is about to change. A level that counts it as
either reports a conclusion about a state that no longer holds by the time
anyone reads the report. The question a level answers has to be invariant across
transients, or the answer is about timing rather than about the archive.

**A consequence is not a cause.** Levels share one cap and it is folded to a
fixpoint: the first level to stop the cap makes every other level stop there
too. So a level whose own listing is whole will lower on a later pass, purely
because the cap it is now measured against is one another level already cut.
A report that names the last level to lower names a level with nothing wrong
with it. In the soak that cost a day of reading `accounts`, whose files were
complete, while the hole was in `code`. A diagnostic that can name a non-cause
is a fault in what the level is allowed to conclude, not a logging nit.

The same holds one coordinate down, among a level's own members. A hole truncates
a listing as often as it splits it, so the members either side of where coverage
stops are present and whole in both shapes; a report naming them sends the reader
to members that are not the problem. What settles it is the boundary coverage
reaches, how far the members on the disk reach, and for each member above that
boundary the reason it cannot be read. A member merely above the cap is not
refused — it is not reached yet, and the cap is already somebody else's
consequence.

**An unreadable level faults; it never rejects.** This is what the three answers
are for. A reader that carries on past `unreadable` computes from state the
level could not show, disagrees with what it was given, and blames the input —
reporting a fault in the archive as a fault in the chain. The soak ended with a
valid block rejected for a wrong trie root, which was true: the root was wrong,
because it was computed 18 steps behind the files. The block was never the
problem. A level that cannot read must stop the reader, and say so as a fault in
the datadir.
