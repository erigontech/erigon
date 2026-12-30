# The archive as a hierarchical lookup system

The operative description of the archive: a read descends levels until one
answers. The other documents in this directory build on it.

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
| promote | fill hot from cold for a range cold already holds |
| prune | free the hot tier for a range the cold tier now holds |
| download | fill a cold local line from cold remote |
| merge | compaction within the cold tier |
| seed | serve cold local to cold remote |
| unwind | invalidate hot, and invalidate the cold lines the reorg orphaned |

## Promote: filling hot from cold

The table above names every direction but one. `retire` writes a range from hot
to cold and `prune` frees hot once cold holds it; nothing named the inverse.
The operation exists all the same - removing the database and restarting is
that operation, asked for the whole chain at once - and because it had no name
it had no specification, so it runs on whatever the directory happens to
contain.

**A promote is a set operation, and the set is the unit.** Demote already works
that way: a block triple is built in staging, verified, and given its real name
only once every member is there, so a partial generation never carries a name a
reader would trust. A promote takes the same constraint from the other side.
The range it fills is the range the cold set supports completely - every type
present, every dependency present, contiguous from the frontier - and a range
the set supports only in part is not promoted at all.

**The bound belongs to the set, not to either tier alone.** Hot's stage
progress and the state files' commitment each name a coordinate, and neither is
the answer on its own: a promote reaches as far as the whole set reaches, which
is the lowest of what its types and families agree on. Taking the bound from
one family and serving the reads from another is how a promote begins past what
it can read.

**Removing the database is the degenerate promote** - fill hot from cold for
everything cold supports, starting from nothing. Stated that way the second
operational step disappears: "remove the newest files too, if it will not
start" is a person computing the largest complete prefix by hand, and that
prefix is the promote's own bound.

**A promote that cannot reach what hot requires is a fault, not a halt.** When
the state the node resumes from names a coordinate the cold set does not
support, the set answers `unreadable` - it claims the coordinate and cannot
serve it - and the node resumes from the last coordinate the set does support.
Halting hands the operator back the manual step this section exists to remove.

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

### A level covers a range, not its first record

The descent stops at the first level that covers the coordinate, so every
level has to be asked the right question. A level's coverage is the range it
answers for. The lowest coordinate it happens to hold a *record* at is a
different number: a level written sparsely records nothing at the opening of
its own range, so the first record sits above the start and a probe built on it
reports a coordinate inside the range as outside.

The two readings differ by exactly the coordinates between the range's start
and the first record, and those are the ones the descent then loses. It walks
past a level holding the value and asks the archive for a coordinate the
archive has no reason to offer — and when the coordinate is one no supplier can
ever have, because it is still being produced, the descent refuses a read the
node could have served from the level it skipped.

The same holds at the other end, where a read asks for a range rather than a
single coordinate. Sparseness is not confined to the range's opening: a level
records only where something changed, so a range it covers throughout can hold
no record anywhere inside it. A probe that accepts the range on finding a record
in it refuses every range the level covers quietly, and one transaction wide is
the width at which that is almost always the answer.

## Coverage: the union of what you can reach

The levels above are tiers of one node's own storage. The furthest one is not a
disk, it is the archive, and the archive is partial suppliers. Its defining
property is that the whole canonical set is available from them, which is a
property of their **union** and of no single one of them.

That makes two different questions easy to confuse, and the confusion is always
in the same direction:

| Question | Answered by | What a miss means |
| --- | --- | --- |
| does this coordinate exist? | the catalogue | `absent` |
| is it proximate? | the union of the reachable offers | `unreadable` — a fetch not yet made, or a supplier not reached |

A node asks the suppliers it happens to reach. Whatever they say, it has
measured proximity. Publishing that as existence is the same
`unreadable`-into-`absent` conversion the contract forbids within a level, one
level up — and it is worse here, because the catalogue was never consulted, so
nothing in the chain of reasoning was ever entitled to say `absent`.

Two consequences for any code that fills a gap from suppliers:

- **Ask the union, not a supplier.** A check of the form "does some one
  supplier cover what I need" fails exactly where the archive is doing its job.
- **Reaching fewer suppliers degrades latency, never truth.** A node that can
  reach none of them still may not conclude that a coordinate the catalogue
  names is missing.
- **The catalogue is a node's own accumulation.** A node's ledger is genesis
  plus what it has seen quorum promote, so it names less than the canonical
  set does. It still answers the question the connected peers cannot: a
  coordinate it names is available, whoever happens to be reachable.
- **A supplier offers a coordinate, not a location.** The same coordinate is
  spelled differently by a catalogue that doubles as a node's own index and by
  a peer that has no layout to spell. Decide coverage on the offer, and name
  the file where this node keeps it; decide on the spelling and the coverage
  map is short by everything the other spelling holds.
- **A stale holding does not cover itself.** A primary and its accessors are
  built together, so a member whose generation has moved leaves the rest of
  its coordinate behind, and the whole coordinate has to be taken again.
  Holding is the question coverage answers, so the holding under judgement
  answers it in its own favour: the range it occupies reports the coordinate
  already covered and the re-acquisition is skipped. Only the generation
  judgement withdraws coverage — absent one, a holding stands, or every
  disagreeing supplier would order a refetch.


## Obtainability is the acquisition's answer

A resolver satisfying a read asks two questions, in order: do I hold this, and
may I fetch it.

The first is local. The second is not. "May I fetch it" is answered by the
canonical manifest and the reachable offers — `acquisition` — and by nothing
else. A resolver that answers it from a constant, a retention window or any
other local policy has put its own opinion where the only informed answer
belongs. The read does not fail there; it falls through to local production,
which for a coordinate below what the node holds has no inputs to work from.
The wrong answer therefore arrives as a value, not as an error.

A resolver may answer no to every coordinate, but only when no reachable
supplier offers any. That is a measurement. A constant is not.

This is what makes retention safe to narrow. A node holds a recent window and
fetches what it needs below it; holding is not reading. Take the fetch away and
the window stops being a retention policy and becomes a bound on correctness.

The window is measured from a tip that moves, so whether a range is inside it
is a standing question and not a fact settled when the range was declared. A
range admitted while it sat above the floor falls below it as the tip advances.
A node that asks only at admission leaves that declaration in place for ever —
a name it will never hold and will never fetch. The exit therefore has to be a
re-evaluation the node runs on its own clock, rather than an effect of whatever
step moved the floor: the step that moves the floor does not know which
declarations the move has stranded.

## Identity and location

Two different things are called a file's name, and an interface that does not
say which it takes leaves every caller to decide again.

| | What it is | Where it comes from | What it is for |
| --- | --- | --- | --- |
| **identity** | the basename: version, type and range | `fileKey` | keys, claims, votes, comparing two spellings of one file |
| **location** | the snap-dir-relative path | `RelPathForName`, `PathForName` | stat, open, download, seed, delete, the torrent's own name |

The rule between them: **a name determines its location.** `SubdirForName`
derives the layout from the name, which is what lets the identity travel on its
own — a manifest advertises `v2.1-accounts.403-404.v` with its kind beside it,
and the node that admits it knows where it goes.

What the layout reads matters. **A feature both trees share cannot decide
between them:** `.seg` and `.idx` occur in the execution tree and in the
consensus state tree alike, so a layout built from the extension places one of
them wrongly, and the location has to be carried alongside the name instead.
The type token does differ across the trees — the five execution and consensus
block types are lowercase and top level, the thirty-three consensus state types
are enumerated by the type registry — so reading the type makes the layout
total, with nothing moved and no name rewritten.

Two consequences, and both have cost a defect:

- **An identity used as a path must be placed first.** Every name downstream
  of an acquisition is joined to the snap dir — the on-disk check, the
  download request, the retire that follows — so one carried through
  unplaced stats, fetches and retires where the file never is.
- **A classifier must not require a location.** An identity carries no
  directory, so a check keyed on `history/` drops every supplier that spells
  the coordinate the other way, and a peer-fill branch keyed on it is
  unreachable however much a peer offers.
- **The axis comes off the same table as the location.** A name's numbers are
  a step range in the state tree and a block range outside it, and the layout
  already knows which tree it is. Read that from a registry of the types this
  build names instead and the readings disagree inside one tree: the types a
  build does not name are placed and unnamed at once — an optional domain, the
  standalone inverted indices, another build's domain — so each of their files
  acquires the other tree's coordinate.
- **Naming a type is not holding its files.** Whether a node archives an
  optional domain is its own configuration; whether a build names the type is
  a property of the name. A build that enumerates only the domains it expects
  to find leaves an optional one unnamed, and an unnamed type is refused
  rather than skipped — so the refusal lands on the configuration the
  optionality exists to permit. A sender's enumeration can also be narrower
  than the receiver's, so a receiver handed a file already sorted into a
  bucket re-derives the bucket from the name.

A total layout is what makes the identity a key: two files that share one
identity are placed in one tree, so they are the same file. Every boundary
that keys on a name places it first — the inventory, the ledger's vote, the
advertisement filter — and emits what it was given, so a decision is made on
the coordinate while the caller keeps the spelling it brought. While the layout
was partial they need not have been, and the tolerances built for that case —
a resolver that tries both layouts, an inventory that keeps a qualified
spelling and never trades it for a bare one — were holding the key together.
They are now belt alongside braces rather than the mechanism.

What remains is the split itself, and it is a separate change. Execution and
consensus block data share the top level; only consensus state is in a tree of
its own. Separating them moves files, and a file's location is its torrent's
own name, so a move rewrites the name, the infohash and the published binding.
A generation the merge ladder will rewrite anyway can be split at a version
boundary for free; the oldest fully-merged generations never re-merge, so they
need the alternate quorum for a breaking format change that `MAPPING.md`
records as absent.


## Extension disposition: four questions, not one flag

What a node decides about one type is four independent questions, and a single
boolean has been answering all of them at once.

| Question | What it decides |
|---|---|
| **produce** | build the files here rather than fetch them |
| **hold** | keep them, whether built here or fetched |
| **advertise** | offer them to peers |
| **read answer** | what a query gets when the type is not held |

The combinations that matter are the ones a single flag cannot express.
**Holding does not require producing** — a node fetches and serves a type it
never built, which is what lets it carry an extension whose contents it cannot
interpret. **Producing does not require advertising** — a node may build a type
for its own use and offer nothing, which covers both the private case and the
case where no grant authorises the offer.

Two constraints tie them together. **Advertising is a claim about holding**: an
offer of what the node does not hold is a signed statement no read can satisfy,
so the offer follows the holding and not the wish. And **an offer needs the
grant**, which comes from the capability path, so a node may hold a type it is
not entitled to advertise.

**Hold and advertise are separate horizons**, not one window read twice. A node
may keep depth for its own processing and offer only a recent part of it, so the
constraint above is range containment rather than a boolean implication: the
advertised window sits inside the held one. An offer reaching past the holding
has a depth its own issuer cannot answer. Deriving the offer from the holding is
a legal disposition — code that cannot tell the two apart is not wrong about any
coordinate, it just cannot express the subset case — and a consumer reading an
extension document sees the *advertise* window, never the hold window.

A window of depth `w` covers the `w` coordinates nearest the tip, so **a
private holding is an advertise horizon of zero**: held, readable here, offered
to nobody. That needs no state of its own, because zero is the least value the
offer window can take and it is inside any holding. It is also the reason the
encoding matters — read the other way, a horizon of zero would publish the tip.

**Deciding to publish later is then a configuration change, not a code change.**
Raising the offer window is the same online operation as raising the holding
one, and nothing about a type being private is compiled in. Raising it past the
holding is a request to hold that depth, not an error: under the archive model
a coordinate the node does not have is fetched.

**Produce is a window too.** An initializer builds deep history and a tip
maintainer builds barely any, and both are correct, so `produce` sits with the
other two rather than being a flag. What you build you hold, so `produce` is
inside `hold`; but `produce` and `advertise` do not bound each other in either
direction - a node may offer depth it fetched rather than built, which is the
carrier, and build depth it offers to nobody, which is the private initializer.

**Progress belongs to the type, not the file.** A per-file state says where one
file is in its import; how far a type has got toward the depth asked of it is a
different question, and counting files cannot answer it. A type nobody wants and
a type whose fill has delivered nothing yet both hold zero files, so a consumer
asking "is this usable yet" gets the same answer from both. And a type filled as
far as any supplier offers has stopped short of the depth asked without being
caught up - a consumer that cannot tell those apart waits forever for a depth
nobody holds. So the states are `idle`, `backfilling`, `caughtUp` and
`boundedBy`, recorded for the type.

**A derived namespace reads from another, and may read several.** One producer
can require more than one input, so what a namespace reads is a set and every
member of it is needed. Holding some of what a producer reads does not let it
run. The dependency graph therefore branches, and resolution is a conjunction
over what one producer reads.

The graph must be acyclic, or producibility is a question with no answer and the
walk that asks it does not return, so a cycle is refused where it is declared
rather than guarded at every use. Branching makes two shapes worth separating: a
cycle hidden down one branch is still a cycle and must be found whichever branch
it sits in, while a source reached by two paths is a diamond and is legal. A
check that records what it has seen without unwinding refuses the diamond too.

**Coverage travels with the producer, and a partial one cannot answer for a
whole range.** A producer that maps only part of what it emits may fill a range
the node merely reads, and may never fill one the node then claims, publishes or
attests as whole — producing part of a range and reporting all of it leaves the
data looking present and quietly short, which is the same defect as reporting an
unread catalogue as empty. The disjunction over a type's producers does not
rescue a set of partial ones: an offered range needs a whole producer or none of
them will do.

**A read names a source and the form it is needed in.** A map that runs as of a
past point reads that source's history; a map that runs on the state as it
stands reads its values. Holding one is not holding the other, so a node with
every block and every current value can still be unable to run a map over a past
range. A producer's requirement on **its own set** is a precondition and not an
edge, and which of the three it is decides what the producer can reach: nothing,
its own history, or **its own frontier** — and one that extends its frontier
cannot fill a hole below it, because standing at the bottom of the hole means
restoring the state the hole is.

**Every type in a namespace is required.** A namespace is held and offered
whole, so bringing one about means bringing about every type in it; a walk that
stops at the first type it can make reports an offer the node cannot honour.

**One run serves every type it emits, and writes only what is missing.** Types
wanting the same producer are satisfied by one run, because re-executing a range
yields every output of that pass and a loop that ran it per type would pay for
the same result several times. Sharing is per producer and never per request, so
types wanting different producers still need different runs. Sharing the run is
not sharing the write: a run emits outputs for types that already hold the range,
and those are left as they are — the work would be wasted, and nothing may
rewrite the bytes of a file another party holds open.

**Turning a namespace off is a sequence, not a flag.** Wiping a namespace and
refusing it are four acts, and their order is what keeps anyone else from seeing
a half-done one. The refusal is recorded in the datadir first, so a crash or a
restart cannot undo it and find the namespace back on over a range whose files
are already gone. The offer comes off next, so no peer is left holding a name
its supplier has dropped. The writing stops before the files go, so nothing
refills above a cut nothing can fill below — a gap below and contiguous above is
the shape the cut was undoing. Only then do the files go.

**A cut disowns a range; it does not put it up for fetching.** Removing a file
retracts the claim a local producer had on its name, which is what lets the set
leave flux, and that retraction says nothing about where the range comes back
from. Re-execution starts at the target and runs forward, so everything past it
the node produces: asking a peer for that range fetches what the node is about
to make, under a name whose bytes the rebuild will not reproduce. Only a range
the rebuild cannot reach — below the target, where nothing replays — is owed to
the network.

Which side of the boundary a coordinate falls on is a **standing** question, not
a disposition spent at the cut. Every offer arriving before the node's own
replay has reached the target asks about the same coordinates again, and the
narrowing a node applies to an offer is its retention policy — which a node
keeping everything does not have. So the boundary has to be asked where the
fetch is decided, and asked each time. It stops bounding once the node's own
production reaches the target: the range is the node's again, and what it still
needs is back to being the ordinary coverage question.

**Storage is local plus archive.** A node's storage has two halves. The archive
is the files: each carries a name, the name determines its bytes, and what one
node holds another can verify and fetch. The local half is the database: it
carries no names, nobody else can supply it, and an unwind over its range leaves
nothing to recover it but execution. The halves read alike and offer
differently, so a read answered from the local half satisfies a plan the node
runs for itself and refuses one whose result it will advertise — an offer the
node cannot honour from named, verifiable bytes is not an offer. Refusing the
local half outright would be the opposite mistake: it would stop a node
producing from its own database.

This is why coverage alone does not answer a history read. A history held only
in the database reports the end of the values files as its coverage start, so a
range above that end passes a coverage check with nothing behind it, and a
history read that finds no record answers from the latest state rather than
failing. The read has to be refused before the run, not discovered during it.

### A resolution that does not restore the range is no recourse

The recourse — core fails, optional narrows — is asked only where a range cannot
be reproduced at all. A plan that resolves is therefore taken as licence to cut
the file back and leave the range to the run, but a run that reproduces the
namespace somewhere the range is not restores nothing. For a core namespace that
reaches the narrowing the recourse refuses, without the recourse ever being
consulted: with no plan at all the node refuses and the range stands, while a
plan whose run cannot write it takes the range away. Only where the recourse was
going to narrow anyway do the two agree.

## Communicating the validation state

This carries **state, not meaning**. What validated means for a file is specific
to its type and its trust root, and is out of scope here - except for core files,
whose model is defined. What the mechanism owes everyone is that the state is
declared and travels with the offer, so that a consumer can act on it.

**Integrity** is the one check that is not type-specific: the bytes are the ones
the name binds. It is checkable by anyone, needs no understanding of the
contents, and is never negotiable. The content check is a separate step, and it
may default to doing nothing.

A consumer either **requires a declared vouching**, refusing anything nobody
vouched for, or it does not. That is the whole of the policy: what a consumer
does when it does not require one is its own business. The trade is requiring a
vouching versus being able to use storage nobody vouches for.

The capability namespace already separates these. `/snapshot/advertise` offers
bytes; `/snapshot/attest` vouches that they are right. A carrier holds the first
without the second.

> **An attestation must be declared, or it is hidden.**

An offer silent about the content check cannot be told from one that was
checked, so silence is refused exactly as an explicit refusal to vouch would be.
Reading an undeclared attestation as assent would let an unchecked file pass as
a checked one - the same move as reading `unreadable` as `absent`, on the
vouching axis rather than the availability one.

> **A grant and a supplier's window bound the offer, never the holding.**

Holding is a local decision, and neither an external authority nor a supplier's
retreat reaches it. **Revoking a grant takes the offer and not the holding**: the
node may no longer say it has the data, and it still has it. That needs no state
of its own, being the same transition as choosing to offer nothing - one driven
from outside, the other from configuration.

The same follows for a window that **moves while a consumer is filling**. A
supplier's floor bounds acquisition, not retention: a coordinate already held
stays held, and the floor only says what can still be fetched. So `boundedBy` is
not a terminal verdict - it reports where acquisition stops *now*, and a consumer
re-reads it rather than concluding the data is gone or re-requesting below it
forever.

## Accumulation decides whether produce can be windowed

The depth a type **outputs** and the depth of **input** it needs to get there are
different numbers, and backfilling may be needed to create initial state
irrespective of what is served. For a type computed from one range at a time they
coincide: build only the window you serve. For a type that accumulates, producing
anything at all needs the inputs from the start, so there is no tip-only producer
- the initial state has to be accumulated before anything can be maintained.

> **Whether a type accumulates has to be declared.**

The produce window alone does not say what producing costs: two types asked for
the same output need different inputs. So accumulation is a declared property of
the type, not something inferred from the window, and it is what says whether a
produce horizon can be honoured at all.

The containment `produce` inside `hold` is about the type's own **output** - the
files it holds. Its inputs are other types' files, under their own horizons, so
an accumulating type's need reaches through to its inputs at full depth.

> **A node's own disposition is never evidence about the chain.**

Whatever a node decides, a read of a type it does not hold answers `unreadable`.
Deciding not to hold something is a statement about this node; answering
`absent` turns it into a statement about the chain, which is the conversion the
contract forbids. This is the same rule as § Coverage, reached from the
configuration side rather than the reachability side — and it is the reason a
flag that stands for `produce` must not be read as if it answered the query.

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

## Holding a dependency is the cheap case of acquiring it

A producer's dependency is met by bringing it about, and a node that already
holds it has nothing to bring about. Locality decides what the step costs, never
whether the dependency can be met at all, so a requirement written as a question
about local holding refuses the ranges an offer would have answered. The set's
own history is therefore a read like any other; the only requirement that is
genuinely a precondition is the one no acquisition can satisfy, because standing
somewhere cannot be fetched.

Two consequences follow, and both had to be made explicit before the first one
was safe.

**The choice among a type's producers has to rank cost.** While the own-history
requirement was a question about local holding, it doubled as a cost signal: the
producer that already held what it needed won by being the only one able to run.
Once holding is one answer among several, taking the first producer that can run
takes whichever the table lists first — so the disjunction ranks what each
producer leaves to be brought about, counting a production as dearer than any
number of fetches.

**A read names the type, not only the namespace.** A namespace is held and
offered whole, so holding is a namespace question, but a producer rebuilding one
type from that type's own history asks a finer one. Answering it at namespace
granularity overstates what is there whenever the namespace carries a type whose
history is missing, and admits a producer whose source is not present.

Running in place is still a question for the producer and not for the plan: a
plan of one step may be a backfill that re-executes a range, which is not a map
running against what the node already has open.
