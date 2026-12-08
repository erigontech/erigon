# Tiers, caching, and what state is

The local tier is a cache of the archive, transitions run both ways, and state
is a value at a point rather than a record. Builds on [LOOKUP.md](LOOKUP.md).

`retire` and `prune` are named for what one implementation does to its
database. In tier terms they are ordinary: a **hot to colder transition**, and
the freeing of the hot tier once the colder one holds the data. Saying it that
way is what makes the spec implementation-independent — another client has no
`BlockRetire` and no MDBX, but it has tiers.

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
