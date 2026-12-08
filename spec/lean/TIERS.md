# The archive as a storage hierarchy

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
