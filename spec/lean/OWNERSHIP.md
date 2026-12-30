# Who owns a coordinate

`20261112-snapshot-set-lifecycle-spec.md` says each verb belongs to exactly one
kind of actor (R9), and lists both the builder and the downloader against
establish. It does not say which of the two owns a given coordinate at a given
moment, nor what the other must do when it does not. This document answers that
one question. `Archival/Ownership.lean` states it formally.

## A published name is the downloader's

A name is a claim about bytes. Once the swarm has agreed which bytes a name
carries, a producer writing that name locally does not add a copy — it answers a
settled question a second time, with a different answer. The two copies are not
interchangeable: an accessor's offsets mean nothing against bytes it was not
built from, so whichever lands second sits beside the other's accessor and the
set reads as corrupt rather than as duplicated.

So ownership is not a race won by whoever runs first, and not a property of an
actor. It is a function of the manifest:

> A coordinate the manifest publishes is the downloader's. Everything else is
> the builder's.

Being a function, it is total and single valued. That is the property three
guards settling it one at a time did not have: each waited on another until a
coordinate was left to nobody.

## Publication, not a transfer

The question a producer asks is whether the name is **published**, not whether a
fetch is currently running. A live transfer is one way a published name reaches
the disk, and the weaker question has two failure modes, both seen:

- A fetch that has not started yet, or that was dropped and is being retried,
  answers *no* — and the builder takes the coordinate on a technicality.
- A fetch that fails permanently answers *no* forever, which converts an
  unavailable file into a licence to produce a conflicting one.

Publication does not move while a fetch starts, stalls or is retried, which is
what makes it the right question.

## Deferring is not refusing

If the owner of a coordinate does not establish it, nobody may. No other actor
steps in on its behalf, so a published range nobody serves stalls the producers
behind it. That cost is inherent to single ownership rather than to being
published, and it is accepted deliberately: a stall is recoverable by delivering
the file, and two answers under one name are not.

## A member may not be rewritten under a reader

Ownership says who may establish a set. It does not by itself say when the
bytes of a member already on disk may change, and R7 answers that: nothing may
rewrite a member anything holds open, and a peer serving the file counts as
holding it.

The two rules meet at the same failure. A local rebuild of a published name is
refused because the name is the downloader's; a rebuild of a name this node is
serving is refused because a reader holds it. An accessor built from one
generation and a primary from another is the same corruption either way, so the
refusal is worth stating twice rather than inferring one from the other.

## A data file with no metainfo is stranded

The metainfo sidecar is not an optimisation beside the data; it is the member
that makes the data reachable. A manifest is built by scanning metainfo, so a
primary whose sidecar is absent is advertised by nothing — no peer can be told
where to fetch it, and nothing will ever ask.

Such a coordinate can go neither forward nor back. Publication needs every
declared member, so the set cannot become readable; destruction ends only when
no member survives, so the set cannot become absent either. The one state in
which the gap is legal is establishing, where the sidecar is still on its way
and `add` can close it. Anywhere else the bytes occupy disk permanently while
serving no reader.

This bounds the order of a destruction as much as of a build. A set is taken
apart primary-first or not at all: removing the sidecar first leaves exactly
the stranded shape above, and the remaining data file is no longer even
nameable by the step that would have removed it.

## A claim outlives the ownership it was taken under

Removing a file locally claims it: the remover is saying a local producer will
put it back. The claim is what keeps a peer's copy from being fetched over bytes
that are still being written.

Ownership, though, is a function of what the manifest publishes, and the
manifest moves. A range removed while it was the builder's can be published
before the rebuild runs, and the claim then names an actor that is no longer
entitled to deliver it. The owner cannot take over, because beginning a set
requires it to be absent and a claim is not absent. Neither side can act: the
set is owed by an actor holding no claim and claimed by one that will not act.
That is the deferral ring, arrived at from the other direction.

The way out is for the claim to be retracted, and the actor that removed the
files is the one that can do it — retraction is available exactly while no
member is left on disk, which is the state a removal leaves behind. So a removal
owes one of two things: the rebuild it promised, or the retraction that lets
somebody else deliver. Leaving the claim standing is the third option, and it is
the one that strands the range.

## A cut takes a coordinate back from the publisher

Retraction is the way out of the ring, and there is a range where it is the
wrong way out. A node that unwinds cuts below a range the swarm still publishes,
and the publisher's copy of that range carries the content the cut removed.
Retracting the claim there lets a supplier deliver, and what it delivers undoes
the unwind: the node re-executes over state it had just discarded and can never
match the root.

So ownership is not a function of publication alone. Publication says who serves
a name; whose the name is at a node that has rejected the content under it is a
separate question, and the cut answers it. A range the cut reached is the
builder's, published or not. A range the cut did not reach is the publisher's as
before — the cut takes back what it reached and nothing else.

The rebuild ends at a name the swarm also publishes, and reproducing a name is
not reproducing its bytes. Completeness does not settle it: being whole is a
fact about the disk, and which bytes the name stands for is the ledger's, so
where the ledger has bound the coordinate to another hash this node's own
binding cannot be canonical. The file is held and read, not offered — the
disposition the model already allows. A clean rebuild reproduces the agreed
bytes, so a disagreement is a defect in producing them and is reported by name
rather than absorbed.

A removal therefore owes the rebuild it promised wherever the cut reached the
range, and retraction is not available to it as a shortcut. What the rebuild
cannot deliver is a gap, which is a thing a reader can be told about; what a
supplier delivers in its place is wrong content under an agreed name, which is
not.

## Where it is enforced

Every producer that writes a set under a name asks the question before
collating, and defers by reporting the step as not yet ready — the same answer
its loops already wait on when a step is incomplete. A producer that asks only
whether a transfer is registered is asking the weaker question above.
