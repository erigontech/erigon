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

## Where it is enforced

Every producer that writes a set under a name asks the question before
collating, and defers by reporting the step as not yet ready — the same answer
its loops already wait on when a step is incomplete. A producer that asks only
whether a transfer is registered is asking the weaker question above.
