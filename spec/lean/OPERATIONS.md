# Long operations

What happens when a caller asks for work that outlives its request.
`Rpc/LongOperation.lean` is the formal half; this is the description it was
written against.

This is the first spec for anything under `rpc/`. It covers one thing — the
protocol between a caller and a node for an operation that takes longer than a
connection — and not the RPC surface in general.

## The problem

`debug_setHead` can run for half an hour. A deep unwind walks history, trims
snapshots, re-anchors commitment and regenerates boundary steps, and the
commitment fold alone has taken 26 minutes on a soak target 170,000 blocks
back. No HTTP request survives that reliably, and the server's own write
deadline does not either.

So the work cannot belong to the request. The node owns it; the caller owns
only its interest in the answer. Everything else here follows from that split.

## Why a connection is not interest

The obvious design is to hold the connection open and treat its liveness as the
caller's. It does not work in either direction.

A client that gives up drops the socket without saying so, and a client that is
merely slow looks the same from the node. Reading interest off the connection
therefore either keeps work for callers that stopped caring — zombies, one per
abandoned request, each holding the resources an unwind needs — or drops work
for callers that are still waiting.

Interest has to be **asserted**, and the assertion has to **expire**. A caller
asserts it by asking again under a name it chose; it expires if the caller
stops.

## The two bounds are not independent

A caller states two things: how long it will wait for the answer on this
connection, and how long the node should hold the operation without hearing
from it again.

These look like separate knobs and are not. The wait ends with the node telling
the caller to ask again. If the lease has lapsed by then, the node drops the
work in the gap between promising it and being asked for it — the caller does
everything right and still loses the unwind. **The wait is a floor on the
lease.** A lease at or below it is raised clear rather than honoured as stated.

This is the general form of a bound relationship that has cost this project
several soak cycles in other places: a watchdog must be slower than the thing it
watches, and a server deadline must outlast the client's. Stating it once, here,
is cheaper than rediscovering it per call site.

## A name is what makes an operation askable

An operation the caller did not name cannot be asked about again. Nothing can
renew its lease, because renewal happens by name. For such an operation the
connection really is the only sign of interest there is, so it gets the
connection's liveness: the caller goes away, the work stops.

That is not a second policy. It is the same rule — liveness follows from
whether the caller can name the thing — reading out differently in the two
cases.

It also fixes what to do with a lease declared on an unnamed operation. It is a
promise to renew that the caller has no way to keep. Honouring it would hold
work nobody can claim; ignoring it would drop work the caller believes is held.
Both are worse than saying so, so it is **refused**.

## A name is one operation

The point of the name is that asking again reaches the *same* operation. A name
that could start a second one makes a retry indistinguishable from a duplicate
request, which for an unwind means two unwinds. So an occupied name returns its
operation, and a name already carrying different work is refused rather than
reused.

## Three dispositions, and an answer is not a lease

An operation is held, dropped, or answered.

Held while its lease stands. Dropped when the lease lapses with no answer, or
when a finished one's answer has aged out. Answered while there is a result to
collect.

Once there is an answer the lease stops mattering, and that is deliberate: the
caller whose reply was lost is exactly the caller that stopped renewing. A
finished operation is held for a retention window instead, long enough for a
caller that missed its reply to come back for it.

## Cancellation has to be safe for this to work

A lease that expires cancels work in flight, so the operation must be
cancellable without leaving the datadir in a state nobody can recover. For
`setHead` it is: every irreversible filesystem change is staged and applied
after the transaction commits, and a failed commit drops the staged operations,
so an unwind cancelled before that point leaves the datadir unchanged and
retriable.

A long operation that could not be abandoned safely would need a different
answer to this problem, and would not get a lease.

## What is modelled and what is not

Modelled: the lease floor, where liveness is read from, admissibility of the
caller's terms, the three dispositions, and that a name denotes one operation.

Not modelled: the transport, authentication, how a caller discovers the
operation id, and what any particular operation does. The spec says what the
node owes a caller about work in flight, not what the work is.
