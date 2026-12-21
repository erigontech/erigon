# System properties

[`METADATA.md`](METADATA.md) says what each component owns and the invariant it
owes. That is the inside-out view, and `spec/lean` continues it: what a predicate
decides, proved per function.

This is the outside-in counterpart — what the system as a whole must guarantee,
without naming the component that guarantees it. It exists because the defects
that cost the most do not live inside a component. They live between two, and
nothing that reasons about one component at a time can state them.

These are the acceptance criteria the `spec/tla` modules discharge. Each property
names the entities a model must carry to express it, which is how the modelling
order is decided: a module exists because a property needs it, never because a
subsystem looked interesting.

## What everything is relative to

**The tip** — the chain head. It moves forward only.

**The markers derived from it** — the archive point and the prune point, each the
tip less a policy distance. Both inherit the tip's monotonicity: they advance as
it advances and never retreat. Retention is static configuration; the marker it
implies is not static, but it is monotone.

Every position the fleet shares therefore moves one way.

**Coverage** — what a node holds and can answer for. This is the only non-monotone
quantity in the system: it advances by syncing and retreats by unwinding, and it
is node-local.

An unwind is consequently not a position moving backward. It is a **gap** between
a node's coverage and the tip — the same state as a node syncing from genesis, a
consumer lagging, and a node restarting behind its last flush. One shape, four
causes.

Everything else derives from these: which files a node is expected to hold, which
it does hold, which namespaces it can answer for, which `(type, range)` instances
exist at all. An entity set is never a given.

Two of those sets move differently, and collapsing them is a mistake. The
**governed** set — what a node is expected to hold — loses entries only at the
bottom, as the prune point advances past them, so the tip's monotonicity makes
that a one-way exit. The **held** set is non-monotone, because an unwind removes
files the node is still expected to hold.

An unwind does not shrink what is governed. It shrinks what is held and leaves
the difference **owed**. That is the class a constant instance set cannot express:
not instances leaving, but instances becoming owed and absent while their
lifecycle is still in progress.

## The properties

### P1 — Every entry has an exit

Nothing the node begins waiting on waits for ever.

An entry is anything entering a managed state: a file entering the import
lifecycle, a `(type, range)` becoming visible, a namespace beginning teardown, a
name removed locally and awaiting refetch. An exit is finishing, being given up
on, **or the range it covers leaving the governed set**.

Where it comes from: a validator pause that never cleared and so held the first
manifest publish; a visibility entry with no exit; a name neither held nor
fetchable after a local removal.

Entities a model needs: at least two — the waiter and the thing waited on. A
single-entity model cannot see this, because the missing exit is always the
outer entity's.

Status: `FirstManifestPublish.GateAlwaysDecides` instantiates it for the
manifest against files. Every other entity is unclaimed.

### P2 — A read is answered, refused, or faulted, never answered wrongly

Unreadable faults. Absent refuses. A read the node cannot answer is never
answered with a plausible value instead.

A consequence worth stating separately: several empty sources merged still means
*I have not asked*, which is not *nothing exists*. The read/unread distinction
has to be carried, never inferred from a count.

Where it comes from: empty catalogues read as absent ones; a declared read whose
check was restated more loosely than the predicate it stood for; an archive level
answering "unreadable" as "absent".

Entities: the read, and the layers that answer it.

Status: mostly Lean (`Lookup.Answer` and the acquisition rules). What is owed in
TLA+ is the *ordering* — a read issued while a namespace is being torn down, or
during an unwind.

### P3 — What is offered can be honoured, or it is withdrawn first

An advertised range is servable from named, verified bytes, or the advertisement
comes off before the bytes do.

Withdrawal is ordered, not atomic: the refusal is recorded, then the offer comes
off, then the files go. Any other order leaves a window where the node is still
advertising what it can no longer serve.

A filter over an offer may only subtract from it. A value held out of a tally is
erased by any downstream filter that reads that tally, which turns a narrowing
into a withholding.

Where it comes from: a jagged range published; exclusion composed with
filter-by-exclusion; a file made visible before it was verified.

Entities: offer/manifest, file, archive.

Status: Lean has the teardown order (`Lookup.Teardown`) and the offer rules. No
model checks the ordering against interleavings.

### P4 — Holding is not reading

Retention bounds what a node **holds**. It never bounds what the node can
**answer for**. A node that does not hold a range answers by obtaining it, and
where it cannot, it escalates rather than answering from what it happens to have.

Holding is therefore the cheap case of obtaining, not a precondition for it.

Where it comes from: a rebuild that required its own history locally and so
refused every range an offer would have answered.

Entities: the prune point and coverage, the dependency, the offer.

Status: Lean carries the acquisition rules. The unwind path's use of them is not
modelled.

### P5 — An unwind leaves the frontier where the node says it is

After an unwind, interleaved with restarts and with the merge ladder running,
coverage ends where the node reports it ends, and the node claims no range it
cannot serve.

Where it comes from: an unwind cutting a canonical range whose name the merge
ladder then rebuilds from other pieces; a frontier lowered across three phases
with the real one after commit; a cache and an unwind that were never reconciled.

Entities: coverage against the tip, range, producer, offer — four, which makes this the hardest
to keep checkable. It almost certainly has to be split before it can be modelled,
and the split is itself a design decision.

Status: unclaimed. This is the property the soak is currently testing by brute
force.

### P6 — The governed set tracks the prune point, and a gap stays owed

Two halves, because the set has two edges.

At the bottom: when the prune point advances past an instance's range, that
instance reaches an exit and is not left stranded mid-lifecycle. The marker is
monotone, so this is a one-way exit — an instance that has left never returns.

At the top: when an unwind opens a gap, every range between the node's coverage
and the tip stays governed and stays owed. Nothing silently stops being expected
just because it stopped being held.

And the gap closes. An unwind is transitory — not a state the node settles in but
a perturbation it recovers from, by refilling what it owes until its coverage
reaches the fleet's tip again. That is the liveness half of the top edge, and it
has to be stated per range rather than against the tip itself: the tip advances
forever, so "coverage equals the tip" is a moving target no node ever holds for
long, while "every range that became owed is eventually held" is a property a
model can actually check.

Stated that way it also names our worst open defect exactly. When an unwind cuts
a canonical range and the merge ladder rebuilds that name from other pieces, the
name no longer determines its bytes, so the gap cannot be closed by fetching from
a peer. The defect *is* an unwind that was not transitory.

The second half is why the driver's reconciliation against disk skips entries
that are not yet local: an owed-but-not-held entry must survive a sweep, and
`TestSweep_KeepsDeclaredEntryNotYetOnDisk` pins exactly that. Under a model where
an unwind lowered the position, that skip looked like a missing exit; under this
one it is the correct behaviour, and the question it raised dissolves.

What remains open is the other edge: nothing yet establishes that an entry still
declared when the prune point rises past its range reaches an exit at all. The
prune point is also not a concept the code names — it exists as retention flags
and derived frontiers, not as a marker.

This composes with P1 rather than replacing it. "Every entry has an exit" has to
include exiting because the range fell below the floor, not only because the work
finished.

Entities: the tip, the prune point, coverage, and the file lifecycle.

Status: unclaimed, and the first candidate — it is small, both halves are
reachable from the unwind path, and the bottom edge has an open question.

## Deriving a module from a property

1. Pick the property.
2. Take the smallest entity set that can express it, and never fewer than two —
   a seam has to be in scope from the first module or the model cannot see the
   defect class.
3. Derive the instance set from the tip and the markers it implies. Do not
   declare it as a constant unless the property genuinely involves none of them.
4. Name the module for the entity whose states it carries and the question it
   answers. Not "lifecycle": a file has one, so does a namespace, a dependency, a
   `(type, range)` and the manifest, so the word names a shape and not a subject.

A module with no property above has nothing to answer, and will rot the way an
unexercised claim does.

## What this document is not

Not a list of component invariants — that is `METADATA.md`. Not a statement of
what a function decides — that is `spec/lean`. If a statement here can be settled
by reading one component, it belongs in one of those instead.
