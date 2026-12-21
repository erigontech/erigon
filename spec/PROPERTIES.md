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

## The two inputs everything is relative to

**Chain position** — the tip. It moves forward as the node syncs and *backward*
when it unwinds, so nothing derived from it is monotone.

**Retention policy** — the prune flags. Static configuration, but the frontier it
implies is computed against the moving position, so the frontier moves whenever
the position does.

Everything else is derived from these two: which files a node should hold, which
namespaces it can answer for, which `(type, range)` instances exist at all. An
entity set is never a given.

That is the most load-bearing sentence here. A model whose instance set is a
constant cannot express a whole class of our defects, because the class is
*instances arriving and leaving while their lifecycle is in progress*. Both
directions matter, and the backward one is the one that surprises: an unwind
removes ranges from the governed set that a node is part-way through importing.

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

Entities: retention and position, the dependency, the offer.

Status: Lean carries the acquisition rules. The unwind path's use of them is not
modelled.

### P5 — An unwind leaves the frontier where the node says it is

After an unwind, interleaved with restarts and with the merge ladder running,
coverage ends where the node reports it ends, and the node claims no range it
cannot serve.

Where it comes from: an unwind cutting a canonical range whose name the merge
ladder then rebuilds from other pieces; a frontier lowered across three phases
with the real one after commit; a cache and an unwind that were never reconciled.

Entities: position, range, producer, offer — four, which makes this the hardest
to keep checkable. It almost certainly has to be split before it can be modelled,
and the split is itself a design decision.

Status: unclaimed. This is the property the soak is currently testing by brute
force.

### P6 — The governed set tracks the position

When the position moves, in either direction, every instance whose range has left
the governed set reaches an exit, and nothing is left stranded mid-lifecycle.

Concretely: a file that is declared but not yet on disk when the retention
frontier rises past it, or when an unwind cuts the range it covers, must not stay
declared for ever.

This composes with P1 rather than replacing it. "Every entry has an exit" has to
include exiting because the range went away, not only because the work finished.

Where it comes from: the retention frontier is placed once and does not move when
an unwind lowers the node's position. Open and unanswered: the lifecycle driver's
reconciliation against disk skips entries that are not yet local, so an entry
whose range leaves the set while it is still declared is not dropped there, and
it is not established what else would drop it.

Entities: position, retention, and the file lifecycle.

Status: unclaimed, and the first candidate — it is small, it has a known open
question, and it is reachable from the unwind path.

## Deriving a module from a property

1. Pick the property.
2. Take the smallest entity set that can express it, and never fewer than two —
   a seam has to be in scope from the first module or the model cannot see the
   defect class.
3. Derive the instance set from position and retention. Do not declare it as a
   constant unless the property genuinely does not involve either.
4. Name the module for the entity whose states it carries and the question it
   answers. Not "lifecycle": a file has one, so does a namespace, a dependency, a
   `(type, range)` and the manifest, so the word names a shape and not a subject.

A module with no property above has nothing to answer, and will rot the way an
unexercised claim does.

## What this document is not

Not a list of component invariants — that is `METADATA.md`. Not a statement of
what a function decides — that is `spec/lean`. If a statement here can be settled
by reading one component, it belongs in one of those instead.
