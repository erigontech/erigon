# Simulator and node tracing — artefact 4

The fourth artefact: an observable event trace, so a running node can be shown
to match the operational spec, or not. Two pieces, per the shape agreed
2026-12-08 — **a simulator** that executes the model, and **tracing in the
node** that emits the same events.

**Model:** [`spec/lean/`](../../spec/lean/) — 27 theorems, 0 `sorry`.
**Requirements:** `20261112-snapshot-set-lifecycle-spec.md` (R1–R9).
**Gap analysis:** `20261208-archival-spec-conformance-and-plan.md`.

## The schema is already written

`Archival/Ownership.lean` defines it, so the trace does not need a vocabulary
of its own:

| | |
|---|---|
| `Step` | `establish` `add` `publish` `retire` `invalidate` `finish` `opened` `closed` `rewrite` |
| `Actor` | `builder` `downloader` `merger` `validator` |
| `Member` | `primary` `accessor` `metainfo` |
| `SetState` | `absent` `establishing(by,gen)` `complete(gen)` `destroying(by,gen)` |

An event is a `Step` with its coordinate, and the checker is the model's step
relation: a trace is legal iff every step is admitted from the state the prefix
leaves. A violation localises to the first illegal step rather than to the
crash that follows it.

## What is decidable now, and what is not

| layer | status |
|---|---|
| ownership, single actor per verb, no builder-establish of a published range | **decidable now** - needs no concept the code lacks |
| R7/R8 generation binding - no rewrite under a reader, a reader pinned to what it opened | **blocked on the node**: `opened`/`closed`/`rewrite` carry `Gen` and there is no per-file generation identity to emit |
| quorum and roster | **blocked on the spec**: promotion is measured against a denominator that is discovered, not agreed, so the model cannot say what should have happened. Events are traceable; a verdict is not |

The middle row is the valuable one - it is the requirement 2026-12-08's panic
violated - and it is the one the lifecycle log cannot express today, because the
line never says which generation of a primary an accessor was built from.

## Node tracing

The state names already exist in `node/components/storage`: `Indexed`,
`Complete`, `Retired`, `Closed`, `Published`, `Opened`, `Established`. What is
missing is structured emission - they appear as states and log text, not as
events with a coordinate, an actor and a generation.

1. **Emit a per-file generation identity.** Without it the highest-value
   requirements stay undecidable. `db/state` has the notion implicitly
   ("mis-pinned a superseded generation"); `genID` in the downloader is a
   manifest generation and is not this.
2. **Emit the six Gen-free steps** from the places that already own them, so
   the ownership rules can be checked against a real run before the generation
   work lands.
3. **Keep the trace a first-class output**, not parsed log text. The soak's
   `SPEC_FATAL_PATTERNS` greps a log, which is the thin version of this and
   should be replaced by it, not extended.

## Simulator

Executes the step relation outside the node:

- **decide** a trace from a real run: legal, or first illegal step with the
  state it was attempted from;
- **generate** traces to test the checker itself, including ones the model
  forbids, so a checker that accepts everything is caught;
- **explore** interleavings of two producers over one coordinate - the case
  that produced the deferral ring, and the kind a test does not reach.

The model is Lean and the checker will be Go, so the step relation exists
twice. That duplication is the soundness risk named in `SOUNDNESS.md`: the
checker must be shown to admit exactly what the model admits, or a green trace
means nothing. Generated traces from the model, replayed through the Go
checker, are how that is kept honest.

## The static half

Conformance has a second family that needs no trace: the manifest entry against
the file's own contents - era from the first byte, compression from the header,
the name's range against the word and empty-word counts, the root recomputed,
an accessor rebuilt from its primary and salt. Defined with its costs and
limits in `20261205-snapshot-distribution-and-manifest.md` §9.1.

It is worth doing first. The cheap rows are O(1) header reads needing no
agreement beyond the entry, so they can run on every file at startup today,
while the trace needs emission that does not exist yet. The two are
complementary: this one says a stored artefact does not match its claim, the
trace says a sequence of operations was not permitted.

## Sequencing

0. The §9.1 checks that are O(1) per file - they run today and need nothing new.
1. Emit the six Gen-free steps; stand up the Go checker; run it over a soak leg.
2. Add the generation identity; extend to `opened`/`closed`/`rewrite`; R7/R8
   become decidable.
3. Outer layer last - it needs the agreed-roster decision first, which is a
   spec question already recorded in `spec/lean/README.md`.

Deployment-time format concerns are not part of this:
[20261208-format-compatibility-deployment-plan.md](20261208-format-compatibility-deployment-plan.md).
