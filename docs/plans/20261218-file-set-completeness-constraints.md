# File-set completeness: constraints, invariants and a fuzz harness

Model: [`spec/lean/Storage/Coordinates.lean`](../../spec/lean/Storage/Coordinates.lean),
[`COORDINATES.md`](../../spec/lean/COORDINATES.md).

Revises the dependency bound declared in `50e96bc7aa` and the frontier rule
added in `9d23a67a14`.

Each phase builds, tests and lints on its own. A–C are ordered by dependency: A
defines what B asserts, and B must be green before C changes a write path. D is
a design call and does not block A–C.

## What this is for

Seven of the last defects on this branch are one shape: **half-open interval
arithmetic on a single axis carrying three namings** — txNum, step, block.

| Defect | The overrun |
|---|---|
| `9d23a67a14` | containment tested the wrong endpoint of a span |
| `6909db1ada` | a boundary txNum belongs to the step below |
| `52cba8a1a6` | a file coordinate landing inside a block |
| DB cursor stamp | a step's first txNum where its last was needed |
| `785a18f580` | a max over a wrongly-typed set |
| v4 coord invariant | three representations of one number that must agree |

Each was found by a soak leg hours after the write that caused it, because the
symptom surfaces several layers from the cause: a missing accessor hides a span,
the hidden span becomes a coverage gap, the gap becomes `holed`, `holed` freezes
the head. The gate that finally speaks blames the wrong thing.

Three facts about the model let that happen.

- **No structure carries its own constraint.** `Hierarchy` documents
  `mergedEnd ≤ filesEnd` in a comment with no field. `Span` has no
  `start < end`, so `a_tail_must_be_anchored_at_the_frontier_not_the_step_start`
  takes well-formedness as a hypothesis instead of getting it from the type.
- **The model constrains the reader and trusts the writer.** `fileset`'s package
  header states "regen does not produce overlapping ranges" as an assumption,
  and `historyRetireDestPaths` — its sole guarantor — is what broke it.
- **A range question is answered by a non-range predicate.** A `Read` carries no
  coordinate, so the resolver asks only whether a source is held, and the rule it
  claims, `a_derived_namespace_cannot_be_produced_past_its_source`, cannot express
  "past". A second, unwired restatement of the same walk (`Producible`) asked it
  the same way and is deleted in D.

## Completeness is three predicates

All three are pure functions of a file set plus declarations that already exist.
None needs execution, MDBX or a running node.

| Predicate | Quantifies over | Declaration | Today |
|---|---|---|---|
| **Span** | spans of one type tile `[0, frontier)` | — | checked at read by `coverageEnd`; never at write. `fileset.CullPlan` culls past-tip and proper-subset only, so a *partial* overlap passes both predicates |
| **Type** | every constituent of a span exists | `statecfg.Accessors` | per item, and `checkForVisibility` hides an incomplete item rather than naming the missing constituent |
| **Dependency** | a derived namespace's range ⊆ its sources' ranges | `namespaceSources` | the predicate is boolean, so the question is unaskable |

## A — the constraints — **done** (`bf48bbc754`)

Lean only. No Go changes, no behaviour change.

### A1 — structures carry their invariants

Give `Span` a well-formedness field (`start < end`) and `Hierarchy` the
`mergedEnd ≤ filesEnd` it documents. Rewrite
`a_tail_must_be_anchored_at_the_frontier_not_the_step_start` to draw
well-formedness from the structure rather than take it as a hypothesis.

Constraint: no Mathlib. `omega` is blind through an `abbrev` and through `ite`,
so structure fields stay `Nat` and the role goes in the doc comment.

### A2 — span completeness

`tiles : List Span → Coverage → Bool` — the spans, sorted, meet end-to-start
with no gap and no overlap, and reach the frontier. Prove:

- `a_partial_overlap_is_neither_past_tip_nor_a_proper_subset` — the shape
  `CullPlan` cannot see, stated so the gap is a fact of the model rather than a
  comment in the package that assumes it away.
- `an_anchored_tail_preserves_tiling` — the producer rule of `9d23a67a14`
  preserves `tiles`; the step-anchored one does not.

### A3 — type completeness

A span is complete for a type when the set holds its data file and one file per
declared constituent. Prove:

- `an_incomplete_span_is_not_an_absent_one` — the companion to
  *never turn unreadable into absent*. Hiding an incomplete span yields a set
  that fails `tiles`, so the reported cause is a gap and the real one is a
  missing constituent.

### A4 — dependency completeness

Lift the source bound from presence to coverage: a derived namespace may claim
`[a, b)` only where every namespace it reads covers `[a, b)`. Prove:

- `a_derived_range_is_bounded_by_every_source` — all sources, not any.
- `releasing_a_source_strands_what_reads_it` — lowering a source's coverage
  below a derived claim leaves that claim unfillable, which is the retention
  rule approached from the coverage side.

Keep the existing acyclicity results; they are sound and A4 builds on them.

### Verification

`lake build Storage` green. `go test ./spec/...` green after
`spectrace -retest -record`, then `-godoc`, `-todo`, `-assert`. The ratchet must
not lose a claim: rule count rises, claimed count rises, backlog does not grow
by more than the rules A adds without a Go site yet. Rules left unclaimed in
this phase are listed in **TODO** below and handed on as requirements, not
carried as work owed.

## B — the pure operation model and the fuzz harness — **done**

`db/snapshotsync/fileset` is already dependency-free over `Range{From, To}`.
Phase B builds the state machine beside it and fuzzes it.

### B1 — operations as pure transitions

A span set per type, and four transitions: `collate(step)`, `unwind(txNum)`,
`merge(range)`, `prune(floor)`. `collate` and `unwind` must be able to emit
**both** regen shapes — the step-anchored narrow span and the **wide** span that
covers several steps and ends mid-step. The wide shape is what the real
producers emit and what every consumer predicate was written without; a model
that cannot produce it cannot find `9d23a67a14`.

### B2 — the three assertions

After every transition, assert span, type and dependency completeness, stated as
in A so the proved statement and the checked one are the same statement.

### B3 — fuzz targets

`FuzzFileSetCompleteness` over a generated operation sequence, plus seeds for
each defect in the table above. Contrast `Fuzz_AggregatorV3_Merge`, which builds
a real DB, aggregator and 1000 txs — the reason this class only ever appears in
a four-hour soak leg.

### Verification

Each seed reproduces its defect against the pre-fix predicate and passes against
the post-fix one. `9d23a67a14`'s sequence is roughly six operations: collate to
a step boundary, unwind to a mid-step txNum, regen wide, collate the next step.
A fuzzer finds that in seconds; the soak took two runs and about six hours.

### What B found

The fuzzer finds the defect in **0.04s**, during baseline coverage, before it
generates an input of its own. Driven with the rule in force it survived 924,038
executions over 125 corpus entries with no violation.

Two of the model's own transitions were wrong before the invariant held, and both
are statements about the producers worth keeping: an unwind landing inside the
first span must leave that span's cut remainder rather than dropping it, and a
merge names the extent of what it absorbed rather than the range it was asked
for — a merge combines files that exist and cannot declare coverage past them.

The overlap period the three predicates did not cover is in A as well now:
`lagsBehind` and `staleAgainstHeld`, with
`a_lagging_set_is_complete_against_its_own_frontier` and
`an_unheld_span_may_not_supersede_a_held_one`. Both cull sites are local-only
today, so the rules are stated ahead of the call site that will inherit them.

## B2a — visibility as a transition

Retrieval delivers an entity's files in whatever order peers supply them, so the
index ladder can land behind or ahead of the values ladder for the same range.
The soak found this as a panic: a downloaded `.ef` for a range the values already
covered was registered before its accessor existed, the frontier fell to that
file's start, and the StateCache guard refused the correction — inside
`BuildMissedIndices`, the pass that was resolving it.

**Done.** A lowering is reported to the holder of the monotone assumption, which
drops what it has above the new end, and the assert remains only for a holder
nothing can reach.

**Tried and reverted.** Recording the exit per file (`FilesItem.exited`) and
having `lowerRetired` count only exited ranges. It is wrong: `lowerRetired`
already caps at the **start** of the arriving file, which is where the list's
coverage ends, so the in-flight range is credited with nothing already. Skipping
the cap instead lets a list claim coverage above the point it can answer, and
`TestVisibleFilesAligned_AnUnreadableListStopsAtThatFilesStart` argues that case
directly — on a node whose only history above the frontier is the file that just
landed, every read until the build finishes would answer as if the chain had
none.

**The real cause, measured.** Before its first file arrives an enabled list holds
none, and `dirtyFilesEndTxNumMinimax` passes over a list with no files. A list
holding nothing and a list holding one unreadable file answer a reader the same —
nothing — yet their reach differs, so the ceiling moves on the arrival while
coverage stays put.

An earlier reading of this called the exemption the defect and the two
derivations one question answered twice, to be folded onto "what does this list
cover, and why does it stop". **That is wrong, and removing the exemption shows
it:** the ceiling collapses to zero wherever one enabled list is unpopulated, and
the whole visibility contract reads as an empty node. The exemption is what lets
a partly populated set be read at all.

The two answer separate questions: a ceiling bounds the files a view considers,
and coverage is derived per list underneath it. So the ceiling bounds no range
and this is **not** a second instance of
`Coordinates.presence_does_not_bound_a_range`, whose one live instance is
`OwnHistory`, fixed in D. `Coordinates.a_ceiling_is_not_a_coverage_claim` records
the separation, and with it the frontier is not monotone across a list's first
arrival — which is why the landed fix reports the lowering rather than forbidding
it, and is the design rather than a stopgap.

**Still owed.** `Coordinates.Retrieval` and `Coordinates.entered` remain
unclaimed: no per-range record says the whole constituent set was asked for, so
**an entry that never exits is indistinguishable from a range nobody asked
about**. That is the detection the transition was supposed to buy, and it needs
the ask recorded where the visibility decision can see it — the same shape as
D's signature change, and a candidate to do with it.

## C — naming the cause in the running code — done

### C1 — name a malformed span at the write site — done

`DirtyFiles.replace` is the one choke point every producer passes through,
collate and merge alike, so the check sits there rather than at six call sites.
It needed a rule of its own: the existing
`a_partial_overlap_is_neither_past_tip_nor_a_proper_subset` states the hole from
the reader's side, and the producer obligation is
`a_staggered_pair_is_not_comparable` over `comparable` — what a set may hold at
once is disjoint spans or nested ones, and the staggered pair is exactly what
that leaves out.

It reports always and panics under `ERIGON_ASSERT`, because the soak does not
set that variable and a check only the variable arms would get no exposure at
all. The first shape took `df.Items()` per publish and cost the package 60% of
its test time; `fileset.Staggered` as a pair predicate the caller scans with
costs nothing measurable.

### C2 — report the constituent, not the gap — already held

`visibilityRefusal` already answers with the constituent (`btindex not opened`,
`recsplit index not opened`, `existence filter not opened`) and `gapReport`
already prints it per refused file. The soak's own leg-M line is the evidence:
`coverage stops at 0 while files reach 159375000; v3.1-accounts.407-408.ef:
recsplit index not opened`. Nothing was owed here.

### Verification

`TestStaggeredAgainst_NamesThePairNoReaderRuleRemoves` over the four shapes a
set may hold and the two it may not, and
`TestReplace_NamesASpanPublishedAcrossAHeldOne` that the production path trips
on the staggered one and not on the others. No soak needed; C is observability
over predicates B has already proved.

**Follow-up handed out:** the soak leaves `ERIGON_ASSERT` unset, so every
`dbg.AssertEnabled` check in the tree is inert there. Whether the soak should arm
it is a campaign decision, not this plan's.

## D — from presence to coverage — done, bar the bound

**The rule needed no respec.** `Archival/Lookup.lean` already models coverage:
`Covers := Section -> Nat -> Bool` asks whether a source is held *at a
coordinate*, and `a_derived_namespace_cannot_be_produced_past_its_source` is
stated over it. Only the Go side is looser, so this was never a spec gap.

**And the coordinate is already bound in production.** `unwindConditions(probe,
lastTxNum)` closes over `target`, and its callbacks compare against it — the
resolver's range-free `Read` never mattered, because each `Conditions` value
*is* the conditions at one target.

**What was actually wrong, and is fixed.** `OwnHistory` asked only
`HistoryCoverageStart(d) <= target`: that history *starts* below the target,
never that anything holds it *at* the target. The residency closure beside it,
through `RequireStateHistory`, asked both halves. Two tests of one question in
one constructor, and the looser one gated the regen decision — so a producer
could be admitted to read a range nothing behind it could serve. `OwnHistory`
now calls the check that already existed rather than restating it, and
`Coordinates.presence_does_not_bound_a_range` is claimed there (outstanding 81
to 80).

One subtlety the fix had to respect: the upper half cannot be asked per domain.
A domain with no change in the range records nothing and is still intact, so
absence of a record is not absence of history — the question belongs to the set.

**The namespace-level half, and where it stopped.** `Producible(ns, holds
func(string) bool)` was a second walk of the same dependency graph as
`resolveReads`, asking presence the same range-free way and reached by **no
production caller**. It is deleted, and the five producibility rules now sit on
`resolveReads`, which does run — one site, the wired one. What the deletion does
not buy is the bound: `Conditions` gaining a coverage end per namespace is still
what would let the resolver refuse a derived namespace past its sources, and the
blocker found while doing this is that there is nothing to attach the answer to.
Of the three horizons on a `Disposition`, only `Advertise` is ever consulted;
`Produce` is written to `NoHorizon` and never read, and `Hold` is never read
either. A bound needs a decision that reads it first.

What did land on the reader side is `WithReaders`: a disable now takes whatever
declares the disabled namespace as a source, so the node cannot keep files it
can no longer rebuild, and `requireCoreReadsCoreOnly` refuses at init a core
namespace declaring an optional source, since turning a core reader off is not a
state it can be in. Today's declaration has no derived extension, so the closure
is the identity on it — it is the rule wired at the one place a release happens,
not a live edge yet.

**Needs a soak.** This makes the unwind path strictly stricter: a shape that
regenerated in place may now be cut back and refilled.

## TODO — rules this plan states but does not claim

Per the standing rule that an unclaimed rule is a requirement to hand out, not
work owed:

- `a_derived_range_is_bounded_by_every_source` and
  `releasing_a_source_strands_what_reads_it` are claimed in D, on `resolveReads`
  and on the disable closure. The bound itself is still owed, and waits on a
  horizon somebody reads.
- `an_incomplete_span_is_not_an_absent_one` is claimed on `visibilityRefusal`,
  which already answered with the constituent; C2 found the behaviour held and
  left the claim off, so the rule sat in the backlog saying otherwise.
- The txNum axis is untyped in Go — `kv.Step` is a type, txNum is bare `uint64`,
  and `db/state` alone holds 22 hand-rolled multiply/divide sites. Typing it is
  a mass rename across a surface main is also busy in, so it is out of scope
  here and belongs with the next top-up from main.

## Not in scope

- The soak campaign itself; A–C need no soak exposure.
- `V4PairForStep` and `V4FilesForStep`, which carry the same "starts at this
  step" test that `9d23a67a14` removed from the frontier helper. Neither is
  reached by that defect — `V4PairForStep` has no production callers and
  `V4FilesForStep` is bypassed on the tail path — so they are a follow-up, and
  B will say whether either is reachable at all.
