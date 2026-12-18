# Coordinates: steps, txNums, and the handover

The archival documents talk about spans and boundaries without saying what a
boundary is. `Storage/Coordinates.lean` says: a boundary is a **txNum**, and
files are named and sized in **steps** of `stepSize` txNums. Both spellings
describe the same sequence, and the conversions between them are arithmetic that
every call site re-derives for itself.

This model sits **below** the archive rather than inside it. It states the
coordinate arithmetic and the handover rule that storage owes the archive;
`Availability`, `Retention` and `Reclamation` all express their spans in these
terms and none of them defines them.

`spec/METADATA.md` holds the storage and execution **requirements** — which
component computes each piece of metadata and which invariant it owes. This is
the first part of that area to get formal rules, and it is deliberately narrow:
the coordinate system, not the policy that uses it.

## Two spellings of one boundary

A txNum is a position in the global sequence. A step is `stepSize` consecutive
txNums, and it is the unit a file is named in — so almost every decision in the
code reaches for a step, while the thing being decided is a txNum.

Four conversions carry the whole relationship, and the code has all four:

| Spelling | Lean | Go |
|---|---|---|
| which step holds a txNum | `stepOf` | `kv.Step(txNum / stepSize)` |
| a step's first txNum | `firstTxNum` | `Step.ToTxNum`, `firstTxNumOfStep` |
| a step's last txNum | `lastTxNum` | `Step.LastTxNum`, `lastTxNumOfStep` |
| the last txNum a coverage end answers for | `lastCovered` | `end - 1` |

Two pairs, each with two members that differ by one step or one txNum. Every
defect in this area so far has been one member of a pair standing in for the
other.

## The four depths are the setHead modes

A node holds the same sequence at four depths. Which one a coordinate lands in
is already named: it is the **mode A/B/C/D taxonomy** the soak legs are built
from, and `integration regime-depths` computes the thresholds that cut the
regions — regime N is mode N.

| Mode | Where the target lands | What an unwind does to the files |
|---|---|---|
| A | at or above the retained-changeset floor | nothing is unwound |
| B | below that floor, above the files frontier | the writable store alone answers there, so no file is touched |
| C | inside a per-step file, one step wide | the straddler regenerates in place and takes a mid-step name |
| D | inside a merged, multi-step file | split emit: an aligned wide file plus a stub for the head step's remainder |

The modes are not four code paths that happen to exist. They are the four
regions the thresholds cut, which is why the taxonomy is the right vocabulary
here and a second one would be a second vocabulary for one question.

The split that matters to this model: **A and B move no coverage; C and D move
it to a coordinate that is not step-aligned.** `modes_a_and_b_leave_coverage_alone`
and `modes_c_and_d_cut_coverage_into_a_step` are those two statements.

## The handover is per txNum, the names are per step

A coverage end `e` divides the sequence. Published files answer `[0, e)`; the
writable store answers `[e, ∞)`. `the_handover_is_total_and_disjoint` proves the
division is exactly that — every txNum answered by one side and not the other —
which is what makes it an interface rather than a convention.

The division is per txNum. The names are per step. So when `e` falls inside a
step — which is every mode C or D unwind — that step holds txNums on **both
sides of the handover at once**, and no step-granular decision can implement the
boundary. `a_mid_step_end_straddles_its_step` is the statement, and the five
sections below are the ways it bites.

### A coverage end is exclusive

A file named `from-to` answers up to `to-1`. A stamp claiming `to` claims a
txNum the file does not hold. The `Coverage` abbreviation carries the doc comment
so the convention has one home.

### "Not fully covered" and "not in files" are adjacent steps, not one step

For a mid-step `e`, `lastFullyCovered e = e/ss - 1` and
`firstStepNotInFiles e = e/ss`. The step between them is covered **in part**.
`straddler_sits_above_the_last_fully_covered_step` pins the relation. Treating
the two helpers as one step drops that step; treating them as unrelated
double-counts it.

### A step's last txNum is not its first

An ordering stamp has to bound what a source can answer. For the straddled step
the step's **first** txNum sits at or below what the file already answers, so a
writable-store row stamped with it ranks *behind* the file entry it supersedes,
and a read that merges sources by stamp returns the stale value. The step's
**last** txNum ranks it ahead.
`a_writable_row_outranks_the_file_only_when_stamped_with_the_steps_last_txNum`
is the rule, and both bounds are in it: first-txNum is not merely imprecise, it
inverts the order.

This is a live divergence, not a hypothetical. `main` stamps DB cursors with the
step's first txNum, under a doc comment that is coherent only while every file
is step-aligned. A mid-step file — the normal product of mode C and D — is
exactly the case it excludes.

### Coverage does not only rise

Modes C and D lower `e` to a non-aligned coordinate, returning a filed step to
straddled. Any code assuming a monotone frontier assumes those two modes away.
`Domain.dirtyFilesEndTxNumMinimax` deliberately advances a domain's visible end
to a mid-step coordinate, and the guard that panics when a visible end falls
(`ForbidVisibilityLowering`) is the same fact approached from the other side.

### A frontier is where coverage ends, not where a file begins

Retire writes the straddled step's remainder as a tail, and the tail has to start
at the frontier. Locating that frontier by asking which file *starts* inside the
step finds the straddler mode C leaves behind and misses what a mode D split emit
produces — one wide span covering several steps and ending mid-step. Missed, the
tail is anchored at the step's first txNum instead and re-declares a range the
wide span already holds; the overlap leaves one of the two invisible, so the
entity's coverage stops at the frontier while the rest of the step advances, and
prune has already dropped the writable store's copy of the range.
`the_frontier_test_does_not_look_at_where_a_span_begins` says the test may not ask
where a span starts, and
`a_tail_must_be_anchored_at_the_frontier_not_the_step_start` carries both bounds.

## Completeness is three predicates

A coverage end says how far one thing reaches. It does not say whether what
reaches there is whole. Three predicates do, and each quantifies over something
the code already declares.

**Span completeness** — the spans of one type tile `[0, frontier)` with no gap
and no overlap. `coverageEnd` is the test, and it is the implementation's:
a span must begin exactly where the previous one ended, so one comparison
refuses a gap and an overlap alike. `tiles` adds that the walk reaches the
frontier.

The cull rules do not cover this. `pastTip` and `properSubsetOf` are the two
predicates a file set is culled by, and
`a_partial_overlap_is_neither_past_tip_nor_a_proper_subset` shows the shape that
passes both: one span beginning inside another and ending above it. Such a pair
survives culling and is refused later by contiguity, which names where coverage
stops rather than the overlap that stopped it.
`an_anchored_tail_preserves_tiling` is the producer side — a tail anchored at
the frontier tiles, one anchored at the step's first txNum does not.

Because no reader rule removes the shape, the publish is the last point at which
either file can still be named. `comparable` is what a set may hold at once —
disjoint, or one nesting the other — and `a_staggered_pair_is_not_comparable`
says the staggered pair is exactly what that leaves out. Checking it where a file
enters the set turns a later report of a gap between two sound files into a
report of the pair that caused it.

**Type completeness** — a span carries every file its type declares. The
declaration is the accessor set; `complete` is the test. The reader cannot use
an incomplete span, so `visible` drops it, and
`an_incomplete_span_is_not_an_absent_one` is what that costs: the remaining list
no longer tiles, so the refusal reports a coverage gap and the missing
constituent is never named. This is the companion to never turning unreadable
into absent — incomplete is its own answer too.

**Dependency completeness** — a derived namespace may claim a range only where
every namespace it reads covers it. `boundedBySources` is the test;
`a_derived_range_is_bounded_by_every_source` is why it is `all` and not `any`,
since a namespace reading two sources is bounded by the shorter of them.
`releasing_a_source_strands_what_reads_it` states the consequence of lowering a
source under a standing claim, which is the retention rule read from the
coverage side.

`presence_does_not_bound_a_range` is the gap between this and the code. A source
held but reaching short of a claim passes a presence test and fails the coverage
one. The reader that is wired, `resolveReads`, takes no coordinate: a
`Conditions` value is the conditions at one range, so asking whether a read is
met asks only whether the source is held there. That is enough for an unwind,
which asks at a single target. A namespace claiming a range has nowhere to
record the bound at all, because `Produce` and `Hold` on a `Disposition` are
written and never read.

### Visibility is a transition, not a recomputation

A (type, range) has two conditions, and they are the entry and the exit of its
download. **Entry** is asking for every constituent the type declares; **exit** is
all of them having arrived. Between the two the range is in flight.
`a_range_exits_type_complete` is why no separate check is needed at the end: entry
fixes what must arrive and exit waits for all of it, so the two conditions
together *are* the type-completeness predicate. What needs watching instead is an
entry with no exit — a download or an accessor build that never finishes leaves
the range in flight and the frontier simply never advances over it.

`an_in_flight_range_does_not_lower_coverage` is what makes the frontier monotone
between unwinds. A range contributes nothing until it exits, so its arrival
cannot move a frontier computed over the ranges that have exited. Retrieval
delivers an entity's files in whatever order peers supply them, so one can land
for a range the values already cover; under a transition that is simply a range
still in flight.

`calcVisibleFiles` already builds coverage from the ranges that have exited:
`visibilityRefusal` is the exit test and an in-flight range is simply not in the
list. `lowerRetired` then caps at the **start** of the arriving file — where the
list's coverage actually ends — rather than at zero, so the in-flight range is
credited with nothing and charged with nothing.
`an_incomplete_span_lowers_the_frontier_to_its_start` states that result, and it
is the right one: a list that cannot answer above a point must not let the
aggregate cap stand above it.

So the lowering has a different cause than the in-flight range. Before its first
file arrives an enabled list holds none, and `dirtyFilesEndTxNumMinimax` passes
over a list with no files. A list that holds nothing and a list that holds one
unreadable file answer a reader exactly the same — nothing — yet their **reach**
differs, so the ceiling moves on the first arrival while coverage stays where it
was. `a_ceiling_is_not_a_coverage_claim` states that, and it is why the two
derivations cannot be folded into one: a ceiling bounds the files a view
considers, coverage is then derived per list underneath it. Making a list that
holds nothing clamp instead would have every other list read as empty for as long
as one enabled list is unpopulated, which is a partly populated set answering
nothing at all. Stopping at an unreadable span's start is the other half, and
keeps a list from claiming what it cannot answer.

A frontier combining the two is therefore not monotone across a list's first
arrival, and the non-monotone step is a correction rather than a fault: the
reader's job is to drop what it holds above the new end. This is not
`presence_does_not_bound_a_range` — the ceiling bounds no range, only the
candidates. That rule is enforced at `unwindConditions`, where `OwnHistory`
used to restate the residency check with only its lower half.

What is not modelled at all is **entry**. `statecfg.Accessors` declares what a
type's range must carry and `visibilityRefusal` consults it, but no per-range
record says the whole set was asked for, so an entry that never exits is
indistinguishable from a range nobody asked about. `Retrieval` and `entered`
stay unclaimed for that reason, and so does the detection the transition was
meant to buy.

### A set may be a subset of what is offered

The three predicates ask whether a set is whole. They do not say *whose* set, and
the frontier they are asked against decides the answer. After a cut the
catalogue still offers the merged span while the node holds only the pieces below
the cut, so local coverage is a strict subset of what is available. `lagsBehind`
names that state and `a_lagging_set_is_complete_against_its_own_frontier` is why
it is sound: the held spans tile, each sits inside an offered one, and the only
thing wrong is the frontier the question was asked against. Asked against the
advertised frontier the same set reads as holed for as long as the period lasts,
which is a healthy node refused for being behind.

The period also constrains maximality. A span is retired because a wider one
takes over its range, and a span the node does not hold takes over nothing:
`an_unheld_span_may_not_supersede_a_held_one` separates `staleAgainstHeld` from
`properSubsetOf` asked over everything known. Judging maximality against the
catalogue would cull the pieces a node has in favour of bytes it has not
fetched — the overlap period read as a defect and acted on.

Both cull sites are local-only today, so the model is ahead of the code here on
purpose: the manifest side is what grows, and a rule stated before the call site
exists is the one the call site inherits.

### The constraints are fields, not notes

`Span` carries `start < end` and `Hierarchy` carries `mergedEnd ≤ filesEnd`,
both as fields. Each had been a sentence in a doc comment, which meant every
rule about them restated the bound as a hypothesis and any new rule could forget
to. A constraint the type enforces cannot be forgotten by the next statement
written against it.

## What this is for

The point of writing the relations down is to be able to **check** them. The
rules name the conversions; a check can then assert at a site that the
conversion used is the one the rule names, rather than that the number looks
plausible. Three sites already want it: the cursor stamp above, the regenerated
straddler's name, and the visible-end advance.

It is not yet an explanation of the open step-boundary defect. What is
established there is that the unwind's output is correct at its target and the
executed range is reproducible; what is not established is which read or write
site turns a correct unwind into wrong values when the first post-unwind
commitment fold is preempted by a step boundary. The rules are the vocabulary
for that question, not the answer to it.

## What is modelled and what is not

Modelled: the conversions, the handover, the straddled step, the ordering rule,
and what each mode does to coverage.

Not modelled: which spans a node holds (`Retention`), when files are built or
merged (`Reclamation`), and what a read returns once a source has been chosen
(`Availability`). Also not modelled: bytes, names, compression and versions — a
coordinate here is a position, and `A NAME MUST DETERMINE ITS BYTES` is a
separate requirement about packaging.
