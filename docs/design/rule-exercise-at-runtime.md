# Rule exercise at runtime

Written for: engineers working on the spec traceability chain (DOC → LEAN → GO →
ENTRY) and on the node integration suite.

## The question this answers

Three checks now stand between a Lean rule and the running node, and each
answers a weaker question than the next:

| Check | Question | Where |
|---|---|---|
| table + hash | is the rule translated into named code, unchanged since affirmed? | `trace.Drift` |
| coverage | does a test reach that code? | `trace.Exercise` |
| callers | does production code call it? | `trace.Uncalled` |

None of the three asks whether **a running node reaches the rule**. A claim can
pass all three while the decision it describes is unreachable in practice — a
branch behind a flag nobody sets, a path only a retired caller took. That is the
gap this design closes.

## What already exists

- `spec/traced/rules.go` — 526 generated `Rule` constants, the same vocabulary
  the table and the ledger use.
- `spec/ruletrace` — `Exercise(ctx, rule)` opens an OpenTelemetry span named by
  the rule id. A nil tracer reports nothing, so an uninstrumented component is
  safe to call.
- `node/app/component` — **the carrier is already plumbed**. Every component
  builds `ruletrace.ForComponent(c.name, dbg.SpecTraceComponents)` and puts it
  in its own context, so any call site holding a component ctx needs nothing
  added to its signature.
- `node/components/integration/{snapshot,storage}` — a harness with ~29
  scenarios, including `real_node.go`.

Missing: **call sites** (zero outside `spec/`), **a provider** (only a recording
one in `ruletrace`'s own test), and **an assertion** over the set observed.

## Design

### 1. A call site sits at the caller, not at the claimed declaration

Measured over the 183 recorded claims: **7 declarations take a `context.Context`,
156 do not, and 20 are not functions at all.** The tracer is carried in a
component's context, so instrumenting the claimed declaration would mean
threading a ctx into 156 pure predicates — `VisibleSpans(items []Tagged) []Range`,
`WithReaders(ns []string) []string` — making them impure so they can report.

So `Exercise` wraps the **call** to the predicate, in the component code that
already holds a ctx. The table says where a rule is *implemented*; the trace
says where it is *exercised*, and those are different places by construction.

The two readings compose rather than conflict: a rule implemented in a pure
function that no ctx-bearing path ever calls is exactly what `trace.Uncalled`
reports, so a rule with an implementation but no reachable call site is already
a finding before any tracing runs.

A rule whose declaration is a type or a constant has no decision to report;
those are vocabulary, not rules, and are excluded in the same way
`Exercise`'s coverage classifier already excludes them as `unmeasured`.

### 2. Coverage is a union over scenarios, not one test

No single node run reaches admission, storage, retention and unwind. The
integration suite is already a set of scenarios; the design is to record the
rule set each one reaches and union them, so:

- adding a scenario can only increase the set,
- the gap list names which rules no scenario reaches, and
- that list — not a target percentage — is what drives new scenarios.

### 3. The recorder is a test provider, not a collector

The suite installs an in-process `TracerProvider` that records span names and
discards everything else. No exporter, no collector, no network. The node under
test runs with the components in scope named by `SPEC_TRACE_COMPONENTS` or
`--spec.trace`, the switch that already exists.

### 4. Test wiring is not production wiring

The recorder makes any call under it look exercised, including a test that calls
the claimed function directly. That is the same state `trace.Uncalled` reports
as *only tests call it* — the rule runs where the test stands in for the node and
nowhere else — and a runtime check built on direct calls would launder it into a
pass.

So a scenario earns a rule only by **driving the node**: starting the component,
feeding it the input the production path feeds it, and observing the span the
production call site opens. The two checks then ask different questions and
compose — `Uncalled` that production code calls the declaration at all,
`ruletrace` that a running node took that call.

### 5. The assertion is a ratchet, not a threshold

Consistent with `traceability-is-a-forward-ratchet`: a rule that *was* exercised
and no longer is fails; a rule never yet exercised is backlog. Recording the
observed set beside the ledger makes the comparison the same shape as the
existing claim ratchet, and avoids a second baseline file.

## Cost

When `SPEC_TRACE_COMPONENTS` is unset the tracer is the shared `disabled` value
and `Exercise` resolves to a no-op span, so an instrumented node pays an
interface call per decision and nothing else. That is the reason to report via
the existing tracer rather than add a counter: the off-path cost is already
paid for and the vocabulary is already generated.

The instrumentation itself is the real cost — on the order of the claimed
declarations, added incrementally rather than in one pass.

## Sequence

1. A recording provider and a `RulesSeen` helper in the integration harness.
2. One scenario instrumented end to end, to prove the loop: call site → span →
   observed set → gap list.
3. The gap list published the way `-todo` publishes the claim backlog.
4. Instrumentation widened by package, highest-claim-count first.
5. The ratchet turned on once the observed set is stable across runs.

## What the component switch accepts

`--spec.trace` (process level) and `SPEC_TRACE_COMPONENTS` (env) take a
comma-separated list of component names, packages, or `*`. An entry prefixed
with `-` excludes what it names and **wins wherever it appears**, so
`*,-caplin` and `-caplin,*` read the same: order is not a silent part of the
configuration.

## Open questions

- Whether a rule may be reported by more than one declaration, and if so whether
  the observed set should record which one fired.
- Whether `-short` runs should assert anything, given scenario cost.
- Whether a rule exercised only by a scenario using fakes counts, or whether
  `real_node.go` is required for a rule to be called live.
