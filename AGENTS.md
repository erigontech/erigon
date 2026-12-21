# Erigon Agent Guidelines

Use B2-level English in code, code-comments, github. Use programming terminology freely and exactly

## Ponytail

Two Ponytail skills are vendored in `.claude/skills/` (upstream v4.10.0, MIT) to keep changes simple. No Ponytail installation is needed: the upstream plugin adds hooks that run on every session start, subagent start and prompt.

- Before handing off code changes, use `ponytail-review` through your agent's invocation syntax, or read and apply `.claude/skills/ponytail-review/SKILL.md`. Review the current diff for unnecessary complexity; this supplements correctness, security, and performance checks.
- For a pass over a package or the whole repo, use `ponytail-audit` the same way (`.claude/skills/ponytail-audit/SKILL.md`).

Explicit task requirements and Erigon's guidelines take precedence, including TDD, test coverage, and comment rules.

## Build & Test

Build: `make erigon`. Regenerate code: `make gen`. Model-check the `spec/tla`
state machines: `make tla`.

### Local verification

Before committing, pushing, or opening/updating a PR, select checks for the change:

- **Go changes:** run relevant tests and full configured lint on affected packages and callers
- **Imports or dependencies:** also run `go mod tidy -diff` in each affected module and resolve any reported changes
- **Command wiring, build configuration, native code, or runtime testing:** build the affected executable with its Makefile target
- **Broad changes or linter configuration/rules:** run `make lintci` for full repository lint and the module check
- **Documentation-only changes (no `.go` files):** check the diff and relevant links or document tooling; Go lint and builds are not required.

For example, from the repository root, replace `./execution/types` with the affected package paths:

```bash
GOEXPERIMENT=jsonv2 go tool -modfile=golangci-lint.mod golangci-lint run --config .golangci.yml ./execution/types
GOEXPERIMENT=jsonv2 go test -short ./execution/types
```

Run affected long tests without `-short`.

## Architecture Overview

- Erigon is an Ethereum execution client
- Data flow: `db -> snapshots`
- `snapshots` are immutable
- `Unwind` beyond data in snapshots not allowed

## Key Directories

| Directory | Purpose | Component Docs |
|-----------|---------|----------------|
| `cmd/` | Entry points: erigon, rpcdaemon, caplin, sentry, downloader | - |
| `execution/commitment/v2/` | Sequential and parallel commitment tries | [parallel-patricia-hashed.md](docs/design/parallel-patricia-hashed.md) |
| `execution/stagedsync/` | Staged sync pipeline | [agents.md](execution/stagedsync/agents.md) |
| `db/` | Storage: MDBX, snapshots, ETL | [agents.md](db/agents.md) |
| `cl/` | Consensus layer (Caplin) | [agents.md](cl/agents.md) |
| `p2p/` | P2P networking (DevP2P) | [agents.md](p2p/agents.md) |
| `rpc/jsonrpc/` | JSON-RPC API | - |

## Running

```bash
./build/bin/erigon --datadir=./data --chain=mainnet
./build/bin/erigon --datadir=dev --chain=dev  # PoS dev mode
```

## Test-Driven Development

When fixing bugs or adding new features, follow the test-driven development (TDD) cycle: **Red → Green → Refactor**.

1. **Red** — write a failing test that specifies the desired behavior. Confirm it fails *for the right reason* (the behavior is missing or wrong), not because of a typo, missing import, or wrong setup.
2. **Green** — write the minimum production code needed to make the test pass. Do not write code the current failing test does not demand.
3. **Refactor** — clean up code and tests with the suite staying green. Skipping this step is how technical debt accumulates.

Before adding a test, check whether an existing test covers the behavior and fails for the intended reason; if it does, use that failure as the Red step instead of adding a duplicate.

Before changing a bound, threshold or rounding expression: a deliberate tolerance and an off-by-one are indistinguishable at the call site, so read the code that *produces* the value being compared against and confirm the intended relationship. A red test does not settle this. It proves the code disagrees with your expectation, not that your expectation matches the system's contract — a test that encodes the same wrong assumption as the change passes for the wrong reason.

### For bug fixes

Reproduce the bug as a failing test **before** touching the fix. This proves three things at once: (a) the bug exists, (b) the agent/contributor understands it, and (c) the fix actually addresses it — the test flips `red → green` when the fix lands. If the bug cannot be reproduced as a test, stop and either get more information or escalate; do not guess at a fix.

### For new features

- Drive the API shape from how the test wants to call it (outside-in)
- Start with the simplest meaningful behavior
- Add edge cases as separate `Red → Green` cycles

### When pragmatism applies

- Pure refactors with no behavior change — existing tests are the safety net; do not write new tests just to satisfy the cycle.
- Exploratory spikes — throw the spike away and TDD the real implementation.
- Mechanical and trivial changes: renames, regenerated code, dependency bumps, comments, documentation, formatting, simple constant updates.
- Feature removals: remove or update tests for the obsolete behavior. Add coverage when the removal changes remaining observable behavior or when absence is itself a required contract.

When skipping TDD for one of these reasons, say so in the PR description.

## Spec-Driven Development

SDD extends TDD for code a formal spec covers. TDD pins behaviour against a
test; SDD pins it against a rule, and the test is how the rule reaches the
code. Everything in the TDD section still applies — SDD adds a step in front of
it and a record behind it.

*This section is a draft and grows as the practice does.*

### TDD is the primary model; SDD arrives later

TDD is always in place. SDD is not a replacement for it and not the default:
it applies only where a formal spec already exists, and a formal spec is the
*end* of a module's design, not its beginning.

During the uncertain phase — when the shape of the thing is still being
discovered — informal specs and requirements drive, and development is plain
TDD. A module usually goes through several TDD phases before any rule is worth
writing down formally; writing one too early fixes a design nobody has
validated yet, and the rule then has to be unpicked rather than extended.

So the sequence for new work is: requirements and prose, TDD until the
behaviour settles, and only then the formal rules — after which the cycle below
takes over for that directory. Judge whether a module has reached that point;
do not force SDD onto one that has not.

**Once a spec exists for a directory it is honoured without exception.** The
judgement above is about when a spec is worth writing, never about whether to
follow one that is already there. No change to covered code skips the cycle —
not a one-line fix, not an urgent one, not one whose rule looks obvious. If the
rule turns out to be wrong, change the rule; do not go around it.

### What a spec is not allowed to become

Two failure modes, and they pull in opposite directions.

**Not monolithic.** One module answers one question. `Availability` says what a
level may conclude; `Retention` says what a node keeps; `Reclamation` says how
it gives space back. A rule that needs three modules' vocabulary to state is a
sign the question has not been separated yet.

**Not the whole system.** The spec covers the archive, not Erigon. Where a rule
needs a fact another component owns — the chain's tip, a stage's progress, what
is on disk — it names the fact and stops there, as a declared input with the
invariant it relies on and nothing else. Following an input to its owner is how
a spec grows until it specifies everything and pins nothing.

**A spec module is bounded by a component.** That is the test for both failure
modes at once, and it is checkable: the Go column of a module's
`TRACEABILITY.md` rows should stay inside one component. Rows spread across
several mean the module is answering more than one component's question; a
module whose rules all land in one package but need three packages' vocabulary
to state has the boundary in the wrong place.

So when a rule needs something new, ask which component owns it. If that is not
this module's component, name it at the boundary — the tip reaches `Retention`
as a single `Boundary` parameter and nothing else, with no model of a chain
behind it. If no boundary small enough exists, the rule belongs in the owner's
module.

### The four layers

The target is one coordinated set, not four documents that happen to coexist —
so that a release ships with its own specification.

| Layer | Artefacts | Answers |
| --- | --- | --- |
| 1. Informal spec | `spec/lean/*.md` (`LOOKUP`, `AVAILABILITY`, `RETENTION`, …) | what the system must do, in prose |
| 2. Formal spec | `spec/lean/Archival/*.lean` | the same rules as propositions, each citing a section of layer 1 |
| 3. Traceability | `spec/lean/TRACEABILITY.md`, `implementations.json`, `spec/traced/`, `spec/trace/` | which declaration carries which rule, its hash, whether a test runs it |
| 4. Notes | `spec/lean/READING.md` | how to read the set, and what is not what it looks like |

Components with layer 1 only: `spec/METADATA.md` — storage and execution.

A change in one obliges the others, in that order: a new rule needs the prose
section it was written against, a row in the table, a ledger entry, and a line
in the notes if it will mislead the next reader. Do not leave a layer behind to
be caught up later — the catching up is what never happens.

**Layer 1 alone is a finished state.** The layers are not a checklist to
complete per component. A component may have requirements and an informal spec
and no formal rules at all, indefinitely: `spec/METADATA.md` is storage's and
execution's, and it stops there on purpose. Formalising is a separate decision
about when there is time for it — it is never implied by the prose existing, and
"this component has no Lean yet" is not a gap to close on your own initiative.
The obligation above binds a change *within* a layer set that already exists; it
does not oblige a component to acquire one. We are not modelling the whole
system yet.

### Specifying existing behaviour is a metadata refactoring

When a component that already works gets specified, the mechanism is almost
never what is missing. It prunes, retires, rewinds and reads, and has for
releases. What is wrong is the **metadata**: which component computes each fact,
which owns it, whether it is written down anywhere, and what invariant it owes.
Every defect in this area has been one component deriving a fact another owns,
usually from the directory.

So start from an inventory, not from rules — one row per piece of metadata, with
what it means, who computes it, where it is persisted, the owner it needs, and
the invariant it owes. The rows with no owner and no home are the specification;
`spec/METADATA.md` is the worked example. Requirements fall out of the
inventory, and they read as ownership statements rather than as behaviour.

`spectrace` enforces what it can see (a row naming absent code, a drifted hash,
an untested claim). It does **not** yet check that every rule cites prose that
exists, so that one is manual.

### Where it applies

Only to directories the spec covers. Today that is the archival and snapshot
distribution code, named by the Go column of `spec/lean/TRACEABILITY.md`:

- `db/downloader`
- `db/snapshotsync`
- `node/components/manifest_exchange`
- `node/components/snapshotauth` (and `scid`)

Everywhere else, plain TDD. Do not write a Lean rule for code no spec claims
just to follow the cycle; and do not widen the covered set as a side effect of
an unrelated change. A directory joins the list when its behaviour has settled
enough for a rule to be worth proving — that is a deliberate decision, not
something an individual change makes on its way past.

### The cycle

**Rule → Red → Green → Record.**

1. **Rule** — state the behaviour in `spec/lean/Archival/` and prove it. A rule
   that will not compile is not yet understood. If an existing rule already
   says it, use that one; a second spelling of one rule is worse than none.
2. **Red** — write the failing test, as TDD requires, against the rule's terms
   rather than the implementation's.
3. **Green** — the minimum code that satisfies the rule.
4. **Record** — add the row to `spec/lean/TRACEABILITY.md` naming the
   declaration that carries the rule, then affirm it:

   ```bash
   go test ./... -coverprofile=cover.out
   go run ./spec/trace/cmd/spectrace -cover cover.out -record -godoc
   ```

   The table is the structure; a `// spec:` comment beside the code is advisory.
   `-record` is an affirmation that the translations still hold, so read the
   rule against the code before running it — never to clear a finding. It
   refuses to run without a measurement (`-cover` or `-retest`), because the
   evidence beside each hash is most of what the affirmation means.

### Specified once, implemented once

Once a rule is formalised, expect exactly one implementation of it. A second
copy of a formalised rule is a defect even while both copies agree, because the
rule now has two places to drift from and the ledger records only one. So when
a rule lands, look for the other implementations of it and remove them — the
cut-and-paste variant, the inline special case, the filter that computes the
same horizon a different way.

The exception is a re-implementation with a sound, stated reason: two contexts
that genuinely need different answers. State the reason where the rule is
recorded, not only in a comment next to the code, and state what each copy is
for — "two contexts, two policies" is a claim that has to survive being read
against the rule.

This applies to the rule's own parts as much as to whole algorithms. A guard
restated in a cache as well as on the record it caches, or a boundary rounded in
two places, is the same defect in miniature.

### A defect becomes a rule before it becomes a fix

For covered directories this replaces "reproduce the bug as a failing test".
A production defect is evidence that the spec permitted something it should
not, so bar it there first, then fix the code. The rule outlives the fix; a
test that only pins the fix lets the next variant of the same mistake through.

This applies to a wrong diagnosis as much as a wrong behaviour. If a report
named the wrong cause, what let it do that is a spec fault — state what a
report may conclude, not just what the code must do.

### Optionality with no outcome is a spec fault

When a rule leaves a combination of inputs undefined, that is a defect in the
rule, not a gap to fill in code. Enumerate the combinations and give each one
an outcome.

### What the driver enforces

`spectrace` fails on: a table row naming code that is not there; a claim whose
code hash changed since it was affirmed; a claim whose rules changed; a claimed
declaration no test runs; a `// spec:` tag naming a rule that does not exist or
marking no declaration.

It does not fail on: a rule no row claims (that is `spec/lean/TODO.md` — the
spec is meant to run ahead of the code); a declaration the coverage profile
cannot speak for; a spec comment that moved or went.

`spec/traced/` is the generated, human-readable record — `go doc` territory,
regenerated by `-godoc`, never edited.

## Test skips

A failing test is a real failure to be diagnosed and fixed. Skipping it converts a loud "this is broken" signal into silence, then into a later surprise for whoever removes the skip and finds the bug still there.

**Automated agents must never, on their own initiative, add a skip to hide unsupported behavior, a failure, or a flake** — not with a "the user can review it" framing, not as an `AskUserQuestion` option, not as a "tactical unblock" in a text answer, not behind a conditional or env-var gate.

If a user explicitly asks for a skip in the current turn, the agent still flags the trade-off and makes sure a tracking issue exists.

When an agent encounters a failing test:
- Investigate: read logs, reproduce locally, narrow to a minimal repro
- Fix the underlying bug
- If genuinely unfixable in-session: (a) escalate with the findings, or (b) report a tracked blocker — never (c) skip it

Except for that `testing.Short()` convention, this applies to all forms of test muting: `t.Skip`, `t.SkipNow`, `t.Skipf`, `SkipLoad`, `bt.SkipLoad`, build-tag exclusions, conditional bypasses behind `dbg.*` env flags, and removing tests from a runner matrix without a tracking issue. **All are off-limits for automated agents.**

### Valid reasons a skip may exist

The first two reasons need a linked tracking issue and apply to human contributors; an agent uses them only when a user explicitly asks. The third applies to every contributor.

1. **External test suites we import where we can't pass all the tests** — usually a feature we haven't implemented yet (e.g. an upstream Ethereum spec test). The skip documents the gap rather than hiding a regression.

2. **Flaky tests** — partially valid, with very low (not zero) tolerance. The rule is **reproduce locally and fix**; a skip is a last resort only after serious root-cause analysis (not "I ran it three times and it passed"), with that investigation attached to the tracking issue.

3. **Long-running tests excluded from short mode** — a test too slow or resource-heavy for the quick `-short` suite may use the canonical guard `if testing.Short() { t.Skip("...") }` (message such as `"long-running test"`). It must still run in the full (non-`-short`) suite, and the guard must depend only on `testing.Short()`. Never add the guard in response to a failure, hang, or flake.

For the first two reasons, the skip carries an inline comment linking the tracking issue, which is closed by removing the skip — not by closing it with the skip still in place.

## Conventions

Commit messages: prefix with package(s) modified: `eth, rpc: make trace configs optional`

Don't sign commits, pr's, issues, comments.

Follow [Local verification](#local-verification) before commits, pushes, and PR updates.

## Code Style

### Benchmarks

Keep benchmarks in a separate `xyz_bench_test.go` file, not in `xyz_test.go`.

### Comments

**Default: no comment.** Clear names and small focused functions read on their own. Before adding a comment, ask whether renaming, extracting a helper, or restructuring would remove the need

A comment may be warranted for: a non-obvious invariant the types don't enforce; a workaround for a bug in a dependency or the runtime (link the issue/commit); a surprising edge case a reader would otherwise miss; a performance-sensitive choice where the obvious implementation would be wrong.

When a comment is genuinely required, it MUST be:

- Concise, but err on the side of clarity: most comments fit in a sentence or two; keep an extra sentence when cutting it would cost understanding
- High-level, not scenario-specific: explain the invariant or gotcha in general terms
- Free of forensic detail: Strip dates, devnet/branch names, PR/issue/review references, incident anecdotes, callsite lists, scope or limitation narration (`// forward-only`, `// safety net`). That history belongs in the commit message and PR description
- Stated once: "The Why" lives at its canonical place — the field, type or function it belongs to; other sites refer to the source of truth
- Not a restatement of the code

For automated agents, the forensic-detail and scenario rules are hard limits.

`// TODO` notes are only acceptable with a linked tracking issue and an owner. Better: file the issue and don't add the TODO, or fix it now.

## Code Reviews

Keep review feedback focused on the behavior and code changed by the PR. Do not require unrelated pre-existing issues to be fixed in the same change; ask for a follow-up issue or PR instead.

### Pull Request scope

Keep each PR focused on one coherent unit of work. Judge scope by the concepts changed, not only by the number of lines or files

A large PR is acceptable when one cohesive change must touch many places, such as a mass rename, an API or package migration, generated-code updates, or a mechanical refactor across call sites. For a large change with multiple dependent, independently reviewable parts, consider stacked pull requests.

### Referring to numbered points in GitHub text

To refer to a numbered list item, point, step, or nit in PR descriptions, issue descriptions, or comments, write it in words — "point 1", "item 1", "the first nit". Use `#N` only as a reference to a GitHub issue or PR number; GitHub auto-links it, so a bare `#1` would point at an unrelated PR.

## Manual Workflows

When manually dispatching a workflow that is not part of the PR's automatic check list, add a comment on the PR explaining which workflow was dispatched, why it was chosen, and include a direct link to the workflow run.

## Backport PRs to release branches

When opening a PR against `release/3.4` (or another release branch):

- **Title**: `[r3.4] db/version: enforce upper-bound file version check`
- **Body**: keep it short: `Cherry-pick of #<N> to release/3.4.` When release-branch adjustments were needed (different APIs, skipped tests, etc.), add a `## r3.4-specific adaptations` section listing the deltas
- **Branch name**: keep a `3.4` marker, e.g. `cherry-pick-<PR#>-to-release-3.4` or `cp/<PR#>-to-3.4`.
- **Base branch**: `release/3.4`.

## Workflows

Make sure all scripts and shell code used from GitHub workflows is cross platform, for macOS, Windows and Linux.

Read [`CI-GUIDELINES.md`](CI-GUIDELINES.md) for guidelines before making changes to workflows.

## Go Test Caching

**When a test reads a data file at runtime** (via `os.Open`, `os.ReadFile`, `os.Stat`, etc.) that lives outside a `testdata/` directory, it must be added to the `git restore-mtime` pattern list in `setup-erigon/action.yml`. Otherwise that package's test results will never be cached in CI.
