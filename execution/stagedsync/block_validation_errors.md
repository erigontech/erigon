# Block validation error precedence

This specifies **which error a rejected block reports**. A block is a verifiable state
transition: it is either VALID, or rejected by exactly one of a fixed set of checks. In serial
execution those checks run in a fixed order, so the error is well-defined. Parallel execution
runs them out of that order (compute-ahead, async BAL-hash, post-execution validation), so the
error must be pinned by a **precedence value** that is independent of *when* a check completes —
not by whichever check happens to finish first. The accept/reject verdict is protocol-determined;
the reported error is determined by this precedence. A misclassification (reporting a later check's
error when an earlier check also fails) is a spec violation even when accept/reject is correct,
because consensus-test exception matching (EEST) pins the exact error.

## The checks and their precedence

Lower precedence number = earlier in serial order = wins when several checks fail. Each check is
tagged protocol-level (consensus) or app-level (an Erigon optimization/operational step that
*detects* a protocol condition early — it must map to the protocol error at the protocol check's
precedence, never invent its own).

- **P1 — BAL hash vs header (protocol).** `hash(providedBAL) == header.BlockAccessListHash`
  (EIP-7928). Pure hash over the provided access list; knowable **pre-execution**. On mismatch:
  *block access list mismatch*. Because it needs no execution it SHOULD be an async pre-seed check
  that cancels execution on failure — a provably-wrong BAL is not worth executing. Operational
  cancellation here is app-level and must not pre-empt a lower-numbered check (there is none below
  P1), nor be pre-empted by P2/P3.

- **Mode difference (building vs validation).** An **output** BAL — one *produced* from execution —
  exists only during ephemeral block **building**, where there is no input BAL. During block
  **validation** the BAL is an input (R14), and the node must **not** produce an output BAL to diff
  against it; it checks whether **execution reproduced the input** BAL, value by value. Building an
  output BAL in validation mode is the read-side anti-pattern — and for seed-resolved paths it is
  also *circular*: the computed value reads the input seed, so it trivially equals the input. The
  checks below are the validation-mode "did execution reproduce the input" checks, not output-BAL
  comparisons.

- **P1b — post-execution header validation (protocol).** After execution, the header's claimed
  `gasUsed`, the receipts root and the logs bloom must match what execution produced (the per-block
  validator). They run after P1 and **outrank P2/P3**: a block whose `gasUsed` is wrong reports
  *gas used ...*, not *block access list mismatch*, even when the BAL also diverges. The engine's
  own error is reported verbatim. In the parallel apply loop this validator is joined before the
  seed violation (P2b) and the bal.Process/wrong-root verdicts are evaluated.

- **P2 — BAL content vs execution (protocol).** Execution must reproduce the input BAL. Two
  sub-checks, same precedence and same error (*block access list mismatch*):
  - **P2a — computed-BAL hash.** `hash(computedBAL) == header.BlockAccessListHash`
    (`bal.Process`). Catches divergences on `TxOut`-rebuilt paths (balance / nonce / storage).
  - **P2b — seed-resolved divergence (seed violation).** For paths whose computed BAL resolves from
    the immutable BAL **seed** (code / codeHash — R16; no selfDestruct cell is ever seeded), the
    computed hash is blind to a divergence, because the seed *is* the provided value. Execution's authoritative (Done) write
    diverging from the seed is recorded as a seed violation (`markSeedViolation`) and surfaced here.
    This is the only check that sees a `wrong_code_value`-class divergence. A write whose value
    diverges from the seed reaches its authoritative (Done) state by one of two routes: the finalize
    `flushCell`, or — when an estimate flush already bound it to the seed cell and dropped its value —
    the Done seal in `markCell`. Both record the divergence (`recordSeedDivergence`), so it is caught
    on the route the write actually takes; a block that a wrong seed rejects at commit often fails
    before the finalize flush runs, leaving the `markCell` seal the only authoritative point.

- **P3 — trie root vs header (protocol).** `executionRoot == header.stateRoot`. On mismatch:
  *wrong trie root*. This is the **last** check in serial order, so it is reported only when P1 and
  P2 both pass.
  - **App-level early detection of P3:** the committer's BAL-driven compute-ahead computes a root
    *from the access list* before execution finishes and compares it to the header. A mismatch there
    is **ambiguous** — it can mean a wrong BAL (P2) or a wrong header root (P3), and compute-ahead
    has no execution-derived root to tell them apart. It must therefore **not** emit a P2 or P3 error
    itself; it declines to publish ahead and defers to the authoritative P2/P3 checks, which
    classify by precedence once execution completes.

## The precedence rule

> **E1 — the reported error is the failing check with the lowest precedence number, regardless of
> the order in which checks complete.** If P2 fails, the block reports *block access list mismatch*
> even if P3 also fails and even if P3's (app-level) detection completed first. P3 (*wrong trie
> root*) is reported only when P1 and P2 pass.

> **E2 — an app-level early detection never pre-empts the precedence.** A compute-ahead root
> mismatch (early P3 detection) must not finalize or cancel the block before P1/P2 have been
> evaluated against execution. Concretely: a committer compute-ahead root mismatch defers; the
> apply path, once execution's finalizing flush has run, evaluates P2 (including the seed violation)
> and only falls to P3 when P2 passes.

## Why these two cases differ

- **`wrong_code_value`** (a BAL listing wrong code for a created contract): P2b fails (the seed
  violation — execution deploys different code than the BAL lists) **and** P3 fails (the
  committer's BAL-driven root, computed from the seed's wrong code, differs from the header). By E1
  the report is P2 *block access list mismatch*. The pre-R16 code reported P3's *wrong trie root*
  because the committer's early P3 detection won the race — an E1/E2 violation.

- **corrupted header root** (a valid BAL, a flipped `header.stateRoot`): P1 and P2 pass (the BAL
  reproduces execution); only P3 fails. By E1 the report is *wrong trie root*. Pinning this error to
  P2 — as an unconditional committer relabel does — is also an E1 violation, in the other direction.

## Code obligations (what must follow this spec)

- The committer's compute-ahead must not classify a root mismatch (E2): it defers to incremental
  validation rather than emitting a BAL-mismatch or a wrong-trie-root verdict. A deferral is not a
  dismissal: the deferred block's own root must still be checked. In batch mode a later block's
  passing boundary check must never absorb an earlier deferred block whose root was wrong — each
  block is an independent verifiable transition, so any block that fails fails the batch. The
  deferred block is therefore checked individually at its own result rather than folded into the
  boundary.
- The apply path must evaluate the seed violation (P2b) and give it precedence over a P3 wrong-root
  for the same block (E1) — the seed violation's *block access list mismatch* supersedes the
  committer's *wrong trie root*, independent of which arrives first.
- The per-block validator (P1b — gas used, receipts root, log bloom) must be joined and its verdict
  given precedence over the seed violation (P2b) and the wrong-root (P3) for the same block: a
  gas/receipt/bloom error outranks both, independent of which arrives first.
- The P1 BAL-hash check should run as early as possible (pre-seed/async) and cancel execution, so a
  hash-wrong BAL never reaches P2/P3.

Cross-reference: the seed itself and its immutability are specified in
[`../state/cell_store_rules.md`](../state/cell_store_rules.md) R14 (BAL is a read-only input) and
R16 (a listed value is immutable; a divergence is noticed, not absorbed). P2b is the executor-side
surfacing of the R16 seed violation.
