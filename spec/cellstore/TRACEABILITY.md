# Formally-backed consolidation — traceability

The theme of this work is **formally-backed code consolidation**: the Lean cell-store spec
(`spec/cellstore/CellStore.lean`) defines the single canonical operation or invariant, and that
formal backing is what licenses collapsing spread/scattered Go code onto one authority — the proof
guarantees the collapse is sound, not merely plausible.

This table is the audit trail: **what the spec covers → the spec-validated changes it backs.**
Every code change below traces to a spec element. Keep it updated every iteration so traceability
is never lost.

## Spec coverage → spec-validated changes

| Spec element (`CellStore.lean`) | What it establishes | Spec-validated change | Commit |
|---|---|---|---|
| `dependency_validation_sound` / `dependency_validation_sound_iff` / `version_dependency_sound` | Validation by the recorded dependency, comparing no values, is sound **iff** the value is a function of that dependency (`obs = g∘dep`); for cells `dep` = the resolved version, factored by R8. | Remove the `fromRecord` bool from the read + validation path; a cell-less balance/nonce/code-hash read validates against `ValuesPath` at its recorded version (`recordOverride` dispatch). EEST 27188/6 = baseline. | `18f8b0cb2c` |
| `factoring_break_is_unsound` + the #27103 example | A pair of runs with equal recorded dependency but different observed value is a *proof* that no factoring exists — a consensus bug **is** the dependency axiom breaking (here an R1 violation). | Pins #27103 as the broken-factoring witness; guards against reintroducing a read served by an in-block record at a stale version. | `0678e4d9cc` |
| `value_tiebreaker_redundant`, `value_free_iff_factors` | Given the value factors through the dependency, a verdict that reads the value equals one that reads only the dependency; "no logic beyond the dependency" = the verdict factors through dropping the value. | License to delete value tiebreakers. Spike result: soundness-wise A/D/E are redundant; B/C are *completeness* tiebreakers that need structural facts (supplied by the relative change), and C is unsound to delete naively (guards a validation bypass). | `38124d500d` |
| `relative_read_sound`, `rel_value_factors`, `rel_novalue_sound`, `relSum_perm`, `foldl_step_allRelative` | A relative balance resolves from `(baseline, Σ deltas)` alone and is invariant under reordering — concurrent/interleaved credits never invalidate (no false conflict); an absolute cell is a barrier. | R9 fold primitive `foldRelativeBalance(floor, delta, increase)` + the `relIncrease` delta sign on the writeset write. Version-map cell stays absolute; relative kind lives only on the write. Dormant. | `658fe707ba`, `2c423e9ef7` |
| `RelativeMode.Disciplined`, `stepMode`, `absolute_is_terminal`, `credit_swap_resolve/observations`, flip example | A relative write is valid **iff** its value is not read as an absolute (a read defines a dependency that can only be absolute). A `read` and an absolute barrier (`setAbs`) both latch the account absolute; the latch is **one-way** — `absolute_is_terminal` proves no op returns an absolute account to relative within a tx ("we never go absolute → relative"). | Consolidate the balance-read surface (`readBalance` + `refreshBalance` + their copy-pasted warm/outcome logic) into one `readBalanceCore` chokepoint — the single point every balance read resolves through, and where the relative→absolute flip will live, so "GetBalance is the only EVM read point" holds structurally. The per-tx mode becomes a **write-once latch**: set on read or absolute barrier, never cleared. | `b32c80f8ff` |
| `RelativeMode` single read op | One read operation ⇒ one warm-read fast path. | Collapse the warm read-once fast path copy-pasted across 6 single-key field readers (balance/nonce×2/codehash×2/selfdestruct) into one `warmRead[T]` helper; each caller passes its own guard (`warmReadable`, `committed \|\| warmReadable`, `!commited && warmReadable`) and reads map, preserving the per-path condition. Returns fields (not the struct) so it inlines to identical code — benchstat: 0 alloc delta, all read paths neutral-or-faster. Code read stays inline (needs the full record for `recordedCode`). | `9a0f988554` |

| `RelativeMode` single read op | One read operation ⇒ one field-read core. | Collapse the read outcome-switch duplicated across the balance + nonce readers into one generic `readFieldCore[T]` (warm fast-path → `readCore` → outcome resolution); per-field typed value via non-capturing accessor funcs (devirtualized → zero overhead), record via `readSetPut` on the map pointer (no method value → zero alloc). benchstat: converted paths neutral (balance p=0.368, nonce p=0.391), 0 alloc delta. Codesize (uses `warmField`), codehash (needs a distinct empty value), selfdestruct (special pre-checks) left as-is. | `9a0f988554`+ |

## Pending (spec written; code change next)

| Spec element | Spec-validated change (planned) |
|---|---|
| `RelativeMode` (the flip) | `AddBalance`/`SubBalance` record a signed delta in relative mode (no base read); `GetBalance` folds `base + Σ deltas` → absolute and flips the account to absolute in `readBalanceCore` (one site). |
| `relative_read_sound` + `Disciplined` | Balance read dependency becomes `(baseline, Σ deltas)`; B/C completeness tiebreakers become structural facts (EIP-8246 preserve = a mode marker; zero-ness = origin absence). |
