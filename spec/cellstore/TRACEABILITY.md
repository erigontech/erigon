# Formally-backed consolidation — traceability

The theme of this work is **formally-backed code consolidation**: the Lean cell-store spec
(`spec/cellstore/CellStore.lean`) defines the single canonical operation or invariant, and that
formal backing is what licenses collapsing spread/scattered Go code onto one authority — the proof
guarantees the collapse is sound, not merely plausible.

This table is the audit trail: **what the spec covers → the spec-validated changes it backs.**
Every code change below traces to a spec element. Keep it updated every iteration so traceability
is never lost.

**Forward references.** Some rows and sections below prove a spec element here but their Go
implementation lives in the **balance-delta stack** (branch `mh/balance-delta-pr2-build`), not in
this PR — the relative-balance / deferred-credit model is spec'd here and coded there. Those are
tagged **⏩ forward → `mh/balance-delta-pr2-build`**; their symbols (`resolveRelativeBalance`,
`resolveRelativeBalances`, `hasRelativeCredit`, `recordWriteBalanceDelta`, …) are deliberately absent
from this PR's code and the `Commit` column points at that stack's history.

## Spec coverage → spec-validated changes

| Spec element (`CellStore.lean`) | What it establishes | Spec-validated change | Commit |
|---|---|---|---|
| `dependency_validation_sound` / `dependency_validation_sound_iff` / `version_dependency_sound` | Validation by the recorded dependency, comparing no values, is sound **iff** the value is a function of that dependency (`obs = g∘dep`); for cells `dep` = the resolved version, factored by R8. | Remove the `fromRecord` bool from the read + validation path; a cell-less balance/nonce/code-hash read validates against `ValuesPath` at its recorded version (`recordOverride` dispatch). EEST 27188/6 = baseline. | `18f8b0cb2c` |
| `factoring_break_is_unsound` + the #27103 example | A pair of runs with equal recorded dependency but different observed value is a *proof* that no factoring exists — a consensus bug **is** the dependency axiom breaking (here an R1 violation). | Pins #27103 as the broken-factoring witness; guards against reintroducing a read served by an in-block record at a stale version. | `0678e4d9cc` |
| `value_tiebreaker_redundant`, `value_free_iff_factors` | Given the value factors through the dependency, a verdict that reads the value equals one that reads only the dependency; "no logic beyond the dependency" = the verdict factors through dropping the value. | License to delete value tiebreakers. Spike result: soundness-wise A/D/E are redundant; B/C are *completeness* tiebreakers that need structural facts (supplied by the relative change), and C is unsound to delete naively (guards a validation bypass). | `38124d500d` |
| `relative_read_sound`, `rel_value_factors`, `rel_novalue_sound`, `relSum_perm`, `foldl_step_allRelative` | A relative balance resolves from `(baseline, Σ deltas)` alone and is invariant under reordering — concurrent/interleaved credits never invalidate (no false conflict); an absolute cell is a barrier. | **⏩ forward → `mh/balance-delta-pr2-build`**: R9 resolve primitive `resolveRelativeBalance(base, baseFloor)` + the `increase` delta sign (`StripBalanceWrite`) on the writeset write. Version-map cell stays absolute; relative kind lives only on the write. Spec'd here, coded in the balance-delta stack (not in this PR). | `658fe707ba`, `2c423e9ef7` |
| `Lifecycle.resolveField`, `A1_burn_wipes_fields`, `revival_wins`, `partial_revival_wipes_untouched_fields` | A destroyed-account field reads its post-wipe default **decided per-field** from the revival's own writes, not a global revived flag: a revival that rewrites only one field (a code-less recreate by value transfer) leaves every other field wiped. The wipe binds to the lifecycle verdict, never the latest `SelfDestruct` cell (which a revival flips to false). | Consolidate the scattered `readCore` wipe branches (3 `MVReadResultDone` per-field blocks + the `MVReadResultNone` storage block, with code/code-size MISSING from `None` — the leak) into one `wipeFieldRead` authority every read path routes through, and fix the leak: a code/code-size read of a destroyed-then-code-lessly-revived account surfaced the pre-destruct code (`originCodeDirect`) because it consulted the revival-flipped `SelfDestruct` cell. Pinned by `TestCodeWipedAfterCodelessRevive`. | `49de19e1ea` |
| `Lifecycle.validateWiped`, `field_revival_invalidates_recorded_wipe`, `codehash_flip_invalidates_recorded_wipe`, `destruct_gone_or_moved_invalidates`, `validateWiped_sound` | The **validation dual** of `partial_revival_wipes_untouched_fields`: a recorded wiped field read stays valid only while the account is still destructed at the same `(at, inc)` and no write to **that** field sits above the destruct (codeHash additionally re-checks the nil↔`keccak("")` flip). Value-free (**R8**): rejects on any field write above the destruct, never comparing the value — sound (accept ⇒ field still resolves to the recorded default) and conservative (never accepts a stale read). | The checking-side guard for the missing-field-record class: `ValidateReadSet.validatePath`'s `wiped` branch (`state != Live`, `(at, inc)` equality, `LatestTxIndex(field) > at`, the codeHash cross-check), paired with recording every wiped field read via `recordWipedFieldRead`. Read-side fix + tests land in #28670 (`TestVersionedRead_RevivedFieldWipedReadCaughtAtCommit`, `TestVersionedRead_WipedCodeHashAfterBalanceChange`, `TestVersionedRead_RevivedStaleCodeHashTracksWipe`). | this PR |
| `RelativeMode.Disciplined`, `stepMode`, `absolute_is_terminal`, `credit_swap_resolve/observations`, flip example | A relative write is valid **iff** its value is not read as an absolute (a read defines a dependency that can only be absolute). A `read` and an absolute barrier (`setAbs`) both latch the account absolute; the latch is **one-way** — `absolute_is_terminal` proves no op returns an absolute account to relative within a tx ("we never go absolute → relative"). | **⏩ forward → `mh/balance-delta-pr2-build`**: consolidate the balance-read surface (`readBalance` + `refreshBalance` + their copy-pasted warm/outcome logic) into one `resolveRelativeBalance` chokepoint — the single point every balance read resolves through, and where the relative→absolute flip lives, so "GetBalance is the only EVM read point" holds structurally. The per-tx mode becomes a **write-once latch**: set on read or absolute barrier, never cleared. Coded in the balance-delta stack (not in this PR). | `b32c80f8ff` |
| `RelativeMode` single read op | One read operation ⇒ one warm-read fast path. | Collapse the warm read-once fast path copy-pasted across 6 single-key field readers (balance/nonce×2/codehash×2/selfdestruct) into one `warmRead[T]` helper; each caller passes its own guard (`warmReadable`, `committed \|\| warmReadable`, `!commited && warmReadable`) and reads map, preserving the per-path condition. Returns fields (not the struct) so it inlines to identical code — benchstat: 0 alloc delta, all read paths neutral-or-faster. Code read stays inline (needs the full record for `recordedCode`). | `9a0f988554` |

| `RelativeMode` single read op | One read operation ⇒ one field-read core. | Collapse the read outcome-switch duplicated across the balance + nonce readers into one generic `readFieldCore[T]` (warm fast-path → `readCore` → outcome resolution); per-field typed value via non-capturing accessor funcs (devirtualized → zero overhead), record via `readSetPut` on the map pointer (no method value → zero alloc). benchstat: converted paths neutral (balance p=0.368, nonce p=0.391), 0 alloc delta. Codesize (uses `warmField`), codehash (needs a distinct empty value), selfdestruct (special pre-checks) left as-is. | `9a0f988554`+ |

| `dependency_validation_sound` (balance-at-destruct instance) | A balance read at a self-destruct's version is validated by the recorded VERSION, never by comparing the zero value: a live zero (a creating run wrote 0 at the destruct's version) and the destruct's wipe zero share a value but differ in provenance. The `wiped` read-flag is the factoring (`g∘dep`) that distinguishes them. | Restore #26784: `ReadHeader.wiped`, the `flushCell` re-version-on-status-change producer guard, and `validateBalanceAtDestruct` validating via `checkVersion` (not an `IsZero()` shortcut). `// spec:dependency_validation_sound` tags; pinned by `TestEqualBalanceFlushWithAnotherStatusIsAChange`, `TestBalanceReadOfACreateOverARemoval`. | this PR |
| `resolveVerC`, `greatestCell`, `version_observer_independent`, `resolveVerC_origin_of_absent` | A read's **version** is a function of **which published cells exist** (and the base-existence bit), observer-independent: a reader and a validator over the same cells resolve the same version without the base *value* (R4a). "The published cells" includes the account-lifecycle cell, which supersedes a lower field cell of the same account. | R4a refinement (`TestBalanceReadOfACreateOverARemoval`): a balance/nonce/code-hash field whose floor cell is a BAL seed *below* an in-block creation resolves from the created record, anchored on the creation — not the seed. `createSupersedesField` (full-version compare: tx **and** incarnation, since an R16-immutable seed and the creation can share a tx and the frontier cannot hide a Done seed) + `fieldFromCreatedRecord`. Without it the recorded version binds to an immutable cell the validator never sees move, so version-only validation wrongly passes a retracted creation. | this PR |
| R16 seed immutability — divergence must be **noticed**, not silently absorbed | A listed BAL value kept immutable (R16) protects downstream reads, but on its own it accepts a block whose execution contradicts the listed value. The computed-BAL hash catches divergences on `TxOut`-rebuilt paths (balance/nonce/storage); code/codeHash/selfDestruct resolve from the floor cell (the kept seed), so the hash is blind to them — the long-standing "fix it on read" hole. | `flushCell` records a `seedViolation` (`markSeedViolation`) when an authoritative (`Done`) write diverges from a listed seed; `bal.Process` surfaces it as a block access list mismatch (`ErrInvalidBlock`). Speculative estimates re-run, so only the complete flush marks. `// spec:R15/R16` tags; pinned by `TestAuthoritativeCodeDivergenceFromSeedIsNoticed`. | this PR |

---

**⏩ forward → `mh/balance-delta-pr2-build` — everything below this line.** The sections that follow
describe the relative-balance / deferred-credit model: the spec elements (`RelativeMode`, the
relative-read theorems) are proven in `CellStore.lean` here, but their Go implementation
(`resolveRelativeBalances`, `hasRelativeCredit`, `recordWriteBalanceDelta`, `EnableRelativeCredits`,
the inline-fee reconciliation, …) lands in the balance-delta stack, **not in this PR**. They are
forward references kept here so the spec→code trace is unbroken across the stack.

## Definitional check — awskii deferred-credits verified against `RelativeMode` (PR2)

The imported deferred-credit feature (`origin/awskii/parallel-eth-balance-delta`) is a concrete
**instance** of the `RelativeMode` ruleset, verified mechanism-by-mechanism; each leg is pinned by a test:

| `RelativeMode` element | awskii mechanism | Pinning test |
|---|---|---|
| `Disciplined` (a credit is issued only in relative mode: not read, not written) | `tryDeferCredit` eligibility = unobserved (`!reads.GetBalance`, `!hasWrite BalancePath`) + `creditMayDefer` (contract or coinbase) | `TestParallelHubCredit…/observed` (an observed account does not defer) |
| `stepMode .read ⇒ false` (a read is a barrier, latches absolute) | `getBalance`/`SetNonce`/`SetCode`/`Selfdestruct` call `materializeDeferredCredit` → the credit resolves to an absolute write; the account is then written, so `tryDeferCredit` no longer defers it | `TestTxTaskDeferredCreditsWithTracingHooks` (hooks force immediate, not deferred) |
| `resolve base ops = base + Σ credits`; obs = g(dep) | `applyDeferredCredits` reads `vm.ApplyView` floor, writes `base + credit` **absolute**, and records the balance read (the dependency) | `TestApplyDeferredCreditKeepsPreCreationAbsence`, `TestApplyDeferredCreditsLeavesReadsUntouchedOnRetry` |
| "no unresolved delta reaches the vm" (the invariant my from-scratch flip broke) | the delta lives only in the per-tx `deferredCredits` map until resolved; `result.TxOut` carries **no** balance write for a deferred recipient | `TestParallelBalanceDeltaTopLevelCredit` (asserts `TxOut` has no recipient balance) |
| soundness under revive/absence | `applyDeferredCredits` bails (`acc == nil → nil`) and re-runs without deferral | `TestParallelBalanceDeltaAbsentCreditReruns` |

**Emptiness edge case (the sidecar hides it, but it is sound):** a deferred credit is invisible to the
EIP-161 `Empty` verdict (`emptyFromFields`/`refreshBalance` do not materialize it). It is nonetheless
sound: `creditMayDefer` restricts deferral to contracts (non-empty codehash ⇒ `emptyFromFields`
short-circuits non-empty, never removed) or the coinbase, and the coinbase/absent case is caught by
`applyDeferredCredits`'s `acc == nil` re-run. The write-set refactor (below) removes the need for that
compensating re-run by making the credit a normal, emptiness-visible balance change.

## Audit — deferred-settlement sites in the parallel executor (2026-12-06)

"Delayed payment calculation is intrinsic to parallel execution" (Mark): a settlement that
serial exec does inline cannot be applied against a live base during speculative parallel exec,
so it is deferred to the in-order apply loop / block-end and resolved against the settled floor.
Audited the whole execution tree for the pattern. **Deferred ≠ relative** — three distinct
reasons to defer, only one of which is a relative-write candidate:

**(A) Relative — commutative blind credit to a hot shared account, per-tx, during parallel exec.**
No base read ⇒ no dependency ⇒ no false conflict; resolves `base + Σδ` at the settled floor
(`ResolveRelativeBalance`). These are the unification target.
- Coinbase tip — `calcFees` (exec3_parallel.go ~2120). **Bespoke** (the coinbase lifecycle thicket).
- Burnt base fee (London) — `calcFees` (~2128). **Bespoke** (mirrors the coinbase set).
- Transfer-recipient credit (pre-Amsterdam) — `applyDeferredCredits` (~2385). Already a **shared**
  delta-resolve (the one awskii generalized). Amsterdam handles recipients via BAL pre-seeding.

**(B) Deferred but ABSOLUTE — an in-order barrier that reads the exact value, so it is not a
relative delta.** Deferred for ordering/validation, not for commutativity.
- Sender gas+value charge + nonce bump — `chargeSenderAtValidation` (~2393). **Bespoke.** Reads the
  sender's exact nonce/balance and rejects on mismatch (CanTransfer barrier → latched absolute).
  Gas refund is netted in (charge = `ReceiptGasUsed*GasPrice + value`, not gasLimit) — no separate
  refund credit. The recipient credit bolted inside it (frame-skipped transfer, ~2429) IS the
  relative sliver and overlaps (A)'s recipient path — the `cbDeferred` cross-check (~2200) exists to
  stop that overlap double-counting; unifying (A) removes the cross-check.

**(C) Block-end serial phase — deferred by phase, no parallel concurrency to conflict with, so a
plain absolute `AddBalance` is correct and relative buys nothing.**
- Block/uncle rewards (pre-merge) — `engine.Finalize` → ethash `accumulateRewards`.
- Validator withdrawals (post-Shanghai) — `engine.Finalize` → merge.go (~190) `AddBalance`; AuRa via
  `ExecuteSystemWithdrawals`. Run on one syscall state at block-end (exec3_parallel.go:3566), after
  all txs sealed.

**(D) NOT deferred — applied inline in the speculative worker (become TxOut), resolved by the normal
version-map conflict machinery.**
- SELFDESTRUCT beneficiary credit — vm/instructions.go (~1474/1518) `AddBalance`.
- Gas refund to sender — txn_executor.go (~884) `AddBalance` (normal, non-deferred, path).

**(E) One-time pre-block** — DAO fork drain (protocol/misc/dao.go), before the parallel tx loop.

Scope consequence: the relative-write unification is (A) + the recipient sliver of (B). The bespoke
code to collapse is `calcFees`'s thicket and the `applyDeferredCredits`/`cbDeferred` duplication. The
sender charge (B) stays absolute (barrier). Rewards/withdrawals (C) stay block-end absolute. Nothing
in (D)/(E) is in scope. Every settled-floor balance resolve in (A) now routes through the single
`ResolveRelativeBalance` fold (commits eb853cf637 + 2ebdb0ffb3).

## Pending (spec written; code change next)

| Spec element | Spec-validated change (planned) |
|---|---|
| `RelativeMode` (the flip) | `AddBalance`/`SubBalance` record a signed delta in relative mode (no base read); `GetBalance` folds `base + Σ deltas` → absolute and flips the account to absolute in `readBalanceCore` (one site). |
| `relative_read_sound` + `Disciplined` | Balance read dependency becomes `(baseline, Σ deltas)`; B/C completeness tiebreakers become structural facts (EIP-8246 preserve = a mode marker; zero-ness = origin absence). |

## Baseline transition (option 2 — the tx-origin chain, Mark 2026-12-07)

The record carries each tx's **resolved tx-origin** (`previous resolved balance + delta`), not a raw
delta over the block base — mapping to the old stateObject origin. The committed base is read from the
same `accountValues` record type (origin layer, `originIndex`); each resolved record becomes the next
tx's baseline. Resolution is ordered only when a read requires it; the rollup is implicit; validation
is a normal balance dependency (delta/abs irrelevant).

| Spec element (CellStore.lean, `Relative`) | Asserts |
|---|---|
| `baseline_transition` | Folding a prefix then the suffix = folding the whole: the baseline moving to the resolved prefix (the tx origin) loses nothing. |
| `flip_preserves_fold` | Flip-on-read: materialising the resolved prefix as one **absolute** record (the tx-origin the read writes) preserves every later read — option 2 is the same balance as the raw relative prefix. |
| `chainFinal` / `chain_eq_flat` | **Output-feeds-input made explicit**: threading tx_k's output into tx_{k+1}'s input = the flat resolve, *provided tx order*. The assumption the dependency mechanism enforces and the varied block tests must exercise. |
| `unchanged_tx_passes_baseline` | The "if tx1 changes the account" condition: a tx that does not write the account passes the baseline through; the baseline transitions only at a writing tx. |

Load-bearing assumption (not enforced by types): tx_k's output is tx_{k+1}'s input only under ordered
resolution. In serial order automatic; in the parallel executor it is the dependency mechanism
(resolution ordered as soon as a read is required). Checked empirically by varied-block invariant tests.

## Implemented: inline-fee relative credits + fee-recipient reconciliation (2026-12-07)

Stage B landed the fee as a relative credit on **all** forks (the worker applies it inline; the
apply loop `resolveRelativeBalances` resolves every relative credit onto the settled floor). The
`calcFees` coinbase/burnt thicket and the `noFeeBurnAndTip`/`FeeTipped`/`FeeBurnt` deferral are
deleted. The rules below are the reconciliation that makes it correct; each is pinned by the
`execution/tests` integration suite (all forks incl amsterdam) and the reworked `exec3_finalize_test`.

| Rule | Asserts | Code / test |
|---|---|---|
| **Local writes sum; blind = don't read the ORIGIN, not the local balance** | Within one tx (no interleave) read-modify-write of the local balance is safe; a *relative* write only avoids an origin/other-tx dependency. A transfer to a fee recipient and the fee are two local relative writes the worker applies inline that **sum** into one delta. | `recordWriteBalanceDelta`/`combineBalanceDelta` (`TestBurntFeeIsVisibleToLaterBalanceReads`, `TestParallelHubCreditMatchesSerial`). |
| **A relative credit is non-empty** | A pending relative CREDIT makes the balance strictly >0 (credit onto a ≥0 base) regardless of origin — a local read. `Empty` and the worker's EIP-161 sweep (`encodeExistingEmptyRemovals`/`withholdCreatedEmptyAccounts`) report the fee-credited account non-empty, so a fee recipient is never emptied out from under its own credit. | `hasRelativeCredit`; `TestDeferredCredits_EmptyCoinbaseStaysNonEmpty`, `TestCalcFees_TipUndoesEIP161RemovalOfCoinbase`. |
| **Amsterdam differs only at the flush (check, not author)** | Local operation mechanics are identical on all forks; on amsterdam the version-map entries are absolute and BAL-pre-populated (origin too), so a resolved relative credit totals to the already-written value — a check. | `EnableRelativeCredits` ungated by fork (`txtask.go`); `TestTxTaskDeferredCreditsWithTracingHooks/amsterdam` defers; EEST devnet BAL gate. |
| **Own-write base (cbOverride generalized)** | When the tx also wrote the target's balance absolutely (sender==coinbase, or a read-coupled transfer), that write already folds the floor + the tx's own credits; the relative delta resolves onto it, not the floor. | `resolveRelativeCredit` `ownBase` (exec3_parallel.go). |
| **Target-specific ValuesPath record emission** | The burnt recipient always authors its account record; the coinbase authors one only when the commitment cannot otherwise compose it — no BAL seed AND not a stable committed identity the tx left un-rekeyed (no own nonce/code-hash/balance write) — and it is live; any other relative-credit target is a live contract that already has a record. | `resolveRelativeCredit` `recordPolicy`; `TestCalcFees_StableCoinbaseRecord`, `TestCalcFees_BALCoinbaseAddressPath`. |
| **Absent target re-executes (revival via the worker)** | A fee onto a target absent from the settled floor (destroyed in an earlier tx) resolves to nil → the tx re-executes; the worker completes the revival (balance, nonce shadow, storage) on re-exec. | `resolveRelativeBalances` nil result; `TestCoinbaseRecreatedWithCodeAfterFeeRevival`, `TestCreate2AfterCoinbaseDestructAndFeeRevival`, `TestCalcFees_Revived*`. |

## The consistent abs/rel model — classification is the spec (2026-12-07)

The rule (the single authority the code must follow): **a balance write is RELATIVE iff it does not
read the balance (origin or current).** A blind delta (add/sub without reading) commutes, so it never
serialises and never false-conflicts; it resolves `base + Σδ` at the settled floor. A write that
READS the balance is ABSOLUTE — the read defines a dependency that can only be satisfied by a concrete
value (`GetBalance` is the flip; the read latches the account absolute for the rest of the tx).

Every balance operation, classified. "Should" = operate in the model; exceptions carry the read that
forces absolute.

| Operation | Class | Reason |
|---|---|---|
| Coinbase tip (`payCoinbase`) | **relative** | blind credit; no read |
| Burnt base fee (`burnFees`) | **relative** | blind credit; no read |
| Value-transfer recipient credit (`misc.Transfer` AddBalance) | **relative** | blind credit; emptiness handled by `hasRelativeCredit` (Empty + EIP-161 see a pending credit), so it holds for EOA recipients too — no contract-or-coinbase restriction |
| SELFDESTRUCT beneficiary credit (`instructions` AddBalance) | **relative** | blind credit to the beneficiary; the amount is read from the *self*, not the beneficiary |
| **Sender charge** — gas buy, gas return (refund), transfer sender debit | **absolute (exception)** | reads the sender's nonce (== tx.nonce) and balance (≥ gas·price + value); the CanTransfer/sufficiency barrier. Deferred to in-order validation (`chargeSenderAtValidation`) and applied as one absolute write. The sole genuinely-coupled account per tx. |
| SELFDESTRUCT self debit (`instructions` SubBalance) | **absolute (exception)** | reads the account's full balance to move it out |
| `GetBalance` / `SELFBALANCE` / `BALANCE` | **absolute (the flip)** | reads → latches the account absolute for the tx |
| Block/uncle/miner rewards, withdrawals, DAO refund, genesis | **absolute (no benefit)** | block-end / one-time serial phase; no parallel concurrency to conflict with, so relative buys nothing — plain `AddBalance` is correct |

**Removed caveats (holdovers from before the model, not intrinsic):** `RecipientCreditedAtValidation`
(the worker skipping an EOA recipient's transfer frame and re-crediting it at validation) and the
validation-time recipient-credit fold. In the consistent model the recipient credit is simply a
relative write the worker applies inline — it combines with the fee automatically; only the sender
charge stays deferred, because only the sender is read.
