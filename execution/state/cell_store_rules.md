# Cell-store rules (draft contract)

> **Status note (source discriminator required).** A cell-less balance/nonce/code-hash
> read is served from the `ValuesPath` account record (`accountValues`) and validated
> against that record **at its recorded version** via the `recordOverride` dispatch
> (`versionmap.go:recordOverride` + the `source == MapRead && recordOverride(path)` case in
> `validateReadImpl`). **The source that served the read must be recorded (R5) and
> validation must dispatch on it (R7).** R8 binds a value to a version *per source*; it
> does **not** make the field value a function of version *across* sources: the R12
> incarnation frontier can drop a dedicated field cell while the `ValuesPath` record
> persists at the same version, so a field read **served by a cell** must not fall through
> to the record — the record may hold a different value at that version. The `fromRecord`
> boolean was removed prematurely on the mistaken premise that R8 made the source
> irrelevant; the discriminator is reinstated as `ReadHeader.recordServed` (a read the
> record itself served), consistent with R5/R7. The R9 relative-balance /
> `resolveRelativeBalance` / deferred-credit material remains **forward-looking** — it
> lands in the balance-delta stack (`mh/balance-delta-pr2-build`), not this PR.

The version map is a cell-based store. The rules below define what an entry *is*,
how a read resolves, what it depends on, and how it validates. Today these rules
are spread across `readCore`, `readAccountInternal`, `validateReadImpl`, the
write view, and the create/set paths in `transaction_state` — each site re-derives
a fragment and annotates it with a comment. The logic leaks (the cross-path validation
probes, the equal-value-flush and valStatus patches) were rule-fragments bolted on where a
gap was noticed; the `fromRecord` flag was one of these and has since been removed in favour
of the `recordOverride` dispatch. The fix is to make the store the single authority: these
rules become **methods on the store**, callers stop re-deriving them, and each rule is pinned
by a write-side test.

## Entry classification

- **R1 — `account` is a READ.** It is the committed DB baseline at **origin**
  (immutable), resolved by R4 when no field cell covers the read. One production path
  breaks the "origin-only" reading and is part of the contract, not a footnote: the
  coinbase fee-revival path materializes an in-block `account` (`ValuesPath`) record
  stamped at a tx version, carrying real field values (R6 refinement). So an
  `account`-sourced read is **not** always the origin baseline, and validation must not
  assume it is — the recordServed discriminator (R5/R7) tells a record-served read from
  a field-cell read. The relative-balance work removes this materialized record at its root.
- **R2 — `selfDestruct` / `createContract` are WRITES.** Lifecycle, at the tx
  version. Existence, creation, and destruction are answered *here*.
- **R3 — field cells (balance/nonce/incarnation/codeHash/code/storage) are
  WRITES.** At tx versions.

## Resolution & recording

- **R4 — resolution.** A field read resolves to the latest cell at-or-below the
  reader (a write), else the `account` baseline (a read @ origin).
- **R5 — a read records the source that served it**, and nothing about other
  sources: a cell read records (field-path, tx-version); an `account` read records
  (account, origin). The recorded source — not a flag — is the discriminator.
- **R6 — creation is a flag-write, not an `account`-write.** A created account has
  `createContract = true` (write) + value cells for what it sets; `account` stays
  the DB baseline (absent). Its unset fields resolve to the baseline — absent,
  which equals their zero value, so no value is lost and no cell is allocated.

  **R6 refinement (found during extraction — characterized by
  `TestR6Refinement_InBlockMaterializedRecordServesRealCellLessField`).** The store
  as it stands also materializes an in-block `account` record carrying *real* field
  values at a tx version, outside creation: the coinbase fee-revival path
  (`exec3_parallel.go`) writes a `ValuesPath` account record with the credited balance and
  the live nonce, and does not always emit companion field cells (e.g. on Amsterdam,
  or when the version-map floor nonce already matches). A later cell-less field read
  then resolves that record's real value, at an in-block version — identical in shape
  to a field *cell* read at the same version. So the premise "a cell-less field read
  served by an in-block record is the baseline-absent zero" is false in production,
  and R6 does not by itself let a record-served read and a field-cell read be told
  apart by version. The record-vs-cell discriminator is therefore **required** (R5/R7): a
  cell-less balance/nonce/code-hash read is served from the `ValuesPath` record and validated
  against that record at its recorded version (`recordOverride` dispatch) **only when the
  record served it** — carried by `ReadHeader.recordServed`. R8 ties a value to a version
  *per source*, not across sources, so a read served by a field *cell* the frontier later
  drops must invalidate rather than match the surviving record — see "Extraction status" below.

## Validation

- **R7 — validation dispatches purely on the recorded source.** A cell-sourced
  read is valid iff that cell still holds at its recorded version. An
  `account`-sourced read is valid iff the DB baseline is unchanged **and** no cell
  has appeared below the reader (the origin / `hasNoCells` rule). No re-probing of
  other paths.
- **R8 — one `(value, status)` per version, per source** (the existing write-side invariant,
  `markCellComplete`), enforced at write time so validation stands on version alone. The versioned
  payload is the pair: the **value**, and the **status** that discriminates a live cell
  (`ValueChanged`) from a removal (`ValueDeleted`) at the same value — a live zero vs a destruct-wipe
  zero. A write that keeps the value but changes the status re-versions (`flushCell`'s balance
  re-version, tagged `spec:dependency_validation_sound`): else version-only validation could not tell
  a touched-empty account from a removed one and would accept a stale read. Status is written by
  execution **during a tx's single run** (a removal writes `ValueDeleted`, a touch `ValueChanged`);
  it is the lifecycle discriminator, not a value the BAL lists — which is why R16's seed immutability
  binds the **value** alone and a same-value status re-version is not an overwrite of a listed seed.
  (Folds the #25330 `valStatus` fragment into R8, as this section's "Why" note says it should.)
- **R9 — a balance cell carries a KIND flag that flips it between RELATIVE and ABSOLUTE**
  (mutually exclusive — never both), in the values base alongside the lifecycle indicators.
  A *relative* cell is a commutative delta on the read-only base (a transfer or fee credit);
  it carries no dependency on the pre-value, so concurrent relative writes to one account do
  not conflict. An *absolute* cell (SetBalance, create-reset, burning destruct) is a barrier
  that sets the value and cuts off everything beneath it. Balance resolves by folding the
  cells ≤ tx over the baseline — absolute resets, relative accumulates — a function of
  (baseline, cells) alone, never an in-block record. Relative cells commute; an absolute cell
  is order-sensitive (the barrier). (Not yet implemented in Go — Lean-proven, see "The rule
  the materialized record was missing" below; this is the write-side fix that removes the
  materialized record. It lands in the balance-delta stack, `mh/balance-delta-pr2-build`, and
  is independent of the already-completed `fromRecord` → `recordOverride` consolidation.)

  **R9 refinement — a relative record is not a lifecycle change (read-once stability).** A
  committed-storage read returns its *recorded* read (R5 read-once) rather than re-resolve, except
  when the account's lifecycle changed in-tx (create/destruct): re-resolving would re-record a
  version a concurrent writer may have diverged, which R7 (version-only) then validates against
  itself, masking the divergence. A *relative* balance cell writes a `ValuesPath` record but changes
  no storage-visible state, so it is **not** a lifecycle change and must not force re-resolution. The
  `wroteAccountLifecycle` gate therefore excludes a pure relative-delta record (balanceType ≠
  absolute); `TestWroteAccountLifecycle_RelativeDeltaIsNotLifecycle` pins it.

## Why this removes the leaks

`fromRecord` existed only because an in-block *created* account stamps `account` at
the creation tx version (violating R1/R6), so a cell-served field read and an
`account`-served field read could collide at one version and a flag was needed to tell
them apart. It is gone: a cell-less field read is served from the `ValuesPath` record and
validated against it at the recorded version (`recordOverride`), and R5+R7 separate the two
by recorded source alone. `#27103` then stops being a patch and becomes a consequence of
R1/R5/R6/R7. The equal-value-flush (#26784) and the now-folded valStatus (#25330, see R8) fixes are the same
shape — rule-fragments that belong inside R7/R8.

## Version vs value (what each observer requires)

Two observers consult a `(addr, path, tx)`: the **reader** (executes the tx) and the **validator**
(re-checks a recorded read against the committed run). They need different things, and separating
those needs is the whole point of this section.

- A **reader** needs a **value** (to run) and the **version** it bound to (to record for R5).
- A **validator** needs only the **version** (R7 is version-only — it compares versions, never
  values) and must resolve the *same* version the reader recorded, from the committed cells.

So the resolution splits into two requirements:

- **R4a — version needs cells + the base *existence* bit, never the base *value*.** The resolved
  *version* for `(addr, path, tx)` is a function of the **published cells** and **whether the committed
  base account exists** (a single boolean): with no cell ≤ tx, `origin` iff the base exists, else
  `UnknownVersion` (absent) — a destroyed account resolves via its lifecycle cell, not `origin`. It is
  **observer-independent** *provided the existence bit is sourced consistently*: a reader and a
  validator over the same cells and the same existence bit resolve the same version, and record/re-check
  it (R5/R7) **without** the base *value* (the account fields) being materialized. The version never
  depends on the account *fields* — only on cell presence and the existence bit.

  *(Correction found during extraction — `TestValidateRead_NilReadOfDestroyedAccount*`,
  `TestCommittedAccountReadAfterADroppedCreate*`: an earlier draft said "cells alone," but a live base
  resolves `origin` while an absent/destroyed one resolves `UnknownVersion`, so the existence bit is
  load-bearing. The bug is that this bit is sourced inconsistently — a reader reads it from the shared
  domain, a validator from the vm origin layer that is only seeded at flush — so a base that exists but
  has not been published yet is seen as absent by the validator. The fix is to seed the existence bit
  (R4c) into the shared origin layer at resolve time, not at flush.)*

  *(Refinement found during extraction — `TestBalanceReadOfACreateOverARemoval`: "the published cells"
  includes the account-lifecycle cell, which supersedes a lower field cell of the same account. A field
  (balance/nonce/code-hash) resolves from an in-block **creation** that sits above its floor cell — the
  creation reset the account, so the field is the created record's, versioned at the creation. The
  frontier normally hides a superseded cell, but a BAL seed cell is Done and immutable (R16), so the
  frontier cannot hide it; the creation can still share the seed's tx at a higher incarnation. So the
  supersede test is a **full-version** comparison (tx **and** incarnation), not the tx-only one storage
  uses — a seed field cell below a same-tx creation must still resolve from the creation, not the seed,
  or the recorded version binds to an immutable cell the validator can never see move.)*
- **R4b — value is a reader/view concern.** The *value* at a version is a separate lookup: for a cell,
  the cell payload (R8 binds it to the version); for `origin`, the committed base (R1: immutable, so
  it can never change the version). It is consulted by readers and by value-only views (fee/commitment
  sweeps that record no version), **never** by a validator.

Where version and value coincide — a **cell** carries both and R8 ties them — one lookup serves both.
Where they diverge — **`origin`**: the version comes from cell *absence*, the value from the base —
each is resolved from its own source and the two must not be coupled. Coupling them (resolving a
non-`origin` version when the base value is absent) breaks R7 agreement between a reader that holds
the value and a validator that does not.

> **Plain-English twin.** The committed base has two jobs: work out the **version** a read bound to
> (which only looks at *which cells exist*), and work out the **value** a reader actually needs (the
> base number). For a cell these live together. For the pre-block base they come from different
> places — the version from "no cell is in the way," the value from the committed DB. The bug let the
> version depend on whether the value happened to be loaded, so a reader that had loaded it and a
> validator that had not disagreed, and the read failed re-validation even though nothing changed.

## Method contract (names illustrative)

- `ResolveVersion(addr, path, tx) -> (source, version)` — the version authority (R4a). Pure over
  published cells; called by the **reader** (to record) and the **validator** (to re-check). Never
  consults a value.
- `ResolveValue(addr, path, tx) -> value` — the value authority (R4b). Cell payload, or the committed
  base at `origin`. Called by the **reader** and value-only **views**; never by the **validator**.
- recording helper applies R5 (store the served source + version from `ResolveVersion`).
- `Validate(read) -> validity` — applies R7 by re-running `ResolveVersion` and dispatching on
  `read.source`; it never calls `ResolveValue`.
- classification (R1–R3) is a property of the entry type, asserted by R8 at write.
- *(The former single `Resolve -> (value, source, version)` bundled both authorities; that bundling
  was the conflation — a validator got a value it must not depend on, and the version could tangle
  with value availability.)*

## Consolidation surface (sites that currently hold rule-fragments)

- `read_paths.go: readCore` — resolution + recording + wipe/SD special cases.
- `read_paths.go: readAccountInternal` — origin gate, `AccountFromBAL` marker,
  created-account-no-base-record, record-served field composition (no flag; the record
  supplies the field directly).
- `versionmap.go: validateReadImpl` — `recordOverride` record-served dispatch
  (`versionmap.go:2897`), `ReadIncarnation` / `ReadSelfDestruct` cross-path probes,
  `MVReadResultNone -> AddressPath` fallback.
- `versionmap_writeview.go` — write classification / values-from-floor.
- `transaction_state.go: CreateAccount`, `publishCreateDestructAsBalances`,
  `SetNonce` — the setting logic that stamps an `account` record at a tx version
  (R1/R6 violation) instead of letting the CC flag carry creation.

## Resolved: how a cell-less field read is served (was: where `fromRecord` fires)

A cell-less balance/nonce/code-hash read falls back to the `ValuesPath` record and reads
the field straight off it (`read_paths.go:653-659`) — for **both** pre-existing
(`account` @ origin) and in-block-created (`account` @ creation tx) reads, not create-only.
A field whose floor cell is a BAL seed *below* an in-block creation (R4a refinement,
`createSupersedesField` → `fieldFromCreatedRecord`) is served from the same record path: the
seed is Done and immutable so the frontier cannot hide it, but the creation still supersedes it,
so the read binds to the creation, not the seed.
No flag is stamped: the read is recorded as an `account`-sourced read (R5) and validated by
R7; R6 keeps a created account's baseline at origin so the created case folds into the same
path. Validation dispatches on the recorded source — `source == MapRead && recordOverride(path)`
in `validateReadImpl` (`versionmap.go:2897`) re-validates the field against the `ValuesPath`
record at the read's recorded version. The discriminator moved from a flag to the recorded
source, exactly as R5 specified.

## Extraction status (`recordOverride` dispatches; the source is recorded on the read)

The characterization pass found that the source discriminator was load-bearing for **two**
write-side shapes, not one:

1. **Created account** (fresh, empty record at the creation tx) — the R6 target.
   A cell-less field read here is value-identical to origin-absent (zero).
2. **Materialized record** (coinbase fee-revival; a real account at a tx version with no
   companion field cell) — NOT a fresh create. Its cell-less field read resolves a real,
   non-zero value and legitimately shares an in-block version with a field cell.

Both record-served shapes resolve the field from the `ValuesPath` record and validate against
that record at its recorded version (`recordOverride` dispatch), gated on `ReadHeader.recordServed`
so only a record-served read takes the fall-through. R8 ties a value to a version **per source**:
it does not make the field value a function of version across sources, so a read served by a
field *cell* the frontier later drops must invalidate — it cannot borrow the surviving record's
value at the same version. The `fromRecord` bool was removed on the mistaken premise that R8 made
the source irrelevant; the discriminator is reinstated as `ReadHeader.recordServed` (R5/R7). The
write-side removal of the materialized record itself is the separate R9 relative-balance work
(forward, `mh/balance-delta-pr2-build`).

### Scoping the coinbase materialization (why the record-as-source stays, but the flag goes)

The coinbase/burnt fee-materialization emits companion field cells only conditionally:
Balance always; Nonce only when `!Amsterdam` and a stale floor nonce differs from the
record's; CodeHash only in revival/destruct/absent cases; Incarnation never. For an
ordinary fee credit on a BAL (Amsterdam) block it emits **no** nonce or codehash cell, and
the AddressPath record is the authoritative source for those cell-less reads. The code gives
the reason directly: an unconditional field-cell emit would "add a spurious block-access-list
entry" and "diverge from the sealed map" — i.e. emitting the cells needed to remove the
cell-less fallback would make the write set disagree with the sealed BAL and fail block
validation. So option (a) (make the write side emit field cells so no record serves a
cell-less field) is **infeasible**: the record-as-field-source is a deliberate BAL-consistency
mechanism, not a leak.

Consequence: a cell-less field read resolving to the record that serves it (origin baseline
OR an in-block materialized record) is correct and necessary — the record stays a legitimate
field source. What is *not* necessary is a flag to mark it: **R6 is refined** to "a cell-less
field read records the source that served it (R5) and validates by that source (R7)," and the
`fromRecord` bool was accordingly removed in favour of the `recordOverride` dispatch.

### Decision (chosen path — option (c), landed)

- (a) emit field cells, delete the record-as-source — **infeasible**, breaks BAL. Ruled out.
- (b) consolidate `fromRecord` behind the store's `Resolve`/`Validate` methods, keeping the
  bool — safe, meets the governance goal.
- (c) **chosen and landed** — consolidate **and** replace the `fromRecord` bool with
  validation against the recorded source (what R5 already specifies: "the recorded source — not
  a flag — is the discriminator"). Realised as `recordOverride`: the cell-less field is served
  from the `ValuesPath` record and re-validated against it at the recorded version. Removes the
  flag and makes the discriminator principled, with no write-side
  change and no BAL risk.

The characterization anchors (created-account + materialized-record) and the Lean model stand
under (b) and (c). The `account`-is-a-read / lifecycle-is-a-write framing (R1/R2) is unchanged;
only R6's over-strong "resolves to origin-absent" claim is relaxed to "resolves to its serving
source, recorded per R5."

### The rule the materialized record was missing: a relative (delta) write

The materialized record is a symptom of a deeper rule gap. Every balance update today is an
**absolute** write: `AddBalance`/`SubBalance` read the current balance and record the new
absolute value (transaction_state.go). That read-then-write makes every credit a balance
*dependency*, which is why a hot recipient (the coinbase, a popular contract) forces either a
serialization point or the coinbase's strip-delta-rematerialize workaround — and the
rematerialization is what produces an in-block account record serving cell-less fields (the
record-served read now handled by `recordOverride`). The delta is already computed
(`StripBalanceWrite` returns write−read) but discarded; `calcFees` recomputes the sum as a
fresh absolute write plus the record. Removing the materialized record at its source is the
R9 write-side work in `mh/balance-delta-pr2-build`, below.

The missing rule keeps the base read-only and adds a write kind:

- **R1 holds** — the base account is a read @ origin, never stamped at a tx version.
- **R9 (new) — a balance cell carries a KIND flag (relative | absolute), mutually exclusive**,
  in the values base alongside the lifecycle indicators. One cell type; the flag flips its mode.
  A *relative* cell is a commutative delta on the base that does not depend on the pre-value, so
  concurrent relative writes to one account do not conflict. An *absolute* cell sets the value.
- **R4 refined** — a balance resolves by folding the cells ≤ tx over `base(read @ origin)`: a
  *relative* cell accumulates, an *absolute* cell (SetBalance, create-reset, burning destruct)
  resets and becomes a barrier that cuts off everything beneath it.
- **R7 refined** — relative deltas commute, so a reader that summed deltas is NOT invalidated by
  another relative delta inserted below it (the sum is order-independent). An absolute write is a
  barrier that does invalidate readers below it.
- **Existence stays a flag (R2)** — a fee credit that revives an EIP-161-removed account sets the
  liveness/lifecycle, it does not materialize an account record. Then the revived account's
  nonce/code/incarnation are unchanged from the base and a cell-less read resolves to the base at
  origin (R1/R4) — not to an in-block record.

With R9 + flag-existence, no in-block record is materialized to carry a summed balance or to
stand in for existence, so every cell-less field read resolves to the read-only base at origin.
That removes the shape-2 (materialized-record) counterexample at its source — the write side,
not the reader. The `fromRecord` flag is already gone (served now by `recordOverride`); R9
additionally removes the materialized record it stood for, so even the record-served path
collapses back to the read-only base. This is the *correct* form of option (a): not "emit
absolute field cells" (infeasible — spurious BAL
entries), but "model the credit as a relative write and existence as a flag," which emits fewer
writes, not more, and keeps the base read-only.

Open points to resolve before implementing R9 (consensus-critical): the committed value must
still equal the BAL's absolute per-index balance (BAL stores absolute post-values, so the delta
model is internal and must resolve to the same absolute at commit); SetBalance / create-reset /
burning-destruct must be explicit absolute barriers; and the relative/absolute distinction has
to be represented in the write cell and respected by validation and commitment.

### BAL is build-then-check, and the layering (settled)

The BAL is not a separate write-vs-check codepath for balance values: it is **always built from
execution output** (`balBuilder.Add` per tx, balance leg `applyWriteBalance(w.Val, index)` off the
**writeset**, recording the **absolute post-value per index**), then **cross-checked against the
header's BAL commitment** (`bal.Process` → `ErrInvalidBlockAccessList`). A block arriving with a BAL
is additionally pre-seeded into the version map (`SeedAddresses`/`SeedEmptyRemovals`,
`AccountFromBAL` markers) so the access set is known up front.

So the layering (Mark): **the writeset is relative, the version map is absolute.** A tx records its
balance change as a relative delta in its writeset (no pre-value read → OCC sees no balance
dependency → concurrent credits to one account don't conflict); the sequential apply folds that
delta onto the prior absolute into an **absolute** version-map cell; the BAL's absolute per-index
value is then just the version map's absolute state, so **parity is automatic**.

**No speculation on a BAL block** (the access set is pre-seeded, so there are no OCC re-runs)
means the "does the vm need to carry the delta so a speculating reader can fold it" question is
**moot**: nothing reads an unapplied credit mid-flight, so the vm is simply absolute. The R9 kind
flag therefore belongs on the **writeset balance write**, consumed at apply (fold → absolute vm)
and at BAL build (the absolute is recorded); it does **not** belong on the version-map cell. (The
first Go increment put the flag on the vm cell — the speculation-path variant — which this
supersedes for the BAL model.)

## Methodology: test-driven reverse engineering

The rules above are assumptions. The ~92 special-cases in the catalog below encode
behaviors that are already in production (and consensus-validated by being there).
We do not extract against the assumed rules — we **characterize each case as a test
first**, then refactor against the green suite.

- **Characterize the OUTCOME, not the mechanism.** A characterization test asserts
  the resolved value / read validity / write classification an existing case
  produces — never `fromRecord`, a specific cross-path probe, or an internal flag.
  Extracting the rules into store methods is then free to change the mechanism as
  long as every outcome stays green.
- **A case whose outcome R1–R8 cannot reproduce REFINES the rules** — flag it, amend
  the rules, re-run. This is the expected way the rule set grows, not a failure.
- **Order:** catalog → characterization test per case (green on current code) →
  check each against R1–R8 → refine rules → extract fragments behind the store
  methods, suite staying green → delete read-side special cases as a consequence
  (outcomes unchanged). The `fromRecord` flag has already been deleted this way, replaced
  by the `recordOverride` dispatch; the cross-path probes are the remaining targets.

## Use-case catalog (first pass — verify each case against code when writing its test)

Rule-bearing clusters first (they bear on R1/R5/R6/R7 — the #27103 core):

- **record-served field / field-folded-onto-record (R5/R6/R7):**
  - read_paths.go:653-659 — cell-less balance/nonce/codeHash read falls back to
    `readAccountInternal` and reads the field straight off the `ValuesPath` record (no flag).
  - versionmap.go:2715-2721 `recordOverride` + versionmap.go:2897
    (`source == MapRead && recordOverride(path)`) — the record-served read re-validates
    against `ValuesPath` at the recorded version.
- **origin / base-of-block seeding (R1):**
  - read_paths.go:829-855 seedOrigin; :816-827 destructed-origin gate (absent, not
    recorded as AddressPath); :805-814 seedStorageOrigin; :736-757 AccountFromBAL
    reads base through for field values.
- **in-block-created account (R6):**
  - transaction_state.go:2019 CreateAccount stamps AddressPath at txIndex (not
    origin); :2047-2060 synthetic balance read; :2059 synthetic incarnation read;
    read_paths.go:30-32/60-62 fresh storage/code; :475-483 storage cleared-by-create.
- **cross-path dependency probe (R7 — candidate leaks):**
  - versionmap.go:2369-2384 AddressPath↔SelfDestruct; :2385-2392 IncarnationPath
    revival; :2292-2302 origin cross-check; :2313-2343 balance-under-destruct;
    :2347-2350 nonce-under-destruct; read_paths.go:525-550 torn-read via AddressPath.

Consensus-behavior clusters (must stay green; likely REFINE the rules):

- **self-destruct wipe:** read_paths.go:233-243, 293-355, 444-454, 587-595;
  versionmap.go:970-1007, 2249-2268.
- **revival after destruct:** versionmap.go:1371-1386; read_paths.go:293-354;
  transaction_state.go:1141-1170.
- **EIP-8246 balance-preserving destruct:** versionmap.go:974-983, 2328-2338,
  2432-2446, 1516-1522; transaction_state.go:2175-2217; versionmap_writeview.go:240-262.
- **EIP-161 touched-empty removal:** transaction_state.go:2236-2318 (withhold/encode
  removals, createdSelfDestructEmpty).
- **AccountFromBAL seeding:** versionmap.go:751-760, 2456-2488, 2281-2286;
  versionmap_writeview.go:184-196.
- **code/codesize wipe:** read_paths.go:605-623, 92-110; versionmap.go:2260-2268;
  transaction_state.go:898-923 (EIP-6780 same-tx codehash).
- **storage cleared-by-create:** read_paths.go:475-483, 597-599, 1116-1131;
  versionmap.go net-absent 1524-1550, 2366-2371.
- **equal-value no-bump / valStatus:** versionmap.go:1552-1568 flushCell,
  170-194 putCell, 974-983.
- **read-once pinning:** read_paths.go:423-437; transaction_state.go:1114-1139.
- **EIP-7702 delegation:** transaction_state.go:898-923, 959-972.

## Coverage map (the safety net already largely exists)

`execution/state` has **674 test functions**. The reverse-engineering is therefore
mostly a MAPPING problem: the existing suite already pins most rule outcomes. Add
tests only for genuine gaps. Representative existing coverage per rule:

- **R1 baseline@origin** — `TestAccountOriginSeedsOnce` (origin sits at -2, pre-block
  value), `TestVersionMapViewServesAccountWithoutAddressCellFromOrigin`,
  `TestR1_PreexistingFieldReadBindsBaseline_StaleOnCellBelow` (new).
- **R4 resolution (cell > baseline)** — `TestResolutionCellOverridesRecord` (new),
  `TestValueTiebreaker_*`, `TestBaseStateReadConsistency_NoReResolve`.
- **R6 in-block create** — `create_account_characterization_test.go`
  (`TestCreateAccount_FreshEOA/FreshContractBumpsIncarnation/OverExisting*/CarriesSameTxCredit`).
- **R7 cross-path SD-wipe / revival** — `TestCodeSegment_LowerTxSelfDestructInvalidatesTheRead`,
  `destruct_wipe_consistency_test.go`, `TestVersionedAccountView_RevivalDropsPreDestructNonce`,
  `TestCreditAfterADestructReadsAFreshNonce`, `TestBaseReadOfZeroIsStaleAfterADestruct`.
- **R11 append-only; retraction is an incarnation; the access list is a one-time seed** — the
  version map only grows between seam-resets: a published cell is never mutated or removed. A
  re-execution takes a new incarnation, and a new incarnation **retracts every prior write of that
  txIdx** — a read resolves only cells at the txIdx's current incarnation, so a field the re-run no
  longer writes falls through the version chain to the access-list **seed** (a single origin-level
  write) or base. This FORBIDS: `DropWrite`/`deleteCell` (deleting a dropped write's cell — a
  mutation lock-free floor readers race) and `resetToSeed` (re-injecting a BAL-derived value
  mid-flight — coupling the access list into resolution). Both are unnecessary once the read gates
  on the current incarnation: a dropped write resolves to the access-list seed because the seed is
  a resolvable origin cell, not a splice. Formal: `spec/cellstore/CellStore.lean`
  `AppendOnly.dropped_write_resolves_to_seed` + `no_gate_reads_stale` (the gate is load-bearing) +
  `reseed_is_redundant` + `delete_required_iff_read_is_blind` (adjudicates: the drop/reseed is
  illegal iff the read is incarnation-gated, required iff it is blind — reducing the question to
  one checkable fact about the Go read path). Status: SPEC states the invariant; the code
  (incarnation-gated read, one-time origin seed, removal of the drop/reset machinery) follows it.

- **R12 a floor read skips a superseded cell by reading the frontier, not by mutating the store** —
  the single invariant R11 reduces to. The per-txIdx **frontier** `hw(txIdx)` is a HIGH-WATER
  RUN-COUNT: the highest incarnation a run of the tx has flushed (monotone, bumped on re-run,
  appended — it mutates no cell). `hiddenFromFloor` decides visibility: a **Done cell is never hidden,
  at any incarnation** (the flag is checked before the frontier, so a committed cell below the
  high-water is still visible); any other cell is hidden iff the run that flushed it is below the
  frontier. `readFloor` descends the cells, **skipping a hidden cell and continuing to the next lower
  cell** — a hidden cell does not fall straight to the seed; the seed is reached only when every cell
  is hidden. Consequences: retraction (a superseded write is invisible with nothing removed), **only
  estimates can be dropped** (a Done cell is visible regardless of incarnation — structural, not a
  remembered rule), and the **validation clash** (a recorded read is invalid once the live cell's
  version moves past the incarnation it saw). This replaces the reader-side mutation (`deleteCell`
  marking a cell deleted in place, which lock-free floor readers race — the two `versionmap.go`
  panics) with a reader-side **read** of the frontier; no delete flag remains.

- **R12 refinement — the incarnation is a version for validation and a run-count for the frontier.**
  A cell's incarnation (`WriteCell.state`) is a VERSION: a value-equality class the validator compares,
  never comparing the value (value-free validation, R8 / `value_tiebreaker_redundant`). The frontier
  needs a different quantity — which run flushed the cell — so the cell also carries that run as
  `WriteCell.flushInc`, and `hiddenFromFloor` compares `flushInc`, not the version, to `hw`. The two
  coincide for an ordinary cell and diverge only for a **keep-version flush**: an equal-value re-run
  keeps its predecessor's version (so a reader of the unchanged value stays valid without a value
  compare) but records the current run as `flushInc`, so the frontier it raised does not hide the
  cell — the latest run did write this value. The flusher is the discriminator, not the version: a
  slot the latest run re-wrote (same value) stays visible (`flushInc = hw`), while a slot the latest
  run did **not** write is hidden (`flushInc < hw`) — both leave the version below the frontier, so
  only the flusher tells "wrote the same value again" from "did not write it", and the re-run's
  omission is itself the retraction (nothing is removed). Without this split the frontier would hide an
  equal-value re-run's write, so a later reader would fall through to base and validation would accept
  the stale read (sound only because the finalize re-validation (R12a) re-runs it). Model fidelity
  (these are definitional — each is a single `simp` of the definitions; they establish that the Lean
  `hidden`/`readFloor` faithfully mirror the Go `hiddenFromFloor` + descending scan, NOT that the
  frontier is correct — a mutant with the old `cell.inc < hw` check fails them): `spec/cellstore/CellStore.lean`
  `AppendOnly` — `done_never_hidden` (any incarnation), `superseded_invisible` +
  `scan_continues_below_hidden`, `equal_value_rerun_visible` + `keep_version_visible_and_valid` (the
  refinement), `flusher_not_version_discriminates` (the abandoned-vs-keep-version contrast),
  `revalidate_clash_on_move` (version-based validation).
  Status: SPEC + code (the frontier, `flushInc`, and gated `readFloor`/`validateReadImpl` are in `versionmap.go`).

- **R12a a committed write is valid only if its read-set re-validates against the FINAL predecessor
  state — validated unconditionally at the finalize boundary, never assumed from dirty-tracking.** A
  tx's writes are a deterministic function of its read-set, so the write is valid iff every value it
  read still equals what the final committed predecessor state holds (compared by version, the R8
  proxy for value). The one place every predecessor `< tx` is final is the in-order finalize
  boundary, so that is where validity is *established*: re-validate every tx there. The per-tx
  frontier (R12) does **not** license skipping that re-validation for a tx with no *observed* write to
  its read cells. `live(W)` is per-tx and bumped before the re-run republishes; a re-run that
  re-writes a cell transiently leaves it below the frontier (hidden) before the new incarnation is
  appended, so a concurrent lock-free reader can fall through **past** the re-running writer to a
  lower one and record its dependency there. The high-water frontier cannot distinguish "abandoned"
  from "being re-written right now" — that is only knowable after the re-run's flush completes — so a
  "clean" tx (no observed write to a read cell) is **not** provably still valid. The removed
  reader-side mutation (`DropWrite`) hid this by deleting only the genuinely-abandoned cells per-path
  under lock, keeping re-written cells visible until atomically replaced; the append-only frontier has
  no equivalent, so completeness of any dirty-tracking skip is not guaranteed. Consequence: the
  finalize re-validation is unconditional; the dirty-tracking skip (`markReadersDirty` + a per-tx
  `revalidate` flag gating the re-check) is **removed**, not patched. Re-introducing such a skip
  requires a spec-level proof that (a) *clean ⟹ still valid* is a theorem under the concurrent
  frontier, and (b) it provably reduces work or memory — not a faster benchmark. Status: SPEC + code
  (`advanceCoinbaseAndFinalize` re-validates every tx; the skip machinery is deleted).

- **R13 only flush mutates the version map; any other mutation is invalid** — the ENFORCEMENT form
  of R11/R12, and the detector for a spec break. The sole operation permitted to change version-map
  state is **flush** (`FlushWrites`): a tx publishing its write-set at its incarnation (estimate),
  and its commit-time advance to complete. Flush is purely additive — it appends cells and advances
  the monotone per-cell status and the frontier; it never removes or rewrites a published cell. Any
  version-map mutation **not performed by flush is a spec break by definition** — this is what makes
  detection decidable: it keys on *who mutates*, not on the mutation's shape, so it catches even
  `resetToSeed` (which publishes a fresh cell — append-shaped — but from `DropWrite`, not flush).
  `deleteCell`/`DropWrite`/`resetToSeed`/`clearLifecycleCell` and the mid-block `cells.Delete` are
  all mutations outside flush, hence all invalid. Enforcement: the exported direct writers
  (`WriteChanges` and the `WriteBalance`/`WriteNonce`/… family it drives) seed the BAL **once at
  block-start, before any concurrent reader** (the one-time origin seed, R11/R16); during execution
  flush is the only mutator, and `putCell`/state-advance are unexported and, there, called only by
  flush. The store has no mid-block cell delete at all (the method is removed —
  `delete_required_iff_read_is_blind` proves it unnecessary under gated reads; the seam uses a
  wholesale `reset()` when no readers exist). The remaining
  enforcement is not yet built: a ruleguard flagging any version-map write outside the flush
  implementation as
  `spec:R13`, and an `AssertEnabled` guard panicking on a non-flush mutation at runtime. Status:
  SPEC — the surface-narrowing (unexported mutators, `FlushWrites` the only exported entry) is the
  realized code migration that makes R11/R12 checkable at all; the ruleguard + runtime assert are
  the intended enforcement and are not yet present.

- **R14 the BAL is a read-only input; execution never writes it** — the Block Access List is an
  input to execution, invariant throughout. It seeds the version map **exactly once**, at block
  setup (`SeedEmptyRemovals`/BAL pre-population: BAL + pre-block base → origin
  cells). Thereafter it is a read-only **validation oracle** (`validateAccountAtSeed` compares
  execution output to it per index); no execution-phase path writes BAL-derived values into the
  version map. `resetToSeed` violated this: it ran during execution (from `DropWrite`) and re-read
  the BAL (balance/nonce/code changes, the derived storage seed)
  to re-inject a per-tx value into a dropped cell — a second, mid-execution
  consumption of the input. This is strictly worse than `deleteCell`: beyond the reader-side
  mutation (R13), it couples the input oracle into the mutable execution path, so execution stops
  being a pure function of (seeded origin state, txs) and depends on re-reading the BAL on each
  drop. The one-time seed (R11) is exactly what makes it unnecessary: on a drop the read falls
  through (R12) to the origin seed cell the seed phase already placed, recovering the BAL value by
  **reading** the one-time seed, never re-consuming the input. "BAL is a one-time write" (R11) and
  "BAL is a read-only input" are the same statement from two sides. Enforcement: BAL→versionMap
  writes occur only in the `Seed*` functions (seed phase); a ruleguard/assert flags any BAL read
  reached from an execution-phase mutator as `spec:R14`. Status: DONE — `resetToSeed` and its
  BAL-read helpers are removed, so no execution-phase path consults the BAL; the frontier (R12)
  recovers the seed by reading it, never re-seeding. **Source: this rule ENCODES EIP-7928, it does not define it —
  the BAL-as-read-only-input semantics are the EIP's, and the executable conformance oracle is the
  EEST `tests-bal` fixtures run by `make eest-devnet` (CI `eest_devnet` shards). Unlike R11–R13 (our
  own version-map model, proven in Lean), R14–R15 are faithful encodings of an external contract;
  they must trace to EIP-7928, not to recollection.**

- **R15 with a BAL each tx runs exactly once; published writes equal the BAL; intermediate values
  are unconstrained** — a validated BAL carries the full access list and every tx's post-state
  writes, so seeding (R14) makes every read satisfiable on a tx's **first** run: each tx executes
  **exactly once**, incarnation never bumps, and validation is simply *published writes == BAL*.
  (An invalid BAL causes no re-run — the tx runs once against the seed, diverges, and the block is
  **rejected**.) Consequence: in BAL mode the R12 frontier is constant, retraction never triggers,
  and `DropWrite`/`resetToSeed` cannot legitimately fire — their existence as the BAL branch means
  the current code re-executes in BAL mode and patches the fallout, exactly backwards. **Caveat —
  the BAL publishes the LAST write** (EIP-7928 records the post-transaction value per (account,
  path), not intermediate writes): a tx's intermediate internal values (repeated SSTORE to one slot,
  intra-tx destruct/revive churn) are unconstrained by the BAL and are **tx-local** — they live in
  the journal/dirty state and are **never published** to the version map, which holds only the last
  write (= the BAL value, already how flush publishes the final write-set per R13). So "output ==
  BAL" is **last-write** equivalence; two runs reaching the same last write per slot but differing
  internally are both BAL-valid. Run-once is sound *because* of the caveat: txs read only each
  other's published last write, never intermediate values, so no tx's correctness depends on
  another's internal churn — the one thing the BAL leaves free is the one thing no other tx can
  observe. Status: SPEC; run-once BAL execution (seed + validate, no speculative re-run in BAL mode)
  is the code migration. **Source: EIP-7928 (last-write-per-tx is the EIP's, not ours); conformance
  oracle = EEST `tests-bal` via `make eest-devnet`. See R14's provenance note.**

- **R16 a listed BAL value is immutable to execution; a differing flush is a stale estimate or a
  block-invalidating mismatch, never an overwrite** — the access list LISTS a post-state value per
  (account, path) at the tx that writes it (EIP-7928), and the seed phase publishes it as a Done cell
  carrying the `seededCell` bit (set only in `WriteChanges`, for storage/balance/nonce/code/codeHash/
  codeSize). That listed value is the tx's authoritative output (R15 last-write). Under R15 a BAL
  block tx runs **exactly once** (seeding makes every read satisfiable on the first run), so a flush
  that would write a DIFFERENT value to a listed seed is **not** a stale read that re-runs — BAL
  blocks are not re-run — it is a **divergence from the BAL, and the block must be rejected**. The
  divergence has to be rejected *by two different mechanisms depending on the path*, and conflating
  them was a long-standing hole: keeping the seed immutable without also *noticing* the divergence
  honors the listed value downstream but silently accepts a block whose execution contradicts it —
  the "fix it on read" anti-pattern this spec exists to forbid.

  - **Paths the computed-BAL hash rebuilds from `TxOut`** (balance, nonce, storage) — the
    computed BAL is regenerated from the run's recorded writes (`built`/`vio`, i.e. `TxOut`), NOT
    from the version-map cell (`execution/bal/process.go`), so a divergent write changes the
    computed hash and the header cross-check rejects the block.
  - **Paths the computed-BAL resolves from the floor cell** (code, codeHash, selfDestruct) —
    `versionMapWriteView` reads these from the floor, which R16 keeps as the *immutable seed*. The
    computed BAL therefore hashes the seed, not the divergent execution output, and the hash check
    **cannot see the divergence**. This path must be **noticed directly**: the authoritative (`Done`)
    flush records a `seedViolation` (`markSeedViolation`), and `bal.Process` surfaces it as a block
    access list mismatch (`ErrInvalidBlock`). An intermediate estimate may carry a not-yet-final
    value (a cell written more than once within a tx), so only the complete flush marks a violation.
  - **The commitment computed ahead from the BAL** (`committer.go` `computeBlockFromBAL`) — in
    BAL-driven mode the committer builds the state root *from the access list* before execution
    finishes. A root that does not match the header is ambiguous: it is either a wrong BAL or a wrong
    header root, and compute-ahead has no execution-derived root to tell them apart. So it does not
    classify the error itself — it declines to publish ahead and falls back to incremental
    validation, where the authoritative checks run once execution finishes: the incremental root
    check reports a wrong trie root, and the seed-violation notice surfaces a block access list
    mismatch for a listed value execution did not reproduce. Which error a rejected block reports is
    specified separately as a precedence lattice (serial order as a precedence value, independent of
    when a check runs) in
    [`../stagedsync/block_validation_errors.md`](../stagedsync/block_validation_errors.md); the
    seed violation is its P2b check and takes precedence over the P3 wrong-trie-root.

  So the listed seed is never legitimately overwritten; keeping it immutable means a divergent tx
  does not corrupt the value downstream txs read — they keep reading the authoritative BAL value
  while the block is rejected (by hash for `TxOut` paths, by the seed-violation notice for
  floor-resolved paths). This is why the drop/reset restoration machinery (`resetToSeed`, the
  net-zero `resetCell`, `DropWrite`/`dropUnwritten`) is unnecessary: it exists only to reconstruct a
  seed a re-running speculative run destroyed by overwriting it — a seed that is never overwritten,
  on a block that never re-runs, never needs reconstruction. R16 (seeds immutable) and R15 (run-once)
  are two halves of the same statement: together they make R14 (no mid-execution BAL re-consumption)
  hold with no drop, no reset, and no re-read of the input.

  **Exceptions — cells that are NOT listed values (`!seeded()`) and that execution legitimately
  refines:**
  1. **Existence markers** (`WriteAddressExists`: ValuesPath, `AccountFromBAL`, value
     non-authoritative) — a placeholder asserting the account exists; the authoritative account record
     replaces it.
  2. **Derived removals** (`SeedEmptyRemovals`) — an EIP-161 emptiness INFERENCE, not a listed value;
     execution refines it (a live balance-0 re-versions the inferred deleted balance-0).
  3. **Same-value status re-version** (`eq(value)` true) — a removal re-versions a cell's status
     without changing its value; permitted because the value — the thing the BAL lists — is unchanged.

  The signal is `ci.seeded()`: all three exceptions lack the bit, so the guard
  (`seeded() && value-differs → keep the listed value`) exempts them structurally, not by special
  case. Enforcement: the sole flush site (`flushCell`) keeps a listed seed over a differing write; the
  `!vm.HasBAL` exemption in `putCell`'s Done→Estimate assert becomes a true assert — a differing
  overwrite of a listed seed never reaches `putCell`. **Source: ENCODES EIP-7928 (the listed value is
  the tx's post-state, authoritative); conformance oracle = EEST `tests-bal` via `make eest-devnet`.
  See R14's provenance note.**

- **R10 revert is a left-inverse** — reverting a self-destruct must restore the marker to its
  pre-destruct value, and drop the account's ValuesPath cell when that leaves it contentless, so the
  account reads its committed base again; a content-less bare marker left behind reads as a removal.
  The create path reverts separately by `deleteAddr` (`kindCreateObject`).
  Formal: `spec/cellstore/CellStore.lean` `Revert.revert_restores_base` stated over `existsRead`
  (the Go read) + `Revert.revertBuggy_breaks_law` (falsifiability — the regressed revert fails
  it). Code: `WriteSet.restoreSelfDestruct` sets the marker to `prev` and drops the cell iff
  `accountValues.contentless()`, called once from the `kindSelfdestruct` revert (`journal.go`). The
  allocating destruct (`prev=false`) clears the marker and drops the now-contentless cell; a repeat
  destruct (`prev=true`) restores the marker, which is never contentless, so the cell is kept. One
  cleanup path, so the drop no longer depends on how the revert routed here (previously two
  functions — `DelSelfDestruct` dropped, `updateSelfDestruct` did not — safe only via the
  `committed == !prev` invariant). Coverage: `TestRestoreSelfDestruct_DropsIffContentless` (the
  unified contract), `TestBurnSelfDestructRevert_AccountSurvives`,
  `TestNoMaterialize_RevertedRepeatDestructAfterBurnKeepsBalanceDeleted` (the repeat-destruct path),
  `reverted_create_phantom_test.go` (`TestRevertedFreshCreate_NoPhantom`/`TestRevertedRecreate_NoPhantom`),
  `TestEIP8246PreserveSelfDestructRevert`.
- **R8 one-value-per-version / drop** — `TestOneValuePerVersion_WriteSide/StorageCell…`,
  `TestDropWrite*` (re-seed on drop).
- **recordOverride / field-folded** — `TestFieldReadOfADroppedCellIsInvalid`,
  `TestValidateRead_FoldedNonceChangedOrEstimateInvalidates`,
  `TestValidateReadSet_BaseReadOfQuietAccountPathSkipsValidation`.
- **EIP-8246** — `TestEIP8246_*`, `TestReadRule_A3_*`. **EIP-161** —
  `TestEIP161*`, `TestEncodeExistingEmptyRemovals_*`, `TestFinalizedWritesWithholdCreatedEmptyAccount`.

## Align with the existing read-rule taxonomy (do NOT fork a parallel scheme)

`read_rule_test.go` already defines a NAMED, tested read-rule set for destroyed/removed
accounts — **A** (SD / EIP-8246 field+storage legs: committed base suppressed, only
at-or-above-destruct writes surface), **B** (post-removal writes visible, base
suppressed), **XB** (removed-account committed-storage wipe, prev-block cascade).
Known members: A1 (burn SD wipes committed storage), A3 (EIP-8246 no-burn keeps only the balance; nonce,
code hash and storage cleared), B3 (post-removal write visible, base suppressed), XB1/XB2/XB4
(removed-account storage wipe / non-removal-touch guard / prev-block cascade).

These are precisely the **lifecycle refinements of R4/R7** (how resolution/validation
treat a destroyed/removed account). So the unified rule set is: **R1–R8 structural**
(read/write classification, resolution, validation, one-value-per-version) **+ A/B/XB
lifecycle** (destruct/removal base-suppression). Keep A/B/XB names; the Lean model's
lifecycle clusters formalize exactly these, fork-parameterized.

## Safety-net conclusion

For the extraction (move rules behind store methods — `fromRecord` already replaced by
`recordOverride`, cross-path probes still to go), the net is: the 674 existing tests + the
named A/B/XB read-rules + EEST-with-
asserts + the differential fuzzer + the Lean soundness proof. That is adequate to start
extracting *outcome-preservingly* — the gate is "all green + Lean green," and any outcome
that must change is a deliberate, documented rule refinement.

## Governance: specified behaviour ↔ proven coverage ↔ enforced in CI

The destination: a theorem set as close to complete as we can, and a mechanical pin
so we can say "this is the specified behaviour and this is the test coverage proving
the code fulfils it." Four parts, all machine-checked:

1. **Specified behaviour = the Lean theorem set** (`cell-store-lean/CellStore.lean`).
   Lean's totality checker guarantees the case partition is EXHAUSTIVE — a
   non-exhaustive `match` won't compile — so "as complete as we can" is measurable,
   not a hope. Read-rules are named by ID (A1/A3/B3/XB1/XB2/XB4, …).
2. **Proven fulfilment = the Go tests** named `TestReadRule_<ID>_*`, one (or more) per
   specified rule.
3. **The pin, in CI = `TestSpecCoverage_EveryReadRuleHasATest`** — bidirectional:
   fails on a specified rule with no test (gap) AND on a `TestReadRule_<ID>_` naming a
   rule the spec doesn't list (orphan/drift). `specReadRules` mirrors the Lean rule set
   (regenerated from Lean, which is the source of truth). Growing the Lean partition
   adds an ID, which then demands a test — the loop closes itself.
4. **The lint rule (post-extraction regression guard):** once the reader is clean (rule
   fragments moved behind the store methods — `fromRecord` already removed via
   `recordOverride`, cross-path probes still to go), a
   ruleguard rule forbids RE-INTRODUCING read-side special cases — a cross-path `vm.Read*`
   probe or a value comparison inside the read/validation path. Its message: *"cell-store
   read/validation behaviour is specified in cell_store_rules.md and proven in
   cell-store-lean — change the spec and add a `TestReadRule_<ID>_` test; do not patch the
   reader."* This is what stops the logic leak from coming back: you cannot add a plausible
   read-side patch; you must go through the spec process.

Net effect: the subtle code stays specified, the spec stays proven-complete, coverage is
measured against the spec (not a bare count), CI catches any divergence, and new changes
are forced through the spec instead of accreting as scattered patches.

## Next PR in the stack (after this lands)

Once this lands, the next PR must review how the **account-change bitmaps** work and integrate
them with this scheme. The relative/absolute balance record (R9) and the `accountValues`
composite change what a per-account change looks like, so the dependency/change bitmaps have to
be reconciled with it rather than tracking the old per-path absolute writes.

## Open question (for Mark)

The catalog is an agent first-pass; every case gets verified against the code when
its characterization test is written (consensus-critical — no test from an
unverified trigger).
