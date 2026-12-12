# CellStore — formal spec of Erigon's version-map OCC validation

Canonical, machine-checked model of the parallel-executor cell store (version map).
Three roles: (1) prove validation sound; (2) capture fork-conditional lifecycle rules
as parameters; (3) be the authoritative spec to point agents/devs at instead of
speculating from the subtle Go code.

Check: `lean CellStore.lean` (exit 0 = all theorems proven). Needs Lean 4.36.0 (see
`lean-toolchain`; install via elan).

Proven so far (core): `validate_sound` (version-only validation is sound given one value
per version), `#27103` as a formal counterexample (an R1 violation), realistic soundness
under dropped cells, R1-as-a-type-invariant (the collision is unrepresentable when the
baseline is kept structurally separate from the override cells), and — in the `Revert`
namespace — the **left-inverse law** `revert_restores_base`: reverting a committed burning
self-destruct restores the committed-base existence read. It is stated over `existsRead` (the
read the Go code performs), so it is falsifiable — `revertBuggy_breaks_law` proves the
regressed revert (keep the content-less cell) fails it. Scoped to this case: the create and
repeat-destruct paths revert by other journal entries (`deleteAddr`, `updateSelfDestruct(prev)`)
that never leave this leftover. The law a cell-model reorg must preserve rather than re-break
frozen signed history (the one the self-destruct consolidation dropped).

Companion: `erigon/execution/state/cell_store_rules.md` (rules R1-R8 + case catalog).
