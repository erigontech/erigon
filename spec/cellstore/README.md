# CellStore — formal spec of Erigon's version-map OCC validation

Canonical, machine-checked model of the parallel-executor cell store (version map).
Three roles: (1) prove validation sound; (2) capture fork-conditional lifecycle rules
as parameters; (3) be the authoritative spec to point agents/devs at instead of
speculating from the subtle Go code.

Check: `lean CellStore.lean` (exit 0 = all theorems proven). Needs Lean 4.36.0 (see
`lean-toolchain`; install via elan).

Proven so far (core): `validate_sound` (version-only validation is sound given one value
per version), `#27103` as a formal counterexample (an R1 violation), realistic soundness
under dropped cells, and R1-as-a-type-invariant (the collision is unrepresentable when the
baseline is kept structurally separate from the override cells).

Companion: `erigon/execution/state/cell_store_rules.md` (rules R1-R8 + case catalog).
