# Traceability: spec rule → code → test

The README names four artefacts and calls the fourth "an observable event trace,
so a running implementation can be shown to match it, or not". This is the start
of it: one row per rule, saying where the rule lives, what implements it, and
whether that implementation actually runs.

## Rule IDs are the Lean declarations

A rule is named `<Module>.<declaration>` — `Quorum.mayAdvertise`,
`Ownership.owner`. No separate numbering, because a hand-kept ID space drifts
from the thing it names, and the end state reads these out of the Lean AST.

In Go, the implementing site carries a tag:

- `// spec:Quorum.demote` — implements the rule.
- `// spec:deprecated:Quorum.demote` — knowingly does not. The tag names the
  rule it breaks, so divergence is recorded rather than silent.

The tags are seeded by hand and meant to be consumed by a generator, not read as
prose. They are the one exception to the repo's comment policy: a machine marker,
not narration.

## The column that is not in the upstream process

**Production entry** — the call path that reaches the implementation on a real
node, not in a test. It is here because of a defect this table was written in
response to: the content-root and residency producers were implemented,
correct, and covered by passing tests, yet ran on no real node, because their
only caller was a test-harness binding. The live manifest carried roots on 0 of
517 entries. A `// spec:` tag on the function would have been truthful and still
missed it.

So the lint this is heading for is two checks, not one: *is the rule
implemented*, and *is the implementation reachable from a production entry
point*. A rule whose Production entry column is empty is not covered.

## Status values

| Status | Meaning |
|---|---|
| `live` | proven in Lean, implemented, reachable in production, tested |
| `unreachable` | implemented and tested, but no production entry — not delivered |
| `unspecified` | implemented and tested, but no Lean rule to check it against |
| `unimplemented` | proven in Lean, nothing implements it yet |

## Archival.Quorum

| Rule | Go | Production entry | Test | Status |
|---|---|---|---|---|
| `Quorum.floorFor` | `db/snapshotsync/canonical_view.go` `CanonicalView.quorum` | `NewCanonicalView` ← `node/eth/backend.go` | `db/snapshotsync` | `live` |
| `Quorum.learn` | `canonical_view.go` `CanonicalView.Observe` | `manifest_exchange` consumer gate | `db/snapshotsync` | `live` |
| `Quorum.hasQuorum` | `canonical_view.go` `CanonicalView.IsCanonical` | storage flow canonical oracle | `db/snapshotsync` | `live` |
| `Quorum.demote` | `canonical_view.go` `CanonicalView.Demote` | unwind path | `db/snapshotsync` | `live` |
| `Quorum.offer_does_not_confer_quorum` | `node/components/manifest_exchange/consumer_gate.go` `CanonicalValidator` | `Provider.SetCanonicalValidator` ← `backend.go` | `manifest_exchange` | `live` |
| `Quorum.mayAdvertise` | `db/downloader/chaintoml_v2_servable_filter.go` `FilterManifestByServable` + the lifecycle Advertisable gate | publish round | `db/downloader`, `node/components/storage` | `live` |

Unmapped in this increment: `Quorum.strictMajority`, `at_most_one_quorum_per_coord`,
`split_vote_promotes_nothing`, `mayRetire`, `held_set_survives_a_transition`,
`no_retirement_without_quorum`, `floorAtHighWater`,
`high_water_blocks_shrink_promotion`, `below_minimum_promotes_nothing`,
`only_a_reorg_clears_a_canonical_answer`, and all of `Ownership` and `Roster`.
Unmapped means nobody has checked, not that it is absent.

## The distribution format has no Lean home — `unspecified`

Everything below is implemented, tested and reachable, and has no rule to check
it against. Per the process, spec completeness is the bar, so these are
omissions in the model, not in the code. Prose spec:
`docs/plans/20261205-snapshot-distribution-and-manifest.md`.

| Subject | Prose | Go | Status |
|---|---|---|---|
| Content root (SHA-256, 16 KiB blocks, zero-padded leaves) | §4 | `node/components/storage/snapshot/content_root.go` | `unspecified` |
| A voted field needs its `(name, root)` key | §6 | `db/downloader/chaintoml_v2_identity_validate.go` | `unspecified` |
| Chain anchor checked against our own chain | §7 | `node/components/manifest_exchange/anchors.go` | `unspecified` |
| Residency: highest seq wins per issuer | §12 (two axes) | `db/downloader/residency_view.go` | `unspecified` |

## Archival.Residency

Modelled 2026-12-09 — this was the `unspecified` entry marked "model first".
`Residency.lean` adds the axis the quorum model lacked: per piece, population
wide, ended by a lapsing lease rather than by anyone's judgement.

| Rule | Go | Production entry | Test | Status |
|---|---|---|---|---|
| `Residency.leaseEnd`, `same_period_same_lease`, `a_lease_outlasts_its_period` | `residency_publish.go` `residencyLeaseEnd` | `Downloader.startResidencyLoop` ← publish round | `db/downloader` | `live` |
| `Residency.pieceResident`, `a_lapsed_lease_stops_counting` | `residency.go` `ResidencyDoc.holds` (skips on `e.Expired(at)`), `residency_view.go` `Holders` | `manifest_exchange` `observeResidency` | `db/downloader` | `live` |
| `Residency.Holding` (the claim side) | `residency_build.go` `BuildResidency` | publish round | `db/downloader` | `live` |
| `Residency.available` | — | — | — | `unimplemented` |
| `Residency.quorum_does_not_imply_availability` | — | — | — | `unimplemented` |

Two gaps, and the first one surprised me: **nothing computes availability.**
`Holders` answers per piece, which is `pieceResident`; nobody quantifies it over
every piece of a binding, so no code can say whether an artefact is actually
whole in the swarm. That is the question a consumer most wants answered and the
reason the module exists.

Worth recording how both rows got here: the first draft of this section claimed
`Holders` implemented `available` and that the lapsed-lease rule was
unimplemented. Reading the code corrected both — `holds` does enforce the lease,
and `available` has no implementation at all. A table filled in from memory is
worse than no table.
