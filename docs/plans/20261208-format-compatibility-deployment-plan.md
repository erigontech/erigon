# Format compatibility — deployment plan

Deployment-time concerns for changing what a producer writes, across a swarm
that already holds published files. **Not spec work**: the requirement lives in
[manifest and distribution](20261205-snapshot-distribution-and-manifest.md)
§6.2–§6.3. This plan owns carrying it out.

## Gate — before any release that changes a writer

A change to the container format, the compression profile, or the accessor salt
changes the bytes of every file produced afterwards and breaks reproduction
against everything produced before. Before such a release:

1. Enumerate the eras still named by a published catalogue.
2. Confirm a writer exists for each, or mark those names not locally
   reproducible in the manifest and exclude them from root comparison.
3. Record the new profile as a named profile with a file version bump. A
   profile is never edited in place.

None of these is a producer-local decision. A locally self-justified change -
"write the newest format" - can silently return a stretch of history to
private-archive status, where only its original holder can supply the bytes.

## Item 1 — writer retirement policy

**A writer may not be retired while live files depend on it.**

| half | guard |
|---|---|
| container era | `db/seg/container_version_test.go` — requires every still-published era to stay writable, and carries the swarm cost in its failure message |
| compression body (dictionary construction) | **none** |

The unguarded half is the one that already bit: the V0 dictionary builder was
retired while V0 files were live, and that is why those files can be copied but
not rebuilt. **Add a guard before any further compression work** that could
remove a path a published file depends on. Owner: whoever next touches
`db/seg` compression.

## Item 2 — the V0 to V1 transition

Deferred. Analysis and measurements:
[20261208-v0-to-v1-format-transition.md](20261208-v0-to-v1-format-transition.md).

- **Trigger**: the dynamic-swarm phase, after release 1 ships. Not before -
  under `preverified.toml` and our own publishing it means republishing
  preverified and every node re-downloading history that reads correctly.
- **Operating expectation until then**: a V0-era name is download-only. A local
  build will not match, and that is expected, not a fault.
- **Why it stays on the plan**: it is the first real instance of a *replacing*
  format change, so it exercises the separate quorum that case needs, and it is
  the same operation as healing a lost file. A bounded, already-published input
  set makes it a good first exercise.
- **Prerequisite**: the container writer exists (`51576e9fdb`); the era's
  dictionary construction does not, so the transition is a re-publish in the
  current era rather than a reproduction of the old one.

## Not in scope

Taking V2 manifest discovery to default — that is
[20260505-v2-rollout-sequence.md](20260505-v2-rollout-sequence.md).
