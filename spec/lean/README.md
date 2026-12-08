# The archival operational spec, in Lean

This models the archival file-set lifecycle **separately from the code**, so the
rules can be argued about without reading any implementation. It is one of four
artefacts:

1. a written spec — `docs/plans/20261112-snapshot-set-lifecycle-spec.md` and
   friends;
2. a manifest format — `docs/plans/20261205-snapshot-distribution-and-manifest.md`;
3. **this** operational spec;
4. an observable event trace, so a running implementation can be shown to match
   it, or not.

The target is the **release-2** model. Today's code is a waypoint.

## Status

**Checked.** Builds clean under Lean 4.36.0 with no `sorry`: every theorem in
`Archival/Ownership.lean` is proved.

```sh
cd spec/lean && lake build
```

Needs `lean`/`lake` on `PATH` (elan installs both). The first draft of this
model was written without a toolchain and did not compile — an opaque `Prop`
used in an `if`, doc comments between match arms, and a `where` block that
could not elaborate. Worth remembering before trusting an unchecked model: the
errors were in the parts that looked most like prose.

## Why ownership first

`20261112` says each verb belongs to exactly one kind of actor, and lists both
Builder and Downloader against Establish, Add, Publish and Rewrite. It never
says which of the two owns a given coordinate. Three producers answer that
differently in the implementation today, and an earlier attempt to settle it
guard-by-guard produced a deferral ring — three guards each waiting on another
until a file was left to nobody.

A cycle is what a model finds and a test does not. So ownership is modelled
before anything else.

## What is proved

| Theorem | Says |
| --- | --- |
| `owner_exists`, `owner_unique` | ownership is total and single valued — the property the deferral ring lacked |
| `published_is_the_downloaders` | a coordinate the manifest publishes belongs to the publisher |
| `builder_may_not_establish_published` | a builder may not produce a published range — what `cdecb74a02` implements, here as a consequence rather than a guard someone remembered |
| `rewrite_needs_no_reader` | R7: no rewrite while a reader holds the generation — the requirement the 2026-12-08 panic violated |
| `open_requires_complete` | a reader cannot observe a partial set |
| `idle_owner_blocks_everyone` | if the owner does not act, nobody may: the stall single ownership costs, and it needs no hypothesis about the manifest, so the cost is inherent rather than specific to publishing |

## What is deliberately not modelled

- Bytes, compression, paths and versions. A coordinate is a kind and a range.
  The requirements are written in terms of *generations*, which already says a
  name does not determine its bytes.
- Erigon's types and package names. If a statement here cannot be made about
  another implementation, it belongs in the written spec instead.
