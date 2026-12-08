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

**Unchecked.** No Lean toolchain is installed on the machine these files were
written on, so nothing here has been compiled and the proofs are `sorry`. The
statements are the claims to be checked. Do not cite them as established.

To check it:

```sh
curl -sSfL https://raw.githubusercontent.com/leanprover/elan/master/elan-init.sh -o elan-init.sh
sh ./elan-init.sh -y --default-toolchain leanprover/lean4:stable
cd spec/lean && lake build
```

## Why ownership first

`20261112` says each verb belongs to exactly one kind of actor, and lists both
Builder and Downloader against Establish, Add, Publish and Rewrite. It never
says which of the two owns a given coordinate. Three producers answer that
differently in the implementation today, and an earlier attempt to settle it
guard-by-guard produced a deferral ring — three guards each waiting on another
until a file was left to nobody.

A cycle is what a model finds and a test does not. So ownership is modelled
before anything else.

## What is deliberately not modelled

- Bytes, compression, paths and versions. A coordinate is a kind and a range.
  The requirements are written in terms of *generations*, which already says a
  name does not determine its bytes.
- Erigon's types and package names. If a statement here cannot be made about
  another implementation, it belongs in the written spec instead.
