# The V0 to V1 container transition — deferred, and what it is an exercise in

**Status: deferred.** Not worth doing under today's distribution. Sequenced for
the dynamic-swarm phase, after release 1 ships.

**Operating expectation until then: do not expect to reproduce a V0 file.** A
V0-era name is download-only. A local build of one will not match the published
bytes, and that is the expected outcome, not a fault - a check that compares
them must read it as "wrong era", never as divergence or a retire bug.

There is no live exposure today, because no node rebuilds that history: the
deep 100k files are downloaded, and the ranges a node retires or re-retires at
the tip are all V1-era. The exposure appears when a node syncs from scratch and
retires its own deep history, which is the case §6.3 of the manifest spec
describes.

**Carried out under:** [format compatibility deployment plan](20261208-format-compatibility-deployment-plan.md).
This document is the analysis; the deployment plan owns the gate and the
sequencing.

**Related:** [manifest and distribution](20261205-snapshot-distribution-and-manifest.md)
§6.1–§6.3 (the parameters that determine a file's bytes, and why they are
agreed rather than chosen by a producer).

## What was found

A snapshot file's first byte is its container version. `FileCompressionFormatV0`
predates the meta-header; `V1` carries a version and feature-flag byte, added by
`7cbe547d6fe` (#18226). Readers handle both — `db/state` branches on V0 in seven
places and `Decompressor.CompressionFormatVersion()` is exported. Writers
produced V1 only, with no way to select otherwise.

Measured on the hoodi publisher's set:

| class | container | reproducible by a current build |
| --- | --- | --- |
| 1,000-block | V1 | yes |
| 10,000-block | V1 | yes — 33,372,847 and 40,544,469, both to the byte, under the merge profile |
| 100,000-block | **V0** | **no** |

The 100k files are V0 and are not reproduced by any profile in the tree:
152,455,190 against 128,635,484, and 161,151,080 against 123,355,270. The
published files are *larger* than today's compression produces, because that
era's dictionary construction was retired along the way.

`51576e9fdb` restores the container half — `Cfg.WithContainerV0()`. It is
verified exactly: V0 output is 2 bytes shorter than V1 for the same words, the
version and feature-flag prefix. It is not sufficient. The body differs, and
closing that would mean bringing back the old dictionary builder.

## Why not now

The canonical set is distributed through `preverified.toml` and our own
publishing process. Migrating the V0 history to V1 means republishing
preverified and every node re-downloading that history. Under a static
distribution that is high effort for low value: the files are readable, the
chain data in them is correct, and nothing is broken for a node that downloads
them.

## What it is an exercise in, later

Once the swarm is dynamic it stops being a flag day and becomes two things we
need anyway:

- **Healing.** Replacing a file that an agreed catalogue already names,
  without a coordinated stop, is the same operation as repairing a lost or
  corrupt one.
- **A swarm-wide upgrade under quorum.** A container change is a version
  change, so old files are *replaced* rather than added. That is the case the
  model already reserves a separate agreement for — a breaking format change
  needs its own quorum, because the name survives while its bytes do not. This
  is the first real instance, with a known, bounded, already-published input
  set, which makes it a good first exercise rather than a thought experiment.

The payoff is that the set becomes uniformly reproducible: every name could then
be rebuilt by any node holding the chain, instead of the early history being
available only as copies.

## The rule this came from

**A writer may not be retired while live files depend on it.** Retiring the V0
dictionary code was locally self-justified — nothing writes V0 any more — and
invisible from inside the producer. At swarm level it converted that stretch of
history from reproducible to replication-only, which is the difference between
a public archive and a private one.

`db/seg/container_version_test.go` now enforces the container half: every era
still published must stay writable, and the failure message carries the cost of
changing it. The dictionary half has no equivalent guard, and would need one
before any further compression work removes a path a published file depends on.
