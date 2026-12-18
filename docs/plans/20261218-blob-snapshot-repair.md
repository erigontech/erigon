# Blob snapshot repair on a stopped snapshotter (#23912)

## Overview

A published blob sidecar segment can be wrong, and then no correct copy of it exists anywhere. Today a snapshotter cannot replace it: `capcli blob-archive-store-fill` refuses slots below the frozen blob frontier, and `capcli dump-blobs-snapshots --overwrite` refuses a range pinned in `snapshots/preverified.toml`.

Add `capcli blob-snapshots-repair`. On a stopped node it rebuilds whole frozen blob segments from beacon API endpoints, checks them with the `CaplinBlobSidecars` integrity check, and keeps the originals when anything fails. The operator then releases the repaired files; new clients download them, existing clients use `seg reset` and restart.

Workflow: the integrity check on a snapshotter reports a broken range; the operator stops the node; runs this command for the range; the command exits 0 only when the rebuilt segments pass the follow-up check; the operator releases.

Out of scope: client-side repair, re-download of a pinned file, a second official file for the range, private segments, segment types other than blob sidecars.

## Context

- `cmd/capcli/blob_store_fill.go`: `BlobArchiveStoreFill` (`Run`, `fill`, `fillSlot`), endpoint fetch with KZG and inclusion checks, `TryFlock` with "stop the node that uses the datadir first", the frontier guard in `fill`.
- `cmd/capcli/cli.go`: `DumpBlobsSnapshots.Run`, `openFrozenBeaconBlocks`, `dumpBlobSegment`, `blobDumpPlan` (pinned refusal), `frozenBlobSegments` (reads the lock).
- `cmd/capcli/flags.go`: command registration and flags (`blobStoreFill*Flag`).
- `db/snapshotsync/freezeblocks/caplin_snapshots.go`: `DumpBlobSidecarsRange` (staging file, `removeBlobIndexAndTorrents`, rename, `.idx` build), `FrozenBlobs`.
- `db/integrity/caplin_blob_integrity.go`: `CheckCaplinBlobSidecars`.
- `cl/persistence/blob_storage/blob_db.go`: `BlobStore`, `RemoveBlobSidecars`.
- `db/downloader/chaintoml_consumer.go`: `ParseChainToml`, `BuildTomlFromMap`; `db/downloader/util.go`: `BuildTorrentIfNeed`.
- Tests and fixtures: `cmd/capcli/blob_store_fill_test.go` (`newFillFixture`, fake endpoints), `cmd/capcli/blob_dump_test.go` (`TestDumpBlobSegmentReplacesOldFiles`, `TestDumpBlobSegmentKeepsOldFilesWhenTheDumpFails`, `TestFrozenBlobSegmentsReadsDiskAndPreverifiedLock`).

Facts behind the design (research `caplin-epic-delivery.org` F29, F30): after the first sync a deleted pinned file is never downloaded again; today's compressor is deterministic but does not reproduce published blob segments, so a rebuilt segment always has a new hash.

## Design decisions

- **capcli, not `erigon snapshots`.** The blob fill and dump tools live in capcli; this command composes them. Rejected: a new `erigon snapshots` subcommand, which would need the Caplin database and endpoint wiring a second time.
- **Stopped node only.** The command takes the datadir flock with `TryFlock` and fails with the existing "stop the node" message when it is held.
- **Whole frozen segments only.** The range is `[FromSlot, ToSlot)`. Both bounds are multiples of the blob segment size (`snaptype.CaplinMergeLimit`), `FromSlot < ToSlot`, and `ToSlot <= FrozenBlobs()`: `FrozenBlobs` is an exclusive end, so the newest frozen segment can be repaired. Unfrozen ranges keep their path: `blob-archive-store-fill` and the antiquary.
- **Per-segment replacement with rollback.** For each segment: set the original `.seg`, `.idx` and their `.torrent` files aside under `<datadir>/blob-repair/`, fill the blob store for the segment's slots from the endpoints, dump the segment, run the integrity check on it. Any failure restores the originals byte for byte and removes the new files. On success the set-aside originals are deleted. Segments repaired before a failing one stay repaired. A rerun converges. Rejected: a directory exchange or a transaction journal; each file name is always either the original or a checked rebuild.
- **Hot store rows are temporary.** The rows the fill writes for a repaired range are removed after its dump: the node never reads below the frontier.
- **The local lock follows the repair.** When `preverified.toml` pins a repaired `.seg` or `.idx`, its entry is rewritten to the new torrent infohash; every other entry stays as it was. Without this, `dump-blobs-snapshots` refuses the range again and `snapshots reset` would delete the repaired file as foreign. Rejected: deleting the entries (the same reset problem) and leaving them stale.

## PR 1 — `capcli blob-snapshots-repair`

### Task 1: Rebuild whole frozen blob segments from beacon APIs

- [ ] Command `blob-snapshots-repair` with `--chain`, `--datadir`, `--endpoint` (repeatable, required), `--from-slot`, `--to-slot`.
- [ ] Range and lock checks; per-segment fill, dump, check, rollback.
- [ ] Follow-up integrity check limited to the repaired segments.

Entry points (new):

```go
type BlobSnapshotsRepair struct {
	chainCfg
	outputFolder
	Endpoints []string
	FromSlot  uint64
	ToSlot    uint64
}

func (r *BlobSnapshotsRepair) Run(ctx context.Context) error
```

Tests call `Run` on a datadir built by the test, with fake endpoints in the shape of `blob_store_fill_test.go`.

Promises:

1. With the datadir flock held by another holder, `Run` returns an error that says to stop the node, and no file under the datadir changes.
2. A range that is not whole blob segments, is empty or reversed, or ends past the frozen blob frontier (`ToSlot > FrozenBlobs()`) is refused before any file changes; the error names the bound. `ToSlot == FrozenBlobs()` is accepted.
3. No `--endpoint`, or an endpoint that is not an http or https URL, is refused before any file changes.
4. A frozen segment with a damaged word (one slot's sidecars missing or altered) and an endpoint that serves the canonical sidecars: after `Run` returns nil, the segment's words equal the canonical sidecars for every slot, its `.idx` exists and opens, and `CaplinBlobSidecars` passes on it.
5. When an endpoint cannot serve a slot of the segment, `Run` returns an error naming the slot, and the segment's `.seg`, `.idx` and `.torrent` files are byte-identical to the originals.
6. A range of two segments where the second cannot be served: the first is repaired (promise 4 holds for it), the second keeps its originals (promise 5 holds for it), and `Run` returns an error.
7. After a successful repair, the blob store holds no sidecars for the repaired slots, and `<datadir>/blob-repair/` holds nothing.
8. Running `Run` again on a repaired range succeeds and leaves the same segment bytes.

Files: `cmd/capcli/blob_snapshots_repair.go` (new), `cmd/capcli/flags.go`, `cmd/capcli/blob_store_fill.go` and `cmd/capcli/cli.go` where the fill and dump paths need a parameter, `db/integrity/caplin_blob_integrity.go` if the check cannot be limited to a range today, tests in `cmd/capcli/blob_snapshots_repair_test.go` (new).

Out of scope: the lock (task 2), other segment types.

### Task 2: The local lock follows the repaired files

- [ ] Rewrite the `preverified.toml` entries of repaired files to their new infohashes.
- [ ] Help text and the operator note in `docs/site` for the command.

Entry point: `BlobSnapshotsRepair.Run` (task 1).

Promises:

1. A repaired `.seg` and `.idx` pinned in `preverified.toml` are pinned to the infohash of their new `.torrent` files after `Run`.
2. Every other entry of `preverified.toml` keeps its value, and no entry is added for a file the lock did not pin.
3. Without `preverified.toml`, `Run` creates none.
4. A failed segment leaves its lock entries unchanged.
5. After `Run`, `capcli dump-blobs-snapshots --overwrite` for the repaired range no longer refuses it as pinned to another hash.

Files: `cmd/capcli/blob_snapshots_repair.go`, its test, `docs/site/...` for the operator note, both `llms-full.txt` copies if the docs change (regenerate as the docs job expects).

## Verification

- `GOEXPERIMENT=jsonv2 go build ./cmd/capcli ./cmd/erigon`
- `GOEXPERIMENT=jsonv2 go test ./cmd/capcli/... ./db/integrity/... ./db/snapshotsync/freezeblocks/... ./cl/persistence/blob_storage/...`
- lint on the same packages.
