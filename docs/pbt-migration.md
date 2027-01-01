# PBT migration

This procedure moves a stopped Erigon datadir from a v3 hex commitment to the
EIP-8297 binary commitment trie (PBT). The producer and the node must use the
same network state salt and hash suite. Commands detect v3 commitment files;
`COMMITMENT_V3=true` may be set when a wrapper does not perform that detection
before opening the datadir.

## Conversion and publication

Stop the node before conversion. If the command reports an older database
schema, start Erigon once to upgrade the datadir. Stop it again before you
retry. Conversion, attach and import require the current domain key layout.

```sh
integration commitment convert-pbt \
  --datadir=<source-datadir> --chain=<chain> \
  --output.datadir=<published-datadir> \
  --keep-hex \
  --experimental.bin-commitment.hash=<suite>
```

`--keep-hex` writes the binary files and retains the v3 hex files, producing a
hex+bin datadir. Without it, conversion writes a post-fork bin-only datadir.
The output contains files and settings, not the source chaindata. Publish the
completed output together with its `erigondb.toml`.

Use `--extend` only to continue a finished conversion from its recorded state
point. The old `--resume` flag remains an alias for `--extend`; it does not
resume a process killed before the output was published. An interrupted output
swap is recovered automatically on the next `--extend` run. Set `--workers` to
control source walking and commitment work. With `--skip-verify`, conversion
checks the source range instead of scanning the leaves again. It still writes
file digests to the manifest but skips verification of the written rows and
root. Use this flag only if another process checks them.

The conversion point is `(B, S)`. `S` is the latest commitment transaction
number in the source files, as read by `readPBinConversionPointFromFiles`; it
can be in the middle of a block. The converter reads the source files only;
database rows newer than the files are not part of the conversion. It refuses
a source whose latest file contains writes after `S`. Provenance stamps are
file-granular, so wait for the next step when the last file extends past `S`.

Start PBT at or after Cancun. On an older chain, sync the hex node through
Cancun, then make a full conversion. A PBT shadow replayed from
pre-Cancun history can retain code chunks after the last holder dies, while a
fresh conversion reads live code only. The roots can differ even when the
conversion point is post-Cancun. On startup, a node that lacks the conversion
header logs a warning and can start syncing. A known pre-Cancun conversion
header still blocks startup.

The producer and node must use the network's state salt and hash suite. Pass
`--experimental.bin-commitment.hash=<suite>` to both `convert-pbt` and
`attach-pbt`. The suite is a network choice; EIP-8297 does not make it final,
and its reference implementation uses BLAKE3. Attach refuses a suite mismatch
and a state-salt mismatch. Attach never writes the node's salts.

For a v3 hex datadir created without the current settings record, the complete
operator commands are:

```sh
COMMITMENT_V3=true integration commitment convert-pbt \
  --datadir=<source-datadir> --chain=<chain> --output.datadir=<published-datadir> --keep-hex \
  --experimental.bin-commitment.hash=<suite>

COMMITMENT_V3=true integration commitment attach-pbt \
  --datadir=<node-datadir> --chain=<chain> --from=<published-datadir> \
  --experimental.bin-commitment.hash=<suite>

COMMITMENT_V3=true erigon snapshots export-pbt \
  --datadir=<datadir> --chain=<chain> --out=<export-dir> \
  --experimental.bin-commitment.hash=<suite>

COMMITMENT_V3=true integration commitment import-pbt \
  --datadir=<datadir> --chain=<chain> --snapshot=<pbt-snapshot.bin> \
  --experimental.bin-commitment.hash=<suite>
```

The current commands detect v3 files themselves, so the environment variable
is an explicit setting rather than a requirement for this build.

The converter verifies the written rows, the reference root, and the
checkpoint before it writes the output settings. If any check fails, remove
the incomplete output and publish only a successful conversion.

## Attach

Stop the node, then bring it to the published conversion point before attach.
The node's hex checkpoint and latest state must be exactly `(B, S)`. If the
node files already end there, run:

```sh
integration stage_exec --datadir=<node-datadir> --chain=<chain> --reset --experimental.commitment-v3
```

If the node's files extend past the point, first run the printed
`erigon snapshots rm-state --step=<from>+` command, then the printed reset
command. If the node is past the point but its files end there, the error
prints an unwind count for a block-end point. Run that command, then run the
stage command at `B`. For a mid-block point, use only the reset remedy after
the files end at `S`, because a block-end stage target cannot select the
middle of a block:

```sh
erigon snapshots rm-state --datadir=<node-datadir> --chain=<chain> --step=<from>+ --experimental.commitment-v3
integration stage_exec --datadir=<node-datadir> --chain=<chain> --reset --experimental.commitment-v3
integration stage_exec --datadir=<node-datadir> --unwind=<count> --chain=<chain> --experimental.commitment-v3
integration stage_exec --datadir=<node-datadir> --chain=<chain> --block=<B> --experimental.commitment-v3
```

Back up the stopped node before attaching the published files. Keep the
published directory unchanged until attach completes.

```sh
integration commitment attach-pbt \
  --datadir=<node-datadir> --chain=<chain> \
  --from=<published-datadir> \
  --experimental.bin-commitment.hash=<suite>
```

`attachPBT` checks the step size, ranges, hash suite, conversion point, state
salt, both commitment domains, and every file type that it replaces. For
accounts, storage and code, the published set must contain the `.kv`, `.bt`,
`.kvi` and `.kvei` files for the affected ranges. The converter publishes
commitment history and index files when the source has them; attach accepts
either set and adopts the published commitment files. It keeps the node's own
accounts, storage and code `.v`, `.ef`, `.vi` and `.efi` files through `S`,
removes files starting after `S`, and refuses a state-domain history or index
file that spans `S`, because it cannot be cut safely. It adopts the state and
commitment files through `S`, runs
`ResetExec`, and writes the conversion point and hex+bin settings. It does not
remove chaindata or block files. At a block-end conversion point before the
fork, attach writes the PBT root as the shadow root; after the fork it writes
the adopted hex root. If the post-fork hex root is unavailable, it writes no
shadow record.

Attach locks the node datadir and stages the replacement files under
`snapshots`. It checks the manifest and tests that the staged files can be
renamed into each destination directory before removing old files. The
`--workers` flag limits digest workers. For a pre-fork attach, `--skip-verify`
skips the file digest checks. Attach and import reserve the snapshot directories
`.attach-pbt-<number>` and `.import-pbt-<number>` for staging. Under the datadir
lock, either command removes staging directories left by an interrupted run.
Keep backups outside these directories.

An interruption during the swap can leave a partial set of files. The
in-progress marker blocks startup. Keep the marker and rerun
`attach-pbt --from <published-datadir>` with the same published files. Attach
removes the marker last. If the marker is missing or damaged after an
interruption, restore the backup before retrying.

## Dual window and automatic hex stop

During the dual window, execution keeps both commitment domains current. The
canonical domain is selected by the chain schedule: hex is canonical before
the binary fork and bin is canonical after it. The other domain is the
shadow. The role comes from `canonicalCommitmentDomain`, not from a process
global variant flag.

The fork time is `binaryTrieTime` in the chain config. On a named chain, or
to change it on an initialized datadir, start the node with
`--override.binary-trie=<unix-time>`. The time must be after the genesis
timestamp and no earlier than `amsterdamTime`, and a binary trie that starts
at genesis cannot be rescheduled; a chain config without
`amsterdamTime` also needs `--override.amsterdam`. A post-genesis fork time
needs a hex+bin datadir, so set it only after attach. A named chain rebuilds
its stored config from the chain spec at every start unless
`--keep.stored.chain.config` is set, so pass the override on every start:
before the fork a start without it drops the fork time, and after the fork
the node refuses to start.

The hex shadow keeps folding after activation until the activation block is
finalized and more than `MAX_REORG_DEPTH` plus 32 blocks (128 at the default
depth of 96) have passed; `shouldStopHexShadow` checks both. It then stops on
the next block through `stopHexShadowAtWindow` and
`recordStoppedCommitmentDomains`, in the same transaction as that block's
commitment. The stop survives restart, and an unwind below the activation
block is refused.

A binary domain that fails to fold before the fork stops for good, and a node
whose chain config schedules `binaryTrieTime` refuses to start, because every
block from the fork on would fail. Convert the stopped node into a new output datadir with
`convert-pbt --keep-hex`, then run `attach-pbt --from` it; attach accepts the
node's stale binary files, resets execution and clears the stop. A cancelled
batch never stops the domain.

## Export

Export uses the block and transaction pin of the domain canonical at that
block. To export at a selected block, stop execution with the integration
stage command, then run export:

```sh
erigon snapshots export-pbt \
  --datadir=<datadir> --chain=<chain> --out=<export-dir> \
  --experimental.bin-commitment.hash=<suite>
```

The command writes `pbt-snapshot.bin`, the framed preimage file, and a meta
JSON file. The meta records the chain, block and hash, transaction number,
hash suite, state root, PBT root, section counts, both digests, and the
finalized flag. The artifact and preimage files are read back with the strict
readers and exact-set join before the meta is published. The streamed root
must match the bin root when the pinned datadir has one.

`integration stage_exec --block=<B>` executes and commits block `B`. To recover
from a mid-block pin, remove state files through `S`, reset to the point, and
run the next block end:
`COMMITMENT_V3=true integration stage_exec --datadir=<datadir> --chain=<chain> --block=<next block number> --experimental.commitment-v3`,
then run
`COMMITMENT_V3=true erigon snapshots export-pbt --datadir=<datadir> --chain=<chain> --out=<export-dir> --experimental.bin-commitment.hash=<suite>`.
Export defaults to BLAKE3 and has no block flag. `export-preimages` uses the same pin for a
preimage-only operation. Export does not require restoring every shadow domain;
a lagging or stopped shadow is not the pin.

Export checks the new files before replacing the previous set. It publishes
`pbt-snapshot.meta.json` last. If `.pbt-export-backup` exists, another
publisher is active or a previous run stopped during the swap. Stop all
publishers before recovery. Keep both directories until you verify a complete
set against its metadata. To make a fresh export, use a new output directory.

## Verify a BLAKE3 export

Use the block number from `pbt-snapshot.meta.json` and a datadir with the
canonical header for that block. The header must still use the hex state root.
The verifier checks the binary root, joins the preimages and rebuilds the hex
root for comparison with that header.

```sh
erigon snapshots verify-pbt \
  --datadir=<datadir> --block=<B> \
  --snapshot=<export-dir>/pbt-snapshot.bin \
  --preimages=<export-dir>/framed.bin --tmpdir=<scratch-dir>
```

The verifier sorts accounts and storage on disk. Allow room for temporary
files on the scratch volume. Exit code 1 indicates an invalid artifact or
a root mismatch. Exit code 2 indicates a usage, configuration or I/O error.

## Import (test-only)

Import substitutes for conversion and attach in tests. Stop a v3 hex node at a
block end, export its snapshot, import that snapshot into the stopped node, and
continue in dual mode:

```sh
COMMITMENT_V3=true integration stage_exec \
  --datadir=<datadir> --chain=<chain> --block=<X> \
  --experimental.commitment-v3

COMMITMENT_V3=true erigon snapshots export-pbt \
  --datadir=<datadir> --chain=<chain> --out=<export-dir> \
  --experimental.bin-commitment.hash=<suite>

COMMITMENT_V3=true integration commitment import-pbt \
  --datadir=<datadir> --chain=<chain> --snapshot=<export-dir>/pbt-snapshot.bin \
  --experimental.bin-commitment.hash=<suite>

COMMITMENT_V3=true integration stage_exec \
  --datadir=<datadir> --chain=<chain> \
  --experimental.commitment-v3 --experimental.bin-commitment \
  --experimental.bin-commitment.hash=<suite>
```

The target must be a stopped, hex-only v3 datadir at a Cancun or later
block `X`. The metadata must
match its chain, canonical block, last transaction, hex checkpoint, state root,
hash suite and snapshot digest. Import streams the artifact into staged
`commitment-bin` files, verifies the root and rows, then writes hex+bin settings
last. It changes no state-domain files and has no preimage or block-hash flag.
The block reader reads frozen headers from block snapshots.

Import takes the datadir lock before it reads or stages files. Like attach,
it can leave an empty `LOCK` file after a refusal. Import stages hard links
under `snapshots/.import-pbt-*` and puts temporary chaindata under `temp`.
The two directories can be on different filesystems.

Import is a test substitute for conversion and attach. It checks the artifact
against its metadata and the rows it writes, but it does not compare every
artifact leaf with the node's prior state. An internally consistent artifact
whose leaves were changed is therefore outside its guarantees.

An unwind cannot cross the conversion point. `checkUnwindConversionPoint`
refuses a block or transaction target below the published point.

## Code entry points

The command entry points are `cmdCommitmentConvertPBT`, `cmdCommitmentAttachPBT`,
`cmdCommitmentImportPBT`, and the `exportPBTCommand` in `cmd/utils/app`.
The conversion leaf stream is `db/state.ForEachPBinLeaf`; the range writer is
`db/state.NewPBinRangeWriter`, and output checks use `db/state.VerifyPBinDomain`.
Commitment checkpoints use `SharedDomains.SeekCommitment` and
`commitmentdb.SeekCommitments`. The dual execution roles are implemented by
`canonicalCommitmentDomain`; the automatic stop uses
`stopHexShadowAtWindow` and `recordStoppedCommitmentDomains`.

## Conformance tests

Run `make test-pbt` to verify the trie, witness, artifact and conversion packages.
The normal and race CI jobs use the same [PBT fixture release](https://github.com/awskii/pbt-fixtures/releases/tag/v1.0.0).
The fixture loader verifies the SHA-256 in `test-fixtures.json` before extraction.
Run `make test-fixtures-pbt` before using `go test` directly in these packages.
The conversion test's `-update` flag writes `conversion.json` in its package directory and leaves the cache intact.
