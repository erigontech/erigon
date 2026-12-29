Integration - tool to run Erigon stages in custom way: run/reset single stage, run all stages but reorg every X blocks,
etc...

## Examples

All commands require parameter `--datadir=<datadir>` - I will skip it for readability.

```sh
integration --help
integration print_stages

# Run single stage
integration stage_senders
integration stage_exec
integration stage_exec --block=1_000_000 # stop at 1M block
integration stage_exec --sync.mode.chaintip # every block: `ComputeCommitment`, `rwtx.Commit()`, write diffs/changesets

# Unwind single stage 10 blocks backward
integration stage_exec --unwind=10

# Drop data of single stage
integration stage_exec --reset

# Unwind single stage N blocks backward
integration stage_exec --unwind=N

# To remove all blocks (together with bodies/txs) from db 
integration stage_headers --reset --datadir=<my_datadir> --chain=<my_chain>

# Run txn replay with domains [requires 6th stage to be done before run]
integration read_domains --chain sepolia account <addr> <addr> ... # read values for given accounts
```

## For testing run all stages in "N blocks forward M blocks re-org" loop

Pre-requirements of `state_stages` command:

- Headers/Bodies must be downloaded
- TxSenders stage must be executed

```sh
make all
./build/bin/integration state_stages --datadir=<datadir> --unwind=10 --unwind.every=20 --pprof
integration reset_state # drops all stages after Senders stage (including it's db tables DB tables)
```

For example:

```sh
--unwind=1 --unwind.every=10  # 10 blocks forward, 1 block back, 10 blocks forward, ...
--unwind=10 --unwind.every=1  # 1 block forward, 10 blocks back, 1 blocks forward, ...
--unwind=10  # 10 blocks back, then stop
--integrity.fast=false --integrity.slow=false # it performs DB integrity checks each step. You can disable slow or fast checks.
--block # stop at exact blocks
--chaindata.reference # When finish all cycles, does comparison to this db file.
```

## How to unwind node

In Erigon3 - better do `rm -rf chaindata`

## Copy data to another db

In Erigon3 - better do `rm -rf chaindata`

```sh
0. You will need 2x disk space (can be different disks). Step 5 needs space for one more chaindata on the new disk.
1. Stop Erigon
2. Build integration: cd erigon; make integration
3. Run: ./build/bin/integration mdbx_to_mdbx --datadir /existing/erigon/path/ --chaindata /existing/erigon/path/chaindata/ --chaindata.to /erigon-new/chaindata/
# it creates /erigon-new/chaindata with the tables and the page size of the existing db
4. cp -R /existing/erigon/path/snapshots /erigon-new/snapshots
5. To change the page size: ./build/bin/erigon db compact --datadir=/erigon-new/ --db.pagesize=8kb
6. start erigon in new datadir as usually
```

## Recover db from some bad state

If you face db-open error like `MDBX_PROBLEM: Unexpected internal error`. First: use tools
like https://www.memtest86.com to test RAM and tools like https://www.smartmontools.org to test Disk. If hardware is
fine: can try manually recover db (see `./build/bin/mdbx_chk -h` for more details):

```sh
make db-tools

./build/bin/mdbx_chk -0 -d /erigon/chaindata
./build/bin/mdbx_chk -1 -d /erigon/chaindata
./build/bin/mdbx_chk -2 -d /erigon/chaindata

# if all 3 commands return success - then remove `-d` parameter and run again
# if all 1 command is fail but other success. choose successful number - for example 2 - and switch db manually to it:  
./build/bin/mdbx_chk -2 -d -t -w /erigon/chaindata  

# if all 3 commands are fail - game over. use backups.
```

## Clear bad blocks markers table in the case some block was marked as invalid after some error

It allows to process this blocks again

```
1. ./build/bin/integration clear_bad_blocks --datadir=<datadir>
```

# FAQ

## How to re-exec all blocks

```sh
# Option 1 (on empty datadir):
erigon --snap.skip-state-snapshot-download

# Option 2 (on synced datadir):
erigon snapshots rm-all-state-snapshots
integration stage_exec --reset
integration stage_exec 

# Option 2 is good 
```

## Commitment migration

```sh
# hex, in place
integration commitment rebuild --datadir=<datadir>

# Convert v3 hex files into a fresh PBT output datadir.
integration commitment convert-pbt --datadir=<src> --chain=<chain> --output.datadir=<out> --keep-hex \
  --experimental.bin-commitment.hash=<suite>

# Attach the published output to a stopped node.
integration commitment attach-pbt --datadir=<node> --chain=<chain> --from=<out> \
  --experimental.bin-commitment.hash=<suite>

# Test-only substitute for conversion and attach.
integration stage_exec --datadir=<node> --chain=<chain> --block=<X> --experimental.commitment-v3
erigon snapshots export-pbt --datadir=<node> --chain=<chain> --out=<export> \
  --experimental.bin-commitment.hash=<suite>
integration commitment import-pbt --datadir=<node> --chain=<chain> \
  --snapshot=<export>/pbt-snapshot.bin --experimental.bin-commitment.hash=<suite>
integration stage_exec --datadir=<node> --chain=<chain> --experimental.commitment-v3 \
  --experimental.bin-commitment --experimental.bin-commitment.hash=<suite>
```

Pass `--experimental.bin-commitment.hash=<suite>` to `export-pbt` and
`import-pbt`. `export-pbt` defaults to BLAKE3. The
producer and node must use the network's hash suite; attach refuses a suite
mismatch. The EIP-8297 reference implementation uses BLAKE3, but the suite is
a network choice.

For a v3 source without a recorded schema setting, prefix these commands with
`COMMITMENT_V3=true`. Current commands detect v3 commitment files before they
open the source. The same environment setting can be used with
`erigon snapshots export-pbt` and `integration commitment import-pbt`.

`integration commitment rebuild` remains the hex rebuild and has no binary target. Use
`convert-pbt` to produce the binary files, then publish and attach the output. See
`docs/pbt-migration.md` for the operator checks and recovery rules.

## Convert legacy binary-trie record files

To convert a pre-version binary-trie datadir without changing the source, stage it into a separate
output datadir:

```sh
integration commitment convert-format --datadir=<src> --output.datadir=<out> \
  --verify.sample=1000
```

The command is one-way and leaves the source unchanged. The output must be separate from the source
and on the same filesystem because the staging step uses hardlinks. Current-format shards remain
hardlinked; legacy shards are replaced in the output. An interrupted run can be resumed with
`--resume`, and `--verify.sample=N` reads back every Nth converted legacy branch record (`0`
disables sampling). A single-cell input is invalid and can leave partial output; inspect and remove
that output before starting again rather than resuming it.

## How to re-generate optional Domain/Index

```sh
# By parallel executing blocks on existing historical state. Can be 1 or many domains:
erigon snapshots rm-state-snapshots --domain=receipt,rcache,logtopics,logaddrs,tracesfrom,tracesto
integration stage_custom_trace --domain=receipt,rcache,logtopics,logaddrs,tracesfrom,tracesto --reset
integration stage_custom_trace --domain=receipt,rcache,logtopics,logaddrs,tracesfrom,tracesto
```

## How to remove history snapshots only (keep domain data)

```sh
# Remove all history files (SnapHistory + SnapIdx + SnapAccessors) without touching domain data (.kv files):
erigon snapshots rm-state --only-history

# Remove a specific step range of history files only:
erigon snapshots rm-state --only-history --step=0-900

# Dry-run first to see what would be deleted:
erigon snapshots rm-state --only-history --step=0-900 --dry-run
```

## Compact chaindata in-place

```sh
src=<datadir>/chaindata && ./build/bin/mdbx_copy -c -u "$src" "${src}/mdbx.dat.tmp" && mv "${src}/mdbx.dat.tmp" "${src}/mdbx.dat" || rm -f "${src}/mdbx.dat.tmp"
```

## See tables size

```sh
./build/bin/mdbx_stat -efa  /erigon-data/mainnet_archive/chaindata/ | awk '
    BEGIN { pagesize = 4096 }
    /^  Pagesize:/ { pagesize = $2 }
    /^Status of/ { table = $3 }
    /Branch pages:/ { branch = $3 }
    /Leaf pages:/ { leaf = $3 }
    /Overflow pages:/ { overflow = $3 }
    /Entries:/ {
      table_pages = branch + leaf + overflow
      size_gb = (table_pages * pagesize) / (1024^3)
      printf "%-30s %.2fG\n", table, size_gb
    }
    /Reclaimable:/ {
      table = "Reclaimable" 
      table_pages = $2
      size_gb = (table_pages * pagesize) / (1024^3)
      printf "%-30s %.2fG\n", table, size_gb
    }
  ' | grep -v '0.0'
```
