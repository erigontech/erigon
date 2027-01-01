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

## Verify a v3 commitment history record

`integration commitment verify --history` samples one point in each history file, and `--asof` accepts other comma-separated txNums to check.

## How to re-gen CommitmentDomain

```sh
integration commitment rebuild
```

When rebuilding the v3 commitment trie without history, Erigon caps
top-level storage workers at one per 4 GiB, with a minimum of one. It uses
the smallest of total RAM, the cgroup limit and any startup `GOMEMLIMIT`.
Large tasks can start extra workers. Legacy commitment files select the
legacy trie by default.

One Linux mainnet run at `e9ed503d8fd` used `ERIGON_COMMITMENT_V3=true`
and `--no-history` to rebuild 10,112 steps on 16 logical CPUs. The cgroup
reached its 96 GiB limit.
The largest Go heap sample in `GODEBUG=gctrace=1` was 68,404 MiB.
GNU `time -v` recorded a peak resident set size of 98.6 GiB. This includes
mapped snapshot pages. Linux can [charge shared pages to a different cgroup](https://docs.kernel.org/admin-guide/cgroup-v2.html#memory-ownership).
This run does not establish a minimum RAM requirement.

## Commitment migration

To add a partitioned binary trie (PBT), stop the v3 hex node. Run
`integration commitment convert-pbt --keep-hex` with a separate output
directory. Publish the output with its `erigondb.toml`. Run
`integration commitment attach-pbt` on a stopped node at the conversion point.
The producer and the node must use the same state salt and hash suite.

Use `import-pbt` only for tests. See the [PBT migration guide](../../docs/pbt-migration.md)
for the full commands, checkpoint requirements and recovery steps.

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
