---
title: "Database"
description: "How Erigon stores chain data — MDBX engine, datadir layout, snapshot files, and real mainnet sizing numbers."
sidebar_position: 3
---

# Database

Erigon stores all chain data under a single **datadir**. Understanding what lives where is useful when you size hardware, debug disk-usage issues, or split storage across fast and slow drives.

This page covers the *what* and *where* of Erigon's data. For the *why* — flat key-value (KV) state, immutable snapshots — see [Architecture](architecture). For operational tuning (symlinks, multi-disk layout), see [Optimizing Storage](optimizing-storage).

## The datadir at a glance

```text
datadir/
├── chaindata/        # Active state + recent blocks (MDBX). Small, hot, mutable.
├── snapshots/        # Historical data as immutable .seg files. Large, cold.
│   ├── domain/         # Latest value per domain (4 state domains + 2 receipt domains)
│   ├── history/        # Historical values per domain
│   ├── idx/            # Inverted indices — search/filter/intersect historical data
│   └── accessor/       # Random-access indices over history (point lookups only)
├── txpool/           # Pending transactions. Safe to delete; will repopulate from peers.
├── nodes/            # p2p peer cache. Safe to delete; will repopulate.
└── temp/             # External-sort buffers (~100 GB peak). Cleaned at startup.
```

The split between **`chaindata/`** (mutable) and **`snapshots/`** (immutable) is the central design decision. It is what makes Erigon's archive node 10× smaller than other clients while staying fast.

## Storage engine: MDBX

`chaindata/` is a single [MDBX](https://github.com/erigontech/mdbx-go) key-value store. MDBX is a B+ tree engine derived from LMDB, optimised for read-heavy workloads and predictable memory use.

Properties that matter operationally:

- **No background compaction.** Writes go directly into the B+ tree; there is no compaction thread that can spike CPU mid-RPC-call. This is why Erigon's RPC latency does not degrade under load the way LSM-based engines (LevelDB, RocksDB) can.
- **Memory-mapped reads.** The OS page cache is the hot data cache. There is no separate per-process cache to tune. Multiple Erigon services on one machine share the same page cache automatically.
- **Single-writer.** One process holds the write lock; readers are unlimited and lock-free. This is why splitting RPC Daemon out as a separate process for read scaling works cleanly — only one writer ever touches the file.

## Snapshots: immutable history

Older blocks and history are not stored in MDBX. They are written to **`.seg` files** in `snapshots/` and **never modified after creation**.

Once a snapshot file is finalised it is the same bytes on every Erigon node in the world, identified by content hash. This unlocks two things:

- **BitTorrent distribution.** New nodes fetch snapshots from peers in parallel rather than re-executing history from genesis. This is what OtterSync does.
- **Backup / disaster recovery costs ~10× less.** Most of your datadir is content-addressed and can be re-downloaded from any peer if a disk fails. You only need to back up `chaindata/`.

Snapshots are organised into several subdirectories. The main ones are:

| Directory | What it holds | Access pattern |
|---|---|---|
| `snapshots/domain/` | Latest value per (domain, key). 6 domains: the 4 state domains (`account`, `storage`, `code`, `commitment`) plus 2 receipt domains (`receipt`, `rcache`) | Sequential + point lookup |
| `snapshots/history/` | Every historical value per (domain, key, txn) | Point lookup keyed by transaction |
| `snapshots/idx/` | Inverted indices over history — answers "which transactions touched key X?" | Search / filter / set intersection |
| `snapshots/accessor/` | Pre-built random-access indices over history files | Random-touch point reads only |

**Per-transaction granularity.** Erigon 3 indexes history at the **transaction** level, not the block level. This means:

- You can replay a single historical transaction without re-executing its block.
- If an account changes V1 → V2 → V1 within one block, `debug_getModifiedAccountsByNumber` correctly returns it.
- Erigon stores compact per-transaction receipt *metadata* — cumulative gas used, blob gas used, log index — in a
  **required** receipt domain. Full receipts (with logs) live in a separate cache domain that is **on by default** in
  every prune mode (opt out with `--prune.include-receipts=false`). When a full receipt isn't cached, it is
  reconstructed on demand, re-deriving logs by re-execution.

## What does it cost on disk?

Real numbers from Erigon 3.6 archive nodes (`--prune.mode=archive`, default pruning options), July 2026:

| | eth-mainnet | gnosis | sepolia | hoodi | chiado |
| --- | --- | --- | --- | --- | --- |
| `chaindata` | 22.75 GB | 9.63 GB | 12.87 GB | 6.78 GB | 2.40 GB |
| `snapshots` (block segments) | 996.40 GB | 284.82 GB | 614.90 GB | 33.38 GB | 12.91 GB |
| `snapshots/domain` | 417.66 GB | 227.03 GB | 237.26 GB | 52.39 GB | 7.17 GB |
| `snapshots/idx` | 332.72 GB | 136.67 GB | 115.95 GB | 25.47 GB | 3.44 GB |
| `snapshots/history` | 255.60 GB | 39.28 GB | 68.93 GB | 8.00 GB | 2.33 GB |
| `snapshots/accessor` | 141.61 GB | 33.73 GB | 45.85 GB | 7.70 GB | 1.39 GB |
| **total** | **2.17 TB** | **731.16 GB** | **1.10 TB** | **133.73 GB** | **29.64 GB** |

Block segments — headers, bodies and transactions — sit directly in `snapshots/` rather than in a sub-folder, and on mainnet they are the single largest item.

The receipts cache was still off by default when these nodes were measured, so the table excludes it. It is on by default from 3.7 and adds about 441 GB on a mainnet archive, which keeps receipts for every block. Minimal and full nodes keep receipts only for their history window, so they pay a few GB.

Data that is off by default is excluded above. On the same mainnet node it would add 4.4 TB for commitment history (`--prune.include-commitment-history`) and 2.5 TB for the Caplin block, blob and state archive.

Each column is one node, so totals differ slightly from the headline figures on [Hardware Requirements](../get-started/hardware-requirements), which are measured on freshly synced nodes.

## Why `chaindata/` stays so small

In Erigon 3, `chaindata/` only holds:

- The very latest state values (post-snapshot tip)
- Recent blocks not yet folded into snapshots
- Sync stage progress

The transaction pool and the peer cache are not in `chaindata/`: they live in `txpool/` and `nodes/`.

Most of the bulk that other clients keep in the active database — historical state, ancient blocks, receipt logs — is in immutable snapshot files instead. This is why `chaindata/` rarely exceeds ~25 GB even on archive nodes.

Deleting `chaindata/` is **recoverable but not free**: it discards the latest mutable state and any recent blocks not yet folded into snapshots. On restart Erigon re-derives state from the immutable snapshots (re-downloading them if needed) and resyncs the post-snapshot tip forward from the consensus layer over the Engine API — blocks are no longer pulled from peers over devp2p. Treat it as a resync of the chain tip, not a quick rebuild, and keep a backup if fast recovery matters.

## Tuning knobs

- **Storage filter memory.** To copy only recent storage filters to the Go heap, set `ERIGON_DOMAIN_EXISTENCE_MEM=storage` and `ERIGON_DOMAIN_EXISTENCE_MEM_FROM_STEP=8192`. The second variable sets a fixed start step for the domains in the first variable. It defaults to zero. Erigon keeps standalone `.kvei` fuse filters mapped if the file starts before that step, even if a merge extends the file past it. Filters inside `.kvi` indexes and commitment hashes keep their existing memory policy. Heap use can grow as new files arrive.
- **`--batchSize`** — size of the Execution stage's in-memory buffer before it is flushed to MDBX. Default: `512M`. Raising it (for example `--batchSize 1G` or higher) can speed up execution-heavy sync at the cost of more RAM. It is the Execution stage's commit threshold, so a larger value means larger single MDBX write transactions, which raise the file's high-water mark in bigger steps. Keeping it at or below `1G` is a useful heuristic if you want MDBX to grow more gradually.
- **`--db.size.limit`** — caps the MDBX file size. Useful when running multiple Erigon instances on one disk to prevent one from starving the others.
- **`--db.read.concurrency`** — maximum number of concurrent open MDBX read transactions (the read-tx semaphore). Raise it for nodes serving heavy parallel RPC (for example a high-throughput RPC Daemon against the same datadir). Erigon uses the larger of this value and a floor: a value below the parallel-execution worker count would deadlock, since each worker holds a long-lived read transaction, and parallel commitment also needs GOMAXPROCS + 1 readers, one per worker and one for the base trie. Erigon raises a value below the floor, with a warning; the floor also counts GOMAXPROCS commitment v3 branch-prefetch readers, the warmup and read-ahead readers and a fixed reserve. Lowering the value reduces read concurrency only down to the floor. Lowering `--exec.workers` lowers the floor, except with `--exec.serial`, which always uses one worker; this matters only when the value is below the floor. `rpcdaemon` with `--datadir` uses the value as given.
- **Symlinks for tiered storage.** Place `chaindata/` and `snapshots/domain/` on fast NVMe, leave `snapshots/idx/` and `snapshots/history/` on cheaper SATA. See [Optimizing Storage](optimizing-storage) for the recipe.

## Safe-to-delete subdirectories

If you need to reclaim space without resyncing from scratch:

| Directory | Effect of deletion |
|---|---|
| `txpool/` | Pending transactions lost; pool refills from peers within minutes |
| `nodes/` | Peer cache lost; reconnects on restart |
| `temp/` | Cleaned automatically at startup anyway |
| `chaindata/` | Recoverable, but triggers a resync of the post-snapshot tip from the consensus layer — not instant; keep a backup for fast recovery |
| `snapshots/` | **Do not delete** — would force a full resync |

## Reclaiming space in `chaindata/`

MDBX reuses free pages instead of returning them to the filesystem, so `mdbx.dat`
never shrinks on its own. After a long sync or a large prune the file can stay
much bigger than the data it actually holds.

`erigon db compact` rewrites every mdbx database of a datadir without its free
pages:

```bash
./build/bin/erigon db compact --datadir=<path>
```

Erigon must be stopped. The command takes the datadir lock and opens each
database exclusively, so it fails instead of touching a database still in use.
The copy is written inside the database's own directory, so each database needs
free space for a second copy of itself on the volume it already lives on, and a
big `chaindata/` can take hours.

Erigon also compacts at startup, before the node opens its databases: any
database whose free pages are at least 5 GB **and** more than three times its live
data is rewritten the same way (`[compact] auto-compact` in the log). It needs the
same free space for a second copy, delays startup while it runs, and cannot be
turned off. A database that fails to compact is left as it was, and startup
continues. It skips the step if another process holds the datadir lock.

`erigon db compact` is a manual defragmentation pass, not the background compaction of a
log-structured merge-tree (LSM) engine — MDBX has none, as described in *Storage engine: MDBX* above.

## Where to go next

- [Architecture](architecture) — how this storage model fits into staged sync and the flat-KV state design
- [Optimizing Storage](optimizing-storage) — concrete recipes for splitting the datadir across multiple disks
- [Hardware Requirements](../get-started/hardware-requirements) — disk-size numbers for each `--prune.mode`
- [Pruning Modes](pruning-modes) — choosing what history to keep
