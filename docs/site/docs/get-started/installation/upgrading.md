---
title: "Upgrading from a previous version"
description: "Upgrade from a previous version of Erigon without losing chain data or your configuration."
sidebar_position: 1
---


# Upgrading from a previous version

Updating to the latest version of Erigon gives you access to the latest features and ensures optimal performance and stability.

## General Recommendations Before Upgrade

* **Read Release Notes**: Carefully review the [Release Notes](https://github.com/erigontech/erigon/releases) for breaking changes and new features relevant to your setup.
* **Terminate your Erigon**: End your current Erigon session by pressing `CTRL+C`. Also stop every other process that uses the same `datadir`, such as a local `rpcdaemon`.
* **Backup**: Always back up your `datadir` before performing major upgrades.

## Upgrading to 3.10

The first start on 3.10 converts the existing `chaindata/` to a new layout. The snapshot files do not change. Before that start, check the following:

* **Stop a local `rpcdaemon`**: the conversion needs exclusive access to `chaindata/`. If an `rpcdaemon --datadir` or another tool still has it open, Erigon does not start. Upgrade `rpcdaemon` together with `erigon`, because an older one refuses the converted datadir.
* **Free disk space**: the conversion needs space in `chaindata/` for a second copy of the latest-state tables and of the transaction lookup table, and in `temp/` for temporary files of the largest of these tables. If it fails, the old `chaindata/` stays usable.
* **Standalone `rpcdaemon` and `txpool`**: the private gRPC API changes, so upgrade them together with `erigon` even when they run on another machine.
* **Other tools**: the first `erigon` start converts `chaindata/`, and so does a 3.10 `integration` command such as `dump_state` or `reset_state`. Some tools, such as `erigon seg ls`, still start on an unconverted datadir, so a tool that starts does not show that the conversion ran. The standalone `downloader` refuses an unconverted `chaindata/` until the first `erigon` start. Do not run an older `integration` or `erigon seg` on a converted datadir: most of their commands do not check its version.
* **Downgrade**: older Erigon versions refuse the converted datadir. To go back, remove `chaindata/`; Erigon then [rebuilds it from the snapshots](../../fundamentals/database).
* **Downgrade and expired Caplin sidecars**: Caplin now renames an expired folder in `<datadir>/caplin/blobs` or `<datadir>/caplin/column` to `.pruning-<number>` or `.pruning-<number>-<n>` and deletes it in the background, also after a restart. Older versions ignore these folders and never delete them. Before a downgrade, wait until none are left, or stop the node and delete them by hand.
* **Beacon API**: request bodies of the Caplin `POST` endpoints for validators and pool operations now have size limits. Batches under `/eth/v1/beacon/pool/` and `/eth/v*/validator/` also have item limits, for example 2,048 aggregates in a JSON body or 1,024 in an SSZ body, or 512 sync committee contributions on mainnet. A larger body or batch gets a `400` response, so split large batches. JSON blocks sent to the publish endpoints are also checked more strictly. Body fields of another fork or block type, and a Deneb to Fulu request to `/eth/v*/beacon/blocks` without `signed_block`, now get a `400` response. From Gloas on, an unknown field directly in the block body or in `signed_execution_payload_bid` gets a `400` response. In Gloas, this also applies to `eth1_data`. Before Heze, execution requests with `validator_pq_registrations` or `builder_pq_registrations`, even if empty or null, also get a `400` response.
* **Light client API**: in Caplin light client responses and events from Capella until Gloas, the execution payload header is now `execution`, not `execution_payload_header`. Clients that read the old key must read `execution`.
* **Fee recipients**: `prepare_beacon_proposer` answers `200` but keeps a fee recipient only for an index in the head state's validator registry, and none while Caplin has no head state. A validator client that registers only once at startup can then propose with the zero address, so make sure it registers again every epoch.
* **Block tracing RPC**: in `debug_traceBlock`, `debug_traceBlockByNumber` and `debug_traceBlockByHash`, the `error` of a transaction that could not be traced is now the error message string, not a `{code, message}` object. Clients that read `error.message` must read `error`.
* **RPC gas cap**: the default `--rpc.gascap` is 200M instead of 50M. A call without `gas` and with a nonzero gas price now needs the sender to cover 200M gas. Set `--rpc.gascap=50000000` to keep the old cap.
* **Seven old Caplin retention flags** are deprecated and will be removed in the next release. Use the following forms for embedded Caplin without `--caplin.use-engine-api`. See [Caplin retention](../../fundamentals/caplin#retention) for what a slot count downloads and keeps.
  * Replace `--caplin.blocks-archive` with `--caplin.prune.distance=keep-all`.
  * Replace `--caplin.states-archive` with `--caplin.prune.distance=keep-all --caplin.prune.states=keep-all`.
  * Replace `--caplin.blobs-archive` with `--caplin.prune.distance=keep-all --caplin.prune.sidecars=keep-all`. For both states and blobs, use `--caplin.prune.mode=archive`.
  * Replace `--caplin.blobs-archive-from-slot=N` with `--caplin.prune.distance=keep-all --caplin.prune.sidecars=from:N`. For `N=0`, use the full blob archive above.
  * Omit `--caplin.columns-keep-slots=K` at or below the column serving window. Above it, set `--caplin.prune.sidecars` to the larger of `K` and the sidecar window. Add `--caplin.prune.distance=keep-all` above the block window. The new flags cannot combine a blob archive with a longer column window.
  * Omit `--caplin.blobs-immediate-backfill` with a blob archive. Otherwise, replace it with `--caplin.prune.sidecars=131072` on mainnet, Sepolia and Hoodi, or `--caplin.prune.sidecars=262144` on Gnosis and Chiado. Use the larger count if you also keep columns longer.
  * `--caplin.blobs-no-pruning` has no replacement.
* **Caplin blob history**: a node with blob pruning on and no blob archive no longer deletes every expired blob folder. At its first start, Caplin keeps the folders in `<datadir>/caplin/blobs` that end more than one blob retention window (about 18 days on mainnet) before the oldest slot it must keep, and the folders that follow them without a gap. These folders can remain after a run with pruning off, a blob archive or a stop of more than one window. Caplin stores where this history ends. Later starts keep the same history. Caplin does not free their disk space. To free it, stop the node and delete the folders with a number of at most `toSlot / 10000` (integer division), where `toSlot` is from the `Keeping blob history` log line; keep the higher folders and `chaindata`. A start with `--caplin.blobs-no-pruning` or any blob archive clears the stored end. This includes `--caplin.blobs-archive`, `--caplin.blobs-archive-from-slot`, `--caplin.prune.sidecars=keep-all`, `--caplin.prune.sidecars=from:<slot>` and `--caplin.prune.mode=archive`. With `--caplin.use-engine-api`, Caplin ignores these flags. With blob pruning on and a non-zero start slot (`--caplin.blobs-archive-from-slot` or `--caplin.prune.sidecars=from:<slot>`), Caplin deletes whole folders older than both the start slot and the serving window.
* **Caplin network check at start**: Caplin compares the genesis validators root of its stored genesis state, its local finalized state and each checkpoint state with the network it runs. A `<datadir>/caplin` folder of another beacon network stops the start. First check `--chain`, `--datadir` or the custom genesis. Remove `<datadir>/caplin` (not `<datadir>/snapshots/caplin`) and resync only if they are correct. A checkpoint endpoint that serves a state of another network counts as a failed endpoint; if no endpoint serves a valid state, Caplin starts from a usable local finalized state of this network. With checkpoint sync off, a local finalized state file that exists but cannot be read now stops the start; before, Caplin started from genesis. `erigon` now exits when the embedded Caplin stops with an error; before, it logged the error and kept running.

## Upgrading from 3.8 to 3.9

{/* llms-pinned-version: [v3.9.0 release notes](https://github.com/erigontech/erigon/releases/tag/v3.9.0) */}

A 3.8.x node upgrades to 3.9 in place: there is no re-sync. On its first start, 3.9 applies a small database migration and marks `chaindata/` as schema 7.1. Before restarting on the new version, check the following:

* **Glamsterdam on mainnet**: 3.9 schedules the Glamsterdam fork on Ethereum mainnet for 26 January 2027 at 14:40:23 UTC (epoch `505600`). 3.8 has no mainnet date for it, so upgrade mainnet nodes before then. If you use an external consensus client, upgrade it to a release with the same schedule. If you use Caplin, from that fork on a validator client must request blocks with `POST /eth/v4/validator/blocks/{slot}`. A `GET` block request is refused.
* **No downgrade**: do not go back to 3.8 after 3.9 has run on the datadir, and do not remove `chaindata/` by hand. 3.9 marks `chaindata/` as schema 7.1, and its history files in `snapshots/` use a newer format: 3.8, and a 3.8 `rpcdaemon` reading the datadir directly, stop at startup with `Snapshot file is newer than this Erigon build supports` even after `chaindata/` is removed. The only way back to 3.8 is the backup you made before the upgrade. On a chain with published snapshots and with downloads on, you can rebuild the datadir: run `erigon seg reset --datadir=<datadir>` and start the node again on 3.9. The reset reads the chain name from `chaindata/`, so after a manual removal it fails unless you also pass `--chain`. Do not run the reset on a chain with no published snapshot list, such as a custom chain. It normally stops with `loading remote preverified snapshots for chain ...`, but if `ERIGON_REMOTE_PREVERIFIED` names a list file, it goes ahead and deletes `chaindata/` and the block snapshot files, even the ones that the list names. On every chain, unset `ERIGON_REMOTE_PREVERIFIED` before the reset: a list file with no snapshot names is also accepted, and the reset then deletes all snapshot files and `chaindata/`. With downloads off, the snapshot files that the reset deletes do not come back. In all these cases, keep the backup.
* **Standalone RPC daemon and txpool**: the private APIs are now ETHBACKEND 5.0 and KV 7.4. Upgrade a standalone `rpcdaemon` together with Erigon: a 3.8 `rpcdaemon` connected to a 3.9 Erigon, or the reverse, logs `incompatible interface versions` and shuts down. Upgrade a standalone `txpool` at the same time: a 3.9 `txpool` refuses to start against a 3.8 Erigon.
* **Commitment format**: new datadirs use the new commitment format (v3). An existing datadir with commitment files in `snapshots/` keeps its current format, and at each start Erigon logs warnings that explain how to switch. Switching is optional. Before you switch, unset `COMMITMENT_V3` and `ERIGON_COMMITMENT_V3` if either is `false`, and remove `--experimental.commitment-v3=false`: they select the old format. Then stop Erigon and use one of these ways:
  * **Download the new files**: works only on a chain with published snapshots and with downloads on. First remove any snapshot list override (`--snap.chaintoml-url`, `--snap.p2p-manifest`, `ERIGON_REMOTE_PREVERIFIED`, `SNAPS_GIT_BRANCH` or `ERIGON_SNAPS_GIT_BRANCH`), because with one the reset or the next start can use the old files again. Run `erigon seg reset --datadir=<datadir>`, which deletes `chaindata/` and the snapshot files that are not in the published list, including the old commitment files. The next start downloads the new snapshot files and executes from them. If `COMMITMENT_V3` or `ERIGON_COMMITMENT_V3` is still `false`, the reset uses the published list of the old format: it keeps only the commitment files in that list and deletes the ones that your node made itself.
  * **Convert the local files**: needs no published snapshots and no downloads. Run `integration commitment convert --v3 --datadir=<datadir> --chain=<chain>`, then `integration stage_exec --reset --datadir=<datadir> --chain=<chain>`, and start Erigon. See `--experimental.commitment-v3` in [Configuring Erigon](../../fundamentals/configuring-erigon) for what to do if the conversion refuses the datadir and how to undo it.

  To keep the current format without the warnings, start Erigon with `--experimental.commitment-v3=false`. A datadir that has commitment state only in `chaindata/` and no commitment files yet, such as a young custom chain, needs this flag: without it, 3.9 selects v3 and stops at startup.
* **Removed flags**: `--vmdebug`, `--trace.maxtraces` (also on the standalone `rpcdaemon`) and `--aa` now prevent startup, on the command line and as keys in a `--config` file. Remove them. `--tls` without both `--tls.cert` and `--tls.key` is now a startup error instead of a warning.
* **Boolean flags set to false**: `--ws`, `--txpool.disable`, `--proposer.disable`, `--fakepow`, `--nodiscover` and `--sentry.log-peer-info` now follow their value. Before, setting any of them, even to `false` (for example `ws: false` in a config file), turned the feature on. Check that your settings still give the behaviour you expect.
* **Transaction pool**: the default `--txpool.globalqueue` drops from 30,000 to 10,000 queued transactions. Set `--txpool.globalqueue=30000` to keep the old limit. A new peer is now sent at most 4,096 transaction hashes (`--txpool.newpeer.announcements`, `0` for no limit).
* **Custom chains**: `shanghaiTime` now needs the block forks up to London, and each timestamp fork after Shanghai needs its predecessor scheduled at the same time or earlier. For example, a genesis file with `shanghaiTime` but no `londonBlock`, or with `pragueTime` but no `cancunTime`, worked on 3.8 and now fails at startup. Fix the genesis file and any fork overrides before upgrading.
* **JSON-RPC over GET**: a call sent as `GET /?method=...` now needs `Content-Type: application/json` (or `application/json-rpc` or `application/jsonrequest`); without it the server answers HTTP `415`. An empty `GET` health check is unchanged. Responses to clients on `127.0.0.1` or `::1` are no longer gzip-compressed, unless the request carries `X-Forwarded-For` or `Forwarded`. Set `--http.compression.loopback` if a proxy on the same host needs compressed responses.
* **Trace methods**: the `gasBailOut` parameter is removed from `trace_replayTransaction`, `trace_replayBlockTransactions`, `trace_transaction`, `trace_get`, `trace_block` and `trace_filter`. A trace config now follows the required arguments directly, so callers that still pass `gasBailOut` must drop it.
* **Deprecated settings**: `--exec.no-prune` is now `--debug.exec.no-prune` (the old name still works, with a warning). `--experimental.parallel-commitment` and `COMMITMENT_PARALLEL` no longer have any effect. `EXEC3_PARALLEL=false` is ignored: use `--exec.serial` for a single execution worker.
* **Building from source**: requires Go 1.27.4 or newer.
* **Engine API, beacon API and JSON-RPC**: several methods changed results, limits or error codes. Review the [v3.9.0 release notes](https://github.com/erigontech/erigon/releases/tag/v3.9.0) if you run applications or integrations against the RPC.

## Managing your Data

Erigon 3.1 introduces a new snapshot format while continuing to support the old one. This means that new releases are fully compatible with your existing data. However, users who want the latest data files and data-specific fixes can perform an **optional** manual data upgrade:

1. Backup your datadir.
2. [Upgrade your Erigon installation](#upgrading-your-erigon-installation) whether from a binary, compiled source code, or Docker.
3. Upgrade your snapshots using one of the [options below](#snapshots-upgrade-options).
4. Run Erigon; it downloads any missing snapshots and resumes syncing.

### Snapshots Upgrade Options

* `erigon snapshots update-to-new-ver-format --datadir /your/datadir`: converts your existing snapshots in place to the latest format, **keeping your data**. Quicker, but you won't get the full performance benefits of freshly built snapshots.
* `erigon snapshots reset --datadir /your/datadir`: **destructive** — deletes `chaindata/` (and any leftover `heimdall/` and `polygon-bridge/` directories from a former Polygon datadir) and removes any snapshot files **not** in the preverified set (locally generated files), unless `--keep-local-snapshots` is set. A `.torrent` with a mismatched hash is removed and its data file kept. On the next start Erigon re-hashes every preverified snapshot without a matching `.torrent`, downloads only **missing or differing** pieces, and rebuilds state.

:::warning
`erigon snapshots reset` does **not** reuse your `chaindata/` — it deletes the chaindata DB (and any leftover Polygon aux directories) and any locally generated snapshots, then rebuilds state on the next start (downloading only missing or differing pieces). Back up your `--datadir` first, and prefer `update-to-new-ver-format` if you want to keep your current data.
:::

Choose `update-to-new-ver-format` to convert your data in place, or `reset` for a clean reset to the preverified snapshot set.

<details>

<summary>Why Upgrading Erigon Doesn't Always Fix Your Data</summary>

Upgrading Erigon involves a key distinction between its core software and its data files, which are managed separately. This approach is rooted in practicality and user control.

The Erigon **software** is the application that processes and interacts with blockchain data. However, the majority of the data itself, including the state of the network, exists in **data files** that you download and store locally.

If a bug is discovered, it is often in the data itself rather than a flaw in the Erigon code. In such a case, simply updating the Erigon binary won't resolve the issue because the faulty data remains on your disk. This is because Erigon upgrades do not normally alter the data files. You must reset and re-download the data snapshots to get the corrected files.

This separation prevents unnecessary and time-consuming processes. The Erigon team cannot regenerate months of data for every minor bug fix, and users shouldn't have to re-download terabytes of information with every new weekly software release.

This design also provides flexibility. A user might need a specific data fix but prefer to remain on an older software version due to a known bug or regression in the latest release. Similarly, a user might be satisfied with their current data set and only need to update the Erigon binary.

While this dual-versioning system may seem complex, it is a deliberate design choice that optimizes for both efficiency and user autonomy.

</details>

### Snapshots Downgrade Options

If upgrading snapshots(`3.0`to `3.1`) now happens automatically, you should follow these instructions for downgrading:

:::warning
**WARNING**: This algorithm will remove incompatible `3.1` snapshot files because they are not backward-compatible.
:::

1. Make sure that you're running Erigon on a 3.1.x version; check with `erigon --version`.
2. Run `erigon snapshots reset-to-old-ver-format --datadir /your/datadir` to reset your snapshots to the old format.
3. `git checkout v3.0.x` to check out the preferred `3.0` version. For example, the latest 3.0 release is: `git checkout v3.0.17`
4. Run your old version of Erigon.

## Upgrading your Erigon Installation

Follow the below instructions depending on your installation method:

* [Pre-built binaries](#pre-built-binaries-linux-only)
* [Docker](#docker)
* [Compiled source code](#compiled-from-source)

### Pre-built Binaries (Linux only)

Download the latest binary file from [https://github.com/erigontech/erigon/releases](https://github.com/erigontech/erigon/releases), verify the [checksum](/get-started/installation/#install-prebuilt), and reinstall it; no other operation is needed. Releases ship Linux binaries only (amd64 and arm64); on macOS, use [Docker](/get-started/installation/#install-docker) or [build from source](/get-started/installation/#install-source).

### Docker

If you're using Docker to run Erigon, the process to upgrade to a newer version of the software is straightforward and revolves around pulling the latest Docker image and then running it.

Pull the new image, then start it with the same `-v` volume and `--datadir` as the old container, and the same `--user` if you set one, so that the new version uses your existing data directory. The [Docker installation](/get-started/installation/#install-docker) instructions show the full command.

### Compiled from source

To upgrade Erigon to a newer version when you've originally installed it via Git and manual compilation, follow the [build from source](/get-started/installation/#install-source) instructions from step 2.2, "Check Out the Desired Stable Version (Tag)".
