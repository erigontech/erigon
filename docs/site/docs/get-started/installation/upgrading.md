---
title: "Upgrading from a previous version"
description: "Upgrade from a previous version of Erigon without losing chain data or your configuration."
sidebar_position: 1
---


# Upgrading from a previous version

Updating to the latest version of Erigon gives you access to the latest features and ensures optimal performance and stability.

## Beacon API settings in 3.9.1

{/* llms-pinned-version: Beacon API settings in 3.9.1 */}
{/* llms-pinned-version: In 3.9.0, an empty */}
{/* llms-pinned-version: rolling back to 3.9.0 */}

* **Beacon API hostnames**. If your validator or proxy uses a service name such as `consensus:5052`, add `--beacon.api.vhosts=consensus` when you switch to the new binary. Remove this flag before rolling back to 3.9.0. By default, Caplin accepts localhost, IP addresses and the listen name. Other hostnames receive HTTP 403.
* **Beacon API browser clients**. CORS is now off by default. In 3.9.0, an empty `--beacon.api.cors.allow-origins` list allowed every origin. List the origins of any dashboards that need cross-origin access. Every cross-origin POST needs an exact origin and an allowed method. Neither `*` nor `https://*.example` permits a POST.
* **Beacon API request bodies**. Send JSON with `Content-Type: application/json` or SSZ with `application/octet-stream` where supported. Other media types on non-empty POST requests return HTTP 415. With `curl -d`, add `-H 'Content-Type: application/json'`.

## General Recommendations Before Upgrade

* **Read Release Notes**: Carefully review the [Release Notes](https://github.com/erigontech/erigon/releases) for breaking changes and new features relevant to your setup.
* **Terminate your Erigon**: End your current Erigon session by pressing `CTRL+C`.
* **Backup**: Always back up your `datadir` before performing major upgrades.

## Caplin upgrade for 7 January 2027

{/* llms-pinned-version: Upgrade Caplin to Erigon 3.9.1 or later */}
{/* llms-pinned-version: Erigon 3.9.0 already rejects */}
{/* llms-pinned-version: Upgrading from Erigon 3.9.0 requires */}

**Upgrade Caplin to Erigon 3.9.1 or later before 7 January 2027 at 06:27:35 UTC on mainnet.**
This deadline comes before the Glamsterdam fork. At epoch `501248`, [EIP-8560](https://eips.ethereum.org/EIPS/eip-8560) disables attester slashings.

On Hoodi and Sepolia, upgrade as soon as possible. Erigon 3.9.0 already rejects those blocks by default, but they remain valid until 7 January 2027 at 06:30:48 UTC on Hoodi (epoch `148672`) and 06:32:00 UTC on Sepolia (epoch `373880`).

If you use `--caplin.custom-config` on any of these networks, set `ATTESTER_SLASHINGS_DISABLED_EPOCH` in that file to the epoch listed above for your network. Without it, Caplin waits until Gloas, which is too late on mainnet.

If you set `--caplin.accept-attester-slashings`, remove it when you switch to the upgraded binary. Leaving it set allows blocks with attester slashings after activation.

If you use an external consensus client, check that it follows the schedule for your network. Upgrading from Erigon 3.9.0 requires no chain re-sync.

## Upgrading from 3.8 to 3.9

{/* llms-pinned-version: [v3.9.0 release notes](https://github.com/erigontech/erigon/releases/tag/v3.9.0) */}

A 3.8.x node upgrades to 3.9 in place: there is no re-sync. On its first start, 3.9 applies a small database migration and marks `chaindata/` as schema 7.1. Before restarting on the new version, check the following:

* **Glamsterdam on mainnet**: 3.9 schedules the Glamsterdam fork on Ethereum mainnet for 26 January 2027 at 14:40:23 UTC (epoch `505600`). 3.8 has no mainnet date for this fork, so upgrade Erigon on mainnet before then. If you use Caplin, follow the earlier 7 January deadline above. If you use an external consensus client, also upgrade it to a release with the same schedule. From the fork onward, validator clients using Caplin must request blocks with `POST /eth/v4/validator/blocks/{slot}`. A `GET` block request is refused.
* **No downgrade**: do not go back to 3.8 after 3.9 has run on the datadir, and do not remove `chaindata/` by hand. 3.9 marks `chaindata/` as schema 7.1, and its history files in `snapshots/` use a newer format: 3.8, and a 3.8 `rpcdaemon` reading the datadir directly, stop at startup with `Snapshot file is newer than this Erigon build supports` even after `chaindata/` is removed. The only way back to 3.8 is the backup you made before the upgrade. On a chain with published snapshots and with downloads on, you can rebuild the datadir: run `erigon seg reset --datadir=<datadir>` and start the node again on 3.9. The reset reads the chain name from `chaindata/`, so after a manual removal it fails unless you also pass `--chain`. On a custom chain the reset stops with `config for chain ... is not known`, and with downloads off the snapshot files it deletes do not come back: there, keep the backup.
* **Standalone RPC daemon and txpool**: the private APIs are now ETHBACKEND 5.0 and KV 7.4. Upgrade a standalone `rpcdaemon` together with Erigon: a 3.8 `rpcdaemon` connected to a 3.9 Erigon, or the reverse, logs `incompatible interface versions` and shuts down. Upgrade a standalone `txpool` at the same time: a 3.9 `txpool` refuses to start against a 3.8 Erigon.
* **Commitment format**: new datadirs use the new commitment format (v3). An existing datadir with commitment files in `snapshots/` keeps its current format, and at each start Erigon logs warnings that explain how to switch. Switching is optional, and works only on a chain with published snapshots and with downloads on: remove any snapshot list override (`--snap.chaintoml-url`, `--snap.p2p-manifest`, `SNAPS_GIT_BRANCH` or `ERIGON_REMOTE_PREVERIFIED`), because with one the next start can download the old files again. Then stop Erigon and run `erigon seg reset --datadir=<datadir>`, which deletes `chaindata/` and the snapshot files that are not in the published list, including the old commitment files. The next start downloads the new snapshot files and executes from them. To keep the current format without the warnings, start Erigon with `--experimental.commitment-v3=false`. A datadir that has commitment state only in `chaindata/` and no commitment files yet, such as a young custom chain, needs this flag: without it, 3.9 selects v3 and stops at startup.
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
