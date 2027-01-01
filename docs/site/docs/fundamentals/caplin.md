---
title: "Caplin"
description: "Erigon's built-in consensus layer — run a full node without an external CL client."
sidebar_position: 6
---

# Caplin

Caplin is Erigon's embedded Consensus Layer. It runs inside the Erigon process and keeps all of its data under the same `--datadir` as the execution layer, so a full node needs neither a second client process nor a second datadir to operate.

Caplin does write to disk. It maintains an indexing database at `<datadir>/caplin/indexing`, its own snapshots under `<datadir>/snapshots/caplin`, and further subdirectories for blobs, PeerDAS column data and beacon state. What Caplin removes is the separate process and separate datadir of an external consensus client — not the storage itself.

## Caplin Usage

Caplin is enabled by default, at which point an external consensus layer is no longer needed.

```bash
./build/bin/erigon
```

## Retention

Embedded Caplin reads `<datadir>/caplin/retention.json` before Erigon opens `chaindata`. Caplin saves the setting after it loads the checkpoint state, opens its databases and sets up the P2P listeners. Pruning starts later. If startup fails before the listeners are ready, the retention file stays unchanged.

Without retention flags, Caplin uses the stored setting. A new data directory defaults to `minimal`. If the index contains a finalized slot from an older version and there is no retention file, Caplin keeps the old behavior until you use `--caplin.prune.*`. On that first start with the new flags, Caplin has no stored setting to compare and gives no warning if you reduce retention.

If Caplin cannot read `retention.json`, restore the file from a backup of this data directory. If you remove the file and start without retention flags, Caplin can prune an archive. If you know the previous setting, you can instead stop the node, move the damaged file aside and start Erigon once with all the `--caplin.prune.*` flags for that setting.

Standalone Caplin and nodes that use `--caplin.use-engine-api` support only `minimal` retention. Both refuse to start if the stored setting keeps more history.

* To keep the stored setting, start Erigon without `--caplin.use-engine-api`. To switch to `minimal`, first start Erigon once with `--caplin.prune.mode=minimal` and without `--caplin.use-engine-api`.
* For standalone Caplin, run Caplin inside Erigon or use a new data directory. On a chain with published snapshots, `erigon seg reset` with `--caplin-blobs` clears the setting and deletes `chaindata`, blob sidecars and data columns. `--caplin` alone keeps the setting.

The deprecated overrides `--caplin.blobs-immediate-backfill`, `--caplin.columns-keep-slots` and `--caplin.blobs-no-pruning` apply only to the current run. On a new node, an override alone stores `minimal`. If you also set deprecated archive flags, Caplin stores the archive setting.

Only `--caplin.prune.*` flags can reduce stored retention. Removing a deprecated archive flag leaves the archive active. Erigon refuses to start if a new setting needs more history than the stored setting permits, even with deprecated flags.

Any `--caplin.prune.*` flag sets the whole retention setting. In `pruned` mode, each part you omit returns to its default, even if the stored setting keeps more. For example, on a mainnet archive node, passing only `--caplin.prune.sidecars=131072` turns off block and state archiving.

If you kept the default sidecar windows or used a fixed start slot above zero, the retention check accepts a distance up to the shorter of the blob and data column windows. To switch from a fixed start slot above zero to a longer distance, or from a distance to a fixed slot, reset first.

To repair a damaged index, stop the node and run `erigon seg reset --datadir=<datadir> --chain=<chain> --caplin --dry-run`. Review the files listed before you repeat the command without `--dry-run`. The reset deletes `chaindata`, the Caplin index and local snapshots outside the published list. It keeps `caplin/blobs`, `caplin/column` and `caplin/retention.json`. The stored limits still apply. If there was no retention file, Caplin treats the next start as a new data directory.

To clear the retention setting, use `--caplin-blobs` instead of `--caplin`. Check the chain and the file list with `--dry-run` first. This reset also deletes blob sidecars and data columns. Peers may no longer have older data. Start with the new flags. For a custom genesis file, an unknown chain or a chain without a published snapshot list, use a new data directory instead of a reset.

| Flag | Values | Meaning |
|------|--------|---------|
| `--caplin.prune.mode` | `archive`, `pruned`, `minimal` | `minimal` keeps the serving windows of the chain. `archive` keeps all blocks, states and whole blobs. It keeps data column sidecars only for the serving window. `pruned` applies the other three flags to `minimal`. |
| `--caplin.prune.distance` | `keep-all` | Keeps beacon blocks since genesis. A number of blocks is not available yet |
| `--caplin.prune.sidecars` | `<slots>`, `from:<slot>`, `keep-all` | A slot count keeps whole blobs and data column sidecars for that many slots behind the current slot. `from:<slot>` keeps blobs from that slot. `keep-all` keeps all blobs. Both keep data column sidecars only for the serving window. If you switch from a stored full blob archive to a distance longer than the column serving window, Caplin warns that older data columns are missing. The extra range fills as the head advances. |
| `--caplin.prune.states` | `0` (default), `keep-all` | Keeps historical beacon states |

* One of the last three flags without `--caplin.prune.mode` means `pruned`. With `archive` or `minimal` it is an error.
* `--caplin.prune.sidecars=<slots>` must cover both serving windows. The minimum is 131072 slots on Ethereum mainnet, Sepolia and Hoodi, 262144 on Gnosis and Chiado. A value above the block serving window needs `--caplin.prune.distance=keep-all`, and so do `from:<slot>` and `keep-all`.
* `--caplin.prune.states=keep-all` needs `--caplin.prune.distance=keep-all`.
* Any `--caplin.prune.sidecars` value makes Caplin take all data columns and keep whole blobs from the sidecar floor, which costs more network traffic and disk.
* The data column serving window starts at the first slot of an epoch, even if the data directory has no retention record. With `--caplin.columns-keep-slots=0`, Caplin keeps the longer of that window and the sidecar distance.
* `minimal` keeps the serving windows unless you override the column window for this run. A new node does not download the block window: it starts with the blocks of its first sync and reaches the window as the head advances.
* With `--caplin.prune.sidecars=<slots>`, forward sync waits for missing beacon blocks back to the start of the blob serving window at the checkpoint, or further back if the execution layer needs older blocks. On networks that support backfill, adding `--caplin.prune.distance=keep-all` makes forward sync wait back to Bellatrix or existing snapshots. In that case Caplin downloads blocks before Bellatrix in the background. On restart, Caplin can use blocks already on disk without asking peers. Caplin backfills one window of blobs and neither downloads nor builds blob snapshots. Peers only have to serve that window. A larger slot count keeps sidecars longer as the current slot advances. It does not fetch older sidecars on startup.
* You cannot combine any `--caplin.prune.*` flag with `--caplin.blocks-archive`, `--caplin.states-archive`, `--caplin.blobs-archive`, `--caplin.blobs-archive-from-slot`, `--caplin.columns-keep-slots` or `--caplin.blobs-immediate-backfill`. You can still use `--caplin.blobs-no-pruning`. With `--caplin.use-engine-api`, Caplin ignores the prune flags. In this mode, `--caplin.columns-keep-slots` and `--caplin.blobs-immediate-backfill` still work and have no replacement.
* A nonzero `--caplin.columns-keep-slots` can shorten the column serving window for this run. Erigon refuses a count below a stored `--caplin.prune.sidecars` distance.

Caplin prunes blob snapshots only with a stored retention setting or a positive start slot. It checks files entirely below the blob retention floor, oldest first, and always keeps the newest file. With a stored setting such as `minimal` or a sidecar distance, it stops at the first filename missing from the chain's preverified list. A positive start slot set with `--caplin.prune.sidecars=from:<slot>` or `--caplin.blobs-archive-from-slot` bypasses this list check. With `--caplin.prune.sidecars=keep-all` or `--caplin.blobs-no-pruning`, Caplin keeps every blob snapshot file.

The older retention flags still work and print a warning. Erigon will remove them in the next release.

Check the startup warning before you replace deprecated flags. The table shows each flag on its own. Repeat the other `--caplin.prune.*` flags needed to keep your current history.

| Old flag | New form |
|----------|----------|
| `--caplin.blocks-archive` | `--caplin.prune.distance=keep-all` |
| `--caplin.states-archive` | `--caplin.prune.distance=keep-all --caplin.prune.states=keep-all` |
| `--caplin.blobs-archive` | `--caplin.prune.distance=keep-all --caplin.prune.sidecars=keep-all`; together with `--caplin.states-archive`: `--caplin.prune.mode=archive` |
| `--caplin.blobs-archive-from-slot=N` | `--caplin.prune.distance=keep-all --caplin.prune.sidecars=from:N`; `N=0` is the same as `--caplin.blobs-archive` |
| `--caplin.columns-keep-slots=K` | If `K` is at or below the column serving window, omit the flag. Caplin keeps columns for the full window (131072 slots on mainnet). This can turn lazy blob storage back on for supernodes. For `K` above the window, use `--caplin.prune.sidecars=N`, where `N` is the larger of `K` and the chain's sidecar window. Add `--caplin.prune.distance=keep-all` if `N` exceeds the block window. Caplin takes all data columns, keeps whole blobs for `N` slots and backfills one blob serving window. The new flags cannot combine a blob archive with a longer column window. |
| `--caplin.blobs-immediate-backfill` | With a blob archive, omit the flag. Otherwise, use `--caplin.prune.sidecars=131072` (262144 on Gnosis and Chiado). With `--caplin.columns-keep-slots` above this window, use the larger count for both blobs and columns. |
| `--caplin.blobs-no-pruning` | none. Without it, Caplin deletes expired blob folders except those kept as history. A bounded archive keeps no expired folders as history. |

The older flags:

* `--caplin.states-archive`: Enables the storage and retrieval of historical state data, allowing access to past states of the blockchain for debugging, analytics, or other use cases.
* `--caplin.blocks-archive`: Enables the storage of historical block data, making it possible to query or analyze full block history.
* `--caplin.blobs-archive`: Enables the storage of historical blobs, ensuring access to additional off-chain data that might be required for specific applications.
* `--caplin.blobs-archive-from-slot <slot>` keeps blobs from this beacon slot onward. It also keeps all beacon blocks. Caplin always keeps the serving window (about 18 days), even if the slot is newer. On first sync it downloads only blob snapshots that reach the slot or that window. With `--caplin.custom-config` or `--caplin.custom-genesis`, it downloads every blob snapshot and then prunes older ones. It always keeps the newest blob snapshot. On Ethereum, a rollup can compute the slot from an L1 block timestamp as `(timestamp - genesis_time) / 12`. Peers do not have to serve blobs older than the serving window. To backfill older blobs, set `--caplin.blobs-backfill-endpoint` to an archive-capable endpoint. Caplin keeps the stored slot unless you set `--caplin.prune.*` flags. To raise the slot and drop older blob snapshots, use `--caplin.prune.distance=keep-all --caplin.prune.sidecars=from:<slot>` and repeat the other `--caplin.prune.*` flags in use, such as `--caplin.prune.states=keep-all`. If Caplin has a stored setting, follow the reset steps above before lowering the slot or switching to a full blob archive.

If the `CaplinBlobSidecars` integrity check reports a broken range on a snapshotter, stop the node and run `capcli blob-snapshots-repair --datadir=<datadir> --chain=<chain> --endpoint=<url> --from-slot=<slot> --to-slot=<slot>`. Use whole frozen blob segments. The end slot is exclusive. If the command is killed or reports a failed restore, keep the node stopped and run it again so it first restores any originals in `<datadir>/blob-repair/`, or in `snapshots/blob-repair/` when `snapshots/` is on another filesystem than the datadir. The command updates existing pins in `snapshots/preverified.toml` and exits with code 0 only after all rebuilt segments pass the same check. Then release the repaired files.

To get the repaired files on other nodes, stop each node. By default, [`erigon seg reset`](/fundamentals/snapshots-management#path-1--re-download-the-snapshot-set-erigon-seg-reset) deletes `chaindata/`, the snapshot lock `snapshots/preverified.toml` and local snapshots outside the published list. Run `erigon seg reset --datadir=<datadir> --chain=<chain> --dry-run` first and review the files it would delete. Then run the same command without `--dry-run`. Restart with the downloader enabled to fetch the repaired files and resync.

In addition, Caplin can backfill recent blobs for an op-node or other uses:

* Use `--caplin.prune.sidecars=131072` (262144 on Gnosis and Chiado) to backfill one window of blobs, about 18 days on mainnet. This also works if the stored setting is `minimal`.

The blob backfill can also ask a beacon API endpoint first, which is much faster than peers and covers slots that peers no longer serve:

* `--caplin.blobs-backfill-endpoint <url>`: Beacon API endpoint asked for a block's blobs before peers; repeat it for fallback endpoints. The blobs are verified against the block before they are stored, so the endpoint does not need to be trusted. A numeric `--caplin.prune.sidecars` value limits requests to one serving window (4096 epochs, about 18 days on mainnet), even with an endpoint. For a blob archive that extends beyond this window, use an endpoint that serves older slots. An endpoint that does not serve several slots in a row is not asked for older slots until the next backfill pass, and one that keeps failing (down, timing out or rate-limiting) is paused for 5 minutes; peers fill what the endpoints do not. From Fulu on, a beacon node builds blob sidecars from data columns and can serve them only when it keeps at least half of the columns (a supernode or semi-supernode). Before Gloas the backfill asks for `blob_sidecars` first, because verifying the proofs an endpoint serves costs much less than computing them; an endpoint that does not serve that API, such as Nimbus, is asked for `blobs` instead, and the backfill computes the KZG proofs of those blobs.
* `--caplin.blobs-backfill-endpoint-workers <n>`: KZG proofs the backfill computes at a time, one CPU each, for fetched blobs that come without a proof (as from the `blobs` API) or whose proof the endpoint left out; up to twice as many blocks are fetched at a time. Verifying the fetched blobs runs outside this limit and costs about 2% of computing their proofs. The default picks a quarter of the CPUs the process may use, at least 1 (4 on a 16-core machine). In a container this follows the CPU limit (`--cpus` or a Kubernetes CPU limit), as `GOMAXPROCS` does; set `GOMAXPROCS` or this flag where the limit is not detected, for example under Windows job objects. Each worker keeps about one CPU busy, so a node with validators can set a lower value to leave the CPU to attestation and block processing, and a dedicated archive node can set a higher one, for example `8` on a 16-core machine. At startup the node logs the endpoints (host only), the worker count and the number of CPU cores, and warns when there are more workers than cores.

With state archival enabled, Caplin's indexing database (`<datadir>/caplin/indexing`) is pruned automatically: state rows already frozen into snapshots are deleted on the antiquary cadence, so the database holds only the un-frozen tail. The `mdbx.dat` file does not shrink when rows are pruned — freed pages are reused, bounding future growth. Set `CAPLIN_STATE_PRUNE_DISABLE=true` to turn pruning off.

### PeerDAS Data Column Retention

For nodes participating in PeerDAS (EIP-7594), Caplin retains data column sidecars for a configurable window:

* The deprecated `--caplin.columns-keep-slots` flag sets the number of slots to keep for this run. The default `0` uses the sidecar distance if set, or the chain's serving window otherwise. The window is `MIN_EPOCHS_FOR_DATA_COLUMN_SIDECARS_REQUESTS × SLOTS_PER_EPOCH` (131072 slots, about 18 days on mainnet). On a supernode, a nonzero value also turns off [lazy blob mode](#lazy-blob-mode).

Caplin combines finalized columns into pack files in the background. Late arrivals and slots skipped during a restart can remain in individual files. Both formats are readable. On Windows, background compaction is disabled, but batch writes can still create packs.

**Before downgrading** to Erigon 3.8 or earlier, make sure your backup contains the columns you need as individual files. A recent backup may already contain packs, even on Windows. Older versions without pack support cannot serve columns stored only in packs. To serve them again, restore the individual files or run Erigon 3.9 or later.

### Lazy Blob Mode

From Fulu on, a supernode (a node that has every data column in custody) can rebuild the blobs of a block from its columns, so it does not need to store the blob sidecars as well. In lazy mode Caplin stores the columns of a block but no blob sidecars, and the blob endpoints build the blobs from the columns when they are requested: `/eth/v1/beacon/blobs` for every block from Fulu on, and `/eth/v1/beacon/blob_sidecars` for Fulu blocks only.

A supernode uses lazy mode for the blocks from the slot at which it became a supernode, when all of these hold:

* the active retention setting has no sidecar distance or blob archive, and both `--caplin.blobs-immediate-backfill` and `--caplin.blobs-no-pruning` are off,
* `--caplin.columns-keep-slots` is `0`,
* the retention windows of the data columns and of the blocks cover the blob retention window (they do on Ethereum mainnet).

Setting `--caplin.columns-keep-slots` to a non-zero value, `--caplin.prune.sidecars`, `--caplin.prune.mode=archive`, `--caplin.blobs-no-pruning`, `--caplin.blobs-archive`, `--caplin.blobs-archive-from-slot` or `--caplin.blobs-immediate-backfill` turns lazy mode off, and Caplin stores blob sidecars again. The blobs of the period in which the node ran in lazy mode have no sidecars: the node serves them from their columns, until those columns are pruned. An Erigon binary without lazy mode finds no blob sidecars for that period.

Caplin can also be used for [block production](../staking/caplin), aka **staking**.

## Beacon API Configuration

When Caplin is running, it exposes a Beacon API that external tools can query. The following flags control the Beacon API server:

| Flag | Default | Description |
|------|---------|-------------|
| `--beacon.api.addr` | `localhost` | Listening address for the Beacon API |
| `--beacon.api.port` | `5555` | Listening port for the Beacon API |
| `--beacon.api.vhosts` | (empty) | Additional exact hostnames without ports. Use the ASCII (Punycode) form for internationalized names. Wildcards are unsupported and `any` is a literal hostname. Caplin accepts localhost, IP addresses and the configured listen name by default. |
| `--beacon.api.cors.allow-origins` | (empty) | CORS is off by default. Every cross-origin POST requires an exact origin such as `https://dashboard.example` and an allowed method, even for queries such as `validator_balances`. Omit the default port (`:443` for HTTPS or `:80` for HTTP) to match the browser’s `Origin` header. For credentialed requests, list exact origins only. |
| `--beacon.api.cors.allow-methods` | `GET, POST, PUT, DELETE, OPTIONS` | CORS allowed methods |
| `--beacon.api.cors.allow-credentials` | `false` | Allow credentials in CORS requests |
| `--beacon.api.protocol` | `tcp` | Network protocol (`tcp`, `tcp4` or `tcp6`). Standalone Caplin always uses `tcp`. |
| `--beacon.api.read.timeout` | `5` (embedded), `60` (standalone) | HTTP server read timeout, in seconds |
| `--beacon.api.write.timeout` | `31536000` | HTTP server write timeout, in seconds (~1 year) |
| `--beacon.api.idle.timeout` | `25` | Idle timeout in seconds for embedded Caplin. Standalone Caplin uses the write timeout. |
| `--beacon.api.preserve-graffiti` | `false` | Use validator-supplied graffiti exactly as given, without prefixing the EL+CL client identification segment |

For JSON POST requests, set `Content-Type: application/json` (for example, `curl -H 'Content-Type: application/json' -d '[]'`). For SSZ, use `application/octet-stream` on endpoints that support it. The default form encoding from `curl -d` returns HTTP 415 for non-empty POST bodies.

Behind a reverse proxy, preserve the original `Host` header (in nginx, `proxy_set_header Host $http_host;`) and add the public hostname to `--beacon.api.vhosts`. Rewriting the host can cause browser POST requests to return HTTP 403.

Enable the API with `--beacon.api=<namespaces>`. In embedded Caplin, `--chain=dev` enables `beacon,node,validator,config,events` automatically. See [Caplin for staking](../staking/caplin) for the full namespace list.

By default, block-production requests that include a `graffiti` value have the [client-version graffiti standard](https://github.com/ethereum/execution-apis/blob/main/src/engine/identification.md)'s identification segment (execution and consensus client codes and commit prefixes, e.g. `EGab48CN5c2c`) prefixed to them, truncating the supplied graffiti to fit the 32-byte field if needed. Set `--beacon.api.preserve-graffiti` to use the supplied graffiti as decoded instead, with no prefix or truncation. A supplied `graffiti` value shorter than 32 bytes is right-padded (its bytes come first, zero bytes fill the rest) under both settings.

:::note
Enabling the Beacon API increases RAM usage by roughly **6 GB**. Account for it when sizing your host — see [Hardware Requirements](../get-started/hardware-requirements).
:::
