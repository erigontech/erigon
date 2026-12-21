# Caplin retention phase S: chain identity and local freezing on a pruned node (plan v4, 2026-12-09)

Goal:
1. `erigon` node start, `erigon snapshots reset`, and the embedded and standalone Caplin never run, reset or download for a chain other than the datadir's own. Out of scope: the standalone downloader, `integration`, `capcli` and the other `snapshots` subcommands.
2. A pruned node can freeze its finalized blocks into private local segments, opt-in with `--caplin.snapgen`. No canonical block inside the serve window and no block the node froze is lost. Private segments are never published.

No new flags, no data cut. A node without `--caplin.snapgen` creates no local segments.

Base: `origin/main`. Facts: code reads at `08469e5aa43` (research log F14–F16, `phase-s.md`). History: v1–v3 failed correctness review (Fable 5.2 xhigh, gpt-6.2-astra xhigh); v4 takes Fable's round 3 findings and two over-engineering reviews, which cut most of the v3 additions in favour of code that erigon already has. Recheck the cited lines on the build base before the first turn.

## Delivery rules

- Codex implements one task per turn; a separate reviewer tries to break it at its head.
- One task is one PR, one concept, at most ~600 non-test lines. It merges alone and Caplin works after it.
- A behaviour change starts with a red test through the real entry point. Record the assertion, the value seen, the green result, and a mutation that turns each guard red. A recorder in a test gets a positive control.
- Dependencies: 2 needs 1. 3 needs 2. 7 needs 4, 5 and 6. 6 needs 4.

## Identity (tasks 1 to 3)

`eth.New` and `snapshots reset` each resolve one `Identity{Hash, Name, Kind}` before selecting public sources. The name matters because mainnet and bloatnet share a genesis hash.

- `empty` means that both canonical block 0 and the stored genesis spec are absent.
- `known` means that the registered spec for the name has a nonzero `GenesisHash` equal to the block 0 hash.
- `custom` means that the hash is nonzero and the name is empty, unregistered or registered for a different hash.

An identity read error stops startup or reset.

**Inputs**

- With a canonical block 0 hash, use that hash and the stored chain config's name. Startup without a genesis file and `snapshots reset` resolve the same identity for a stored name, recovering a missing config and name only from a saved genesis spec that reproduces block 0. A failed recovery or missing block stops startup before it writes settings. With a supplied file, a missing config gives an empty name.
- If canonical block 0 is missing, including after a state reset, use the remaining genesis spec's hash and config name. Startup applies the same name check before it restores block 0.
- On an initialized datadir, startup fills an empty name from the effective chain name, the implicit default or an explicit `--chain`, only if that spec's genesis hash matches. `snapshots reset` fills it only from an explicit `--chain`; the first start stores the name, so later resets find it. Otherwise a custom chain starts privately without `--chain` or with `--chain=dev`. It rejects other explicit chain selections.
- A known identity must match the effective chain name, including the implicit mainnet default. Without an explicit `--chain`, a supplied genesis file or an empty effective name selects the stored identity. A supplied file must reproduce the stored hash after fork overrides or startup returns `GenesisMismatchError`. The file cannot rename the chain.
- On an empty datadir, use the hash of the genesis that the node writes. A matching effective chain spec supplies the name even if its config is unnamed. A nil genesis selects mainnet. With `--override.genesis`, the file supplies both inputs. An unnamed file stays private even on a public hash. The CLI rejects `--chain` together with `--override.genesis`.
- Without a genesis file or `--chain`, `resolveChainName` maps a registered `--networkid` to its chain. An unmapped ID gives an empty effective name and a fresh datadir gets the mainnet genesis.
- `snapshots reset` reads the stored identity under the datadir lock. It rejects custom chains, requires a matching explicit name when supplied for a known chain, and requires `--chain` for an empty datadir. The selected chain must have a published snapshot source.

**Stored name**

- On a fresh write, `WriteGenesisBlock` stores the resolved name. For a fresh `erigon init`, the chain name in the file takes precedence. An unnamed genesis takes an explicit `--chain` name only if the spec hash matches.
- Over canonical block 0, the writer keeps a nonempty stored name with one exception. If the name is registered for a different hash, a supplied genesis with both an empty name argument and an unnamed replacement config clears it.
- With an empty or missing stored name, the writer accepts the name argument only if the registered genesis hash matches block 0. Otherwise the name stays empty, regardless of the supplied or fallback config's name. `erigon init` passes a chain argument only for an explicit `--chain`.
- With canonical block 0 and a stored config, `--keep.stored.chain.config` retains that config and rejects a supplied genesis with a different chain ID. Without that flag a compatible supplied fork schedule can update the stored config, including the Amsterdam time.
- The writer stores the accepted config under the block 0 hash. It also checks the saved genesis spec when the stored config is unchanged. In the same transaction it updates a stale spec with the accepted config only if the spec still produces the same hash. Otherwise it updates only the name in the spec. A state reset preserves the adopted name and block 0 hash.

**Public sources and network IDs**

- `Identity.PublicName()` returns the name for a known chain and an empty string for a custom chain. The node uses this value for the downloader, webseed defaults, manifest loading and peer discovery, the block reader, salts and execution-layer (EL) discovery defaults.
- An explicit `--networkid` sets the EL network ID. Otherwise a known chain uses its spec's network ID, or the spec's chain ID when the network ID is unset. A custom chain uses the selected config's chain ID if it is nonzero and fits in 64 bits. Otherwise the node keeps the value from `utils.SetEthConfig`. For a genesis file, `setOverrideGenesis` rejects a zero or oversized chain ID unless `--networkid` is explicit.
- `eth.New` selects the embedded Caplin network from `Identity.PublicName()` and respects `--externalcl`. An EL network ID from another chain does not disable Caplin on a supported network. A custom chain needs a supplied beacon config for embedded Caplin and receives no public bootnodes by default.

## Tasks

### Task 1: `snapshots reset` refuses a wrong or custom chain (estimate 50–110 lines)

- [x] Reset keeps its own read (`getChainNameFromChainData`, `cmd/utils/app/reset-datadir.go:179`), now under the datadir lock (today the read at `:95` comes before `TryFlock` at `:119`), and returns the hash with the name for the resolver.
- [x] Outcomes, before `LoadPreverified` (`:125`) and before any delete:
  - `known`: with `--chain`, it must name that spec; without, use the stored chain, as today (decided 2026-12-08);
  - `empty`: as today (decided 2026-12-08);
  - `custom`: an error, also with `--chain=mainnet`; a custom chain has no published snapshots;
  - `unreadable`: an error that says to remove `chaindata` and run again with `--chain` (decided 2026-12-08);
  - the chain must have a published snapshot source: membership in `snapcfg` known chains before the manifest load (`db/snapcfg/util.go:66`), because a local manifest can register any name (`:754`).
- [x] Tests through the production `snapshots reset` command with inherited `--chain`, a local manifest, no `--dry-run`, named sentinel files: sepolia chaindata with `--chain=mainnet`, bloatnet chaindata with `--chain=mainnet`, custom genesis with `--chain=mainnet`: error, no manifest load (`db/snapcfg/preverified.go:20` sets an env var), sentinels unchanged; sepolia chaindata, no `--chain`: resets by sepolia; no chaindata with and without `--chain`: as today; unreadable chaindata: the remove error; unreadable chaindata with the lock held: the lock error (this shows the order). Mutations: restore the warning at `:103`; move the read before the lock; compare the hash only.

### Task 2: node start follows the stored identity (estimate 70–315 lines)

- [x] The check is the first statement of the existing `Update` closure in `eth.New` (`node/eth/backend.go:309`), on its transaction. An error rolls the closure back, so nothing chain-specific is written. Schema migrations on open and `backup.ApplyMigrations` are not chain-specific and stay before it.
- [x] `known` must match the effective chain by name and hash; an explicit `--chain` that differs fails. `unreadable` fails with the remove-`chaindata` error. `empty` starts as today.
- [x] `custom` (on restart), or a custom genesis from `GenesisFromFile` (on the first start, evaluated after `setupGenesis`, `backend.go:380`): start on the stored config with nothing public. One site clears the chain name for the downloader config and its webseeds; the existing empty-name path then selects no manifest (`node/components/downloader/provider.go:88`) and no webseeds (`db/snapcfg/util.go:615`). The webseed lookup in `flags.go` (`:2336`) moves after this point, because the lookup itself can send a request (`db/snapcfg/util.go:623`). With an external downloader (`provider.go:112`), the node sends no public manifest; the external process is out of the node's control and the PR body says so. The embedded Caplin starts only with a supplied beacon config; a supplied custom config gets no inherited public bootnodes (`cl/clparams/config.go:1286`; explicit ones through `ApplyNetworkOverrides`, `:140`).
- [x] New symbols: `ethconfig.Config.ExplicitChain bool` (set by `utils.SetEthConfig` from `ctx.IsSet(ChainFlag.Name)`); harness fields `EngineApiTesterInitArgs.DownloaderCfg *downloadercfg.Cfg` (passed to `eth.New` in place of `nil`) and `EngineApiTesterInitArgs.NoGenesisCommit bool` (the harness does not commit `Genesis` before `eth.New`, so a test sees a true first start). The downloader config and its webseed lookup are built in `SetEthConfig` (`cmd/utils/flags.go:2331-2360`) before `eth.New`; the identity decision must reach that config.
- [x] Tests through `eth.New` (harness `execution/engineapi/engineapitester/engine_api_tester.go:361`, with `InternalCL=true`, `Snapshot.NoDownloader=false`, a stubbed manifest source and a recording endpoint; positive control: a known chain records a request):
  - sepolia chaindata with the default chain fails, and with `BlobsArchiveFromSlot` above the stored cutoff the stored cutoff is unchanged. Mutation: move the check after the closure returns (`:347`);
  - bloatnet chaindata with the default chain fails. Mutation: compare the hash only;
  - a custom genesis with chain ID 1 and stored name `mainnet`: restart with no `--chain`, the same with `--networkid=1`, and the first start with `--override.genesis` of it: no manifest, webseed or downloader request, no public Caplin network. A custom genesis with `--chain=mainnet` fails;
  - `--chain=sepolia --networkid=1` on a sepolia datadir: Caplin on sepolia;
  - `--chain=dev` restart on a dev datadir: starts; an empty datadir with the default chain: starts and writes the mainnet genesis.
  - The existing `node/eth/genesis_select_test.go` override cases stay green.

### Task 2a: one resolved identity, the same on every start

- [x] `eth.New` and `snapshots reset` use `genesiswrite.ReadGenesisIdentity` and `execution/chain/identity`. Node startup resolves the identity, checks the genesis and selects the EL network ID in its first `rawChainDB.Update`, before writing startup settings. A refusal rolls back the transaction and closes chaindata.
- [x] `genesiswrite.WriteGenesisBlock` writes the stored name by the Identity rules. The same flags give the same identity on restart, including when only the stored genesis spec remains.
- [x] `eth.New` passes the public name to the block reader and a local copy of the downloader config. It derives default webseeds only for a nonempty public name with no supplied webseed list. Reusing the caller's downloader config does not carry defaults from one chain to another.

The startup and reset tests in `node/eth/start_identity_test.go` and `cmd/utils/app/reset_datadir_test.go` cover these cases.

- A mainnet or bloatnet datadir keeps its stored name with either file on the shared hash, with and without `--keep.stored.chain.config`. A stored `private-shadow` on that hash stays private with the mainnet file.
- A fresh named sepolia or bloatnet file selects that network. An unnamed file stays private. For an unnamed initialized sepolia datadir, explicit `--chain=sepolia` fills the stored name and enables public sources on both starts.
- A sepolia spec without canonical block 0 rejects the implicit mainnet default on both attempts. A matching explicit chain restores sepolia.
- A different genesis hash or a chain ID mismatch with `--keep.stored.chain.config` leaves the blob cutoff unchanged. The same process can reopen chaindata after the refusal.
- On an empty datadir, `--networkid=87654321` alone selects mainnet and keeps EL network ID 87654321. `--networkid=11155111` alone selects sepolia. On sepolia, `--chain=sepolia --networkid=1` keeps Caplin on sepolia.

### Task 2b: every snapshot consumer reads the public name

- [x] The snapshot stage and `snapshotsync.SyncSnapshots` select the manifest from the block reader's `FreezingCfg().ChainName`. Block retirement uses the same name and passes its snapshot config to the merger.
- [x] The stage saves `preverified.toml` after the block download and accessor rebuild when the public name is nonempty and the manifest has at least one parsed entry. With no downloader or with `NoDownloader`, the stage skips the download and leaves the file untouched. `DisableDownloadE3` (`--snap.skip-state-snapshot-download`) skips only state files. The stage still saves the manifest and does not report state download progress. An existing file is never overwritten.

The stage tests in `execution/stagedsync/stage_snapshots_test.go` check the requested and saved manifest, the progress target and the blob window. A custom chain requests no public items. A skipped download or a TOML file with zero entries cannot pin an empty manifest on restart.

### Task 2c: EL discovery and network ID follow the identity

- [x] `utils.SetP2PConfig` and `utils.SetEthConfig` parse explicit discovery flags and leave chain defaults to startup. `utils.SetEthConfig` records whether `--networkid` is explicit. After identity resolution, a custom chain gets no discovery defaults. A known chain uses its own defaults unless an explicit `--networkid` without `--chain` maps to no spec.

Explicit bootnodes and static peers take precedence, including empty lists. An explicit nonempty DNS list takes precedence when discovery is enabled. With discovery enabled and an empty list, the sentry can use the selected spec's DNS network. The V4 and V5 bootnode lists keep their separate overrides.

The tests in `node/eth/start_identity_test.go` check the local sentry, `NetVersion` and the ETH/69 status message. A custom chain named `mainnet` gets no implicit public peers. Bloatnet with its genesis file uses network ID 12159, or 5 with `--networkid=5`. A custom restart with chain ID 0 or 2^64 and the default CLI settings keeps network ID 1. A retry with `--networkid=7` can reopen the same datadir.

### Task 3: Caplin refuses a beacon network mismatch (estimate 40–135 lines)

- [x] Expected root, never from disk: the genesis validators root read from the embedded genesis state bytes (fixed SSZ offset, `cl/phase1/core/state/raw/state.go:40`) for the networks that embed one; one pinned constant for hoodi, which has none (`cl/clparams/initial_state/initial_state.go:80`); the supplied genesis for a custom network. The hoodi constant is `0x212f13fc4df078b6cb7db228f1c8307566dcecf900867401a92023d7ba99cb5f`, read on 2026-12-09 from the synced node `snapshotter-bm-v310-hoodi-n1` with `curl -s localhost:5555/eth/v1/beacon/genesis`; the PR body gives host, command and value; before merge one hoodi node starts with the PR build. Mainnet and bloatnet roots differ (`4b363db9…` and `82448944…`, SSZ bytes 8 to 40 of the embedded files).
- [x] (a) One site: after `genesisDb.ReadGenesisState()` in `RunCaplinService` (`cmd/caplin/caplin1/run.go:289`), which both the embedded and the standalone Caplin call. A first hoodi start also compares the downloaded state before it writes it (`run.go:258`). Test: a full Caplin folder of A under B fails start. Mutation: remove (a).
- [x] (b) The local finalized state against the checked genesis, compared before any fork-specific recovery that can return early (`cl/phase1/core/checkpoint_sync/local_checkpoint_syncer.go:49`), in both modes, and for a state adopted from a remote endpoint. Tests: only the finalized file is A's: remote mode with a working mock endpoint makes zero requests and fails, local mode fails; a foreign legacy Gloas file fails in both modes and its same-network control recovers. Mutations: restore `util.go:113`; restore `local_checkpoint_syncer.go:62`.
- [x] A Caplin start error stops the node: when the embedded `RunCaplinService` returns an error that is not a cancel, `erigon` exits with it. Turn 1 checks what `ctxCancel()` at `node/eth/backend.go:953` does today; if it already stops the process, this bullet is a test only.
- [x] The error says to remove the `caplin` folder and resync. Changed expectations, named in the PR body: `checkpoint_sync_test.go:462` and `TestLocalCheckpointSyncRejectsForeignNetworkFile` (`:578`).

A foreign remote state fails only that endpoint, with an error that names the endpoint and no removal hint.

### Task 4: antiquary prunes start at the first visible segment (estimate 20–150 lines)

- [ ] `PruneBlocksLimit` gets a lower bound and seeks to it, in place of `cursor.First()` (`cl/persistence/beacon_indicies/indicies.go:511`). Both antiquary prunes (start-up `cl/antiquary/antiquary.go:205`, post-dump `:475`) pass the start of the first visible beacon segment; the visible set is contiguous by construction (`truncateAtGap`, `db/snapshotsync/snapshots.go:779-791`). Their upper bounds do not change, with one exception: the post-dump prune runs only when the view read after the dump reaches its upper bound; otherwise that call prunes nothing and writes no progress, and the next call dumps the uncovered range again from MDBX. On an archive node the bound is 0: no change.
- [ ] New symbol: `beacon_indicies.PruneBlocksLimit(tx kv.RwTx, from, to uint64, limit int) (deleted int, hasMore bool, err error)` deletes rows with `from <= slot < to` and seeks to `from`. `PruneBlocks(tx, to)` keeps its signature and passes `from = 0`. The existing callers and the calls in existing tests change to the new form; no assertion changes.
- [ ] Every row at a covered slot goes, as today on archive nodes. Inside the segment range a by-root read of a non-canonical block already returns nil (`db/snapshotsync/freezeblocks/beacon_block_reader.go:264-266`), so no read is lost.
- [ ] The cleanup prune does not change (`cl/phase1/stages/cleanup_and_pruning.go:20`, `:31`). This corrects the wording of `phase-s.md` table row 4, which named the cleanup prune too: with that wording a pruned node without segments would never prune.
- [ ] Tests, `L = 10,000`: `Loop()` start-up with indexed `[L, 2L)`: rows below `L` stay, rows from `L` to `2L-2` go, the row at `2L-1` stays (existing bound, `antiquary.go:302`); `antiquate()` with an eligible dump of `[2L, 3L)`: rows below `L` stay, rows from `L` to `3L-1` go. Mutation: pass 0 as the lower bound; the rows below `L` go red, at each entry apart.

### Task 5: readers go to MDBX on a segment miss (estimate 25–110 lines)

- [ ] The readers look the slot up in the view first (`view.BeaconBlocksSegment`, `db/snapshotsync/freezeblocks/caplin_snapshots.go:188`); on a miss they take the MDBX branch, at `beacon_block_reader.go:117`, `:185`, `:253`, `:319` (today a miss returns nil, `:201-203`). The implementer may route `ReadBlockBySlot` through `readStoredBlockBySlot` (`:180`) if it removes code.
- [ ] History write gate (`cl/phase1/stages/stage_history_download.go:246`): turn 1 tries a red test through the history callback; if no path in phase S writes a block below the lowest local range, the gate stays as it is and the PR body says why. Result (b4): a path exists (backward sync from a checkpoint whose latest block is below the first segment, or a backfill that passes below it), so the gate becomes: write the block row and its indices unless a visible segment holds the slot (`view.BeaconBlocksSegment`), the same lookup as the readers; the last covered slot is also skipped.
- [ ] Tests through each reader entry, with a usable execution reader for the full read (`:109`): indexed `[L, 2L)` plus an MDBX block below `L`; full, blinded, stored-body, by-root and header reads return it. Mutation: restore the nil on a miss, at each site apart.

### Task 6: the first local range and its boundary links (estimate 30–115 lines)

Applies only to a node without `ArchiveBlocks`. An archive node keeps its slot 0 start.

- [ ] The dump loop already proves the inside of a range: parent links between canonical blocks (`caplin_snapshots.go:226-228`), body present (`:237-239`), at most 1,000 empty slots in a row (`:246`). Two links close it, both before `Compress()` (`:257`): the first block's parent equals the nearest canonical root below the range start (genesis for `a = 0`); the first canonical block at or above the range end names the last written root as its parent.
- [ ] The first local range is the lowest aligned range whose dump passes; after it, only the next range is tried (`from = BlocksAvailable() + 1`, `antiquary.go:427`). A failed range returns its error with the slot and the removal hint; the existing retirement backoff (`cl/antiquary/retirement_backoff.go:22-46`) retries it.
- [ ] Settled (b5): the search for the first local range runs only when no beacon block segment is visible (blob segments do not count) and the node has no `ArchiveBlocks`; it tries the aligned ranges from the lowest canonical slot in MDBX upward, up to the existing upper bound, and a range that fails in the search is not an error. Once a range is written, later ranges, in the same call too, follow the next-range rule: a failure returns an error that names the slot and says `remove the caplin folder and resync`; a block-data failure is found before compression and leaves no file, and an index failure may leave the range's `.seg`, which a later dump of the same range or the start-up index build completes (b8: removing it could remove another writer's file). First link of `[a, b)`, `a > 0`: the parent of the first canonical block equals the canonical root at the highest lower slot that has one; none: the link fails. For `a = 0` the first canonical block is the genesis block at slot 0 with the zero parent. Last link: the first canonical block at or above `b` names the last written root as its parent; with no canonical block at or above `b` yet, the range waits (no file, no error).
- [ ] Tests through `antiquate()`, with valid linked bodies and highest finalized of at least 50,000: rows from slot 12,345: the first file is `[20000, 30000)`; a true missed slot inside a range: written; a missing body, a broken first link and a broken last link: no file, the error names the slot; restart: the next range is written. Mutations: restore the slot 0 floor (`antiquary.go:440`); drop each boundary link apart.

### Task 7: a pruned node freezes with `--caplin.snapgen` (estimate 45–170 lines)

- [ ] A node without `ArchiveBlocks` builds its antiquary with a nil downloader (`cmd/caplin/caplin1/run.go:607`). Every downloader use has a nil guard (`cl/antiquary/antiquary.go:142`, `:484`, `:505`, `:518`, `:542`, `:701`; `cl/antiquary/state_antiquary.go:668`, `:679`), and the standalone Caplin already runs this way (`cmd/caplin/main.go:115`). So: no seed at dump or merge, no delete call, no download wait before the folder opens.
- [ ] The antiquary opens and indexes existing block files on a node without `ArchiveBlocks` too (today `Loop()` returns at `:135`). A node that froze and turns snapgen off still reads its files. An archive node keeps today's order (`:146`).
- [ ] Generation runs when `--caplin.snapgen` is set, after `backfilled` (`:244`). A genesis start sets `backfilled` since #26991 (merged, in the base). Blob work keeps its archive gate (`:253`); state work cannot start without `ArchiveBlocks` (`cmd/utils/flags.go:1910`).
- [ ] **Private marker**: a file next to the beacon block segments, written and synced before the first private dump starts. Only this node's own first private dump writes it; a start never writes it (b8: a former archive datadir started once without the flag holds public segments, and the bytes on disk do not show which process wrote them). `eth.New` reads it before the stage loop and the Caplin goroutine are built, and refuses `ArchiveBlocks` (the error names the flag that set it; `--caplin.blobs-archive-from-slot` also sets it, `cmd/utils/flags.go:1099`); the standalone Caplin checks it at start. The way out: remove the `caplin` folder, the beacon block segments and the marker, then resync.
- [ ] Settled (b6): the first bullet is a change: today the embedded Caplin passes the node's downloader to the antiquary whatever `ArchiveBlocks` is (`node/eth/backend.go:999`); `antiquary.NewAntiquary` keeps no downloader when `blocks=false`, whatever it is given. The marker is `caplin-private.txt` in `dirs.Snap`, written with `dir.WriteFileWithFsync`. The refusal names the marker path, the flag that set `ArchiveBlocks` (`--caplin.blocks-archive`, `--caplin.states-archive`, `--caplin.blobs-archive`, `--caplin.blobs-archive-from-slot`) and the way out. `eth.New` checks the marker first, before it writes anything; the standalone Caplin checks it in `RunCaplinService` before any checkpoint request.
- [ ] With snapgen, private block segments grow with no bound until phase C.
- [ ] Tests through `Loop()` with `blocks=false, snapgen=true` and the real retirement ticker; `backfilled` from the normal checkpoint start path: the first eligible dump lands and the marker exists; blocks read by slot and by root; snapgen off on restart: an already-pruned body reads, no dump; through `eth.New`: a datadir with the marker and `--caplin.blocks-archive` fails. An archive node with snapgen off is unchanged. Mutations: restore the `!s.blocks` return; pass the real downloader; drop the marker check.

## Real-node test, before task 7 merges

- Start condition (decided 2026-12-08): one existing pruned hoodi datadir, copied twice on a dev host (named when task 7 is ready). Both copies run the task 7 build at the same time, one with snapgen off (the control for head lag and import time), one with it on; own ports and fresh EL and CL node keys.
- Preflight: the copy is consistent, the reference covers it, at least three complete aligned ranges are eligible.
- Reference: the expected `(slot, root)` set from a node not under test, refreshed at each checkpoint; the roots of every frozen range stay in the check after the window passes them.
- Scenarios: restart; 24 h stop; kill -9 before index completion and during a prune batch; snapgen off after on; restart with `--caplin.blocks-archive` (expected: refused); default and keep-local `snapshots reset` (expected: the node resyncs as a fresh pruned node).
- Pass: at least three named dumps with their prune batches; a new dump after an on-restart when a range is eligible; zero lost canonical roots from the window floor to the head, through both API forms and direct reads, decoded blocks hashed against the reference; no `.torrent` and no announce for a private segment; head lag of the snapgen copy inside the limit against the control. I write the limits in the experiment folder before the run; you approve them. Recorded for phase F: the hash of each local segment against a published file of the same range, if one exists.

## Not in this plan (phase F and later)

- Freezing by default (S2): per regime, after this test plus one archive node and one `--caplin.blobs-archive-from-slot` node. Q3: a default snapgen stops every bounded blob archive at start (`cmd/utils/flags.go:1940`), not a plain archive; the canonical-head cap delays freezing (`antiquary.go:443`).
- One blob boundary knob replaces `--caplin.blobs-archive`, `--caplin.blobs-archive-from-slot`, `--caplin.blobs-no-pruning` and `--caplin.blobs-immediate-backfill`; the prune mode sets it unless the user tunes it; blobs are fetched only when the mode keeps them (S5, S6).
- S4 is in phase F, inside the blob boundary knob (confirmed 2026-12-08). A blob bound does not imply `ArchiveBlocks`; blocks are kept for the actual rounded blob range; history comes from published snapshots to the effective bound, also on a datadir with a local completion marker (`db/snapshotsync/snapshotsync.go:756`, `db/downloader/downloadercfg/downloadercfg.go:327`). Removing the `ArchiveBlocks` implication changes the published files selected (`execution/stagedsync/stageloop/stageloop.go:387`).
- Bounded types are bounded together (Q7). Immediate-backfill custody and #23410 wait for decision E.
- A bound never splits a published file: it rounds out to whole files; the oldest file goes when newer files cover the bound (Q8).
- A private datadir to archive: refused in S (task 7); phase F gives it a migration.
- Phase C alone cuts data, after integrity passes on every published chain; it also retires the private block segments.
