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

v5 (2026-12-15) replaces v4's rule "effective chain: `cfg.Snapshot.ChainName`, the mainnet default included". That rule made a flag default a claim about the datadir, and four copies of the chain name were reconciled at five sites in `eth.New`, each at its own time. Review round 01 confirmed three defects of that class (R1–R3 in tasks 2a and 2b); a gpt-6.3-astra xhigh read found six more (S-A to S-F; S-F predates the branch and is out of this plan).

- One identity per start, `Identity{Hash, Name, Kind}`, resolved once before any consumer reads a chain name: in `eth.New`, and in `snapshots reset`. Kinds as before: `empty` (neither canonical block 0 nor a stored genesis spec), `known` (`ChainSpecByName(Name)` gives a spec whose non-zero `GenesisHash` equals `Hash`; mainnet and bloatnet share a hash, `execution/chain/spec/config.go:163`, `:217`, and differ by name), `custom` (any other non-zero hash or name), `unreadable` (an open or read error).
- Inputs. An implicit default never names an initialized datadir. If the stored name is empty, an explicit `--chain` names the chain only when the spec's genesis hash matches block 0.
  - Initialized datadir: the stored block 0 hash and the stored config name. Task 2's check stays: a known stored name that differs from the effective chain fails (the implicit mainnet default on a sepolia or bloatnet datadir included), unless the effective name is empty (`--networkid` alone with an ID no spec has) or a genesis file is supplied; then the stored name is used. An explicit `--chain` that differs always fails. A genesis file must have the stored hash (`GenesisMismatchError`, as today) and never changes the name.
  - If canonical block 0 is missing but the stored genesis spec remains, use its hash and config name. Apply the same name check before restoring block 0.
  - Empty datadir with a genesis file (`--override.genesis`): the file's block 0 hash and the file's `config.chainName`. `known` only when that name's spec hash equals the file hash; an absent name, an unknown name, or a known name on another hash is `custom`. `--chain` and `--override.genesis` stay mutually exclusive (`cmd/utils/flags.go:2576`).
  - Empty datadir without a genesis file: the genesis the node writes from the effective chain, and that spec's name. `--networkid` alone keeps today's mapping (`resolveChainName`, `cmd/utils/flags.go`): a spec's network ID selects that spec, any other ID writes the mainnet genesis.
- The genesis writer stores the identity name in the stored config on every write; a supplied config never replaces it (`execution/state/genesiswrite/genesis_write.go:259`). A second start with the same flags resolves the same identity as the first.
- Public name: the identity name for `known`, empty for `custom`. Every public-source consumer reads that one value: downloader config and webseeds, manifest load and saved manifest, P2P manifest discovery, block reader, salts, the snapshot stage (`execution/stagedsync/stage_snapshots.go`), `SyncSnapshots` (`db/snapshotsync/snapshotsync.go`), block retirement and merger, EL bootnodes, static peers and DNS defaults, the implicit EL network ID, and the embedded Caplin network. Values given by flags (`--bootnodes`, `--staticpeers`, `--discovery.dns`, `--networkid`, `--webseed`) are kept as given.
- Implicit EL network ID (no `--networkid`): the spec network ID of a `known` identity (bloatnet 12159 also with its genesis file); the chain ID of the stored or supplied config for a `custom` one.
- `--keep.stored.chain.config` does not allow a different chain. `--chain=dev` on a custom datadir starts as today. Forced `KeepStoredChainConfig` is not used: a supplied fork time on a custom chain is still stored (`node/eth/start_identity_test.go`, Amsterdam case).
- The embedded Caplin network comes from the identity name through `clparams.GetConfigsByNetworkName` (`cl/clparams/config.go:1841`), as the standalone Caplin does (`cmd/caplin/main.go:104`), not from `--networkid`. A private `--networkid` on a known datadir starts Caplin on that datadir's network; the PR body says so.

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

### Task 2a: one resolved identity, the same on every start (estimate 80–160 lines)

Closes R1 (a same-hash `--override.genesis` stores the file's name, and the next plain start is refused), R2 (an empty datadir with the official sepolia file starts private, a restart starts public), S-C (`--networkid=87654321` alone gives private on the first start and mainnet on the second), S-D (a private chain on the mainnet hash, started with the mainnet file, becomes public on the next start).

- [x] `execution/chain/identity` returns the identity value; `eth.New` (`node/eth/backend.go`, `checkStoredChainIdentity` at `:1216` and the decision at `:400`) and `snapshots reset` (`cmd/utils/app/reset-datadir.go`) each resolve it once, by the rules of the Identity section.
- [x] The genesis writer stores the identity name (`genesiswrite.WriteGenesisBlock`, called at `backend.go:1272`).
- [x] Deleted: the name adoption at `backend.go:1242–1248`, the second private decision at `:400–402`, the downloader name repair at `:362–363`. The private-chain clears at `:404–412` give way to consumers that read the public name (tasks 2b and 2c may keep a clear until they land).
- Entry points: `eth.New` through `engineapitester.InitialiseEngineApiTester` (`EngineApiTesterInitArgs.NoGenesisCommit`, `DownloaderCfg`) and the helpers of `node/eth/start_identity_test.go`; `snapshots reset` through `cmd/utils/app/reset_datadir_test.go`. The datadir is kept between two starts in one test.
- Rows (first start, then a second start with the same flags, then reset without `--chain`; each must give the expected identity in the stored config and in the public name):
  - mainnet datadir + bloatnet file: mainnet; bloatnet datadir + mainnet file: bloatnet; bloatnet datadir + bloatnet file: bloatnet; each with `--keep.stored.chain.config` on and off;
  - empty datadir + sepolia file with `chainName: sepolia`: sepolia on both starts; the same file without a name: custom on both starts;
  - empty datadir + bloatnet file with `chainName: bloatnet`: bloatnet; with no name: custom;
  - empty datadir, `--networkid=87654321` alone: mainnet on both starts, EL network ID 87654321; `--networkid=11155111` alone: sepolia;
  - datadir on the mainnet hash with stored name `private-shadow` + mainnet file: custom on both starts;
  - controls: a file with another hash on an initialized datadir fails with `GenesisMismatchError`; an explicit `--chain` that differs from the stored name fails; a sepolia datadir with `--chain=sepolia --networkid=1` starts as sepolia.

### Task 2b: every snapshot consumer reads the public name (estimate 30–90 lines)

Closes R3 (the snapshot stage, `SyncSnapshots` and `SaveSnapshotHashes` select by `chainConfig.ChainName` while the downloader and block reader use another copy) and S-E (a skipped download still writes an empty `preverified.toml`, and the next start uses it and fetches nothing).

- [x] The snapshot stage (`stage_snapshots.go:191`, `:292`, `:437`), `SyncSnapshots` (`snapshotsync.go:754`), block retirement and merger (`db/snapshotsync/freezeblocks/block_snapshots.go`, `db/snapshotsync/merger.go`) read the public name (the block reader already carries it: `FreezingCfg().ChainName`).
- [x] A skipped or incomplete download, an empty public name or a manifest with no entries leaves `preverified.toml` untouched.
- Entry points: `eth.New` and its first stage-loop cycle with a recording downloader (`EngineApiTesterInitArgs.DownloaderCfg`), or `stagedsync.SpawnStageSnapshots` with the config built by `stagedsync.StageSnapshotsCfg`.
- Rows: a `known` identity whose stored config carries another name selects the identity's manifest in the stage, in the download request and in the saved file; a `custom` identity saves no manifest and requests no public item; a skipped download leaves no `preverified.toml`.

### Task 2c: EL discovery and network ID follow the identity (estimate 30–90 lines)

Closes S-A (a custom chain keeps the mainnet EL bootnodes and DNS set by `SetP2PConfig` before the datadir is read, `cmd/utils/flags.go:1393–1412`) and S-B (a bloatnet datadir started with its own file advertises EL network ID 1 while Caplin uses 12159).

- [x] `utils.SetEthConfig`/`SetP2PConfig` record which of bootnodes, static peers, DNS discovery and network ID came from flags. After the identity is resolved, a `custom` identity clears the implicit bootnodes, static peers and DNS URLs. A `known` identity uses its spec's defaults unless an explicit `--networkid` without `--chain` maps to no spec. The implicit network ID follows the Identity section.
- Entry points: `eth.New` (the sentry's P2P config and `NetVersion`), with the CLI flags built by the real `utils.SetEthConfig` and `utils.SetP2PConfig`.
- Rows: a custom chain named `mainnet` without discovery flags: no bootnodes, static peers or DNS URLs; the same with `--bootnodes=<x>`: exactly `<x>`; a bloatnet datadir with its file: EL network ID 12159; with `--networkid=5`: 5; a custom chain restart: the stored chain ID; mainnet: unchanged (1, mainnet bootnodes).

Out of this plan: S-F, Caplin sets `NetworkId = CustomNetwork` after a checkpoint sync (`cmd/caplin/caplin1/run.go`), which predates the branch.

### Task 3: Caplin refuses a beacon network mismatch (estimate 40–135 lines)

- [x] Expected root, never from disk: the genesis validators root read from the embedded genesis state bytes (fixed SSZ offset, `cl/phase1/core/state/raw/state.go:40`) for the networks that embed one; one pinned constant for hoodi, which has none (`cl/clparams/initial_state/initial_state.go:80`); the supplied genesis for a custom network. The hoodi constant is `0x212f13fc4df078b6cb7db228f1c8307566dcecf900867401a92023d7ba99cb5f`, read on 2026-12-09 from the synced node `snapshotter-bm-v310-hoodi-n1` with `curl -s localhost:5555/eth/v1/beacon/genesis`; the PR body gives host, command and value; before merge one hoodi node starts with the PR build. Mainnet and bloatnet roots differ (`4b363db9…` and `82448944…`, SSZ bytes 8 to 40 of the embedded files).
- [x] (a) One site: after `genesisDb.ReadGenesisState()` in `RunCaplinService` (`cmd/caplin/caplin1/run.go:289`), which both the embedded and the standalone Caplin call. A first hoodi start also compares the downloaded state before it writes it (`run.go:258`). Test: a full Caplin folder of A under B fails start. Mutation: remove (a).
- [x] (b) The local finalized state against the checked genesis, compared before any fork-specific recovery that can return early (`cl/phase1/core/checkpoint_sync/local_checkpoint_syncer.go:49`), in both modes, and for a state adopted from a remote endpoint. Tests: only the finalized file is A's: remote mode with a working mock endpoint makes zero requests and fails, local mode fails; a foreign legacy Gloas file fails in both modes and its same-network control recovers. Mutations: restore `util.go:113`; restore `local_checkpoint_syncer.go:62`.
- [x] A Caplin start error stops the node: when the embedded `RunCaplinService` returns an error that is not a cancel, `erigon` exits with it. Turn 1 checks what `ctxCancel()` at `node/eth/backend.go:953` does today; if it already stops the process, this bullet is a test only.
- [x] The error says to remove the `caplin` folder and resync. Changed expectations, named in the PR body: `checkpoint_sync_test.go:462` and `TestLocalCheckpointSyncRejectsForeignNetworkFile` (`:578`).

### Task 4: antiquary prunes start at the first visible segment (estimate 20–150 lines)

- [x] `PruneBlocksLimit` gets a lower bound and seeks to it, in place of `cursor.First()` (`cl/persistence/beacon_indicies/indicies.go:511`). Both antiquary prunes (start-up `cl/antiquary/antiquary.go:205`, post-dump `:475`) pass the start of the first visible beacon segment; the visible set is contiguous by construction (`truncateAtGap`, `db/snapshotsync/snapshots.go:779-791`). Their upper bounds do not change, with one exception: the post-dump prune runs only when the view read after the dump reaches its upper bound; otherwise that call prunes nothing and writes no progress, and the next call dumps the uncovered range again from MDBX. On an archive node the bound is 0: no change.
- [x] New symbol: `beacon_indicies.PruneBlocksLimit(tx kv.RwTx, from, to uint64, limit int) (deleted int, hasMore bool, err error)` deletes rows with `from <= slot < to` and seeks to `from`. `PruneBlocks(tx, to)` keeps its signature and passes `from = 0`. The existing callers and the calls in existing tests change to the new form; no assertion changes.
- [x] Every row at a covered slot goes, as today on archive nodes. Inside the segment range a by-root read of a non-canonical block already returns nil (`db/snapshotsync/freezeblocks/beacon_block_reader.go:264-266`), so no read is lost.
- [x] The cleanup prune does not change (`cl/phase1/stages/cleanup_and_pruning.go:20`, `:31`). This corrects the wording of `phase-s.md` table row 4, which named the cleanup prune too: with that wording a pruned node without segments would never prune.
- [x] Tests, `L = 10,000`: `Loop()` start-up with indexed `[L, 2L)`: rows below `L` stay, rows from `L` to `2L-2` go, the row at `2L-1` stays (existing bound, `antiquary.go:302`); `antiquate()` with an eligible dump of `[2L, 3L)`: rows below `L` stay, rows from `L` to `3L-1` go. Mutation: pass 0 as the lower bound; the rows below `L` go red, at each entry apart.

### Task 5: readers go to MDBX on a segment miss (estimate 25–110 lines)

- [x] The readers look the slot up in the view first (`view.BeaconBlocksSegment`, `db/snapshotsync/freezeblocks/caplin_snapshots.go:188`); on a miss they take the MDBX branch, at `beacon_block_reader.go:117`, `:185`, `:253`, `:319` (today a miss returns nil, `:201-203`). The implementer may route `ReadBlockBySlot` through `readStoredBlockBySlot` (`:180`) if it removes code.
- [x] History write gate (`cl/phase1/stages/stage_history_download.go:246`): turn 1 tries a red test through the history callback; if no path in phase S writes a block below the lowest local range, the gate stays as it is and the PR body says why. Result (b4): a path exists (backward sync from a checkpoint whose latest block is below the first segment, or a backfill that passes below it), so the gate becomes: write the block row and its indices unless a visible segment holds the slot (`view.BeaconBlocksSegment`), the same lookup as the readers; the last covered slot is also skipped.
- [x] Tests through each reader entry, with a usable execution reader for the full read (`:109`): indexed `[L, 2L)` plus an MDBX block below `L`; full, blinded, stored-body, by-root and header reads return it. Mutation: restore the nil on a miss, at each site apart.

### Task 6: the first local range and its boundary links (estimate 30–115 lines)

Applies only to a node without `ArchiveBlocks`. An archive node keeps its slot 0 start.

- [x] The dump loop already proves the inside of a range: parent links between canonical blocks (`caplin_snapshots.go:226-228`), body present (`:237-239`), at most 1,000 empty slots in a row (`:246`). Two links close it, both before `Compress()` (`:257`): the first block's parent equals the nearest canonical root below the range start (genesis for `a = 0`); the first canonical block at or above the range end names the last written root as its parent.
- [x] The first local range is the lowest aligned range whose dump passes; after it, only the next range is tried (`from = BlocksAvailable() + 1`, `antiquary.go:427`). A failed range returns its error with the slot and the removal hint; the existing retirement backoff (`cl/antiquary/retirement_backoff.go:22-46`) retries it.
- [x] Settled (b5): the search for the first local range runs only when no beacon block segment is visible (blob segments do not count) and the node has no `ArchiveBlocks`; it tries the aligned ranges from the lowest canonical slot in MDBX upward, up to the existing upper bound, and a range that fails in the search is not an error. Once a range is written, later ranges, in the same call too, follow the next-range rule: a failure returns an error that names the slot and says `remove the caplin folder and resync`; a block-data failure is found before compression and leaves no file, and an index failure may leave the range's `.seg`, which a later dump of the same range or the start-up index build completes (b8: removing it could remove another writer's file). First link of `[a, b)`, `a > 0`: the parent of the first canonical block equals the canonical root at the highest lower slot that has one; none: the link fails. For `a = 0` the first canonical block is the genesis block at slot 0 with the zero parent. Last link: the first canonical block at or above `b` names the last written root as its parent; with no canonical block at or above `b` yet, the range waits (no file, no error).
- [x] Tests through `antiquate()`, with valid linked bodies and highest finalized of at least 50,000: rows from slot 12,345: the first file is `[20000, 30000)`; a true missed slot inside a range: written; a missing body, a broken first link and a broken last link: no file, the error names the slot; restart: the next range is written. Mutations: restore the slot 0 floor (`antiquary.go:440`); drop each boundary link apart.

### Task 7: a pruned node freezes with `--caplin.snapgen` (estimate 45–170 lines)

- [x] A node without `ArchiveBlocks` builds its antiquary with a nil downloader (`cmd/caplin/caplin1/run.go:607`). Every downloader use has a nil guard (`cl/antiquary/antiquary.go:142`, `:484`, `:505`, `:518`, `:542`, `:701`; `cl/antiquary/state_antiquary.go:668`, `:679`), and the standalone Caplin already runs this way (`cmd/caplin/main.go:115`). So: no seed at dump or merge, no delete call, no download wait before the folder opens.
- [x] The antiquary opens and indexes existing block files on a node without `ArchiveBlocks` too (today `Loop()` returns at `:135`). A node that froze and turns snapgen off still reads its files. An archive node keeps today's order (`:146`).
- [x] Generation runs when `--caplin.snapgen` is set, after `backfilled` (`:244`). A genesis start sets `backfilled` since #26991 (merged, in the base). Blob work keeps its archive gate (`:253`); state work cannot start without `ArchiveBlocks` (`cmd/utils/flags.go:1910`).
- [x] **Private marker**: a file next to the beacon block segments, written and synced before the first private dump starts. Only this node's own first private dump writes it; a start never writes it (b8: a former archive datadir started once without the flag holds public segments, and the bytes on disk do not show which process wrote them). `eth.New` reads it before the stage loop and the Caplin goroutine are built, and refuses `ArchiveBlocks` (the error names the flag that set it; `--caplin.blobs-archive-from-slot` also sets it, `cmd/utils/flags.go:1099`); the standalone Caplin checks it at start. The way out: remove the `caplin` folder, the beacon block segments and the marker, then resync.
- [x] Settled (b6): the first bullet is a change: today the embedded Caplin passes the node's downloader to the antiquary whatever `ArchiveBlocks` is (`node/eth/backend.go:999`); `antiquary.NewAntiquary` keeps no downloader when `blocks=false`, whatever it is given. The marker is `caplin-private.txt` in `dirs.Snap`, written with `dir.WriteFileWithFsync`. The refusal names the marker path, the flag that set `ArchiveBlocks` (`--caplin.blocks-archive`, `--caplin.states-archive`, `--caplin.blobs-archive`, `--caplin.blobs-archive-from-slot`) and the way out. `eth.New` checks the marker first, before it writes anything; the standalone Caplin checks it in `RunCaplinService` before any checkpoint request.
- [x] With snapgen, private block segments grow with no bound until phase C.
- [x] Tests through `Loop()` with `blocks=false, snapgen=true` and the real retirement ticker; `backfilled` from the normal checkpoint start path: the first eligible dump lands and the marker exists; blocks read by slot and by root; snapgen off on restart: an already-pruned body reads, no dump; through `eth.New`: a datadir with the marker and `--caplin.blocks-archive` fails. An archive node with snapgen off is unchanged. Mutations: restore the `!s.blocks` return; pass the real downloader; drop the marker check.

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
