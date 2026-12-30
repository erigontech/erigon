# Erigon v3.9.1 — Xenial Xyloid — TBD

**Upgrade mainnet nodes running Caplin before 7 January 2027 at 06:27:35 UTC.**
At epoch `501248`, [EIP-8560](https://eips.ethereum.org/EIPS/eip-8560) requires Caplin to reject
blocks containing attester slashings. Erigon 3.9.0 waits until Gloas on 26 January. Versions
3.8.3 and 3.7.1 do not enforce this rule. These versions can accept or propose blocks that
upgraded nodes reject.

**Upgrade Caplin on Hoodi and Sepolia as soon as possible.** Erigon 3.9.0 already rejects
these blocks by default, so it can fall off the chain while they are still valid. The rule takes
effect on 7 January 2027 at 06:30:48 UTC on Hoodi (epoch `148672`) and 06:32:00 UTC on Sepolia
(epoch `373880`).

If you use `--caplin.custom-config` on any of these networks, set
`ATTESTER_SLASHINGS_DISABLED_EPOCH` to the epoch listed above for your network.
Without it, Caplin waits until Gloas, which is too late on mainnet.

If you set `--caplin.accept-attester-slashings`, remove it when you switch to 3.9.1.
Leaving it set allows blocks with attester slashings after activation.
If you use an external consensus client, check that it follows the same schedule
for your network (#28424) — by @domiwei

We recommend this release for all users. You can upgrade from 3.9.0 without a chain re-sync.

### Breaking changes and upgrade notes

- **Health checks.** Check monitors and load balancers that require HTTP 200 from the Beacon
  API. Both `GET /eth/v1/node/health` and `GET /` now return HTTP 206 by default when the head
  is optimistic, failed dials to an external execution client span at least one slot,
  or most sampled outbound peers are more than one epoch ahead. A single dial that takes
  a full slot to fail is enough. Use `syncing_status` to override the response
  code. Check `is_optimistic`, `el_offline` and `is_syncing` on `GET /eth/v1/node/syncing`.
  Other causes of head lag can also set `is_syncing` (#28710, #28186) — by @domiwei
- **Beacon API clients.** Caplin returns HTTP 403 for unlisted hostnames. Localhost, IP
  addresses and the listen name work by default. If a validator uses `consensus:5052`, add
  `--beacon.api.vhosts=consensus` when upgrading. Remove the flag before rolling back to 3.9.0.
  CORS is now off by default. Set `--beacon.api.cors.allow-origins` for browser clients.
  Cross-origin POSTs need an exact origin and an allowed method. For non-empty POSTs, use
  `application/json` or `application/octet-stream` where SSZ is supported. Other media types
  return HTTP 415 (#28948) — by @lystopad
- **Validator requests.** When most sampled outbound peers are more than one epoch ahead,
  Caplin returns HTTP 503 for validator duties, attestation data, payload attestation data
  and block production. A network-wide pause alone does not trigger this check
  (#28186) — by @domiwei
- **Optimistic blocks.** Without an execution client, Caplin now reports unverified post-Merge
  heads as optimistic even before Gloas, except for the trusted checkpoint. After that
  checkpoint the head normally stays optimistic, so health checks keep returning HTTP 206
  by default. Attestation data, v2 aggregate attestations and sync committee contributions
  for an optimistic block return HTTP 503. The `finalized_checkpoint` event now reports the
  actual `execution_optimistic` value instead of always reporting `false`
  (#28808, #28882) — by @f0ster, @awskii
- **Historical data.** If active validator indices are missing for an old epoch, attester
  duties now return HTTP 500 and `GET /eth/v1/beacon/states/{state_id}/committees` returns
  HTTP 404. Both previously returned empty results with HTTP 200 (#28505) — by @domiwei
- **Blob requests.** On nodes that keep all columns, `GET /eth/v1/beacon/blobs/{block_id}`
  can now return HTTP 404 instead of an empty list for a Fulu block with blob commitments
  inside the retention window when its columns are missing (#28166) — by @domiwei
- **Custom networks.** Check your Caplin configuration before upgrading. Erigon 3.9.0 ignored
  `SLOT_DURATION_MS`. Setting it to `6000` alone now selects six-second slots. Caplin refuses
  to start if the duration is not a whole number of seconds, conflicts with `SECONDS_PER_SLOT`,
  falls outside 1–3,600 seconds or if `SLOTS_PER_EPOCH` is zero (#28674) — by @awskii
- **Peer discovery.** On first start, Erigon clears the old discovery database when upgrading
  it from version 10 to 11. Erigon rejects non-canonical RLP in node records, keeps newer peer
  records and protects a replacement connection when an old connection closes or a write fails
  (#28781) — by @AskAlexSharov, @yashhhhapexxxx, @tcoratger, @awskii
- **Returning to 3.8.** Restore the backup you made before upgrading to 3.9. Removing
  `chaindata/` leaves snapshots that 3.8 cannot read. See the
  [upgrade guide](https://docs.erigon.tech/get-started/installation/upgrading)
  (#28299, #28698) — by @VBulikov

### Execution and Engine API

- **Historical blocks.** Erigon fixes a retry loop and an incorrect state root that could
  prevent it from importing valid pre-Cancun blocks involving `SELFDESTRUCT`. This matters
  when replaying old blocks and on custom chains without Cancun
  (#28642) — by @awskii, @tcoratger, @AskAlexSharov
- **Parallel execution.** If a batch stops before it finishes, the consensus client can retry.
  Previously, the Engine API could report a valid block as invalid (#28185) — by @yperbasis,
  @domiwei. Parallel execution also checks that account fields still come from the expected
  version (#28727) — by @lystopad
- **System calls.** Each system call starts with empty transient storage. After read-only system calls,
  Erigon restores the caller's transient storage (#28771) — by @chiranjeev13, @awskii
- **AuRa.** Erigon returns errors from failed system contract calls instead of panicking
  (#28803) — by @Sahil-4555, @awskii
- **Fork choice.** Erigon checks the safe and finalized hashes before committing catch-up
  batches. A payload whose fork point is below the unwind limit now gets `ACCEPTED`
  (#28773) — by @yashhhhapexxxx, @Ekin-Kahraman, @awskii
- **Payload validation.** `newPayload` checks `blobGasUsed` before storing a payload. Erigon
  checks cached header rejections on retries and no longer reports an unverified ancestor
  as `latestValidHash` in an invalid response (#28807) — by @yperbasis, @awskii
- **Engine API responses.** A missing required field in the fork choice state or execution
  payload now returns `-32602`. In 3.9.0, omitted `safeBlockHash` and `finalizedBlockHash`
  fields defaulted to the zero hash. Range requests keep trailing `null` entries for missing
  bodies up to the last known canonical header. While syncing or with the transaction pool
  disabled, `engine_getBlobsV2` through `V4` return `null`. A disabled pool used to return
  an error (#28777) — by @yashhhhapexxxx, @tcoratger, @awskii
- **Commitment.** Trie workers can finish when the database reaches its read transaction
  limit (#28179) — by @awskii. Erigon checks field lengths during warmup and rejects malformed
  proof keys without panicking (#28778) — by @tcoratger, @awskii. Each execution stage now
  reuses its own commitment v3 prefetch queue (#28889) — by @awskii

### Networking

- **Peer tracking.** Erigon keeps peer connect and disconnect events in order and rebuilds
  its peer list if it loses the event stream from a sentry (#28850) — by @lystopad, @awskii,
  @AskAlexSharov
- **Inbound connections.** Caplin rejects banned peers during the handshake (#28941) — by @awskii
- **Network libraries.** Erigon now uses quic-go v0.67.0 and go-libp2p v0.54.0
  (#28938) — by @lystopad

### Caplin

- **Finality.** Fork choice keeps the finalized block and its children, returns the anchor
  block's finality checkpoints and clears a previous failure after a successful import. It
  preserves payload verdicts when rejecting blocks below the anchor or pruning boundary
  (#28648, #28498, #28528, #28590, #28802) — by @awskii. A local failure to save finalized
  state no longer rolls back fork choice or bans the peer (#28655) — by @RyoKusnadi, @domiwei
- **Attester slashings.** Fork choice processes attester slashings during block import,
  including forward sync. Resubmitting a known slashing after all eligible validators have
  been slashed at the head now returns HTTP 400 instead of 200. If the state needed to
  validate a slashing is unavailable, the Beacon API returns HTTP 503
  (#28812) — by @yashhhhapexxxx, @awskii
- **Beacon API.** On JSON-only endpoints, `Accept: application/octet-stream` now returns
  HTTP 406 instead of 400. Update clients that retry with JSON only after a 400.
  On non-streaming endpoints, `Accept: text/event-stream` now returns HTTP 406 instead
  of an empty 200. Responses include `Vary: Accept` where formats are negotiated.
  The v2 pool endpoints for attestations and attester slashings report the fork version.
  `node/peers` includes `meta.count`. HTTP 200 responses to block publications and
  `POST /eth/v1/validator/register_validator` now have an empty body. A block that Caplin
  broadcasts but does not import still gets HTTP 202. Caplin rejects JSON blocks from the
  wrong fork without panicking (#28782) — by @yash251, @awskii
- **Data availability.** Caplin reports blob availability independently of the payload
  envelope (#28625) — by @awskii. At startup it advertises the later of the earliest stored
  column slot and the retention floor. If storage is empty or the lookup fails, it advertises
  no past columns. If Caplin stores only some of the Fulu columns built from execution
  client blobs, supernodes and nodes in blob archive mode can recover the blobs once at
  least half the columns are stored (#28166, #28586) — by @domiwei
- **Gloas envelopes.** When enough time remains in the slot, synced nodes outside blob
  archive mode can request missing columns before the envelope arrives. Caplin downloads
  and imports missing envelopes in the background so the chain-tip stage can continue
  (#28689, #28651) — by @awskii, @domiwei. A forged copy no longer displaces a valid signed
  envelope (#28538) — by @awskii. Backfill preserves the signature when the signer is
  unknown so Caplin can serve the envelope to peers later (#28937) — by @awskii
- **Gloas column sidecars.** Caplin validates sidecars before reading archive storage. If a
  write fails, it keeps validated sidecars that had to wait for their block. It retries
  deferred broadcasts when the queue fills (#28326, #28216, #28313) — by @awskii, @domiwei
- **Fork transitions.** Caplin keeps the previous gossip topics for two epochs after a fork
  and publishes blocks and sidecars using the fork digest for the block's slot
  (#28652, #28653) — by @domiwei
- **Peer traffic.** Caplin limits and prioritizes gossip blocks waiting for a parent, applies
  envelope limits before marking messages as seen and avoids penalizing peers for rejected
  batch charges (#28187, #28336, #28752, #28654) — by @yashhhhapexxxx, @domiwei
- **Sync committees.** Caplin accepts valid sync contributions even when it has no local
  proposer (#28656) — by @domiwei

### Snapshots and database

- **Blob archives.** `--caplin.blobs-archive-from-slot` now works with `--caplin.snapgen`.
  The Beacon API and P2P handlers check snapshots first when they may cover the block,
  then try the blob store if the snapshots have no blobs for it. If you remove the start
  slot but keep `--caplin.blobs-archive`, Caplin tries to backfill older blobs from
  `--caplin.blobs-backfill-endpoint` servers and peers (#28914) — by @awskii
- **Archive backfill.** Caplin retries missing block bodies and skips snapshot merges across
  gaps to preserve uncovered blocks. Backfill can stop at the snapshot boundary, so blocks
  that 3.9.0 deleted below it may remain missing (#28776) — by @yash251, @sudeepdino008, @awskii
- **Caplin state snapshots.** Caplin aligns beacon state dumps with segment boundaries and
  rebuilds missing indexes without overwriting complete segments (#28801) — by @awskii
- **Snapshot generation.** Erigon batches less data in memory before compressing blob
  snapshots. During block insertion it distinguishes a missing parent total difficulty
  from a database read error (#28941) — by @awskii
- **Database reads and writes.** Erigon preserves indexes shared by snapshot files, reports
  failed page writes and keeps cursor positions across transaction renewals
  (#28772) — by @Ekin-Kahraman, @awskii. It closes files if a compressor or cursor fails to
  open during collation (#28774) — by @awskii

### Transaction pool

- A stalled sentry no longer holds up transaction broadcasts to other sentries. The pool rejects
  negative limits and stops waiting for chain configuration on shutdown
  (#28779) — by @Ekin-Kahraman, @zpoken-dev, @awskii
- The pool checks blob sidecars on duplicate transactions. If a requested blob transaction
  becomes known while the request is in flight, the pool still checks the sidecar in the
  reply from the requested peer (#28810) — by @yperbasis, @yashhhhapexxxx, @awskii

### RPC and tracing

- **GraphQL.** Block, block range and account queries reject block numbers above `MaxInt64`
  (#28543, #28615) — by @lystopad
- **Block hashes.** Debug traces use the parent hash directly and cache canonical hashes for
  older blocks instead of walking back through intermediate headers. Calls and `trace_*`
  read hashes from the state view. Nested calls propagate state read errors
  (#28476, #28809) — by @awskii
- **Historical state.** `debug_accountRange` returns code as of the requested block. Calls use
  the state at the end of that block, excluding system calls from the next block
  (#28775) — by @AskAlexSharov, @lupin012, @awskii
- **JSON-RPC.** For a non-canonical block hash, `eth_getBlockReceipts` returns `null` by default
  and an error with `requireCanonical: true`. Erigon validates block overrides and fee inputs,
  reports storage errors on block lookups by hash and rejects `debug_accountRange` `start`
  arrays with values other than integers from 0 to 255. The default struct logger ignored
  `timeout` in 3.9.0. It now applies the timeout to each transaction, up to the server limit.
  A trace that runs longer fails with `execution timeout`. An invalid duration returns
  `-32602` (#28780) — by @tcoratger, @takinanton, @yash251, @Olexandr88, @lupin012, @awskii
- **Trace gas limits.** Calls in a `trace_callMany` request now share the `--rpc.gascap`
  budget. In 3.9.0 the cap applied to each call, so requests that used to succeed can now
  fail even with the default cap of 50,000,000 gas.
  A call can spend more than the remaining budget. If the budget runs out before the next
  call starts, the request fails with `-38026`. Setting `--rpc.gascap=0` disables the budget
  (#28811) — by @Olexandr88, @lupin012, @awskii
- **Tracing.** Replays for `stateDiff` preserve storage wipes between transactions
  (#28467) — by @pjdurden
- **RPC performance.** `eth_getLogs` checks once per block whether receipts can be cached.
  `eth_createAccessList` reuses its read-set maps across runs (#28305, #28306) — by @lupin012

### Documentation, tests and tooling

- Erigon now reports version 3.9.1 (#28753) — by @domiwei. The documentation site is ready
  for deployment from `release/3.9` (#28297) — by @VBulikov
- RPC integration tests stop if the runner fails to build (#28847) — by @lystopad.
  The Latest suite skips cases whose reference results changed after Geth v1.17.11
  (#28600) — by @lupin012
- Caplin tests use a virtual clock for Gloas envelope retries, prevent idle peers from
  reconnecting and use a smaller database map for `capcli`. P2P tests check both TCP
  and UDP when selecting a port (#28888, #28556, #28666, #28614) — by @awskii
- The backfill test for prefetching blocks from the wrong fork is now deterministic
  (#28314) — by @domiwei, @awskii
- The RPC reference clarifies edge cases for `eth`, `debug` and `trace` methods
  (#28412, #28572) — by @lupin012
- The documentation site and trace tests include npm dependency security updates
  (#28290, #28169) — by @lystopad

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.9.0...v3.9.1

---

# Erigon v3.9.0 — Xenial Xyloid — 2026-12-23

Erigon 3.9.0 gets your node ready for **Glamsterdam on Ethereum mainnet**. It gives block execution
a head start by warming the state cache between blocks. Smaller indexes help wallets and explorers
find recent token transfers and other contract events faster.

### Glamsterdam on mainnet

**Upgrade mainnet nodes before 26 January 2027 at 14:40:23 UTC.** If you use an external consensus
client, upgrade it to a release that supports the same activation.

At epoch `505600` (slot `16179200`, timestamp `1800974423`), Amsterdam enables block-level access
lists and Gloas introduces enshrined proposer-builder separation. Caplin follows `consensus-specs`
v1.7.0 and sets a default gas-limit target of **200 million** for block proposals from that epoch
(#28047, #28062) — by @domiwei
[Mainnet fork schedule](https://github.com/eth-clients/mainnet/pull/20)

### Caplin and validator clients

- **Block proposals.** Check that your validator client uses `POST /eth/v4/validator/blocks/{slot}`
  before the first Gloas slot. Clients that only use `GET` will miss proposals. This already applies
  on Hoodi and Sepolia (#26490) — by @domiwei
- **Builder bids.** Before Gloas, Caplin can use a valid relay bid if local payload collection
  fails. A winning bid no longer waits for the full local collection window
  (#27317, #27458) — by @lystopad, @awskii
- **Fork choice.** Caplin records sync progress only after accepting a block. It waits for the
  execution engine to validate a Gloas checkpoint payload before storing its envelope and marks all
  retained blocks with an invalid inline payload as invalid
  (#27149, #27982, #28051) — by @yperbasis, @domiwei
- **Bid validation.** Caplin checks the parent payload of a Gloas bid against payloads validated
  through gossip. It records pre-Gloas payloads for bids only after block import
  (#27986, #28094) — by @domiwei
- **Attester slashings.** From Gloas, Caplin treats a block with an attester slashing as invalid,
  ignores slashings received outside blocks and leaves them out of its own blocks (EIP-8560). Use
  `--caplin.accept-attester-slashings` to accept them again; its own blocks still leave them out
  (#28171) — by @domiwei
- **Startup.** Caplin can continue starting up if it cannot save the finalized state
  (#27494) — by @awskii
- **Peer connections.** Caplin keeps gossip with a peer that restarts with the same identity or
  reopens its stream, carries late subscriptions over to the next fork and limits each gossip
  greeting to 128 subscriptions (#28005, #28264, #28165, #27744) — by @domiwei
- **Blob archives.** Set `--caplin.blobs-archive-from-slot` to start an archive at a chosen slot. It
  implies `--caplin.blobs-archive` and conflicts with `--caplin.snapgen`. Repeat
  `--caplin.blobs-backfill-endpoint` to try verified downloads from Beacon API servers before peers.
  Use `--caplin.blobs-backfill-endpoint-workers` to limit CPU use when proofs are missing
  (#25879, #26408) — by @awskii, @lystopad
- **Historical sync.** Caplin retries invalid Gloas envelopes with other peers and rejects block
  ranges with invalid or unordered slots. If all peers run Caplin 3.0.0 through 3.7.1, out-of-range
  replies can stall catch-up without an HTTP fallback (#25528, #27510) — by @yperbasis

### Breaking changes and upgrade notes

**Most nodes can upgrade from 3.8 without a re-sync.** Stop Erigon and any services using its data
directory. If you need a rollback option, back up the directory now. Upgrade the binaries together
and restart with the same data directory.

- **Database and snapshots.** Erigon keeps using your existing commitment files. You can safely skip
  the suggested reset to switch formats. New nodes use the new format (commitment v3) by default.
  Switching an existing node may require additional snapshot downloads
  (#26826, #26817, #27972) — by @awskii, @sudeepdino008
- **No reset is needed for a routine upgrade.** `erigon snapshots reset` (also `erigon seg reset`)
  deletes `chaindata/`, `heimdall/` and `polygon-bridge/`. Neither `--keep-local-snapshots` nor the
  deprecated `--local=false` protects the database (#25104) — by @awskii
- **Downgrading.** Erigon 3.8 and its local `rpcdaemon` cannot open a database upgraded to schema
  7.1.0. To go back, restore the backup you made before upgrading. Removing only `chaindata/`
  leaves snapshot files that 3.8 cannot read
  (#25304) — by @AskAlexSharov
- **Custom storage layouts.** If you kept the old database without its commitment files, use
  `--experimental.commitment-v3=false` for Erigon and `ERIGON_COMMITMENT_V3=false` for standalone
  tools. The downloader accepts symlinks to snapshot directories and refuses symlinks to individual
  files (#27175, #27897, #27942) — by @awskii
- **Custom chains.** Every timestamp fork after Shanghai needs its predecessor scheduled at the same
  or an earlier time. For example, a genesis file with `pragueTime` and no `cancunTime` worked in 3.8
  and now fails at startup. Correct the genesis file and fork overrides before upgrading
  (#25243) — by @yperbasis
- **Standalone services.** Upgrade `rpcdaemon` and `txpool` together with Erigon. The private APIs
  are now ETHBACKEND 5.0.1 and KV 7.4.0 (#25243, #26716, #25515) — by @yperbasis, @AskAlexSharov
- **Startup flags.** Remove `--vmdebug`, `--trace.maxtraces` and `--aa` and their configuration
  keys, including `aa: false`. If you enable `--tls`, supply both `--tls.cert` and `--tls.key` or
  startup will fail
  (#25788, #26471, #25243, #25818) — by @awskii, @lupin012, @yperbasis, @AskAlexSharov
- **Transaction queue.** The default limit drops from 30,000 to 10,000 queued transactions. Set
  `--txpool.globalqueue=30000` before restarting to avoid discarding entries above the new limit.
  New peers receive up to 4,096 pending and base-fee transaction hashes.
  `--txpool.newpeer.announcements=0` removes the cap. Queued transactions are excluded
  (#27742, #27836) — by @lystopad
- **Execution settings.** Replace `EXEC3_PARALLEL=false` with `--exec.serial` for one execution
  worker. The old serial executor’s `OnTxEnd` hook and `TRACE_BLOCKS` output are gone. Commitment
  always runs in parallel, even with `--experimental.parallel-commitment=false` or
  `COMMITMENT_PARALLEL=false` (#26239, #26240, #26336) — by @AskAlexSharov
- **Pruning.** `--debug.exec.no-prune` replaces `--exec.no-prune`, which remains a deprecated alias.
  Use it only for diagnostics. Disabling pruning overrides `--prune.mode` and allows the database to
  grow without bound (#25772) — by @awskii
- **Building from source.** Use Go 1.27.4 or newer. Linux release binaries use GCC 14.2 on Debian 13
  and still require glibc 2.34 and the GCC 11 or newer versions of libstdc++ and libgcc_s
  (#27361, #27447, #25742) — by @anacrolix, @awskii, @chfast

### Important fixes and improvements

- **Contract events.** Erigon stores smaller indexes for contract addresses, event topics and
  traces. In benchmarks on mainnet data, reading the indexes for `eth_getLogs` over recent blocks
  was **9–16× faster**. The measurement covers the index lookups within a request. Erigon also
  caches events from the latest block (#25304, #26631) — by @AskAlexSharov, @lupin012
- **Block execution.** Between blocks, Erigon uses pending transactions to warm the state cache by
  default. When the next payload arrives, execution can start without waiting for this work to
  finish (#26921, #27068, #27321) — by @awskii, @AskAlexSharov
- **RPC performance.** Erigon caches the encoded head block and transaction hashes, traces eligible
  transactions in parallel in `debug_traceBlock*` and streams `flatCallTracer` results one frame at
  a time (#27781, #27925, #25846, #27813) — by @lupin012, @Sahil-4555
- **Block building.** A transaction with a nonce that is too high no longer prevents a builder from
  including eligible transactions from other senders (#25334) — by @domiwei
- **Transaction pool.** After a reorganization, Erigon restores mined blob transactions with their
  blobs and requeues transactions from senders above the slot limit
  (#25563, #26571) — by @AskAlexSharov, @yperbasis
- **Block downloads.** Erigon retries timed-out body requests with another peer. Invalid block
  access list replies no longer stall downloads (#25337, #27762) — by @awskii, @yperbasis
- **Peer discovery.** A lookup that times out can no longer block the discovery table and stop
  discovery until a restart (#28159) — by @AskAlexSharov
- **Shutdown.** SIGINT shuts Erigon down gracefully again, including during startup. The Docker
  image uses SIGTERM. The example Compose configuration allows two minutes for shutdown
  (#26434) — by @lystopad
- **Snapshots.** The downloader creates hybrid BitTorrent v1/v2 torrents with 16 MiB pieces by
  default. Windows index builders use updated scratch file mappings
  (#27683, #27767, #27466) — by @awskii, @anacrolix
- **Database maintenance.** `erigon db compact --db.pagesize` lets you change the database page
  size. Stop Erigon first and allow free space for the largest database (#27184) — by @AskAlexSharov

### RPC and API changes

- **Block queries.** `eth_getBlockReceipts` and `ots_getBlockTransactions` hash transactions in
  batches. With a log or block count, `erigon_getLatestLogs` searches only the newest blocks allowed
  by `--rpc.blockrange.limit` (#27344, #27923, #25995) — by @lupin012, @AskAlexSharov
- **Timeouts.** Debug trace timeouts stop EVM execution. `eth_createAccessList` also respects the
  EVM timeout (#27801, #25992) — by @Sahil-4555, @AskAlexSharov
- **HTTP clients.** JSON-RPC calls over GET require `Content-Type: application/json`,
  `application/json-rpc` or `application/jsonrequest`. Empty health checks are unchanged. Loopback
  clients without forwarding headers receive uncompressed responses by default. Use
  `--http.compression.loopback` if your local proxy needs compression
  (#24969, #25626) — by @lupin012
- **Engine API.** The authenticated port supports HTTP/2 with prior knowledge (h2c). REST-SSZ
  clients must migrate to the routes and formats in
  [execution-apis#793](https://github.com/ethereum/execution-apis/pull/793), including `/engine/v1/`
  and `Eth-Execution-Version` for fork-specific requests. As in 3.8.2, `/health` on this port
  requires a JWT and `--rpc.batch.limit` applies to batches
  (#21729, #25871, #25872) — by @yperbasis, @lupin012
- **Payload validation.** `engine_newPayload` returns `ACCEPTED` when execution is more than one
  state step behind. The `latestValidHash` field is null unless the status is `VALID` or `INVALID`.
  Testing APIs for block building require all supplied transactions in order and identify any
  transaction they cannot include (#25382, #25752) — by @awskii, @yperbasis
- **Transaction submission.** Retry requests that return
  `transaction pool is not ready; retry later` during startup or state recovery
  (#25515) — by @yperbasis
- **Contract deployments.** `overlay_callConstructor` reports the retry result after a rolled-back
  deployment and `ots_getContractCreator` returns `null` for genesis contracts and delegated
  externally owned accounts (#26512, #24533, #24532) — by @yperbasis, @kriss39
- **Historical queries.** `eth_capabilities` reports available history as it refills. Queries
  outside that range can return a pruning error. `eth_feeHistory` with reward percentiles returns an
  empty result instead if the oldest requested block is pruned. Historical `eth_getProof` requires a
  node synced with `--prune.include-commitment-history`. Adding the flag at restart cannot recover
  missing history (#23776, #25135) — by @yperbasis, @MysticRyuujin
- **Gas limits.** Omit `gas` to use the default. Explicit zero gas fails in `eth_call`,
  `eth_callMany`, `debug_traceCallMany` and GraphQL calls. Calls in one `eth_callMany` share the RPC
  gas cap, and each result must fit `--rpc.returndata.limit`. Unpriced calls follow the same rules
  as `eth_call` (#27256, #25993, #27457) — by @Sahil-4555, @AskAlexSharov, @awskii
- **Simulations.** `eth_simulateV1` checks remaining block gas before applying the RPC cap and
  returns `-38015` if a call does not fit. With validation enabled, a call above the transaction gas
  limit returns `-32602` in blocks from Osaka until Amsterdam. An exhausted RPC cap returns `-38013`.
  Oversized init code returns `-38025` in simulations, `trace_call` and `trace_callMany`
  (#27391, #27811, #27800) — by @Sahil-4555
- **Historical traces.** Remove `gasBailOut`, including any `null` placeholder, from
  `trace_replayTransaction`, `trace_replayBlockTransactions`, `trace_transaction`, `trace_get`,
  `trace_block` and `trace_filter`. Trace settings follow the required arguments directly
  (#25602) — by @yperbasis
- **Trace results.** `vmTrace` operations omit `idx`. Use positions in `ops` and nested `sub.ops`
  arrays. Reward records in `trace_block` and `trace_filter` carry null transaction hashes and
  positions (#25030) — by @banteg
- **Call traces.** `trace_call` and `trace_callMany` accept positional block overrides. Amsterdam
  call trace actions include `stateGasReservoir` (#27016, #27656) — by @lupin012
- **Trace errors.** `trace_call` and `trace_callMany` return `-32001` for unknown blocks and `4444`
  for known noncanonical blocks, or `-32001` with `requireCanonical: true`.
  `trace_replayBlockTransactions` returns `-32001` for both. `trace_filter` returns `-32602` for
  ranges above `--rpc.blockrange.limit`
  (#25030, #26090, #26094) — by @banteg, @lupin012
- **Overrides and transaction positions.** Trace calls reject unknown override keys.
  `debug_traceCall` also rejects duplicate keys differing only in case and post-Merge difficulty
  overrides. `eth_call` and `debug_traceCall` return `-32602` for a block override `number` above 64
  bits. Before, they used its low 64 bits. Debug methods validate transaction positions before
  checking history retention
  (#27205, #26911, #27301, #24388) — by @lupin012, @yash251, @takinanton, @yperbasis
- **Receipts and fees.** `transactionReceipts` subscriptions send one notification for the first
  block after startup or reconnection. More receipt methods include `blockTimestamp` in event logs.
  Empty `eth_feeHistory` results include empty `baseFeePerGas` and `gasUsedRatio` arrays
  (#26362, #26099, #27235) — by @lupin012, @tcoratger
- **Beacon API.** `GET /eth/v1/events` reads all `topics` parameters. Missing, empty or unknown
  topics return HTTP 400. Validator-list requests have a 32 MiB body limit. The `validators`,
  `validator_balances`, `liveness`, attester duties, sync duties and `sync_committee_subscriptions`
  endpoints also reject extra data after the JSON value. Attestation rewards skip unknown validators
  and return each validator once in index order
  (#24722, #27416) — by @0xShadowX, @lystopad

### Security

- **Standalone Caplin.** Sentinel honors `--sentinel.addr` and `--sentinel.port` and defaults to
  `localhost:7777`. RPC handler panics return an error and the service continues running
  (#26437) — by @yperbasis
- **Validator votes.** Caplin ties cached attestation data to the selected head. If the head changes
  within a slot, validators receive data for the new head (#26012) — by @yperbasis
- **Peer and API requests.** Caplin rejects invalid validator indices, bounds builder responses and
  bans peers that exceed the maximum valid response size for a request. The transaction pool ignores
  sentry messages with an incomplete peer ID, which could cause a panic
  (#27453, #27452, #27089, #28035) — by @lystopad
- **Gossip.** Caplin skips aggregates whose signature is the point at infinity. It also includes the
  signature checks, per-peer attestation budgets and block gossip fixes shipped in 3.8.3
  (#28061, #27021, #27023, #27020, #27102) — by @domiwei, @lystopad, @DicksonWu654
- **Light clients and peers.** Caplin verifies light client updates against the attested header’s
  fork and checks peer request limits. These fixes also shipped in 3.8.2
  (#26021, #25809) — by @lystopad, @yperbasis
- **Peer responses.** As in 3.8.3, Caplin checks request and response sizes before decompression.
  Discovery counts endpoint reports by network to prevent one network from dominating the prediction
  (#27014, #27012, #27080, #24975) — by @lystopad, @yperbasis, @mardgez13

Thank you to @tcp-raw for reporting the response-size issue and to @mardgez13 for reporting and
fixing the discovery issue. Special thanks to @DicksonWu654 for reporting the sync committee and
block gossip issues and contributing a fix and a test. We also thank @duongynhi000005-oss for the
light client and peer validation reports addressed in 3.8.2 and included here.

### Chain-specific changes

**Bogotá devnets.** Bogotá is the execution-layer part of
[Hegotá](https://ethereum.org/roadmap/hegota/), the Ethereum upgrade planned after Glamsterdam. Heze
is its consensus-layer counterpart. The following features are for developers testing Bogotá. They
remain inactive on Ethereum mainnet when Glamsterdam starts.

- **Custom chains.** On a fresh chain, `--override.genesis <file>` loads the genesis file at startup
  without a separate `erigon init`. Configure Amsterdam at or before Bogotá. Add
  `zeroNonceStorageAccounts` to your genesis file for EIP-8253. For an existing custom chain, rerun
  `erigon init` with the updated file before activation
  (#25386, #25243, #26443) — by @danceratopz, @yperbasis
- **Transactions.** EIP-8141 frames replace experimental RIP-7560 support. Erigon also supports
  keyed nonces, recent-root verifier prefixes and transaction assertions. Deploy the nonce manager
  before activation. Assertions require the state cleanup tracked in
  [issue #26280](https://github.com/erigontech/erigon/issues/26280)
  (#25243, #25515, #25602) — by @yperbasis
- **Execution and tracing.** SENDALL preserves contract code, storage and nonce. ECRECOVER charges
  for signer account access. Prestate traces include the signer (#26458, #26473) — by @yperbasis

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.8.3...v3.9.0

---

# Erigon v3.8.3 — Watery Whiskers — 2026-12-02

Erigon 3.8.3 schedules Glamsterdam on Hoodi and fixes security issues in payload validation, the
Engine API and peer traffic. We recommend this release for all users. Nodes can upgrade from 3.8.2
without a re-sync.

### Glamsterdam on Hoodi

**Upgrade Hoodi nodes to Erigon 3.8.3 before 15 December 2026 at 19:12:24 UTC.** If you use an
external consensus client, upgrade it to a release that supports the same Hoodi activation.

At epoch `143616` (slot `4595712`, timestamp `1797361944`), Amsterdam enables block-level access
lists on the execution layer and Gloas introduces enshrined proposer-builder separation on the
consensus layer. From that slot, Caplin's default gas-limit target for block proposals is
**200 million** (#26968) — by @yperbasis.
[Hoodi network schedule](https://github.com/eth-clients/hoodi/pull/35)

### Caplin on Hoodi and Sepolia

Sepolia has run Gloas since epoch `353024` on 6 October 2026. The Gloas changes below take effect
on Sepolia as soon as you upgrade Caplin to 3.8.3.
[Sepolia fork schedule](https://blog.ethereum.org/2026/09/17/glamsterdam-testnet-announcement)

- **Validator clients.** Check that your validator client uses `POST /eth/v4/validator/blocks/{slot}`
  before upgrading Caplin on Sepolia. A client that only uses `GET` will miss proposals. On Hoodi,
  validators need `POST` by the first Gloas slot. The v2 and v3 `GET` block-production endpoints
  return HTTP `400` for Gloas slots. The v4 `GET` alias returns HTTP `405` on every network as soon
  as Caplin is upgraded (#26490, #26980) — by @domiwei
- **Builder bids and payloads.** Caplin updates Gloas bid gossip and payload validation for
  `consensus-specs` v1.7.0-beta.5. It checks gossiped payload envelopes against the signed bid and
  drops votes for branches that depend on a rejected execution payload (#27152) — by @yperbasis
- **Historical payloads.** Caplin can rebuild older canonical Gloas payload envelopes from retained
  data and serve them to peers and Beacon API clients after finalization (#25437) — by @domiwei

### Important fixes and improvements

- **Mainnet validator duties.** For a pre-Gloas head, Caplin clears the optimistic status of the
  head and its ancestors when the execution client returns `VALID` to a fork-choice update. This
  lets validator clients use the head event and sign sync committee messages (#26967, #27152)
  — by @lystopad
- **Validator votes.** Caplin now verifies gossiped aggregate votes on nodes without validators.
  This keeps their head from briefly returning to an orphaned block after a reorg. On one mainnet
  full node without validators, CPU use rose from 0.30 to 0.45 cores. The head-root endpoint waits
  for an in-progress block import so sync committee signers can vote for the current block
  (#26713, #26787) — by @domiwei, @lystopad
- **Gossip performance.** Caplin sends blocks and attestations ahead of queued blob and data column
  sidecars. On a mainnet node subscribed to all gossip topics, batched signature verification used
  0.17 CPU cores, down from 1.31 (#26569, #26406) — by @domiwei, @lystopad
- **Attestation and sync committee gossip.** Attestation validation reads fewer blocks and headers
  per gossip attestation, and sync committee messages cost less CPU each (#26470, #26546, #26640,
  #26721) — by @lystopad, @domiwei
- **Data columns.** Caplin accepts Fulu custody columns after gossip validation and stores them in
  the background. Blob recovery writes rebuilt columns in one batch before the blob sidecars. For
  most blocks, later gossip columns no longer restart the recovery wait
  (#26758, #26425, #26672, #26674) — by @domiwei
- **Failover validators.** A validator that no request refreshed for an hour is no longer treated
  as attached, so a beacon node that the validator left stops subscribing to every attestation
  subnet before its proposals (#26927) — by @lystopad
- **Blobs API.** `/eth/v1/beacon/blobs` and `/eth/v1/beacon/blob_sidecars` answer `400` for a
  malformed or duplicated selector, and `/blobs` returns blobs in commitment order (#26775)
  — by @domiwei
- **Parallel execution.** Erigon avoids retries caused by many senders transferring ETH to the same
  recipient in one block. In a 3.8 mainnet replay, total `engine_newPayload` time for 18 spam blocks
  fell by 46%. The block that took 1,817 ms before the fix took 365 ms (#25040, #26910)
  — by @AskAlexSharov
- **Snapshot merges.** Fixes a crash when merging overlapping block snapshots. Erigon reports an
  error when an output file that a merge would reuse is missing (#26801, #26956) — by @AskAlexSharov
- **Node stability.** Fixes crashes when reading block data during rejected-payload cleanup, when a
  full peer broadcast queue drops a block-range announcement, and when Caplin reads a damaged data
  column during blob recovery (#26444, #26025, #26783) — by @yperbasis, @Prudentdev-xyz, @domiwei
- **Trace RPC.** `trace_call` and `trace_callMany` now apply address-keyed state overrides passed
  directly as their fourth and third arguments, respectively. Earlier versions silently ignored this
  form (#26785) — by @lupin012

### Security

- **Gloas blob validation.** Caplin with Erigon's built-in execution client now rejects Gloas
  payload envelopes whose blob transactions disagree with the commitments in the signed bid. This
  closes a validation gap on Sepolia and applies on Hoodi from the fork. Caplin already checked
  blob commitments for pre-Gloas mainnet blocks (#24852, #27152) — by @yperbasis. Reported by
  @gitToki (Ethereum bug bounty report 49)
- **Chain head after a reorg.** The Engine API now honors a request to switch back to the previous
  head while an earlier head update is being committed. Repeated fork-choice updates can return
  `SYNCING` while execution is busy (#26441) — by @yperbasis. Reported by @bshastry (Ethereum bug
  bounty report 77)
- **Peer requests and responses.** Caplin checks the size of incoming requests. When reading a
  response, it bans peers that send more items than requested or an item above the size limit for
  its type (#27080) — by @AskAlexSharov, @Prudentdev-xyz, @lystopad. @tcp-raw reported the
  response-size issue
- **Sync committee contributions and gossip.** Caplin checks each contribution's signatures before
  accepting it for relay. It ignores further contributions from the same aggregator for the same
  slot and subcommittee. The Beacon API returns `400` if a contribution is missing or its aggregation
  bits have the wrong length. A slow event subscriber no longer stalls contribution validation.
  Each peer has its own attestation gossip budget. Caplin removes the per-peer block gossip limit
  that could drop valid blocks (#27102) — by @lystopad. @DicksonWu654 reported the signature issue
- **Gloas gossip.** A block with an invalid proposer signature no longer marks its root as invalid,
  and payload envelopes and payload attestations for a block that failed validation are rejected
  (#25657) — by @domiwei
- **Gossip subscriptions.** Caplin accepts subscriptions only for known gossip topics and allows
  at most 500 subscriptions per gossip RPC message (#26006, #26058) — by @AskAlexSharov
- **Data column work.** Deferred Gloas data column checks are bounded per retry pass and per
  forwarding peer and subnet (#26500) — by @domiwei
- **EIP-7702 authorizations.** The transaction pool caps EIP-7702 authorization checks per incoming
  batch (#26777) — by @yperbasis. Reported by @MatusKysel (Ethereum bug bounty report 83)
- **Dependencies.** `github.com/pion/dtls/v3` is updated from v3.1.5 to v3.1.16 for
  CVE-2026-135388. Erigon does not use DTLS: its STUN client for NAT discovery uses plain UDP
  (#27115, #27180) — by @yperbasis, @lystopad

### Chain-specific changes

- **Chiado.** Caplin uses the Gnosis limit of six pending partial withdrawals per sweep. Earlier
  versions could compute a different withdrawals list when more than six were pending (#26002)
  — by @AskAlexSharov
- **RIP-7560 chains.** On chains using `--aa`, the corrected trie encoding changes the
  receipts root for blocks containing type-5 receipts. Operators of these chains should coordinate
  the upgrade (#27139) — by @yperbasis

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.8.2...v3.8.3

---

# Erigon v3.8.2 — Watery Whiskers — 2026-11-19

Erigon 3.8.2 fixes valid blocks rejected by parallel execution and commitment, speeds up block
execution and Caplin head updates, improves Caplin peering, sync committee and data column gossip,
and fixes several security issues in peer, RPC and Engine API handling. Upgrading is recommended for
all users. Nodes can upgrade from 3.8.1 without a re-sync; operators should read the breaking changes
and upgrade notes below.

### Highlights

- **Valid blocks no longer rejected.** Parallel execution no longer rejects a valid block with
  `invalid state root hash` when one transaction touches an empty account that holds storage and a
  later transaction in the same block funds it (#25375) — by @chfast, @awskii
- **Valid blocks no longer rejected.** Parallel commitment no longer rejects a valid block with
  `empty branch data read during unfold` (#25814) — by @chfast
- **Faster block execution.** Parallel execution no longer re-runs transactions from the same sender
  again and again: on mainnet bursts of 1,400–2,700-transaction blocks the p95 per block drops from
  about 920 ms to 100–180 ms (#24500) — by @awskii
- **Sync committee messages relayed.** The per-peer gossip limit was shared by all sync subnets, so
  Caplin ignored and did not relay about 69% of sync committee messages; each subnet now has its own
  allowance (#25593) — by @lystopad
- **Attestations from another branch.** Gossip attestations and aggregates are checked against the
  committees of their target epoch, so valid votes from another branch are no longer rejected and
  their senders are no longer penalised (#25208) — by @domiwei
- **Data columns from the local EL.** From Fulu, Caplin builds a block's custody data columns from the
  blobs the execution layer already has (`engine_getBlobsV2`), instead of waiting for all columns to
  arrive over gossip (#25447) — by @lystopad
- **Engine API during catch-up.** When execution lags a payload by more than one state step can run,
  `engine_newPayload` answers `ACCEPTED` instead of a JSON-RPC error, and `latestValidHash` is null
  unless the status is `VALID` or `INVALID` (#25382) — by @awskii
- **Reorg notifications.** `eth_subscribe` now notifies on reorgs: `newHeads` and
  `transactionReceipts` get the new block, and `logs` subscribers get `removed: true` for dropped logs
  (#25344) — by @domiwei

### Breaking Changes

- rpc: `--rpc.batch.limit` (default 100) now applies on the authenticated Engine API port as well; a
  client that sends larger Engine batches gets a batch-limit error (#25872) — by @lupin012
- rpc: `/health` on the Engine API port requires a valid JWT and answers `403` without one; update
  monitoring that probes it without a token. `/health` request bodies are limited to 4 KiB. The public
  HTTP port is unchanged (#25871) — by @lupin012
- rpc: `trace_call` and `trace_callMany` return `-32001` for unknown blocks, reward traces carry a null
  `transactionHash` and `transactionPosition`, and `vmTrace` drops the Erigon-only `idx` field
  (#25030) — by @banteg
- caplin: the `payload_attributes` SSE event uses the Beacon API encoding (snake_case fields, quoted
  decimals) for all forks (#25292) — by @domiwei
- cmd: `seg du` estimates use the downloader's file selection, so they match what a node of each prune
  mode downloads. The JSON field `detected_mode` and the detected mode in the header are removed;
  `estimates` is null when headers or bodies cannot be read or are not fully indexed; the estimates
  assume a default node, so the archive estimate no longer counts commitment history, which a node
  keeps only with execution proofs; commitment accessor files count under "commitment hist". Scripts
  that read `detected_mode` or `estimates` need an update (#25960) — by @awskii

### Upgrade notes

- execution: full and minimal nodes keep the history of the block that execution resumes in after
  snapshot sync; without it, initial sync could stop on an Amsterdam block on every start. **A node
  that is already stuck there must run `erigon snapshots reset` or start from a new datadir** (#25833)
  — by @chfast
- rpc: rebuilding the `traces_to` index with the custom trace stage now includes coinbase and uncle
  reward recipients; an index rebuilt this way on 3.8 must be rebuilt again (#25476) — by @Ravan002
- caplin: non-archive Caplin now keeps the blocks of the spec window plus every block since finality; on
  mainnet, Sepolia and Hoodi this is about 56,800 more slots of disk (#25412) — by @domiwei
- caplin: the gossipsub mesh degree is the spec value (8/6/12): block-to-head p50 drops from 156 to
  132 ms, while Caplin traffic grows from 129/107 to 152/184 KB/s in/out (#25674) — by @domiwei
- caplin: 20% of peer slots (26 at the default 128) are reserved for outbound peers that Caplin
  chooses itself. After the upgrade, a node with more than 114 inbound peers drops inbound peers down
  to 102 in one step (#25943) — by @domiwei

### Important fixes and improvements

- execution: parallel execution could, in a rare race, validate a stale account balance, nonce or code
  hash and end with a different state than serial execution; the value is now re-read (#24874)
  — by @chfast
- execution: after an unwind, a self-destruct and re-create in the same window could skip a live
  storage slot and produce a wrong state root (#25667) — by @AskAlexSharov
- execution: new receipt-cache history snapshots replace published files in which some receipts had
  `cumulativeGasUsed` and `logIndex` reset to 0 at step edges (#25271) — by @AskAlexSharov
- engine: during catch-up, `engine_newPayload` no longer answers `VALID` for canonical blocks that
  execution has not reached yet (#25566) — by @AskAlexSharov
- engine: a re-sent payload that was already validated on a side fork is answered `VALID` without an
  unwind (#25109) — by @AskAlexSharov
- engine: a re-sent payload that was already validated is answered before block insertion, so the next
  forkchoice update does not execute the block again (#25116) — by @AskAlexSharov
- engine: a bad block found during block download is remembered, so the next forkchoice update does
  not download the same chain again (#25589) — by @awskii
- rpc: `eth_simulateV1` on a historical block resolves writes against the simulated state instead of
  the head (#25687) — by @AskAlexSharov
- rpc: `eth_simulateV1` with `traceTransfers` no longer leaves gaps in log indices after a failed or
  reverted call (#24932) — by @MysticRyuujin
- rpc: historical range reads no longer miss data at the end of snapshot files (#25662)
  — by @AskAlexSharov
- rpc: `debug_trace*` no longer reports storage for `SLOAD`/`SSTORE` steps that halted before running
  (#24987) — by @MysticRyuujin
- rpc: `eth_simulateV1` rejects unknown `blockOverrides` and `stateOverrides` keys with `-32602`
  instead of ignoring them (#25018) — by @lupin012
- rpc: `eth_simulateV1` rejects a `difficulty` override on post-merge blocks with `-32602` (#25017)
  — by @lupin012
- rpc: call requests that set `maxFeePerBlobGas` without blob hashes are rejected (#24990) — by @banteg
- rpc: `debug_getModifiedAccountsByHash` rejects non-canonical block hashes (#25574) — by @AskAlexSharov
- rpc: `eth_getLogs` returns an error instead of silently dropping the logs of a transaction it cannot
  read (#25320) — by @lupin012
- db: error paths no longer leak temp files, compression workers or open segments, and a malformed
  preverified TOML no longer crashes the node (#25666) — by @AskAlexSharov
- db: shutdown during block retire no longer hangs (#25413) — by @awskii
- db: a corrupt or truncated `.seg` file returns an error instead of a decompressor that can crash
  later (#25561) — by @AskAlexSharov
- db: a `.seg` file with a truncated dictionary returns a corruption error instead of hanging when it
  is opened (#25906) — by @Ravan002
- db: block merges no longer remove the torrents of Caplin block and blob sidecar files (#24998)
  — by @awskii
- db: opening chaindata written by a newer Erigon prints an actionable error (#25501) — by @AskAlexSharov
- caplin: the next-epoch state is precomputed outside the fork-choice lock, so the first block of each
  epoch no longer blocks head updates for about 0.5 s (#25473) — by @domiwei
- caplin: `head` events are sent before the head-state copy, about 90 ms earlier on mainnet (#25543)
  — by @domiwei
- caplin: a block admitted by gossip or the Beacon API ends the chain-tip wait as soon as it is
  indexed, instead of on the next 20 ms poll (#26330) — by @domiwei
- caplin: `GET /eth/v1/validator/attestation_data` answers from fork choice at once instead of waiting
  up to 1 s for the head state (#25359) — by @domiwei
- caplin: fork choice keeps vote weights across `get_head` calls instead of re-summing all votes
  (#24985) — by @awskii
- caplin: fork-choice votes are applied when they are recorded, so the first `get_head` after each
  block holds the lock about 9 ms less (#25595) — by @domiwei
- caplin: Fulu column availability is read before taking the fork-choice lock, so gossip retries no
  longer hold it for up to about 1 s (#25594) — by @domiwei
- caplin: faster BLS public key aggregation during block verification, about 13–16 ms per mainnet
  block (#25542) — by @domiwei
- caplin: participation lists are hashed in parallel, shortening the state root computation of each
  block (#25596) — by @domiwei
- caplin: each beacon state uses about 27–53 MB less memory on mainnet (#25647) — by @domiwei
- caplin: a full head `validators` response is encoded after the head-state lock is released, so slow
  clients no longer delay head-state updates (#25660) — by @domiwei
- caplin: `validators` and `validator_balances` requests filtered by many ids are much faster (#25619)
  — by @Snan0M
- caplin: attestations inside blocks imported by sync and in self-proposed blocks are counted by fork
  choice (#25281) — by @domiwei
- caplin: `is_head_weak` takes its committees from the head epoch (#25988) — by @domiwei
- caplin: an `INVALID` verdict with a `latestValidHash` also invalidates the optimistic ancestors back
  to it (#25989) — by @domiwei
- caplin: beacon blocks are persisted only after fork choice accepts them (#25442) — by @yperbasis
- caplin: sync committee messages from gossip are relayed only after their signature is verified
  (#25605) — by @lystopad
- caplin: per-peer gossip rate limits no longer reset every 10 s (#25039) — by @awskii
- caplin: seen attestations are recorded per target epoch for every validator (#26275) — by @lystopad
- caplin: attestation subnet search keeps looking for peers until each subnet has the gossipsub mesh
  low watermark (6) instead of 4 (#25795) — by @lystopad
- caplin: discovery dials only nodes that advertise our fork digest (#25894) — by @lystopad
- caplin: the subnet search's discv5 walk ends when its context ends (#25893) — by @lystopad
- caplin: a chain-tip block with unknown ancestors fetches them from the peer that served it (#25765)
  — by @domiwei
- caplin: while a local validator's proposal is near, Caplin subscribes to every attestation subnet, so
  its block can include votes from every subnet (#26250) — by @lystopad
- caplin: block building no longer produces empty blocks again and again when the top pending
  transactions all have a nonce too high (#25334) — by @domiwei
- caplin: a forkchoice update the execution layer rejected as busy is no longer treated as applied
  (#25395) — by @domiwei
- caplin: block production for a past slot is refused (#25189) — by @domiwei
- caplin: columns built from the EL's blobs are stored and published to gossip as if they had arrived
  from peers, as the Fulu spec requires (#25522) — by @lystopad
- caplin: columns built from the EL's blobs skip re-verifying their cell proofs (#25510) — by @lystopad
- caplin: the cells of the EL's blobs are computed in parallel, so custody columns of late blocks are
  available sooner (#25514) — by @lystopad
- caplin: the custody columns built from the EL's blobs are written in one batch with parallel fsync
  (#25926) — by @domiwei
- caplin: the columns of a block this node built and of a posted execution payload envelope are
  written in one batch with parallel fsync (#26347) — by @domiwei
- caplin: a block this node built stores only its custody columns (all of them in archive mode), after
  the block is imported, so its `data_column_sidecar` events (now sent after the block event), the
  debug `data_column_sidecars` endpoint and our by-root and by-range column responses cover only those
  columns (#25540) — by @domiwei
- caplin: a failed column write of a block this node built no longer prevents the block's import; the
  write is retried with backoff (250 ms up to 2 s) for up to 30 s (#25540) — by @domiwei
- caplin: a block that waits for its custody columns is retried as soon as they are stored, instead of
  on the next 50 ms tick (#25654) — by @domiwei
- caplin: a supernode skips FK20 recovery when it already has the complete matrix, and waits for
  gossip to go quiet before a recovery (#26050) — by @domiwei
- caplin: on a supernode, a block with 9 or more blobs waits up to 1 s for its missing columns to be
  fetched by root before FK20 recovery, and columns fetched by root for a recent block are published
  to gossip (#26331) — by @domiwei
- caplin: valid Fulu data column sidecars outside custody are relayed instead of ignored (#25587)
  — by @lystopad
- caplin: the `data_column_sidecar` event is also sent for valid sidecars outside custody (#25681)
  — by @lystopad
- caplin: custody columns of stored side-branch blocks are backfilled (#25931) — by @domiwei
- caplin: custody columns of a branch that becomes canonical after a reorg are backfilled (#26287)
  — by @domiwei
- caplin: a forward sync batch cancelled at shutdown no longer bans its peers (#26209) — by @domiwei
- caplin: large data column responses are no longer reset at the 5 s stream deadline (#26288)
  — by @domiwei
- caplin: pruning drops the commitment-count rows of pruned blob buckets; rows left by earlier
  versions stay (#25300) — by @awskii
- caplin: archive nodes return correct epoch-2 committees, duties, participation and rewards (#25296)
  — by @domiwei
- caplin: pending deposit, partial withdrawal and consolidation endpoints no longer return `404` for
  recent finalized slots (#25324) — by @domiwei
- caplin: state fork responses include `finalized` (#26145) — by @awskii
- caplin: expected withdrawals are routed without the relay (#26150) — by @awskii
- caplin: the inclusion delay is omitted after phase0 (#26151) — by @awskii
- caplin: unavailable RANDAO mixes answer `404` (#26152) — by @awskii
- caplin: the config spec endpoint exposes its missing keys (#26161) — by @awskii
- caplin: the finalized slot is the start slot of the finalized checkpoint (#26184) — by @awskii
- caplin: epoch root and reward epoch requests are bounded (#26185) — by @awskii
- caplin: `validator_inclusion` no longer panics on unknown validators (#26160) — by @awskii
- caplin: `head` events are sent once per root (#26155) — by @awskii
- caplin: every invalid block or state id in the Beacon API is answered with `400`, and slot ids of
  2^32 or more no longer alias lower slots (#26144) — by @lystopad
- caplin: `GET /eth/v1/beacon/light_client/updates` returns at most `min(count, 128)` updates (up to
  `count + 1` before) (#25032) — by @Ravan002
- caplin: when a stored light client period is missing, `GET /eth/v1/beacon/light_client/updates`
  returns the earliest consecutive run of periods instead of the latest one, as the spec requires
  (#26021) — by @lystopad
- caplin: the best verified light client update of each sync committee period is kept in its attested
  header's fork (#26021) — by @lystopad
- caplin: a period's best light client update is served from the head's chain before finalization
  (#26114) — by @lystopad
- caplin: light client update candidates are served only on the finalized chain (#26147) — by @lystopad
- caplin: a light client update is built even when the finalized block is not in memory, and
  `light_client/finality_update` serves the newest update that has finality (#26190) — by @lystopad
- caplin, Gloas: `POST /eth/v1/beacon/execution_payload_envelopes` publishes data columns before
  storing them and verifies blob bundles per blob in parallel (#25710) — by @domiwei
- caplin, Gloas: with `broadcast_validation=gossip`, a posted envelope is published before its columns
  (#25718) — by @domiwei
- caplin, Gloas: the work on a posted envelope goes on after the client disconnects, and a re-POST of an
  envelope this node already handled is answered from state instead of `400` (#25755) — by @domiwei
- caplin, Gloas: with `broadcast_validation=consensus` or `consensus_and_equivocation`, an envelope that
  fails validation publishes nothing (#25767) — by @domiwei
- caplin, Gloas: history backfill bans peers that serve invalid envelopes and retries other peers
  (#25528) — by @yperbasis
- caplin, Gloas: valid data column sidecars outside custody are relayed instead of ignored (#26072)
  — by @domiwei

### Security

- p2p: each peer's outbound queue is bounded by bytes (#24977) — by @yperbasis. Reported by @mardgez13
- p2p: the discovery endpoint predictor, which fills the local node record's IP and UDP port when they
  are not configured, counts endpoint statements once per reporter network (IPv4 /24, IPv6 /48; hosts
  on the LAN individually) and ignores statements about an endpoint of the other address family, and
  discovery no longer scans every statement or handshake for each packet. A prediction needs
  statements from 10 networks within 5 minutes; a node behind NAT without UPnP or NAT-PMP that sees
  fewer keeps its record without a predicted endpoint, and can set it with `--nat extip:<IP>` (#24975)
  — by @mardgez13. Reported by @mardgez13
- p2p: the eth/69 `Status` block range is validated during the handshake (#25844) — by @Bruce039.
  Reported by @duongynhi000005-oss
- p2p: inbound `GetBlockHeaders` requests are rate-limited (#25732) — by @yperbasis
- p2p: each `GetReceipts` request gets a re-execution budget (#25569) — by @AskAlexSharov
- txpool: the blob fee is checked on every promotion to pending (#25878) — by @lystopad. Reported by
  @duongynhi000005-oss
- txpool: blob pool limits are checked before KZG proof verification (#25356) — by @AskAlexSharov
- txpool: inbound transaction batches are flushed at 256 messages or 4 MiB (#25576) — by @joxerx
- caplin: a request `count` that overflowed the rate-limit cost no longer bypasses the per-peer limit,
  and duplicate roots in by-root requests are served once (#25809) — by @yperbasis. Reported by
  @duongynhi000005-oss
- caplin: `BeaconBlocksByRoot` requests above 128 roots are rejected, and requests up to 128 roots are
  served (#25723) — by @Snan0M. Reported by @duongynhi000005-oss
- caplin: a fixed-size request with an oversized length prefix is refused (#25918) — by @AskAlexSharov
- caplin: Fulu data column sidecars are checked against the expected proposer (#25684) — by @lystopad.
  Reported by @duongynhi000005-oss
- caplin: voluntary exits posted to the Beacon API are gossiped only after they are verified, and an
  unknown validator index answers `400` (#26279) — by @domiwei
- caplin: a light client update is stored only after its block passes the state transition, and its
  finalized header uses the attested header's fork (#26021) — by @lystopad. Reported by
  @duongynhi000005-oss
- caplin: `DataColumnSidecarsByRange` scans are bounded (#26001) — by @AskAlexSharov
- caplin: Caplin's built-in execution path rejects RLP-wrapped typed transactions (#25529) — by @yperbasis
- rpc: JSON-RPC batches over `--rpc.batch.limit` are rejected before their messages are allocated
  (#25873) — by @lupin012
- rpc: `trace_rawTransaction` bounds EIP-7702 authorization lists before decoding them (#24966)
  — by @lupin012
- rpc: `debug_storageRangeAt` with a huge `maxResult` no longer exhausts memory (#25348)
  — by @AskAlexSharov
- rpc: with `--graphql`, the Engine API port no longer serves `/graphql` before the JWT check (#25352)
  — by @AskAlexSharov
- rpc: the embedded MCP server exposes only the namespaces enabled by `--http.api` (#25264)
  — by @AskAlexSharov
- engine: `engine_newPayload` rejects a payload with more transactions than its gas limit allows,
  before decoding or execution (#25176) — by @chfast
- downloader: snapshot names that escape the snapshot directory are rejected (#25562) — by @AskAlexSharov
- deps: `anacrolix/torrent` v1.63.0 fixes a remote crash through the `ut_holepunch` extension and a
  crash on hybrid torrents (GHSA-c5j3-3rp9-c4rv, GHSA-6qq7-r4c9-cf54) (#26433) — by @anacrolix
- deps: `anacrolix/torrent` fixes a bencode recursion crash reachable from the downloader, and
  `golang.org/x/net` is updated (#26007) — by @lystopad
- docker: the image distrusts the CA roots behind the eMudhra intermediate key compromise (#25401)
  — by @lystopad

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.8.1...v3.8.2

---

# Erigon v3.8.1 — Watery Whiskers — 2026-10-23

Erigon 3.8.1 **unschedules Glamsterdam on Hoodi** and improves block validation, validator reliability,
and block production.

Non-archive nodes can upgrade from 3.8.0 without a re-sync. Caplin archive operators should read the
upgrade notes below.

### Highlight: Glamsterdam on Hoodi postponed

**Hoodi operators running Erigon 3.8.0 must upgrade to 3.8.1 before 26 October 2026, 17:42:48 UTC.**
For Hoodi nodes on Erigon versions earlier than 3.8.0, upgrading to 3.8.1 is recommended but **not urgent**.

This release removes the Amsterdam execution-layer and Gloas Caplin activations at epoch `132352`
and the scheduled gas-limit increase to **200 million**. **No replacement activation date has been
set.** This supersedes the 3.8.0 Hoodi activation instructions (#25269) — by @yperbasis.

Check your consensus client (Caplin or external) and validator client for any required updates to
match the postponed schedule. See the [Ethereum Foundation announcement](https://blog.ethereum.org/2026/10/22/glamsterdam-hoodi-delay).

### Important fixes and improvements

- **Block validation.** Fixes state-copy races and balance errors after reorgs in Caplin, plus stale
  commitment-cache reads during block access list prefetching. These could produce wrong state roots
  and reject valid blocks (#25257, #25215, #25159) — by @domiwei, @yperbasis
- **Validator votes.** Caplin waits for late blocks before rejecting Beacon API attestations and
  accepts a full slot's aggregate burst from one peer, avoiding lost votes. Sync committee
  subscriptions honor requested indices and survive fork-digest changes
  (#25114, #25250, #25130, #25119) — by @lystopad, @domiwei
- **Faster head updates at epoch boundaries.** Caplin prepares checkpoint states ahead of time and
  reduces epoch-processing work, shortening head-update delays at the first slot of an epoch
  (#25171, #25170, #25163) — by @awskii, @domiwei
- **Gloas performance.** Caplin reduces hashing and signature-verification costs on Gloas networks
  such as Sepolia, retries payload preparation sooner when block processing is busy, and relays
  bursts of proposer preferences more reliably
  (#25175, #25202, #25217, #25255, #25221, #25147, #25246) — by @domiwei, @lystopad
- **Block-production delays.** `engine_getPayload` returns the payload built so far instead of
  waiting for its parent after a head change. `engine_newPayload` avoids scanning every header
  snapshot before validation. `--caplin.payload-preparation.disable` disables speculative payload
  preparation while keeping the validator API and normal block production enabled
  (#25254, #25242, #25180) — by @domiwei, @lystopad, @yperbasis
- **Head updates and envelope propagation.** Caplin reduces state-dump pauses, speeds up block
  validation at epoch boundaries, and publishes head changes at slot start to prevent proposal
  failures from stale heads. Gloas payload envelopes received before their beacon block are
  republished after successful processing (#25287) — by @domiwei
- **Validator-client recovery after Gloas.** Caplin recognizes attached Teku and Prysm validators
  after restarts, restoring aggregate and sync contribution processing, custody requirements, and
  the correct block fee recipient (#25195) — by @domiwei
- **Data availability after downtime.** Caplin backfills missing custody columns within the current
  forward-sync range and preserves its highest advertised custody group count across restarts.
  Older gaps outside that range are not repaired automatically (#25148, #25196) — by @lystopad, @domiwei
- **Blob snapshot protection.** `capcli dump-blobs-snapshots` preserves existing and preverified
  segments by default and no longer overwrites valid blob data with empty entries after blob-count
  pruning (#25174) — by @awskii, @lystopad
- **Peer-traffic resilience.** Caplin enforces consensus-spec size limits on gossip and peer responses.
  Historical block access list requests use a separate serving stream and bounded re-execution,
  protecting block-body and receipt responses (#25119, #25107) — by @domiwei, @yperbasis
- **Beacon API compatibility.** `/eth/v1/node/identity` now returns `seq_number` instead of `seq`,
  `0x`-prefixed `attnets` and `syncnets`, and `custody_group_count` from Fulu. Update metadata parsers.
  `POST /eth/v1/beacon/pool/sync_committees` returns HTTP `400` with failing message indices for
  validators outside the slot's sync committee, instead of silently returning `200`
  (#25194, #25131) — by @domiwei, @lystopad

### Caplin archive upgrade notes

Gloas historical-state fixes change the builder-history format and reduce archive growth
(#25256) — by @domiwei, @0xShadowX.

- Nodes that already processed Gloas may rebuild historical states from before the fork. Without
  `PtcWindowEpoch` snapshots, post-fork history is processed locally.
- **Downgrading after writing the new builder-history records is not supported.**
- Upgrading does not repair frozen Gloas history in the old format, including affected Sepolia
  snapshots. Historical reads keep failing until those snapshots are rebuilt or replaced.

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.8.0...v3.8.1

---

# Erigon v3.8.0 — Watery Whiskers — 2026-10-20

Erigon 3.8.0 is **Glamsterdam-ready**, with **Glamsterdam on Hoodi**, faster commitment and execution,
and further RPC performance improvements. It also improves Caplin block production, recovery after restarts,
and resilience under heavy RPC and peer traffic.

### Highlights

- **Glamsterdam-ready.** Erigon and Caplin support Amsterdam and Gloas, including block access lists
  (EIP-7928) and enshrined proposer-builder separation (EIP-7732). Caplin follows `consensus-specs`
  v1.7.0-beta.4 for the Hoodi upgrade (#24831) — by @domiwei, @taratorio, @yperbasis
- **Glamsterdam on Hoodi.** Upgrade Hoodi nodes before **26 October 2026, 17:42:48 UTC**. Amsterdam in
  the execution layer and Gloas in Caplin activate at epoch `132352`, with a default gas-limit target of
  **200 million** (#24847) — by @yperbasis
- **Faster commitment and execution.** Parallel commitment spreads deferred writes across workers and
  prepares trie updates alongside execution. Trie prefetching now also benefits blocks without block
  access lists. EVM improvements reduce computation and repeated storage-read costs
  (#23979, #24252, #24479, #24517, #22993) — by @awskii, @AskAlexSharov
- **Faster RPC with less memory overhead.** Lower `eth_getBalance` tail latency under load, cheaper
  transaction-by-index queries, streamed trace output, and restored state caching for embedded RPC at
  the chain tip (#24795, #24409, #24239, #24347, #24497) — by @AskAlexSharov

### Breaking Changes

- **Batched database syncing is now the default.** This reduces disk-flush pauses. A power loss can
  roll back recent unflushed commits; set `--db.safe.nosync=false` for
  per-commit durability (#24249, #24953) — by @AskAlexSharov, @awskii
- **Caplin QUIC port changes.** The default moves from UDP `4001` in v3.7.1 to UDP `4002`. Update firewall
  and container port mappings, or set `--caplin.discovery.quicport` explicitly (`--sentinel.quic.port`
  for standalone Caplin). New `--caplin.quic.disable` and `--sentinel.quic.disable` flags disable QUIC
  while keeping TCP; discovery still needs its UDP port (#24443) — by @lystopad
- **Upgrade standalone rpcdaemon together with Erigon.** The private ETHBACKEND API is now version 4.2
  (#23777) — by @yperbasis
- **No cleartext HTTP/2 on the RPC port.** The plain HTTP RPC endpoint serves HTTP/1.1; HTTP/2 requires
  TLS (`--https.enabled`). Clients and proxies using HTTP/2 with prior knowledge or an h2c upstream
  must switch to HTTP/1.1 or HTTPS (#24111) — by @AskAlexSharov
- **Nonstandard Engine API methods removed.** The authenticated endpoint no longer exposes
  `engine_start`, `engine_setConsuming`, `engine_setBeaconChainConfig`, `engine_handleNewPayload`,
  `engine_handleForkChoice`, or `engine_sSZRESTHandler`. These methods now return `-32601`; integrations
  must use supported Engine API methods (#24163) — by @lupin012
- **RPC access controls apply more widely.** `--rpc.accessList` now covers WebSocket, IPC, and
  subscriptions; allow lists must name the required subscribe methods. WebSocket and IPC batches obey
  `--rpc.batch.concurrency`. Browser WebSocket origins now follow `--http.corsdomain`, and GraphQL
  follows the HTTP host, CORS, request-size, and concurrency limits. Add your browser origins and
  GraphQL hostname to `--http.corsdomain` and `--http.vhosts`, respectively. Cross-site GET RPC checks
  depend on browser metadata and do not replace network access controls (#24190, #24485, #24487, #24744) — by
  @AskAlexSharov, @Bruce039, @kriss39, @lupin012
- **RPC resource limits.** The default caps are 10,000 live filters and subscriptions across clients,
  and 1,024 subscriptions per WebSocket or IPC connection. Requests above these caps return `-32005`;
  configure `--rpc.subscription.filters.maxsubscriptions` and `--rpc.subscription.limit`, or set either
  to `0` to disable that cap. A shared request-memory budget can also reject large concurrent requests
  with HTTP `503` or close their WebSocket connection (#24734, #24735, #24737) — by @yperbasis
- **Receipt subscriptions group receipts by block.** `eth_subscribe("transactionReceipts")` now batches
  matching receipts from one block into the notification's `result` array. Consumers must process
  every array element instead of assuming one receipt per notification (#24179) — by @AskAlexSharov
- **Pending transaction gas prices.** For pool transactions of types 2, 3, and 4, `gasPrice` now equals
  `maxFeePerGas`. `eth_getTransactionByHash`, `txpool_content`, and `txpool_contentFrom` previously
  reported a projected effective price; full `newPendingTransactions` notifications omitted the field
  (#24099) — by @lupin012
- **`trace_filter` defaults and selection.** Omitted block bounds now mean `latest`; specify
  `fromBlock: "earliest"` for a query starting at genesis. When both address lists are set, the default
  is intersection; use `mode: "union"` for the previous behavior. Block bounds accept numbers or tags;
  use the new `blockHash` field to select one canonical block by hash. Invalid modes, unknown fields,
  reversed ranges, and bounds beyond the head are rejected
  (#24255, #24334, #24341, #24357, #24435, #24706) — by @banteg, @lupin012
- **Tracing uses transaction-like fees and validation.** `trace_call` and `trace_callMany` now follow
  `eth_call` fee handling and the block's gas limit: priced calls charge the sender, while unpriced
  calls run free. `trace_rawTransaction` charges gas and validates the transaction against the latest
  state, including its nonce and balance. A gas limit above `--rpc.gascap` is rejected with `-38026`;
  a cap of `0` disables this limit. Use `trace_replayTransaction` for already-mined transactions.
  Failed trace frames use Parity-style error labels, and reverted contract creation returns
  `{gasUsed, output}` instead of an address and code
  (#24330, #24343, #24328, #24329, #24352, #24356, #24355, #24564) — by @lupin012, @banteg
- **Tracing error codes.** `trace_block` and `trace_replayBlockTransactions` return `-32001` for
  unknown blocks instead of `-32000`. Tracing methods that reject `pending` now return `-32602`
  instead of `-32000`. Unknown trace types and malformed `trace_rawTransaction` input also return
  `-32602` instead of `-32000`. Clients that match these error codes must update
  (#24598, #24345, #24872, #24768) — by @lupin012, @banteg
- **Stricter call inputs.** Call, simulation, and tracing APIs reject differing `data` and `input`
  fields and EIP-1559 fee fields before London. Call and trace methods also reject a `chainId` that
  differs from the node's chain (#24336, #24536, #24414, #24351) — by @banteg, @lupin012
- **Caplin peer limits.** Connections are capped per IPv4 and IPv6 network range to limit peer
  concentration. Operators with many peers in one range can configure
  `--caplin.ip-block-limits.trusted-cidrs` or `--caplin.ip-block-limits.disable`
  (#24815, #24922) — by @lystopad
- **Beacon health checks.** `/eth/v1/node/health` and `/` return HTTP `206` while syncing. Health checks
  that require `200` should accept `206` or use `?syncing_status=200` (#24719) — by @Bruce039
- **RPC connectivity checks.** `net_listening` now returns `true` even when sentries are unreachable.
  Do not use it alone to check peer connectivity (#24773) — by @lupin012

### Added and Changed

#### RPC

- After Amsterdam, `eth_call` and other read-only call simulations can use their full RPC gas
  allowance instead of being capped at `2^24` execution gas. `eth_estimateGas`, `eth_createAccessList`,
  and validated `eth_simulateV1` enforce transaction gas rules instead of producing unusable results
  (#24520) — by @Sahil-4555
- `eth_fillTransaction` builds blob sidecars, computes missing KZG commitments and proofs, and
  validates supplied ones. `txpool_inspect` adds a readable summary of pending and queued non-blob
  transactions (#24335, #24738) — by @lupin012
- The Engine API adds `engine_getInclusionListV1` and its REST-SSZ equivalent to build FOCIL inclusion
  lists from the public mempool (#24693) — by @SoarinSkySagar
- `eth_simulateV1` returns `blockAccessListHash` after Amsterdam and accounts for execution gas and
  state gas separately. Fixes address lost code and ignored empty-storage overrides between simulated
  blocks, and historical state-root replay follows the simulated chain instead of later canonical blocks.
  Simulated blocks advance `slotNumber`, apply `blockOverrides.withdrawals`, and avoid duplicate
  EIP-7708 transfer logs (#24740, #24276, #24749, #24748, #24402) — by @MysticRyuujin, @Sahil-4555
- Tracers report EIP-8037 execution and state gas, including negative state-gas costs when storage is
  cleared (#24240, #24370) — by @taratorio
- `vmTrace` reports only operations that executed, removing synthetic `STOP` instructions and
  operations rejected before execution. Operations that halt exceptionally report `ex: null`
  (#24344) — by @banteg
- `trace_callMany` applies state overrides across the bundle, including full storage replacements and
  moved precompiles. `eth_createAccessList` and `eth_callMany` also honor precompile overrides
  (#24567, #24739) — by @lupin012, @pucedoteth
- `eth_sendRawTransactionSync` finds receipts even when a transaction is mined before its subscription
  becomes active or during a receipt-stream reconnect, avoiding unnecessary timeouts
  (#24134, #24337) — by @lupin012
- `eth_getRawTransactionByHash` returns pending transactions from the pool instead of `null`
  (#24463) — by @0xShadowX
- Log filters with only wildcard topics now receive matching logs instead of silently receiving
  nothing (#24459) — by @FlashWayne
- Requests using `pending`, such as `eth_getBalance`, `eth_estimateGas`, and `eth_callBundle`, now
  use the latest executed block while a node builds a payload, avoiding `block N+1 is not executed`
  errors. RPCs reading committed data also resolve `latest` against the same view, avoiding missing
  results while a newer block awaits commit (#24090) — by @Sahil-4555
- `ots_hasCode` reports code at the end of the requested block, so contracts are visible in their
  deployment block, matching `eth_getCode` (#24223) — by @Sahil-4555
- Block transaction counts remain available when transaction payloads are pruned. Witness and
  Otterscan replay methods check the history they need before attempting execution (#23777) — by @yperbasis

#### Consensus layer and execution

- Caplin fixes Gloas block and payload publication, restores the served head and payload status after
  restarts, and avoids restart stalls caused by incorrect finality handling
  (#24545, #24548, #24628) — by @domiwei
- Caplin validates gossip blocks faster, reducing the delay before new blocks can become the head
  (#24523) — by @lystopad
- Caplin avoids a deadlock when publishing its own block and reduces payload-build delays from a busy
  execution layer or late payload preparation (#25019, #25005, #25043) — by @domiwei, @lystopad
- Validator nodes verify and relay aggregates outside their proposal epochs. Attestation and Payload
  Timeliness Committee (PTC) gossip budgets accommodate expected traffic and vote bursts, preventing
  valid votes from being dropped. Gossip attestations and aggregates received before their block are
  kept in bounded queues for about one slot and retried when the block arrives
  (#25042, #25000, #24981, #24949) — by @lystopad, @domiwei
- Caplin selects the sync committee using the message or contribution slot, preventing valid messages
  from being rejected and peers from being banned at period boundaries (#25067) — by @lystopad
- Caplin fixes gossip timing checks that discarded valid late blocks and sync committee messages near
  slot boundaries. Signature checks for sync committee messages from before a fork use the correct domain
  after the head crosses the fork, avoiding incorrect peer bans (#24489) — by @lystopad
- Caplin accepts SSZ submissions at `POST /eth/v2/validator/aggregate_and_proofs`, restoring aggregate
  publication for Prysm validator clients (#24927) — by @domiwei
- Proposed blocks include locally aggregated attestations and select additional votes by proposer
  reward, with lower memory use. The aggregation pool counts each committee member's vote once
  (#24813, #24566, #24955, #24798) — by @lystopad
- On Gnosis and Chiado, Caplin uses a 1,666 ms pre-Gloas block-timeliness cutoff to determine proposer
  boost, replacing the effective 2,000 ms cutoff (#24875) — by @domiwei
- Standalone Caplin reconstructs pre-Gloas beacon blocks with the matching execution body, preventing
  incorrect block responses and peer bans when serving blocks from competing forks (#25021) — by @domiwei
- Fulu column sidecars use the correct inclusion proof layout, including older columns served from
  disk, avoiding peer rejections and bans. Fulu gossip blocks wait for custody columns before entering
  fork choice (#24512, #24546) — by @domiwei
- Caplin subscribes to persistent attestation subnets and preserves advertised subnet membership
  across fork transitions, improving attestation gossip reliability (#25052) — by @domiwei
- Transient handshake failures no longer ban incoming peers, Status and Goodbye limits recover more
  quickly, and fork advertisements use the correct version at BPO upgrades
  (#24627, #24406) — by @domiwei, @MysticRyuujin
- Gloas block production honors the fee recipient in signed proposer preferences. Caplin refuses
  validator duties on a stale served head and checks selected attestations against the proposal state,
  preventing invalid proposals after reorgs that change committee assignments (#24937, #24829, #24959) — by
  @yperbasis, @lystopad
- Duty responses use the correct dependent root after empty slots, preventing false duty-reorg
  notifications and rejected proposer preferences (#24995) — by @domiwei
- Caplin accepts valid proposer slashings and checks pre-Gloas payload withdrawals before importing
  or signing blocks. Fork choice uses the target checkpoint's committees for attestations in imported
  blocks (#24846, #24803, #24807) — by @domiwei, @yperbasis
- Missing custody columns are fetched within the slot instead of waiting over a minute. Parallel blob
  recovery reduces delays before blocks reach fork choice and execution. Peers returning no columns
  are briefly skipped to avoid repeated empty requests (#24830, #24861, #24996) — by @lystopad, @domiwei
- Parallel execution fixes balance, nonce, and storage handling after account destruction, recreation,
  and reverted calls, preventing wrong state roots and rejection of valid blocks. Amsterdam account
  existence checks remain consistent during parallel execution
  (#24705, #24653, #24654, #24742, #24866, #24701, #25057) — by @chfast, @yperbasis
- On chains with a configured burnt-fee recipient, parallel execution credits both the tip and burnt
  fee when that recipient is also the block beneficiary, preventing wrong state roots (#24879) — by @chfast
- Execution fixes stale commitment reads after reorgs and recovery from invalid blocks. Nodes using
  external consensus clients resume sync after restarts when invalid-header removal left a gap.
  Fork-choice updates preserve safe and finalized hashes even when the head does not move
  (#24731, #24836, #24865, #24032) — by @Sahil-4555, @AskAlexSharov, @awskii, @yperbasis
- Fixes deadlocks and pruning stalls that could stop block execution
  (#24591) — by @taratorio
- A rejected transaction replacement no longer removes the original transaction from the pool,
  including during reorg recovery (#24534) — by @Bruce039

#### Operations

- Caplin validator nodes subscribed to many attestation subnets may use more CPU because they now
  verify attestations previously dropped by the gossip limit. Allow CPU headroom for this additional
  work, especially with `--caplin.subscribe-all-topics` (#25000) — by @domiwei
- The default RPC block cache limit grows to 512 MiB, from 160 MiB for embedded RPC and remote
  rpcdaemon, or 32 MiB for rpcdaemon with `--datadir`. Set `RPC_BLOCK_CACHE` to adjust the memory budget
  (#24120) — by @AskAlexSharov
- Memory sizing honors cgroup v1 limits in hybrid cgroup setups instead of sizing caches from host RAM
  (#24885) — by @AskAlexSharov
- An empty `seg rm-state-snapshots --step=N+` range no longer selects every state snapshot for deletion,
  including when `N` is the latest available step (#24796) — by @joxerx
- Gnosis and Chiado retain and serve data columns for 16,384 epochs, about 15 days, instead of 4,096
  epochs. Operators should allow for roughly four times the column storage. Leave
  `--caplin.columns-keep-slots` at `0` to follow this window; an explicit value overrides pruning
  retention and may delete columns the node still needs to serve (#24720) — by @Bruce039

### Security

- Network decoders allocate buffers as data arrives and reject impossible compressed sizes. Tighter
  bounds on peer queues, transaction packets, and Caplin gossip control messages reduce memory
  exhaustion risks from hostile traffic (#24374, #24649, #24648, #24392, #24508, #24616) — by
  @yperbasis, @AskAlexSharov
- RPC rejects oversized transactions before decoding. Caplin bounds SSZ committee vectors and
  rejects invalid validator and slashing indices, preventing excessive allocations and panics.
  Invalid block access list indices are rejected before execution. The Engine API rejects null
  withdrawal entries before hashing or building blocks
  (#24315, #24614, #24615, #24771, #24908, #24650) — by @yperbasis, @domiwei
- Caplin verifies signatures before forwarding attestations, aggregates, voluntary exits, and
  BLS-to-execution changes. Attestations and aggregates use the correct fork's signing domain and
  gossip topic, preventing invalid relays and rejection of valid messages near upgrades
  (#24629, #24544) — by @domiwei
- A peer sending a blob transaction with a bad KZG proof no longer causes valid transactions from
  other peers in the same batch to be dropped
  (#24535) — by @FlashWayne, @yperbasis

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.7.1...v3.8.0

---

# Erigon v3.7.1 — Velvet Vibrissae — 2026-10-02

v3.7.1 makes **Caplin ready for Glamsterdam on Sepolia**. Upgrade Sepolia nodes before **6 October 2026, 13:53:36 UTC** (epoch `353024`). This bugfix release is recommended for all users; no re-sync is required from 3.7.0. Operators using custom graffiti or non-default Caplin ports should review the breaking changes below.

**Breaking Changes**

- cl/beacon: prefix custom graffiti with EL+CL client identification by default (#24394) by @lystopad — leaves 19 bytes for custom text, or 25 while the EL version is unavailable; longer text is truncated. Set `--beacon.api.preserve-graffiti` to keep the full 32 bytes for custom graffiti. Short hex values are right-padded with and without `--beacon.api.preserve-graffiti`.
- cl/p2p: add QUIC v1 with TCP fallback (#24413) by @domiwei — QUIC defaults to UDP `4001`; allow this port through your firewall, or the port configured by `--caplin.discovery.quicport` (`--sentinel.quic.port` for standalone Sentinel). Discovery still defaults to UDP `4000`. If you use `--caplin.discovery.port=4001`, set a different QUIC port before upgrading: conflicting discovery and QUIC UDP binds now prevent Caplin from starting. Fixes #23398.

**Bugfixes**

- cl, execution: prepare Caplin for Glamsterdam on Sepolia (#24386, #24399, #24421, #24441, #24458, #24474, #24484) by @domiwei, @yperbasis, @MysticRyuujin, @Bruce039 — aligns Gloas consensus and APIs with `consensus-specs` v1.7.0-beta.2, corrects Payload Timeliness Committee (PTC) duties and fork-epoch advertising, and preserves slot numbers and block access lists in locally built payloads. Sets the payload deadline to 50% of the slot (6 seconds on Sepolia) and schedules Sepolia's default 200M gas-limit target. Retries retained parent payloads without an EL verdict during sync within the running process.
- execution: release block-builder state after a payload is built (#24478) by @taratorio — cached results kept transaction read sets and contract bytecode alive, causing out-of-memory failures under heavy code-access workloads.
- cl/beacon: publish request blobs on nodes that did not produce the block (#24471) by @lystopad — fixes `500 missing blob bundle` when validators publish pre-Gloas blocks to multiple beacon nodes. Fixes #23112.
- execution/engineapi: wait longer for a busy execution module before dropping a payload build (#24396) by @lystopad — external consensus clients now get up to 6 seconds, or one slot on chains with shorter slots, instead of 500 ms. This avoids missed proposals during background flush and commit. Fixes #24371.
- db/datadir/reset: reject `erigon snapshots reset --local=false` when it would mix referenced commitment and state files from different builds (#24401) by @lystopad — checks run before any deletion; `--allow-mixed-state` overrides the guard.

**Security**

- cl/beacon, cl/phase1/network/services: prevent unvalidated sync-committee messages from reaching gossip (#24368, #24384) by @lystopad — messages outside the allowed slot window are no longer published, cache hits check the block root and signature, and already-published retries are suppressed. Together these changes fix #24305.

**Improvements**

- cl/beacon: publish sync-committee messages in the background (#24368) by @lystopad — removes gossip latency from Beacon API responses and reports queue-admission failures to callers.
- cl/antiquary: compress blob snapshot backlogs with multiple workers (#24338) by @lystopad — speeds up archive-node catch-up while keeping one worker at the tip.

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.7.0...v3.7.1

---

# Erigon v3.7.0 — Velvet Vibrissae — 2026-09-25

Erigon 3.7.0 is headlined by **parallel commitment enabled by default**, **broad RPC performance improvements**,
**persisted receipts by default**, and **Glamsterdam on Sepolia**. It also improves Caplin validator reliability,
recovery during non-finality, and RPC correctness at the chain tip and on pruned nodes.

### Highlights

- **Parallel commitment, on by default.** State-root computation now uses multiple cores, with work shared across both
  account and storage tries. Use `--experimental.parallel-commitment=false` to select sequential commitment
  (#23831, #23972; closes #21137) — by @awskii
- **Broad RPC performance improvements.** Faster `eth_getLogs`, `eth_feeHistory`, and `eth_getProof`, plus lower CPU and
  memory costs for block and receipt responses. Faster JSON encoding and less copying reduce memory pressure for large
  HTTP and IPC batches (#23975, #24013, #24034, #23943, #23969, #23960) — by @AskAlexSharov
- **Persisted receipts enabled by default.** New datadirs retain receipts so receipt and log queries can avoid block
  re-execution within the retention window. This trades more disk space for lower RPC latency; existing datadirs keep
  their stored setting (#23774) — by @AskAlexSharov
- **Glamsterdam on Sepolia.** Upgrade Sepolia nodes before **6 October 2026, 13:53:36 UTC**. The release schedules
  Amsterdam in the execution layer and Gloas in Caplin at epoch `353024` ([#24246](https://github.com/erigontech/erigon/pull/24246))
  — by @yperbasis. BAL-driven parallel execution also avoids unnecessary transaction retries on Glamsterdam networks
  (#22190) — by @taratorio

### Breaking Changes

- **Receipt storage defaults change for fresh datadirs.** To retain the previous disk-saving default, set
  `--prune.include-receipts=false` when creating the datadir. Receipt retention follows state-history retention unless
  `--prune.receipts.distance` is set; archive operators should budget for the additional receipt history. Changing the
  receipt enable/disable setting of an existing datadir requires a fresh datadir (#23774) — by @AskAlexSharov
- **amd64 releases require x86-64-v2.** Docker images and tarballs now require CPU features including SSE4.2 and POPCNT.
  The separate `linux/amd64/v2` Docker platform and `amd64v2` tarball are removed; use the standard amd64 artifacts.
  Source builds require Go 1.26 or newer (#23877, #23735) — by @AskAlexSharov
- **Polygon removal.** Polygon chain names, datadirs, and `--bor.*` / `--polygon.*` flags are no longer accepted; use
  [0xPolygon/erigon](https://github.com/0xPolygon/erigon). Support ended in 3.1 (#23492, #23497, #23537) — by @awskii, @taratorio
- **Removed startup flags.** Remove `--fcu.background.commit` and `--experimental.streaming-commitment` from startup
  arguments; these flags now prevent startup (#23051, #23191) — by @AskAlexSharov, @awskii
- **Required JSON-RPC arguments cannot be `null`.** A `null` required positional argument now returns `-32602` instead
  of silently becoming a zero value, matching geth (#23668) — by @lupin012
- **Caplin restart migration.** On upgrade, nodes with `--caplin.checkpoint-sync.disable` must re-sync Caplin from genesis
  unless a locally saved finalized state exists; the old head-state snapshot is no longer used. Allow checkpoint sync
  during the upgrade to avoid this replay (#22746) — by @awskii
- **Polling log filters follow historical-query semantics.** `eth_getFilterLogs` queries the filter's stored criteria
  without draining `eth_getFilterChanges` or renewing the filter lifetime. It enforces `--rpc.blockrange.limit`,
  `--rpc.logs.maxresults`, and `--rpc.logs.querylimit`. Log filters and subscriptions reject more than four topic
  positions, or criteria exceeding configured `--rpc.subscription.filters.maxaddresses` /
  `--rpc.subscription.filters.maxtopics`, with `-32602`; those two limits still default to unlimited (#23296) — by @taratorio
- **Log JSON compatibility.** `erigon_getLogs` and `erigon_getLatestLogs` rename `timestamp` to `blockTimestamp`.
  `callTracer` with `withLog` now uses block-wide log indices for transaction and block traces, and bundle-wide indices
  for `debug_traceCallMany`. Update consumers of the old field or transaction-local indices (#23337, #23797) — by
  @Sahil-4555, @lupin012
- **Pending-state requests are rejected where matching state is unavailable.** This affects `eth_call`,
  `eth_createAccessList`, `eth_simulateV1`, proofs, witnesses, tracing, and GraphQL `call`. Use `latest` or an explicit
  canonical block for these requests (#22533) — by @yperbasis
- **Call validation respects fork activation.** Call and simulation endpoints reject access lists before Berlin and
  blob hashes before Cancun; `eth_createAccessList` also rejects pre-Berlin blocks (#23700) — by @Sahil-4555
- **EIP-7702 transaction-pool limits.** Delegated senders may have only one in-flight transaction and cannot submit
  nonce-gapped transactions. Same-nonce replacement remains supported (#23294) — by @yperbasis

### Added and Changed

#### RPC

- Logs returned by `erigon_getLogsByHash`, `eth_getFilterChanges`, and `eth_subscribe("logs")` now include
  `blockTimestamp`, matching `eth_getLogs` (#23935, #23296) — by @lupin012, @taratorio
- `eth_subscribe("syncing")` reports sync-state changes over WebSocket. Both it and `eth_syncing` now show snapshot
  download progress instead of remaining at block zero throughout the download (#22570, #22716) — by @lupin012
- Minimal nodes can serve recent `debug_executionWitness` results without commitment history using
  `--witness.cache.blocks` and `--witness.cache.head-capture`; `--witness.cache.maxmb` bounds cache memory.
  `debug_subscribe("executionWitnesses")` pushes newly built witnesses. These features require embedded RPC; head-capture
  serves cached blocks only, and the cache starts empty after a restart (#22384, #22663, #22407) — by @awskii
- `eth_getHeaderByHash` and `eth_getHeaderByNumber` provide header-only queries in the `eth` namespace
  (#23717) — by @MysticRyuujin
- State selection fixes prevent traces and fee queries from mixing committed and newly published blocks. Historical
  account and storage reads now use the end of the requested block, fixing incorrect values and inconsistent storage
  proofs around system-contract updates (#22533, #22987, #24056) — by @yperbasis, @lupin012, @AskAlexSharov
- Receipt, log, block, trace, and witness queries check the retention windows of the data they need. Pruned nodes can
  serve retained blocks and receipts without unnecessary state-history requirements, while requests for unavailable
  history fail explicitly (#23322, #23760, #23996) — by @lupin012
- `trace_callMany` preserves earlier simulated calls' state regardless of the requested trace types and no longer reads
  changes from the next real block. `eth_estimateGas` applies state overrides to balance and code checks as well as
  execution (#23121, #23951, #23655) — by @lupin012
- Blob-fee handling now matches geth: `eth_estimateGas` reserves funds for blobs before calculating the gas allowance,
  and `eth_call` does not charge the chain's blob base fee when blob fields are supplied without a nonzero blob fee cap
  (#23949) — by @lupin012
- `callTracer` omits `to` for failed `CREATE` and `CREATE2` calls instead of returning the zero address, matching geth
  (#23765) — by @AskAlexSharov
- HTTP responses support negotiated Zstandard compression. Fully buffered gzip responses use less CPU at the cost of
  slightly larger bodies (#23482, #22882) — by @AskAlexSharov, @lupin012

#### Consensus layer and execution

- Reorgs can exceed the normal depth limit during non-finality. Changesets and block access lists are retained, and
  snapshot retirement waits for finality, preserving the data needed to recover (#23612) — by @taratorio
- Caplin resumes from a suitable locally saved finalized state on restart, avoiding an unnecessary remote checkpoint
  download and execution-history backfill. `--caplin.resume-max-staleness-epochs` limits the state's age, capped by the
  chain's sidecar-retention window (#22746) — by @awskii
- Caplin no longer blocks state-backed validator duties during a head-state copy, reducing missed sync-committee duties
  under load. Proposed blocks now include eligible BLS-to-execution withdrawal-credential changes
  (#24199, #22827) — by @lystopad, @awskii
- Blob-history backfill works with small peer sets, repairs gaps at snapshot boundaries, and only records complete,
  verified recoveries. Blob pruning now respects each chain's configured serving window, so it no longer discards
  sidecars that backfill is trying to restore (#23138, #24191; backport of #24044) — by @domiwei
- On Glamsterdam networks, `--caplin.builder.allow-private-urls` allows validator-configured builder URLs to resolve to
  private or loopback addresses (#23548) — by @domiwei
- A slow transaction-pool gRPC subscriber can no longer block transaction gossip to peers
  (#23730) — by @Sahil-4555

#### Operations

- Unless explicitly configured, Go's soft memory limit (`GOMEMLIMIT`) defaults to 80% of RAM or the container memory
  limit, whichever is lower. Code caches enforce their byte budget even with large contracts, reducing out-of-memory failures
  (#23757, #23790) — by @AskAlexSharov
- Bloated MDBX databases are compacted automatically at startup when reclaimable space is at least 10 GB and exceeds
  four times the live data. `erigon db compact --datadir=<path>` provides manual compaction while the node is stopped
  (#23956, #23677) — by @AskAlexSharov
- Embedded RPC supports HTTPS through `--https.enabled`, `--https.cert`, and `--https.key`, plus IPC through
  `--socket.enabled`. Use `--http.url`, `--https.url`, and `--socket.url` to select TCP or Unix-socket endpoints
  (#23108) — by @lupin012

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.6.1...v3.7.0

---

# Erigon v3.6.1 — Upstream Underbelly — 2026-09-09

v3.6.1 is a bugfix and security release recommended for all users. It fixes a downloader regression that could silently replace a valid local snapshot (#23859), a peer-ban bypass that let a banned Caplin peer reconnect immediately (#23866), an index-build defect that could leave stale bits in a `recsplit` index after a salt-collision retry (#23858), and bumps `google.golang.org/grpc` for two HIGH-severity CVEs (#23888). It is a drop-in upgrade from 3.6.0 — no re-sync required.

**Bugfixes**

- db/downloader: keep local snapshot data once the initial download is complete (#23859) by @AskAlexSharov — a locally-differing `.seg` that no longer matched its `.torrent` was silently replaced even after `preverified.toml` existed; it is now kept and registered for seeding, with a warn-level log when a mismatched file is still replaced. Fixes #21522.
- cl/sentinel: honour the peer ban on inbound connections (#23866) by @lystopad — `BanStatus` was only consulted on outbound dials, so a peer already three-strike banned still received a fresh handshake on every inbound reconnect; one Gnosis archive node logged 13,827 failed handshakes against 1,638 banned peers in ninety minutes. Fixes #23605.
- db/recsplit: reset the Golomb-Rice encoder, Elias-Fano structure, and existence filter on `ResetNextSalt` (#23858) by @AskAlexSharov — retrying an index build after a salt collision left the failed attempt's encoded bits and existence-filter data in place, corrupting the rebuilt index.
- sd: lock `changesetMu` on every `DomainPut`, not only on field reads (#23680) by @AskAlexSharov — the mutex guarded reads of change-set state but not the writes that mutate it, leaving a data race under concurrent commits.
- rpc/jsonrpc: report base-fee sub-pool transactions as pending (#23647) by @lupin012 — transactions parked in the base-fee sub-pool were reported as queued instead of pending, understating the pending count seen by clients and tooling.
- cl/beacon: report a syncing node as 503, not 500 (#23608) by @lystopad — the committee-subscription and duties endpoints answered `500 Internal Server Error` while starting up or catching up, where beacon-APIs specifies `503 CurrentlySyncing`; alerting on 500s no longer fires on ordinary startup or resync.
- cl: seed the ENR custody group count instead of an empty entry (#23591) by @lystopad — nodes advertised an empty PeerDAS custody-group-count ENR entry, making them unselectable as custody peers by counterparties that filter on it.

**Security**

- p2p/discover: require a proven bond before accepting a PING endpoint statement (#23639) by @yperbasis — an unbonded PING could feed an arbitrary claimed address into a node's local endpoint predictor; a statement is now only accepted once a recent PONG has proven return reachability.
- build: bump `google.golang.org/grpc` to v1.83.2 (#23888) by @lystopad — CVE-2026-84304: fragmented HTTP/2 DATA frames were each stored as a separate `recvMsg`, letting an unauthenticated peer exhaust heap memory with many one-byte frames across concurrent streams. CVE-2026-84445: an xDS gRPC server panicked on a request missing both `:authority` and `Host`; not reachable in Erigon, which never calls `xds.NewGRPCServer()`. `main` already carries v1.83.2 (#23267) and needs no code change, only this note.

**Improvements**

- cl, cmd/utils: derive the data-column retention window from the chain config instead of a hardcoded constant, guarding the derivation against zero and overflow inputs (#23851, #23863) by @lystopad — mainnet retention grows from 131072 to 131104 slots (one extra epoch of alignment slack); Gnosis and Chiado drop from 131072 to 65552.

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.6.0...v3.6.1

---

# Erigon v3.6.0 — Upstream Underbelly — 2026-08-24

Erigon 3.6.0 is headlined by **more reliable Caplin block production**, **pruned nodes reclaiming old snapshots**, and
**plain commitment snapshots**, with leaner state access and maintenance throughout. Most 3.5 users can upgrade without
re-syncing. To benefit immediately from the new plain commitment format, existing users should install 3.6, then run
`erigon seg reset --datadir=<path>` before starting the node; the next start will re-sync using the new snapshots. Datadirs
created with Erigon 3.3 or earlier that have not already been rebased must use this reset path or run
`erigon seg step-rebase --datadir=<path> --new-step-size=390625` before their first normal 3.6 start.

### Highlights

- **More reliable Caplin block production.** Caplin starts payload building before proposer slots and publishes fork
  choice earlier, giving blocks more time to reach attesters (#23437, #23172) — by @lystopad
- **Pruned nodes now reclaim old state snapshots.** State history, indexes, optional commitment history, and the receipts
  cache are retired once they fall outside their configured windows; fresh syncs also skip optional snapshots outside
  those windows. This fixes unbounded snapshot growth on long-running `minimal` and other pruned nodes (#21306, #22123,
  #21200, #22243, #22349) — by @AskAlexSharov, @JkLondon
- **Plain commitment snapshots.** New commitment files store values directly by default, speeding state reads and merges
  at the cost of larger files. Existing referenced files remain readable and convert lazily during merges; the offline
  `integration commitment convert` command provides an explicit migration path (#14809, #21452, #21376, #21933) — by
  @awskii, @AskAlexSharov
- **Faster state access and snapshot maintenance.** Sharded LRU state, code, and commitment caches replace whole-cache
  resets; compression during state-snapshot merges is 2–3× faster, dictionary-building merges are about 1.5× faster,
  and the mainnet `.bt` pivot cache uses roughly one quarter of its previous heap (#21386, #21982, #22154, #21625,
  #22050, #21875) — by @mh0lt, @yperbasis, @sudeepdino008, @AskAlexSharov

### Breaking Changes

- **Downgrading after 3.6 writes new snapshot files is unsupported.** New 3.6 snapshot and accessor formats are
  incompatible with Erigon 3.5. Back up the datadir before upgrading if rollback is required (#21452, #21376, #21778).
- **Historical receipts are off by default on fresh datadirs in every prune mode.** Existing datadirs keep their stored
  enable/disable setting. Without the cache, receipt and log RPCs re-execute within the state-history window at higher
  latency. Blocks-mode operators who need receipts and logs back to genesis must use
  `--prune.include-receipts --prune.receipts.distance=keep-all` (#22296, #22349) — by @yperbasis, @AskAlexSharov
- **Idle polling filters expire after five minutes.** Clients using `eth_newFilter`, `eth_newBlockFilter`, or
  `eth_newPendingTransactionFilter` must poll within the timeout or recreate the filter. Configure
  `--rpc.subscription.filters.timeout`, or set it to `0` to disable eviction. New `subscriptions_active` and
  `subscriptions_*_total` metrics track the filter lifecycle (#22261) — by @onelapahead
- **JSON-RPC compatibility changes.** Quoted decimal block numbers such as `"3"` are rejected; use `"0x3"`, a bare
  integer, or a named tag. Streaming trace errors no longer include `result: null` alongside `error` (#21985, #21922) —
  by @lupin012

### Added and Changed

#### RPC

- With `--prune.include-commitment-history`, `eth_getWitness` now builds and verifies a lean witness for any block within
  retained history (#22099) — by @awskii
- `eth_fillTransaction` fills missing fields and returns the unsigned raw transaction plus its JSON form, compatible
  with geth; KZG generation from raw blobs is not included (#21870) — by @lupin012
- `eth_getBalance`, `eth_getCode`, `eth_getStorageAt`, `eth_getTransactionCount`, `eth_getProof`, and
  `eth_getStorageValues` now default an omitted block parameter to `latest` (#21586) — by @MysticRyuujin
- `trace_block` and `trace_replayBlockTransactions` can include beacon-withdrawal balance changes through the optional
  `IncludeWithdrawals` trace setting (#21592) — by @lupin012

#### Consensus layer and protocol

- Validation now rejects fork-inconsistent blocks and sidecars, truncated typed transactions, invalid fee relationships,
  and blob wrappers with trailing data (#22920, #23041, #22902, #23297) — by @yperbasis, @chfast
- Default block graffiti now identifies both the execution and consensus clients (#22303) — by @lystopad
- Caplin archive maintenance repairs truncated validator tables, backs off repeatedly failing retirement work, removes
  frozen state rows from its indexing DB for reuse, and stores compact effective balances, cutting the measured per-slot
  copy from about 266 MB to 18 MB (#22385, #22396, #22411, #23408) — by @awskii, @AskAlexSharov, @lystopad
- Caplin advertises its bound ports, skips peers without TCP endpoints, and accepts Chiado libp2p bootstrap nodes
  (#22273, #22271, #23245) — by @MysticRyuujin, @domiwei
- A deadlock in the transaction pool that could wedge block-producing nodes during high load has been resolved (#23360) — by @lystopad
- Glamsterdam devnet-6 support adds EIP-8282 builder execution requests, EIP-2780, EIP-8038, EIP-8246, and the devnet-6
  revisions of EIP-7928/EIP-8037; Caplin tracks the Gloas alpha.11 request format, and BALs can be regenerated throughout
  retained state history, extending beyond the weak-subjectivity period (#22091, #22093, #22053, #22060, #22122,
  #22136, #22161, #21764) — by @domiwei,
  @taratorio. **Devnet/testing only — not scheduled on mainnet or any public testnet.**

#### Operations

- Pruning flags now use readable policies: `--prune.distance` accepts `keep-all`, and `--prune.distance.blocks` accepts
  `keep-post-merge` and `keep-all`. Receipt and commitment-history caches have independent `--prune.*.distance` windows;
  the former receipt flag names remain aliases (#22119, #21200, #22349) — by @yperbasis, @JkLondon, @AskAlexSharov
- Missing E3 accessors are rebuilt automatically on restart. `erigon seg index --rebuild` rebuilds every snapshot
  accessor and index without deleting snapshot data (#22682, #21919) — by @AskAlexSharov, @sudeepdino008
- Commitment preloading no longer stalls when a step budget fills exactly (#23153) — by @lystopad
- The command-line layer now uses `urfave/cli/v3`. Normal flag handling remains compatible, and `--config` now applies
  to subcommands; operators with unusual invocation patterns should smoke-test them (#22130, #22546) — by
  @AskAlexSharov, @yperbasis, @lupin012

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.5.5...v3.6.0

---

# Erigon v3.5.5 — Tidal Tails — 2026-08-12

v3.5.5 is a bugfix and security release recommended for all users, and especially for block proposers and archive-node operators. It fixes a panic on every Fulu blinded-block submission (#23150), a payload frozen before its slot began under an external consensus layer (#23102), and wrong `logIndex` values on archive nodes (#22951). It is a drop-in upgrade from 3.5.4 — no re-sync required.

**Bugfixes**

- cl/beacon: handle an empty Fulu builder response (#23150) by @domiwei — Builder API v2 answers a successful Fulu blinded-block submission with `202 Accepted` and no body, so the builder client returned all-nil and `publishBlindedBlocks` dereferenced the nil payload. The beacon router installs no `middleware.Recoverer`, so the validator client saw only a dropped connection and nothing reached the Erigon log. Fixes #22598.
- execution: build payloads until the slot they are for (#23102) by @lystopad — the builder's time budget ran from when payload attributes arrived rather than from the payload timestamp, so a consensus layer sending attributes well ahead of the slot got a payload frozen before that slot began. The budget now derives from the timestamp, floored at the old value and capped at two slots. Non-proposing nodes and Caplin are unaffected.
- db/state: route receipt-domain reads through the overlay `DomainReader` (#22951) by @Sahil-4555 and @mh0lt — a block admitted through the block overlay read its receipt metadata from the committed tx, where a history miss fell back to `GetLatest` and returned the previous writing block's final log count. The wrong `logIndex` was then cached in the RPC layer. Affected v3.5.1–v3.5.4. Fixes #22106.
- db/state: roll back receipt domains on an in-RAM reorg unwind (#23064) by @MoonBoi9001 — the in-memory unwind path restored a hand-written list of the four state kinds that existed when it was written and never gained the receipt counters added later, so it left the abandoned blocks' values in place. It now walks every state kind, as the disk path does.
- db/downloader: allow seeding caplin state snapshots with a nil global type (#22980) by @lystopad — a node upgraded in place from a recent `release/3.4` build logged `nil ptr after parsing file: caplin/…-NextSyncCommittee.seg` and silently stopped seeding its caplin state snapshots.

**Security**

- build: bump `golang.org/x/text` to v0.39.0 (#23178) by @lystopad — CVE-2026-56852: infinite loop in `unicode/norm` on invalid UTF-8. Reachable from the downloader's HTTP/3 webseed path, and the only advisory here that `govulncheck` reports as called.
- build: bump `golang.org/x/net` to v0.56.0 (#23178) by @lystopad — CVE-2026-46600: panic parsing a malformed SVCB or HTTPS DNS resource record.
- build: bump `github.com/quic-go/webtransport-go` to v0.11.1 (#23178) by @lystopad — CVE-2026-57497: memory exhaustion from unbounded buffering of unknown capsules. Not reachable in Erigon: no WebTransport libp2p transport is registered.
- build: bump `github.com/go-chi/chi/v5` to v5.3.1 (#23178) by @lystopad — CVE-2025-69725 (open redirect in `RedirectSlashes`) plus three `middleware.RealIP` IP-spoofing advisories. Not reachable in Erigon: none of chi's middleware is used.

**Improvements**

- build: revert the `go-eth-kzg` verifier optimization (#23177) by @yperbasis — `release/3.5` pinned `crate-crypto/go-eth-kzg` to an Erigon fork carrying an upstream change that is still an unmerged draft. This restores the released upstream `v1.5.0` while the correctness concerns are investigated.

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.5.4...v3.5.5

---

# Erigon v3.5.4 — Tidal Tails — 2026-07-29

v3.5.4 is a bugfix release recommended for all users, and especially for operators running the RPC daemon with response compression enabled — archive nodes and high-traffic RPC endpoints — where a native-memory leak in the gzip path could grow by ~9-15 GiB/day (#22700). It is a drop-in upgrade from 3.5.3 — no re-sync required.

**Bugfixes**

- node: fix a native (C-allocated) memory leak in the RPC gzip path (#22700) by @AskAlexSharov — the `libdeflate.Compressor` was pooled in a `sync.Pool` whose GC-evicted entries never had `Close()` called, leaking the C context (~9-15 GiB/day on an archive node). Replaced with a bounded channel pool that closes compressors on overflow. Fixes #22672.
- cmd: expand a leading `~/` (or `~\` on Windows) and `$VAR` in `--datadir` for the cobra-based binaries (#22785) by @lystopad — rpcdaemon and the other cobra commands previously used the raw path, so a tilde/env-prefixed `--datadir` was not resolved the way the main erigon binary resolves it. Fixes #14629.

**Improvements**

- build: update `google.golang.org/grpc` to v1.82.1 (#22690) by @AskAlexSharov — brings `release/3.5` in line with `release/3.6` and `main`.

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.5.3...v3.5.4

---

# Erigon v3.5.3 — Tidal Tails — 2026-07-23

v3.5.3 is a bugfix release recommended for all users. It is a drop-in upgrade from 3.5.2 — no re-sync required.

**Bugfixes**

- execution/stagedsync: restore log/receipt notifications for mid-block resumed blocks (#22648) by @lupin012 — backports the notification-completeness half of #22235. After the earlier `ReceiptDomain` fix, both executors still gated `RecentReceipts.Add` on a stale `isPartial`/`startTxIndex==0` flag, so a block resumed mid-block never emitted a correct receipt/log notification over `eth_subscribe("logs"/"newReceipts")`. Both executors now reconstruct the resumed block's prefix receipts and gate on a `receiptsComplete` field.
- rpc: return a JSON-RPC error instead of panicking on a null transaction in the trace path (#22668) by @AskAlexSharov — `trace_transaction` / `trace_filter` could dereference a nil txn when `TxnByIdxInBlock` resolves a txIndex whose body hasn't materialized yet at the chain tip. Fixes #22643.
- rpc: fix the `handleBatch` deadlock (#22459) by @yperbasis — a filtered JSON-RPC batch could wedge on `wg.Wait()` and time the request out. Fixes #22424.
- types: reject legacy transactions wrapped in a typed (EIP-2718) envelope (#22525) by @taratorio.
- types: reject an empty-string element in RLP transaction-list decoding (#22524) by @taratorio.
- cl/phase1/stages: fix `uint64` underflow in the "Downloading Execution History" progress log (#22462) by @lystopad — once the live EL head advanced past the frozen initial progress, the `toprocess` subtraction wrapped to ~2⁶⁴ and produced a garbage ETA. Fixes #22455.
- cl/phase1/stages: guard the "[Caplin] Forward Sync" progress log against slot under/overflow (#22465) by @lystopad — the same unguarded-subtraction / `time.Duration`-overflow pattern on the forward-sync line.

**Improvements**

- rpc: make the `eth_getLogs` per-position address/topic limit configurable via `--rpc.logs.querylimit` (#22477) by @lupin012 — replaces the hardcoded 1000-entry limit; default 1000 preserves current behaviour, 0 = unlimited.
- cl/phase1/stages: route the history-download and forward-sync progress ETAs through the shared, overflow-safe `utils.ETA` helper (#22493, #22512) by @lystopad.

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.5.2...v3.5.3

---

# Erigon v3.5.2 — Tidal Tails — 2026-07-13

v3.5.2 is a bugfix release recommended for all users, and especially for anyone running 3.5.1 — it fixes a sync-halting trie-root regression introduced there (#22399). It is a drop-in upgrade from 3.5.1 — no re-sync required.

**Bugfixes**

- db/state: clear the StateCache on `SharedDomains` unwind below the reorg window (#22402) by @Sahil-4555 — after the v3.5.1 changeset-isolation backport, a block that failed execution within the reorg window did a disk-noop overlay unwind that left dirty, uncommitted writes in the state cache; on the next run execution read those stale values instead of the database, producing a deterministic trie-root mismatch that halted sync. Closes #22399.
- rpc, node: fix the nil-pointer panic in the gzip batch flush race (#22383) by @lupin012 — a gzipped JSON-RPC batch with two or more streamable methods invoked the shared gzip-streaming flush hook concurrently from per-call goroutines; `gzipResponseWriter.Flush` is not concurrency-safe, so the calls raced on the underlying gzip writer and could dereference a nil flate compressor, crashing the node. Closes #22334.

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.5.1...v3.5.2

---

# Erigon v3.5.1 — Tidal Tails — 2026-07-10

v3.5.1 is a bugfix release recommended for all users. It is a drop-in upgrade from 3.5.0 — no re-sync required.

**Bugfixes**

- execution/stagedsync: fix parallel-execution commitment consistency at step boundaries (#22111, #22135, #22147, #22094) by @awskii, @sudeepdino008 — a block straddling a step boundary left that step's commitment inconsistent with the account/storage/code domains, so published snapshots could mis-serve state-read RPCs (`eth_getProof`, `debug_executionWitness`) and, on a later run, wedge the Execution stage in a zero-progress loop with nothing logged. Closes #21992, #22101.
- execution/stagedsync: fix log index reset and missing WebSocket notifications in parallel execution (#22155) by @Sahil-4555 — restores `logs` / `newHeads` subscription notifications and correct log indexing when executing in parallel.
- execution/stagedsync: fix pruning in `stage_custom_trace` (#22052) by @sudeepdino008 — regenerated domains were never pruned and accumulated unbounded in the DB. Closes #22013.
- cl/persistence: fix caplin historical state reconstruction loop at the Bellatrix transition (#22370) by @Sahil-4555 — a Caplin node could stop advancing at the Merge (Bellatrix) slot; pre-Merge blocks carry an all-zero execution payload header, and reconstruction now detects the zero block hash and skips the EL transaction lookup. Closes #22337.
- cl/phase1/forkchoice: replace latestMessagesStore interning with a flat per-validator slice (#22355) by @lystopad — the prune scan walked the whole message map on every update and stalled `GetHead` past the attestation deadline. Closes #22351.
- cl/antiquary: commit reconstructed state in bounded batches (#22348) by @awskii — committing up to 30 minutes of replayed beacon state in a single MDBX transaction could overflow libmdbx and crash on large (100+ GB) archive databases.
- cl: bound caplin archive blob-column backfill so it can't wedge on Fulu (#22318) by @awskii — prevents an archive node from getting stuck while backfilling blob (data-column) sidecars.
- cl, db/snapshotsync: caplin snapshot correctness — don't freeze empty block/state roots (#22323) and remove overlapping state snapshots on retire (#22317) by @awskii.
- cl: allow boundary attestations while head state lags (#22251) by @domiwei — fixes attestation validation at epoch boundaries when the wall-clock slot has advanced but the head state briefly lags behind.
- rpc/jsonrpc: gate `debug_executionWitness` on `keys[]` completeness and keep preimages for in-block-deleted accounts (#22320) by @awskii — avoids returning an incomplete witness.
- rpc: remove the state-history check from block-data-only endpoints (#22073) by @Sahil-4555 — endpoints that only need block data no longer error on nodes pruned below the requested block's state history.
- cmd/utils: allow snapshot reset on upgraded datadirs by restricting the table config (#22291) by @Sahil-4555 — snapshot reset failed to resolve the chain name on upgraded datadirs. Closes #22275.

**Improvements**

- execution: disable gzip compression for the Engine API (#22369) by @taratorio — removes compression overhead on `engine_*` responses, lowering `engine_getPayload` / `getBlobs` latency.
- p2p: re-resolve the STUN external IP at runtime (#22188) by @lystopad — with `--nat=stun`, a node whose public IP changes while running now re-resolves and re-advertises it instead of keeping the stale startup value.
- db/version: relax the minor-version check in `Supports` (#22205) by @sudeepdino008 — a newer, backward-readable minor version within a supported major is now accepted, so the binary won't refuse newer minor-versioned files.

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.5.0...v3.5.1

---

# Erigon v3.5.0 — Tidal Tails — 2026-06-26

Erigon 3.5.0 is a major release headlined by **parallel block execution becoming the default** and **initial support for Ethereum's upcoming Glamsterdam hardfork**. It is a drop-in upgrade for 3.4.x users — no re-sync required; existing datadirs upgrade their prune configuration automatically (see Breaking Changes).

### Key Features

- **Parallel block execution, on by default.** Erigon now executes EVM transactions across multiple cores by default, using the Block-STM (software transactional memory) design pioneered by Aptos: transactions run optimistically in parallel and are re-validated against a multi-version state, re-executing only on conflict (#21591 by @mh0lt, closes #17630). Revert to serial with `EXEC3_PARALLEL=false` or `--exec.serial`.
- **Glamsterdam devnet support.** Initial implementation of Ethereum's next hardfork: Block-Level Access Lists (EIP-7928), enshrined Proposer-Builder Separation / "Gloas" (EIP-7732) in Caplin, gas repricings (EIP-8037, EIP-7976, EIP-7981), larger contracts (EIP-7954), transfer logs (EIP-7708), and the `eth/71` Block Access List wire protocol (EIP-8159). **Devnet/testing only — not scheduled on mainnet or any public testnet.**
- **`debug_executionWitness`.** Stateless execution-witness generation (EIP-7928/8025) with reth-compatible output, for zkEVM and stateless clients (#20205 by @antonis19, #21629 by @awskii).
- **More aggressive history pruning by default.** `--prune.mode=full` now follows the EIP-8252 reorg-retention window (~36 days / 262,144 blocks) — see Breaking Changes.
- **GraphQL API revival.** Broad resolver coverage restored — queries, logs, `call`, `sendRawTransaction`, `estimateGas`, `gasPrice`, storage, and EIP-4844 fields.

### Breaking Changes

#### `--prune.mode=full`: EIP-8252 retention window replaces pre-merge history-expiry

Full mode now retains state and block data for the last `262,144` blocks (~36.4 days), matching [EIP-8252](https://github.com/ethereum/EIPs/pull/11601)'s `REORG_RETENTION_WINDOW` ([#21342](https://github.com/erigontech/erigon/pull/21342)). Previously full mode pruned only pre-merge block data ([EIP-4444](https://eips.ethereum.org/EIPS/eip-4444) history-expiry) and kept the last 100,000 blocks of state history.

**What changed:**

| | Before | After |
|---|---|---|
| State history retention | last 100,000 blocks | last 262,144 blocks |
| Block data retention | pre-merge pruned, all post-merge kept (EIP-4444) | last 262,144 blocks |

**Migration:** existing datadirs upgrade automatically and silently. To keep the old "retain all post-merge block data" behavior, set `--prune.distance.blocks=18446744073709551615`.

Note: physical deletion of frozen snapshot files is not implemented yet (see [#21306](https://github.com/erigontech/erigon/issues/21306)), so existing on-disk historical blocks persist for now, though the new cutoff is already recorded at the config level.

_In practice, this means only freshly synced `full` nodes will have a reduced disk footprint._

#### `--prune.mode=blocks`: state history retention bumped to 262,144 blocks

`--prune.mode=blocks` keeps the same shape as before (all block data retained), but its state history retention also bumps from 100,000 to 262,144 blocks. `--prune.mode=minimal` is unchanged — both block and state history retain the 100,000-block window, deliberately sub-EIP-8252 for disk-constrained operators. See [#21342](https://github.com/erigontech/erigon/pull/21342) for details.

---

#### Single p2p listener: `--p2p.allowed-ports` removed, all eth versions multiplex on `--port`

Erigon now opens a single TCP listener on `--port` (default 30303) carrying every configured eth protocol version, instead of one listener per protocol on 30303/30304/30305. This fixes a discovery-DHT race that left inbound peers stuck at a fraction of `--maxpeers` for multi-protocol deployments: per-protocol ENRs collided under one Node ID, so only one survived in the DHT and peers dialed the wrong listener (#21335).

**What changed:**

| Aspect | Before | After |
|---|---|---|
| Inbound peer ports | `30303`, `30304`, `30305`, … (one per eth version) | `30303` only |
| `--p2p.allowed-ports` flag | Picked one port per protocol from this list | **Removed** — passing it now errors |
| `--maxpeers` semantics | Per-protocol cap; actual ceiling ≈ N × maxpeers | Honest total cap |
| Default `--maxpeers` | `32` | `64` (compensates for the now-honest cap) |
| Enode database directory | `<datadir>/nodes/eth68`, `<datadir>/nodes/eth69`, … | `<datadir>/nodes/eth` |

**Migration:**

- Remove `--p2p.allowed-ports=...` from CLI args / config files; it is no longer recognised.
- Firewall, Kubernetes Service, and monitoring rules that explicitly opened 30304/30305 can drop those entries — only `--port` is bound now.
- If you previously lowered `--maxpeers` because you knew the per-protocol multiplication inflated the real ceiling, raise it back to the target total (the cap is now what the flag says).
- First run after upgrade loses the warm peer cache in `nodes/eth{68,69,…}` — nothing on disk is deleted, the directories are simply no longer read; discovery rebuilds the peer set from bootnodes within a few minutes.

Standalone `sentry` binary (`cmd/sentry`) and `--sentry.api.addr` (remote sentry over gRPC) are unaffected — neither had the bug.

---

#### `debug_trace*` RPC: `enableMemory` / `enableReturnData` replace `disableMemory` / `disableReturnData`

Aligns Erigon with the execution-apis specification ([ethereum/execution-apis#762](https://github.com/ethereum/execution-apis/pull/762)) and Geth behavior.

**What changed:**

| Field | Before (Erigon) | After (Erigon / Geth / Spec) |
|-------|-----------------|------------------------------|
| Memory in trace | `disableMemory` (default: included) | `enableMemory` (default: excluded) |
| Return data in trace | `disableReturnData` (default: included) | `enableReturnData` (default: excluded) |

Both the key and its default changed: `disable*` → `enable*`, and memory and return data are now **excluded** unless explicitly enabled — matching the spec and Geth.

**Migration:** memory and return data are now excluded by default. To include them, add the new opt-in key (omit it to keep the default):

- Memory: `{ "enableMemory": true }`
- Return data: `{ "enableReturnData": true }`

Affected RPC methods: `debug_traceTransaction`, `debug_traceBlockByHash`, `debug_traceBlockByNumber`, `debug_traceCall`.

---

#### Clique PoA consensus engine removed

The legacy Clique proof-of-authority engine has been removed (#20532 by @yperbasis). `--chain=dev` now runs on an embedded proof-of-stake consensus instead of Clique (#20451 by @mh0lt), matching how all live networks operate post-Merge. Networks or tooling that still depended on Clique are no longer supported.

---

#### Silkworm integration removed

The optional Silkworm C++ execution-backend integration and its `--silkworm.*` flags have been removed (#19662 by @canepat). Erigon uses its native Go execution engine exclusively.

---

### Glamsterdam (Devnet Support)

3.5.0 adds an initial implementation of Ethereum's next hardfork — **Glamsterdam** (consensus-layer "Gloas" + execution-layer "Amsterdam") — for devnet testing and validation. **It is not scheduled on mainnet or any public testnet**, and these code paths are inert on production networks until an activation time is configured.

- **EIP-7928 — Block-Level Access Lists (BAL):** records every account and storage slot a block touches, enabling deterministic parallel validation. Full builder, validator, and strict-validation support (#19627, #19656, #20602, #20776), plus the `eth_getBlockAccessList` RPC method (#19929) — by @mh0lt, @yperbasis, @Sahil-4555
- **EIP-7732 — Enshrined Proposer-Builder Separation (ePBS / "Gloas"):** implemented in Caplin — execution-payload envelope, PTC, and builder payments (#18956) — with follow-up audit and fork-choice fixes (#21248, #21228) — by @domiwei
- **Gas repricings:** EIP-8037 State Creation Gas Cost Increase (#19596), EIP-7976 calldata floor cost (#20613), EIP-7981 access-list cost (#20671) — by @taratorio
- **EIP-7954 — Increase Maximum Contract Size** (#19624) — by @yperbasis
- **EIP-7843 — slot-number opcode (`SLOTNUM`)**, wired into Caplin block production and `engine_forkchoiceUpdatedV4` (#20175) — by @yperbasis
- **Networking:** `eth/71` Block Access List exchange (EIP-8159, #20793, #20794, #20795) — by @mh0lt

### Added

#### RPC

- `debug_executionWitness`: generate stateless execution witnesses (EIP-7928/8025), with `legacy` and `canonical` output modes — the `legacy` format is reth-compatible — for zkEVM and stateless clients (#20205, #21371, #21518, #21629) — by @antonis19, @lupin012, @awskii
- `eth_capabilities`: report the set of supported RPC methods (#20951) — by @lupin012
- `debug_setHead`: rewind the chain head (#19577) — by @canepat
- **GraphQL** substantially revived — transaction, logs, `call`, `sendRawTransaction`, `estimateGas`, `gasPrice`, and storage resolvers, plus EIP-4844 fields (#20389, #20916, #21219, #21379, #21060) — by @lupin012
- `testing_` namespace exposed via `--http.api` for engine/spec test harnesses (#20482) — by @lupin012
- `eth_simulateV1`: per-call gas and result limits (#20232) — by @Sahil-4555

#### CLI & Operations

- `--exec.no-prune` (disable all DB pruning), `--exec.serial` (force single-threaded execution), and `--exec.*` executor-tuning flags (#20915, #20853, #20797) — by @mh0lt
- `seg du` (snapshot disk-usage analysis, #20104) and `seg rm-blocks` (remove latest block snapshots, #20554) — by @awskii, @sudeepdino008

### Changed

#### RPC

- WebSocket transport rewritten on `coder/websocket`, with overload protection, clean close frames, and bounded write timeouts (#20097, #20446, #20788, #20923) — by @lystopad, @lupin012, @Sahil-4555
- Admission control: uniform `503` responses under load (#20303); optional response compression via libdeflate (#20665) — by @lupin012
- Geth compatibility: `debug_traceTransaction` index format (#20210), `trace_rawTransaction` (#20448), `debug_accountRange` (#20057), null `v,r,s` for unsigned transactions (#21321) — by @lupin012
- Performance: faster `eth_getLogs` (#20561), `trace_block` (#20182), `eth_gasPrice` (#19678), canonical-hash cache (#19173); `engine_getPayload` ~2.4× and `getBlobs` ~10× faster (#21615, #21606) — by @lupin012, @taratorio
- `trace_*` returns an explicit error when an unsupported custom tracer is supplied (#21544) — by @lupin012

#### Networking & P2P

- New `eth/70` wire protocol: partial block receipt lists (EIP-7975, #19755) — by @yperbasis
- All eth protocol versions now multiplex on a single TCP listener (see Breaking Changes, #21335) — by @lystopad
- Peer hygiene / DoS hardening: cap and rate-limit inbound `NewBlockHashes` (#21557), enforce the 4096-hash limit on `NewPooledTransactionHashes` (#20577), drop peers failing blob KZG verification (#21421), and bound fan-out stream buffers (#20783) — by @yperbasis
- Skip chain-specific bootnodes on genesis-hash mismatch (#19807); honour an explicitly empty `--bootnodes` (#20630) — by @yperbasis

#### TxPool

- Proactive dormancy-based eviction of stale queued transactions (#19862) — by @lystopad
- Transaction parsing migrated onto the shared `execution/types` transaction types (#19757); malformed EIP-7702 authorization tuples are now tolerated rather than rejected wholesale (#20809) — by @yperbasis

#### Caplin (Consensus Layer)

- Unified Engine API client for standalone mode (#20035) — by @mh0lt
- Fork-choice and ENR-stability fixes — recovery from a post-Gloas fork-choice stall and a persistent node key for stable ENR across restarts (#21228, #21276) — by @domiwei
- Block production: give the EL builder a build window before stopping it, fixing near-empty proposed blocks (~0–2% gas) on otherwise-healthy validators (#21990) — by @lystopad

#### Storage & Performance

- Off-heap Elias-Fano index building (#20640) and parallel commitment computation (#20805) — by @AskAlexSharov, @mh0lt
- Transient-storage zero-write fast path (#20568) and opcode-scoped intern cache to eliminate duplicate `unique.Make()` (#20552) — by @Sahil-4555, @AskAlexSharov

### Removed

- Clique PoA engine (#20532 by @yperbasis) and Silkworm integration (#19662 by @canepat) — see Breaking Changes.
- Unused `hack` (#20412), `state` (#20420), and `diag` (#21351) helper binaries — by @awskii, @AskAlexSharov

### Security

- `--ethstats` credentials are redacted from the startup command log (#20890) — by @MysticRyuujin
- DoS-resistance limits on inbound P2P message volume (#20577, #21557) and bounded RPC/stream buffers (#20446, #20783) — by @yperbasis, @lupin012

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.4.4...v3.5.0

---

# Erigon v3.4.4 — Splashing Saga — 2026-06-18

v3.4.4 is a bugfix release recommended for all users.

**Bugfixes**

- execution/stagedsync: prune in-RAM overlay when execution unwind is a no-op (#21824, #21847) by @JkLondon  — third fix for the post-reorg `gas used mismatch`.
- caplin: serialize uint64 beacon API fields as JSON strings (#21805) by @BitWonka - Per the beacon-APIs spec, Uint64/Gwei fields must be serialized as JSON strings. Several Caplin response types were emitting them as JSON numbers, breaking spec-compliant clients. Fixes #20562.

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.4.3...v3.4.4

---

# Erigon v3.4.3 — Splashing Saga — 2026-06-02

v3.4.3 is a bugfix release recommended for all users.

**Bugfixes**

- db/state: prune `TemporalMemBatch` overlay entries past the unwind point (#21538) by @JkLondon — second
  fix for the post-reorg `gas used mismatch` / state-leak some users still hit on v3.4.2. After a tip reorg
  a stale read in the in-memory overlay could return a write made *inside* the unwound `txNum` range,
  flipping an `SSTORE` from cold to warm gas pricing. Complements the #21157 diffset fix shipped in v3.4.2.
- rpc: match Geth semantics in `debug_getModifiedAccountsByHash` / `debug_getModifiedAccountsByNumber`
  (#21507) by @lupin012 — corrects the block-range convention (exclusive start), now also reports contracts
  whose storage changed without an account change, and excludes touched-but-unchanged precompiles and
  self-destructed accounts.
- node/cli: register `--rpc.logs.maxresults` in `DefaultFlags` so it takes effect via the CLI (#21389) by
  @lupin012 — the limit was documented in 3.4.0 but never wired into the flag set, so setting it on the
  command line had no effect; it now applies.

**Improvements**

- execution/p2p, execution/engineapi: fail-fast `engine_newPayload` backward download when the gap exceeds
  the reorg limit (#21502) by @yperbasis — when a payload's parent is more than `MaxReorgDepth` blocks from
  the local head, the download short-circuits instead of fetching a header batch every slot, and logs the
  expected gap at INFO instead of WARN. The gap is still closed by the following fork-choice update.

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.4.2...v3.4.3

---

# Erigon v3.4.2 — Splashing Saga — 2026-05-22

v3.4.2 is a bugfix release recommended for all users.

**Bugfixes**

- execution/stagedsync: find diffset by actually-executed hash on unwind (#21157) by @JkLondon — fixes a
  state-leak bug in `unwindExec3` that surfaces as `gas used mismatch` / `Cannot update chain head` after
  a tip reorg whose unwound block deployed a contract via `CREATE`/`CREATE2` to a counterfactual address
  (safe-wallets, EIP-1167 clone factories, ERC-4337 accounts, deterministic deployers). The unwind now
  walks every header at the height to find the diffset of the block actually executed, instead of
  assuming the (already-flipped) canonical hash matches.
- rawdb: ignore invalid receipt cache transaction indexes (#21262) by @Sahil-4555

**Improvements**

- db/state, ethconfig: bound domain merge; add `--erigondb.domain.steps-in-frozen-file` (#21148) by
  @wmitsuda

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.4.1...v3.4.2

---

# Erigon v3.4.1 — Splashing Saga — 2026-05-11

**Bugfixes**

- commitment: segfault fix - caused by branch slice returned by TrieContext.Branch (#21044) by @awskii

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.4.0...v3.4.1

---

# Erigon v3.4.0 — Splashing Saga — 2026-04-28

Erigon 3.4.0 is a major update for node operators and validators, focused on stability, performance, and
efficiency at ChainTip. It is a drop-in upgrade for 3.3.x users — no data migration or re-sync required.

### Key Features

- **Fast restart on ChainTip**: no more blocking indexing or pruning at startup; Caplin doesn't lose its
  download progress.
- **4x smaller Chaindata (~20 GB)**: improves ChainTip speed. Available via re-sync, or by running
  `./build/bin/erigon seg step-rebase --datadir=<your_path> --new-step-size=390625` (takes ~10 seconds).
- **Historical `eth_getProof`**: is no longer experimental. Recommended: 32 GB+ RAM. Re-sync with
  `--prune.include-commitment-history` to apply the latest data fixes.
- **New RPC endpoints**: `trace_rawTransaction`, `eth_getStorageValues`, `admin_addTrustedPeer`,
  `admin_removeTrustedPeer`, flat tracers, `engine_getBlobsV3`.
- **Reduced impact on ChainTip performance**: from RPC, background file merging, pruning, and optional
  heavy flags (`--persist.receipts`, `--prune.include-commitment-history`).

### Breaking Changes

- Minimum Go version: 1.25
- `--rpc.blockrange.limit=1_000` new limit. Maximum block range (end - begin) allowed for range queries
  over RPC. 0 - means unlimited. Default: 1_000
- `--rpc.logs.maxresults=20_000` new limit. Maximum number of logs returned by eth_getLogs,
  erigon_getLogs, erigon_getLatestLogs. 0 - means unlimited. Default: 20_000
- `--rpc.max.concurrency=0` new limit. Maximum number of concurrent HTTP RPC requests (HTTP admission
  control). 0 = use db.read.concurrency, -1 = unlimited (no admission control). Default: 0
- p2p: switched to `discv5`. `discv4` disabled by default.

### Added

#### RPC Endpoints

- `trace_rawTransaction`: execute and trace a raw signed transaction without broadcasting it (#19524)
- `eth_getStorageValues`: batch fetch of multiple storage slots in a single call (#19442)
- `admin_addTrustedPeer` / `admin_removeTrustedPeer`: manage trusted peers at runtime (#19413)
- Call flat tracers (`trace_call` family): flat trace output format support (#18556)
- `engine_getBlobsV3`: Engine API blob retrieval v3 (#18512)
- `trace_call`: `StateOverrides` precompile support (#18401, #18492)

#### Consensus & Execution

- Fusaka scheduled for Chiado (Gnosis Chain testnet) at slot 21 651 456, epoch 1 353 216, timestamp
  1 773 653 580 (Mon 16 Mar 2026 09:33:00 UTC) (#19682)
- Chiado bootstrap nodes updated to match the Lighthouse built-in Chiado network config (#19693)
- Balancer hard fork for Gnosis Chain mainnet (#18122)
- Amsterdam signer support and BAL non-determinism fix (#19434)
- BAL selfdestruct net-zero fix (#19528)
- Parallel execution fixes for block-access-list (BAL) workloads (#17319)
- execution/vm: EIP-8024 (`SWAPN`, `DUPN`, `EXCHANGE`) opcodes implemented (#18670)
- Pectra requests-hash validation: fix partial block receipt reconstruction when execution resumes from
  a snapshot boundary mid-block — resolves `invalid requests root hash in header` on mainnet re-sync at
  block 24966723 (#20452)

#### Caplin (Consensus Layer)

- Persistent historical download — Caplin now persists and resumes historical beacon block downloads
  across restarts (#18320)
- Discovery v5 enabled by default — `discv5` is now the default peer discovery protocol (#18578)
- cl/p2p, cl/sentinel: fix DISCV5 ENR missing IP when the discovery address is unspecified (#19585)
- Fix missing attestations by using GossipSub for subnet peer coverage (#19523)
- cl/gossip: fix conditions forwarding, ENR lifecycle, and epoch-mismatch — prevents false peer banning,
  reduces log flooding from redundant ENR updates, and guards against stale RANDAO committee
  computation (#20777)
- cl/beacon: add `single_attestation` event topic support (#18142)
- cl/beacon: set `Eth-Consensus-Version` header when versioned (#18377)

### Changed

#### RPC Reliability

- `eth_getBlockReceipts`: limit over-concurrency — prevents latency growth and out-of-memory (OOM) at
  high request rates (#19725)
- `debug_traceCallMany`: fix global `BlockOverrides` and `StateOverrides` not being applied (#19547)
- `debug_traceCall`: fix state and block overrides interaction (#18480)
- `eth_blobBaseFee`: fix incorrect value returned (#18506)
- `eth_getBalance` and others: fix block-not-found error for certain historical queries (#18457)
- Block-hash canonicality check added to APIs that accept a block hash and state (#19356)
- rpc: fix batch limit exceeded error to comply with the JSON-RPC spec (#18260)
- `trace_replayTransaction()`: add stack info for `TLOAD` opcode (#19550)
- `eth_feeHistory`: performance optimisation and pending block support (#19526, #19455)
- `debug_trace*`: zero-alloc memory word encoding in `JsonStreamLogger` — eliminates per-word heap
  allocations and prevents OOM on large block traces (#20754)
- prestateTracer: fix diff mode missing deleted accounts to match geth behaviour (#20775)
- rpc/mcp: fix `tools/call` hanging indefinitely under DB load by switching the SSE context to
  non-blocking read-tx acquire (#20778)

#### TxPool

- Zombie queued transactions: transactions exceeding `MaxNonceGap` are now evicted (#19449)
- txnprovider/shutter: fix premature encrypted txn pool cleanup and peer drops (#18351)
- txpool: cache `pendingBaseFee` for queue comparisons to reduce recomputation (#18341)

#### P2P

- p2p/sentry: fix wrong OR in case statement for `wit` protocol messages (#19580)
- p2p: better handling of RLP errors in `wit` (#19569)
- discv4 disabled by default on mainnet (discv5 preferred) (#18640)

#### Snapshot & Storage

- merge: prioritize Domain merge over History — 2x less disk space required, and less impact to
  ChainTip from history-merge (#19441)
- merge: fix O(n²) InvertedIndex re-merge — eliminates quadratic time complexity during re-merge
  (#19680)
- `SequenceBuilder`: avoids an intermediate Elias-Fano representation during sequence building and
  merge (#19552, #19567)
- Faster startup: state-file index building deferred to reduce restart latency (#19583, #19407)
- Graceful restart in history download: `SpawnStageHistoryDownload` now honours the stage context, so
  Ctrl+C during history download exits promptly instead of waiting for the download to finish (#20766)
- DB integrity checks: time budget added so checks no longer run unbounded (#20714)
- Commitment-history integrity: skip the integrity check when commitment history is disabled (#20835)
- `seg ls`: report dictionary size and memory usage in the output (#20790)
- anacrolix/torrent: fix peerconn panic on bad reads while serving peer requests (#20748)

### Security

- github.com/buger/jsonparser: bump 1.1.1 → 1.1.2 to address CVE-2026-32285 (HIGH, CVSS 7.5 —
  out-of-bounds read) (#20018)

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.3.10...v3.4.0

---

# Erigon v3.3.10 — Rocky Romp — 2026-03-27

This release schedules Fusaka on **Gnosis Chain mainnet** at **Tue 14 April 2026, 12:06:20 UTC** and
thus is **mandatory for all Gnosis users**. It is also recommended for all users in general.

**Changes**

- Schedule Gnosis Fusaka (#20090) by @domiwei
- txpool: fully discard pre-Osaka blob txns in best() (#20120) by @yperbasis
- rpc: auto-convert legacy blob sidecar to v1 cell proofs after Osaka (#20087) by @domiwei
- rpc: add blockRangeLimit param for API works on blocks range (#19614) by @lupin012
- cl: fall back to local head state when remote checkpoint sync fails (#20003) by @domiwei
- cl: fix fork choice block validation and error propagation (#19927) by @domiwei
- cl: re-enable voluntary_exit gossip topic subscription (#19764) by @Giulio2002

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.3.9...v3.3.10

---

# Erigon v3.3.9 — Rocky Romp — 2026-03-09

This release schedules Fusaka on Chiado on **Mon 16 March 2026, 09:33:00 UTC** and thus is mandatory
for all Chiado users.

**Changes**

- fix(txpool): evict zombie queued txns exceeding MaxNonceGap (cherry-pick #19449 → release/3.3)
  (#19591) by @Giulio2002
- cl/sentinel: fix DISCV5 ENR missing IP when discovery address is unspecified (#19647) by @lystopad
- rpc: accept only canonical hash for block receipts (#19649) by @canepat
- Schedule Fusaka for Chiado (#19681) by @yperbasis
- cl: amend Chiado bootstrap nodes (#19692) by @yperbasis

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.3.8...v3.3.9

---

# Erigon v3.3.8 — Rocky Romp — 2026-02-20

**Changes**

- New Chiado boot nodes (cherry-pick #18867) (#19241) by @sudeepdino008
- eth_getLogs: receipts availability check to be aware about `--persist.receipts` and
  `--prune.mode=minimal` (#19226) by @AskAlexSharov
- txnprovider/shutter: fix decryption keys processing when keys do not follow txnIndex order (#18951)
  (#18959) by @taratorio
- execution: fix Chiado re-exec from genesis (#18887) by @yperbasis

**Bugfixes**

- execution/tests: minor fix chainmaker add withdrawals in shanghai (#18886) by @taratorio
- Reduce impact of background merge/compress to ChainTip (#18995) by @AskAlexSharov
- fix(caplin): Fixes for DataColumnSidecar (#18268) (#19003) by @taratorio
- rpc: bound checks in receipts cache V2 and generator (#19046) by @canepat
- execution/execmodule: fix unwinding logic when side forks go back in height (#18993) (#19063) by
  @taratorio
- p2p: fix nil pointer crash with --nodiscover (#19056) by @sudeepdino008
- rpc: add check on latest executed block (#19133) by @canepat
- protect History from events duplication (#19230) by @AskAlexSharov

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.3.7...v3.3.8

---

# Erigon v3.3.7 — Rocky Romp — 2026-01-30

P2P stability. Prune performance.

**Changes**

- prune: remove early-exit based on DirtySpace() (#18787) by @AskAlexSharov
- execution: fix commitment state key txNum when last block tx is at step boundary (#18858) by
  @taratorio
- p2p deadlock fix (#18862) by @Copilot
- Forward compatibility: Fixed index building for v0 snapshot format (#18824) by @eastorski
- Backward compatibility: Add --v5disc alias (#18785) by @anacrolix
- Show the default P2P discovery bools in --help (#18819) by @anacrolix

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.3.4...v3.3.7

---

# Erigon v3.3.4 — Rocky Romp — 2026-01-23

v3.3.4 is a bugfix release recommended for all users.

**Changes**

- Fix for missing rcache at stepBoundary (#18698) by @sudeepdino008
- execution/stagedsync: port --experimental.always-generate-changesets flag for gas repricing
  benchmarks (#18733) by @taratorio
- execution: add --fcu.timeout and --fcu.background.prune flags (#18723) by @taratorio
- Not needed collector erased in prune domains (#18665) by @JkLondon
- Forward compatible snapshots format (#18746) by @eastorski

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.3.3...v3.3.4

---

# Erigon v3.3.3 — Rocky Romp — 2026-01-14

v3.3.3 is a bugfix release recommended for all users.

**Fixes**

- CL: Fix incorrect committee count in process_attestation (#18316) by @domiwei
- CL: Fix for periodic retry of not-ready response (#18376) by @taratorio
- Shutter: fix premature encrypted txn pool cleanup bug and peer drops (#18264) by @taratorio
- Half block exec fix in receipts (#18426, #18505) by @sudeepdino008
- p2p: resolve security vulnerability (#18650) by @yperbasis

**Improvements**

- p2p: Turn on discovery v5 by default (#18639) by @anacrolix

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.3.2...v3.3.3

---

# Erigon v3.3.2 — Rocky Romp — 2025-12-13

Gnosis hardfork support.

**Changes**

- rpc: fix panic on `GetEthV1BeaconBlobs` (#17992) (#18232) by @domiwei
- rpc: fix invalid key error code in `eth_getStorageAt` (#18238) by @canepat
- cl/beacon: add single_attestation event topic support (#18142) (#18277) by @domiwei
- Gnosis Balancer (#18282) by @mh0lt
- bittorrent: torrent excessive wantPeers event fix (#18256) by @anacrolix

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.3.1...v3.3.2

---

# Erigon v3.3.1 — Rocky Romp — 2025-12-07

- We have new Docs and HelpCenter: https://docs.erigon.tech/
- Support of historical `eth_getProof` (https://github.com/erigontech/erigon/issues/12984). It requires
  `--prune.include-commitment-history` flag.

**RPC**

- rpc: fix txpool_content crash: unknown (#18120) by @canepat

**CL**

- Caplin: Simplified peer refreshing (#18123) (#18152) by @domiwei

**TxPool**

- txpool: remove double PopWorst() in pending pool overflow (#18159) by @AskAlexSharov

**Sync**

- Torrent client fixes (#18179) by @anacrolix

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.3.0...v3.3.1

---

# Erigon v3.3.0 — Rocky Romp — 2025-11-27

### Added

- Support of historical `eth_getProof` (https://github.com/erigontech/erigon/issues/12984). It requires
  `--prune.experimental.include-commitment-history` flag.
- Look our new Docs and HelpCenter: https://docs.erigon.tech/

#### RPC Endpoints

- `eth_simulateV1`: Complete implementation of Ethereum simulation API with support for state overrides, blob
  transactions, block overrides, and historical state roots (#15771)
- `eth_createAccessList`: StateOverrides parameter support (#17653)
- Support for `eth_call` with blockOverrides (#17261)
- `trace_filter`: Block tags support (#17238)
- `debug_traceTransaction`: Self-destruct operation validation (EIP 6780) (#17728)

#### Consensus & Execution

- EIP-7928: BlockAccessList type support (#17544)
- EIP-7934: EstimateGas capped by MaxTxnGasLimit in Osaka (#17251)
- EIP-7702 transaction support in `(r *Receipt) decodeTyped` (#17412)
- Rewrite bytecode support for post-Merge blocks (#17770)

#### Caplin (Consensus Layer)

- Get blobs support (Fusaka compatibility) (#17829)

### Changed

#### RPC Improvements

- `eth_getTransactionReceipt`: Pre-Byzantium transaction handling (#17479, #17509)
- `eth_estimateGas`: Improved handling with StateOverrides (#17914, #17295)
- `debug_traceCall`: System contract execution support (#17339)
- Blob transaction and blob base fee override support (#17313)

#### Execution Engine

- Experimental Parallel Exec (#16922)
- MAX_PENDING_PARTIALS_PER_WITHDRAWALS_SWEEP for Gnosis (#17501)
- Reduce goroutines amount produced by BitTorrent library (#17765)
- Up base image to `Go 1.25-trixie` (#17837)

### Removed

- PoW mining was removed in #17813. The `--chain=dev` mode now uses an embedded PoS
  consensus layer (Caplin) with deterministic validators instead of Clique. See
  `docs/DEV_CHAIN.md` for usage.
- Holesky network support removed (#17685)
- eth/67 protocol support removed (#17318)
- SkipAnalysis VM optimization removed (#17217)

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.2.2...v3.3.0

---

# Erigon v3.2.3 — Quirky Quests — 2025-11-25

**Changes**

- Caplin: add getBlobs support (fusaka) (#17840) by @Giulio2002

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.2.2...v3.2.3

---

# Erigon v3.2.2 — Quirky Quests — 2025-11-03

v3.2.2 schedules Fusaka on Ethereum mainnet on December 3, 2025 at 09:49:11pm UTC. Thus it is a mandatory update for all Ethereum mainnet users.

**New features**

- Schedule Fusaka on Ethereum mainnet in #17736 by @yperbasis
- Tool to fetch and recover blobs from a remote beacon API in #17611 by @Giulio2002 

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.2.1...v3.2.2

---

# Erigon v3.2.1 — Quirky Quests — 2025-10-20

v3.2.1 is a bugfix release recommended for all users, especially validators.

**Fixes**

- Fix validators producing bad blocks on Hoodi in #17487 by @mh0lt 
- RPC: fix "insufficient funds for gas * price + value" error in traces retrieval for a specific block (Issues #16909, #17232) in #17523 by @antonis19
- RPC: fix no changes and filter not found in eth_getFilter* (Issue #17246) in #17350 by @canepat
- RPC: debug_traceCall fix avoid to trace sysContract (Issue #17220) in #17360 by @lupin012
- CL: fix initial previous_version in fork_schedule (Issue #17262) in #17331 by @domiwei

**Improvements**

- Ethereum mainnet default block gas limit is raised to 60M in #17321 by @yperbasis
- CL: Allow blob requests after Fusaka in #17500 by @domiwei

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.2.0...v3.2.1

---

# Erigon v3.2.0 — Quirky Quests — 2025-10-02

Erigon 3.2.0 has a complete implementation of [Fusaka](https://eips.ethereum.org/EIPS/eip-7607) and schedules it on the
test nets (#17197):

- Holesky on Wednesday, 1 October 2025 08:48:00 UTC
- Sepolia on Tuesday, 14 October 2025 07:36:00 UTC
- Hoodi on Tuesday, 28 October 2025 18:53:12 UTC

**Fixes**

- Re-org/unwind fixes (#17105, #17165) by @taratorio
- RPC: Fixes to eth_getProof (#16220, #16251, #16564, #16606, #16687) by @awskii
- tracer: fix prestates for EIP7702 transactions (#16497) by @nebojsa94

**Improvements**

- New EL block downloader (#16270, #16673) by @taratorio
- Caplin p2p improvements (#16719, #16995) by @Giulio2002
- EVM: MODEXP precompile performance improvements (#16579, #16583, #16396, #17151) by @chfast & @yperbasis
- execution: more accurate bad block responses (#16994) by @taratorio
- Block builder: improve txpool polling (#16412) by @taratorio
- execution/stagedsync: handle sync loop block limit exhaustion (#16268) by @taratorio
- RPC: Apply batch limit to WebSocket/IPC connections (#16255) by @grandchildrice
- RPC: Estimate gas align to geth (#16397) by @lupin012
- snapshotsync: add support for `--snap.download.to.block` (#16938) by @taratorio

**New features**

- Complete Fusaka implementation (#16183, #16185, #16186, #16187, #16184, #16391, #16401, #16207, #16420, #16428,
  #16494, #16457, #16644, #16928, #16945, #17060, #16989, #17076, #17169) by @taratorio, @yperbasis, @Giulio2002 and
  @domiwei
- Implement eth/69 (#15279, #17186, #17171) by @shohamc1
- RPC: implement new eth_config spec (#16218, #16410) by @taratorio
- RPC: impl admin_RemovePeer (#16292) by @lupin012

**Full Changelog**: https://github.com/erigontech/erigon/compare/v3.1.0...v3.2.0
