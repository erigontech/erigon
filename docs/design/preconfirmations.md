# Pre-confirmations

This note describes how pre-confirmations work in the `cocoon-integration` fork of erigon, which is the prototype
for the [proposal to add them to erigon](preconfirmations-proposal.md). The consensus model cocoon runs on top of
it is in [cocoon-consensus-model.md](cocoon-consensus-model.md).

## Overview

With pre-confirmations, the execution layer executes transactions into the block it is building as soon as they
are ordered, instead of waiting for the block to be sealed. RPC serves that partly built block under the `pending`
tag, so a client can see the effect of its transaction, including logs, well before the block exists. When the
block is sealed, only the block-end work is left to do. When the sealed block comes back through `newPayload`,
erigon takes the state it already has instead of executing the block again.

The feature was built for cocoon, a rollup whose transaction order comes from an external ordering service. In
cocoon that service is Mysticeti, a DAG consensus. Nothing in erigon depends on Mysticeti: the ordering service
talks to erigon through a small interface, and a single sequencer works the same way.

Paths below are relative to the erigon root on `cocoon-integration` unless stated otherwise.

## Background: OP Stack and Flashblocks

The idea comes from the OP Stack, and in particular from Flashblocks.

In the OP Stack, the sequencer's op-node drives its execution client through the Engine API.
`engine_forkchoiceUpdated` with payload attributes starts a block, `engine_getPayload` collects it when it is due,
and `engine_newPayload` imports it. The OP Stack extends the payload attributes with `transactions`, `noTxPool` and
`gasLimit`. L1 deposits are forced into the block as a required prefix of `transactions`, never taken from the
pool.

Flashblocks (Flashbots' rollup-boost and op-rbuilder) keeps that flow at block boundaries. Inside a 2s block, the
builder streams a partial block about every 200ms as a `FlashblocksPayloadV1` message: a `payload_id`, an `index`,
a `base` with the header inputs at index 0, a cumulative `diff` and some `metadata`. Flashblocks-aware RPC nodes
answer `pending` queries from that stream. They cover `eth_getBlockByNumber`, `eth_getBalance`,
`eth_getTransactionCount`, `eth_call`, `eth_estimateGas`, `eth_getTransactionReceipt` and `eth_getLogs`, plus
`newFlashblocks` and `pendingLogs` subscriptions. Base ran Flashblocks until its Denim upgrade in November 2026,
when it moved to 200ms canonical blocks instead.

Our implementation differs in where the work happens. In Flashblocks the builder executes and RPC nodes consume a
stream. In erigon the execution layer of every node that builds executes the rounds itself, in the order an
external service hands them over, and serves `pending` from its own state.

## Terms

- **Pending block**: a block whose transactions are available but which is not canonical yet. It is either
  building (before `newPayload`, on a builder only) or validated (past `newPayload`, waiting for forkchoice).
  In code its state is held in a generation (`preExecGen`): a `SharedDomains` together with the header hash,
  number, a sealed flag, the transactions so far and the notifications waiting to be published. A generation
  lives through both sub-states, until forkchoice retires it. The set of generations is the frontier (`preExecFrontier`).
- **Pending state**: the state after the last pending transaction. It is indicative: it becomes authoritative only
  once the block passes `newPayload` and consensus. The builder manages pending blocks and their state.
- **Round**: one call that executes a batch of newly ordered transactions into the open block. The proposal
  calls this a batch. A round either commits completely or leaves the block unchanged.
- **Seal**: closing the open block. We run the block-end work, compute the commitment and fill in the
  header. No transaction runs a second time.
- **Promote**: what `newPayload` does with a block this node sealed. It adopts the block's pending state for
  validation instead of re-executing the block.
- **Retire**: once forkchoice makes block N canonical, the state of blocks older than N is flushed and
  closed. N's state is kept as the parent of the next block.
- **Abandon / orphan**: drop the open block, for example because its attributes changed, or drop every
  pending block above a height after a reorg.

A transaction passes through several levels of certainty. First it is pre-executed and visible as `pending`.
That can still be undone if the round fails or the block is abandoned. In cocoon it is then committed by the
ordering service, which fixes its position. Then its block is sealed, then made canonical (OP Stack's `unsafe`),
and later safe and finalized. Pre-executed state corresponds to a flashblock in the OP Stack and sits below
`unsafe`. The OP Stack has no equivalent of the ordering commit, because a single sequencer's promise plays that
role.

## Execution

### Keeping pre-executed state apart from validation

The frontier lives in `execution/execmodule/preexec_frontier.go` (`preExecFrontier`, with one `preExecGen` per
block). It is deliberately separate from `ForkValidator`'s `sharedDom`. That slot exists so `newPayload` can
build a candidate fork that forkchoice then merges or throws away. It is cleared on every forkchoice update,
merged when a block becomes canonical, and unwound on reorg, which is the wrong lifecycle for blocks that are
still being built. An earlier version did reuse it, and most of the bugs in this area came from that.

The rule now is that pre-executed state only reaches validation one way: `newPayload` promoting a sealed
block, through `ForkValidator.AdoptPreExecuted`. An unsealed block cannot be promoted, because it has
no block-end output yet.

The operations on generations (`preExecFrontier`):

| Operation | Methods |
|---|---|
| Open on a parent | `Open`; `ParentFor` returns block N−1's live state if its hash matches, otherwise the newest live block below |
| Extend | `CheckUpdate` (prefix match on tx hashes), `RecordTxHashes`, `SetActiveHead` (the header hash changes every round) |
| Seal | `SealActive(oldHash, newHash, number, txs)` re-keys the block to the sealed hash and writes canonical markers into its overlay |
| Retire | `RetireBelow`, `NotifyCommitted`, `CommittedHeight` |
| Abandon / orphan | `Abandon`, `AbandonInProgress`, `DropFrom` |
| Pin for RPC | `PinActive`, `PinAll`; closing a pinned block waits until it is released |
| Look up | `Find`, `Live`, `Owns`, `Gen` (sealed only), `SealedAbove` |

### Rounds

A round is one call to `PreExecuteFlashblock` in `execution/execmodule/flashblock_body.go`:

```go
func (e *ExecModule) PreExecuteFlashblock(ctx context.Context, inputs FlashblockInputs, newTxRLPs [][]byte) (*types.RawBody, common.Hash, ValidationResult, error)
```

`FlashblockInputs` holds the header inputs that do not depend on the body: `Parent`, `Number`, `GasLimit`,
`BaseFee`, `Timestamp`, `PrevRandao`, `FeeRecipient`, `ParentBeaconBlockRoot` and `Withdrawals`. The ordering side
supplies them; the execution side owns the body.

Each round filters the offered transactions against the body so far, using the sender/nonce pairs already seen
and the expected nonces, and appends the ones that pass. It executes them in a child `SharedDomains` of the
block and merges the child back when it is done (`preExecuteLocked` in `preexecute.go`). Because the merge is
the only place the block changes, a round that fails or runs past its deadline leaves the block as it
was. `SetFlashblockAccumulating(true)` stops each round from running block-end. Receipts collect in
`SharedDomains.flashblockReceipts` across rounds (`db/state/execctx/domain_shared.go`). The call returns the
filtered body, its hash and a `ValidationResult` that now also carries the computed root, the receipt count, and
which transactions were kept or dropped.

By default, each sender's transactions are put in nonce order (`orderBySenderNonce`). If the driver implements
`CommitOrderAssembler`, transactions are instead judged strictly in the order they were offered, and a transaction
with a nonce gap is dropped rather than held back (`judgeInCommitOrder`). With several builders this is what makes
them all produce the same body from the same agreed order.

A round takes its own mutex, not the execution module's semaphore. If a round has to touch canonical state, it
tries the semaphore and reports busy if it cannot get it, so it never blocks forkchoice.

### Transaction numbers

The block being built gets real txNums. Its `MaxTxNum` entry lives in the block's overlay and is copied
forward from the parent along the frontier (`copyFrontierChainTables` copies `HeaderCanonical`, `MaxTxNum` and the
tx sequence). Each round starts executing after the transactions already done (`SharedDomains.SetPreExecStart`).
That position is looked up through the block's overlay, not the database, because the block is not in the
database yet. `txnum_span_test.go` checks that every block covers exactly its own transactions in the txNum index.

### Sealing

```go
func (e *ExecModule) SealBlock(ctx context.Context, params *builder.Parameters, forceEmpty bool) (*types.BlockWithReceipts, error)
```

`SealBlock` calls `reconcileForAssembleLocked`, then `assemblePreconfirmed`, which calls
`closePreExecutedLocked`. Accumulation is turned off, and execution picks up at the end of the block.
`ForkValidator.ExecuteInto` runs the block-end work without touching validation state. We then compute the
commitment and take `GasUsed`, `ReceiptHash` and `Bloom` from the receipts we already have. The sealed block is
stored against its parent. Block N+1 is not opened at this point; it opens when its
attributes arrive.

The attributes a block was opened with can be replaced before it is sealed. If nothing is open, we open an empty
block with the new attributes. If only the withdrawals differ, we re-stamp them without executing anything again.
If the timestamp, prevRandao, fee recipient or parent beacon root differ, we abandon the block, reopen it and
replay the body. `forceEmpty` abandons the block and seals an empty one. `ReconcileAttrs` does this as soon as new
attributes arrive, so sealing does not have to.

### Promotion through newPayload

When `newPayload` reaches `ExecModule.ValidateChain`, a block at or below `CommittedHeight` that is already
canonical returns immediately. If the block's height is still being sealed, the call waits. If this node sealed
the block, `AdoptPreExecuted` lends the block's `SharedDomains` to the fork validator as the validating fork
and marks it valid, and the next forkchoice update merges it in the normal way. A block this node did not seal
goes through ordinary validation, which is unchanged.

### Reorgs and abandoned blocks

`AbandonFlashblock` and `AbandonInProgress` drop an unsealed block. `DropFrom` and `orphanFromLocked` drop
every pending block from a given height. `AssembleBlock` re-anchors if asked to build on a parent that
is not the newest pending block. `ReleaseOrphanedPreExec` frees a promoted block that forkchoice did not choose. A
block that an RPC call has pinned is only closed once the call releases it.

### Transaction pool

A pre-executed transaction is not marked as mined. The pool only removes transactions on a canonical
`OnNewBlock`, as before. The execution module separately tells the pool the builder's next nonce for each sender
through `TxPool.OnBuilderNonces`, sourced from `ExecModule.BuilderNonces`. That value only moves forward and is
used to recompute nonce gaps and promote transactions. It never causes a transaction to be discarded, because the
block may still end up different. Notifications produced while pre-executing are kept with the block's state and
published when forkchoice makes it canonical. `PendingHashes(n)` gives an ordering service a feed of transaction
hashes without bodies.

Keeping "pre-executed" out of the pool's mined state was a shortcut. It avoided changing the pool, which assumes a
transaction leaves only when its block is canonical.

### Execution observer

`execution/execobserver` adds `ExecObserver` with `OnTx`, `OnBlockEnd` and `OnCommit`. `TxEvent` carries the
transaction's status, gas, logs, senders and a temporal tx. `OnTx` fires during pre-execution and `OnCommit` at
the forkchoice update. In-process applications use it to react within the block a transaction lands in. It is not
exposed over RPC.

## RPC

`PreconfirmedView` in `rpc/rpchelper/helper.go` is the entry point for every RPC method that serves pre-executed
state:

```go
func PreconfirmedView(ctx context.Context, tx kv.TemporalTx, blockNrOrHash rpc.BlockNumberOrHash, filters *Filters) (*Preconfirmed, bool)
```

It returns a view only when the tag is `pending`, a pending-state provider is installed, the caller's context can be
cancelled, and the pinned block is above the executed head. The pin is released with `context.AfterFunc` when the
context ends. A context that can never end would hold its pin forever and stop canonical blocks being released, so such
calls are refused. Everything a call reads comes from that one pin: the overlay tx, a state reader, the block
number and hash, and the sealed blocks above the executed head.

The providers are installed in-process in `node/eth/backend.go` (`rpcFilters.SetPreconfirmedProvider`). A remote
rpcdaemon has none, so it behaves exactly as before.

| Method | What `pending` returns in the fork |
|---|---|
| `eth_call` | Pending state and header; latest executed if the node is not building |
| `eth_getBalance`, `eth_getCode`, `eth_getStorageAt`, `eth_getTransactionCount` | Pending state (`stateReaderAt`) |
| `eth_getLogs` | With `toBlock: pending`, also logs from sealed blocks above the executed head and the open block, each stamped with its own block number and hash. A `fromBlock` above the executed head is accepted |
| `eth_getBlockReceipts` | Receipts of the open block; an error if the node is not building |
| `eth_getBlockByNumber` | Unchanged: the miner's pending block |
| `eth_getTransactionReceipt`, `eth_getTransactionByHash` | No pre-executed path |
| `eth_estimateGas`, `eth_simulateV1`, `eth_createAccessList` | Not checked |
| `eth_subscribe` | No new subscription types |

## Engine API and the consensus layer

In the fork, the consensus layer (Caplin) and erigon talk in-process, and two parts of the flow are not on the
Engine API at all.

The first is how a block starts. As soon as Caplin imports a head, `emitNextPaylodAttributesEvent` in
`cl/phase1/stages/forkchoice.go` calls `ExecutionClient.NewPayloadAttrs` with the head hash and the full payload
attributes for the next block, on every node. In-process this goes through `ExecutionClientDirect` and
`ChainReaderWriterEth1.NewPayloadAttrs` to `ExecModule.NewPayloadAttrs`, which opens the next block. The HTTP
engine client implements `NewPayloadAttrs` as a no-op, because there is no Engine API method for it. So an
execution client running in a separate process never opens a block early and never pre-executes. On main, the same
function only publishes the beacon `payload_attributes` event.

The second is that `engine_forkchoiceUpdated` with attributes changes meaning. Normally it starts a build. In the
fork the block has already started, so FCU with attributes reaches `ExecModule.AssembleBlock` and is used as the
request to seal.

The fork is pre-Gloas. From Gloas onwards `emitNextPaylodAttributesEvent` returns early, because main now sends the
Gloas `payload_attributes` event from the beacon API handler (`cl/beacon/handler/payload_attributes_events.go`),
and that handler does not call the execution client. Cocoon's dev beacon config never reaches the Gloas epoch.

Block building is handed to the driver (cocoon) through an interface that erigon defines:

```go
type BlockAssembler interface {
	NewPayloadAttrs(ctx context.Context, params *builder.Parameters) error
	AssembleBlock(ctx context.Context, params *builder.Parameters) error
	GetAssembledBlock(ctx context.Context, params *builder.Parameters) error
}
type CommitOrderAssembler interface{ CommitOrderExecution() bool }
```

The driver opens the block when `NewPayloadAttrs` arrives and feeds ordered transactions to
`PreExecuteFlashblock`. When `AssembleBlock` is called, it records the seal request and returns straight away. It
calls `SealBlock` once the end of the block is decided. `getPayload` reaches `GetAssembledBlock`, which waits for
that seal and returns the block. `newPayload` then promotes it and forkchoice makes it canonical. Without a driver,
`AssembleBlock` tries `assemblePreconfirmed` before falling back to erigon's normal builder.

The consensus layer decides when a block is due, supplies its attributes and makes it canonical. The ordering
service decides which transactions go in and where the block ends. Execution sits between the two.

```mermaid
sequenceDiagram
    participant CL as Consensus layer (Caplin)
    participant D as Ordering driver
    participant EL as Execution (erigon)
    CL->>EL: NewPayloadAttrs(N) on import of N-1 (in-process only)
    EL->>D: NewPayloadAttrs(N)
    D->>EL: open N (FlashblockInputs)
    loop each ordered batch
        D->>EL: PreExecuteFlashblock(txs)
        Note over EL: round commits; pending shows N so far
    end
    CL->>EL: FCU(N-1, attrs N), used as the seal request
    EL->>D: AssembleBlock (returns immediately)
    D->>D: publish end marker (N, k)
    D->>EL: SealBlock(N)
    CL->>EL: getPayload
    EL-->>CL: sealed N
    CL->>EL: newPayload(N), promoted, not re-executed
    CL->>EL: FCU(N), canonical, retire below N
```

## Builder and proposer roles

Gloas ([EIP-7732](https://eips.ethereum.org/EIPS/eip-7732)) splits block production between a builder, which
produces the payload and bids for it, and a proposer, which commits to a bid in the beacon block. The payload is
delivered in an envelope, and a payload timeliness committee (PTC) attests that it arrived. Caplin implements these
in `cl/phase1/network/services/execution_payload_bid_service.go`, `payload_attestation_service.go` and
`cl/beacon/handler/epbs.go`.

Pre-execution is part of the builder's job. In cocoon today the roles are combined. We are working on separating
them, because multi-node testing showed we need it.

| ePBS role | Cocoon today | What we are working towards |
|---|---|---|
| Builder | Every node pre-executes; the proposer's driver seals | A committee of builders orders and pre-executes |
| Bid | Implicit: the sealed block hash | The committee's sealed payload, committed by hash |
| Proposer | The node whose Caplin slot it is, which also built the block | A separate proposer set that does not pre-execute |
| Payload envelope | `getPayload` returns the sealed block | An envelope carrying the sealed payload |
| PTC / attestation | Other nodes rebuild from the ordered stream and report a mismatch (`checkProposedBlock`) | The proposer set attests the payload |
| Follower | Rebuilds every block from the ordered stream | Validates with `newPayload` and does not pre-execute |

Once the roles are split, only builders hold pending state. Proposers and followers use the ordinary `newPayload`
path.

## Worked example: cocoon with a single sequencer

This example runs one node, so nothing has to be agreed between nodes. The code is on cocoon branch
`test/mysticeti-on-master` under `pocs/services/cmd/cocoon-node/rollup/`. What changes with more than one node is
covered in [cocoon-consensus-model.md](cocoon-consensus-model.md).

| Setting | Value | Where |
|---|---|---|
| Ordering | Mysticeti with `NumValidators=1` | `dag/config.go` |
| Proposer | `SingleProposerSchedule`, always the proposer | `proposer.go` |
| Consensus layer | An embedded dev Caplin per L2, 2s slots | node wiring |
| Execution order | `CommitOrderExecution()` returns true | `committee.go` |
| Round size | 128 transactions | `driver.go`, `roundSize` |
| Seal deadline | Block timestamp minus max(slot/10, 50ms) | `driver.go`, `slotSealDeadline`, `closeReserve` |

A block is not built during the slot it is stamped with. Its attributes arrive when the previous block is
imported, it fills up during the previous block's slot, and it is handed over when its own slot starts.

```mermaid
gantt
    dateFormat X
    axisFormat %L ms
    section Slot of N-1
    attrs(N) arrive, N opens        :a, 0, 50
    ordered batches run as rounds; pending shows N :b, 50, 1800
    close reserve                   :c, 1800, 2000
    section Slot of N
    seal N, end marker, getPayload  :d, 2000, 2030
    newPayload promote + FCU        :e, 2030, 2080
```

Step by step:

1. Caplin imports block N−1 and sends the attributes for N. The driver's `NewPayloadAttrs` calls
   `applyPayloadAttrs` and `openBlockOnAttrs`, which open N with an empty `PreExecuteFlashblock` round.
2. A user's transaction arrives in the pool and is passed to Mysticeti (`feedPendingToDAG`). When Mysticeti
   commits it (`handleCommittedBatch`), it is queued, and `drainAndPreExec` executes it in the next round.
3. From that round on, `eth_call` and `eth_getLogs` with `pending` return its effects. Cocoon's own services read
   with `chain.FrontierOpts`, which is `bind.CallOpts{Pending: true}`.
4. Caplin's FCU with attributes reaches the driver's `AssembleBlock`, which asks for a seal. The driver seals
   (`sealBlock`, then `SealBlock`) and publishes the end marker `BlockEndMarker(N, k)` (`cutBlock`).
5. `getPayload` returns the sealed block, `newPayload` promotes it and forkchoice makes it canonical. `latest` now
   matches what `pending` showed.

Here is why this matters to an application. A trading venue's settler wakes up when an order's transaction
executes (`execobserver.OnTx`) and reads the order book. If it reads `latest`, the order is not there yet, because
its block is not sealed. The settler then always works one block behind: each pass settles the previous pair, and
a quiet market never settles at all. If it reads `pending`, it sees the order and settles it in the same block.

## References

- Fork: erigon `cocoon-integration`. Pre-executed state was separated from validation state in `54a4efce34`.
  `eth_call` with `pending` falls back to latest executed since `e1588c0d1f`. The older
  `docs/design/flashblocks.md` on that branch describes an earlier design and is replaced by this note.
- Cocoon: branch `test/mysticeti-on-master`, `pocs/services/cmd/cocoon-node/rollup/`.
- OP Stack: [execution engine](https://github.com/ethereum-optimism/specs/blob/main/specs/protocol/exec-engine.md),
  [derivation](https://github.com/ethereum-optimism/specs/blob/main/specs/protocol/derivation.md),
  [external block production](https://github.com/ethereum-optimism/design-docs/blob/main/protocol/external-block-production.md).
- Flashblocks: [rollup-boost spec](https://github.com/flashbots/rollup-boost/blob/main/specs/flashblocks.md),
  [Flashblocks RPC](https://rollup-boost.flashbots.net/developers/flashblocks-rpc.html),
  [World Chain flashblocks P2P](https://worldcoin.github.io/world-chain/flashblocks/p2p.html).
- Base: [Denim 200ms blocks](https://docs.base.org/upgrades/denim/200ms-blocks),
  [migrating from Flashblocks](https://docs.base.org/upgrades/denim/migrate-from-flashblocks).
- [EIP-7732 (ePBS)](https://eips.ethereum.org/EIPS/eip-7732).
