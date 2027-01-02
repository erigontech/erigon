# Proposal: pre-confirmations in erigon

## Summary

We propose adding the processing of pending blocks to erigon's execution and RPC pipelines. Pending block
processing, also known as flashblocks, lets user applications see pre-confirmed state: the result of a
transaction, including its logs, before its block is final.

It is most useful on an L2, where local consensus can give a close to guaranteed order for transactions. It also
applies on L1 where building is federated.

A prototype runs in the `cocoon-integration` fork for cocoon, and [preconfirmations.md](preconfirmations.md)
describes how it works. It was developed before Glamsterdam. This proposal defines the functionality in
post-Glamsterdam ePBS terms (builder, proposer, payload), and refers to the earlier OP Stack and Flashblocks work
where it is relevant. Cocoon will be aligned to this proposal.

## Goals

The main goal is to make Ethereum-based chains more responsive at the application and smart contract layers.

To do that, an Ethereum client has to process and answer requests about blocks that are not yet validated or
canonical. That covers two things:

- Answering status requests, such as state, receipts and logs, against pending blocks, using the RPC methods and
  client libraries applications already use.
- Admitting transactions to the pool within a block, based on the pending execution state. A transaction that
  depends on one earlier in the same block, because it uses the next nonce or spends funds that one provides, can
  be accepted and included before the block is sealed.

It has to do this without slowing down production of the final block, with whatever orders the transactions and
whatever consensus client drives erigon, and without changing anything for nodes that only validate or follow the
chain. Applications must be able to tell pre-confirmed state from confirmed state.

Ordering is out of scope. Erigon takes an order from whoever drives it: a single sequencer, or a committee such as
cocoon's (see [cocoon-consensus-model.md](cocoon-consensus-model.md)).

## Pending Block Processing

This section describes pending block processing logically: what a pending block is, how its state is kept and
how it moves towards being canonical. It does not depend on who builds the block or how the order of its
transactions is agreed. How it fits into block production, with a builder that is separate from the validators, is
covered in [Block production under ePBS](#block-production-under-epbs). That section defines the builder role
used here and the Engine API calls that drive each step.

A **pending block** is a block whose transactions are available but which is not canonical yet. It is in one of two
sub-states:

- **Building**: the block has not been submitted to consensus. In protocol terms it is before `newPayload`. Only a
  builder has blocks in this state.
- **Validated**: the block has passed `newPayload` and is waiting for forkchoice. Any node that validated it has it
  in this state.

There can be several pending blocks at once, each built on the one before.

The **pending state** is the state after the last pending transaction, which is the last transaction executed
into the newest pending block. RPC serves it under the `pending` tag.

Executing a pending block is indicative. It shows what the transactions do if the block is submitted as it stands,
but the result only becomes authoritative once the block passes `newPayload` and consensus.

The builder is responsible for managing pending blocks and their state. Each pending block has its own
`SharedDomains`, owned by the execution module and kept separate from the fork validator's validation state.

A block goes through these steps:

1. **Open.** The block opens on its parent, which is either the previous pending block or the canonical head,
   with its payload attributes. Real txNums are allocated in the block's overlay, which carries `MaxTxNum` and the
   canonical markers forward from the parent.
2. **Build.** Transactions are added to the block as they are ordered. Each addition is checked against the body so
   far, executed in a child `SharedDomains`, and merged into the block only if it succeeds. Block-end work is deferred, and receipts accumulate as transactions are added. How the
   executor runs part of a block is covered in [Partial Block Execution](#partial-block-execution).
3. **Seal.** Sealing runs the block-end work, computes the commitment, and derives `GasUsed`, `ReceiptHash` and
   `Bloom` from the accumulated receipts. No transaction is executed again.
4. **Import.** When the sealed block is submitted through `newPayload` it moves from building to validated. The
   fork validator adopts its state instead of executing the block. This is the only way pending state enters validation, and only
   a sealed block can be adopted.
5. **Release.** When forkchoice makes the block canonical it stops being pending, and the state of older blocks is
   flushed and closed.

If the attributes change before the block is sealed, a change to withdrawals alone is re-stamped. Any other
change abandons the block and rebuilds its body under the new attributes. After a reorg, every pending block from
the affected height is dropped. A block that an RPC call is reading stays open until the call finishes.

Transactions are executed per sender in nonce order by default. A payload attribute or chain config setting
switches to strict commit order. In that mode transactions run exactly in the order given, and one with a nonce
gap is dropped.

An in-process observer (`OnTx`, `OnBlockEnd`, `OnCommit`) lets applications embedded in the node react to
transactions as they are pre-executed. It is internal and not part of any external API.

## Partial Block Execution

Pending block processing needs the executor to run part of a block, stop, and carry on later from where it left
off. Execv3 was written to execute whole blocks, so the prototype changed it. Those changes are in
`execution/exec`, `execution/stagedsync` (mainly `exec3_parallel.go` and `exec3_stop.go`), `execution/state` and
`db/state/execctx`, about 1,400 lines in all.

### The API

The prototype's entry point is `ExecModule.PreExecuteFlashblock`:

```go
func (e *ExecModule) PreExecuteFlashblock(ctx context.Context, inputs FlashblockInputs, newTxRLPs [][]byte) (*types.RawBody, common.Hash, ValidationResult, error)
```

The caller passes the fixed header inputs (`FlashblockInputs`: parent, number, gas limit, base fee, timestamp,
prevRandao, fee recipient, parent beacon root, withdrawals) and the next transactions. The call returns:

- the body so far and its hash;
- which transactions were kept and which were dropped;
- gas used and the receipt count.

`engine_preExecuteV1` (see [The builder's execution client](#the-builders-execution-client)) exposes the same
call over the Engine API.

### Changes to execv3

- **Block-end runs once.** While a block is accumulating (`SetFlashblockAccumulating`), each call executes its
  transactions but skips block-end and `Finalize`. These run once, when the block is sealed. Until then the
  header's output fields are zero, and the state root of a partial call is not checked.
- **Resuming mid-block.** Each call resumes at the txNum after the transactions already executed
  (`SetPreExecStart`). Receipts continue from that point (`preExecReceiptBase`) and accumulate on the block's
  `SharedDomains` in body order.
- **State carried between calls.** The parallel executor carries its versioned state and the block's remaining gas
  from one call to the next within a block (`adoptRoundState`).
- **Stop is not abort.** A call can end for two reasons:
  - The caller stops it, because the block must be sealed. Execution then schedules nothing more, lets running
    transactions finish, and keeps them, as if the block ended at the last one that completed.
  - The node is shutting down, which is an abort. Nothing is kept.

  Only an accumulating block can be stopped part way (`exec/round.go`, `exec3_stop.go`).
- **Gas is checked before a transaction goes in** (`fitsBlockGas`). A call that runs out of block gas ends there.
- **Run time per transaction.** Each transaction's run time is reported to the caller (`exec.TxProgress`).
- **Sealing does no re-execution.** `ForkValidator.ExecuteInto` runs only block-end. `GasUsed`, `ReceiptHash` and
  `Bloom` are taken from the receipts already accumulated.

### Parallelism and performance

How transactions are handed to the executor decides how well pending block processing can use erigon's parallel
executor. The prototype hands them over in batches, which it calls rounds. A batch is whatever the ordering
service hands over at one time; cocoon's 128-transaction rounds are one example. The alternative is a stream, where
each transaction is executed as it arrives.

A stream is the simpler interface and makes each transaction visible as soon as it runs. The parallel executor,
though, needs a set of transactions to schedule, so under load it needs batches. One option is to accept a stream
and have the executor batch whatever has queued since its last batch started: single transactions under light load,
larger batches under heavy load. We have not tried this, so the batch interface stays for now.

## Transaction Pool

### Responding to pending state

Pending state is not only read. An application can act on it. It sees its transaction in `pending`, through a
receipt, a log or a state read, and sends a follow-up transaction straight away, without waiting for the block.
For example, a trading venue sees an order land and sends the matching settlement in the same block. The pool has
to support that loop:

1. The application reads `pending` and sees the effect of its first transaction.
2. It asks for its next nonce with `eth_getTransactionCount(address, "pending")`, which counts the transactions
   already in pending blocks.
3. It sends the follow-up with `eth_sendRawTransaction`.
4. The pool admits the follow-up against the pending state (below).
5. The builder includes it in the same pending block, or in the next one.

### Pool states

Today the pool removes a transaction only when its block becomes canonical (`OnNewBlock`), and checks new
transactions against the canonical state.

We propose giving the pool a **pre-executed** state:

- a transaction enters it when it is executed into a pending block;
- while in it, the transaction is not offered to new builds or back to the ordering service;
- it becomes mined when its block is canonical;
- it returns to pending if the block is abandoned or orphaned.

The prototype instead leaves such transactions pending and sends the pool the builder's nonces on a separate
channel (`OnBuilderNonces`). That was a shortcut to avoid changing the pool.

### Admission against pending state

The pool checks incoming transactions against the pending state, not the canonical state. A sender's nonce and
balance are read after the last pending transaction. A transaction that uses the next nonce after one already in a
pending block, or spends funds a pending transaction provided, is admitted straight away and can go into the same
block.

If a pending block is abandoned or orphaned, its transactions go back to pending and the follow-ups that depended
on them are checked again. A follow-up whose predecessor is dropped is held as a nonce gap, as it would be today.

Only a builder holds pending blocks in the building sub-state. A node that is not building checks admission
against validated pending blocks if it has them, and against `latest` otherwise.

### Coordinating the pool with pending block processing

Pending block processing and the pool exchange these events:

| Event | From | To | Effect |
|---|---|---|---|
| Transaction executed into a pending block | Pending block processing | Pool | Transaction moves to pre-executed; the sender's pending nonce and balance move on |
| Pending block abandoned or orphaned | Pending block processing | Pool | Its transactions return to pending; follow-ups are checked again |
| Pending block becomes canonical | Forkchoice | Pool | Its transactions become mined |
| Transaction admitted | Pool | Builder | Available to the ordering service and the next build |

The pool's view of the pending state is the builder's newest pending block. Events in either direction are applied
in order, and the pool reads pending nonce and balance from the same pinned state that RPC uses.

In the prototype this coordination is partial. The pool hears about builder nonces through `OnBuilderNonces` and
about new transactions through its existing notifications, but it does not track pre-executed transactions or
abandoned blocks.

## RPC

We propose adding a pending state to RPC: the block being built, served under the `pending` tag. Each call reads
from a single pinned block. The method set follows Flashblocks, which viem and ethers already use.

| Method | `pending` returns |
|---|---|
| `eth_getBlockByNumber` | The open block, with fields that are not final documented as provisional |
| `eth_getBalance`, `eth_getTransactionCount`, `eth_getCode`, `eth_getStorageAt` | Pending state |
| `eth_call`, `eth_estimateGas`, `eth_simulateV1`, `eth_createAccessList`, `eth_getProof`, `debug_executionWitness` | Pending state and header; `block.number` is the block being built |
| `eth_getTransactionReceipt`, `eth_getTransactionByHash` | The receipt or transaction from a pending block, marked as pre-executed |
| `eth_getLogs` | With `toBlock: pending`, logs up to and including the open block, each stamped with its own block |
| `eth_getBlockReceipts` | Receipts of the open block |
| `eth_subscribe("newPreconfirmedBlocks")` | One event per batch or seal (number, index, cumulative body hash, new transaction hashes), shaped like `FlashblocksPayloadV1` |
| `eth_subscribe("pendingLogs")` | Logs as each batch commits |

On a node that is not building, `pending` returns the latest block for every method.

### Block lifecycle and block tags

In main, the block tags resolve as follows (`resolveBlockNumber` in `rpc/rpchelper/helper.go`):

| Tag | Resolves to in main |
|---|---|
| `latest` | The forkchoice head (`ReadForkchoiceHead`); the last executed block if no forkchoice head is recorded or it is not canonical |
| `pending` | The last executed block (`stages.Execution` progress), the same as `latestExecuted` |
| `latestExecuted` | The last executed block. Erigon-specific; not in the standard execution API |
| `safe`, `finalized` | The forkchoice safe and finalized blocks; not available if not recorded or not canonical |

In main, `pending` is an alias for `latestExecuted`. Once execution has caught up with forkchoice, both name the
same block as `latest`.

With pending block processing, the newest executed state is the pending state, so `latestExecuted` is replaced by
`pending`. We propose keeping `latestExecuted` as a deprecated alias of `pending` for existing callers, and
removing it later.

Mapping a block's lifecycle onto the tags under this proposal:

| Stage | Tag |
|---|---|
| Open, transactions being added | `pending` (building) |
| Sealed, not yet submitted | `pending` (building) |
| Submitted with `newPayload`, validated, forkchoice not yet updated | `pending` (validated) |
| Forkchoice head | `latest` |
| Safe, finalized | `safe`, `finalized` |

In the current implementation it appears that a block between `newPayload` and forkchoice is not visible to
RPC. `newPayload` validates it in the fork validator's memory without moving the stage progress, so every tag still
resolves to the previous block. At the chain tip its header and body stay in an in-memory overlay (`inserters.go`)
until forkchoice flushes them, so a lookup by hash does not find it either (test 6).

We propose extending `pending` to cover validated blocks; the prototype already does. Erigon follows one fork at a
time (the fork validator holds a single extending fork above the canonical head), so `pending` follows that fork,
and moves when it changes. `pending` and `latest` may therefore differ. Agreeing transaction order before blocks are
built should reduce how often they do; this is not measured.

Nodes advertise the feature, as Flashblocks nodes do through `op_supportedCapabilities`.

### Where pending state can be read

Only builders produce pending blocks, so only a builder, or a node the builder streams its batches to, can serve
pending state. A client that wants pre-confirmations has to know which node is building and listen there.

This works in two models today. With a single sequencer, the sequencer is the only builder, so clients read from
it or from nodes it streams to. With a committee that builds every block, as in cocoon, every member holds the
same pending blocks and any of them will do. Where the builder changes from block to block, the client has to
follow the rotation. Erigon serves pending state when it is the builder, or when it is fed the builder's batch
stream.

### Broadcasting pending blocks over P2P

To make pending state available beyond the builders, the builder also needs to broadcast its batches over P2P, as
well as serving them over RPC. Non-building nodes would then apply the batches and serve pending state themselves.
World Chain has specified one way to do this for Flashblocks
([flashblocks P2P](https://worldcoin.github.io/world-chain/flashblocks/p2p.html)): a devp2p subprotocol carrying
`FlashblocksPayloadV1` messages, each signed by a builder that the sequencer has authorised for that block.

Where transactions reach nodes through a shared mempool, the builder only needs to broadcast the order: the block's
attributes, then transaction hashes in sequence, and the point where the block ends. Receivers already hold the
transactions, so they execute the batches themselves. Cocoon's ordering stream works this way: Mysticeti commits
hashes, not bodies. A
receiver missing a transaction must be able to fetch it from any peer, not only from the builder. In cocoon,
fetching bodies only from the node that ordered them stalled the chain when that node went down.

The builder's P2P flow is the ordered transaction stream. Getting transactions to nodes is a separate job. With a public mempool, normal transaction gossip does it. Where transactions arrive through a relay
or a private mempool, the relay or private pool is responsible for getting them to the nodes that need them, not the
builder.

Still to settle: how receivers know which builder to trust for which block, and what to do when a transaction body
cannot be found.

## Block production under ePBS

This section aligns pending blocks with the Glamsterdam ePBS model. Neither depends on the other, but the two fit
together conceptually, which is why this proposal uses builder terminology. Combined with a shared sequencing
system, they point towards a federated builder model that could replace today's monolithic block-end builders.

### Roles

ePBS ([EIP-7732](https://eips.ethereum.org/EIPS/eip-7732)) splits block production into three steps:

1. A **builder** builds an execution payload and publishes a bid that commits to it.
2. The **proposer** commits to one bid in its beacon block.
3. The builder then reveals the payload in an **envelope**. A payload timeliness committee (PTC) attests that it
   arrived in time.

Caplin implements this in `cl/beacon/handler/block_production.go`, `epbs.go`,
`cl/phase1/network/services/execution_payload_bid_service.go` and `payload_attestation_service.go`.

We treat the builder as a separate entity from the validator, as Gloas does. A validator that self-builds is one
operator running both.

Pending block processing is part of the builder's role. Only a builder's execution client ever has a block in the
building sub-state. Validators (proposers and attesters) and followers see the block when the envelope arrives,
and they run `newPayload`. From then on it is in the validated sub-state.
Cocoon combines the roles today and is separating them now.

### The builder's execution client

A builder runs its own execution client and drives it through the Engine API. To start a payload it sends
`engine_forkchoiceUpdated` with payload attributes, and to collect the payload it calls `engine_getPayload`. That is
how an OP Stack sequencer drives its execution client, and how Caplin's self-build path does it
(`block_production.go`). We keep those two calls as the start and the seal of a pending block. The builder sends
FCU with attributes as soon as the parent is known, which opens the block, and `getPayload` seals it. The sealed
payload is what the builder bids with and later reveals in the envelope.

Two new methods cover what happens in between:

- `engine_preExecuteV1(payloadId, transactions)` runs one batch. It is the Engine API form of the partial block
  execution call ([Partial Block Execution](#partial-block-execution)). It returns the batch index, the body hash, the
  applied and dropped transactions, and the gas used.
- `engine_abandonV1(payloadId)` drops an unsealed block.

When an ordering service decides where a block ends, the builder has to tell `engine_getPayload` how many
transactions the block holds. That count is either a new `getPayload` parameter or a separate
`engine_sealV1(payloadId, txCount)`. This is still to be decided.

The Go interface for all of this is defined first. The Engine API methods expose it with the same behaviour.
Caplin, as an embedded consensus layer, uses the Go interface. A separate consensus process or ordering service
uses JSON-RPC.

### Starting a block

A builder learns the attributes for the next block from the beacon chain: the FULL or EMPTY payload source,
withdrawals, `slot_number` and `target_gas_limit`. A separate builder gets them from the beacon API's
`payload_attributes` event, which is how external builders already start building. A builder embedded in a node
gets them in-process. Either way it opens the block on every head change.

The prototype is pre-Gloas and works differently. It opens the block with `NewPayloadAttrs`, an in-process call
hung off the pre-Gloas attributes event that is a no-op over HTTP, and it uses FCU with attributes as the seal
request.

[EIP-8449](https://eips.ethereum.org/EIPS/eip-8449) (draft) adds `engine_proposalLookaheadUpdatedV1`. It tells the
execution client about upcoming proposals: the slot, timestamp, fee recipient and target gas limit for each. The
execution client may use it to prepare, including by executing pending transactions, but must not start a build
from it. It is written for validators announcing their own proposals, so it fits a validator that self-builds
rather than a separate builder. We propose supporting it for that case.

### Attributes and L1 inputs

On an L2, payload attributes also carry the OP Stack fields `transactions`, `noTxPool` and `gasLimit`
([OP Stack execution engine](https://github.com/ethereum-optimism/specs/blob/main/specs/protocol/exec-engine.md)).
Inputs from L1, such as deposits, are a required prefix of `transactions`, as in the OP Stack, and never come from
the pool.

### Streaming batches

A builder publishes its batches to RPC nodes as `FlashblocksPayloadV1` messages (`base`, cumulative `diff`,
`metadata`). This follows the Flashblocks format
([rollup-boost spec](https://github.com/flashbots/rollup-boost/blob/main/specs/flashblocks.md)).

## Testing

The prototype has about 45 test files in `execution/execmodule`, covering:

- pending blocks and pinning;
- multi-round blocks, rollback, deadlines and filtering;
- sealing and import without re-execution;
- withdrawals re-stamping;
- races between seal and forkchoice;
- orphans;
- txNum spans.

There are also pending-logs tests in RPC and pool tests. They use a shared harness with a proposer and a replica
(`preexec_helpers_test.go`), and they come across with the code.

In addition:

1. A replica that receives a block through `newPayload` ends up with a byte-identical block, with the same ordered
   transactions split into batches at random. Cocoon has a version of this test, but it bypasses `newPayload`.
2. Concurrent `pending` readers never see a mixed view while batches commit and blocks are sealed or abandoned, and
   pins never stop canonical blocks being released.
3. An orphaned pending block stays readable while pinned and closes once released.
4. Engine API conformance tests, in the hive style, for every new method. These include replacing attributes,
   abandoning a block, and starting a block across the Gloas fork boundary, all run against a separate execution
   client.
5. Every RPC method returns the latest block for `pending` on a node that is not building.
6. Between `newPayload` and forkchoice, record what each block tag and a lookup by the block's hash return, on main and
   with this feature.
7. Retiring and pinning are measured under sustained RPC load.
8. An application that sees its transaction in `pending` and sends a follow-up with the next pending nonce has the
   follow-up admitted and included in the same or the next pending block. A follow-up that spends funds from the
   first transaction is admitted the same way.

## Plan

Each phase can be merged and tested on its own.

| Phase | What | Gate |
|---|---|---|
| 1 | Pending blocks and state, batch execution, sealing, import without re-execution, txNums, pool state; batch or stream for parallel execution | Prototype execmodule tests, tests 1 and 8, parallel-executor throughput under load for both models |
| 2 | RPC pending state, including nodes that are not building | Tests 2, 3, 5, 6, 7 |
| 3 | Engine API: start with FCU, seal with `getPayload`, EIP-8449, batch and abandon methods, L1 prefix, batch stream, Gloas | Test 4 |
| 4 | Commit order as an attribute or config setting | Determinism test across replicas |
| 5 | Pre-execution limited to builders | Follows cocoon's builder/proposer split |
| 6 | P2P broadcast of pending blocks to nodes that do not build | Design first |

## References

- Prototype: [preconfirmations.md](preconfirmations.md), erigon branch `cocoon-integration`.
- OP Stack: [execution engine](https://github.com/ethereum-optimism/specs/blob/main/specs/protocol/exec-engine.md),
  [derivation](https://github.com/ethereum-optimism/specs/blob/main/specs/protocol/derivation.md).
- Flashblocks: [rollup-boost spec](https://github.com/flashbots/rollup-boost/blob/main/specs/flashblocks.md),
  [Flashblocks RPC](https://rollup-boost.flashbots.net/developers/flashblocks-rpc.html).
- Base: [migrating from Flashblocks](https://docs.base.org/upgrades/denim/migrate-from-flashblocks).
- [EIP-8449](https://eips.ethereum.org/EIPS/eip-8449), [EIP-7732](https://eips.ethereum.org/EIPS/eip-7732).
