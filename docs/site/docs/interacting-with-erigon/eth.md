---
title: "eth"
description: "Standard Ethereum JSON-RPC methods: blocks, transactions, state, logs, and filters."
sidebar_position: 1
---


# eth

The `eth` namespace is the foundational and most commonly used API set in Ethereum's JSON-RPC interface. It provides core functionality for interacting with the Ethereum blockchain, enabling users and applications to read blockchain state and submit transactions.

Key methods within this namespace allow you to check an account's balance (`eth_getBalance`), get the current block number (`eth_blockNumber`), retrieve transaction details (`eth_getTransactionByHash`), and send signed transactions to the network (`eth_sendRawTransaction`, `eth_sendRawTransactionSync`). Essentially, the `eth` namespace contains all the fundamental tools needed to observe and participate in the life of the chain.

### API usage

For API usage refer to the below official resources:

* [https://ethereum.org/en/developers/docs/apis/json-rpc/](https://ethereum.org/en/developers/docs/apis/json-rpc/)
* [https://ethereum.github.io/execution-apis/](https://ethereum.github.io/execution-apis/)

The sections below cover only the places where Erigon adds a method that is not in that
standard set, or where its behaviour differs from it. They are not an exhaustive
compliance statement: anything not listed here is expected to follow the spec, but a
deviation that has not yet been documented may still exist. `eth_sendRawTransactionSync`
([EIP-7966](https://eips.ethereum.org/EIPS/eip-7966)) is not in the standard set either.

:::info
`execution-apis` is a living specification rather than a frozen standard — methods are
still being added, and some long-standing `eth` behaviour was never specified at all — so
parts of what follows are differences from a moving target rather than defects. Erigon
runs the specification's own conformance vectors in continuous integration (CI), using Hive's `rpc-compat` suite against
a pinned `execution-apis` revision, and works with the other client teams on closing
these gaps, so this page will change as the two converge.
:::

### Pending state

Erigon does not support the `pending` block tag for `eth_call`, `eth_callMany`, `eth_createAccessList`, `eth_getProof`, `eth_getAccount`, `eth_getWitness`, `eth_getTxWitness`, or `eth_simulateV1`. These methods need a block header and state from the same view, and Erigon cannot currently acquire a matching pending-state view. They return `pending state is not supported` instead of executing against a different block. Other `eth` methods keep their existing pending behavior.

### Pruned history

A request for blocks, receipts or state history outside the retention window fails with `4444` and the message `Pruned history unavailable: old data not available due to pruning: … available from block N`. `eth_getBlockTransactionCountByNumber`, `eth_getBlockTransactionCountByHash`, `eth_getHeaderByNumber` and `eth_getHeaderByHash` have no such check, and `eth_feeHistory` returns a shorter range instead.

### Fork-gated call fields

Methods that execute a call object — among them `eth_call`, `eth_estimateGas`, `eth_createAccessList`, `eth_simulateV1`, `eth_callMany`, `debug_traceCall` and the `trace_call` family — validate it against the fork active at the effective execution block, as a transaction would be. For `eth_simulateV1` that is each simulated block, which runs after the selected parent, and block overrides can move it to a different fork than the parent's:

| Call carries | Rejected when | Error |
|---|---|---|
| `accessList` | the block is before Berlin | `eip-2930 transactions require Berlin` |
| `blobVersionedHashes` | the block is before Cancun | `BlobTx transactions require Cancun` |
| `blobVersionedHashes` and no `to` | from Cancun on | `txn: field 'To' can not be 'nil'` |
| an empty `blobVersionedHashes` list | from Cancun on | `blob txn must contain at least one blob versioned hash` |
| a blob versioned hash with the wrong version byte | from Cancun on | `blob txn versioned hash has invalid version byte` |
| `maxFeePerGas` or `maxPriorityFeePerGas` | the block is before London | `eip-1559 transactions require London` |
| `authorizationList` | the block is before Prague | `SetCode transaction not allowed before Prague fork` |
| `authorizationList` and no `to` | from Prague on | `contract creation not allowed with type4 txs` |
| an empty `authorizationList` | from Prague on | `SetCode transaction must have at least one authorization` |

`eth_call`, `eth_estimateGas` and `eth_createAccessList` reject `maxFeePerBlobGas` without `blobVersionedHashes` at every fork (`maxFeePerBlobGas requires blobVersionedHashes`). The `trace_call` family rejects an empty `blobVersionedHashes` list, or `maxFeePerBlobGas` without `blobVersionedHashes`, at every fork with `-32602`, before the checks above.

`eth_createAccessList` therefore rejects every request on a block before Berlin, including a plain transfer.

A call object whose `chainId` is not the node's is rejected with `-32602` (`chainId does not match node's`) by `eth_call`, `eth_estimateGas`, `eth_createAccessList`, `eth_callMany`, `debug_traceCall`, `debug_traceCallMany`, `trace_call` and `trace_callMany`. `eth_simulateV1` and `eth_fillTransaction` reject it with `-32000`.

### Call overrides and eth\_callMany

Besides the call object and the block, `eth_call` and `eth_estimateGas` take state overrides as the third parameter and block overrides as the fourth, and `eth_createAccessList` takes state overrides as the third. The overrides use the `eth_simulateV1` formats. The block overrides `beaconRoot`, `withdrawals` and `blockHash` are rejected with `-32602`. The standard defines only the call object and the block for these three methods; the overrides are an extension that geth also has.

`eth_createAccessList` also takes an optional boolean `optimizeGas` as the fourth parameter, default `false`, which is not in the standard. When it is `true`, the block's fee recipient and the contracts the transaction creates are left out of the access list if listing them would not save gas, since these addresses are normally already warm. Before Shanghai the fee recipient is not warm, so it stays in the list unless it is warm for another reason, for example as the `from` or `to` address or as the contract the transaction creates.

`eth_callMany` is not in the standard set. It runs bundles of calls one after the other, each on the state left by the previous ones. The block number and timestamp grow by one after each bundle. Its parameters are:

1. bundles: `[{"transactions": [call objects], "blockOverride": block overrides}]`;
2. simulation context: `{"blockNumber": block selector, "transactionIndex": index}`, where `transactionIndex` (optional) runs the bundles on the state before that transaction of the block, and `-1` or no value means the state after the last transaction of the block, before the withdrawals and the other end-of-block changes;
3. state overrides (optional), applied before the first bundle;
4. timeout in milliseconds (optional). It can only lower the server limit `--rpc.evmtimeout`.

It returns one array per bundle, with one object per call. The format differs from `eth_call`: `value` holds the return data as hex without the `0x` prefix, and `error` is an object with `message` and `data` for a revert that returns data, or a string for any other failure, including a revert without data. Some failures have no entry and fail the whole request: return data over `--rpc.returndata.limit`, a request that uses all of `--rpc.gascap`, a timeout, or a transaction that cannot start, such as one whose sender has too little balance.

### eth\_callBundle

`eth_callBundle` is not in the standard set. It runs transactions that are already in the chain again, one after the other, in a simulated block on top of the selected one. Its parameters are:

1. an array of transaction hashes;
2. the block whose final state the bundle starts from: number, tag, hash or EIP-1898 object. `pending` means the latest executed block;
3. timeout in milliseconds (optional, default `5000`). It cannot raise the server limit `--rpc.evmtimeout`.

It returns an object with `bundleHash`, the Keccak-256 hash of the transaction hashes joined together, and `results`, with one object per transaction: `txHash`, `gasUsed` as a JSON number, and either `value`, the last 32 bytes of the return data, or `error`, a string. `value` always has 32 bytes: shorter data is padded with zeros on the left, so empty data looks like a zero word. The result is `null` when the array is empty or a transaction is not found. The nonces are not checked, but a transaction that cannot run for another reason, such as a sender without enough balance, fails the whole request.

### eth\_exist

`eth_exist` is not in the standard set. It takes an address and a block number, tag, hash or EIP-1898 object, which is required, and returns whether the account exists in the state at the end of that block. `pending` means the latest executed block.

### eth\_simulateV1 limits

A request can simulate at most 256 blocks, including the blocks that fill gaps between block numbers, with at most 5000 calls in a block and 10000 calls in total. Larger requests are rejected with `-38026`. The gas of all the calls of a request together cannot exceed `--rpc.gascap`.

When the base block is not the latest, the `stateRoot` of the simulated blocks is computed only with commitment history (`--prune.include-commitment-history`). Without it, on a node with frozen blocks, `stateRoot` is not computed and stays `0x0000000000000000000000000000000000000000000000000000000000000000`.

### eth\_syncing and eth\_subscribe("syncing")

`eth_syncing` returns `false` when the current block is fewer than 8 blocks from the highest block seen, in either direction; otherwise an object with `startingBlock`, `currentBlock`, `highestBlock` and `stages` (per-stage progress). While snapshots download, `currentBlock` advances with the bytes downloaded, scaled to the block the snapshots reach, and `stages` is empty (as it is while the highest block is not yet known). A node 8 or more blocks ahead of a stale highest block therefore reports syncing, with `highestBlock` equal to `currentBlock`. Both report `startingBlock` as the block where the current sync session began.

`eth_subscribe("syncing")` (WebSocket or inter-process communication (IPC)) sends the last known state when you subscribe, if the node has reported one, then a message on each change: the same object with `syncing: true` while syncing, or `false` once synced. A slow client can miss intermediate states: each subscription buffers 8 messages and drops the oldest first, so the latest state always arrives.

### eth\_getProof

`eth_getProof` returns Merkle proofs for account state and storage slots, as defined in [EIP-1186](https://eips.ethereum.org/EIPS/eip-1186). It is stable and production-ready as of Erigon v3.4.

Without commitment history, `eth_getProof` serves only the latest executed block. To serve proofs for older blocks, sync the node with:

```text
--prune.include-commitment-history=true
```

:::warning
**RAM requirement:** Historical `eth_getProof` requires at least **+32 GB RAM** to operate efficiently. Running without sufficient memory will severely degrade node performance.
:::

A request can ask for at most 1024 storage keys; a larger one returns `-32602`.

Proofs are then available for the blocks whose commitment history the node keeps, which `--prune.commitment-history.distance` can limit. For any other block, `eth_getProof` returns an error with code `4444`.

### eth\_getStorageValues

`eth_getStorageValues` reads several storage slots for one or more accounts in a single call, reducing round-trips compared to multiple `eth_getStorageAt` calls. It originated as an Erigon extension and has since been adopted into the [Ethereum execution APIs](https://github.com/ethereum/execution-apis/blob/main/src/eth/state.yaml) (April 2026). It takes two parameters.

**Parameters**

| Parameter   | Type             | Description                                                                                       |
| ----------- | ---------------- | ------------------------------------------------------------------------------------------------- |
| requests    | OBJECT           | Maps each account address to an array of storage slot keys of up to 32 bytes (hex-encoded)        |
| blockNumber | STRING or NUMBER | Optional. Block number, block hash or tag (`"latest"`, `"earliest"`, etc.). Defaults to `"latest"` |

**Example**

```bash
curl --data '{"jsonrpc":"2.0","method":"eth_getStorageValues","params":[{"0xdAC17F958D2ee523a2206206994597C13D831ec7":["0x0000000000000000000000000000000000000000000000000000000000000000","0x0000000000000000000000000000000000000000000000000000000000000002"],"0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48":["0x0000000000000000000000000000000000000000000000000000000000000002"]},"latest"],"id":1}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

**Returns**

An object mapping each requested address to an array of 32-byte values, in the same order as the slot keys requested for that address. Slots that were never written return zero.

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "result": {
    "0xdac17f958d2ee523a2206206994597c13d831ec7": [
      "0x000000000000000000000000c6cde7c39eb2f0f0095f41570af89efc2c1ea828",
      "0x0000000000000000000000000000000000000000000000000000000000000000"
    ],
    "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48": [
      "0x0000000000000000000000000a06be16275b95a7d2567fbdae118b36c7da78f9"
    ]
  }
}
```

**Limits**

* A single call may request at most 1024 slots in total, counting all addresses together. Larger requests are rejected with `-38026`.
* A request without any slot, such as an empty `requests` object or one whose addresses all have empty lists, returns error code `-32602` with the message `empty request`.
* When `blockNumber` is a block hash, the block must be canonical. This holds for every method that reads state, including `eth_getBalance`, `eth_getCode`, `eth_getStorageAt`, `eth_getTransactionCount`, `eth_getProof`, `eth_getAccountInfo` and `eth_getAccount`.

### eth\_getAccountInfo and eth\_getAccount

Neither method is in the standard set. Both return an account in one call. Each takes an address and an optional block number, block hash or tag, which defaults to `"latest"`.

`eth_getAccountInfo` returns the `balance`, `nonce` and `code` of the account, the same values as `eth_getBalance`, `eth_getTransactionCount` and `eth_getCode`. For `pending` it returns the latest state, as `eth_getBalance` does, so its nonce does not count transactions in the txpool, unlike `eth_getTransactionCount`. An account that does not exist returns `{"balance":"0x0","nonce":"0x0","code":"0x"}`. It serves every block whose state history the node keeps, like those methods.

`eth_getAccount` returns the `balance`, `nonce`, `codeHash` and `storageRoot` of the account, or `null` if the account does not exist. The storage root is kept only in the commitment trie, so `eth_getAccount` reads the account as `eth_getProof` does and has the same limits: without commitment history it serves only the latest executed block and returns `4444` for older blocks, it does not support `pending`, and a remote RPC daemon needs `--datadir`. On the node's own RPC, `eth_getAccount` reads the state written to the database, as `eth_getProof` does, while `eth_getAccountInfo` also sees blocks executed but not yet written, as `eth_getBalance` does, so right after a new block the two can answer `latest` for different blocks, and `eth_getAccount` can report that block as not executed yet.

```bash
curl --data '{"jsonrpc":"2.0","method":"eth_getAccount","params":["0xdAC17F958D2ee523a2206206994597C13D831ec7","latest"],"id":1}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

### eth\_getBlockAccessList

`eth_getBlockAccessList` returns the accounts a block accessed and their state changes. Each entry in an account's `codeChanges` contains the new bytecode, including the delegation indicator when the account changes its delegate. Empty bytecode clears the account's code.

### eth\_getWitness and eth\_getTxWitness

Neither method exists in the standard set. They return a state witness for the
*pre-state* of a block: the serialized trie node stream needed to re-execute it
without a full state database.

**Parameters**

| Method | Parameter | Type | Description |
| ------ | --------- | ---- | ----------- |
| `eth_getWitness` | blockNumberOrHash | STRING, NUMBER or OBJECT | Block to build the witness for |
| `eth_getTxWitness` | blockNumberOrHash | STRING, NUMBER or OBJECT | Block containing the transaction |
| `eth_getTxWitness` | txIndex | QUANTITY | Index of a transaction within that block |

**Returns**

`DATA` — the serialized witness. Erigon checks that the root of the trie nodes it collected is
the parent state root before it encodes them. Only with assertions on
(`ERIGON_ASSERT=true`) does it also decode the bytes it is about to return and check
their root. Two early returns skip these checks because they produce no witness to
verify: the genesis block, and any block whose access set turns out to be empty. Both
return the empty witness.

**Requirements**

Both methods need commitment history for any block above genesis, so sync the node with:

```text
--prune.include-commitment-history
```

On Gnosis, a block from 1,300 up to the merge also needs the logs and the state history from block 1,299,
because Erigon rebuilds the validator sets from them.

`eth_getWitness requires commitment history` means the node lacks commitment history.
A node without commitment history that runs the head-capture witness cache
(`--witness.cache.blocks` with `--witness.cache.head-capture`) reports
`requested block is outside the head-capture witness cache window` instead, for every
block above genesis. `commitment history pruned` gives the start of commitment history
and the first transaction number of the requested block. `commitment trie for block ... is at
block ...` means the commitment history does not reach the parent block. These errors, except
the cache window one, have the code `4444` (`Pruned history unavailable`).

### eth\_fillTransaction

`eth_fillTransaction` takes a partially specified transaction, fills in what is
missing, and returns it unsigned — it neither signs nor submits anything. The method
was added to the execution-apis specification in July 2026; Erigon (matching geth)
also returns the `raw` field, which the specification does not define.

**Parameters**

1. `Object` — a transaction object in the same shape `eth_call` accepts.

The standard `type` field is ignored. `CallArgs` has no field for it and unknown JSON
properties are accepted silently, so the envelope is inferred from whichever fee,
access-list and blob fields are present. On a post-London head, a request such as

```json
{
  "from": "0x71562b71999873db5b286df957af199ec94617f7",
  "to": "0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e",
  "gas": "0x5208",
  "type": "0x0"
}
```

comes back as a type `0x2` transaction rather than the legacy type requested, because no
`gasPrice` was supplied. The `to` field is not decoration: a fill with neither `to` nor
contract-creation data fails with `contract creation without any data provided` before a
transaction is built at all.

**Fills in**

* `nonce` — from the pending nonce of `from`, or `0` when `from` is absent
* `value` — `0` when absent
* `gas` — from `eth_estimateGas` against `latest`
* `chainId` — the node's chain ID; a mismatching supplied value is an error. It is used
  for validation and carried by every typed transaction, but it does not appear in the
  returned `tx` when the fill infers legacy type `0x0`: `CallArgs.ToTransaction` builds a
  `LegacyTx` with no chain-ID field, and the response encoder skips chain-ID derivation
  while `v` is zero. That is the `default` arm of the type switch — reached only when
  none of `authorizationList`, `blobVersionedHashes`, `maxFeePerGas` or `accessList` is
  present. An access-list fill and a blob fill are typed and carry
  `chainId`. An authorization-list fill is typed
  and carries `chainId` too, but never alongside `gasPrice` — that pair is rejected
  outright, as the fee-field rules below explain
* fee fields — an explicitly supplied `gasPrice` is preserved, before or after London,
  though after London it must be non-zero (`gasPrice must be non-zero after london fork`);
  before London a zero is accepted. It cannot be combined with `maxFeePerGas` or
  `maxPriorityFeePerGas`, and a supplied pair must satisfy `maxFeePerGas` non-zero and
  `>= maxPriorityFeePerGas`. It also cannot be combined with an `authorizationList`
  (`both gasPrice and authorizationList specified`) — a set-code transaction has no
  `gasPrice` field, so honouring both would silently reinterpret it as the dynamic pair.
  A blob transaction has no `gasPrice` field either, so `gasPrice` together with
  `blobVersionedHashes` or `blobs` is rejected too (`both gasPrice and blobVersionedHashes specified`). When `gasPrice` is absent:
  before London `gasPrice` comes from the gas oracle; after London the dynamic fields are
  filled independently, `maxPriorityFeePerGas` from the oracle and `maxFeePerGas` as twice
  the base fee plus the tip. The dynamic fields are rejected before London
* `maxFeePerBlobGas` — for blob transactions, twice the current blob gas price

**Rejected**

Besides the fee-field rules above, a fill fails outright when:

* `data` and `input` are both present and differ. This error has the code `-32602`
* `to` is absent and there is no contract-creation data, as described above, or the
  transaction carries `blobVersionedHashes` or `blobs` (`missing "to" in blob
  transaction`) or an `authorizationList` (`authorizationList provided for contract
  creation, but "to" field is missing`)
* `authorizationList` is present but empty — `need at least one authorization for a
  set-code transaction`
* an authorization has a `yParity` above 255 — `y parity in authorization does not fit in
  8 bits`
* `blobVersionedHashes` or `blobs` is present but empty (`need at least 1 blob for a blob
  transaction`), or has more than 6 entries (`too many blobs in transaction`)
* a blob transaction is filled before Cancun — `blob transactions not supported before
  Cancun`
* `maxFeePerBlobGas` is zero — `maxFeePerBlobGas, if specified, must be non-zero`. When
  both `blobs` and `blobVersionedHashes` are absent, a non-zero value is dropped
* `maxFeePerGas` is supplied without `maxPriorityFeePerGas` and is lower than the tip from
  the gas oracle — `suggested maxPriorityFeePerGas ... exceeds provided maxFeePerGas ...`
* `gas` is absent and the gas estimate fails, for example because the call reverts
* a derived fee field would not fit 256 bits. `maxFeePerGas` is computed as twice the
  base fee, plus the tip, and `maxFeePerBlobGas` as twice the blob
  gas price; each overflow is reported separately (`maxFeePerGas overflow: 2*baseFee ...`,
  `maxFeePerGas overflow: maxPriorityFeePerGas ... + 2*baseFee ...`,
  `maxFeePerBlobGas overflow: 2*blobGasPrice ...`)

**Returns**

An object with `raw`, the unsigned transaction in its canonical binary encoding, and
`tx`, the same transaction in JSON form. `raw` comes from `MarshalBinary`, so it is bare
Recursive Length Prefix (RLP) only for a legacy transaction; a typed one is the EIP-2718 type byte followed by the
encoded payload, and feeding that straight to an RLP decoder will fail. The standardized
result defines only `tx`; the extra `raw` field is the geth-compatible shape.

`tx` also carries four fields the standardized unsigned schemas do not define. `v`, `r`
and `s` are placeholders — `SignTransactionResult.MarshalJSON` writes `"0x0"` for each —
and a typed result adds `yParity`, likewise `0x0`. Nothing is signed here, so none of
them is a signature.

:::warning
The `hash` field is computed before signing and **changes once the transaction is
signed**. It is not the hash the transaction will have when submitted, so it must not be
used to track it. Take the hash from `eth_sendRawTransaction` instead.
:::

A dynamic-fee result — types `0x2`, `0x3` and `0x4` — also carries `gasPrice: null`.
`FillTransaction` passes no base fee to the response encoder, so `computeGasPrice`
returns nothing and the missing key is filled with `null` — deliberate geth parity,
pinned by `rpc/ethapi/api_test.go`. The standardized type-2 unsigned schema requires
`gasPrice` to be a hex quantity, so a schema-validating client will reject the result;
read `maxFeePerGas` and `maxPriorityFeePerGas` instead.

Legacy (`0x0`) and access-list (`0x1`) results are not affected: `NewRPCTransaction`
takes their `gasPrice` from the tip cap, so it is a real hex quantity. Those two carry
`maxFeePerGas: null` and `maxPriorityFeePerGas: null` instead, filled in by the same
rule. A type `0x1` fill is reached by supplying `gasPrice` together with an
`accessList`.

:::info
A request may carry the sidecar fields `blobs`, `commitments` and `proofs`. When
`blobs` is present, the fill builds the sidecar:

* `commitments` and `proofs` are either both supplied or both absent; one without the
  other is rejected. Absent ones are computed from the blobs; supplied ones are verified
  with KZG (`failed to verify blob proof`).
* Once Osaka is active on the head, the proofs are EIP-7594 cell proofs — 128 per blob —
  and the sidecar has wrapper version 1. One blob proof per blob, as pre-Osaka tooling
  sends, is not rejected: the commitments and proofs are recomputed as cell proofs.
* `blobVersionedHashes` are derived from the commitments, or checked against them when
  supplied (`blob hash verification failed`).
* The numbers of blobs, commitments and supplied hashes must match. The number of proofs
  must be one per blob or, once Osaka is active, 128 per blob. Each item
  must have its exact length: 131072 bytes for a blob, 48 for a commitment or a proof.
* Blobs together with `authorizationList` are rejected (`both blobs and authorizationList
  specified`); geth instead builds a set-code transaction and drops the sidecar.

`raw` is then the network form of the transaction with the sidecar attached, and `tx`
also carries `blobs`, `commitments` and `proofs`. Without `blobs`, a blob transaction
must already carry its `blobVersionedHashes` and is returned without a sidecar.

Other methods that take the same transaction object, such as `eth_call` and
`eth_estimateGas`, ignore the sidecar fields.
:::

### Block number parameter format

Erigon accepts more block-number forms than the standard schema, which allows only a
`0x`-prefixed hex quantity string or a named tag.

The rules below govern parameters decoded as `BlockNumber` or `BlockNumberOrHash` — the
selector of `eth_getBlockByNumber`, `eth_getBalance`, `eth_call`, `trace_block` and the
rest of that family. They do not apply to methods that select a block through a fixed
`common.Hash` parameter: `eth_getBlockTransactionCountByHash`, `eth_getHeaderByHash`,
`eth_getTransactionByBlockHashAndIndex`, `eth_getRawTransactionByBlockHashAndIndex`,
`eth_getUncleByBlockHashAndIndex` and `eth_getUncleCountByBlockHash` take a 32-byte hash
and nothing else. `eth_getBlockByHash` is not one of them — despite the name its
parameter is a `BlockNumberOrHash`, so it follows the rules here.

Accepted:

* a `0x`-prefixed hex string without leading zeros — `"0x3"`, `"0x2ed119"`
* a bare, unquoted JSON integer — `3`
* the named tags `"earliest"`, `"latest"`, `"safe"`, `"finalized"`, `"pending"`.
  `"earliest"` is the lowest block the node keeps: block 0 unless blocks are pruned,
  the first retained block otherwise. `"0x0"` always names genesis. When history is
  pruned further than blocks, a method that reads history at that block, such as
  `eth_getLogs`, `eth_getBlockReceipts` or `eth_call`, returns the pruning error `4444`.
* `null`, only for an **optional** parameter: the selector is left unset and the
  method's own default applies, `latest` for most. A **required** parameter, of either
  type, rejects `null` with `-32602` (`missing value for required argument N`). This
  holds for every such method, including `eth_getBlockByNumber`, `trace_block`,
  `eth_getBlockReceipts`, `eth_getBlockAccessList`, `eth_getWitness`,
  `eth_getTxWitness`, `eth_getBlockByHash` and `trace_replayBlockTransactions`

Rejected by both parameter types:

* a quoted decimal string — `"3"`, `"100"`
* a block number above `2^63-1` — out of range in both parameter types, though the error
  differs: a plain **block-number** parameter fails with `block number larger than
  int64`, while a top-level numeric or hex **block-or-hash** value fails with
  `blocknumber too high` (`rpc/types.go`). `"0x8000000000000000"` and the equivalent
  bare integer are rejected either way
* hex with leading zeros — `"0x01"`
* hex without the prefix — `"ff"`

:::warning
**Breaking change in v3.6.** Quoted decimal strings such as `"3"` used to be accepted
and are now rejected with `hex string without 0x prefix`, returned as an
`invalid params` error. Callers relying on that form must switch to `"0x3"`, the bare
integer `3`, or a named tag.
:::

Two further forms exist: the Erigon-specific tag `"latestExecuted"`, and the quoted
string `"null"`, which means `latest`. The JSON `null` is not this form. Both are parsed by `BlockNumber.UnmarshalJSON`, so they are
accepted unconditionally by methods whose parameter is a plain block number — such as
`eth_getBlockByNumber`, `eth_getBlockTransactionCountByNumber` and `trace_block`.

On methods taking a block-number-or-hash selector — `eth_call`, `eth_getBalance`,
`eth_getProof` and the rest — the two behave differently.
`BlockNumberOrHash.UnmarshalJSON` lists `latestExecuted` in its own top-level string
switch, so the bare string works there as well. `"null"` is not in that switch: it falls
through to the hex parser and fails. The object form accepts both, because that path
decodes the `blockNumber` field through `BlockNumber`:

```json
{"blockNumber": "latestExecuted"}
{"blockNumber": "null"}
```

So `{"blockNumber": "null"}` is the only way to reach `latest` by that spelling on a
block-number-or-hash method.

### Filter lifetime

The standard spec does not say how long a filter lives. In Erigon, a filter created by
`eth_newFilter`, `eth_newBlockFilter`, or `eth_newPendingTransactionFilter` is evicted
once it has gone **5 minutes** without being polled. Only `eth_getFilterChanges` counts
as a poll: it calls `TouchSubscription`, which resets the clock, so a filter stays alive
on a quiet chain as long as the client keeps calling it. `eth_getFilterLogs` does **not**
— it reads the stored criteria and serves them through the same path as `eth_getLogs`,
without touching the deadline — so a client that only ever calls `eth_getFilterLogs`
loses its filter after five idle minutes. `eth_getFilterChanges` and `eth_getFilterLogs`
called on an evicted filter return `filter not found`, and `eth_uninstallFilter` returns
`false`.

Logs returned by `eth_getFilterChanges` for a log filter, and logs pushed by
`eth_subscribe("logs")`, carry the block time as `blockTimestamp`, as `eth_getLogs` does.
They are only the logs inside the filter's block range: a block number as `fromBlock` or
`toBlock` drops the logs of the blocks outside it, while a tag such as `latest` leaves
that side open. `blockHash` does not limit them.

Change the window, or turn eviction off entirely, with:

```text
--rpc.subscription.filters.timeout 15m   # longer window
--rpc.subscription.filters.timeout 0     # keep filters indefinitely
```

Eviction applies only to these polling filters. WebSocket subscriptions live as long as
their connection does.

### eth\_getLogs limits

`eth_getLogs` rejects a request whose `toBlock - fromBlock` is above `--rpc.blockrange.limit`
(default `1000`), whose result would exceed `--rpc.logs.maxresults` (default `20000`
logs), or with more than `--rpc.logs.querylimit` (default `1000`) addresses or topic
alternatives. See [Configuring Erigon](../fundamentals/configuring-erigon#rpc--api).

### Subscriptions

Besides the standard kinds `"newHeads"`, `"logs"`, `"newPendingTransactions"` and
`"transactionReceipts"`, `eth_subscribe` accepts `"syncing"` (see above) and
`"newPendingTransactionsWithBody"`, which pushes full pending transactions, as
`"newPendingTransactions"` does with `true` as its second parameter.

Each subscription buffers its events. Except for `syncing`, a client that does not read
its notifications fast enough loses the events that arrive while its buffer is full; for
example, `newHeads` buffers 32 block headers and `newPendingTransactions` buffers 256
groups of transactions, where a group holds the transactions that the pool announced together.

Notifications start only after the server has answered the `eth_subscribe` request. In a batch the
answers are sent together, so a slow call next to `eth_subscribe` delays them, and events
can be lost in the same way. Send `eth_subscribe` outside a batch to avoid this. Always give the
request an `id`: without one it gets no answer, but notifications can still start. Each of them has
the subscription ID, but the client cannot tell which request it belongs to.

### eth\_capabilities

`eth_capabilities` reports which data the node can serve. `head` is the latest block. For
each category (`state`, `tx`, `logs`, `receipts`, `blocks` and `stateproofs`):

* `disabled` is `true` when the node does not keep that data at all. `stateproofs` is
  disabled unless the node runs with `--prune.include-commitment-history`;
* `oldestBlock` is the lowest block for which the data is available now;
* `deleteStrategy`, when the node keeps a sliding window, is
  `{"type": "window", "retentionBlocks": N}`, where `N` is the configured window.

`tx` follows `blocks`, since transactions are read from the block bodies.
