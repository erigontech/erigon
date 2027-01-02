---
title: "debug"
description: "debug_ namespace: execution traces, storage inspection, and profiling tools."
sidebar_position: 6
---


# debug

The `debug` namespace provides debugging and diagnostic methods for Erigon node operators and developers. These methods offer deep introspection into blockchain state, transaction execution, and node performance.

The debug namespace must be enabled explicitly: add `debug` to the `--http.api` list of `erigon` or of the RPC daemon, for example `--http.api=eth,erigon,debug`.

:::warning
The `debug` namespace is intended for debugging and development purposes, not for production use.
:::

#### Security and Access Control

* Debug methods should not be exposed on public RPC endpoints. Erigon does not restrict them by itself: anyone who can reach an endpoint that serves the namespace can call every method;
* These methods can consume significant resources and should be used carefully in production environments;
* Access should be restricted to trusted operators and developers only.

#### Performance Considerations

* Tracing methods (`debug_traceBlock`, `debug_traceBlockByHash`, `debug_traceBlockByNumber`, `debug_traceTransaction`, `debug_traceCall`, `debug_traceCallMany`) support streaming for large results to reduce memory usage
* The `AccountRangeMaxResults` constant limits account range queries to 8192 results, or 256 when storage is included;
* Memory and garbage collection (GC) control methods allow fine-tuning of node performance.
* Some methods like `debug_accountRange` have compatibility layers for both Geth and legacy Erigon parameter formats.

#### Integration with Erigon Architecture

* Debug methods leverage Erigon's temporal database for historical state access;
* The implementation uses `kv.TemporalRoDB` for efficient historical queries;
* Tracing functionality integrates with Erigon's execution engine and EVM implementation.

#### Usage in Development and Testing

* These methods are essential for debugging transaction execution issues;
* Storage range methods help analyze contract state changes;
* Memory management methods assist in performance optimization and resource monitoring.

***

## Conventions

* **Block selectors.** Where a method takes a block number or tag, the tags are `"earliest"` (the lowest block the node keeps: block 0 unless blocks are pruned), `"latest"`, `"safe"`, `"finalized"`, `"latestExecuted"` and `"pending"`. Where it also takes a hash, an EIP-1898 object (`{"blockHash": …}` or `{"blockNumber": …}`) is accepted too. The `debug_trace*` methods reject `"pending"` with `-32602`.
* **Integers.** Parameters described as `Integer` are JSON numbers, for example `1`. A hex string such as `"0x1"` is rejected.
* **Pruned history.** A request that needs blocks, receipts or state history outside the retention window fails with `4444` and the message `Pruned history unavailable: old data not available due to pruning: … available from block N`.

## JSON-RPC Specification

### debug\_getRawReceipts

Returns an array of EIP-2718 binary-encoded receipts from a single block.

#### Parameters

| Parameter     | Type                    | Description                                                        |
| ------------- | ----------------------- | ------------------------------------------------------------------ |
| blockNrOrHash | QUANTITY \| TAG \| DATA | Block number, tag, block hash or EIP-1898 object. `"pending"` returns `null` while the node has a pending block, and the latest executed block otherwise |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_getRawReceipts","params":["0x123456"],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```



#### Returns

| Type          | Description                                  |
| ------------- | -------------------------------------------- |
| Array of DATA | Array of EIP-2718 binary-encoded receipts, `[]` for a block without transactions, or `null` if the block is not found |

### debug\_getRawHeader

Returns the RLP-encoded header of a block.

#### Parameters

| Parameter     | Type                    | Description                                                                  |
| ------------- | ----------------------- | ---------------------------------------------------------------------------- |
| blockNrOrHash | QUANTITY \| TAG \| DATA | Block number, tag, block hash or EIP-1898 object. `"pending"` returns `0x` while the node has a pending block, and the latest executed block otherwise |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_getRawHeader","params":["0x123456"],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

#### Returns

| Type | Description                                                 |
| ---- | ----------------------------------------------------------- |
| DATA | RLP-encoded block header, or `0x` if the block is not found |

### debug\_getRawBlock

Returns the RLP-encoded block, including its transactions.

#### Parameters

| Parameter     | Type                    | Description                                                                  |
| ------------- | ----------------------- | ---------------------------------------------------------------------------- |
| blockNrOrHash | QUANTITY \| TAG \| DATA | Block number, tag, block hash or EIP-1898 object. `"pending"` returns `0x` while the node has a pending block, and the latest executed block otherwise |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_getRawBlock","params":["0x123456"],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

#### Returns

| Type | Description                                          |
| ---- | ---------------------------------------------------- |
| DATA | RLP-encoded block, or `0x` if the block is not found |

### debug\_getRawBlockAccessList

Returns the RLP-encoded block access list ([EIP-7928](https://eips.ethereum.org/EIPS/eip-7928)) of a block. The JSON form of the same list is returned by `eth_getBlockAccessList`.

#### Parameters

| Parameter     | Type                    | Description                                                                  |
| ------------- | ----------------------- | ---------------------------------------------------------------------------- |
| blockNrOrHash | QUANTITY \| TAG \| DATA | Block number, tag, block hash or EIP-1898 object. A hash may select a non-canonical block unless `requireCanonical` is set |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_getRawBlockAccessList","params":["latest"],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

#### Returns

| Type | Description                                                                                                                                                                                                                                                                                                        |
| ---- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| DATA | RLP-encoded block access list. A list that is not stored is regenerated. The call fails with error code `-32001` (`Resource not found`) for an unknown or pending block or a block before Amsterdam, and with `4444` (`Pruned history unavailable`) when the history needed to regenerate the list has been pruned or the list of a non-canonical block is not stored |

### debug\_getRawTransaction

Returns the EIP-2718 binary encoding of a transaction included in a block. Transactions that are only in the transaction pool are not returned.

#### Parameters

| Parameter | Type           | Description             |
| --------- | -------------- | ----------------------- |
| txHash    | DATA, 32 bytes | Hash of the transaction |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_getRawTransaction","params":["0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

#### Returns

| Type | Description                                                         |
| ---- | ------------------------------------------------------------------- |
| DATA | Binary-encoded transaction, or `0x` if the transaction is not found |

### debug\_getRawTransactions

Returns an array of EIP-2718 binary-encoded transactions from a single block, in block order. Each item is the same encoding that `debug_getRawTransaction` returns for that transaction.

#### Parameters

| Parameter     | Type                    | Description                                                        |
| ------------- | ----------------------- | ------------------------------------------------------------------ |
| blockNrOrHash | QUANTITY \| TAG \| DATA | Block number, tag, block hash or EIP-1898 object. `"pending"` returns `null` while the node has a pending block, and the latest executed block otherwise |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_getRawTransactions","params":["0x123456"],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

#### Returns

| Type          | Description                                  |
| ------------- | -------------------------------------------- |
| Array of DATA | Array of EIP-2718 binary-encoded transactions, `[]` for a block without transactions, or `null` if the block is not found |

### debug\_getBadBlocks

Returns the most recent bad blocks that the node has seen and rejected.

#### Parameters

None

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_getBadBlocks","params":[],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

#### Returns

| Type            | Description                                                                                                                                                                                               |
| --------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Array of Object | One object per bad block, with the fields `hash` (block hash), `block` (the block with full transaction objects, as in `eth_getBlockByHash`) and `rlp` (RLP-encoded block). Empty array if there are none |

### debug\_accountRange

Returns the accounts in the state at the end of a block, in address order, starting at `start`. Unlike Geth, which orders accounts by the keccak256 hash of their address, Erigon orders them by the address itself.

#### Parameters

| Parameter      | Type            | Description                                                 |
| -------------- | --------------- | ----------------------------------------------------------- |
| blockNrOrHash  | QUANTITY \| TAG \| DATA | Block number, tag, block hash or EIP-1898 object. `"pending"` is not supported |
| start          | DATA            | Address (20 bytes) or address prefix (1 to 19 bytes) to start from. An empty value and a 32-byte hash are rejected. An array of byte values, such as `[1]`, is also accepted but deprecated |
| maxResults     | Integer         | Maximum number of accounts: at most 8192 with `excludeStorage`, otherwise at most 256. `0` or a negative value means the maximum |
| excludeCode    | BOOLEAN         | If true, exclude byte code from results                     |
| excludeStorage | BOOLEAN         | If true, exclude storage from results                       |
| incompletes    | BOOLEAN         | (optional) Accepted but ignored                             |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_accountRange","params":["0xaaaaa","0x01",1,true,true,true],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```



#### Returns

| Type   | Description                                        |
| ------ | -------------------------------------------------- |
| Object | `root`: state root, hex without `0x`. `accounts`: map from address to `{balance, nonce, root, codeHash, code, storage, address, key}`, where `balance` is a decimal string, `nonce` a JSON number, `key` the keccak256 hash of the address, and `code` and `storage` are omitted when excluded or empty. `next`: the address where the next page starts, in hex, to pass as `start`; omitted on the last page |

### debug\_accountAt

Returns account information at a specific block and transaction index.

#### Parameters

| Parameter | Type           | Description                        |
| --------- | -------------- | ---------------------------------- |
| blockHash | DATA, 32 Bytes | Hash of the block                  |
| txIndex   | Integer        | Transaction index within the block. The state is read before this transaction runs; the number of transactions in the block selects the state at the end of the block. A larger index returns `-32602` |
| address   | DATA, 20 Bytes | Account address                    |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_accountAt","params":["0x123456...",1,"0x123456..."],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```



#### Returns

| Type   | Description                                           |
| ------ | ----------------------------------------------------- |
| Object | `balance`, `nonce`, `code` and `codeHash` of the account; zero values for an account that does not exist. `null` if the block hash is not known; an error if the block is not canonical |

### debug\_accountInfoAt

Returns the balance, nonce and code of an account immediately after a transaction, before any end-of-block rewards. `debug_accountAt` reads the state before the transaction.

#### Parameters

| Parameter | Type | Description |
| --------- | ---- | ----------- |
| block | QUANTITY, TAG or HASH | Canonical block number, tag or hash. Pending blocks are unsupported. |
| txIndex | Integer or QUANTITY | Zero-based index of a transaction in the block. An out-of-range index returns `-32602`. |
| address | DATA, 20 Bytes | Account address |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_accountInfoAt","params":["0x123456","0x0","0x0000000000000000000000000000000000000001"],"id":1}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

#### Returns

| Type | Description |
| ---- | ----------- |
| Object | `balance` and `nonce` as hex quantities and `code` as hex bytes. A missing account returns `{"balance":"0x0","nonce":"0x0","code":"0x"}`. Pruned history returns error `4444`. |

### debug\_getModifiedAccountsByNumber

Returns the accounts modified in a block, or in a range of blocks, selected by number. With one parameter, the accounts modified in that block. With two, the accounts modified in the blocks after `startNumber` up to and including `endNumber`, as in Geth. `startNumber` must be lower than `endNumber`, and neither can be above the latest executed block.

#### Parameters

| Parameter   | Type            | Description                        |
| ----------- | --------------- | ---------------------------------- |
| startNumber | QUANTITY \| TAG | Block number or tag; `"pending"` means the latest executed block |
| endNumber   | QUANTITY \| TAG | (optional) End block number or tag |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_getModifiedAccountsByNumber","params":["0xccccd","0xcccce"],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```



#### Returns

| Type                    | Description                                                                                          |
| ----------------------- | ---------------------------------------------------------------------------------------------------- |
| Array of DATA, 20 Bytes | Array of modified account addresses, or `null` if no account changed in the range (same as Geth)     |

### debug\_getModifiedAccountsByHash

Returns the accounts modified in a block, or in a range of blocks, selected by hash. The range rules are those of `debug_getModifiedAccountsByNumber`. Both blocks must be canonical.

#### Parameters

| Parameter | Type           | Description                      |
| --------- | -------------- | -------------------------------- |
| startHash | DATA, 32 Bytes | Hash of the block, or of the block before the range |
| endHash   | DATA, 32 Bytes | (optional) Hash of the last block of the range |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_getModifiedAccountsByHash","params":["0x2a1af0...","0x4e3d3e..."],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```



#### Returns

| Type                    | Description                                                                                          |
| ----------------------- | ---------------------------------------------------------------------------------------------------- |
| Array of DATA, 20 Bytes | Array of modified account addresses, or `null` if no account changed in the range (same as Geth)     |

### debug\_storageRangeAt

Returns information about a range of storage locations for a contract address.

#### Parameters

| Parameter       | Type              | Description                             |
| --------------- | ----------------- | --------------------------------------- |
| block           | QUANTITY, TAG or HASH | Canonical block number, tag or hash. Pending blocks are unsupported. |
| txIndex         | Integer           | Transaction index in the block. The storage is read before this transaction runs; a larger index than the number of transactions returns `-32602` |
| contractAddress | DATA, 20 Bytes    | Contract address                        |
| keyStart        | DATA              | Storage key, or key prefix, to start from |
| maxResult       | Integer           | Maximum number of values to retrieve; a negative value means 0 |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_storageRangeAt","params":["0xd3f185...",1,"0xb734c7...","0x00",2],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```



#### Returns

| Type   | Description                                         |
| ------ | --------------------------------------------------- |
| Object | `storage`: map from the keccak256 hash of each slot to `{key, value}`. `nextKey`: the slot where the next page starts, or `null` on the last page. By default slots are ordered by the slot itself; with `--rpc.gethcompat` they are ordered by their hash, as in Geth, and `keyStart` and `nextKey` refer to that order. An unknown block hash returns `{"storage": null, "nextKey": null}`; a block number above the head returns a `block not found` error |

### Tracing methods

The `debug_trace*` methods re-execute transactions and return Geth-style traces. They share a trace configuration object, the last parameter of each method.

#### Trace configuration

Member names are matched case-insensitively. Unknown members are ignored, except in the `blockOverrides` of `debug_traceCall`, where an unknown member returns `-32602`.

| Member | Type | Description |
| --- | --- | --- |
| `tracer` | String | Name of a built-in tracer, or JavaScript code of a custom tracer. Omit it for the struct logger. A name that is not built in and does not compile as JavaScript returns `tracer not found: …` |
| `tracerConfig` | Object | Options of the selected tracer; see [Built-in tracers](#built-in-tracers) |
| `timeout` | String | Go duration, for example `"10s"`. It can only lower the server limit `--rpc.evmtimeout` (default `5m`) |
| `enableMemory`, `disableStack`, `disableStorage`, `enableReturnData` | Boolean | Struct logger options: include memory, omit the stack, omit storage, include return data |
| `limit` | Integer | Struct logger: maximum number of steps to record; `0` means no limit and a negative value returns `-32602`. Execution continues after the limit |
| `stateOverrides` | Object | State overrides in the `eth_call` format, applied before execution |
| `blockOverrides` | Object | Block overrides in the `eth_call` format. `beaconRoot`, `withdrawals` and `blockHash` return `-32602`, and in `debug_traceCall` so does `difficulty` after the Merge. `debug_traceCallMany` accepts `blockHash` and ignores `beaconRoot` and `withdrawals` |
| `txIndex` | QUANTITY | `debug_traceCall` only: run the call on the state before transaction `txIndex` of the selected block instead of the state at its end. An index above the number of transactions returns `-32602` |
| `noRefunds` | Boolean | Turns off gas refunds |

#### Struct logger

Without `tracer`, a transaction trace is an object with:

* `gas`: gas used by the transaction, as in its receipt, as a JSON number;
* `failed`: whether the execution failed;
* `returnValue`: the return data, or the revert data when the execution reverted, as `0x…`;
* `structLogs`: one entry per executed operation;
* from Amsterdam, `regularGasUsed`, `stateGasUsed` and `gasRefund`.

Each `structLogs` entry has `pc`, `op`, `gas`, `gasCost` and `depth` (JSON numbers, `op` a mnemonic), and:

* `stack`: stack words as hex quantities, bottom first; omitted with `disableStack`;
* `memory`: memory as 32-byte words; only with `enableMemory`, and omitted when empty;
* `returnData`: only with `enableReturnData`, and omitted when empty;
* `storage`: on `SLOAD` and `SSTORE`, the slots of the current contract read or written so far; omitted with `disableStorage`;
* `refund`: the refund counter, when not zero;
* `error`: on the step that halts exceptionally, whose `gasCost` is then `0`;
* from Amsterdam, `stateGasCost` and `stateGasReservoir`, when not zero.

#### Built-in tracers

| Tracer | `tracerConfig` |
| --- | --- |
| `callTracer` | `onlyTopCall`, `withLog`, `includePrecompiles` (default `true`) |
| `flatCallTracer` | `convertParityErrors`, `includePrecompiles` |
| `prestateTracer` | `diffMode`, `disableCode`, `disableStorage`, `includeEmpty` |
| `erc7562Tracer` | `ignoredOpcodes`, `withLog` |
| `4byteTracer`, `keccak256PreimageTracer`, `noopTracer` | none |
| `muxTracer` | an object that maps tracer names to their configuration |

JavaScript tracers: `bigramTracer`, `evmdisTracer`, `opcountTracer`, `trigramTracer`, `unigramTracer`, and the legacy versions `callTracerLegacy`, `prestateTracerLegacy`, `4byteTracerLegacy` and `noopTracerLegacy`.

`callTracer` frames omit `value` on `STATICCALL`, `to` on a failed `CREATE` or `CREATE2`, and `output` when it is empty. A reverted frame keeps the revert data in `output` and, when it can be decoded, the reason in `revertReason`. With `withLog`, logs of a failed frame and of its descendants are dropped. Each log has an `index` that is the log's index **within the block**, matching `eth_getLogs` and the receipts, in `debug_traceTransaction` and `debug_traceBlockByNumber`/`ByHash`; `debug_traceCall` counts from `0x0`, and `debug_traceCallMany` counts within each bundle. Each log also has a `position`: the number of entries in the frame's `calls` before the log, which gives the order of logs and `calls` within the frame. Calls that are not in the output, because of `onlyTopCall` or `includePrecompiles: false`, are not counted. The root frame reports the transaction gas limit as `gas` and the receipt gas as `gasUsed`.

From Amsterdam, `callTracer` frames also have these fields:

| Field | Frames | Description |
| --- | --- | --- |
| `stateGasReservoir` | all | State gas reservoir when the frame starts |
| `regularGasUsed` | all | Root frame: execution gas of the transaction, after the gas floor and before refunds. Other frames: execution gas of the frame and its descendants, without state gas |
| `stateGasUsed` | all | Root frame: state gas the transaction adds to the block. Other frames: net state gas of the frame and its descendants, which can be negative (`-0x…`) and is `0x0` after a revert or halt |
| `gasRefund` | root | Gas refund after its cap and before the gas floor |

In a frame transaction (EIP-8141), only the root has `regularGasUsed`, and only the root and the transaction's own frames have `stateGasUsed`; calls nested in those frames have neither.

`erc7562Tracer` returns a call tree like `callTracer`, where each frame also lists the opcodes it ran, the storage slots and transient slots it accessed and the code sizes it looked up, for the ERC-7562 validation rules; the root frame lists the `KECCAK256` preimages of the whole transaction. `ignoredOpcodes` replaces the default list of opcodes left out of `usedOpcodes`. A trace past 64 MiB fails with `trace exceeds the size limit`.

`keccak256PreimageTracer` returns an object that maps the hash of each `KECCAK256` operation of the transaction to its input. An operation whose input needs more than 1 MiB of zero padding past the end of memory is left out. The same 64 MiB limit applies.

#### Errors

* An unknown transaction returns the error `transaction not found`, not `null`.
* An unknown block returns an error. A block hash that is known but not canonical returns `-32603`.
* The genesis block cannot be traced: `genesis is not traceable`.
* A block that is not executed yet returns `block N is not executed (last executed: M)`.
* In `debug_traceBlockByNumber` and `debug_traceBlockByHash`, a transaction whose trace fails does not stop the block: its entry carries `error` instead of `result`, or next to a partial `result` if the tracer had already started to write it. A transaction that reaches the trace timeout does: the request fails with `execution timeout`.

### debug\_traceBlock

Returns Geth style transaction traces for an RLP-encoded block, which the node does not need to know. The canonical block, once it is executed and while its own history is kept, is traced as `debug_traceBlockByHash` traces it. Any other block is traced on the state at the end of its parent, which must be a canonical, executed block whose state history is kept, and its header is checked against that parent: from the merge on, and on a proof-of-stake parent, it must pass the proof-of-stake header checks, as in `engine_newPayload`, and before the merge the proof-of-work header checks other than the difficulty and the seal. A block with more transactions than its gas limit fits at the least gas a transaction uses is refused, as in `engine_newPayload`. The block's system calls run before its transactions, which share the block's gas and blob gas limits as in block execution: a transaction that cannot run gets an error in its own entry, and the first one that asks for more gas or blob gas than the earlier ones left gets an error in its own entry and ends the answer. Such a request ends as a whole at the server's EVM timeout (`--rpc.evmtimeout`), which also bounds the size of the answer. Two cases are refused for a block traced on its parent: block 1 of an AuRa chain, and `NoRefunds` before Amsterdam.

On Gnosis, a block from 1,300 up to the merge that is traced on its parent also needs the logs and the state history from block 1,299.

#### Parameters

| Parameter | Type              | Description                 |
| --------- | ----------------- | --------------------------- |
| block     | DATA              | RLP-encoded block           |
| config    | Object (optional) | Trace configuration options |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_traceBlock","params":["0xf9...",{}],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```



#### Returns

| Type  | Description                        |
| ----- | ---------------------------------- |
| Array | Array of transaction trace objects |

### debug\_traceBlockByHash

Returns Geth style transaction traces for a block by hash.

#### Parameters

| Parameter | Type              | Description                 |
| --------- | ----------------- | --------------------------- |
| hash      | DATA, 32 Bytes    | Hash of a canonical block   |
| config    | Object (optional) | [Trace configuration](#trace-configuration) |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_traceBlockByHash","params":["0x123456...",{}],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

#### Returns

| Type  | Description                        |
| ----- | ---------------------------------- |
| Array | One object per transaction, in block order: `{"txHash": …, "result": …}`, where `result` is the transaction trace. System calls of the block are not traced |

### debug\_traceBlockByNumber

Returns Geth style transaction traces for a block by number.

#### Parameters

| Parameter   | Type              | Description                 |
| ----------- | ----------------- | --------------------------- |
| blockNumber | QUANTITY \| TAG   | Block number or tag; `pending` is not supported (`-32602`) |
| config      | Object (optional) | [Trace configuration](#trace-configuration) |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_traceBlockByNumber","params":["0x123456",{}],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

#### Returns

| Type  | Description                        |
| ----- | ---------------------------------- |
| Array | As in `debug_traceBlockByHash` |

### debug\_traceTransaction

Returns a Geth-style transaction trace.

#### Parameters

| Parameter | Type              | Description                  |
| --------- | ----------------- | ---------------------------- |
| hash      | DATA, 32 Bytes    | Hash of transaction to trace |
| config    | Object (optional) | [Trace configuration](#trace-configuration) |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_traceTransaction","params":["0x123456...",{}],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

#### Returns

| Type   | Description              |
| ------ | ------------------------ |
| Object | Transaction trace: the [struct logger](#struct-logger) output, or the output of the selected tracer |

### debug\_traceCall

Returns a Geth-style trace of a call executed on the state at the end of the selected block, or before one of its transactions with `txIndex`. Simulated changes are discarded.

#### Parameters

| Parameter     | Type                    | Description                                           |
| ------------- | ----------------------- | ----------------------------------------------------- |
| args          | Object                  | Call object, as in `eth_call`: `from`, `to`, `gas`, `gasPrice`, `maxFeePerGas`, `maxPriorityFeePerGas`, `maxFeePerBlobGas`, `value`, `data` or `input`, `nonce`, `accessList`, `chainId`, `blobVersionedHashes`, `authorizationList`. A `chainId` that does not match the chain is rejected. Without `gas`, the call gets `--rpc.gascap` |
| blockNrOrHash | QUANTITY \| TAG \| DATA | (optional) Block number, tag, hash of a canonical block or EIP-1898 object; default `"latest"`. `pending` is not supported (`-32602`) |
| config        | Object (optional)       | [Trace configuration](#trace-configuration) |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_traceCall","params":[{"to":"0x123456..."},"latest",{}],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

#### Returns

| Type   | Description       |
| ------ | ----------------- |
| Object | Trace of the call, shaped as in `debug_traceTransaction` |

### debug\_traceCallMany

Traces bundles of calls executed one after the other, each on the state left by the previous ones.

All calls of a request share one `--rpc.gascap` budget: a gas limit above the gas the earlier calls left is reduced to it, and a call that finds the budget used up, or left with less than its intrinsic gas, ends the request with `-38026`. With `--rpc.gascap=0` there is no budget.

#### Parameters

| Parameter       | Type              | Description                                        |
| --------------- | ----------------- | -------------------------------------------------- |
| bundles         | Array             | Bundles `{"transactions": [call objects], "blockOverride": block overrides}`. The call objects are as in `debug_traceCall`. The block number and timestamp grow by one after each bundle. A request without any transaction returns `empty bundles` |
| simulateContext | Object            | `blockNumber`: block number, tag, hash or EIP-1898 object (required; `pending` returns `-32602`). `transactionIndex` (optional Integer): run on the state before that transaction of the block; omitted or `-1` means the state at the end of the block |
| config          | Object (optional) | [Trace configuration](#trace-configuration); `stateOverrides` and `blockOverrides` apply before the first bundle |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_traceCallMany","params":[[{"transactions":[...]}],{"blockNumber":"latest"},{}],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

#### Returns

| Type  | Description                            |
| ----- | -------------------------------------- |
| Array | One array per bundle, with one trace per call, shaped as in `debug_traceCall` |

### debug\_executionWitness

Returns the execution witness of a block: the state, code and headers needed to execute it without the full state. The node needs the commitment history (`--prune.include-commitment-history`), or the witness cache flags described in [Configuring Erigon](../fundamentals/configuring-erigon.mdx). On Gnosis, a block from 1,300 up to the merge also needs the logs and the state history from block 1,299.

#### Parameters

| Parameter     | Type                    | Description |
| ------------- | ----------------------- | ----------- |
| blockNrOrHash | QUANTITY \| TAG \| DATA | Block number, tag, block hash or EIP-1898 object. `pending` is not supported |
| mode          | String (optional)       | `"legacy"` or `"canonical"`. The modes differ in the trie nodes and code they include: for example, `canonical` holds only code that existed before the block. A node that serves witnesses only from its cache supports `"legacy"` only |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_executionWitness","params":["latest"],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

#### Returns

| Type   | Description |
| ------ | ----------- |
| Object | `state`: RLP-encoded trie nodes. `codes`: bytecodes read during execution. `keys`: the accessed addresses and storage slots. `headers`: RLP-encoded headers from the oldest ancestor read by `BLOCKHASH` up to the parent |

With `--witness.cache.blocks`, `debug_subscribe("executionWitnesses")` pushes the witness of each new block over WebSocket.

Without `--witness.cache.head-capture`, the call fails with `4444` (`Pruned history unavailable`) when the commitment history of the block is not kept and its witness is not in the cache.

### debug\_intermediateRoots

Returns the state root after each transaction of a canonical block. Every root includes the block's initial system calls (EIP-4788 and EIP-2935); withdrawals and requests processed after the last transaction are not included. The node needs commitment history, so sync it with:

```bash
--prune.include-commitment-history
```

The call fails with `4444` (`Pruned history unavailable`) on a node that does not keep commitment history, and for a block whose commitment history, state history or body is no longer kept.

On Gnosis, a block from 1,300 up to the merge also needs the logs and the state history from block 1,299.

#### Parameters

| Parameter | Type           | Description                      |
| --------- | -------------- | -------------------------------- |
| blockHash | DATA, 32 Bytes | Hash of a canonical block        |
| config    | Object         | Trace config (optional, ignored) |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_intermediateRoots","params":["0x...",{}],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```



#### Returns

| Type                    | Description                                                              |
| ----------------------- | ------------------------------------------------------------------------ |
| Array of DATA, 32 Bytes | One state root per transaction, in block order; empty for an empty block |

### debug\_setMemoryLimit

Sets the GOMEMLIMIT for the process.

#### Parameters

| Parameter | Type     | Description           |
| --------- | -------- | --------------------- |
| limit     | Integer  | Memory limit in bytes. A negative value leaves the limit unchanged |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_setMemoryLimit","params":[8589934592],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```



#### Returns

| Type     | Description           |
| -------- | --------------------- |
| Integer  | Previous memory limit |

### debug\_setHead

Rewinds the local chain to the given block number. This is a destructive operation: blocks above the new head must be processed again.

#### Parameters

| Parameter | Type     | Description                                                                                                   |
| --------- | -------- | ------------------------------------------------------------------------------------------------------------- |
| number    | QUANTITY | Block number of the new head. It must not be above the current head, and its state history must not be pruned |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_setHead","params":["0x123456"],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```

#### Returns

| Type | Description                            |
| ---- | -------------------------------------- |
| null | Returns `null` on success, or an error |

### debug\_setGCPercent

Sets the garbage collection target percentage.

#### Parameters

| Parameter | Type     | Description                                |
| --------- | -------- | ------------------------------------------ |
| v         | Integer  | GC percentage (negative value disables GC) |

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_setGCPercent","params":[100],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```



#### Returns

| Type     | Description                    |
| -------- | ------------------------------ |
| Integer  | Previous GC percentage setting |

### debug\_freeOSMemory

Forces a garbage collection to free OS memory.

#### **Parameters**

None

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_freeOSMemory","params":[],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```



#### Returns

| Type | Description     |
| ---- | --------------- |
| null | No return value |

### debug\_gcStats

Returns garbage collection statistics.

#### **Parameters**

None

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_gcStats","params":[],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```



#### Returns

| Type   | Description          |
| ------ | -------------------- |
| Object | GC statistics object |

### debug\_memStats

Returns detailed runtime memory statistics.

#### **Parameters**

None

#### Example

```bash
curl -s --data '{"jsonrpc":"2.0","method":"debug_memStats","params":[],"id":"1"}' -H "Content-Type: application/json" -X POST http://localhost:8545
```



#### Returns

| Type   | Description                      |
| ------ | -------------------------------- |
| Object | Runtime memory statistics object |
