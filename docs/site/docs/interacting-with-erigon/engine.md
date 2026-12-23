---
title: "engine"
description: "Engine API for consensus layer communication, used by CL clients post-Merge."
sidebar_position: 3
---

# engine

The Engine API is a standardized JSON-RPC interface defined by the Ethereum specification. Its purpose is to enable secure and structured communication between the Consensus Layer (CL) client and the Execution Layer (EL) client in the post-Merge Proof-of-Stake architecture.

The Engine API replaced older `eth_` methods for consensus communication. It is only required when running Erigon with an external consensus client like Prysm, Lighthouse, or Teku, as these external clients communicate exclusively through this interface.

For API usage refer to the below official resources:

* [https://ethereum.org/en/developers/docs/apis/json-rpc/](https://ethereum.org/en/developers/docs/apis/json-rpc/)
* [https://ethereum.github.io/execution-apis/](https://ethereum.github.io/execution-apis/)

#### Default Erigon Behavior (Caplin)

By default, Erigon runs its own embedded consensus layer client, Caplin. For optimized performance, Caplin bypasses the Engine API and uses direct internal calls to communicate with Erigon's execution layer.

You can optionally force Caplin to use the Engine API interface by setting the `--caplin.use-engine-api` flag. When this flag is active, Caplin connects via the same [JWT](../fundamentals/jwt)-authenticated HTTP endpoint used by external CL clients.

#### Engine API Functionality

When in use (with external CL clients), the Engine API provides essential methods for Proof-of-Stake operations:

* Payload Execution: `engine_newPayloadV1` to `engine_newPayloadV5` validate and execute blocks sent by the CL. V5, for Amsterdam, also carries the block access list.
* Fork Choice Updates: `engine_forkchoiceUpdatedV1` to `engine_forkchoiceUpdatedV4` update the chain head and trigger block building.
* Payload Retrieval: `engine_getPayloadV1` to `engine_getPayloadV6` retrieve built blocks for the CL to propose.
* Payload Bodies: `engine_getPayloadBodiesByHashV1/V2` and `engine_getPayloadBodiesByRangeV1/V2` fetch historical data. V2 also returns block access lists.
* Blob Retrieval: `engine_getBlobsV1` to `engine_getBlobsV3` retrieve blobs by versioned hash. `engine_getBlobsV4` takes a cell mask as its second argument and returns only the selected cells and their proofs, not the blobs.
* Client Information: `engine_getClientVersionV1` and `engine_exchangeCapabilities`.

#### Configuration and Security

For security, the Engine API listens on port 8551 by default and requires JWT authentication.

* A JWT secret is automatically generated and saved in the file `jwt.hex` within your data directory.
* This secret must be shared with your external consensus layer client to establish secure communication.
* If your CL client runs on a different machine, you must expose the API using `--authrpc.addr 0.0.0.0` and configure virtual hosts appropriately with `--authrpc.vhosts`.
* Every request on this port needs a valid JWT, including `/health`.
* The port also serves the Engine REST API with Simple Serialize (SSZ) bodies under `/engine/v1/`, following [execution-apis#793](https://github.com/ethereum/execution-apis/pull/793). Fork-specific requests name the fork in the `Eth-Execution-Version` header.
* Clients can use HTTP/2 without TLS (h2c with prior knowledge).
* `--rpc.batch.limit` caps JSON-RPC batches on this port too.
* GraphQL is not served on this port. HTTP responses on it are never compressed. With `--ws`, WebSocket responses on it follow `--ws.compression`, which is on by default.
