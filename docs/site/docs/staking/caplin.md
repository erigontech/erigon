---
title: "Using Caplin as Validator"
description: "Configure Erigon's embedded consensus layer to act as a full validator node without any external CL dependency."
sidebar_position: 1
---

# Using Caplin as Validator

Caplin, the Erigon embedded Consensus Layer, is also suitable for staking. However, it is required to pair it with a **validator key manager**, such as Lighthouse or Teku, since it doesn't have a native key management system.

This guide explains how to use Erigon with its embedded Caplin consensus layer and Lighthouse as the validator client for staking on Ethereum.

## 1. Start Erigon with Caplin

The following command starts Erigon with the embedded Caplin consensus layer with the beacon API on:

```bash
erigon \
  --datadir=/data/erigon \
  --http \
  --http.addr=0.0.0.0 \
  --http.port=8545 \
  --http.api=engine,eth,net,web3 \
  --ws \
  --ws.port=8546 \
  --caplin.enable-upnp \
  --caplin.discovery.addr=0.0.0.0 \
  --caplin.discovery.port=4000 \
  --caplin.discovery.tcpport=4001 \
  --caplin.discovery.quicport=4002 \
  --beacon.api=beacon,validator,builder,config,debug,events,node,lighthouse 
```

**Flags Explanation**:

* Execution Layer (Erigon):
  * `--http.api=engine,eth,net,web3`: enables the necessary APIs for external clients and Caplin.
  * `--ws`: enables WebSocket-based communication (optional).
* Consensus Layer (Caplin):
  * `--caplin.discovery.addr` and `--caplin.discovery.port`: configure Caplin's gossip and discovery layer.
  * `--beacon.api=beacon,validator,builder,config,debug,events,node,lighthouse`: enables all possible API endpoints for the validator client.

## 2. Set Up Lighthouse Validator Client

### 2.1 Install Lighthouse

Install and run Lighthouse by following the official guide at [https://lighthouse-book.sigmaprime.io/installation.html](https://lighthouse-book.sigmaprime.io/installation.html) or use Docker:

```bash
docker pull sigp/lighthouse:latest
```

### 2.2. Create Lighthouse Validator Key Directory

```bash
mkdir -p ~/.lighthouse/validators
```

### 2.3. Run Lighthouse Validator Client

Start the validator client and connect it to the Caplin Consensus Layer (CL):

```bash
lighthouse vc \
  --network mainnet \
  --beacon-nodes http://127.0.0.1:5555 \
  --suggested-fee-recipient=<your_eth_address>
```

**Flags Explanation**:

* `--network mainnet`: Specifies the Ethereum mainnet.
* `--beacon-nodes`: Points to the Caplin beacon API at `http://127.0.0.1:5555`.
* `--suggested-fee-recipient`: Specifies your Ethereum address for block rewards.

### 2.4. Import Validator Keys

If you have existing validator keys, import them:

```bash
lighthouse account validator import --directory <path_to_validator_keys>
```

## 3. Block Production Behaviour

### 3.1. Payload Preparation Ahead of the Proposer Slot

Since v3.6, Caplin primes the execution layer one slot before the slot this node is due to propose, so the execution layer has already begun assembling a payload when the proposal is requested. Preparation is enabled by default. Use `--caplin.payload-preparation.disable` to disable it while keeping the validator API and normal block production enabled. Preparation runs when all of the following hold:

* The Beacon API is running with the `validator` namespace enabled — for example `--beacon.api=beacon,validator,...` as in the command above. Without `validator`, preparation never starts.
* A validator client has registered a fee recipient for the proposer index, which Lighthouse does through the standard `prepare_beacon_proposer` call. A node with no registered validators never does the work.
* Caplin is driving the in-process execution layer. Passing `--caplin.use-engine-api` switches Caplin onto the Engine API and **disables the Beacon API entirely** — Erigon logs `Beacon API is automatically disabled` if you also passed `--beacon.api`. Staking through Caplin is not possible in that mode: there is no `validator` namespace, so block production and duties are unavailable, not just payload preparation.

Preparation looks at most one slot ahead, and it does not alter execution-layer fork choice — it only starts the builder early. To confirm it is running, look for these lines in the Erigon log:

```text
PayloadPreparation: watching for proposals
PayloadPreparation: primed execution layer
```

Preparation starts at Capella. It supports the first Gloas slot, steady-state Gloas EMPTY paths whose execution parent is already canonical, and Gloas FULL paths. Only a proposer-specific FULL-to-EMPTY decision waits for normal production's fork-choice update. Missing or mismatched preparation keeps the normal collection window.

The metrics endpoint exposes `caplin_payload_preparation_outcomes_total{outcome="..."}` for scheduler results. Outcomes use fixed reasons such as `success`, `unregistered`, `stale_head`, `busy`, `too_early`, `late`, `needs_forkchoice`, and `unchanged`. `caplin_payload_preparation_collections_total{outcome="reused|absent|mismatch"}` records whether production reused a prepared payload ID, found no prepared payload, or found a different ID. `absent` also covers nodes where preparation is disabled or unsupported. Head hashes, slots, proposer indices, and error messages are never metric labels.

### 3.2. Fork-Choice Head Published Before the Head-State Copy

Since v3.6, Caplin publishes the head chosen by fork choice as soon as it is selected, rather than after the head beacon state has been copied. Beacon API endpoints that only need the head block identity — such as `/eth/v1/beacon/blocks/head` and `/eth/v2/debug/beacon/heads` — therefore reflect a new head sooner. Endpoints that read the head *state* are unchanged, and a node that is still syncing continues to return `503`. There is no flag for this.

### 3.3. Default Block Graffiti

Since v3.6, when the validator client does not supply a graffiti, Caplin fills it with the proposing node's connected execution and consensus clients, following the [Engine API client-identification standard](https://github.com/ethereum/execution-apis/blob/main/src/engine/identification.md). The value is a two-letter execution client code and the first four hex characters of its commit, followed by Caplin's own code `CN` and the first four hex characters of the Erigon commit — for example `EGa53eCNa53e` when Caplin is paired with Erigon. If the execution client does not answer `engine_getClientVersionV1`, or has not answered it yet, the graffiti carries the consensus half only (`CN` plus commit). The graffiti always names the locally connected execution client. An external builder's bid does not change it: the graffiti is written into the beacon body before the payload is chosen, and the winning bid replaces only the execution side of the block — so the value still identifies the proposing node's own clients, not whoever built the payload.

Since v3.8, this identification segment is also combined with a validator-client-supplied graffiti by default, rather than being replaced by it: the segment occupies a fixed offset at the start of the 32-byte field, followed by a single space and as much of the supplied graffiti as fits in the remaining bytes (19 with the execution client resolved, 25 without). A supplied value that fits alongside the segment is kept in full; a longer one is truncated, backing off to a valid UTF-8 rune boundary where possible. Set `--beacon.api.preserve-graffiti` to use the supplied graffiti exactly as given instead, with no combining or truncation.

The only way to override the default is per block, through the Beacon API: a validator client that sends a `graffiti` query parameter on a validator block-production endpoint — `GET /eth/v2/validator/blocks/{slot}` (deprecated), `GET /eth/v3/validator/blocks/{slot}` (both only before the Gloas fork) or `POST /eth/v4/validator/blocks/{slot}` — has its value combined with the identification segment as above, or used as-is with `--beacon.api.preserve-graffiti`. The parameter is read as a 32-byte hex value, as the Beacon API specification requires, and is not validated: a malformed value is not rejected. A shorter hex value is right-padded with zeros — its bytes come first, matching the identification standard's own convention, rather than the left-padding used before v3.8 — and a longer one keeps its first 32 bytes rather than its last 32. On the default combining path, an all-zero or empty value is treated the same as no graffiti supplied at all; with `--beacon.api.preserve-graffiti`, an explicit empty or all-zero query produces an all-zero graffiti instead, since that path returns the supplied value as-is rather than falling back to the identification segment. Note that a validator client which sets graffiti by default — including its own client string — now has it combined with Caplin's identification segment rather than replacing it, unless `--beacon.api.preserve-graffiti` is set.

### 3.4. Block Production Response Time

A block production request (`GET /eth/v3/validator/blocks/{slot}` before the Gloas fork, `POST /eth/v4/validator/blocks/{slot}` from Gloas on) waits until Caplin has collected the execution payload. If local collection fails, Caplin can still return a block with a valid external builder bid. Before Gloas, it uses a relay bid when the execution layer was busy, the execution layer has validated the payload of the head, the validator client's builder boost factor is not 0, and at least an eighth of the time up to the attestation deadline is left for processing the block, signing it and for the relay. A forkchoice update that stays busy fails only after about 5 seconds of retries, so for a request made at the slot start only a busy collection leaves that time. From Gloas, it uses a builder bid. Caplin gives the execution layer time to build the payload and stops polling for it before the attestation deadline, aiming to keep the last quarter of the time up to the deadline for block processing, signing and gossip. With 12-second slots, the polling targets are, counted from the start of the slot:

| Payload | Before Gloas (attestation deadline at 4 s) | Gloas (attestation deadline at 3 s) |
| --- | --- | --- |
| Prepared ahead of the slot ([3.1](#31-payload-preparation-ahead-of-the-proposer-slot)) | first poll at 0.9 s at the earliest, polling stops at 3 s | first poll at 0.65 s at the earliest, polling stops at 2.25 s |
| Not prepared | polled at about 1.3 s | polled at about 1 s |

A prepared payload is usually ready at the first poll, so the response comes soon after it. A production that starts late, or whose forkchoice update to the execution layer is slow, gets up to 500 ms of build time counted from the end of that update, but polling still stops at the prepared limit, so a very late start gets less. A request that arrives after polling has stopped is polled once, right away. These are targets, not hard limits: polling does not interrupt a call already sent to the execution layer, so a slow execution layer can delay the response past them. The deadlines are shares of the slot (one third before Gloas, one quarter from Gloas), so on networks with shorter slots, such as Gnosis Chain and Chiado, all these times are shorter.

Before Gloas, with a Maximal Extractable Value (MEV) relay configured (`--caplin.mev-relay-url`), Caplin asks the relay for a bid at the same time and waits at most 1 s for it. When a valid bid arrives that can be selected (a positive value and a non-zero builder boost factor), Caplin collects the local payload right away instead of waiting for the targets above, but not before the execution layer has had 500 ms to build it or the first poll in the table above is due, whichever comes first. The bid is then compared with this earlier, usually lower, local value, so a bid that would lose against a payload collected at the targets above can win, and a local payload that still wins has a lower value.

Set the validator client's block production timeout well above these times, with headroom for a slow execution layer. A client that gives up earlier cancels the request and misses the proposal. Each production logs `BlockProduction: ForkChoiceUpdate&GetPayload took` with the time spent on the payload, and `BlockProduction: Block produced` when the block is ready. The metrics endpoint exposes `caplin_block_production_payload_collected_seconds{window=~"prepared|unprepared"}`, the time from the slot start until the payload was collected, and `caplin_block_production_payload_poll_failures_total{reason=~"busy|unknown_payload|canceled|other"}` for payload polls that failed.
