# EEZ node operations interface

[openrpc.json](openrpc.json) specifies the `eez` namespace: the status methods and the structured event stream of the EEZ roles a node runs (follower, sequencer, composer, prover client, attester and the cross-chain fronts), and the follower's and sequencer's queries. Every role process serves its own: an Erigon node on its JSON-RPC endpoints, the attester on the server of `--rpc`. [metrics.md](metrics.md) lists the roles' Prometheus metrics.

## Encoding

- Method results follow the `eth_` conventions: quantities as hex strings, hashes and addresses as `0x` hex.
- Event fields carry the values the node logs: integers as JSON numbers, hashes and addresses as `0x` hex, durations as integer milliseconds.
- Consumers ignore fields they do not know.

## Event stream

`eez_subscribe("events", options)` over WebSocket returns a subscription id; events arrive as `eez_subscription` notifications. The stream carries every `eez.*` event the node logs, whatever its log verbosity.

- **Sequence.** `seq` grows by one per event across the node's whole sequence; a filtered subscription sees gaps. `stream` names the sequence: a restarted node starts a new one at 1.
- **Buffer.** The node keeps its latest events. The size is the implementation's choice and should cover at least 10 minutes at the node's usual rate.
- **Opening.** The first notification of every subscription is `eez.stream.opened`, whatever the filter. Its `seq` is that of the event before the next one delivered.
- **Resuming.** With `options.after`, the `stream` and `seq` of an event, delivery starts with the event after it and continues live. `after.seq` 0 replays every event held and needs no `stream`; any other needs one, as a restarted node numbers its events anew. `resumed` false with `after` set means events were lost: the stream changed or the buffer dropped them. Delivery then starts at the oldest event held.
- **Live only.** Without `options.after`, delivery starts with the next event.
- **Falling behind.** A subscriber that falls behind the events the node keeps gets `eez.stream.opened` again, `resumed` false, and continues from the oldest event held.
- **Stability.** The events typed in `Event` keep their names and fields within a major version. Any other `eez.*` event carries untyped fields that may change.

## Versioning

`info.version` follows semantic versioning. Removing or renaming a typed event or field, or changing its meaning, takes a major version; adding one, a minor version. `eez.stream.opened` reports the version the node serves.
