---
title: "net"
description: "net_ namespace: network ID, peer count, and node listening status."
sidebar_position: 5
---

# net

The `net` namespace provides network-related methods that are part of the standard Ethereum JSON-RPC API. These methods offer information about the node's network connectivity, peer count, and network version. In Erigon, the net namespace is implemented through the `NetAPI` interface and `NetAPIImpl` struct.

The `net` namespace is not in the default `--http.api` list, so add `net` to enable it. It provides essential network information that applications use to understand the node's connectivity status and network configuration.

For API usage refer to the official resource below:

* [https://ethereum.org/en/developers/docs/apis/json-rpc/](https://ethereum.org/en/developers/docs/apis/json-rpc/)

### Implementation Details

* The net namespace is implemented in `NetAPIImpl` which uses the `ethBackend` to access network information.
* `net_listening` always returns `true`, as in geth and Nethermind.
* `net_version` and `net_peerCount` require access to the backend and will return errors in `--datadir` mode when the backend is unavailable.

### Backend Dependency

* The methods `net_version` and `net_peerCount` require the `ethBackend` to be available.
* When running in `--datadir` mode or when the backend cannot be accessed, these methods will return a "not available" error.
* `net_listening` does not need the backend.

### Network Information Usage

* `net_version` is commonly used by applications to verify they're connected to the correct Ethereum network.
* `net_peerCount` helps monitor node connectivity and network health.
* `net_listening` only shows that the RPC endpoint answers; use `net_peerCount` to check the network connectivity.

### Availability and Configuration

* The net namespace is not enabled by default (the `erigon` binary's `--http.api` default is `eth,erigon,engine` and the standalone `rpcdaemon`'s is `eth,erigon`); add `net` to `--http.api` to enable it.
* These methods are available on both HTTP and WebSocket connections.
* For remote RPC Daemon setups, the `net` namespace must be explicitly enabled for health check functionality.

### Documentation References

* `net_peerCount` is the sum of the peers of all the sentries the node uses.
