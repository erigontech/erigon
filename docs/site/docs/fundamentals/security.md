---
title: "Security"
description: "Firewall rules, API exposure best practices, and hardening recommendations."
sidebar_position: 16
---

# Security

The security practices focus heavily on the RPC Daemon since it's the primary external interface. The modular architecture allows you to run components separately, which can improve security by isolating services. For production deployments, consider using the distributed mode where services communicate via secured gRPC rather than running everything in a single process.

## Network Security

Securing your network ports is essential for protecting your Erigon node. Proper firewall configuration is the first line of defense.

Based on best practices for execution clients, your local machine's firewall settings should be configured as follows:

| **Port** | **Protocol** | **Purpose**                   | **Firewall Action**                                                                                                                      |
| -------- | ------------ | ----------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| 30303    | TCP & UDP    | Peer-to-Peer (P2P) Networking | Allow inbound and outbound traffic to enable peer discovery and connections.                                                             |
| 8545     | TCP          | JSON-RPC (Public API)         | Block all traffic _except_ from explicitly defined trusted machines. This port should never be publicly exposed without strict controls. |
| 9090     | TCP          | Private API Communication     | Block all traffic except for communication between your internal components (e.g., RPC Daemon and core node).                            |

:::note
Some hosting providers add firewall requirements and operational pitfalls on top of these. If you run on Hetzner Cloud or a Hetzner dedicated server, see the [Hetzner firewall note](/help-center/troubleshooting#hetzner-cloud--dedicated-server-firewall-note) for the ports their edge firewall must allow, and for the reserved IPv4 ranges worth blocking yourself so outbound dials do not trip their abuse detection.
:::

#### CORS Protection

When exposing public RPC endpoints (like those on port 8545), use the following practices to mitigate cross-origin attacks:

* Avoid using a wildcard `*` for Cross-Origin Resource Sharing (CORS) domains.
* Set specific hostnames or IP addresses for CORS to ensure only authorized frontend applications can interact with your RPC service.

## API Security

The RPC Daemon is the primary external interface, making API security critical. To protect against abuse, denial-of-service (DoS) attacks, OOM issues and unauthorized access, implement the following controls:

| **Security Measure** | **Description**                                                                                                                                                                                           | **Erigon Configuration**                                                                                                                                                             |
| -------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Method Allowlisting  | <p>Restrict the available RPC methods to only those strictly necessary. This significantly reduces the attack surface.</p><p>Can be applied to the <code>erigon</code> or <code>RPC Daemon</code> process.</p> | Use the `--rpc.accessList=rules.json` flag, pointing to a JSON file (e.g., `rules.json`) that specifies the allowed methods: `{"allow": ["net_version", "eth_getBlockByHash"]}`      |
| Remove Admin APIs    | Never include sensitive namespaces like `admin` or `debug` in the `--http.api` list for public-facing nodes. These APIs are intended for node operators only.                                             | Omit the `admin` and `debug` namespaces from `--http.api`.                                                                                                                           |
| Rate Limiting        | Protect against DoS attacks by limiting the processing capacity for HTTP requests and batch requests.                                                                                                               | Configure `--rpc.max.concurrency` (HTTP admission control: `0` = use `--db.read.concurrency`, `-1` = unlimited), `--rpc.batch.concurrency` and `--rpc.batch.limit`. |
| Subscription Filters | Bound what polling filters and WebSocket subscriptions can hold, to prevent Out-of-Memory (OOM) errors caused by a large number of filter requests. | <p>Tune the <code>--rpc.subscription.filters.*</code> flags. For polling filters (<code>eth_newFilter</code>, <code>eth_newBlockFilter</code> and <code>eth_newPendingTransactionFilter</code>) two limits are on by default: each filter holds at most 10000 logs, headers or transactions between polls, and a filter not polled for 5 minutes is evicted. WebSocket subscriptions (<code>eth_subscribe</code>) stream their results directly, so neither limit applies to them. Both kinds count toward a node-wide cap of 10000 live filters and subscriptions across all clients (<code>--rpc.subscription.filters.maxsubscriptions</code>). The address and topic counts of a log filter or log subscription are unlimited unless you set <code>maxaddresses</code> and <code>maxtopics</code>.</p> |
| Subscription Limits  | Cap the subscriptions one WebSocket or inter-process communication (IPC) connection may hold, and the number of WebSocket connections, so that a client cannot pin unbounded memory by subscribing repeatedly.                           | `--rpc.subscription.limit` (default `1024` per connection, `0` = unlimited) and `--ws.max.connections` (default `0` = unlimited).                                                     |
| Calls per Connection | Bound the calls and requests one WebSocket or IPC connection can hold, so that a client that does not read its answers cannot use unbounded memory. | Always on, without a flag. At most 1024 calls of a connection are in flight, counted until their answer is written; a batch counts as the calls it runs at once (`--rpc.batch.concurrency`, or one when its calls must run in order). A batch concurrency above 1024 lets one batch run more calls than that. A subscription also keeps its slot until the events that arrived before its answer are written. Later requests wait in order, and are dropped when the client closes its side of the connection. When the waiting requests hold more than 64 MiB (256 MiB on the Engine API), a WebSocket connection is closed: the client gets close code 1008 with the reason, and the metric `rpc_call_queue_rejected_total` counts it. An IPC connection stays open, but the server stops reading from it until there is room, and in that time does not see that the client left. It then also holds the request it read last, of any size, which the limit does not count. An IPC client must therefore read answers while it sends: one that first writes all its calls can get stuck. A single waiting request is accepted at any size. A call that needs a later call on the same connection to finish can wait forever at the limit, so use a second connection for it. |

### External Protection Layer (Recommended for Production)

For production environments where RPC endpoints are exposed publicly, it is strongly recommended to place the Erigon node behind a robust proxy layer. This layer should be responsible for:

* **Application-Level Filtering**: Implementing more granular logic than basic allowlists.
* **Rate Limiting**: Providing centralized, high-performance rate limiting.
* **TLS Termination**: Handling SSL/TLS encryption/decryption.
* **Monitoring and Logging**: Tracking requests for security auditing.
* **Web Application Firewalls (WAFs)**: Protecting against common web exploits.

## TLS and Authentication

**TLS Encryption**: For remote RPC Daemon deployments, enable TLS authentication. The process involves:

1. Generating certificate authority (CA) key pairs
2. Creating certificates for each instance
3. Deploying certificates to secure communication

**Private API Security**: Configure secure communication between the RPC Daemon and the Erigon instance using TLS certificates.

## Operational Security

**Dedicated User**: Run Erigon as a dedicated system user rather than root to limit potential damage from security breaches.

**Virtual Host Protection**: Set `--http.vhosts` to prevent DNS rebinding attacks. This validates the Host header to ensure requests come from authorized domains.