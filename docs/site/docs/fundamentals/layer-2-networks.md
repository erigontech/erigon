---
title: "Layer 2 Networks"
description: "Using Erigon as the L1 node and consensus layer for an Optimism op-node."
sidebar_position: 9
---

# Layer 2 Networks

### Running an Op-Node alongside Erigon

To run an op-node alongside Erigon, follow these steps:

1.  **Start Erigon with Caplin enabled**. Remove `--caplin.blobs-immediate-backfill`. If the stored or pending setting includes a blob archive or a sidecar distance, omit the prune flags to keep it. For `minimal`, use the example below. To keep an existing block or state archive, repeat those `--caplin.prune.*` flags too. To keep more history than the pending or stored setting, follow the reset steps in [Caplin retention](/fundamentals/caplin#retention).

    If you start from a snapshot, use `--caplin.prune.sidecars=131072` (262144 on Gnosis and Chiado) to backfill and keep one serving window of blobs for the op-node (about 18 days on mainnet). Caplin accepts this distance if the data directory kept the default window. A larger number keeps blobs longer but does not backfill older blobs.

    ```bash
    ./build/bin/erigon --caplin.prune.sidecars=131072
    ```
2. **Run the Op-Node**: Configure the op-node with the `--l1.trustrpc` flag to trust the Erigon RPC layer as the L1 node. This setup ensures smooth communication and synchronization.

This configuration enables the op-node to function effectively with Erigon serving as both the L1 node and the CL.
