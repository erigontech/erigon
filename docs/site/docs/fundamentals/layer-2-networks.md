---
title: "Layer 2 Networks"
description: "Using Erigon as the L1 node and consensus layer for an Optimism op-node."
sidebar_position: 9
---

# Layer 2 Networks

### Running an Op-Node alongside Erigon

To run an op-node alongside Erigon, follow these steps:

1.  **Start Erigon with Caplin Enabled**: If Caplin is running as the consensus layer (CL), use `--caplin.prune.sidecars=131072` (262144 on Gnosis and Chiado) to backfill and keep the blobs of the sidecar window (about 18 days on mainnet), which is critical for proper synchronization with the op-node, assuming you start from a snapshot.

    ```bash
    ./build/bin/erigon --caplin.prune.sidecars=131072
    ```
2. **Run the Op-Node**: Configure the op-node with the `--l1.trustrpc` flag to trust the Erigon RPC layer as the L1 node. This setup ensures smooth communication and synchronization.

This configuration enables the op-node to function effectively with Erigon serving as both the L1 node and the CL.
