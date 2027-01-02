---
title: "ots"
description: "ots_ namespace: Otterscan block explorer extensions for efficient state queries."
sidebar_position: 11
---

# ots

In addition to the standard Geth methods, Erigon includes RPC methods prefixed with `ots_` for **Otterscan**. These are specific to the Otterscan functionality integrated with Erigon.

See more details at [https://docs.otterscan.io/api-docs/ots-api](https://docs.otterscan.io/api-docs/ots-api).

## Pruned history

A request for blocks, receipts or state history outside the retention window fails with `4444` and the message `Pruned history unavailable: old data not available due to pruning: … available from block N`.
