# Cocoon's consensus model

This note describes how cocoon orders and builds L2 blocks on top of erigon's pre-confirmations
([preconfirmations.md](preconfirmations.md)). It is background for anyone working on that feature.

## Builders and proposers

Cocoon separates building a block from proposing it, using the roles of
[block production under ePBS](preconfirmations-proposal.md#block-production-under-epbs).

The builder is federated. A small committee agrees transaction order with Mysticeti, a DAG consensus, and every
member executes the same ordered stream, so every member holds the same pending block. DAG consensus does not scale
to a large validator set, so it stays on the builder side, where a bounded committee trusted for ordering is a
reasonable assumption. It gets transactions ordered quickly.

The proposer is the beacon-style consensus layer (Caplin), which proposes, attests and finalizes blocks. The
federated builder adds to the block protocol; it does not replace it. A committee that misbehaves can delay or
censor transactions, but it cannot get an invalid block finalized, because every block still goes through the
consensus layer and `newPayload` validation.

Today every cocoon node is both a builder and a proposer. Multi-node testing showed we need to separate them: a
builder committee that runs Mysticeti and pre-executes, a separate set of proposers, and followers that validate
with `newPayload` and do not pre-execute. Only the builders then hold pending state.

## A block is defined by the ordered stream

Mysticeti commits batches of transaction hashes every few hundred milliseconds. Each L2 block is defined entirely
by what was committed:

1. An open record, `BlockOpen` (`Number`, `ParentHash`, `Timestamp`, `PrevRandao`, `FeeRecipient`,
   `ParentBeaconBlockRoot`, `Withdrawals`), published by the builder paired with the block's proposer.
2. The transactions committed after it, in order.
3. An end marker, `BlockEndMarker(N, k)`, which says that block N holds the next k transactions.

Every value that affects execution travels in the stream. No builder reads its own clock or its own view of L1 to
decide what goes into a block. Inputs from L1 only enter as committed data, so an L1 reorg cannot rewrite an L2
block that has already been committed.

## Building block N

| Step | Builder paired with the proposer | Other builders |
|---|---|---|
| Open block N | From its own Caplin's attributes, then publishes the `BlockOpen` record | From the committed `BlockOpen` record (`openFromStream`) |
| Execute | Each committed batch as a pre-execution round | Same |
| End the block | Seals when its Caplin asks, then publishes `BlockEndMarker(N, k)` (`cutBlock`) | Executes exactly k transactions once the marker commits (`drainExactly`), then seals |
| Import | `newPayload` promotes its own block | If Caplin imported the block first, adopts it (`adoptImported`). A block that differs from its own build is a fault (`checkProposedBlock`) |
| Schedule | `CaplinProposerSchedule`, or `SingleProposerSchedule` with one node | `NoProposerSchedule` |

Because every builder executes in commit order (`CommitOrderExecution`), every builder builds the same block from
the same stream.

## Use case fit

Cocoon is built primarily as a vehicle for rollups that implement trading venues. The model assumes:

- Builders are bonded to provide best execution, and the validator set polices this.
- Builders are analogous to members of a traditional exchange, and have member privileges.
- An individual builder can adapt the transaction stream locally, but ordering needs consensus across the
  committee, which limits the scope for manipulation.
- Competition for insertion is in real time, which bounds what manipulation is possible.
- The rollups provide additional zero-knowledge guarantees as a premium overlay.

The model is intended to extend so that one proposer can operate several builder shards, combined into a single
block. This is not implemented yet. A venue that trades several markets could give each market its own shard,
builder set and resource allocation.

Separating the proposer from the builders lets the proposer manage the ordering of block types, such as a sync
block and a normal block in an EEF setting, without complicating its internal logic.

## Where the code is

Cocoon branch `test/mysticeti-on-master`:

- `pocs/services/cmd/cocoon-node/rollup/`: the driver, `block_open.go`, `proposer.go` and `committee.go`.
- `pocs/services/cmd/cocoon-node/rollup/dag/`: Mysticeti.
- `pocs/services/docs/dark-pool/dag-consensus.md`: the Mysticeti design. Older documents that describe
  Narwhal/Bullshark ordering are out of date.
