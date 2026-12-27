# Frame-transaction SSZ type system — spec (Hegotá devnet-1)

Authoritative spec for Erigon's EIP-8141 frame-transaction SSZ types. The Go code in
`frame_ssz.go` traces to the rule IDs here (`// spec:SSZ.<id>`). This is the shared
foundation for two experimental, flag-gated consumers:

- **`--experimental.8141.treehash`** — frame-tx *hashes* (signature hash, tx id, transaction-trie
  and receipt-trie roots) via SSZ `hash_tree_root`. Wire stays RLP. Spec: ethereum/EIPs **#12845**
  (`etan-status@dev/etan/8141-treehash`), `eip-8141.md` "Merkleization"/"Signature Hash"/"Transaction
  Hash"; reference `assets/eip-8141/frame_tx_hashes.py`.
- **`--experimental.8141.ssz`** — full SSZ *serialization* of frame txs on the wire. **Unstable**:
  the SSZ wire format is not frozen upstream (the EIP keeps RLP on the wire and merkleizes-not-
  serializes); this consumer is a forward-looking, opt-in codec that may change.

Type EIPs: **8526** (SHAKE256/320 merkleization), **7495** (ProgressiveContainer), **7916**
(ProgressiveList), **8016** (CompatibleUnion). Only merkleization is non-standard; serialization
is standard SSZ (see each rule).

## Constants (SSZ.CONST)

- `BYTES_PER_CHUNK = 40` (SHAKE256-320; **not** 32).
- `DOMAIN_FRAME_TX = 0x06000008`; signing prefix byte `0x81`; signing domain =
  `DOMAIN_FRAME_TX ‖ 36×0x00` (40 bytes total).
- `FRAME_TX_TYPE = 0x06`. PROOF frame `mode = 3`. Union selector `0x01`.

## Primitives — merkleization (SSZ.M.*) and serialization (SSZ.S.*)

- **SSZ.M.hash** `hashNodes(a,b)`: right-pad `a`,`b` (each ≤ 40 bytes) to 40, return
  `SHAKE256(a40 ‖ b40).digest(40)`.
- **SSZ.M.merkleize** `merkleize(chunks, limit)`: pad `chunks` to `limit` zero-40 chunks, pairwise
  `hashNodes` up to one root.
- **SSZ.M.progressive** `merkleizeProgressive(chunks, n=1)`: empty → zero-40; else
  `hashNodes(merkleize(chunks[:n], n), merkleizeProgressive(chunks[n:], n*4))` (EIP-7916).
- **SSZ.M.uint** `uintRoot(v, size)`: `v` little-endian in `size` bytes (uint64→8, uint128→16,
  uint256→32), consumed by `hashNodes` (padded to 40). **SSZ.S.uint**: identical bytes on the wire
  (fixed-size, little-endian).
- **SSZ.M.bytevec / SSZ.S.bytevec** `byteVector(data, size)`: exactly `size` bytes (≤ 40 for a leaf);
  root = the bytes (padded in `hashNodes`); serialization = the bytes inline (fixed-size).
- **SSZ.M.plist** `progressiveListRoot(roots)` = `hashNodes(merkleizeProgressive(roots), uintRoot(len,32))`
  (mix_in_length, 32-byte length). **SSZ.S.plist**: standard SSZ `List` serialization (fixed-size
  elements packed; variable-size elements via 4-byte offsets).
- **SSZ.M.pbytes** `progressiveByteListRoot(data)`: 40-byte-chunk `data`, then
  `hashNodes(merkleizeProgressive(chunks), uintRoot(len(data),32))`. **SSZ.S.pbytes**: raw bytes
  (variable-size byte list).
- **SSZ.M.pcontainer** `progressiveContainerRoot(fieldRoots)` =
  `hashNodes(merkleizeProgressive(fieldRoots), uintRoot((1<<len)-1, 40))` (mix_in_active_fields; all
  fields active → all-ones bitmask in 40 bytes). **SSZ.S.pcontainer**: standard SSZ `Container`
  (fixed fields inline, variable fields via 4-byte offsets, in field order).
- **SSZ.M.union** `compatibleUnionRoot(root, selector)` = `hashNodes(root, uintRoot(selector,1))`
  (mix_in_selector). **SSZ.S.union**: `selector_byte ‖ serialize(data)`; deserialize = first byte
  selector, remainder = selected type (EIP-8016).

## Frame-tx schema (SSZ.T.*) — eip-8141.md "Merkleization"

Field order is load-bearing (merkleization field index + serialization order).

- **SSZ.T.FrameGasAmounts** ProgressiveContainer[execution uint64, state uint64].
- **SSZ.T.BasicFrame** ProgressiveContainer[mode uint8, flags uint8, target byteVector[20],
  limits FrameGasAmounts, value uint256, data ProgressiveByteList].
- **SSZ.T.Frame** CompatibleUnion{0x01: BasicFrame}.
- **SSZ.T.FrameTxFees** ProgressiveContainer[max_fee uint128, max_priority_fee_per_gas uint128].
- **SSZ.T.BasicFrameTransactionPayload** ProgressiveContainer[chain_id uint256,
  nonce_keys ProgressiveList[uint256], nonce uint64, sender byteVector[20],
  frames ProgressiveList[Frame], fees FrameTxFees, blob_versioned_hashes ProgressiveList[byteVector[32]]].
- **SSZ.T.FrameTransactionPayload** CompatibleUnion{0x01: BasicFrameTransactionPayload}.
- **SSZ.T.Transaction** Container[payload FrameTransactionPayload,
  proofs ProgressiveList[ProgressiveByteList]].
- **SSZ.T.Log** Container[address byteVector[20], topics List[byteVector[32], MAX_TOPICS_PER_LOG],
  data ProgressiveByteList].
- **SSZ.T.BasicFrameReceipt** ProgressiveContainer[status uint8, gas_used FrameGasAmounts,
  logs ProgressiveList[Log]].
- **SSZ.T.FrameReceipt** CompatibleUnion{0x01: BasicFrameReceipt}.
- **SSZ.T.FrameTransactionReceipt** ProgressiveContainer[cumulative_gas_used uint64,
  payer byteVector[20], frame_receipts ProgressiveList[FrameReceipt]].
- **SSZ.T.Receipt** CompatibleUnion{0x01: FrameTransactionReceipt}.

### PROOF-frame data handling (SSZ.T.proof) — eip-8141.md `ssz_transaction`/`claim_length`

For a PROOF frame (`mode==3`): split `frame.data` at `claim_length(data)` into `claim ‖ proof`.
In the Frame's `data` field put `claim ‖ big-endian uint32(len(proof))` (the proof bytes are
**elided**; only its length is committed). The elided `proof` bytes are collected, in frame order,
into `Transaction.proofs`. `claim_length`: `k,m = data[0],data[1]`; require `32≤k≤64`, `32≤m≤64`,
`len(data) ≥ 2+k+m`, and `key = data[2:2+k]` nonzero; returns `2+k+m`. (Reuse `frame.proofParts()`
from `frame_proof.go`.)

## Derivations (SSZ.D.*)

- **SSZ.D.payloadRoot** = `hash_tree_root(FrameTransactionPayload)` = `compatibleUnionRoot(
  progressiveContainerRoot([chain_id, nonce_keys, nonce, sender, frames, fees, blob_versioned_hashes]), 0x01)`.
  `frames` root = `progressiveListRoot([frameRoot(f) …])`; `frameRoot(f) = compatibleUnionRoot(
  progressiveContainerRoot([mode, flags, target, limitsRoot, value, dataRoot]), 0x01)`.
- **SSZ.D.sigHash40** = `SHAKE256(0x81 ‖ payloadRoot ‖ DOMAIN_FRAME_TX ‖ 36×0x00).digest(40)`
  (EIP-6493 signature scheme over the payload root).
- **SSZ.D.sigHash** = `sigHash40[:32]`.
- **SSZ.D.txHash** = `sigHash` (tx id == 32-byte canonical signature hash; differs-only-in-proofs
  share it).
- **SSZ.D.txTrieValue** = `FRAME_TX_TYPE ‖ hash_tree_root(ssz_transaction(tx))` (Transaction = payload
  + elided proofs).
- **SSZ.D.receiptTrieValue** = `FRAME_TX_TYPE ‖ hash_tree_root(ssz_receipt(cumulative_gas_used, payer,
  frame_receipts))`.
- **SSZ.D.wire** (ssz flag only) = standard SSZ serialization of `ssz_transaction(tx)` (per SSZ.S.*).
  Wrapped as the EIP-2718 typed payload `FRAME_TX_TYPE ‖ sszbytes`. **Unstable.**

## Flag behavior (SSZ.F.*)

- **SSZ.F.treehash**: when set, `FrameTransaction.SigningHash`/`Hash` and the tx-trie/receipt-trie
  values use SSZ.D.* instead of the existing RLP+Keccak hashing. Default off → existing behavior.
- **SSZ.F.ssz**: when set, frame-tx wire encode/decode use SSZ.D.wire instead of RLP. Default off →
  RLP. Independent of treehash (ssz implies treehash semantics for hashes, since SSZ wire pairs with
  SSZ hashes). Unstable.

## Erigon mapping notes

- `FrameTransaction{ChainID uint256, NonceKeys, Nonce uint64, SenderAddress [20], Frames[]Frame,
  Fees{MaxFee uint256(as uint128), TipCap uint256(as uint128)}, BlobVersionedHashes[][32]}`.
  `Frame{Mode uint8, Flags uint8, Target *[20] (nil→sender), Limits{Execution,State uint64},
  Value uint256, Data []byte}`. Fees are uint128 in SSZ — assert/encode low 16 bytes.
- SHAKE256-320: `golang.org/x/crypto/sha3.NewShake256()`, read 40 bytes.
- `cl/merkle_tree` is SHA-256 / 32-byte chunks — **not reusable** for merkleization; a dedicated
  40-byte SHAKE256-320 implementation is required. Standard SSZ serialization helpers may draw on
  `common/ssz` patterns.
- Receipt types need the frame receipt `[status, gas_used, logs]` sub-entries and `[cumulative_gas_used,
  payer, frame_receipts]`; map from Erigon's frame receipt structures.
