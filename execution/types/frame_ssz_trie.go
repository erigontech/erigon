// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package types

import "github.com/erigontech/erigon/common"

// EIP-8141 treehash transaction-trie and receipt-trie values (SHAKE256-320), used
// under --experimental.8141.treehash. These layer on the merkleization in
// frame_ssz.go. Only the signature hash has an upstream reference
// (frame_tx_hashes.py); the transaction root (with proofs) and the receipt types
// are defined by eip-8141.md with no reference implementation, so they are
// spec-driven and self-consistent only. See frame_ssz_spec.md.

// maxTopicsPerLog bounds a Log's topics list (LOG0..LOG4). spec:SSZ.T.Log
const maxTopicsPerLog = 4

// listRoot is the hash_tree_root of a fixed-capacity SSZ List: the merkle root of
// its element roots over `limit` leaves, mixed with the element count.
func listRoot(elems []sszChunk, limit int) sszChunk {
	return hashNodes(merkleize(elems, limit), leafUint64(uint64(len(elems))))
}

// sszProofsRoot is the root of Transaction.proofs: a ProgressiveList of the elided
// proof bytes of each PROOF frame, in frame order. spec:SSZ.T.proof
func (tx *FrameTransaction) sszProofsRoot() sszChunk {
	var roots []sszChunk
	for i := range tx.Frames {
		if _, proof, ok := tx.Frames[i].proofParts(); ok {
			roots = append(roots, progressiveByteListRoot(proof))
		}
	}
	return progressiveListRoot(roots)
}

// sszTransactionRoot is hash_tree_root(Container[payload, proofs]). The payload is
// the union-wrapped payload root (same as the signature hash); proofs commits to
// the elided proof bytes. spec:SSZ.D.txTrieValue
func (tx *FrameTransaction) sszTransactionRoot() sszChunk {
	return hashNodes(tx.sszPayloadRoot(), tx.sszProofsRoot())
}

// sszTxTrieValue is the transaction-trie leaf FRAME_TX_TYPE ‖ hash_tree_root(ssz_transaction).
func (tx *FrameTransaction) sszTxTrieValue() []byte {
	root := tx.sszTransactionRoot()
	return append([]byte{FrameTxType}, root[:]...)
}

func sszLogRoot(log *Log) sszChunk {
	topics := make([]sszChunk, len(log.Topics))
	for i := range log.Topics {
		topics[i] = leafBytes(log.Topics[i][:])
	}
	return merkleize([]sszChunk{
		leafBytes(log.Address[:]),
		listRoot(topics, maxTopicsPerLog),
		progressiveByteListRoot(log.Data),
	}, 4)
}

func sszBasicFrameReceiptRoot(fr *FrameReceipt) sszChunk {
	logs := make([]sszChunk, len(fr.Logs))
	for i := range fr.Logs {
		logs[i] = sszLogRoot(fr.Logs[i])
	}
	gasUsed := progressiveContainerRoot([]sszChunk{leafUint64(fr.GasUsed.Execution), leafUint64(fr.GasUsed.State)})
	return progressiveContainerRoot([]sszChunk{
		leafUint64(fr.Status),
		gasUsed,
		progressiveListRoot(logs),
	})
}

func sszFrameReceiptRoot(fr *FrameReceipt) sszChunk {
	return compatibleUnionRoot(sszBasicFrameReceiptRoot(fr), 0x01)
}

func (r *Receipt) sszReceiptRoot() sszChunk {
	frames := make([]sszChunk, len(r.FrameReceipts))
	for i := range r.FrameReceipts {
		frames[i] = sszFrameReceiptRoot(&r.FrameReceipts[i])
	}
	var payer common.Address
	if r.Payer != nil {
		payer = *r.Payer
	}
	frameTxReceipt := progressiveContainerRoot([]sszChunk{
		leafUint64(r.CumulativeGasUsed),
		leafBytes(payer[:]),
		progressiveListRoot(frames),
	})
	return compatibleUnionRoot(frameTxReceipt, 0x01)
}

// sszReceiptTrieValue is the receipt-trie leaf FRAME_TX_TYPE ‖ hash_tree_root(ssz_receipt).
func (r *Receipt) sszReceiptTrieValue() []byte {
	root := r.sszReceiptRoot()
	return append([]byte{FrameTxType}, root[:]...)
}
