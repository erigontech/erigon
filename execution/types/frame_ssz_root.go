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

import (
	"bytes"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
)

// SSZ offsets bound each input to less than 2^32 bytes. Its subtree sizes fit
// in uint64, so the merkleizer cannot overflow.
func mustFrameRoot(root [32]byte, err error) [32]byte {
	if err != nil {
		panic(err)
	}
	return root
}

func framePair(left, right [32]byte) [32]byte { return crypto.Sha256(left[:], right[:]) }

// Inactive fields have a zero chunk at their field index. The mask is mixed
// into the progressive root, and the union selector is mixed in separately.
func frameContainerRoot(active byte, fields ...[32]byte) [32]byte {
	return framePair(mustFrameRoot(merkle_tree.MerkleizeProgressive(fields)), [32]byte{active})
}

func frameUnionRoot(selector byte, root [32]byte) [32]byte {
	return framePair(root, [32]byte{selector})
}

func frameListRoot(elements [][32]byte) [32]byte {
	return mustFrameRoot(merkle_tree.ProgressiveListRoot(elements, uint64(len(elements))))
}

func frameBytesRoot(data []byte) [32]byte {
	return mustFrameRoot(merkle_tree.ProgressiveBasicListRoot(data, uint64(len(data))))
}

func frameUint256Root(x *uint256.Int) [32]byte { return mustFrameRoot(x.HashTreeRoot()) }

func frameAddressRoot(address common.Address) (root [32]byte) {
	copy(root[:], address[:])
	return root
}

func frameGasRoot(gas mdgas.MdGas) [32]byte {
	return frameContainerRoot(3, merkle_tree.Uint64Root(gas.Execution), merkle_tree.Uint64Root(gas.State))
}

func (frame *Frame) sszRoot() [32]byte {
	mode, flags := [32]byte{frame.Mode}, [32]byte{frame.Flags}
	var target [32]byte
	if frame.Target != nil {
		target = frameAddressRoot(*frame.Target)
	}
	limits := frameGasRoot(frame.Limits)
	if frame.Mode == FrameProof {
		if len(frame.Data) < FrameProofHeaderSize {
			return [32]byte{}
		}
		claim := framePair([32]byte(frame.Data[:32]), [32]byte(frame.Data[32:64]))
		proofLength := merkle_tree.Uint64Root(uint64(len(frame.Data) - FrameProofHeaderSize))
		return frameUnionRoot(proofFrameOption, frameContainerRoot(0b1100_1111,
			mode, flags, target, limits, [32]byte{}, [32]byte{}, claim, proofLength,
		))
	}
	value, data := frameUint256Root(&frame.Value), frameBytesRoot(frame.Data)
	if frame.Target == nil {
		return frameUnionRoot(implicitTargetFrameOption, frameContainerRoot(0b0011_1011, mode, flags, target, limits, value, data))
	}
	return frameUnionRoot(basicSSZOption, frameContainerRoot(0b0011_1111, mode, flags, target, limits, value, data))
}

func (tx *FrameTransaction) payloadRoot() [32]byte {
	frames := make([][32]byte, len(tx.Frames))
	for i := range tx.Frames {
		frames[i] = tx.Frames[i].sszRoot()
	}
	blobs := make([][32]byte, len(tx.BlobVersionedHashes))
	for i, h := range tx.BlobVersionedHashes {
		blobs[i] = h
	}
	fees := frameContainerRoot(3, frameUint256Root(&tx.Fees.MaxFee), frameUint256Root(&tx.Fees.TipCap))
	payload := frameContainerRoot(0b0111_1111,
		frameUint256Root(&tx.ChainID), frameListRoot(nil), merkle_tree.Uint64Root(tx.Nonce),
		frameAddressRoot(tx.SenderAddress), frameListRoot(frames), fees, frameListRoot(blobs),
	)
	return frameUnionRoot(basicSSZOption, payload)
}

func (tx *FrameTransaction) SigningHash(*uint256.Int) common.Hash {
	// EIP-6493 pads DOMAIN_FRAME_TX (0x06000008) to a 32-byte domain.
	return framePair(tx.payloadRoot(), [32]byte{FrameTxType, 0, 0, 8})
}

func (tx *FrameTransaction) treeRoot() common.Hash {
	var proofs [][32]byte
	for i := range tx.Frames {
		f := &tx.Frames[i]
		if f.Mode == FrameProof && len(f.Data) >= FrameProofHeaderSize {
			proofs = append(proofs, frameBytesRoot(f.Data[FrameProofHeaderSize:]))
		}
	}
	return framePair(tx.payloadRoot(), frameListRoot(proofs))
}

func (tx *FrameTransaction) Hash() common.Hash {
	if hash := tx.hash.Load(); hash != nil {
		return *hash
	}
	root := tx.treeRoot()
	hash := crypto.Keccak256Hash(append([]byte{FrameTxType}, root[:]...))
	tx.hash.Store(&hash)
	return hash
}

func (tx *FrameTransaction) writeTrieValue(w *bytes.Buffer) {
	w.WriteByte(FrameTxType)
	root := tx.treeRoot()
	w.Write(root[:])
}
