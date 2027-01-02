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

// EIP-8141 frame-transaction SSZ tree hashes (SHAKE256-320): merkleization only, the
// wire encoding stays RLP. Spec and rule IDs: execution/types/frame_ssz_spec.md.

import (
	"encoding/binary"

	"github.com/holiman/uint256"
	"golang.org/x/crypto/sha3"

	"github.com/erigontech/erigon/common"
)

const bytesPerChunk = 40 // SSZ.CONST: SHAKE256-320

type sszChunk = [bytesPerChunk]byte

// spec:SSZ.M.hash
func hashNodes(a, b sszChunk) sszChunk {
	h := sha3.NewShake256()
	h.Write(a[:])
	h.Write(b[:])
	var out sszChunk
	_, _ = h.Read(out[:])
	return out
}

// spec:SSZ.M.merkleize — limit is a power of two; chunks has at most limit entries.
func merkleize(chunks []sszChunk, limit int) sszChunk {
	nodes := make([]sszChunk, limit)
	copy(nodes, chunks)
	for len(nodes) > 1 {
		half := len(nodes) / 2
		for i := range half {
			nodes[i] = hashNodes(nodes[2*i], nodes[2*i+1])
		}
		nodes = nodes[:half]
	}
	return nodes[0]
}

// spec:SSZ.M.progressive
func merkleizeProgressive(chunks []sszChunk, numLeaves int) sszChunk {
	if len(chunks) == 0 {
		return sszChunk{}
	}
	head := min(numLeaves, len(chunks))
	return hashNodes(
		merkleize(chunks[:head], numLeaves),
		merkleizeProgressive(chunks[head:], numLeaves*4),
	)
}

// spec:SSZ.M.uint / SSZ.M.bytevec leaf constructors (right-padded to a chunk).
func leafUint64(v uint64) (out sszChunk) { binary.LittleEndian.PutUint64(out[:8], v); return }

func leafUint128(v *uint256.Int) (out sszChunk) {
	binary.LittleEndian.PutUint64(out[0:8], v[0])
	binary.LittleEndian.PutUint64(out[8:16], v[1])
	return
}

func leafUint256(v *uint256.Int) (out sszChunk) {
	binary.LittleEndian.PutUint64(out[0:8], v[0])
	binary.LittleEndian.PutUint64(out[8:16], v[1])
	binary.LittleEndian.PutUint64(out[16:24], v[2])
	binary.LittleEndian.PutUint64(out[24:32], v[3])
	return
}

func leafBytes(b []byte) (out sszChunk) { copy(out[:], b); return }

func leafByte(b byte) (out sszChunk) { out[0] = b; return }

// spec:SSZ.M.plist
func progressiveListRoot(roots []sszChunk) sszChunk {
	return hashNodes(merkleizeProgressive(roots, 1), leafUint64(uint64(len(roots))))
}

// spec:SSZ.M.pbytes
func progressiveByteListRoot(data []byte) sszChunk {
	chunks := make([]sszChunk, 0, (len(data)+bytesPerChunk-1)/bytesPerChunk)
	for i := 0; i < len(data); i += bytesPerChunk {
		chunks = append(chunks, leafBytes(data[i:min(i+bytesPerChunk, len(data))]))
	}
	return hashNodes(merkleizeProgressive(chunks, 1), leafUint64(uint64(len(data))))
}

// spec:SSZ.M.pcontainer — all fields active, so the bitmask is (1<<n)-1.
func progressiveContainerRoot(fieldRoots []sszChunk) sszChunk {
	return hashNodes(merkleizeProgressive(fieldRoots, 1), leafUint64((uint64(1)<<len(fieldRoots))-1))
}

// spec:SSZ.M.union
func compatibleUnionRoot(root sszChunk, selector byte) sszChunk {
	return hashNodes(root, leafByte(selector))
}

// spec:SSZ.T.proof — claim length (2 + key + message); proof bytes are elided from
// the frame data, only their length is committed. Matches claim_length of the
// reference. Returns len(data) when the frame is not a structurally valid proof,
// so hashing can precede validation (the proof is then empty).
func frameClaimLength(data []byte) int {
	if len(data) < 2 {
		return len(data)
	}
	k, m := int(data[0]), int(data[1])
	if k < 32 || k > 64 || m < 32 || m > 64 || len(data) < 2+k+m {
		return len(data)
	}
	nonzero := false
	for _, c := range data[2 : 2+k] {
		if c != 0 {
			nonzero = true
			break
		}
	}
	if !nonzero {
		return len(data)
	}
	return 2 + k + m
}

// spec:SSZ.D.payloadRoot (frame part)
func frameRoot(frame *Frame, sender common.Address) sszChunk {
	data := frame.Data
	if frame.Mode == FrameProof {
		end := frameClaimLength(frame.Data)
		var lenBE [4]byte
		binary.BigEndian.PutUint32(lenBE[:], uint32(len(frame.Data)-end))
		data = append(append([]byte{}, frame.Data[:end]...), lenBE[:]...)
	}
	target := frame.ResolvedTarget(sender)
	limitsRoot := progressiveContainerRoot([]sszChunk{leafUint64(frame.Limits.Execution), leafUint64(frame.Limits.State)})
	basic := progressiveContainerRoot([]sszChunk{
		leafUint64(uint64(frame.Mode)),
		leafUint64(uint64(frame.Flags)),
		leafBytes(target[:]),
		limitsRoot,
		leafUint256(&frame.Value),
		progressiveByteListRoot(data),
	})
	return compatibleUnionRoot(basic, 0x01)
}

// spec:SSZ.D.payloadRoot
func (tx *FrameTransaction) sszPayloadRoot() sszChunk {
	frameRoots := make([]sszChunk, len(tx.Frames))
	for i := range tx.Frames {
		frameRoots[i] = frameRoot(&tx.Frames[i], tx.SenderAddress)
	}
	blobRoots := make([]sszChunk, len(tx.BlobVersionedHashes))
	for i, h := range tx.BlobVersionedHashes {
		blobRoots[i] = leafBytes(h[:])
	}
	fees := progressiveContainerRoot([]sszChunk{leafUint128(&tx.Fees.MaxFee), leafUint128(&tx.Fees.TipCap)})
	basic := progressiveContainerRoot([]sszChunk{
		leafUint256(&tx.ChainID),
		progressiveListRoot(nil), // nonce_keys: reserved empty (EIP-8250)
		leafUint64(tx.Nonce),
		leafBytes(tx.SenderAddress[:]),
		progressiveListRoot(frameRoots),
		fees,
		progressiveListRoot(blobRoots),
	})
	return compatibleUnionRoot(basic, 0x01)
}

// domainFrameTx is DOMAIN_FRAME_TX (0x06000008) padded to a chunk. spec:SSZ.CONST
var domainFrameTx = sszChunk{0x06, 0x00, 0x00, 0x08}

// sszSigHash40 computes the 40-byte (320-bit) EIP-8141 SSZ signature hash over the
// payload tree root. spec:SSZ.D.sigHash40
func (tx *FrameTransaction) sszSigHash40() [SigHash40Size]byte {
	payload := tx.sszPayloadRoot()
	h := sha3.NewShake256()
	h.Write([]byte{0x81}) // SHAKE256_320_SSZ_SIGNING_PREFIX
	h.Write(payload[:])
	h.Write(domainFrameTx[:])
	var out [SigHash40Size]byte
	_, _ = h.Read(out[:])
	return out
}

// sszSigningHash computes the 32-byte EIP-8141 SSZ signature hash (and transaction
// id). spec:SSZ.D.sigHash / SSZ.D.txHash
func (tx *FrameTransaction) sszSigningHash() common.Hash {
	out := tx.sszSigHash40()
	var hash common.Hash
	copy(hash[:], out[:32])
	return hash
}
