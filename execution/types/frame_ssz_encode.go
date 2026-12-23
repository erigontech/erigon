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

// EIP-8141 frame-transaction SSZ serialization (experimental). No SSZ wire format
// is frozen upstream — the EIP merkleizes but keeps RLP on the wire — so this
// encoding is defined to mirror the merkleization schema in frame_ssz.go
// field-for-field. Gated behind --experimental.8141.ssz; the format is unstable.

import (
	"encoding/binary"
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
)

const (
	sszOffsetSize      = 4
	sszUnionSelectorV1 = 0x01 // CompatibleUnion selector for the sole frame-tx variant

	// Fixed-section length of a serialized BasicFrame container:
	// mode(1) flags(1) target(20) limits(16) value(32) data-offset(4).
	sszBasicFrameFixed = 1 + 1 + length.Addr + 16 + length.Hash + sszOffsetSize
	// Fixed-section length of a serialized FrameTxPayload container:
	// chain_id(32) nonce_keys-offset(4) nonce(8) sender(20) frames-offset(4) fees(32) blob-offset(4).
	sszPayloadFixed = length.Hash + sszOffsetSize + 8 + length.Addr + sszOffsetSize + 32 + sszOffsetSize
)

func sszLE64(v uint64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, v)
	return b
}

func sszLE128(v *uint256.Int) []byte {
	b := make([]byte, 16)
	binary.LittleEndian.PutUint64(b[0:8], v[0])
	binary.LittleEndian.PutUint64(b[8:16], v[1])
	return b
}

func sszLE256(v *uint256.Int) []byte {
	b := make([]byte, 32)
	for i := range 4 {
		binary.LittleEndian.PutUint64(b[i*8:], v[i])
	}
	return b
}

func sszU128(b []byte) uint256.Int {
	var v uint256.Int
	v[0] = binary.LittleEndian.Uint64(b[0:8])
	v[1] = binary.LittleEndian.Uint64(b[8:16])
	return v
}

func sszU256(b []byte) uint256.Int {
	var v uint256.Int
	for i := range 4 {
		v[i] = binary.LittleEndian.Uint64(b[i*8:])
	}
	return v
}

func sszAppendOffset(b []byte, off int) []byte {
	var o [sszOffsetSize]byte
	binary.LittleEndian.PutUint32(o[:], uint32(off))
	return append(b, o[:]...)
}

// sszEncodeVariableList serializes a list of variable-size elements as an offset
// table followed by the elements.
func sszEncodeVariableList(elems [][]byte) []byte {
	total := sszOffsetSize * len(elems)
	for _, e := range elems {
		total += len(e)
	}
	out := make([]byte, 0, total)
	offset := sszOffsetSize * len(elems)
	for _, e := range elems {
		out = sszAppendOffset(out, offset)
		offset += len(e)
	}
	for _, e := range elems {
		out = append(out, e...)
	}
	return out
}

// sszSplitVariableList reverses sszEncodeVariableList, returning each element's bytes.
func sszSplitVariableList(b []byte) ([][]byte, error) {
	if len(b) == 0 {
		return nil, nil
	}
	if len(b) < sszOffsetSize {
		return nil, fmt.Errorf("variable list shorter than its first offset")
	}
	first := binary.LittleEndian.Uint32(b[0:sszOffsetSize])
	if first == 0 || first%sszOffsetSize != 0 || int(first) > len(b) {
		return nil, fmt.Errorf("variable list first offset %d invalid", first)
	}
	count := int(first) / sszOffsetSize
	offsets := make([]int, count+1)
	prev := 0
	for i := range count {
		o := int(binary.LittleEndian.Uint32(b[i*sszOffsetSize : i*sszOffsetSize+sszOffsetSize]))
		if o < prev || o > len(b) {
			return nil, fmt.Errorf("variable list offset %d out of order", o)
		}
		offsets[i] = o
		prev = o
	}
	offsets[count] = len(b)
	out := make([][]byte, count)
	for i := range count {
		out[i] = b[offsets[i]:offsets[i+1]]
	}
	return out, nil
}

// sszEncodeBasicFrame serializes a frame's BasicFrame container (without the
// CompatibleUnion selector). The target is resolved, matching the merkleization.
func sszEncodeBasicFrame(frame *Frame, sender common.Address) []byte {
	target := frame.ResolvedTarget(sender)
	out := make([]byte, 0, sszBasicFrameFixed+len(frame.Data))
	out = append(out, frame.Mode, frame.Flags)
	out = append(out, target[:]...)
	out = append(out, sszLE64(frame.Limits.Execution)...)
	out = append(out, sszLE64(frame.Limits.State)...)
	out = append(out, sszLE256(&frame.Value)...)
	out = sszAppendOffset(out, sszBasicFrameFixed)
	out = append(out, frame.Data...)
	return out
}

func sszEncodeFrame(frame *Frame, sender common.Address) []byte {
	return append([]byte{sszUnionSelectorV1}, sszEncodeBasicFrame(frame, sender)...)
}

// sszEncodePayload serializes the FrameTxPayload container.
func (tx *FrameTransaction) sszEncodePayload() []byte {
	frames := make([][]byte, len(tx.Frames))
	for i := range tx.Frames {
		frames[i] = sszEncodeFrame(&tx.Frames[i], tx.SenderAddress)
	}
	framesBytes := sszEncodeVariableList(frames)
	blobBytes := make([]byte, 0, length.Hash*len(tx.BlobVersionedHashes))
	for i := range tx.BlobVersionedHashes {
		blobBytes = append(blobBytes, tx.BlobVersionedHashes[i][:]...)
	}

	out := make([]byte, 0, sszPayloadFixed+len(framesBytes)+len(blobBytes))
	out = append(out, sszLE256(&tx.ChainID)...)
	out = sszAppendOffset(out, sszPayloadFixed) // nonce_keys: reserved empty (EIP-8250)
	out = append(out, sszLE64(tx.Nonce)...)
	out = append(out, tx.SenderAddress[:]...)
	out = sszAppendOffset(out, sszPayloadFixed) // frames start right after the empty nonce_keys
	out = append(out, sszLE128(&tx.Fees.MaxFee)...)
	out = append(out, sszLE128(&tx.Fees.TipCap)...)
	out = sszAppendOffset(out, sszPayloadFixed+len(framesBytes))
	out = append(out, framesBytes...)
	out = append(out, blobBytes...)
	return out
}

// MarshalSSZ returns the experimental EIP-8141 SSZ wire encoding of the frame
// transaction: FRAME_TX_TYPE ‖ CompatibleUnion{0x01: FrameTxPayload}.
func (tx *FrameTransaction) MarshalSSZ() []byte {
	payload := tx.sszEncodePayload()
	out := make([]byte, 0, 2+len(payload))
	out = append(out, FrameTxType, sszUnionSelectorV1)
	return append(out, payload...)
}

// UnmarshalSSZ decodes the wire encoding MarshalSSZ produces. Nested proof data
// is recovered in full; the resolved target replaces a frame's nil sender target.
func (tx *FrameTransaction) UnmarshalSSZ(b []byte) error {
	if len(b) < 2 || b[0] != FrameTxType {
		return fmt.Errorf("ssz frame tx: missing type prefix %d", FrameTxType)
	}
	if b[1] != sszUnionSelectorV1 {
		return fmt.Errorf("ssz frame tx: unknown union selector %d", b[1])
	}
	return tx.sszDecodePayload(b[2:])
}

func (tx *FrameTransaction) sszDecodePayload(b []byte) error {
	if len(b) < sszPayloadFixed {
		return fmt.Errorf("ssz frame tx: payload shorter than its fixed section")
	}
	offNonceKeys := binary.LittleEndian.Uint32(b[32:36])
	offFrames := binary.LittleEndian.Uint32(b[64:68])
	offBlob := binary.LittleEndian.Uint32(b[100:104])
	if offNonceKeys != sszPayloadFixed || offFrames < offNonceKeys || offBlob < offFrames || int(offBlob) > len(b) {
		return fmt.Errorf("ssz frame tx: inconsistent payload offsets")
	}
	if offFrames != offNonceKeys {
		return fmt.Errorf("ssz frame tx: nonce_keys must be empty")
	}
	tx.ChainID = sszU256(b[0:32])
	tx.Nonce = binary.LittleEndian.Uint64(b[36:44])
	copy(tx.SenderAddress[:], b[44:64])
	tx.Fees.MaxFee = sszU128(b[68:84])
	tx.Fees.TipCap = sszU128(b[84:100])

	frameSlices, err := sszSplitVariableList(b[offFrames:offBlob])
	if err != nil {
		return fmt.Errorf("ssz frame tx: frames: %w", err)
	}
	tx.Frames = make([]Frame, len(frameSlices))
	for i, fb := range frameSlices {
		if err := tx.Frames[i].sszDecode(fb); err != nil {
			return fmt.Errorf("ssz frame tx: frame %d: %w", i, err)
		}
	}

	blobBytes := b[offBlob:]
	if len(blobBytes)%length.Hash != 0 {
		return fmt.Errorf("ssz frame tx: blob list length %d not a multiple of %d", len(blobBytes), length.Hash)
	}
	tx.BlobVersionedHashes = make([]common.Hash, len(blobBytes)/length.Hash)
	for i := range tx.BlobVersionedHashes {
		copy(tx.BlobVersionedHashes[i][:], blobBytes[i*length.Hash:])
	}
	return nil
}

func (frame *Frame) sszDecode(b []byte) error {
	if len(b) < 1 || b[0] != sszUnionSelectorV1 {
		return fmt.Errorf("unknown frame union selector")
	}
	b = b[1:]
	if len(b) < sszBasicFrameFixed {
		return fmt.Errorf("basic frame shorter than its fixed section")
	}
	off := binary.LittleEndian.Uint32(b[70:74])
	if off != sszBasicFrameFixed || int(off) > len(b) {
		return fmt.Errorf("basic frame data offset %d invalid", off)
	}
	frame.Mode = b[0]
	frame.Flags = b[1]
	var target common.Address
	copy(target[:], b[2:22])
	frame.Target = &target
	frame.Limits.Execution = binary.LittleEndian.Uint64(b[22:30])
	frame.Limits.State = binary.LittleEndian.Uint64(b[30:38])
	frame.Value = sszU256(b[38:70])
	frame.Data = append([]byte(nil), b[off:]...)
	return nil
}
