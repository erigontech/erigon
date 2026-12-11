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
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/ssz"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
)

const (
	basicSSZOption    = 1
	basicFrameFixed   = 2 + 20 + 16 + 32 + 4
	proofDataSize     = FrameProofHeaderSize + 4
	framePayloadFixed = 32 + 4 + 8 + 20 + 4 + 64 + 4
)

// An SSZ list of variable-sized items starts with one offset per item.
// Equal offsets describe empty items, including empty proofs.
type frameSSZList struct {
	data  []byte
	count int
}

func readFrameSSZList(data []byte, limit int) (frameSSZList, error) {
	if len(data) == 0 {
		return frameSSZList{}, nil
	}
	if len(data) < 4 || uint64(len(data)) > math.MaxUint32 {
		return frameSSZList{}, ssz.ErrBadOffset
	}
	first := binary.LittleEndian.Uint32(data)
	if first < 4 || first%4 != 0 || uint64(first) > uint64(len(data)) {
		return frameSSZList{}, ssz.ErrBadOffset
	}
	count := int(first / 4)
	if count > limit {
		return frameSSZList{}, ssz.ErrTooBigList
	}
	prev := first
	for i := 1; i < count; i++ {
		next := binary.LittleEndian.Uint32(data[4*i:])
		if next < prev || uint64(next) > uint64(len(data)) {
			return frameSSZList{}, ssz.ErrBadOffset
		}
		prev = next
	}
	return frameSSZList{data, count}, nil
}

func (l frameSSZList) at(i int) []byte {
	start := binary.LittleEndian.Uint32(l.data[4*i:])
	end := uint32(len(l.data))
	if i+1 < l.count {
		end = binary.LittleEndian.Uint32(l.data[4*(i+1):])
	}
	return l.data[start:end]
}

func appendFrameSSZList(dst []byte, count int, appendItem func([]byte, int) ([]byte, error)) ([]byte, error) {
	start := len(dst)
	if uint64(count) > math.MaxUint32/4 {
		return nil, ssz.ErrTooBigList
	}
	dst = append(dst, make([]byte, 4*count)...)
	for i := range count {
		if uint64(len(dst)-start) > math.MaxUint32 {
			return nil, ssz.ErrTooBigList
		}
		binary.LittleEndian.PutUint32(dst[start+4*i:], uint32(len(dst)-start))
		var err error
		dst, err = appendItem(dst, i)
		if err != nil {
			return nil, err
		}
	}
	if uint64(len(dst)-start) > math.MaxUint32 {
		return nil, ssz.ErrTooBigList
	}
	return dst, nil
}

func appendFrameGas(dst []byte, gas mdgas.MdGas) []byte {
	dst = binary.LittleEndian.AppendUint64(dst, gas.Execution)
	return binary.LittleEndian.AppendUint64(dst, gas.State)
}

func readFrameGas(data []byte) mdgas.MdGas {
	return mdgas.MdGas{Execution: binary.LittleEndian.Uint64(data), State: binary.LittleEndian.Uint64(data[8:])}
}

func (tx *FrameTransaction) EncodingSize() int {
	// Type byte, two offsets in Transaction, and the payload union selector.
	size := 1 + 8 + 1 + framePayloadFixed + 32*len(tx.BlobVersionedHashes)
	for i := range tx.Frames {
		f := &tx.Frames[i]
		size += 4 + 1 + basicFrameFixed + len(f.Data)
		if f.Mode == FrameProof {
			// Moving the witness to the proofs list adds its offset and its signed length.
			size += 4 + 4
		}
	}
	return size
}

// In memory a proof frame holds the verifier input (key || message || witness).
// Its signed data replaces the witness with its four-byte big-endian length.
func (frame *Frame) signedData(proofData *[proofDataSize]byte) ([]byte, error) {
	if frame.Mode != FrameProof {
		return frame.Data, nil
	}
	if len(frame.Data) < FrameProofHeaderSize {
		return nil, errors.New("proof frame is missing its key or message")
	}
	copy(proofData[:FrameProofHeaderSize], frame.Data)
	binary.BigEndian.PutUint32(proofData[FrameProofHeaderSize:], uint32(len(frame.Data)-FrameProofHeaderSize))
	return proofData[:], nil
}

func (frame *Frame) appendSSZ(dst []byte) ([]byte, error) {
	var proofData [proofDataSize]byte
	data, err := frame.signedData(&proofData)
	if err != nil {
		return nil, err
	}
	dst = append(dst, basicSSZOption, frame.Mode, frame.Flags)
	target := frame.TargetAddress()
	dst = append(dst, target[:]...)
	dst = appendFrameGas(dst, frame.Limits)
	dst, _ = frame.Value.MarshalSSZAppend(dst)
	dst = binary.LittleEndian.AppendUint32(dst, basicFrameFixed)
	return append(dst, data...), nil
}

func (tx *FrameTransaction) appendSSZ(dst []byte) ([]byte, error) {
	if uint64(tx.EncodingSize()-1) > math.MaxUint32 {
		return nil, ssz.ErrTooBigList
	}
	start := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, 8)
	dst = binary.LittleEndian.AppendUint32(dst, 0) // proofs offset
	dst = append(dst, basicSSZOption)
	payloadStart := len(dst)
	dst, _ = tx.ChainID.MarshalSSZAppend(dst)
	dst = binary.LittleEndian.AppendUint32(dst, framePayloadFixed) // empty nonce keys
	dst = binary.LittleEndian.AppendUint64(dst, tx.Nonce)
	dst = append(dst, tx.SenderAddress[:]...)
	dst = binary.LittleEndian.AppendUint32(dst, framePayloadFixed)
	dst, _ = tx.Fees.MaxFee.MarshalSSZAppend(dst)
	dst, _ = tx.Fees.TipCap.MarshalSSZAppend(dst)
	dst = binary.LittleEndian.AppendUint32(dst, 0) // blob hashes offset
	proofCount := 0
	var err error
	dst, err = appendFrameSSZList(dst, len(tx.Frames), func(buf []byte, i int) ([]byte, error) {
		f := &tx.Frames[i]
		if f.Mode == FrameProof {
			if i != proofCount {
				return nil, errors.New("PROOF frames must precede all other modes")
			}
			proofCount++
		}
		return f.appendSSZ(buf)
	})
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(dst[payloadStart+framePayloadFixed-4:], uint32(len(dst)-payloadStart))
	for _, h := range tx.BlobVersionedHashes {
		dst = append(dst, h[:]...)
	}
	binary.LittleEndian.PutUint32(dst[start+4:], uint32(len(dst)-start))
	return appendFrameSSZList(dst, proofCount, func(buf []byte, i int) ([]byte, error) {
		return append(buf, tx.Frames[i].Data[FrameProofHeaderSize:]...), nil
	})
}

func (frame *Frame) decodeSSZ(buf, proof []byte, hasProof bool) error {
	if len(buf) < 1+basicFrameFixed {
		return ssz.ErrLowBufferSize
	}
	if buf[0] != basicSSZOption {
		return fmt.Errorf("unknown SSZ frame selector %d", buf[0])
	}
	b := buf[1:]
	if binary.LittleEndian.Uint32(b[basicFrameFixed-4:]) != basicFrameFixed {
		return ssz.ErrFirstOffset
	}
	*frame = Frame{Mode: b[0], Flags: b[1], Limits: readFrameGas(b[22:38])}
	if hasProof != (frame.Mode == FrameProof) {
		return errors.New("frame mode and proof list disagree")
	}
	if target := common.Address(b[2:22]); target != (common.Address{}) {
		frame.Target = &target
	}
	_ = frame.Value.UnmarshalSSZ(b[38 : basicFrameFixed-4])
	data := b[basicFrameFixed:]
	if !hasProof {
		frame.Data = bytes.Clone(data)
		return nil
	}
	if len(data) != proofDataSize || binary.BigEndian.Uint32(data[FrameProofHeaderSize:]) != uint32(len(proof)) {
		return errors.New("frame proof length mismatch")
	}
	frame.Data = make([]byte, FrameProofHeaderSize+len(proof))
	copy(frame.Data, data[:FrameProofHeaderSize])
	copy(frame.Data[FrameProofHeaderSize:], proof)
	return nil
}

// All slices borrow the input. Keeping the proof list separate lets the decoder
// check its lengths against the signed frames before constructing verifier input.
type frameTxSections struct {
	fixed, frames, blobHashes, proofs []byte
}

func splitFramePayload(data []byte) (frameTxSections, error) {
	const payloadStart = 8 + 1 // two offsets in Transaction, then the payload selector
	if len(data) < payloadStart+framePayloadFixed || uint64(len(data)) > math.MaxUint32 || binary.LittleEndian.Uint32(data) != 8 {
		return frameTxSections{}, ssz.ErrFirstOffset
	}
	proofOffset := binary.LittleEndian.Uint32(data[4:])
	if proofOffset < payloadStart+framePayloadFixed || uint64(proofOffset) > uint64(len(data)) {
		return frameTxSections{}, ssz.ErrBadOffset
	}
	if data[8] != basicSSZOption {
		return frameTxSections{}, fmt.Errorf("unknown SSZ transaction payload selector %d", data[8])
	}
	payload := data[payloadStart:proofOffset]
	if binary.LittleEndian.Uint32(payload[32:]) != framePayloadFixed {
		return frameTxSections{}, ssz.ErrFirstOffset
	}
	// The reserved nonce-key list is empty, so the frames start at the same offset.
	if binary.LittleEndian.Uint32(payload[64:]) != framePayloadFixed {
		return frameTxSections{}, errors.New("frame transaction requires empty nonce keys")
	}
	blobOffset := binary.LittleEndian.Uint32(payload[framePayloadFixed-4:])
	if blobOffset < framePayloadFixed || uint64(blobOffset) > uint64(len(payload)) || (len(payload)-int(blobOffset))%32 != 0 {
		return frameTxSections{}, ssz.ErrBadOffset
	}
	return frameTxSections{
		fixed: payload[:framePayloadFixed], frames: payload[framePayloadFixed:blobOffset],
		blobHashes: payload[blobOffset:], proofs: data[proofOffset:],
	}, nil
}

func (tx *FrameTransaction) decodeSSZ(data []byte) error {
	sections, err := splitFramePayload(data)
	if err != nil {
		return err
	}
	frames, err := readFrameSSZList(sections.frames, FrameMaxCount)
	if err != nil {
		return err
	}
	proofs, err := readFrameSSZList(sections.proofs, frames.count)
	if err != nil {
		return err
	}
	payload := sections.fixed
	*tx = FrameTransaction{
		Nonce: binary.LittleEndian.Uint64(payload[36:]), SenderAddress: common.Address(payload[44:64]),
		Frames: make([]Frame, frames.count), BlobVersionedHashes: make([]common.Hash, len(sections.blobHashes)/32),
	}
	_ = tx.ChainID.UnmarshalSSZ(payload[:32])
	_ = tx.Fees.MaxFee.UnmarshalSSZ(payload[68:100])
	_ = tx.Fees.TipCap.UnmarshalSSZ(payload[100:132])
	for i := range tx.Frames {
		var proof []byte
		if i < proofs.count {
			proof = proofs.at(i)
		}
		if err := tx.Frames[i].decodeSSZ(frames.at(i), proof, i < proofs.count); err != nil {
			return fmt.Errorf("frame %d: %w", i, err)
		}
	}
	for i := range tx.BlobVersionedHashes {
		tx.BlobVersionedHashes[i] = common.Hash(sections.blobHashes[32*i:])
	}
	return nil
}

// FramePayloadHasBlobs reads the blob hash list from a bare or pooled frame
// payload without decoding frames or copying sidecars.
func FramePayloadHasBlobs(payload []byte) bool {
	start, end, err := FramePayloadBounds(payload)
	if err != nil {
		return false
	}
	sections, err := splitFramePayload(payload[start:end])
	return err == nil && len(sections.blobHashes) != 0
}
