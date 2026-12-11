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
	"encoding/json"
	"errors"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/jsonstream/ethjson"
)

// A JSON null encodes the zero SSZ target. The signing hash covers that address before sender resolution.
type frameJSON struct {
	Mode          hexutil.Uint64  `json:"mode"`
	Flags         hexutil.Uint64  `json:"flags"`
	Target        *common.Address `json:"target"`
	GasLimit      hexutil.Uint64  `json:"gasLimit"`
	StateGasLimit hexutil.Uint64  `json:"stateGasLimit"`
	Value         hexutil.U256    `json:"value"`
	Data          hexutil.Bytes   `json:"data"`
}

func (frame Frame) MarshalJSON() ([]byte, error) {
	return json.Marshal(frameJSON{
		hexutil.Uint64(frame.Mode), hexutil.Uint64(frame.Flags), frame.Target,
		hexutil.Uint64(frame.Limits.Execution), hexutil.Uint64(frame.Limits.State), hexutil.U256(frame.Value), frame.Data,
	})
}

func (frame *Frame) UnmarshalJSON(input []byte) error {
	var dec frameJSON
	if err := json.Unmarshal(input, &dec); err != nil {
		return err
	}
	if dec.Mode > 255 || dec.Flags > 255 || !validModeAndFlags(uint8(dec.Mode), uint8(dec.Flags)) {
		return errors.New("invalid frame mode or flags")
	}
	*frame = Frame{uint8(dec.Mode), uint8(dec.Flags), dec.Target, mdgas.MdGas{Execution: uint64(dec.GasLimit), State: uint64(dec.StateGasLimit)}, uint256.Int(dec.Value), dec.Data}
	return nil
}

type frameTransactionJSON struct {
	Type                 hexutil.Uint64  `json:"type"`
	ChainID              *hexutil.U256   `json:"chainId"`
	NonceKeys            FrameNonceKeys  `json:"nonceKeys"`
	Nonce                *hexutil.Uint64 `json:"nonce"`
	Sender               *common.Address `json:"sender"`
	Frames               []Frame         `json:"frames"`
	MaxPriorityFeePerGas *hexutil.U256   `json:"maxPriorityFeePerGas"`
	MaxFee               *hexutil.U256   `json:"maxFee"`
	BlobVersionedHashes  []common.Hash   `json:"blobVersionedHashes"`
	Hash                 common.Hash     `json:"hash"`
}

func (tx *FrameTransaction) MarshalJSON() ([]byte, error) {
	return json.Marshal(frameTransactionJSON{
		Type: FrameTxType, ChainID: (*hexutil.U256)(&tx.ChainID),
		NonceKeys: tx.NonceKeys, Nonce: (*hexutil.Uint64)(&tx.Nonce), Sender: &tx.SenderAddress,
		Frames: tx.Frames, MaxPriorityFeePerGas: (*hexutil.U256)(&tx.Fees.TipCap),
		MaxFee:              (*hexutil.U256)(&tx.Fees.MaxFee),
		BlobVersionedHashes: tx.BlobVersionedHashes, Hash: tx.Hash(),
	})
}

func (tx *FrameTransaction) UnmarshalJSON(input []byte) error {
	var dec frameTransactionJSON
	if err := json.Unmarshal(input, &dec); err != nil {
		return err
	}
	if dec.ChainID == nil || dec.Nonce == nil || dec.Sender == nil || dec.Frames == nil || dec.MaxFee == nil || dec.MaxPriorityFeePerGas == nil {
		return errors.New("missing required frame transaction field")
	}
	*tx = FrameTransaction{
		ChainID: uint256.Int(*dec.ChainID), NonceKeys: dec.NonceKeys,
		Nonce: uint64(*dec.Nonce), SenderAddress: *dec.Sender,
		Frames: dec.Frames, BlobVersionedHashes: dec.BlobVersionedHashes,
		Fees: FrameFees{MaxFee: uint256.Int(*dec.MaxFee), TipCap: uint256.Int(*dec.MaxPriorityFeePerGas)},
	}
	return tx.Validate()
}

func (*FrameNonceKeys) UnmarshalJSON(input []byte) error {
	rest, ok := bytes.CutPrefix(bytes.TrimSpace(input), []byte("["))
	if !ok || !bytes.Equal(bytes.TrimSpace(rest), []byte("]")) {
		return errors.New("frame nonceKeys must be an empty array")
	}
	return nil
}

func (FrameNonceKeys) MarshalFastJSONTo(s *jsonstream.Stream) error {
	s.WriteEmptyArray()
	return nil
}

type Frames []Frame

func (frames Frames) MarshalFastJSONTo(s *jsonstream.Stream) error {
	jsonstream.ArrayValue(s, frames, writeFrameElem)
	return nil
}

func writeFrameElem(s *jsonstream.Stream, frame *Frame) {
	s.WriteObjectStart()
	ethjson.Quantity(s, "mode", uint64(frame.Mode))
	ethjson.Quantity(s, "flags", uint64(frame.Flags))
	if frame.Target == nil {
		s.Field("target").WriteNil()
	} else {
		ethjson.Data(s, "target", frame.Target[:])
	}
	ethjson.Quantity(s, "gasLimit", frame.Limits.Execution)
	ethjson.Quantity(s, "stateGasLimit", frame.Limits.State)
	ethjson.Quantity256(s, "value", &frame.Value)
	ethjson.Data(s, "data", frame.Data)
	s.WriteObjectEnd()
}
