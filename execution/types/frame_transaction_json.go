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
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/jsonstream/ethjson"
)

// Preserve a null target. Replacing it with the sender would change the signing hash.
type frameJSON struct {
	Mode         *hexutil.Uint64 `json:"mode"`
	Flags        *hexutil.Uint64 `json:"flags"`
	Target       *common.Address `json:"target"`
	ExecutionGas *hexutil.Uint64 `json:"executionGas"`
	StateGas     *hexutil.Uint64 `json:"stateGas"`
	Value        *hexutil.U256   `json:"value"`
	Data         *hexutil.Bytes  `json:"data"`
}

func (frame Frame) MarshalJSON() ([]byte, error) {
	mode, flags := hexutil.Uint64(frame.Mode), hexutil.Uint64(frame.Flags)
	return json.Marshal(frameJSON{
		Mode:         &mode,
		Flags:        &flags,
		Target:       frame.Target,
		ExecutionGas: (*hexutil.Uint64)(&frame.Limits.Execution),
		StateGas:     (*hexutil.Uint64)(&frame.Limits.State),
		Value:        (*hexutil.U256)(&frame.Value),
		Data:         (*hexutil.Bytes)(&frame.Data),
	})
}

func (frame *Frame) UnmarshalJSON(input []byte) error {
	var dec frameJSON
	if err := json.Unmarshal(input, &dec); err != nil {
		return err
	}
	if dec.Mode == nil || dec.Flags == nil || dec.ExecutionGas == nil || dec.StateGas == nil || dec.Value == nil || dec.Data == nil {
		return errors.New("missing required frame field")
	}
	if *dec.Mode > 255 || *dec.Flags > 255 || !validModeAndFlags(uint8(*dec.Mode), uint8(*dec.Flags)) {
		return errors.New("invalid frame mode or flags")
	}
	*frame = Frame{
		Mode:   uint8(*dec.Mode),
		Flags:  uint8(*dec.Flags),
		Target: dec.Target,
		Limits: mdgas.MdGas{
			Execution: uint64(*dec.ExecutionGas),
			State:     uint64(*dec.StateGas),
		},
		Value: uint256.Int(*dec.Value),
		Data:  *dec.Data,
	}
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
		Type:                 FrameTxType,
		ChainID:              (*hexutil.U256)(&tx.ChainID),
		NonceKeys:            tx.NonceKeys,
		Nonce:                (*hexutil.Uint64)(&tx.Nonce),
		Sender:               &tx.SenderAddress,
		Frames:               tx.Frames,
		MaxPriorityFeePerGas: (*hexutil.U256)(&tx.Fees.TipCap),
		MaxFee:               (*hexutil.U256)(&tx.Fees.MaxFee),
		BlobVersionedHashes:  tx.BlobVersionedHashes,
		Hash:                 tx.Hash(),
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
		ChainID:       uint256.Int(*dec.ChainID),
		NonceKeys:     dec.NonceKeys,
		Nonce:         uint64(*dec.Nonce),
		SenderAddress: *dec.Sender,
		Frames:        dec.Frames,
		Fees: FrameFees{
			MaxFee: uint256.Int(*dec.MaxFee),
			TipCap: uint256.Int(*dec.MaxPriorityFeePerGas),
		},
		BlobVersionedHashes: dec.BlobVersionedHashes,
	}
	return tx.Validate()
}

func (keys *FrameNonceKeys) UnmarshalJSON(input []byte) error {
	rest, ok := bytes.CutPrefix(bytes.TrimSpace(input), []byte("["))
	if !ok || !bytes.Equal(bytes.TrimSpace(rest), []byte("]")) {
		return errors.New("frame nonceKeys must be an empty array")
	}
	keys.raw = nil
	return nil
}

func (keys FrameNonceKeys) MarshalJSON() ([]byte, error) {
	if keys.raw == nil {
		return []byte("[]"), nil
	}
	return jsonstream.Marshal(keys)
}

func (keys FrameNonceKeys) MarshalFastJSONTo(s *jsonstream.Stream) error {
	if keys.raw == nil {
		s.WriteEmptyArray()
		return nil
	}
	// Bad blocks can contain arbitrary RLP in this reserved list. Show each
	// encoded item as hex, keeping any malformed tail as a single item.
	items, _, err := rlp.SplitList(*keys.raw)
	if err != nil {
		return err
	}
	s.WriteArrayStart()
	for len(items) > 0 {
		_, _, rest, err := rlp.Split(items)
		if err != nil {
			s.WriteHex(items)
			break
		}
		s.WriteHex(items[:len(items)-len(rest)])
		items = rest
	}
	s.WriteArrayEnd()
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
	ethjson.Quantity(s, "executionGas", frame.Limits.Execution)
	ethjson.Quantity(s, "stateGas", frame.Limits.State)
	ethjson.Quantity256(s, "value", &frame.Value)
	ethjson.Data(s, "data", frame.Data)
	s.WriteObjectEnd()
}
