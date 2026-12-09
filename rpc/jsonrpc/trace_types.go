// Copyright 2024 The Erigon Authors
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

package jsonrpc

import (
	"fmt"
	"strings"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/jsonstream/ethjson"
)

// ParityTrace A trace in the desired format (Parity/OpenEthereum) See: https://openethereum.github.io/JSONRPC-trace-module
type ParityTrace struct {
	// Do not change the ordering of these fields -- allows for easier comparison with other clients
	Action              any          `json:"action"` // Can be either CallTraceAction or CreateTraceAction
	BlockHash           *common.Hash `json:"blockHash,omitempty"`
	BlockNumber         *uint64      `json:"blockNumber,omitempty"`
	Error               string       `json:"error,omitempty"`
	Result              any          `json:"result"`
	Subtraces           int          `json:"subtraces"`
	TraceAddress        []int        `json:"traceAddress"`
	TransactionHash     *common.Hash `json:"transactionHash,omitempty"`
	TransactionPosition *uint64      `json:"transactionPosition,omitempty"`
	Type                string       `json:"type"`
}

// ParityTraces An array of parity traces
type ParityTraces []ParityTrace

// MarshalFastJSONTo streams trace_block and trace_transaction results in encoding/json's field
// order and forms, except that a record localized to a block always carries transactionHash and
// transactionPosition, null for a reward. An action or result of a type it does not know fails
// before the first write.
func (ts ParityTraces) MarshalFastJSONTo(s *jsonstream.Stream) error {
	if ts == nil {
		s.WriteNil()
		return nil
	}
	for i := range ts {
		if err := ts[i].checkKinds(); err != nil {
			return err
		}
	}
	s.WriteArrayStart()
	for i := range ts {
		ts[i].marshalFastJSONTo(s)
	}
	s.WriteArrayEnd()
	return nil
}

func (t *ParityTrace) MarshalFastJSONTo(s *jsonstream.Stream) error {
	if err := t.checkKinds(); err != nil {
		return err
	}
	t.marshalFastJSONTo(s)
	return nil
}

func (t *ParityTrace) checkKinds() error {
	switch t.Action.(type) {
	case nil, *CallTraceAction, *CreateTraceAction, *SuicideTraceAction, *RewardTraceAction:
	default:
		return fmt.Errorf("trace action of type %T has no JSON writer", t.Action)
	}
	switch t.Result.(type) {
	case nil, *TraceResult, *CreateTraceResult:
	default:
		return fmt.Errorf("trace result of type %T has no JSON writer", t.Result)
	}
	return nil
}

func (t *ParityTrace) marshalFastJSONTo(s *jsonstream.Stream) {
	s.WriteObjectStart()
	s.Field("action")
	switch a := t.Action.(type) {
	case *CallTraceAction:
		a.marshalFastJSONTo(s)
	case *CreateTraceAction:
		a.marshalFastJSONTo(s)
	case *SuicideTraceAction:
		a.marshalFastJSONTo(s)
	case *RewardTraceAction:
		a.marshalFastJSONTo(s)
	default:
		s.WriteNil()
	}
	if t.BlockHash != nil {
		ethjson.Data(s, "blockHash", t.BlockHash[:])
	}
	if t.BlockNumber != nil {
		s.Field("blockNumber").Uint(*t.BlockNumber)
	}
	if t.Error != "" {
		s.Field("error").WriteString(t.Error)
	}
	s.Field("result")
	switch r := t.Result.(type) {
	case *TraceResult:
		r.marshalFastJSONTo(s)
	case *CreateTraceResult:
		r.marshalFastJSONTo(s)
	default:
		s.WriteNil()
	}
	s.Field("subtraces").Int(int64(t.Subtraces))
	s.Field("traceAddress")
	jsonstream.ArrayValue(s, t.TraceAddress, writeIntElem)
	localized := t.BlockHash != nil
	if t.TransactionHash != nil {
		ethjson.Data(s, "transactionHash", t.TransactionHash[:])
	} else if localized {
		s.Field("transactionHash").WriteNil()
	}
	if t.TransactionPosition != nil {
		s.Field("transactionPosition").Uint(*t.TransactionPosition)
	} else if localized {
		s.Field("transactionPosition").WriteNil()
	}
	s.Field("type").WriteString(t.Type)
	s.WriteObjectEnd()
}

func writeIntElem(s *jsonstream.Stream, v *int) { s.Int(int64(*v)) }

type CallTraceAction struct {
	From     common.Address  `json:"from"`
	CallType string          `json:"callType"`
	Gas      hexutil.U256    `json:"gas"`
	StateGas *hexutil.Uint64 `json:"stateGasReservoir,omitempty"`
	Input    hexutil.Bytes   `json:"input"`
	To       common.Address  `json:"to"`
	Value    hexutil.U256    `json:"value"`
}

func (a *CallTraceAction) marshalFastJSONTo(s *jsonstream.Stream) {
	if a == nil {
		s.WriteNil()
		return
	}
	s.WriteObjectStart()
	ethjson.Data(s, "from", a.From[:])
	s.Field("callType").WriteString(a.CallType)
	ethjson.Quantity256(s, "gas", (*uint256.Int)(&a.Gas))
	if a.StateGas != nil {
		ethjson.Quantity(s, "stateGasReservoir", *a.StateGas)
	}
	ethjson.Data(s, "input", a.Input)
	ethjson.Data(s, "to", a.To[:])
	ethjson.Quantity256(s, "value", (*uint256.Int)(&a.Value))
	s.WriteObjectEnd()
}

type CreateTraceAction struct {
	From           common.Address  `json:"from"`
	CreationMethod string          `json:"creationMethod"`
	Gas            hexutil.U256    `json:"gas"`
	StateGas       *hexutil.Uint64 `json:"stateGasReservoir,omitempty"`
	Init           hexutil.Bytes   `json:"init"`
	Value          hexutil.U256    `json:"value"`
}

func (a *CreateTraceAction) marshalFastJSONTo(s *jsonstream.Stream) {
	if a == nil {
		s.WriteNil()
		return
	}
	s.WriteObjectStart()
	ethjson.Data(s, "from", a.From[:])
	s.Field("creationMethod").WriteString(a.CreationMethod)
	ethjson.Quantity256(s, "gas", (*uint256.Int)(&a.Gas))
	if a.StateGas != nil {
		ethjson.Quantity(s, "stateGasReservoir", *a.StateGas)
	}
	ethjson.Data(s, "init", a.Init)
	ethjson.Quantity256(s, "value", (*uint256.Int)(&a.Value))
	s.WriteObjectEnd()
}

type SuicideTraceAction struct {
	Address       common.Address `json:"address"`
	RefundAddress common.Address `json:"refundAddress"`
	Balance       hexutil.U256   `json:"balance"`
}

func (a *SuicideTraceAction) marshalFastJSONTo(s *jsonstream.Stream) {
	if a == nil {
		s.WriteNil()
		return
	}
	s.WriteObjectStart()
	ethjson.Data(s, "address", a.Address[:])
	ethjson.Data(s, "refundAddress", a.RefundAddress[:])
	ethjson.Quantity256(s, "balance", (*uint256.Int)(&a.Balance))
	s.WriteObjectEnd()
}

type RewardTraceAction struct {
	Author     common.Address `json:"author"`
	RewardType string         `json:"rewardType"`
	Value      hexutil.U256   `json:"value"`
}

func (a *RewardTraceAction) marshalFastJSONTo(s *jsonstream.Stream) {
	if a == nil {
		s.WriteNil()
		return
	}
	s.WriteObjectStart()
	ethjson.Data(s, "author", a.Author[:])
	s.Field("rewardType").WriteString(a.RewardType)
	ethjson.Quantity256(s, "value", (*uint256.Int)(&a.Value))
	s.WriteObjectEnd()
}

type CreateTraceResult struct {
	// Do not change the ordering of these fields -- allows for easier comparison with other clients
	Address      *common.Address `json:"address,omitempty"`
	Code         hexutil.Bytes   `json:"code"`
	GasUsed      *hexutil.U256   `json:"gasUsed"`                // execution gas for the root frame and each child frame.
	StateGasUsed *hexutil.Int64  `json:"stateGasUsed,omitempty"` // amsterdam: signed net state usage for the root frame and each child frame.
}

func (r *CreateTraceResult) marshalFastJSONTo(s *jsonstream.Stream) {
	if r == nil {
		s.WriteNil()
		return
	}
	s.WriteObjectStart()
	if r.Address != nil {
		ethjson.Data(s, "address", r.Address[:])
	}
	ethjson.Data(s, "code", r.Code)
	jsonstream.Text(s, "gasUsed", r.GasUsed)
	if r.StateGasUsed != nil {
		jsonstream.Text(s, "stateGasUsed", r.StateGasUsed)
	}
	s.WriteObjectEnd()
}

// TraceResult A parity formatted trace result
type TraceResult struct {
	// Do not change the ordering of these fields -- allows for easier comparison with other clients
	GasUsed      *hexutil.U256  `json:"gasUsed"` // execution gas; the synthetic transaction root reports receipt gas.
	Output       hexutil.Bytes  `json:"output"`
	StateGasUsed *hexutil.Int64 `json:"stateGasUsed,omitempty"` // amsterdam: signed net state usage; the synthetic transaction root reports block state gas.
}

func (r *TraceResult) marshalFastJSONTo(s *jsonstream.Stream) {
	if r == nil {
		s.WriteNil()
		return
	}
	s.WriteObjectStart()
	jsonstream.Text(s, "gasUsed", r.GasUsed)
	ethjson.Data(s, "output", r.Output)
	if r.StateGasUsed != nil {
		jsonstream.Text(s, "stateGasUsed", r.StateGasUsed)
	}
	s.WriteObjectEnd()
}

// Allows for easy printing of a parity trace for debugging
func (t ParityTrace) String() string {
	var ret strings.Builder
	//ret.WriteString(fmt.Sprintf("Action.SelfDestructed: %s\n", t.Action.SelfDestructed))
	//ret.WriteString(fmt.Sprintf("Action.Balance: %s\n", t.Action.Balance))
	//ret.WriteString(fmt.Sprintf("Action.CallType: %s\n", t.Action.CallType))
	//ret.WriteString(fmt.Sprintf("Action.From: %s\n", t.Action.From))
	//ret.WriteString(fmt.Sprintf("Action.Gas: %d\n", t.Action.Gas.ToInt()))
	//ret.WriteString(fmt.Sprintf("Action.Init: %s\n", t.Action.Init))
	//ret.WriteString(fmt.Sprintf("Action.Input: %s\n", t.Action.Input))
	//ret.WriteString(fmt.Sprintf("Action.RefundAddress: %s\n", t.Action.RefundAddress))
	//ret.WriteString(fmt.Sprintf("Action.To: %s\n", t.Action.To))
	//ret.WriteString(fmt.Sprintf("Action.Value: %s\n", t.Action.Value))
	ret.WriteString(fmt.Sprintf("BlockHash: %v\n", t.BlockHash))
	if t.BlockNumber != nil {
		ret.WriteString(fmt.Sprintf("BlockNumber: %d\n", *t.BlockNumber))
	}
	//ret.WriteString(fmt.Sprintf("Result.Address: %s\n", t.Result.Address))
	//ret.WriteString(fmt.Sprintf("Result.Code: %s\n", t.Result.Code))
	//ret.WriteString(fmt.Sprintf("Result.GasUsed: %s\n", t.Result.GasUsed))
	//ret.WriteString(fmt.Sprintf("Result.Output: %s\n", t.Result.Output))
	ret.WriteString(fmt.Sprintf("Subtraces: %d\n", t.Subtraces))
	ret.WriteString(fmt.Sprintf("TraceAddress: %v\n", t.TraceAddress))
	ret.WriteString(fmt.Sprintf("TransactionHash: %v\n", t.TransactionHash))
	if t.TransactionPosition != nil {
		ret.WriteString(fmt.Sprintf("TransactionPosition: %d\n", *t.TransactionPosition))
	}
	ret.WriteString(fmt.Sprintf("Type: %s\n", t.Type))
	return ret.String()
}
