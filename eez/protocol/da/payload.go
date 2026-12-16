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
package da

import (
	"errors"
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
)

// ErrProfile reports a valid stream that the client DA profile does not admit.
var ErrProfile = errors.New("stream outside the DA profile")

// Action is one Call of an action bracket and its ReturnSuccess or
// ReturnFail.
type Action struct {
	// SourceRollupID is the rollup the transaction starts on, which the Call
	// leaves.
	SourceRollupID uint64
	TargetRollupID uint64
	SourceAddress  common.Address
	TargetAddress  common.Address
	Value          uint256.Int
	Gas            uint64
	Data           []byte
	Success        bool
	ReturnData     []byte
}

// Payload is a batch's DA payload under the client profile.
type Payload struct {
	// RollupID is the rollup whose operations the stream carries.
	RollupID uint64
	// Operations is the rollup-defined content of the RollupOperation.
	Operations []byte
	// Brackets are the action brackets in stream order, each of one Call or
	// more, the sibling calls of one transaction; bracket i is manifest
	// index i.
	Brackets [][]Action
}

// SingleCalls returns actions as brackets of one call each.
func SingleCalls(actions []Action) [][]Action {
	out := make([][]Action, len(actions))
	for i := range actions {
		out[i] = actions[i : i+1 : i+1]
	}
	return out
}

// ParsePayload applies the client profile to a decoded stream: one
// RollupOperation first, then action brackets of one Call or more, each with
// its return, whose Initiate carries no tx_data.
func ParsePayload(msgs []Message) (*Payload, error) {
	if len(msgs) == 0 || msgs[0].Type != RollupOperation {
		return nil, fmt.Errorf("%w: no leading RollupOperation", ErrProfile)
	}
	p := &Payload{RollupID: msgs[0].RollupID, Operations: msgs[0].Data}
	rest := msgs[1:]
	for len(rest) > 0 {
		n := len(p.Brackets)
		switch {
		case rest[0].Type != InitiateCrossRollupTransaction:
			return nil, fmt.Errorf("%w: bracket %d opens with message type %d", ErrProfile, n, rest[0].Type)
		case len(rest[0].Data) != 0:
			return nil, fmt.Errorf("%w: bracket %d carries tx_data", ErrProfile, n)
		}
		rest = rest[1:]
		var bracket []Action
		for {
			if len(rest) < 3 {
				return nil, fmt.Errorf("%w: incomplete bracket %d", ErrProfile, n)
			}
			call, ret := &rest[0], &rest[1]
			if call.Type != Call || (ret.Type != ReturnSuccess && ret.Type != ReturnFail) {
				return nil, fmt.Errorf("%w: bracket %d call %d has message types %d, %d", ErrProfile, n, len(bracket), call.Type, ret.Type)
			}
			bracket = append(bracket, Action{
				SourceRollupID: call.FromRollup,
				TargetRollupID: call.RollupID,
				SourceAddress:  call.FromAddress,
				TargetAddress:  call.ToAddress,
				Value:          call.Value,
				Gas:            call.Gas,
				Data:           call.Data,
				Success:        ret.Type == ReturnSuccess,
				ReturnData:     ret.Data,
			})
			rest = rest[2:]
			if rest[0].Type == FinishCrossRollupTransaction {
				rest = rest[1:]
				break
			}
		}
		p.Brackets = append(p.Brackets, bracket)
	}
	return p, nil
}
