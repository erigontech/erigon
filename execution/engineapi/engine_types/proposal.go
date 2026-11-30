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

package engine_types

import (
	"encoding/json"
	"errors"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// ProposalV1 is one entry of engine_proposalLookaheadUpdatedV1 (EIP-8449); every field is required.
type ProposalV1 struct {
	Slot                  hexutil.Uint64 `json:"slot"`
	Timestamp             hexutil.Uint64 `json:"timestamp"`
	SuggestedFeeRecipient common.Address `json:"suggestedFeeRecipient"`
	TargetGasLimit        hexutil.Uint64 `json:"targetGasLimit"`
}

func (p *ProposalV1) UnmarshalJSON(input []byte) error {
	var dec struct {
		Slot                  *hexutil.Uint64 `json:"slot"`
		Timestamp             *hexutil.Uint64 `json:"timestamp"`
		SuggestedFeeRecipient *common.Address `json:"suggestedFeeRecipient"`
		TargetGasLimit        *hexutil.Uint64 `json:"targetGasLimit"`
	}
	if err := json.Unmarshal(input, &dec); err != nil {
		return err
	}
	if dec.Slot == nil || dec.Timestamp == nil || dec.SuggestedFeeRecipient == nil || dec.TargetGasLimit == nil {
		return errors.New("proposal is missing a required field")
	}
	*p = ProposalV1{Slot: *dec.Slot, Timestamp: *dec.Timestamp, SuggestedFeeRecipient: *dec.SuggestedFeeRecipient, TargetGasLimit: *dec.TargetGasLimit}
	return nil
}
