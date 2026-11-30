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

package builder

import (
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common"
)

// Proposal is an upcoming slot the consensus layer's own validators propose (EIP-8449 ProposalV1).
type Proposal struct {
	Slot                  uint64
	Timestamp             uint64
	SuggestedFeeRecipient common.Address
	TargetGasLimit        uint64
}

// MaxLookaheadProposals is the most proposals one lookahead may announce.
const MaxLookaheadProposals = 256

var (
	ErrLookaheadTooLarge = errors.New("proposal lookahead too large")
	ErrInvalidLookahead  = errors.New("invalid proposal lookahead")
)

// ValidateLookahead checks a lookahead as a whole: bounded, with slot and timestamp strictly increasing.
func ValidateLookahead(proposals []Proposal) error {
	if len(proposals) > MaxLookaheadProposals {
		return fmt.Errorf("%w: %d proposals, at most %d", ErrLookaheadTooLarge, len(proposals), MaxLookaheadProposals)
	}
	for i := 1; i < len(proposals); i++ {
		prev, cur := proposals[i-1], proposals[i]
		if cur.Slot <= prev.Slot || cur.Timestamp <= prev.Timestamp {
			return fmt.Errorf("%w: proposal %d (slot %d, timestamp %d) does not follow slot %d, timestamp %d",
				ErrInvalidLookahead, i, cur.Slot, cur.Timestamp, prev.Slot, prev.Timestamp)
		}
	}
	return nil
}
