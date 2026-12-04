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

package stages

import (
	"context"
	"slices"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/execution/builder"
)

// announceProposalLookahead tells the execution layer which upcoming slots this node's validators propose, when that
// set has changed since it was last told (EIP-8449).
func announceProposalLookahead(ctx context.Context, cfg *Cfg, headSlot uint64, s *state.CachingBeaconState) error {
	if cfg.executionClient == nil || cfg.localValidators == nil {
		return nil
	}
	proposals := proposalLookahead(cfg, headSlot, s)
	if cfg.lookaheadSent && slices.Equal(proposals, cfg.lastLookahead) {
		return nil
	}
	if err := cfg.executionClient.ProposalLookaheadUpdated(ctx, proposals); err != nil {
		return err
	}
	cfg.lastLookahead, cfg.lookaheadSent = proposals, true
	return nil
}

// proposalLookahead lists this node's proposals from the slot after the head to the end of the last epoch the head
// state fixes proposers for: the next one from Fulu (EIP-7917), the current one before.
func proposalLookahead(cfg *Cfg, headSlot uint64, s *state.CachingBeaconState) []builder.Proposal {
	perEpoch := cfg.beaconCfg.SlotsPerEpoch
	lastEpoch := headSlot / perEpoch
	if s.Version() >= clparams.FuluVersion {
		lastEpoch++
	}
	var gasLimit uint64
	if header := s.LatestExecutionPayloadHeader(); header != nil {
		gasLimit = header.GasLimit
	}
	proposals := []builder.Proposal{}
	for slot := headSlot + 1; slot < (lastEpoch+1)*perEpoch && len(proposals) < builder.MaxLookaheadProposals; slot++ {
		proposer, err := s.GetBeaconProposerIndexForSlot(slot)
		if err != nil || !cfg.localValidators.HasAttachedValidator(proposer) {
			continue
		}
		proposals = append(proposals, builder.Proposal{
			Slot:                  slot,
			Timestamp:             state.ComputeTimestampAtSlot(s, slot),
			SuggestedFeeRecipient: cfg.caplinConfig.SuggestedFeeRecipient,
			TargetGasLimit:        gasLimit,
		})
	}
	return proposals
}
