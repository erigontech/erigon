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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/builder"
)

type lookaheadRecordingEngine struct {
	execution_client.ExecutionEngine
	sent [][]builder.Proposal
}

func (e *lookaheadRecordingEngine) ProposalLookaheadUpdated(_ context.Context, proposals []builder.Proposal) error {
	e.sent = append(e.sent, proposals)
	return nil
}

func TestTheExecutionLayerIsToldTheSlotsThisNodesValidatorsPropose(t *testing.T) {
	config := clparams.MainnetBeaconConfig
	config.AltairForkEpoch, config.BellatrixForkEpoch, config.CapellaForkEpoch = 0, 0, 0
	config.DenebForkEpoch, config.ElectraForkEpoch, config.FuluForkEpoch = 0, 0, 0
	config.InitializeForkSchedule()
	headState := state.New(&config)
	headState.SetVersion(clparams.FuluVersion)
	require.NoError(t, headState.SetSlot(5))
	engine := &lookaheadRecordingEngine{}
	own := validator_params.NewValidatorParams()
	recipient := common.Address{0xfe}
	cfg := &Cfg{beaconCfg: &config, ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, &config), executionClient: engine,
		localValidators: own, caplinConfig: clparams.CaplinConfig{SuggestedFeeRecipient: recipient}}

	require.NoError(t, announceProposalLookahead(context.Background(), cfg, 5, headState))
	require.Equal(t, [][]builder.Proposal{{}}, engine.sent, "a node running no validators announces none")

	proposer, err := headState.GetBeaconProposerIndexForSlot(6)
	require.NoError(t, err)
	own.AddAttachedValidator(proposer)
	require.NoError(t, announceProposalLookahead(context.Background(), cfg, 5, headState))
	require.Len(t, engine.sent, 2)
	got := engine.sent[1]
	require.NotEmpty(t, got)
	require.Equal(t, uint64(6), got[0].Slot)
	require.Equal(t, state.ComputeTimestampAtSlot(headState, 6), got[0].Timestamp)
	require.Equal(t, recipient, got[0].SuggestedFeeRecipient)
	require.LessOrEqual(t, got[len(got)-1].Slot, 2*config.SlotsPerEpoch-1, "no further than the next epoch")
	require.NoError(t, builder.ValidateLookahead(got))
	for _, p := range got {
		idx, err := headState.GetBeaconProposerIndexForSlot(p.Slot)
		require.NoError(t, err)
		require.Equal(t, proposer, idx, "slot %d is this node's", p.Slot)
	}

	require.NoError(t, announceProposalLookahead(context.Background(), cfg, 5, headState))
	require.Len(t, engine.sent, 2, "an unchanged set is not sent again")
}
