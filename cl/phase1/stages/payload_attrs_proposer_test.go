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

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
)

type proposerRecordingEngine struct {
	execution_client.ExecutionEngine
	proposers []uint64
}

func (e *proposerRecordingEngine) NewPayloadAttrs(_ context.Context, _ common.Hash, _ *engine_types.PayloadAttributes, proposerIndex uint64) error {
	e.proposers = append(e.proposers, proposerIndex)
	return nil
}

func TestTheExecutionLayerIsToldWhoProposesTheSlotItsAttributesAreFor(t *testing.T) {
	config := clparams.MainnetBeaconConfig
	config.AltairForkEpoch, config.BellatrixForkEpoch, config.CapellaForkEpoch = 0, 0, 0
	config.DenebForkEpoch, config.ElectraForkEpoch, config.FuluForkEpoch = 0, 0, 0
	config.InitializeForkSchedule()
	headState := state.New(&config)
	headState.SetVersion(clparams.FuluVersion)
	require.NoError(t, headState.SetSlot(5))
	emitter := beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 1)
	defer emitter.State().Subscribe(events).Unsubscribe()
	engine := &proposerRecordingEngine{}
	cfg := &Cfg{beaconCfg: &config, ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, &config), emitter: emitter, executionClient: engine}

	require.NoError(t, emitNextPaylodAttributesEvent(context.Background(), cfg, 5, common.Hash{}, headState))

	want, err := headState.GetBeaconProposerIndexForSlot(6)
	require.NoError(t, err)
	require.Equal(t, []uint64{want}, engine.proposers)
	require.Len(t, events, 1)
	require.Equal(t, want, (<-events).Data.(*beaconevents.PayloadAttributesData).Data.ProposerIndex)
}
