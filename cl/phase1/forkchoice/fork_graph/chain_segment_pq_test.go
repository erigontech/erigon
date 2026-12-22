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

package fork_graph

import (
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

// PQ removes sync committees, so a PQ block builds no light-client update or bootstrap.
func TestChainSegmentPQBuildsNoLightClientData(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = 0, 0, 0, 0, 0
	anchorState := state.New(&cfg)
	anchorState.SetVersion(clparams.IzarVersion)
	graph, err := NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{Beacon: true})
	require.NoError(t, err)
	g := graph.(*forkGraphDisk)
	g.blocks.Store(g.anchorRoot, cltypes.NewSignedBeaconBlock(&cfg, clparams.IzarVersion))

	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.IzarVersion)
	block.Block.Slot = 1
	block.Block.ParentRoot = g.anchorRoot
	seg, result, err := g.BeginChainSegment(block, mustBlockRoot(t, block), true)
	require.NoError(t, err)
	require.Equal(t, Started, result)
	require.False(t, seg.buildLCUpdate)

	seg.runTransition = false
	seg.Transition()
	require.NoError(t, seg.err)
	require.Nil(t, seg.lcBootstrap)
}
