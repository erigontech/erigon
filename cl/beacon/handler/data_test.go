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

package handler

import (
	"embed"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beacontest"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/lightclient_utils"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

//go:embed test_data/*
var testData embed.FS

var TestDatae = beacontest.NewBasePathFs(afero.FromIOFS{FS: testData}, "test_data")

//go:embed harness/*
var testHarness embed.FS

var Harnesses = beacontest.NewBasePathFs(afero.FromIOFS{FS: testHarness}, "harness")

type harnessConfig struct {
	t         *testing.T
	v         clparams.StateVersion
	finalized bool
	forkmode  int
}

func defaultHarnessOpts(c harnessConfig) []beacontest.HarnessOption {
	logger := log.New()
	for _, v := range os.Args {
		if !strings.Contains(v, "test.v") || strings.Contains(v, "test.v=false") {
			logger.SetHandler(log.DiscardHandler())
		}
	}
	db, blocks, _, preState, postState, handler, _, sm, fcu, _ := setupTestingHandler(c.t, c.v, logger, true)

	var err error

	lastBlockRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(c.t, err)

	if c.v >= clparams.AltairVersion {
		fcu.LightClientBootstraps[lastBlockRoot], err = lightclient_utils.CreateLightClientBootstrap(postState, blocks[len(blocks)-1])
		require.NoError(c.t, err)
		fcu.NewestLCUpdate = cltypes.NewLightClientUpdate(postState.Version(), postState.BeaconConfig())
		fcu.NewestLCUpdate.NextSyncCommittee = postState.NextSyncCommittee()
		fcu.NewestLCUpdate.SignatureSlot = 1234
		fcu.NewestLCUpdate.SyncAggregate = blocks[len(blocks)-1].Block.Body.SyncAggregate
		fcu.NewestLCUpdate.AttestedHeader, err = lightclient_utils.BlockToLightClientHeader(blocks[len(blocks)-1])
		require.NoError(c.t, err)
		fcu.NewestLCFinalityUpdate = fcu.NewestLCUpdate
		fcu.NewestLCUpdate.FinalizedHeader = fcu.NewestLCUpdate.AttestedHeader
		fcu.LCUpdates[1] = fcu.NewestLCUpdate
		fcu.LCUpdates[2] = fcu.NewestLCUpdate
	}

	if (c.v == clparams.Phase0Version || c.v == clparams.BellatrixVersion) && c.finalized {
		startSlot := handler.beaconChainCfg.RoundSlotToEpoch(blocks[len(blocks)-1].Block.Slot)
		writeFinalizedCheckpoint(c.t, db, handler.beaconChainCfg, startSlot, startSlot+handler.beaconChainCfg.SlotsPerEpoch, postState.FinalizedCheckpoint().Epoch)
	}

	if c.forkmode == 0 {
		fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
		require.NoError(c.t, err)
		fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot

		fcu.JustifiedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}
		if c.finalized {
			fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}
			fcu.FinalizedSlotVal = math.MaxUint64
		} else {
			fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}
			fcu.FinalizedSlotVal = 0
			fcu.StateAtBlockRootVal[fcu.HeadVal] = postState
			if c.v == clparams.Phase0Version {
				lastSlot := (postState.Slot()/handler.beaconChainCfg.SlotsPerEpoch)*handler.beaconChainCfg.SlotsPerEpoch - 1
				root, err := postState.GetBlockRootAtSlot(lastSlot)
				require.NoError(c.t, err)
				recentState, err := preState.Copy()
				require.NoError(c.t, err)
				found := false
				for _, block := range blocks {
					if block.Block.Slot > lastSlot {
						break
					}
					require.NoError(c.t, transition.TransitionState(recentState, block, nil, false))
					blockRoot, err := block.Block.HashSSZ()
					require.NoError(c.t, err)
					if common.Hash(blockRoot) == root {
						found = true
						break
					}
				}
				require.True(c.t, found)
				if recentState.Slot() < lastSlot {
					require.NoError(c.t, transition.DefaultMachine.ProcessSlots(recentState, lastSlot))
				}
				stateRoot, err := recentState.BlockRoot()
				require.NoError(c.t, err)
				require.Equal(c.t, root, common.Hash(stateRoot))
				fcu.StateAtBlockRootVal[root] = recentState
			}
			require.NoError(c.t, sm.OnHeadState(postState))
		}
	}

	if c.forkmode == 1 {
		require.NoError(c.t, sm.OnHeadState(postState))
		var s *state.CachingBeaconState
		// ViewHeadState returns ErrNotSynced until OnHeadState above has taken effect.
		var viewErr error
		for range 1000 {
			viewErr = sm.ViewHeadState(func(headState *state.CachingBeaconState) error {
				s = headState
				return nil
			})
			if viewErr == nil {
				break
			}
			time.Sleep(time.Millisecond)
		}
		require.NoError(c.t, viewErr)
		require.NotNil(c.t, s)
		require.NoError(c.t, s.SetSlot(789274827847783))

		fcu.HeadSlotVal = 128
		fcu.HeadVal = common.Hash{1, 2, 3}

		fcu.WeightsMock = []forkchoice.ForkNode{
			{
				BlockRoot:  common.Hash{1, 2, 3},
				ParentRoot: common.Hash{1, 2, 3},
				Slot:       128,
				Weight:     1,
			},
			{
				BlockRoot:  common.Hash{1, 2, 2, 4, 5, 3},
				ParentRoot: common.Hash{1, 2, 5},
				Slot:       128,
				Weight:     2,
			},
		}

		fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 1, Root: common.Hash{1, 2, 3}}
		fcu.JustifiedCheckpointVal = solid.Checkpoint{Epoch: 2, Root: common.Hash{1, 2, 3}}
	}
	require.NoError(c.t, sm.OnHeadState(postState))

	return []beacontest.HarnessOption{
		beacontest.WithTesting(c.t),
		beacontest.WithFilesystem("td", TestDatae),
		beacontest.WithHandler("i", handler),
	}
}
