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

package stages

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	das_mock_services "github.com/erigontech/erigon/cl/das/mock_services"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

// currentSlot can overshoot the captured chainTipSlot; slotsRemaining must clamp
// to 0 rather than underflow into a ~2^64 slot count.
func TestForwardSyncProgress_CurrentSlotPastChainTip(t *testing.T) {
	slotsRemaining, ratePerSec := forwardSyncProgress(1_000_000, 1_000_050, 999_900, 30)
	if slotsRemaining != 0 {
		t.Fatalf("slotsRemaining = %d, want 0 when current slot is past the tip", slotsRemaining)
	}
	if ratePerSec < 0 {
		t.Fatalf("ratePerSec must not be negative, got %g", ratePerSec)
	}
}

// A reorg can drop currentSlot below prevProgress; the rate must clamp to 0
// rather than underflow the slots-processed denominator.
func TestForwardSyncProgress_ReorgBelowPrevProgress(t *testing.T) {
	slotsRemaining, ratePerSec := forwardSyncProgress(1_000_000, 900_000, 950_000, 30)
	if slotsRemaining != 100_000 {
		t.Fatalf("slotsRemaining = %d, want 100000", slotsRemaining)
	}
	if ratePerSec != 0 {
		t.Fatalf("ratePerSec = %g, want 0 when current slot is below prev progress", ratePerSec)
	}
}

// Normal case: slotsRemaining is the tip gap, rate is slots processed per second.
func TestForwardSyncProgress_Normal(t *testing.T) {
	slotsRemaining, ratePerSec := forwardSyncProgress(1_000_000, 900_000, 899_700, 30)
	if slotsRemaining != 100_000 {
		t.Fatalf("slotsRemaining = %d, want 100000", slotsRemaining)
	}
	if ratePerSec != 10 { // (900000-899700)/30
		t.Fatalf("ratePerSec = %g, want 10", ratePerSec)
	}
}

func TestForwardSyncFlushesBlockCollectorAfterInsertion(t *testing.T) {
	for _, test := range []struct {
		name             string
		supportInsertion bool
		canceled         bool
		flushErr         error
		wantFlushes      int
	}{
		{name: "insertion supported", supportInsertion: true, wantFlushes: 1},
		{name: "flush failure", supportInsertion: true, flushErr: errors.New("flush failed"), wantFlushes: 1},
		{name: "canceled", supportInsertion: true, canceled: true},
		{name: "insertion unsupported"},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, _, _, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
			anchorSlot := cfg.forkChoice.AnchorSlot()
			cfg.beaconCfg.GloasForkEpoch = anchorSlot/cfg.beaconCfg.SlotsPerEpoch + 1
			cfg.beaconCfg.InitializeForkSchedule()
			engine.supportInsertion = test.supportInsertion
			collector := &gloasCollectorTest{flushErr: test.flushErr}
			cfg.blockCollector = collector
			clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
			clock.EXPECT().GetCurrentEpoch().Return(anchorSlot / cfg.beaconCfg.SlotsPerEpoch)
			clock.EXPECT().GetCurrentSlot().Return(anchorSlot)
			cfg.ethClock = clock

			ctx := t.Context()
			if test.canceled {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			require.NoError(t, forwardSync(ctx, log.Root(), cfg, Args{}))
			require.Equal(t, test.wantFlushes, collector.flushCalls)
		})
	}
}

// Forward sync imports blocks without their columns, so it asks for a backfill of the range it
// imported; nothing is asked when it imported nothing.
func TestRequestCustodyBackfillAsksForTheImportedRange(t *testing.T) {
	ctrl := gomock.NewController(t)
	peerDas := das_mock_services.NewMockPeerDas(ctrl)
	peerDas.EXPECT().BackfillCustodyColumns(uint64(100), uint64(164)).Times(1)
	cfg := &Cfg{peerDas: peerDas}

	requestCustodyBackfill(cfg, 100, 164)
	requestCustodyBackfill(cfg, 100, 100)
	requestCustodyBackfill(&Cfg{}, 100, 164)
}

type unavailableCheckpointGraph struct {
	fork_graph.ForkGraph
	err error
}

func (g unavailableCheckpointGraph) CurrentStateLocked(common.Hash) *state.CachingBeaconState {
	return nil
}

func (g unavailableCheckpointGraph) ReplayState(common.Hash) (*state.CachingBeaconState, error) {
	return nil, g.err
}

func TestForwardSyncContinuesAfterCheckpointStateReadError(t *testing.T) {
	beaconCfg := &clparams.MainnetBeaconConfig
	checkpointSlot := beaconCfg.FuluForkEpoch * beaconCfg.SlotsPerEpoch
	for _, tc := range []struct {
		name          string
		version       clparams.StateVersion
		shouldInsert  bool
		wantCollected int
	}{
		{"fulu", clparams.FuluVersion, true, 1},
		{"fulu without insertion", clparams.FuluVersion, false, 0},
		{"gloas", clparams.GloasVersion, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			block := cltypes.NewSignedBeaconBlock(beaconCfg, tc.version)
			block.Block.Slot = checkpointSlot
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			withUnreadableState := func(graph fork_graph.ForkGraph) fork_graph.ForkGraph {
				accepted := &chainTipBatchForkGraph{
					ForkGraph: graph,
					parents:   map[common.Hash]*cltypes.SignedBeaconBlock{root: block},
				}
				return unavailableCheckpointGraph{accepted, errors.New("checkpoint state unavailable")}
			}
			cfg := newLockOrderFixtureWithConfig(t, checkpointSlot-1, nil, common.Hash{1}, tc.version == clparams.GloasVersion, withUnreadableState).cfg
			cfg.indiciesDB = mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			collector := &gloasCollectorTest{}
			cfg.blockCollector = collector

			progress, err := processDownloadedBlockBatches(t.Context(), log.Root(), cfg, checkpointSlot-1, tc.shouldInsert, []*cltypes.SignedBeaconBlock{block}, nil)
			require.NoError(t, err)
			require.Equal(t, checkpointSlot, progress)
			require.Equal(t, tc.wantCollected, collector.calls)
		})
	}
}

func TestForwardSyncProgressWithMissingParent(t *testing.T) {
	f := newAncestorLookupFixture(t)
	start := f.parent.Block.Slot
	first, _ := f.child(f.parent, start+1)
	missingParent, _ := f.child(first, start+2)
	orphan, _ := f.child(missingParent, start+3)
	connectedChild, _ := f.child(first, start+4)
	f.tickTo(connectedChild.Block.Slot)

	process := func(from uint64, blocks ...*cltypes.SignedBeaconBlock) uint64 {
		t.Helper()
		progress, err := processDownloadedBlockBatches(t.Context(), log.Root(), f.cfg, from, false, blocks, nil)
		require.NoError(t, err)
		return progress
	}
	// The batches share fork choice. Once first is imported, connectedChild can build
	// on it even though the orphan's parent is still missing.
	require.Equal(t, start, process(start, orphan))
	require.Equal(t, first.Block.Slot, process(start, first, orphan))
	require.Equal(t, connectedChild.Block.Slot, process(first.Block.Slot, orphan, connectedChild))
}

// At the sync anchor, OnBlock can return nil without storing the header.
func TestForwardSyncDoesNotCountIgnoredBlock(t *testing.T) {
	f := newAncestorLookupFixture(t)
	ignored, _ := f.child(f.parent, f.cfg.forkChoice.AnchorSlot())
	initialProgress := ignored.Block.Slot - 1

	progress, err := processDownloadedBlockBatches(t.Context(), log.Root(), f.cfg, initialProgress, false, []*cltypes.SignedBeaconBlock{ignored}, nil)
	require.NoError(t, err)
	require.Equal(t, initialProgress, progress)
}

type headerOnlyForkGraph struct {
	*chainTipBatchForkGraph
}

func (headerOnlyForkGraph) GetBlock(common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	return nil, false
}

func TestProcessBlockStoresTheAcceptedCopyOfAKnownBlock(t *testing.T) {
	beaconCfg := &clparams.MainnetBeaconConfig
	slot := beaconCfg.FuluForkEpoch * beaconCfg.SlotsPerEpoch
	accepted := cltypes.NewSignedBeaconBlock(beaconCfg, clparams.FuluVersion)
	accepted.Block.Slot = slot
	root, err := accepted.Block.HashSSZ()
	require.NoError(t, err)
	received := cltypes.NewSignedBeaconBlock(beaconCfg, clparams.FuluVersion)
	received.Block = accepted.Block
	received.Signature = common.Bytes96{1}

	for _, tc := range []struct {
		name      string
		bodyKnown bool
		want      common.Bytes96
	}{
		{"block in fork choice", true, accepted.Signature},
		{"only the header in fork choice", false, received.Signature},
	} {
		t.Run(tc.name, func(t *testing.T) {
			known := func(graph fork_graph.ForkGraph) fork_graph.ForkGraph {
				g := &chainTipBatchForkGraph{ForkGraph: graph, parents: map[common.Hash]*cltypes.SignedBeaconBlock{root: accepted}}
				if tc.bodyKnown {
					return g
				}
				return headerOnlyForkGraph{g}
			}
			cfg := newLockOrderFixtureWithConfig(t, slot-1, nil, common.Hash{1}, false, known).cfg
			cfg.indiciesDB = mdbxtest.NewTestDB(t, dbcfg.ChainDB)

			require.NoError(t, processBlock(t.Context(), cfg, cfg.indiciesDB, received, false, true, false))
			require.NoError(t, cfg.indiciesDB.View(t.Context(), func(tx kv.Tx) error {
				header, _, err := beacon_indicies.ReadSignedHeaderByBlockRoot(tx, root)
				require.NoError(t, err)
				require.NotNil(t, header)
				require.Equal(t, tc.want, header.Signature)
				return nil
			}))
		})
	}
}
