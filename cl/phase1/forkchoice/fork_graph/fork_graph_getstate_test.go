package fork_graph

import (
	"testing"
	"time"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
)

func TestReplayStateUsesSyncedHead(t *testing.T) {
	for _, testCase := range []struct {
		name        string
		headMatches bool
		headerKnown bool
		wantState   bool
		wantOwned   bool
	}{
		{name: "head match", headMatches: true, headerKnown: true, wantState: true, wantOwned: true},
		{name: "head mismatch", headerKnown: true},
		{name: "header unknown", headMatches: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			cfg := &clparams.MainnetBeaconConfig
			manager := synced_data.NewSyncedDataManager(cfg, true)
			head := state.New(cfg)
			require.NoError(t, head.SetSlot(1))
			queryRoot := common.Hash{0x11}
			headRoot := common.Hash{0x22}
			if testCase.headMatches {
				headRoot = queryRoot
			}
			require.NoError(t, manager.OnHeadStateWithBlockRoot(head, headRoot))
			graph := &forkGraphDisk{syncedData: manager, beaconCfg: cfg, fs: afero.NewMemMapFs()}
			if testCase.headerKnown {
				graph.headers.Store(queryRoot, &cltypes.BeaconBlockHeader{Slot: 1})
			}

			got, owned, err := graph.ReplayStateWithOwnership(queryRoot)
			require.NoError(t, err)
			require.Equal(t, testCase.wantOwned, owned)
			if !testCase.wantState {
				require.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			require.NotSame(t, head, got)
			wantHash, err := head.HashSSZ()
			require.NoError(t, err)
			gotHash, err := got.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, wantHash, gotHash)
		})
	}
}

// TestGetState_InfiniteLoopOnMissingStateFile reproduces the infinite loop in
// getState when a header exists at a dump slot but the corresponding state file
// is missing from disk and the block is not in the blocks map.
//
// Before the fix, getState spins forever because the !isSegmentPresent branch
// sets copyReferencedState = nil on readBeaconStateFromDisk failure and then
// continues the loop without advancing currentIteratorRoot.
func TestGetState_InfiniteLoopOnMissingStateFile(t *testing.T) {
	anchorState := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(anchorState, anchor, int(clparams.Phase0Version)))

	fg, err := NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	graph := fg.(*forkGraphDisk)

	// Craft a fake root and header at a dump slot (slot % dumpSlotFrequency == 0).
	fakeRoot := common.Hash{0xde, 0xad}
	fakeHeader := &cltypes.BeaconBlockHeader{
		Slot: dumpSlotFrequency * 100, // guaranteed to be a dump slot
	}

	// Store the header but NOT the block, and don't write a state file.
	// This creates the exact condition: header exists, block absent, state file missing.
	graph.headers.Store(fakeRoot, fakeHeader)

	done := make(chan struct{})
	var gotState *state.CachingBeaconState
	var gotErr error
	go func() {
		defer close(done)
		// getState should return (nil, nil), not loop forever.
		gotState, gotErr = graph.ReplayState(fakeRoot)
	}()

	select {
	case <-done:
		require.Nil(t, gotState)
		require.NoError(t, gotErr)
	case <-time.After(3 * time.Second):
		t.Fatal("getState did not return within 3s — infinite loop detected")
	}
}

// offDumpSlotAnchor returns blockB and blockA's post-state, optionally
// advanced through empty slots, as an anchor whose block is off the dump grid.
func offDumpSlotAnchor(t *testing.T, advanceTo uint64) (*cltypes.SignedBeaconBlock, *state.CachingBeaconState) {
	t.Helper()
	blockA := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	blockB := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	require.NoError(t, utils.DecodeSSZSnappy(blockA, block1, int(clparams.Phase0Version)))
	require.NoError(t, utils.DecodeSSZSnappy(blockB, block2, int(clparams.Phase0Version)))
	genesis := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(genesis, anchor, int(clparams.Phase0Version)))

	g0, err := NewForkGraphDisk(genesis, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	postA, status, err := g0.AddChainSegment(blockA, true)
	require.NoError(t, err)
	require.Equal(t, Success, status)
	anchorState, err := postA.Copy()
	require.NoError(t, err)
	if advanceTo > anchorState.Slot() {
		require.NoError(t, transition.DefaultMachine.ProcessSlots(anchorState, advanceTo))
	}
	require.NotZero(t, anchorState.LatestBlockHeader().Slot%dumpSlotFrequency)
	return blockB, anchorState
}

// TestGetState_AnchorOffDumpSlot pins that the anchor state is reloaded from
// disk when its block is off the dump grid and currentState has moved on.
func TestGetState_AnchorOffDumpSlot(t *testing.T) {
	for _, tc := range []struct {
		name      string
		advanceTo uint64
	}{
		{name: "post-block state", advanceTo: 0},
		{name: "state advanced through empty slots", advanceTo: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blockB, anchorState := offDumpSlotAnchor(t, tc.advanceTo)
			wantRoot, err := anchorState.HashSSZ()
			require.NoError(t, err)
			wantSlot := anchorState.Slot()

			fg, err := NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
			require.NoError(t, err)
			graph := fg.(*forkGraphDisk)

			_, status, err := graph.AddChainSegment(blockB, true)
			require.NoError(t, err)
			require.Equal(t, Success, status)

			got, err := graph.ReplayState(graph.anchorRoot)
			require.NoError(t, err)
			require.NotNil(t, got)
			require.Equal(t, wantSlot, got.Slot())
			gotRoot, err := got.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, common.Hash(wantRoot), common.Hash(gotRoot))

			// Without currentState, blockB's state must be rebuilt by replaying it on the anchor file.
			bRoot, err := blockB.Block.HashSSZ()
			require.NoError(t, err)
			graph.currentState = nil
			desc, err := graph.ReplayState(bRoot)
			require.NoError(t, err)
			require.NotNil(t, desc)
			descRoot, err := desc.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, blockB.Block.StateRoot, common.Hash(descRoot))
		})
	}
}

// TestGetState_AnchorAtNonDumpSlotIsReadable pins that the anchor's state is
// retrievable regardless of its slot.
//
// NewForkGraphDisk dumps the anchor with forced=true, deliberately bypassing
// the slot%dumpSlotFrequency sampling gate, because the anchor is the one node
// whose state must always be available: it is the only header-without-block
// entry in the graph, so every walk-back that reaches it has nowhere further to
// go. Re-applying the sampling gate on the read path made that forced dump
// unreadable whenever the anchor's slot was not a multiple of dumpSlotFrequency.
//
// The finalized checkpoint's block slot is a multiple of 4 only when the epoch
// boundary slot was actually proposed. When that proposal is missed — ordinary
// network behaviour — the anchor lands on a non-dump slot, getState returns
// (nil, nil), and fork choice fails with "baseState not found in graph" every
// slot with no recovery, because the code that would refresh the anchor runs
// downstream of the failure.
func TestGetState_AnchorAtNonDumpSlotIsReadable(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset uint64
	}{
		{"dump slot", 0},
		{"one past a dump slot", 1},
		{"two past a dump slot", 2},
		{"three past a dump slot", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			anchorState := state.New(&clparams.MainnetBeaconConfig)
			require.NoError(t, utils.DecodeSSZSnappy(anchorState, anchor, int(clparams.Phase0Version)))

			// The read gate tests the anchor HEADER's slot, so move that —
			// the state's own slot is not what getState looks at.
			hdr := anchorState.LatestBlockHeader()
			base := (hdr.Slot / dumpSlotFrequency) * dumpSlotFrequency
			hdr.Slot = base + tc.offset
			anchorState.SetLatestBlockHeader(&hdr)
			_ = anchorState.SetSlot(hdr.Slot)

			fg, _ := NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
			graph := fg.(*forkGraphDisk)

			// Drop the in-memory fast path so the lookup has to go to disk,
			// which is the post-restart condition this reproduces.
			graph.currentState = nil
			graph.currentStateBlockRoot = common.Hash{}

			got, err := graph.ReplayState(graph.anchorRoot)
			require.NoError(t, err)
			require.NotNil(t, got,
				"anchor state must be readable at slot %d (mod %d = %d) — it was written with forced=true",
				graph.anchorSlot, dumpSlotFrequency, graph.anchorSlot%dumpSlotFrequency)
		})
	}
}
