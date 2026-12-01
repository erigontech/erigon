package registry

import (
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
)

func TestStallReadinessRequiresPublishedHeadToCoverHighestSeen(t *testing.T) {
	blocks, anchor, _ := tests.GetElectraRandom()
	cfg := anchor.BeaconConfig()
	block := blocks[0]
	clockSlot := block.Block.Slot + 9
	now := time.Unix(int64(anchor.GenesisTime()+clockSlot*cfg.SecondsPerSlot), 0)
	clock := eth_clock.NewEthereumClockWithNow(anchor.GenesisTime(), anchor.GenesisValidatorsRoot(), cfg, func() time.Time { return now })
	synced := synced_data.NewSyncedDataManager(cfg, true)
	graph, err := fork_graph.NewForkGraphDisk(anchor, synced, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(clock, anchor, nil, pool.NewOperationsPool(cfg), graph, beaconevents.NewEventEmitter(), synced, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), validator_params.NewValidatorParams(), false, nil)
	require.NoError(t, err)
	require.NoError(t, synced.OnHeadStateWithBlockRoot(anchor, graph.AnchorRoot()))
	store.OnTick(uint64(now.UnixMilli()))
	reader := &importingForkChoiceReader{ForkChoiceStore: store}
	reader.importAndMark = func() {
		require.NoError(t, store.OnBlock(t.Context(), block, false, true, false))
		store.MarkStallObserved(clockSlot)
	}
	ready := withHeadSlotReadyOrStall(reader, clock, synced.HeadSlot)("", nil, block.Version())
	require.False(t, ready)

	require.Greater(t, store.HighestSeen(), synced.HeadSlot())
	store.MarkStallObserved(clockSlot)
	ready = withHeadSlotReadyOrStall(store, clock, synced.HeadSlot)("", nil, block.Version())
	require.False(t, ready)
}

type importingForkChoiceReader struct {
	*forkchoice.ForkChoiceStore
	importAndMark func()
}

func (r *importingForkChoiceReader) StallObserved(slot uint64) bool {
	r.importAndMark()
	return r.ForkChoiceStore.StallObserved(slot)
}
