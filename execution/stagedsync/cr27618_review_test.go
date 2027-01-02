package stagedsync

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/state"
)

// In discard-commitment mode execImpl passes a nil commit stream, so the calculator
// exits at once. An applied block must still be released, not kept until the batch ends.
func TestCR27618DiscardCommitmentReleasesAppliedBlocks(t *testing.T) {
	ctx := t.Context()
	db, _, doms := setupStepTest(t)
	cc, err := newCommitmentCalculator(ctx, ctx, doms, db, &chain.Config{}, "test", log.New(), false, 0, nil, nil,
		make(chan commitmentResult, 1), state.NewLayeredDomainReader(doms, nil, nil), nil, nil)
	require.NoError(t, err)
	io := newIOCoordinator()
	cc.io = io
	cc.Start(ctx)
	for n := uint64(1); n <= 5; n++ {
		io.handOff(n, []taskSlot{{reads: state.AcquireReadSet(), writes: state.AcquireWriteSet()}}, state.NewVersionMap(nil))
		io.applied(n)
	}
	cc.Stop()
	require.Empty(t, io.blocks, "applied blocks of a batch without commitment stay pinned until forgetAll")
}
