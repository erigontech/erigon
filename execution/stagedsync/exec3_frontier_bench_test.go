package stagedsync

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func BenchmarkFrontierCounterChain(b *testing.B) {
	const txs = 256
	b.Setenv("EPHEMERAL_WORKERS", "4")
	fx := counterChainFixture(b, txs)
	r, closeFn := setupEphemeralReplay(b, fx)
	defer closeFn()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		tx, doms, _ := r.newDomains(b, fx)
		b.StartTimer()
		err := r.exec(tx, doms)
		b.StopTimer()
		value, _, readErr := state.NewReaderV3(doms.AsGetter(tx)).ReadAccountStorage(accounts.InternAddress(counterAddr), accounts.InternKey(common.Hash{}))
		require.NoError(b, readErr)
		require.Equal(b, uint64(txs+1), value.Uint64())
		doms.Close()
		tx.Rollback()
		require.NoError(b, err)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*txs), "ns/tx")
}
