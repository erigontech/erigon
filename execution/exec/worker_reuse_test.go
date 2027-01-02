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

package exec

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

type parkTestTx struct{ kv.TemporalTx }

func TestParkDropsTheRunBindings(t *testing.T) {
	w := NewWorkerContext(t.Context(), false, nil, nil, nil, chain.AllProtocolChanges, nil, nil, datadir.Dirs{}, log.New())
	defer w.Close()
	w.SetReader(state.NewNoopReader())
	w.EnablePrevBlockReads(state.NewPrevBlockList())
	w.chainTx = parkTestTx{}
	w.rs = state.NewStateV3Buffered(state.NewStateV3(&execctx.SharedDomains{}, false, log.New()))

	ts := state.New(w.stateReader)
	defer ts.Close()
	txCtx := evmtypes.TxContext{Origin: accounts.InternAddress(common.HexToAddress("0xbeef"))}
	blockCtx := evmtypes.BlockContext{GetHash: func(uint64) (common.Hash, error) { return common.Hash{}, nil }}
	w.evm.ResetBetweenBlocks(blockCtx, txCtx, ts, vm.Config{Tracer: &tracing.Hooks{OnLog: func(*types.Log) {}}}, blockCtx.Rules(chain.AllProtocolChanges))

	runEVM := w.evm
	w.Park()

	require.NotSame(t, runEVM, w.evm, "a parked worker keeps the run's EVM")
	require.Nil(t, w.chainTx, "a parked worker keeps the run's read tx")
	require.Nil(t, w.rs, "a parked worker keeps the run's state")
	require.Nil(t, w.stateReader)
	require.Nil(t, w.prevBlockReg)
	require.Nil(t, w.evm.TransactionState(), "a parked worker keeps the last tx's state")
	require.Nil(t, w.evm.Config().Tracer, "a parked worker keeps the last tx's tracer")
	require.Nil(t, w.evm.Context.GetHash, "a parked worker keeps the run's block hash lookup")
	require.Equal(t, evmtypes.TxContext{}, w.evm.TxContext)
}

func TestParkReleasesContextValues(t *testing.T) {
	type contextKey struct{}
	ctx := context.WithValue(t.Context(), contextKey{}, "previous execution")
	w := NewWorkerContext(ctx, false, nil, nil, nil, chain.AllProtocolChanges, nil, nil, datadir.Dirs{}, log.New())
	defer w.Close()
	w.Park()
	if w.ctx != nil {
		require.Nil(t, w.ctx.Value(contextKey{}), "a parked worker keeps context values of the previous run")
	}
}

func TestACancelReachesOnlyItsOwnRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, cancelFirst := context.WithCancel(t.Context())
		defer cancelFirst()
		w := NewWorkerContext(first, false, nil, nil, nil, chain.AllProtocolChanges, nil, nil, datadir.Dirs{}, log.New())
		defer w.Close()
		cancelFirst()
		w.Park()

		second, cancelSecond := context.WithCancel(t.Context())
		defer cancelSecond()
		metrics := NewWorkerMetrics()
		w.Rebind(second, metrics)
		require.Same(t, metrics, w.metrics)
		synctest.Wait()
		require.False(t, w.evm.Cancelled(), "the finished run's cancel reached the next run")

		cancelSecond()
		synctest.Wait()
		require.True(t, w.evm.Cancelled(), "the run's own cancel did not reach its EVM")
	})
}
