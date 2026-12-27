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

package forkchoice

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	state2 "github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/types"
)

var errStateTransition = errors.New("block entered the state transition")

type earlyPayloadTest struct {
	store         *ForkChoiceStore
	block         *cltypes.SignedBeaconBlock
	graph         *getFinalizedExecutionHashForkGraph
	columnsStored bool
	elCalls       int
}

// newEarlyPayloadTest returns a store at the tip and a block with one blob, whose EL answers status.
func newEarlyPayloadTest(t *testing.T, status execution_client.PayloadStatus, duringNewPayload func(*earlyPayloadTest)) *earlyPayloadTest {
	t.Helper()
	store, block := newFuluStoreWithBlock(t)
	test := &earlyPayloadTest{store: store, block: block, graph: store.forkGraph.(*getFinalizedExecutionHashForkGraph)}
	test.graph.addChainSegmentErr = errStateTransition

	encoded, err := types.MarshalTransactionsBinary(types.Transactions{&types.BlobTx{
		DynamicFeeTransaction: types.DynamicFeeTransaction{CommonTx: types.CommonTx{To: &common.Address{1}}},
		BlobVersionedHashes:   cltypes.VersionedHashesFromCommitments(block.Block.Body.BlobKzgCommitments),
	}})
	require.NoError(t, err)
	block.Block.Body.ExecutionPayload.Transactions = solid.NewTransactionsSSZFromTransactions(encoded)

	headState := state2.New(store.beaconCfg)
	headState.SetVersion(clparams.FuluVersion)
	require.NoError(t, headState.SetSlot(1))
	require.NoError(t, store.syncedDataManager.OnHeadState(headState))
	store.OnTick(2 * store.beaconCfg.SecondsPerSlot * 1000)

	peerDas, _ := newColumnPeerDas(t, store.beaconCfg)
	peerDas.EXPECT().IsDataAvailable(block.Block.Slot, mustRoot(t, block)).DoAndReturn(func(uint64, common.Hash) (bool, error) {
		return test.columnsStored, nil
	}).AnyTimes()
	peerDas.EXPECT().SyncColumnDataLater(block).Return(nil).AnyTimes()
	store.peerDas = peerDas

	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			test.elCalls++
			if duringNewPayload != nil {
				duringNewPayload(test)
			}
			return status, nil
		}).AnyTimes()
	store.engine = engine
	return test
}

func (test *earlyPayloadTest) onBlock(t *testing.T) error {
	return test.store.OnBlock(t.Context(), test.block, true, true, true)
}

func TestOnBlockValidatesPayloadWhileColumnsAreMissing(t *testing.T) {
	test := newEarlyPayloadTest(t, execution_client.PayloadStatusValidated, nil)

	require.ErrorIs(t, test.onBlock(t), ErrEIP7594ColumnDataNotAvailable)
	require.Equal(t, 1, test.elCalls)
	require.ErrorIs(t, test.onBlock(t), ErrEIP7594ColumnDataNotAvailable)
	require.False(t, test.graph.addChainSegmentCalled, "a block without its columns must not enter fork choice")

	test.columnsStored = true
	require.ErrorIs(t, test.onBlock(t), errStateTransition)
	require.Equal(t, 1, test.elCalls, "the import must reuse the early verdict")
}

func TestOnBlockImportsWhenColumnsArriveDuringNewPayload(t *testing.T) {
	test := newEarlyPayloadTest(t, execution_client.PayloadStatusValidated, func(test *earlyPayloadTest) {
		test.columnsStored = true
	})

	require.ErrorIs(t, test.onBlock(t), errStateTransition)
	require.Equal(t, 1, test.elCalls)
}

func TestOnBlockWaitsForColumnsWhenEarlyPayloadHasNoVerdict(t *testing.T) {
	for _, status := range []execution_client.PayloadStatus{execution_client.PayloadStatusNone, execution_client.PayloadStatusNotValidated} {
		test := newEarlyPayloadTest(t, status, nil)

		require.ErrorIs(t, test.onBlock(t), ErrEIP7594ColumnDataNotAvailable)
		require.ErrorIs(t, test.onBlock(t), ErrEIP7594ColumnDataNotAvailable)
		require.Equal(t, 1, test.elCalls, "retries must not repeat the early call")

		test.columnsStored = true
		require.Error(t, test.onBlock(t))
		require.Equal(t, 2, test.elCalls, "the import must ask the EL again")
	}
}

func TestOnBlockRejectsInvalidPayloadWhileColumnsAreMissing(t *testing.T) {
	test := newEarlyPayloadTest(t, execution_client.PayloadStatusInvalidated, nil)

	require.ErrorIs(t, test.onBlock(t), ErrBlockInvalid)
	require.False(t, test.graph.addChainSegmentCalled)
}

func TestOnBlockWaitsForColumnsBeforePayloadBehindTip(t *testing.T) {
	test := newEarlyPayloadTest(t, execution_client.PayloadStatusValidated, nil)
	test.store.OnTick(4 * test.store.beaconCfg.SecondsPerSlot * 1000)

	require.ErrorIs(t, test.onBlock(t), ErrEIP7594ColumnDataNotAvailable)
	require.Zero(t, test.elCalls)
}
