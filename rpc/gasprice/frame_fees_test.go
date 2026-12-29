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

package gasprice

import (
	"context"
	"math"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

type tipBackend struct {
	OracleBackend
	block    *types.Block
	receipts types.Receipts
	err      error
}

func (b *tipBackend) BlockByNumber(context.Context, rpc.BlockNumber) (*types.Block, error) {
	return b.block, nil
}

func (b *tipBackend) GetReceiptsGasUsed(context.Context, *types.Block) (types.Receipts, error) {
	return b.receipts, b.err
}

func TestBlockTipSamples(t *testing.T) {
	header := &types.Header{BaseFee: uint256.NewInt(10), Coinbase: common.Address{1}}
	transfer := func(tip uint64) types.Transaction {
		return types.NewTransaction(0, common.Address{}, nil, 21_000, uint256.NewInt(10+tip), nil)
	}
	fromMiner := transfer(2)
	fromMiner.SetSender(accounts.InternAddress(header.Coinbase))
	frame := &types.FrameTransaction{
		SenderAddress: common.Address{2},
		Frames:        []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth}},
		Fees:          types.FrameFees{TipCap: *uint256.NewInt(5)},
	}
	gas := frame.GetGasLimit()
	frame.Fees.MaxFee.SetUint64(13 * gas)
	txs := types.Transactions{transfer(9), transfer(1), fromMiner, transfer(3), transfer(7), frame, frame, frame}
	backend := &tipBackend{
		block:    types.NewBlockFromStorage(common.Hash{}, header, txs, nil, nil, nil),
		receipts: types.Receipts{5: {GasUsed: gas}, 6: nil},
	}
	oracle := &Oracle{}
	for _, tc := range []struct {
		limit  int
		ignore *uint256.Int
		want   []uint64
	}{
		{-1, nil, nil},
		{0, nil, nil},
		{1, nil, []uint64{1}},
		{2, uint256.NewInt(2), []uint64{3, 3}},
		{3, uint256.NewInt(3), []uint64{3, 3, 7}},
		{4, nil, []uint64{1, 3, 3, 7}},
		{math.MaxInt, nil, []uint64{1, 3, 3, 7, 9}},
		{3, uint256.NewInt(10), nil},
	} {
		out := []*uint256.Int{uint256.NewInt(42)}
		err := oracle.getBlockPricesFromBackend(t.Context(), backend, 1, tc.limit, tc.ignore, &out)
		require.NoError(t, err)
		want := []*uint256.Int{uint256.NewInt(42)}
		for _, tip := range tc.want {
			want = append(want, uint256.NewInt(tip))
		}
		require.Equal(t, want, out, "limit %d, ignore %v", tc.limit, tc.ignore)
	}

	frame.Fees.MaxFee.Clear()
	frame.SenderAddress = header.Coinbase
	for _, limit := range []int{0, 3} {
		out := []*uint256.Int{uint256.NewInt(42)}
		backend.err = context.Canceled
		err := oracle.getBlockPricesFromBackend(t.Context(), backend, 1, limit, nil, &out)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, []*uint256.Int{uint256.NewInt(42)}, out)
		backend.err = nil
		err = oracle.getBlockPricesFromBackend(t.Context(), backend, 1, limit, nil, &out)
		require.ErrorIs(t, err, types.ErrFrameFeeBudget)
		require.Equal(t, []*uint256.Int{uint256.NewInt(42)}, out)
	}
}

func TestFeeHistoryFrameFeeBudget(t *testing.T) {
	frame := &types.FrameTransaction{
		Frames: []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000_000}}},
		Fees:   types.FrameFees{TipCap: *uint256.NewInt(3)},
	}
	frame.Fees.MaxFee.SetUint64(10*frame.GetGasLimit() + 1000)
	header := &types.Header{Number: *uint256.NewInt(1), BaseFee: uint256.NewInt(10), GasLimit: 30000000, GasUsed: 506491}
	bf := &blockFees{
		blockNumber: 1, header: header,
		block:    types.NewBlockFromStorage(common.Hash{}, header, types.Transactions{frame}, nil, nil, nil),
		receipts: types.Receipts{{GasUsed: header.GasUsed}},
	}
	oracle := &Oracle{log: log.New()}
	oracle.processBlock(bf, chain.AllProtocolChanges)
	require.NoError(t, bf.err)
	require.Equal(t, []txGasAndReward{{gasUsed: header.GasUsed, reward: *uint256.NewInt(3)}}, bf.results.tips)
}

func TestFeeHistoryBlobFrameReward(t *testing.T) {
	frame := &types.FrameTransaction{
		Frames:              []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth}},
		BlobVersionedHashes: []common.Hash{{1}},
		Fees:                types.FrameFees{TipCap: *uint256.NewInt(10)},
	}
	gasUsed := frame.GetGasLimit()
	// At zero excess blob gas one wei per blob gas is burned. The remaining
	// budget pays the execution base fee of 10 and a tip of 2 per gas.
	frame.Fees.MaxFee.SetUint64(12*gasUsed + frame.GetBlobGas())
	header := &types.Header{
		Number: *uint256.NewInt(1), BaseFee: uint256.NewInt(10), GasLimit: 30_000_000, GasUsed: gasUsed,
		ExcessBlobGas: common.NewUint64(0), BlobGasUsed: common.NewUint64(frame.GetBlobGas()),
	}
	bf := &blockFees{
		blockNumber: 1, header: header,
		block:    types.NewBlockFromStorage(common.Hash{}, header, types.Transactions{frame}, nil, nil, nil),
		receipts: types.Receipts{{GasUsed: gasUsed}},
	}
	(&Oracle{log: log.New()}).processBlock(bf, chain.AllProtocolChanges)
	require.NoError(t, bf.err)
	require.Equal(t, []txGasAndReward{{gasUsed: gasUsed, reward: *uint256.NewInt(2)}}, bf.results.tips)
}
