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

package bundle

import (
	"bytes"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/otto/schema"
)

var (
	sender   = common.Address{0xaa}
	receiver = common.Address{0xbb}
	created  = common.Address{0xcc}
)

// twoBlocks returns a block holding a contract creation and a transfer, and an empty block after it.
func twoBlocks() (blocks []*types.Block, receipts []types.Receipts) {
	creation := types.NewContractCreation(0, uint256.NewInt(0), 100_000, uint256.NewInt(7), []byte{0x60, 0x00})
	transfer := types.NewTransaction(1, receiver, uint256.NewInt(1_000), 21_000, uint256.NewInt(7), nil)
	for _, txn := range []types.Transaction{creation, transfer} {
		txn.SetSender(accounts.InternAddress(sender))
	}
	header := &types.Header{Number: *uint256.NewInt(10), Time: 1_700_000_000, GasLimit: 30_000_000, GasUsed: 74_000, BaseFee: uint256.NewInt(5), Coinbase: common.Address{0xee}}
	full := types.NewBlock(header, []types.Transaction{creation, transfer}, nil, nil, nil, nil)
	fullReceipts := types.Receipts{
		{Status: types.ReceiptStatusSuccessful, GasUsed: 53_000, CumulativeGasUsed: 53_000, ContractAddress: created, TxHash: creation.Hash(),
			Logs: []*types.Log{{Address: created, Topics: []common.Hash{{0x01}, {0x02}}, Data: []byte{0xde, 0xad}, Index: 0}}},
		{Status: types.ReceiptStatusFailed, GasUsed: 21_000, CumulativeGasUsed: 74_000, TxHash: transfer.Hash()},
	}
	empty := types.NewBlock(&types.Header{Number: *uint256.NewInt(11), ParentHash: full.Hash(), Time: 1_700_000_012, GasLimit: 30_000_000, BaseFee: uint256.NewInt(4)}, nil, nil, nil, nil, nil)
	return []*types.Block{full, empty}, []types.Receipts{fullReceipts, nil}
}

func TestWriterRoundTripsBlocksWithTheirReceipts(t *testing.T) {
	blocks, receipts := twoBlocks()
	var buf bytes.Buffer
	w := NewWriter(&buf, 1)
	for i := range blocks {
		require.NoError(t, w.Write(blocks[i], receipts[i]))
	}
	require.NoError(t, w.Close())

	r, err := ipc.NewReader(&buf)
	require.NoError(t, err)
	defer r.Release()
	require.True(t, r.Schema().Equal(schema.Bundle), "the stream carries the declared schema")
	var rows int
	for r.Next() {
		rec := r.RecordBatch()
		for row := range int(rec.NumRows()) {
			block := blocks[rows]
			col := func(name string) arrow.Array { return rec.Column(rec.Schema().FieldIndices(name)[0]) }
			require.Equal(t, block.NumberU64(), col("number").(*array.Uint64).Value(row))
			require.Equal(t, hashBytes(block.Hash()), col("hash").(*array.FixedSizeBinary).Value(row))
			require.Equal(t, block.Time(), col("timestamp").(*array.Uint64).Value(row))
			require.Equal(t, block.GasUsed(), col("gas_used").(*array.Uint64).Value(row))
			baseFee := block.BaseFee().Bytes32()
			require.Equal(t, baseFee[:], col("base_fee_per_gas").(*array.FixedSizeBinary).Value(row))

			txs := col("transactions").(*array.List)
			from, to := txs.ValueOffsets(row)
			require.Equal(t, len(block.Transactions()), int(to-from), "block %d", block.NumberU64())
			tx := txs.ListValues().(*array.Struct)
			field := func(name string) arrow.Array {
				i, _ := tx.DataType().(*arrow.StructType).FieldIdx(name)
				return tx.Field(i)
			}
			for i := range int(to - from) {
				j := int(from) + i
				txn, receipt := block.Transactions()[i], receipts[rows][i]
				require.Equal(t, hashBytes(txn.Hash()), field("hash").(*array.FixedSizeBinary).Value(j))
				require.Equal(t, uint32(i), field("index").(*array.Uint32).Value(j))
				require.Equal(t, sender[:], field("from").(*array.FixedSizeBinary).Value(j))
				require.Equal(t, txn.GetTo() == nil, field("to").IsNull(j), "a contract creation has no recipient")
				value := txn.GetValue().Bytes32()
				require.Equal(t, value[:], field("value").(*array.FixedSizeBinary).Value(j))
				require.True(t, bytes.Equal(txn.GetData(), field("input").(*array.Binary).Value(j)), "an empty input reads back empty")
				require.Equal(t, uint8(receipt.Status), field("status").(*array.Uint8).Value(j))
				require.Equal(t, receipt.GasUsed, field("gas_used").(*array.Uint64).Value(j))
				require.Equal(t, txn.GetTo() != nil, field("contract_address").IsNull(j))

				logs := field("logs").(*array.List)
				logFrom, logTo := logs.ValueOffsets(j)
				require.Equal(t, len(receipt.Logs), int(logTo-logFrom))
				logStruct := logs.ListValues().(*array.Struct)
				for k, lg := range receipt.Logs {
					require.Equal(t, lg.Address[:], logStruct.Field(1).(*array.FixedSizeBinary).Value(int(logFrom)+k))
					topics := logStruct.Field(2).(*array.List)
					topicFrom, topicTo := topics.ValueOffsets(int(logFrom) + k)
					require.Equal(t, len(lg.Topics), int(topicTo-topicFrom))
					require.Equal(t, lg.Topics[1][:], topics.ListValues().(*array.FixedSizeBinary).Value(int(topicFrom)+1))
					require.Equal(t, []byte(lg.Data), logStruct.Field(3).(*array.Binary).Value(int(logFrom)+k))
				}
			}
			rows++
		}
	}
	require.NoError(t, r.Err())
	require.Equal(t, len(blocks), rows)
}

func TestWriterRefusesABlockWithoutAllItsReceipts(t *testing.T) {
	blocks, receipts := twoBlocks()
	w := NewWriter(&bytes.Buffer{}, 1)
	require.ErrorContains(t, w.Write(blocks[0], receipts[0][:1]), "receipts")
}

func hashBytes(h common.Hash) []byte { return h[:] }

func TestWriterRefusesATransactionWithoutItsSender(t *testing.T) {
	blocks, receipts := twoBlocks()
	unsigned := types.NewTransaction(2, receiver, uint256.NewInt(1), 21_000, uint256.NewInt(7), nil)
	block := types.NewBlock(blocks[0].Header(), []types.Transaction{unsigned}, nil, nil, nil, nil)
	var buf bytes.Buffer
	w := NewWriter(&buf, 10)
	require.ErrorContains(t, w.Write(block, receipts[0][:1]), "no sender")

	require.NoError(t, w.Write(blocks[1], receipts[1]))
	require.NoError(t, w.Close())
	r, err := ipc.NewReader(&buf)
	require.NoError(t, err)
	defer r.Release()
	require.True(t, r.Next())
	require.Equal(t, int64(1), r.RecordBatch().NumRows(), "a refused block leaves no row behind")
}
