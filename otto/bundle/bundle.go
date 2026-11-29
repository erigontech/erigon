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

// Package bundle encodes blocks with their receipts as the Arrow stream every map reads.
package bundle

import (
	"fmt"
	"io"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types"
)

var (
	hash    = &arrow.FixedSizeBinaryType{ByteWidth: 32}
	address = &arrow.FixedSizeBinaryType{ByteWidth: 20}
	u256    = &arrow.FixedSizeBinaryType{ByteWidth: 32} // big-endian: no Arrow number type holds 2^256-1

	logType = arrow.StructOf(
		arrow.Field{Name: "index", Type: arrow.PrimitiveTypes.Uint32},
		arrow.Field{Name: "address", Type: address},
		arrow.Field{Name: "topics", Type: arrow.ListOf(hash)},
		arrow.Field{Name: "data", Type: arrow.BinaryTypes.Binary},
	)
	txType = arrow.StructOf(
		arrow.Field{Name: "hash", Type: hash},
		arrow.Field{Name: "index", Type: arrow.PrimitiveTypes.Uint32},
		arrow.Field{Name: "type", Type: arrow.PrimitiveTypes.Uint8},
		arrow.Field{Name: "from", Type: address},
		arrow.Field{Name: "to", Type: address, Nullable: true},
		arrow.Field{Name: "value", Type: u256},
		arrow.Field{Name: "input", Type: arrow.BinaryTypes.Binary},
		arrow.Field{Name: "gas_limit", Type: arrow.PrimitiveTypes.Uint64},
		arrow.Field{Name: "max_fee_per_gas", Type: u256},
		arrow.Field{Name: "max_priority_fee_per_gas", Type: u256},
		arrow.Field{Name: "status", Type: arrow.PrimitiveTypes.Uint8},
		arrow.Field{Name: "gas_used", Type: arrow.PrimitiveTypes.Uint64},
		arrow.Field{Name: "cumulative_gas_used", Type: arrow.PrimitiveTypes.Uint64},
		arrow.Field{Name: "blob_gas_used", Type: arrow.PrimitiveTypes.Uint64},
		arrow.Field{Name: "contract_address", Type: address, Nullable: true},
		arrow.Field{Name: "logs", Type: arrow.ListOf(logType)},
	)
)

// Schema is one row per block, its transactions with their receipts nested in it.
var Schema = arrow.NewSchema([]arrow.Field{
	{Name: "number", Type: arrow.PrimitiveTypes.Uint64},
	{Name: "hash", Type: hash},
	{Name: "parent_hash", Type: hash},
	{Name: "timestamp", Type: arrow.PrimitiveTypes.Uint64},
	{Name: "gas_limit", Type: arrow.PrimitiveTypes.Uint64},
	{Name: "gas_used", Type: arrow.PrimitiveTypes.Uint64},
	{Name: "base_fee_per_gas", Type: u256, Nullable: true},
	{Name: "miner", Type: address},
	{Name: "transactions", Type: arrow.ListOf(txType)},
}, &bundleMetadata)

var bundleMetadata = arrow.NewMetadata([]string{"otto.bundle.version"}, []string{"1"})

// Writer writes blocks as record batches of up to blocksPerBatch rows.
type Writer struct {
	iw             *ipc.Writer
	b              *array.RecordBuilder
	blocksPerBatch int
}

func NewWriter(w io.Writer, blocksPerBatch int) *Writer {
	return &Writer{
		iw:             ipc.NewWriter(w, ipc.WithSchema(Schema)),
		b:              array.NewRecordBuilder(memory.DefaultAllocator, Schema),
		blocksPerBatch: max(blocksPerBatch, 1),
	}
}

func (w *Writer) Write(block *types.Block, receipts types.Receipts) error {
	txs := block.Transactions()
	if len(receipts) != len(txs) {
		return fmt.Errorf("block %d has %d transactions but %d receipts", block.NumberU64(), len(txs), len(receipts))
	}
	senders := make([]common.Address, len(txs))
	for i, txn := range txs {
		from, ok := txn.GetSender()
		if !ok {
			return fmt.Errorf("transaction %d of block %d has no sender", i, block.NumberU64())
		}
		senders[i] = from.Value()
	}

	h := block.HeaderNoCopy()
	w.b.Field(0).(*array.Uint64Builder).Append(block.NumberU64())
	appendHash(w.b.Field(1), block.Hash())
	appendHash(w.b.Field(2), h.ParentHash)
	w.b.Field(3).(*array.Uint64Builder).Append(h.Time)
	w.b.Field(4).(*array.Uint64Builder).Append(h.GasLimit)
	w.b.Field(5).(*array.Uint64Builder).Append(h.GasUsed)
	if h.BaseFee == nil {
		w.b.Field(6).AppendNull()
	} else {
		appendU256(w.b.Field(6), h.BaseFee)
	}
	w.b.Field(7).(*array.FixedSizeBinaryBuilder).Append(h.Coinbase[:])

	list := w.b.Field(8).(*array.ListBuilder)
	list.Append(true)
	tb := list.ValueBuilder().(*array.StructBuilder)
	for i, txn := range txs {
		appendTx(tb, i, txn, senders[i], receipts[i])
	}

	if w.b.Field(0).Len() >= w.blocksPerBatch {
		return w.flush()
	}
	return nil
}

func appendTx(tb *array.StructBuilder, i int, txn types.Transaction, from common.Address, receipt *types.Receipt) {
	tb.Append(true)
	appendHash(tb.FieldBuilder(0), txn.Hash())
	tb.FieldBuilder(1).(*array.Uint32Builder).Append(uint32(i))
	tb.FieldBuilder(2).(*array.Uint8Builder).Append(txn.Type())
	tb.FieldBuilder(3).(*array.FixedSizeBinaryBuilder).Append(from[:])
	if to := txn.GetTo(); to == nil {
		tb.FieldBuilder(4).AppendNull()
	} else {
		tb.FieldBuilder(4).(*array.FixedSizeBinaryBuilder).Append(to[:])
	}
	appendU256(tb.FieldBuilder(5), txn.GetValue())
	tb.FieldBuilder(6).(*array.BinaryBuilder).Append(txn.GetData())
	tb.FieldBuilder(7).(*array.Uint64Builder).Append(txn.GetGasLimit())
	appendU256(tb.FieldBuilder(8), txn.GetFeeCap())
	appendU256(tb.FieldBuilder(9), txn.GetTipCap())
	tb.FieldBuilder(10).(*array.Uint8Builder).Append(uint8(receipt.Status))
	tb.FieldBuilder(11).(*array.Uint64Builder).Append(receipt.GasUsed)
	tb.FieldBuilder(12).(*array.Uint64Builder).Append(receipt.CumulativeGasUsed)
	tb.FieldBuilder(13).(*array.Uint64Builder).Append(receipt.BlobGasUsed)
	if txn.GetTo() != nil {
		tb.FieldBuilder(14).AppendNull()
	} else {
		tb.FieldBuilder(14).(*array.FixedSizeBinaryBuilder).Append(receipt.ContractAddress[:])
	}

	logs := tb.FieldBuilder(15).(*array.ListBuilder)
	logs.Append(true)
	lb := logs.ValueBuilder().(*array.StructBuilder)
	for _, lg := range receipt.Logs {
		lb.Append(true)
		lb.FieldBuilder(0).(*array.Uint32Builder).Append(uint32(lg.Index))
		lb.FieldBuilder(1).(*array.FixedSizeBinaryBuilder).Append(lg.Address[:])
		topics := lb.FieldBuilder(2).(*array.ListBuilder)
		topics.Append(true)
		for _, topic := range lg.Topics {
			appendHash(topics.ValueBuilder(), topic)
		}
		lb.FieldBuilder(3).(*array.BinaryBuilder).Append(lg.Data)
	}
}

func appendHash(b array.Builder, h common.Hash) {
	b.(*array.FixedSizeBinaryBuilder).Append(h[:])
}

func appendU256(b array.Builder, v *uint256.Int) {
	if v == nil {
		v = new(uint256.Int)
	}
	be := v.Bytes32()
	b.(*array.FixedSizeBinaryBuilder).Append(be[:])
}

func (w *Writer) flush() error {
	rec := w.b.NewRecordBatch()
	defer rec.Release()
	return w.iw.Write(rec)
}

// Close writes the blocks not yet written and ends the stream.
func (w *Writer) Close() error {
	defer w.b.Release()
	if w.b.Field(0).Len() > 0 {
		if err := w.flush(); err != nil {
			return err
		}
	}
	return w.iw.Close()
}
