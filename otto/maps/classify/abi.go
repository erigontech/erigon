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

package classify

import (
	"fmt"
	"io"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/erigontech/erigon/otto/schema"
)

const rulesVersionKey = "otto.classify.rules.version"

func outputSchema(rulesVersion string) *arrow.Schema {
	md := arrow.NewMetadata([]string{rulesVersionKey}, []string{rulesVersion})
	return arrow.NewSchema([]arrow.Field{
		{Name: "block_number", Type: arrow.PrimitiveTypes.Uint64},
		{Name: "tx_index", Type: arrow.PrimitiveTypes.Uint32},
		{Name: "bucket", Type: arrow.BinaryTypes.String},
		{Name: "rule", Type: arrow.BinaryTypes.String},
		{Name: "gas_used", Type: arrow.PrimitiveTypes.Uint64},
	}, &md)
}

// Run classifies the bundle stream on stdin and writes one row per transaction on stdout, a record
// batch per batch of blocks read.
func Run(stdin io.Reader, stdout io.Writer) error {
	rules, err := DefaultRules()
	if err != nil {
		return err
	}
	r, err := ipc.NewReader(stdin)
	if err != nil {
		return err
	}
	defer r.Release()
	if !r.Schema().Equal(schema.Bundle) {
		return fmt.Errorf("input is not a bundle stream: schema %s", r.Schema())
	}
	out := newOutputWriter(stdout, rules.Version)
	defer out.b.Release()
	for r.Next() {
		var rows []output
		for _, b := range decodeBlocks(r.RecordBatch()) {
			classified, err := Classify(rules, b)
			if err != nil {
				return err
			}
			for _, c := range classified {
				rows = append(rows, output{block: b.Number, Classified: c})
			}
		}
		if err := out.write(rows); err != nil {
			return err
		}
	}
	if err := r.Err(); err != nil {
		return err
	}
	return out.iw.Close()
}

type output struct {
	block uint64
	Classified
}

type outputWriter struct {
	iw *ipc.Writer
	b  *array.RecordBuilder
}

func newOutputWriter(w io.Writer, rulesVersion string) *outputWriter {
	schema := outputSchema(rulesVersion)
	return &outputWriter{iw: ipc.NewWriter(w, ipc.WithSchema(schema)), b: array.NewRecordBuilder(memory.DefaultAllocator, schema)}
}

func (o *outputWriter) write(rows []output) error {
	for _, row := range rows {
		o.b.Field(0).(*array.Uint64Builder).Append(row.block)
		o.b.Field(1).(*array.Uint32Builder).Append(row.Index)
		o.b.Field(2).(*array.StringBuilder).Append(string(row.Bucket))
		o.b.Field(3).(*array.StringBuilder).Append(row.Rule)
		o.b.Field(4).(*array.Uint64Builder).Append(row.GasUsed)
	}
	rec := o.b.NewRecordBatch()
	defer rec.Release()
	return o.iw.Write(rec)
}

func decodeBlocks(rec arrow.RecordBatch) []Block {
	numbers := column[*array.Uint64](rec, "number")
	gasUsed := column[*array.Uint64](rec, "gas_used")
	txList := column[*array.List](rec, "transactions")
	txs := txList.ListValues().(*array.Struct)
	txType := structField[*array.Uint8](txs, "type")
	to := structField[*array.FixedSizeBinary](txs, "to")
	input := structField[*array.Binary](txs, "input")
	status := structField[*array.Uint8](txs, "status")
	cumulative := structField[*array.Uint64](txs, "cumulative_gas_used")
	logList := structField[*array.List](txs, "logs")
	logs := logList.ListValues().(*array.Struct)
	logAddress := structField[*array.FixedSizeBinary](logs, "address")
	topicList := structField[*array.List](logs, "topics")
	topics := topicList.ListValues().(*array.FixedSizeBinary)

	blocks := make([]Block, rec.NumRows())
	for row := range blocks {
		b := Block{Number: numbers.Value(row), GasUsed: gasUsed.Value(row)}
		txFrom, txTo := txList.ValueOffsets(row)
		for i := int(txFrom); i < int(txTo); i++ {
			tx := Tx{Type: txType.Value(i), Input: input.Value(i), Status: status.Value(i), CumulativeGasUsed: cumulative.Value(i)}
			if !to.IsNull(i) {
				a := Address(to.Value(i))
				tx.To = &a
			}
			logFrom, logTo := logList.ValueOffsets(i)
			for l := int(logFrom); l < int(logTo); l++ {
				lg := Log{Address: Address(logAddress.Value(l))}
				if topicFrom, topicTo := topicList.ValueOffsets(l); topicTo > topicFrom {
					lg.Topic0 = Hash(topics.Value(int(topicFrom)))
				}
				tx.Logs = append(tx.Logs, lg)
			}
			b.Txs = append(b.Txs, tx)
		}
		blocks[row] = b
	}
	return blocks
}

func column[T arrow.Array](rec arrow.RecordBatch, name string) T {
	return rec.Column(rec.Schema().FieldIndices(name)[0]).(T)
}

func structField[T arrow.Array](s *array.Struct, name string) T {
	i, _ := s.DataType().(*arrow.StructType).FieldIdx(name)
	return s.Field(i).(T)
}
