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

// Package parquet writes an Arrow IPC stream as a Parquet file.
package parquet

import (
	"errors"
	"io"

	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// Write copies stream to w as Parquet, one row group per record batch, keeping the Arrow schema
// and its metadata. A stream that fails part way fails the file.
func Write(stream io.Reader, w io.Writer) (err error) {
	rd, err := ipc.NewReader(stream)
	if err != nil {
		return err
	}
	defer rd.Release()
	// The file writer closes a writer that is an io.Closer.
	fw, err := pqarrow.NewFileWriter(rd.Schema(), struct{ io.Writer }{w},
		parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd)),
		pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, fw.Close()) }()
	for rd.Next() {
		err = fw.Write(rd.RecordBatch())
		if err != nil {
			return err
		}
	}
	return rd.Err()
}
