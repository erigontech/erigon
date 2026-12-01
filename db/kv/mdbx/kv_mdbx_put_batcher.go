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

package mdbx

import (
	"fmt"

	"github.com/erigontech/mdbx-go/mdbx"

	"github.com/erigontech/erigon/db/kv"
)

// A batch is written when it holds this many pairs or this many bytes.
const (
	putBatchPairs = 1024
	putBatchBytes = 256 << 10
)

// putBatcher collects pairs and writes each batch with one cgo call, where a
// loop of cursor puts costs one or two cgo calls per pair.
type putBatcher struct {
	write func(*mdbx.PutBatch) (written int, err error)
	table string
	batch mdbx.PutBatch
	bytes int
}

func (b *putBatcher) Put(k, v []byte) error {
	b.batch.Add(k, v)
	b.bytes += len(k) + len(v)
	if b.batch.Len() < putBatchPairs && b.bytes < putBatchBytes {
		return nil
	}
	return b.Flush()
}

func (b *putBatcher) Flush() error {
	pairs := b.batch.Len()
	if pairs == 0 {
		return nil
	}
	written, err := b.write(&b.batch)
	b.batch.Reset()
	b.bytes = 0
	if err != nil {
		return fmt.Errorf("table: %s, batch put failed at pair %d of %d: %w", b.table, written, pairs, err)
	}
	return nil
}

// PutBatcher returns a writer that does what Put does, in batches.
func (c *MdbxCursor) PutBatcher() kv.PutBatcher {
	return &putBatcher{table: c.bucketName, write: func(b *mdbx.PutBatch) (int, error) {
		return c.c.PutBatch(b, 0)
	}}
}

// DupUpsertBatcher returns a batched writer for a table where the first
// prefixLen bytes of a value work as a second part of the key. A pair replaces
// the value of its key that starts with the same prefix, and is added when the
// key has no such value.
func (c *MdbxDupSortCursor) DupUpsertBatcher(prefixLen uint) kv.PutBatcher {
	return &putBatcher{table: c.bucketName, write: func(b *mdbx.PutBatch) (int, error) {
		return c.c.UpsertDupBatch(b, prefixLen)
	}}
}
