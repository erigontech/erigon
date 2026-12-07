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

package state

import (
	"context"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/db/kv"
)

type invertedIndexPrefetcher struct {
	db      kv.RoDB
	table   string
	workers uint64
	txs     []kv.Tx
}

func newInvertedIndexPrefetcher(db kv.RoDB, table string, workers uint64) *invertedIndexPrefetcher {
	return &invertedIndexPrefetcher{db: db, table: table, workers: workers}
}

func (p *invertedIndexPrefetcher) close() {
	for _, tx := range p.txs {
		tx.Rollback()
	}
	clear(p.txs)
	p.txs = p.txs[:0]
}

func (p *invertedIndexPrefetcher) prefetch(ctx context.Context, keys [][]byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for len(p.txs) < min(int(p.workers), len(keys)) {
		tx, err := p.db.BeginRo(kv.WithNonBlockingAcquire(ctx)) //nolint:gocritic // owned until the flush closes the prefetcher.
		if err != nil {
			p.close()
			return err
		}
		p.txs = append(p.txs, tx)
	}
	parts := min(len(p.txs), len(keys))
	var g errgroup.Group
	for part := range parts {
		g.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return p.fetch(ctx, p.txs[part], keys[len(keys)*part/parts:len(keys)*(part+1)/parts])
		})
	}
	return g.Wait()
}

// fetch warms only the key's leaf: a flush appends recent txNums, so the writer reads the
// first dup there, and the last chunk of a key with many chunks was itself written recently.
func (p *invertedIndexPrefetcher) fetch(ctx context.Context, tx kv.Tx, keys [][]byte) error {
	c, err := tx.CursorDupSort(p.table)
	if err != nil {
		return err
	}
	defer c.Close()
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, _, err := c.SeekExact(key); err != nil {
			return err
		}
	}
	return nil
}
