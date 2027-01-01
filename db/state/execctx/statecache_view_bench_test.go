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

package execctx_test

import (
	"encoding/binary"
	"testing"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/cache"
)

func BenchmarkStateCacheReadView(b *testing.B) {
	ctx := b.Context()
	logger := log.New()
	db := newTestDb(b, 16)

	stateCache := cache.NewStateCache(datasize.MB, datasize.MB, datasize.MB, datasize.MB)
	b.Cleanup(stateCache.Close)

	const txNum = 5
	keys := make([][]byte, 256)
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(b, err)
	defer rwTx.Rollback()
	domains, err := execctx.NewSharedDomains(ctx, rwTx, logger)
	require.NoError(b, err)
	domains.BindStateCache(stateCache)
	domains.SetTxNum(txNum)
	for i := range keys {
		keys[i] = make([]byte, 52)
		binary.BigEndian.PutUint64(keys[i][12:], uint64(i)+1)
		require.NoError(b, domains.DomainPut(kv.StorageDomain, rwTx, keys[i], []byte{1, byte(i)}, txNum, nil))
	}
	require.NoError(b, domains.Commit(ctx, rwTx))
	domains.Close()

	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(b, err)
	defer roTx.Rollback()
	version, err := rawdb.GetStateVersion(kv.UnderlyingTx(roTx))
	require.NoError(b, err)
	view := stateCache.View(cache.FrontierWithStateVersion(roTx.Debug(), version))

	for _, bc := range []struct {
		name string
		get  func(kv.Domain, []byte) ([]byte, uint64, bool)
	}{
		{"GetWithTxNum", view.GetWithTxNum},
		{"GetVisible", view.GetVisible},
	} {
		b.Run(bc.name, func(b *testing.B) {
			for i, key := range keys {
				v, gotTxNum, ok := bc.get(kv.StorageDomain, key)
				require.True(b, ok)
				require.EqualValues(b, txNum, gotTxNum)
				require.Equal(b, []byte{1, byte(i)}, v)
			}
			b.ReportAllocs()
			var i int
			for b.Loop() {
				if _, _, ok := bc.get(kv.StorageDomain, keys[i%len(keys)]); !ok {
					b.Fatalf("miss on key %x", keys[i%len(keys)])
				}
				i++
			}
		})
	}
}
