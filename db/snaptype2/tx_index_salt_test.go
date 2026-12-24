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

package snaptype2

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/types"
)

// writeSystemTxnSegment lays down a transactions .seg holding count system
// txns, which DumpTxs writes as empty words.
func writeSystemTxnSegment(t *testing.T, path string, count uint64) {
	t.Helper()
	c, err := seg.NewCompressor(t.Context(), "test", path, t.TempDir(), seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	for range count {
		require.NoError(t, c.AddWord(nil))
	}
	require.NoError(t, c.Compress())
}

// Every accessor is expected to be a function of the data and the datadir's
// salt, which is distributed with the snapshots: two nodes holding the same
// segment must derive byte-identical indexes from it, or no comparison of
// accessors between them can ever agree.
func TestTransactionsIndexIsReproducible(t *testing.T) {
	t.Parallel()

	snapDir := t.TempDir()
	salt := make([]byte, 4)
	binary.BigEndian.PutUint32(salt, 7)
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, "salt-blocks.txt"), salt, 0o644))

	const from, to = 1000, 2000
	const txnsPerBlock = 2

	bodies := make([]*types.BodyForStorage, 0, to-from)
	for base := types.UnsafeTxNum(0); len(bodies) < to-from; base += txnsPerBlock {
		bodies = append(bodies, &types.BodyForStorage{BaseUnsafeTxNum: base, TxCount: txnsPerBlock})
	}
	bodiesVer := statecfg.Schema.BodiesBlock.FileVersion.DataSeg.Current
	writeBodiesSegment(t, filepath.Join(snapDir, snaptype.SegmentFileName(bodiesVer, from, to, Enums.Bodies)), bodies)

	txnsVer := statecfg.Schema.TransactionsBlock.FileVersion.DataSeg.Current
	txnsName := snaptype.SegmentFileName(txnsVer, from, to, Enums.Transactions)
	writeSystemTxnSegment(t, filepath.Join(snapDir, txnsName), uint64(len(bodies))*txnsPerBlock)

	info, _, ok := snaptype.ParseFileName(snapDir, txnsName)
	require.True(t, ok)

	buildAndTake := func() map[string][]byte {
		require.NoError(t, Transactions.BuildIndexes(t.Context(), info, nil, nil, t.TempDir(), nil, log.LvlDebug, log.New()))
		built := map[string][]byte{}
		for _, idx := range []snaptype.Index{Indexes.TxnHash, Indexes.TxnHash2BlockNum} {
			path := filepath.Join(snapDir, info.Type.IdxFileName(idx.Version.Current, from, to, idx))
			bytes, readErr := os.ReadFile(path)
			require.NoError(t, readErr)
			built[filepath.Base(path)] = bytes
			require.NoError(t, dir.RemoveFile(path))
		}
		return built
	}

	first := buildAndTake()
	rebuilt := buildAndTake()
	require.Equal(t, first, rebuilt,
		"a rebuild over the same segment and salt must produce the same index bytes")
}
