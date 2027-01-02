package btindex

import (
	"encoding/binary"
	"path/filepath"
	"testing"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/seg"
)

func generateSkewedKV(tb testing.TB, tmp string, keyCount int, logger log.Logger, compress seg.FileCompression) string {
	tb.Helper()
	rnd := newRnd(7)
	dataPath := filepath.Join(tmp, "skewed.kv")
	comp, err := seg.NewCompressor(tb.Context(), "cmp", dataPath, tmp, seg.DefaultCfg, log.LvlDebug, logger)
	require.NoError(tb, err)
	collector := etl.NewCollector(BtreeLogPrefix+" skewed", tb.TempDir(), etl.NewSortableBuffer(32*datasize.MB), logger)
	defer collector.Close()

	val := make([]byte, 8)
	emitted := 0
	for contract := 0; emitted < keyCount; contract++ {
		slots := max(keyCount/(8*(contract+1)), 1)
		if emitted+slots > keyCount {
			slots = keyCount - emitted
		}
		addr := make([]byte, 20)
		binary.BigEndian.PutUint64(addr, uint64(contract)*0x9E3779B97F4A7C15)
		for s := 0; s < slots; s++ {
			key := make([]byte, 52)
			copy(key, addr)
			binary.BigEndian.PutUint64(key[44:], uint64(s))
			_, err := rnd.Read(val)
			require.NoError(tb, err)
			require.NoError(tb, collector.Collect(key, val))
			emitted++
		}
	}

	writer := seg.NewWriter(comp, compress)
	loader := func(k, v []byte, _ etl.CurrentTableReader, _ etl.LoadNextFunc) error {
		if _, err := writer.Write(k); err != nil {
			return err
		}
		_, err := writer.Write(v)
		return err
	}
	require.NoError(tb, collector.Load(nil, "", loader, etl.TransformArgs{}))
	collector.Close()
	require.NoError(tb, comp.Compress())
	comp.Close()
	return dataPath
}

func sampleKeysAcrossRange(tb testing.TB, bt *BtIndex, kv *seg.Decompressor, compress seg.FileCompression, n int) [][]byte {
	tb.Helper()
	g := seg.NewReader(kv.MakeGetter(), compress)
	total := bt.KeyCount()
	require.Greater(tb, total, uint64(0))
	rnd := newRnd(11)
	out := make([][]byte, 0, n)
	for len(out) < n {
		c := bt.OrdinalLookup(g, uint64(rnd.IntN(int(total))))
		require.NotNil(tb, c)
		out = append(out, append([]byte(nil), c.Key()...))
		c.Close()
	}
	return out
}
