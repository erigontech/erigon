package btindex

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/seg"
)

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
