package btindex

import (
	"bytes"
	"encoding/binary"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/seg"
)

func TestLeafEdges(t *testing.T) {
	const count = 4098
	path := generateKV(t, t.TempDir(), 8, 1, count, log.New(), seg.CompressNone)
	index := filepath.Join(t.TempDir(), "edge.bt")
	buildBtreeIndexWithM(t, path, index, seg.CompressNone, 64, log.New())
	d, bt, err := OpenBtreeIndexAndDataFile(index, path, seg.CompressNone)
	require.NoError(t, err)
	defer d.Close()
	defer bt.Close()
	g := seg.NewReader(d.MakeGetter(), seg.CompressNone)
	header := uint64(d.Size()) - uint64(g.Size())
	key := func(i uint64) []byte { return binary.BigEndian.AppendUint64(nil, i) }
	edges := 0
	var off uint64
	for i := range uint64(count) {
		g.Reset(off)
		g.Skip()
		want, next := g.Next(nil)
		k := key(i)
		_, v, got, ok, err := bt.Get(k, nil, g)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, off, got)
		require.Equal(t, want, v)
		if i == 0 || i == count-1 || (header+off)%4096 == 0 {
			edges++
			if BtInterp && BtInterpBudget > 0 {
				reader := bt.ef.Reader(nil)
				require.Equal(t, i, interpMid(k, key(0), key(count-1), 0, count))
				_, _, at, pos, found, err := bt.bplus.interpNarrow(g, k, key(0), key(count-1), 0, count, &reader)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, i, at)
				require.Equal(t, off, pos)
			}
		}
		off = next
	}
	require.GreaterOrEqual(t, edges, 3)
	hit := key(32)
	for _, k := range [][]byte{hit, append(bytes.Clone(hit), 0)} {
		allocs := testing.AllocsPerRun(1000, func() {
			if _, _, _, ok, err := bt.Get(k, nil, g); err != nil || ok != (len(k) == len(hit)) {
				t.Fatalf("Get(%x) = %v, %v", k, ok, err)
			}
		})
		require.Zero(t, allocs, "Get(%x)", k)
	}
}

// Interpolation search must return exactly what binary search returns for every
// key: hits (value+offset) and misses. Checked across budgets, including pure
// interpolation (large budget) and budget=0 (immediate binary fallback).
func TestInterpEquivBinary(t *testing.T) {
	saveInterp, saveBudget := BtInterp, BtInterpBudget
	defer func() { BtInterp, BtInterpBudget = saveInterp, saveBudget }()

	const keyCount = 50000
	compress := seg.CompressKeys
	kvPath := generateKV(t, t.TempDir(), 20, 10, keyCount, log.New(), compress)
	indexPath := strings.TrimSuffix(kvPath, ".kv") + ".bt"
	buildBtreeIndex(t, kvPath, indexPath, compress, 1, log.New(), true)

	kv, bt, err := OpenBtreeIndexAndDataFile(indexPath, kvPath, compress)
	require.NoError(t, err)
	defer bt.Close()
	defer kv.Close()

	keys, err := pivotKeysFromKV(kvPath)
	require.NoError(t, err)
	require.NotEmpty(t, keys)

	misses := make([][]byte, 0, len(keys))
	for _, k := range keys { // flip a middle byte -> key almost certainly absent
		m := append([]byte(nil), k...)
		m[len(m)/2] ^= 0xff
		misses = append(misses, m)
	}

	g := seg.NewReader(kv.MakeGetter(), compress)
	get := func(interp bool, budget uint64, k []byte) ([]byte, bool, uint64) {
		BtInterp, BtInterpBudget = interp, budget
		v, ok, off, err := bt.bplus.Get(g, k, nil)
		if err != nil {
			require.NoError(t, err)
		}
		return v, ok, off
	}

	for _, budget := range []uint64{0, 1, 2, 4, 8, 1 << 20} {
		for i, k := range keys {
			wv, wok, woff := get(false, 0, k)
			gv, gok, goff := get(true, budget, k)
			if wok != gok || !bytes.Equal(wv, gv) || woff != goff {
				require.Equalf(t, wok, gok, "hit key %d budget %d", i, budget)
				require.Equalf(t, wv, gv, "hit value key %d budget %d", i, budget)
				require.Equalf(t, woff, goff, "hit offset key %d budget %d", i, budget)
			}
		}
		for i, k := range misses {
			_, wok, _ := get(false, 0, k)
			_, gok, _ := get(true, budget, k)
			if wok != gok {
				require.Equalf(t, wok, gok, "miss key %d budget %d", i, budget)
			}
		}
	}
}
