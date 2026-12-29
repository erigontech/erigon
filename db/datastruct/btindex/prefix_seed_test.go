package btindex

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/recsplit/eliasfano32"
	"github.com/erigontech/erigon/db/seg"
)

type bsResult struct {
	dl, dr   uint64
	klo, khi []byte
}

func bsWith(b *BpsTree, seed bool, x []byte) bsResult {
	saveLo := b.prefixLo
	defer func() { b.prefixLo = saveLo }()
	if !seed {
		b.prefixLo = nil
	}
	dl, dr, klo, khi := b.bs(x, nil)
	return bsResult{dl: dl, dr: dr, klo: append([]byte(nil), klo...), khi: append([]byte(nil), khi...)}
}

func openFixture(t *testing.T, kvPath string, compress seg.FileCompression) (*BtIndex, *seg.Reader, func()) {
	t.Helper()
	indexPath := strings.TrimSuffix(kvPath, ".kv") + ".bt"
	buildBtreeIndex(t, kvPath, indexPath, compress, 1, log.New(), true)
	save := BtPrefixSeed
	BtPrefixSeed = true
	defer func() { BtPrefixSeed = save }()
	kv, bt, err := OpenBtreeIndexAndDataFile(indexPath, kvPath, compress)
	require.NoError(t, err)
	require.NotNil(t, bt.bplus.prefixLo, "prefix seed table must be built")
	require.Positive(t, bt.bplus.numNodes())
	return bt, seg.NewReader(kv.MakeGetter(), compress), func() { bt.Close(); kv.Close() }
}

func probeSet(t *testing.T, kvPath string) [][]byte {
	t.Helper()
	keys, err := pivotKeysFromKV(kvPath)
	require.NoError(t, err)
	require.NotEmpty(t, keys)

	probes := [][]byte{nil, {}, {0x00}, {0xff}, {0x00, 0x00}, {0xff, 0xff}}
	for _, k := range keys {
		probes = append(probes, k)
		if len(k) > 0 {
			probes = append(probes, k[:1])
		}
		if len(k) > 1 {
			probes = append(probes, k[:2])
		}
		miss := append([]byte(nil), k...)
		miss[len(miss)/2] ^= 0xff
		probes = append(probes, miss)
		lo := append([]byte(nil), k...)
		lo[len(lo)-1] ^= 0x01
		probes = append(probes, lo)
	}
	return probes
}

func seekSnapshot(t *testing.T, bt *BtIndex, g *seg.Reader, x []byte) string {
	c, err := bt.bplus.Seek(g, x)
	if err != nil {
		return "err:" + err.Error()
	}
	if c == nil {
		return "nil"
	}
	defer c.Close()
	return fmt.Sprintf("%d|%x|%x", c.Di(), c.Key(), c.Value())
}

func TestPrefixSeedMatchesFullBinarySearch(t *testing.T) {
	for _, tc := range []struct {
		name     string
		build    func(*testing.T, seg.FileCompression) string
		compress seg.FileCompression
	}{
		{"fixed-len", func(t *testing.T, c seg.FileCompression) string {
			return generateKV(t, t.TempDir(), 20, 10, 30000, log.New(), c)
		}, seg.CompressKeys},
		{"var-len-short-keys", func(t *testing.T, c seg.FileCompression) string {
			return generateVarLenKV(t, t.TempDir(), 20000, log.New(), c)
		}, seg.CompressKeys},
		{"uncompressed", func(t *testing.T, c seg.FileCompression) string {
			return generateKV(t, t.TempDir(), 20, 10, 20000, log.New(), c)
		}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kvPath := tc.build(t, tc.compress)
			bt, g, done := openFixture(t, kvPath, tc.compress)
			defer done()

			for i, x := range probeSet(t, kvPath) {
				base := bsWith(bt.bplus, false, x)
				got := bsWith(bt.bplus, true, x)
				if base.dl != got.dl || base.dr != got.dr || !bytes.Equal(base.klo, got.klo) || !bytes.Equal(base.khi, got.khi) {
					require.Equalf(t, base, got, "probe %d (%x)", i, x)
				}

				wantV, wantOK, wantOff, err := bt.bplus.Get(g, x, nil)
				require.NoError(t, err)
				wantSeek := seekSnapshot(t, bt, g, x)

				saveLo := bt.bplus.prefixLo
				bt.bplus.prefixLo = nil
				gotV, gotOK, gotOff, err := bt.bplus.Get(g, x, nil)
				require.NoError(t, err)
				gotSeek := seekSnapshot(t, bt, g, x)
				bt.bplus.prefixLo = saveLo

				if gotOK != wantOK || !bytes.Equal(gotV, wantV) || gotOff != wantOff || gotSeek != wantSeek {
					require.Equalf(t, gotOK, wantOK, "probe %d (%x): Get ok", i, x)
					require.Equalf(t, gotV, wantV, "probe %d (%x): Get value", i, x)
					require.Equalf(t, gotOff, wantOff, "probe %d (%x): Get offset", i, x)
					require.Equalf(t, gotSeek, wantSeek, "probe %d (%x): Seek", i, x)
				}
			}
		})
	}
}

func TestPrefixSeedBucketBoundsCoverEveryPivot(t *testing.T) {
	kvPath := generateVarLenKV(t, t.TempDir(), 20000, log.New(), seg.CompressKeys)
	bt, _, done := openFixture(t, kvPath, seg.CompressKeys)
	defer done()

	b := bt.bplus
	n := b.numNodes()
	for i := range n {
		p := nodePrefix(b.nodeKey(i)) >> (16 - b.prefixBits)
		require.LessOrEqualf(t, int(b.prefixLo[p]), i, "pivot %d prefix %04x below bucket lo", i, p)
		require.Greaterf(t, int(b.prefixLo[p+1]), i, "pivot %d prefix %04x at or above bucket hi", i, p)
	}
	require.Equal(t, uint32(0), b.prefixLo[0])
	require.Equal(t, uint32(n), b.prefixLo[len(b.prefixLo)-1])

	for i := 1; i < n; i++ {
		require.LessOrEqualf(t, nodePrefix(b.nodeKey(i-1)), nodePrefix(b.nodeKey(i)),
			"pivot prefixes must be non-decreasing at %d", i)
	}
}

func bucketBlob(n, skip int, mixed, legacy bool, m uint64) []byte {
	blob := make([]byte, 0, n*64)
	if legacy {
		blob = binary.BigEndian.AppendUint64(blob, uint64(n))
	}
	for i := range n {
		if legacy {
			blob = binary.BigEndian.AppendUint64(blob, uint64(i)*m)
		}
		var key [92]byte
		key[0], key[1] = 0x41, 0x15
		if skip > 0 {
			key[skip-1] = 128
			if skip > 2 && i < n/32 {
				key[skip-1]--
			} else if skip > 2 && i >= n-n/32 {
				key[skip-1]++
			}
		}
		binary.BigEndian.PutUint32(key[skip:], uint32(uint64(i)<<32/uint64(n)))
		size := 52
		if mixed {
			size = skip + 4 + i%16
		} else if skip == 0 {
			size = 20
		}
		blob = binary.BigEndian.AppendUint16(blob, uint16(size))
		blob = append(blob, key[:size]...)
	}
	return blob
}

func bucketTree(t *testing.T, n, skip int, mixed, legacy bool, m uint64) *BpsTree {
	t.Helper()
	blob := bucketBlob(n, skip, mixed, legacy, m)
	var nd pivots
	var err error
	if legacy {
		nd, _, err = decodeListNodesV0(blob)
	} else {
		nd, _, err = decodeNodes(blob, uint64(n))
		nd.stride = m
	}
	require.NoError(t, err)
	count := uint64(n-1)*m + 1
	b := &BpsTree{M: m, offt: eliasfano32.NewEliasFano(count, count), keysBlob: blob}
	b.setPivots(nd)
	return b
}

func TestBucketSeed(t *testing.T) {
	save := BtPrefixSeed
	BtPrefixSeed = true
	defer func() { BtPrefixSeed = save }()
	for _, tc := range []struct {
		n, skip int
		mixed   bool
	}{
		{1, 20, false},
		{4099, 0, false},
		{4099, 20, false},
		{4099, 2, true},
		{4099, 33, true},
		{4099, 72, true},
	} {
		for _, m := range []uint64{1, 2, 31, 32, 64, 256} {
			for _, legacy := range []bool{false, true} {
				t.Run(fmt.Sprintf("n%d/skip%d/M%d/legacy%t", tc.n, tc.skip, m, legacy), func(t *testing.T) {
					b := bucketTree(t, tc.n, tc.skip, tc.mixed, legacy, m)
					wantSeeds := tc.n >= 1024 && tc.skip > 0 && m >= 32
					require.Equal(t, wantSeeds, b.seeds != nil)
					ref := *b
					ref.seeds = nil
					check := func(x []byte) {
						l, r, lo, hi := b.bs(x, nil)
						wl, wr, wlo, whi := ref.bs(x, nil)
						if l != wl || r != wr || (lo == nil) != (wlo == nil) || (hi == nil) != (whi == nil) || !bytes.Equal(lo, wlo) || !bytes.Equal(hi, whi) {
							t.Fatalf("%x: got [%d,%d) %x %x, want [%d,%d) %x %x", x, l, r, lo, hi, wl, wr, wlo, whi)
						}
					}
					check(nil)
					check([]byte{0xff, 0xff})
					for i := range tc.n {
						k := b.nodeKey(i)
						check(k)
						check(k[:tc.skip])
						check(k[:tc.skip+1])
						check(append(bytes.Clone(k), 0))
					}
					if wantSeeds && tc.skip <= 63 {
						at := tc.n / 4
						x := b.nodeKey(at)
						clear(b.nodeKey(tc.n / 2))
						l, r, _, _ := b.bs(x, nil)
						require.Equal(t, b.nodeDi(at), l, "lookup read the distant midpoint")
						require.Equal(t, l, r)
					}
				})
			}
		}
	}
}

func TestFixedPivotLength(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		b := bucketTree(t, 4, 0, false, legacy, 256)
		x := bytes.Clone(b.nodeKey(2))
		off := b.nodeBase + 2*b.nodeWidth
		clear(b.keysBlob[off : off+2])
		l, r, lo, hi := b.bs(x, nil)
		require.Equal(t, bsResult{512, 512, x, x}, bsResult{l, r, lo, hi})
	}
}
