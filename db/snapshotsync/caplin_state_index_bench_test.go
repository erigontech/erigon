package snapshotsync

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
)

func BenchmarkCaplinStateIndex(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{
		{"Sparse", 32},
		{"LargeDump", 4 << 20},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dir := b.TempDir()
			logger := log.New()
			info := snaptype.BalancesDump.FileInfo(dir, 0, 50_000)
			c, err := seg.NewCompressor(b.Context(), b.Name(), info.Path, dir, seg.DefaultCfg, log.LvlDebug, logger)
			require.NoError(b, err)
			defer c.Close()
			dump := make([]byte, tc.size)
			for slot := info.From; slot < info.To; slot++ {
				var word []byte
				if slot%clparams.SlotsPerDump == 0 {
					word = dump
				}
				if err = c.AddUncompressedWord(word); err != nil {
					b.Fatal(err)
				}
			}
			require.NoError(b, c.Compress())

			b.ReportAllocs()
			for b.Loop() {
				if err = simpleIdx(b.Context(), info, 0, nil, dir, &background.Progress{}, log.LvlDebug, logger); err != nil {
					b.Fatal(err)
				}
			}
			idx, err := os.Stat(filepath.Join(dir, snaptype.BalancesDump.IdxFileNames(info.From, info.To)[0]))
			require.NoError(b, err)
			b.ReportMetric(float64(idx.Size()), "index-B")
		})
	}
}
