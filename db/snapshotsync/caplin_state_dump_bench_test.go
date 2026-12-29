package snapshotsync

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/node/ethconfig"
)

func BenchmarkCaplinStateDump(b *testing.B) {
	const slots = 50_000
	for _, tc := range []struct {
		table  string
		stride uint64
		size   int
	}{
		{kv.BlockRoot, 1, 32},
		{kv.BalancesDump, clparams.SlotsPerDump, 64 << 10},
	} {
		b.Run(tc.table, func(b *testing.B) {
			db := mdbxtest.NewTestDB(b, dbcfg.ChainDB)
			require.NoError(b, db.Update(b.Context(), func(tx kv.RwTx) error {
				word := make([]byte, tc.size)
				for slot := uint64(0); slot < slots; slot += tc.stride {
					binary.BigEndian.PutUint64(word, slot)
					if err := tx.Append(tc.table, base_encoding.Encode64ToBytes4(slot), word); err != nil {
						return err
					}
				}
				return nil
			}))
			dirs := datadir.New(b.TempDir())
			logger := log.New()
			newSnapshots := func(source kv.RoDB) *CaplinStateSnapshots {
				s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "test"}, dirs, dumpTableTypes(source, tc.table), logger)
				b.Cleanup(s.Close)
				return s
			}
			dump := func(ctx context.Context, s *CaplinStateSnapshots) error {
				return s.DumpCaplinState(ctx, slots, slots, 0, dirs, 1, log.LvlDebug, logger)
			}
			s := newSnapshots(db)
			b.ReportAllocs()
			for b.Loop() {
				if err := dump(b.Context(), s); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(slots*b.N)/b.Elapsed().Seconds(), "slots/s")
			name, err := caplinStateFileName(tc.table, 0, slots)
			require.NoError(b, err)
			info, err := os.Stat(filepath.Join(dirs.SnapCaplin, name))
			require.NoError(b, err)
			b.ReportMetric(float64(info.Size()), "seg-B/op")
			reads := &stateDumpDB{RoDB: db}
			require.NoError(b, dump(b.Context(), newSnapshots(reads)))
			b.ReportMetric(float64(reads.views), "views/op")
			b.ReportMetric(float64(reads.longest.Nanoseconds()), "max-reader-ns")
			ctx, cancel := context.WithCancel(b.Context())
			defer cancel()
			var start time.Time
			reads = &stateDumpDB{RoDB: db, onFirstView: func(context.Context) {
				start = time.Now()
				cancel()
			}}
			err = dump(ctx, newSnapshots(reads))
			elapsed := time.Since(start)
			require.ErrorIs(b, err, context.Canceled)
			b.ReportMetric(float64(elapsed.Nanoseconds()), "cancel-ns")
		})
	}
}
