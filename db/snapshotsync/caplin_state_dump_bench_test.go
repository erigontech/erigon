package snapshotsync

import (
	"encoding/binary"
	"testing"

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
			s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "test"}, dirs, dumpTableTypes(db, tc.table), logger)
			b.Cleanup(s.Close)
			b.ReportAllocs()
			for b.Loop() {
				if err := s.DumpCaplinState(b.Context(), slots, slots, 0, dirs, 1, log.LvlDebug, logger); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
