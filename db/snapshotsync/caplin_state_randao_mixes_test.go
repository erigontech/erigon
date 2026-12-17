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

package snapshotsync

import (
	"context"
	"os"
	"path/filepath"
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

// dumpRandaoMixesTestRange dumps [0, to) of RandaoMixes with the production getter over a DB that holds a row at each slot in rows.
func dumpRandaoMixesTestRange(t *testing.T, cfg *clparams.BeaconChainConfig, rows []uint64, to uint64) []string {
	t.Helper()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
		for _, slot := range rows {
			if err := tx.Put(kv.RandaoMixes, base_encoding.Encode64ToBytes4(slot), []byte{byte(slot), 1}); err != nil {
				return err
			}
		}
		return nil
	}))
	types := SnapshotTypes{
		KeyValueGetters: map[string]KeyValueGetter{kv.RandaoMixes: MakeCaplinStateSnapshotsTypes(db, cfg).KeyValueGetters[kv.RandaoMixes]},
		Compression:     map[string]bool{},
	}
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.MkdirAll(dirs.SnapCaplin, 0o755))
	require.NoError(t, os.MkdirAll(dirs.Tmp, 0o755))
	snapshots := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "test"}, dirs, types, log.New())
	t.Cleanup(snapshots.Close)
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), to, to, 0, dirs, 1, log.LvlDebug, log.New()))
	files, err := filepath.Glob(filepath.Join(dirs.SnapCaplin, "*.seg"))
	require.NoError(t, err)
	return files
}

func TestDumpRandaoMixes(t *testing.T) {
	for _, slotsPerEpoch := range []uint64{8, 16} {
		cfg := clparams.MainnetBeaconConfig
		cfg.SlotsPerEpoch = slotsPerEpoch
		to := 2 * slotsPerEpoch

		t.Run("missing epoch start row freezes nothing", func(t *testing.T) {
			files := dumpRandaoMixesTestRange(t, &cfg, []uint64{0}, to)
			require.Empty(t, files)
		})

		t.Run("complete rows are written, other slots stay empty", func(t *testing.T) {
			files := dumpRandaoMixesTestRange(t, &cfg, []uint64{0, slotsPerEpoch}, to)
			require.Len(t, files, 1)
			words := readSegmentWords(t, files[0])
			require.Len(t, words, int(to))
			for slot, word := range words {
				if uint64(slot)%slotsPerEpoch == 0 {
					require.Equal(t, []byte{byte(slot), 1}, word)
				} else {
					require.Empty(t, word)
				}
			}
		})
	}
}
