// Copyright 2024 The Erigon Authors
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

package backup

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

const testTable = "T"

func u64Key(i uint64) []byte {
	k := make([]byte, 8)
	binary.BigEndian.PutUint64(k, i)
	return k
}

// newWriteMapDB matches the production default (--db.writemap=true), where a
// range-delete's freed pages are recycled and rewritten in place — the setting
// under which reusing stale chunk bounds would silently skip rows.
func newWriteMapDB(t *testing.T) kv.RwDB {
	t.Helper()
	db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, log.New()), t.TempDir()).WriteMap(true).WithTableCfg(func(_ kv.TableCfg) kv.TableCfg {
		return kv.TableCfg{testTable: kv.TableCfgItem{}}
	}).MapSize(1 * datasize.GB).MustOpen()
	t.Cleanup(db.Close)
	return db
}

func TestOpenExistingMissingTableReturnsError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "chaindata")
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(path).WithTableCfg(func(_ kv.TableCfg) kv.TableCfg {
		return kv.TableCfg{kv.Headers: {}}
	}).MustOpen()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.Headers, []byte{1}, []byte{1})
	}))
	db.Close()

	opened, err := OpenExisting(t.Context(), mdbx.New(dbcfg.ChainDB, log.New()).Path(path), true)
	require.NoError(t, err)
	defer opened.Close()
	require.Error(t, opened.View(t.Context(), func(tx kv.Tx) error {
		_, err := tx.GetOne(kv.TblCommitmentBinVals, []byte{1})
		return err
	}))
}

func tableSize(t *testing.T, db kv.RwDB) uint64 {
	t.Helper()
	var sz uint64
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		sz, err = tx.BucketSize(testTable)
		return err
	}))
	return sz
}

func tableCount(t *testing.T, db kv.RwDB) uint64 {
	t.Helper()
	var c uint64
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		c, err = tx.Count(testTable)
		return err
	}))
	return c
}

func withWarmupWorkers(t *testing.T, n uint64) {
	t.Helper()
	prev := dbg.WarmupTableWorkers
	dbg.WarmupTableWorkers = n
	t.Cleanup(func() { dbg.WarmupTableWorkers = prev })
}

func TestClearTablesWarmupOff(t *testing.T) {
	withWarmupWorkers(t, 0) // plain one-shot clear, no chunking

	db := newWriteMapDB(t)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		c, err := tx.RwCursor(testTable)
		require.NoError(t, err)
		defer c.Close()
		for i := range 1000 {
			require.NoError(t, c.Append(u64Key(uint64(i)), []byte{1}))
		}
		return nil
	}))

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return ClearTables(t.Context(), db, tx, testTable)
	}))
	require.Zero(t, tableCount(t, db))
}

// TestClearTablesWarmupOnSmallTable exercises the warmup-on path for a table
// under one chunk: it must skip distribution/read-ahead and fall back to the
// native drop, still leaving the table empty.
func TestClearTablesWarmupOnSmallTable(t *testing.T) {
	withWarmupWorkers(t, 4)

	db := newWriteMapDB(t)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		c, err := tx.RwCursor(testTable)
		require.NoError(t, err)
		defer c.Close()
		for i := range 1000 {
			require.NoError(t, c.Append(u64Key(uint64(i)), []byte{1}))
		}
		return nil
	}))
	require.Less(t, tableSize(t, db), 32*datasize.MB.Bytes(), "table must be under one chunk")

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return ClearTables(t.Context(), db, tx, testTable)
	}))
	require.Zero(t, tableCount(t, db))
}

// TestClearTablesMultiChunkWriteMap clears a table large enough to split into
// several 32MB chunks with warmup enabled, so ClearTables walks its full chunked
// range-delete path. Every row must be gone — a stale-bounds regression would
// skip chunks and leave residual rows behind.
func TestClearTablesMultiChunkWriteMap(t *testing.T) {
	withWarmupWorkers(t, 4)

	db := newWriteMapDB(t)

	// Fill past 64MB (>= 2 chunks) in batches; monotonic keys keep Append valid.
	val := make([]byte, 2048)
	next := uint64(0)
	for tableSize(t, db) <= 64*datasize.MB.Bytes() {
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			c, err := tx.RwCursor(testTable)
			require.NoError(t, err)
			defer c.Close()
			for range 20_000 {
				require.NoError(t, c.Append(u64Key(next), val))
				next++
			}
			return nil
		}))
	}
	require.Greater(t, tableSize(t, db), 64*datasize.MB.Bytes(), "table must be multi-chunk")

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return ClearTables(t.Context(), db, tx, testTable)
	}))
	require.Zero(t, tableCount(t, db))
}

const dupTestTable = "TD"

func dataFileStat(t *testing.T, dbDir string) os.FileInfo {
	t.Helper()
	st, err := os.Stat(filepath.Join(dbDir, dataFileName))
	require.NoError(t, err)
	// Windows reads the file id lazily, from whatever file is at the path by then.
	require.True(t, os.SameFile(st, st))
	return st
}

const (
	testRows = 20_000
	testDups = 3 // >1, so a lost DupSort flag can't be copied into a plain table
)

var testVal = make([]byte, 1024)

func openTestDB(dbDir string) kv.RwDB {
	return mdbx.New(dbcfg.ChainDB, log.New()).Path(dbDir).
		WithTableCfg(func(_ kv.TableCfg) kv.TableCfg {
			return kv.TableCfg{testTable: {}, dupTestTable: {Flags: kv.DupSort}}
		}).
		GrowthStep(4 * datasize.MB).MapSize(1 * datasize.GB).WriteMap(true).MustOpen()
}

// writeTestDB fills a db at dbDir with testRows rows, then deletes the first deleted of them.
func writeTestDB(t *testing.T, dbDir string, deleted int) {
	t.Helper()
	const batch = 2_000
	require.NoError(t, os.MkdirAll(dbDir, 0o755))
	db := openTestDB(dbDir)
	defer db.Close()
	for from := 0; from < testRows; from += batch {
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			c, err := tx.RwCursor(testTable)
			require.NoError(t, err)
			defer c.Close()
			d, err := tx.RwCursorDupSort(dupTestTable)
			require.NoError(t, err)
			defer d.Close()
			for i := from; i < from+batch; i++ {
				require.NoError(t, c.Append(u64Key(uint64(i)), testVal))
				for j := range testDups {
					require.NoError(t, d.AppendDup(u64Key(uint64(i)), u64Key(uint64(i*testDups+j))))
				}
			}
			return nil
		}))
	}
	for from := 0; from < deleted; from += batch {
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			for i := from; i < from+batch; i++ {
				require.NoError(t, tx.Delete(testTable, u64Key(uint64(i))))
				require.NoError(t, tx.Delete(dupTestTable, u64Key(uint64(i))))
			}
			return nil
		}))
	}
}

// TestCompactInPlace pins the swap: compaction must leave the db openable at the
// same path with every row intact — including tables the label's schema doesn't
// name — and must give back the pages the deletes freed.
func TestCompactInPlace(t *testing.T) {
	const deleted = 18_000
	dbDir := filepath.Join(t.TempDir(), "chaindata")
	writeTestDB(t, dbDir, deleted)

	dataFile := filepath.Join(dbDir, dataFileName)
	require.NoError(t, os.Chmod(dataFile, 0o600))
	before := dataFileStat(t, dbDir)

	require.NoError(t, CompactInPlace(t.Context(), dbDir, dbcfg.ChainDB, 0, log.New()))

	after := dataFileStat(t, dbDir)
	require.False(t, os.SameFile(before, after), "compaction must replace the original file")
	require.Less(t, after.Size(), before.Size())
	require.Equal(t, before.Mode().Perm(), after.Mode().Perm())
	require.FileExists(t, filepath.Join(dbDir, lockFileName))

	db := openTestDB(dbDir)
	defer db.Close()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		n, err := tx.Count(testTable)
		require.NoError(t, err)
		require.Equal(t, uint64(testRows-deleted), n)

		nd, err := tx.Count(dupTestTable)
		require.NoError(t, err)
		require.Equal(t, uint64((testRows-deleted)*testDups), nd)

		v, err := tx.GetOne(testTable, u64Key(deleted))
		require.NoError(t, err)
		require.Len(t, v, len(testVal))

		d, err := tx.CursorDupSort(dupTestTable)
		require.NoError(t, err)
		defer d.Close()
		_, _, err = d.SeekExact(u64Key(deleted))
		require.NoError(t, err)
		nDups, err := d.CountDuplicates()
		require.NoError(t, err)
		require.Equal(t, uint64(testDups), nDups)
		for j := range testDups {
			got, err := d.SeekBothRange(u64Key(deleted), u64Key(uint64(deleted*testDups+j)))
			require.NoError(t, err)
			require.Equal(t, u64Key(uint64(deleted*testDups+j)), got)
		}
		return nil
	}))
}

func filePageSize(t *testing.T, dbDir string) datasize.ByteSize {
	t.Helper()
	db := openTestDB(dbDir)
	defer db.Close()
	return db.PageSize()
}

// TestCompactDatadirPageSize: the page size applies to chaindata only, and the rows survive the change.
func TestCompactDatadirPageSize(t *testing.T) {
	const deleted = 18_000
	dirs := datadir.New(t.TempDir())
	writeTestDB(t, dirs.Chaindata, deleted)
	writeTestDB(t, dirs.TxPool, deleted)
	pageSize := filePageSize(t, dirs.Chaindata)
	// The default page size follows the OS page size, and mdbx allows at most 64 KB.
	target := 2 * pageSize
	if target > 64*datasize.KB {
		target = pageSize / 2
	}

	require.NoError(t, CompactDatadir(t.Context(), dirs, target, log.New()))

	require.Equal(t, target, filePageSize(t, dirs.Chaindata))
	require.Equal(t, pageSize, filePageSize(t, dirs.TxPool))
	db := openTestDB(dirs.Chaindata)
	defer db.Close()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		n, err := tx.Count(testTable)
		require.NoError(t, err)
		require.Equal(t, uint64(testRows-deleted), n)
		nd, err := tx.Count(dupTestTable)
		require.NoError(t, err)
		require.Equal(t, uint64((testRows-deleted)*testDups), nd)
		return nil
	}))
}

func TestCompactDatadirPageSizeNeedsChaindata(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeTestDB(t, dirs.TxPool, 0)
	require.ErrorContains(t, CompactDatadir(t.Context(), dirs, 16*datasize.KB, log.New()), dirs.Chaindata)
}

// TestAutoCompactDatadir: only a db over bloatRatio is rewritten.
func TestAutoCompactDatadir(t *testing.T) {
	withAutoCompactMinFree(t, 0)
	dirs := datadir.New(t.TempDir())
	writeTestDB(t, dirs.Chaindata, 18_000)
	writeTestDB(t, dirs.TxPool, 2_000)
	bloated, healthy := dataFileStat(t, dirs.Chaindata), dataFileStat(t, dirs.TxPool)

	require.NoError(t, ApplyMigrations(t.Context(), dirs, log.New()))

	after := dataFileStat(t, dirs.Chaindata)
	require.False(t, os.SameFile(bloated, after), "auto-compaction must replace the bloated file")
	require.Less(t, after.Size(), bloated.Size())
	require.True(t, os.SameFile(healthy, dataFileStat(t, dirs.TxPool)), "a healthy db must not be rewritten")
}

// TestAutoCompactDatadirSkipsLockedDatadir: dbs of a locked datadir stay untouched.
func TestAutoCompactDatadirSkipsLockedDatadir(t *testing.T) {
	withAutoCompactMinFree(t, 0)
	dirs := datadir.New(t.TempDir())
	writeTestDB(t, dirs.Chaindata, 18_000)
	before := dataFileStat(t, dirs.Chaindata)

	unlock, err := dirs.TryFlock()
	require.NoError(t, err)
	defer unlock()
	require.NoError(t, ApplyMigrations(t.Context(), dirs, log.New()))

	require.True(t, os.SameFile(before, dataFileStat(t, dirs.Chaindata)))
}

func withAutoCompactMinFree(t *testing.T, v datasize.ByteSize) {
	t.Helper()
	prev := autoCompactMinFree
	autoCompactMinFree = v
	t.Cleanup(func() { autoCompactMinFree = prev })
}

// TestAutoCompactDatadirSkipsLittleFreeSpace: a small db crossing bloatRatio is not rewritten.
func TestAutoCompactDatadirSkipsLittleFreeSpace(t *testing.T) {
	withAutoCompactMinFree(t, datasize.GB)
	dirs := datadir.New(t.TempDir())
	writeTestDB(t, dirs.Chaindata, 18_000)
	before := dataFileStat(t, dirs.Chaindata)

	require.NoError(t, ApplyMigrations(t.Context(), dirs, log.New()))

	require.True(t, os.SameFile(before, dataFileStat(t, dirs.Chaindata)))
}

// TestDatadirDBs pins the three rules of the datadir scan: a db is found by its
// mdbx.dat, the label comes from the root it sits under, and the walk reaches
// caplin/blobs/chaindata.
func TestDatadirDBs(t *testing.T) {
	root := t.TempDir()
	mkDB := func(parts ...string) string {
		p := filepath.Join(append([]string{root}, parts...)...)
		require.NoError(t, os.MkdirAll(p, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(p, dataFileName), nil, 0o644))
		return p
	}
	chaindata := mkDB("chaindata")
	txpool := mkDB("txpool")
	nodes := mkDB("nodes", "eth68")
	blobs := mkDB("caplin", "blobs", "chaindata")
	indexing := mkDB("caplin", "indexing")

	// A staging dir lives inside a db whose own mdbx.dat stops the walk above it.
	mkDB("chaindata", compactDirName)

	found, err := datadirDBs(datadir.Open(root))
	require.NoError(t, err)

	got := map[string]kv.Label{}
	for _, db := range found {
		got[db.path] = db.label
	}
	require.Len(t, found, len(got), "a db must be reported once")
	require.Equal(t, map[string]kv.Label{
		chaindata: dbcfg.ChainDB,
		txpool:    dbcfg.TxPoolDB,
		nodes:     dbcfg.SentryDB,
		blobs:     dbcfg.CaplinDB,
		indexing:  dbcfg.CaplinDB,
	}, got)
}

func TestApplyMigrationsRenamesLegacySnapshotsAndDropsTheTwinTorrent(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	legacy := filepath.Join(dirs.SnapDomain, "v1-accounts.0-1.kv")
	renamed := filepath.Join(dirs.SnapDomain, "v1.0-accounts.0-1.kv")
	for _, p := range []string{legacy, renamed, renamed + ".torrent"} {
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o755))
		require.NoError(t, os.WriteFile(p, nil, 0o644))
	}

	require.NoError(t, ApplyMigrations(t.Context(), dirs, log.New()))

	require.NoFileExists(t, legacy)
	require.FileExists(t, renamed)
	require.NoFileExists(t, renamed+".torrent")
}

func TestCopyAndCloseReportsAFailedFlush(t *testing.T) {
	noTables := func(kv.TableCfg) kv.TableCfg { return kv.TableCfg{} }
	open := func(path string) mdbx.MdbxOpts {
		return mdbx.New(dbcfg.ChainDB, log.New()).Path(path).WithTableCfg(noTables)
	}
	src := open(filepath.Join(t.TempDir(), "src")).MustOpen()
	defer src.Close()
	dstDir := filepath.Join(t.TempDir(), "dst")
	open(dstDir).MustOpen().Close()

	// A read-only env refuses to sync, which stands in for a flush that fails.
	dst := open(dstDir).Readonly(true).MustOpen()
	require.Error(t, copyAndClose(t.Context(), src, dst, log.New()))
}

func TestOpenPairKeepsTableFlags(t *testing.T) {
	from := t.TempDir()
	mdbx.New(dbcfg.ChainDB, log.New()).Path(from).WithTableCfg(func(kv.TableCfg) kv.TableCfg {
		return kv.TableCfg{kv.HeaderNumber: {Flags: kv.DupSort}}
	}).MustOpen().Close()
	src, dst, err := OpenPair(from, t.TempDir(), dbcfg.ChainDB, 0, log.New())
	require.NoError(t, err)
	defer src.Close()
	defer dst.Close()
	require.Equal(t, kv.DupSort, dst.AllTables()[kv.HeaderNumber].Flags)
}

func TestOpenPairRefusesDestinationWithOtherTableFlags(t *testing.T) {
	from, to := t.TempDir(), t.TempDir()
	mdbx.New(dbcfg.ChainDB, log.New()).Path(from).MustOpen().Close()
	dstOpts := mdbx.New(dbcfg.ChainDB, log.New()).Path(to).WithTableCfg(func(kv.TableCfg) kv.TableCfg {
		return kv.TableCfg{kv.HeaderNumber: {Flags: kv.DupSort}}
	})
	dstOpts.MapSize(1 * datasize.GB).GrowthStep(2 * datasize.MB).MustOpen().Close()
	geometry := func(db kv.RwDB) any {
		info, err := db.(*mdbx.MdbxKV).Env().Info(nil)
		require.NoError(t, err)
		return info.Geo
	}
	openAccede := func() kv.RwDB { // keeps the geometry of the file
		return mdbx.New(dbcfg.ChainDB, log.New()).Path(to).Accede(true).WithTableCfg(func(kv.TableCfg) kv.TableCfg { return kv.TableCfg{} }).MustOpen()
	}
	before := openAccede()
	want := geometry(before)
	before.Close()
	_, _, err := OpenPair(from, to, dbcfg.ChainDB, 0, log.New())
	require.ErrorContains(t, err, "other flags")

	dst := openAccede()
	defer dst.Close()
	require.Equal(t, want, geometry(dst), "a refused copy must not change the geometry")
	tables, err := tablesOnDisk(t.Context(), dst)
	require.NoError(t, err)
	require.Len(t, tables, 1, "a refused copy must not add tables")
}

func TestOpenPairRefusesDestinationWithExtraTable(t *testing.T) {
	from, to := t.TempDir(), t.TempDir()
	mdbx.New(dbcfg.ChainDB, log.New()).Path(from).WithTableCfg(func(kv.TableCfg) kv.TableCfg {
		return kv.TableCfg{kv.HeaderNumber: {}}
	}).MustOpen().Close()
	mdbx.New(dbcfg.ChainDB, log.New()).Path(to).WithTableCfg(func(kv.TableCfg) kv.TableCfg {
		return kv.TableCfg{kv.HeaderNumber: {}, kv.Headers: {}}
	}).MustOpen().Close()
	_, _, err := OpenPair(from, to, dbcfg.ChainDB, 0, log.New())
	require.ErrorContains(t, err, "table "+kv.Headers+" in ")
}
