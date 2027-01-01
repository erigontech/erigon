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

package migrations

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/rawdb"
)

// newTestMigrationsDB opens an in-memory migrations-tracking DB for use in tests.
func newTestMigrationsDB(t *testing.T) kv.RwDB {
	t.Helper()
	return mdbxtest.NewTestDB(t, dbcfg.MigrationsDB)
}

func TestApplyWithInit(t *testing.T) {
	require, db := require.New(t), mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	ctx := t.Context()
	migrationsDB := newTestMigrationsDB(t)
	m := []Migration{
		{
			"one",
			func(db kv.RwDB, dirs datadir.Dirs, progress []byte, BeforeCommit Callback, logger log.Logger) (err error) {
				tx, err := db.BeginRw(t.Context())
				if err != nil {
					return err
				}
				defer tx.Rollback()

				if err := BeforeCommit(tx, nil, true); err != nil {
					return err
				}
				return tx.Commit()
			},
		},
		{
			"two",
			func(db kv.RwDB, dirs datadir.Dirs, progress []byte, BeforeCommit Callback, logger log.Logger) (err error) {
				tx, err := db.BeginRw(t.Context())
				if err != nil {
					return err
				}
				defer tx.Rollback()

				if err := BeforeCommit(tx, nil, true); err != nil {
					return err
				}
				return tx.Commit()
			},
		},
	}

	migrator := NewMigrator(dbcfg.ChainDB)
	migrator.Migrations = m
	logger := log.New()
	require.NoError(migrator.Apply(db, migrationsDB, "", "", logger))
	var applied map[string][]byte
	require.NoError(migrationsDB.View(ctx, func(tx kv.Tx) error {
		var err error
		applied, err = AppliedMigrations(tx, false)
		return err
	}))
	_, ok := applied[m[0].Name]
	require.True(ok)
	_, ok = applied[m[1].Name]
	require.True(ok)

	// apply again
	require.NoError(migrator.Apply(db, migrationsDB, "", "", logger))
	var applied2 map[string][]byte
	require.NoError(migrationsDB.View(ctx, func(tx kv.Tx) error {
		var err error
		applied2, err = AppliedMigrations(tx, false)
		return err
	}))
	require.Equal(applied, applied2)
}

func TestApplyWithoutInit(t *testing.T) {
	require, db := require.New(t), mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	ctx := t.Context()
	migrationsDB := newTestMigrationsDB(t)
	m := []Migration{
		{
			"one",
			func(db kv.RwDB, dirs datadir.Dirs, progress []byte, BeforeCommit Callback, logger log.Logger) (err error) {
				t.Fatal("shouldn't been executed")
				return nil
			},
		},
		{
			"two",
			func(db kv.RwDB, dirs datadir.Dirs, progress []byte, BeforeCommit Callback, logger log.Logger) (err error) {
				tx, err := db.BeginRw(t.Context())
				if err != nil {
					return err
				}
				defer tx.Rollback()

				if err := BeforeCommit(tx, nil, true); err != nil {
					return err
				}
				return tx.Commit()
			},
		},
	}
	require.NoError(migrationsDB.Update(ctx, func(tx kv.RwTx) error {
		return tx.Put(kv.Migrations, []byte(m[0].Name), []byte{1})
	}))

	migrator := NewMigrator(dbcfg.ChainDB)
	migrator.Migrations = m
	logger := log.New()
	require.NoError(migrator.Apply(db, migrationsDB, "", "", logger))

	var applied map[string][]byte
	require.NoError(migrationsDB.View(ctx, func(tx kv.Tx) error {
		var err error
		applied, err = AppliedMigrations(tx, false)
		return err
	}))
	require.Len(applied, 2)
	_, ok := applied[m[1].Name]
	require.True(ok)
	_, ok = applied[m[0].Name]
	require.True(ok)

	// apply again
	require.NoError(migrator.Apply(db, migrationsDB, "", "", logger))

	var applied2 map[string][]byte
	require.NoError(migrationsDB.View(ctx, func(tx kv.Tx) error {
		var err error
		applied2, err = AppliedMigrations(tx, false)
		return err
	}))
	require.Equal(applied, applied2)
}

func TestWhenNonFirstMigrationAlreadyApplied(t *testing.T) {
	require, db := require.New(t), mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	ctx := t.Context()
	migrationsDB := newTestMigrationsDB(t)
	m := []Migration{
		{
			"one",
			func(db kv.RwDB, dirs datadir.Dirs, progress []byte, BeforeCommit Callback, logger log.Logger) (err error) {
				tx, err := db.BeginRw(t.Context())
				if err != nil {
					return err
				}
				defer tx.Rollback()

				if err := BeforeCommit(tx, nil, true); err != nil {
					return err
				}
				return tx.Commit()
			},
		},
		{
			"two",
			func(db kv.RwDB, dirs datadir.Dirs, progress []byte, BeforeCommit Callback, logger log.Logger) (err error) {
				t.Fatal("shouldn't been executed")
				return nil
			},
		},
	}
	require.NoError(migrationsDB.Update(ctx, func(tx kv.RwTx) error {
		return tx.Put(kv.Migrations, []byte(m[1].Name), []byte{1}) // apply non-first migration
	}))

	migrator := NewMigrator(dbcfg.ChainDB)
	migrator.Migrations = m
	logger := log.New()
	require.NoError(migrator.Apply(db, migrationsDB, "", "", logger))

	var applied map[string][]byte
	require.NoError(migrationsDB.View(ctx, func(tx kv.Tx) error {
		var err error
		applied, err = AppliedMigrations(tx, false)
		return err
	}))
	require.Len(applied, 2)
	_, ok := applied[m[1].Name]
	require.True(ok)
	_, ok = applied[m[0].Name]
	require.True(ok)

	// apply again
	require.NoError(migrator.Apply(db, migrationsDB, "", "", logger))
	var applied2 map[string][]byte
	require.NoError(migrationsDB.View(ctx, func(tx kv.Tx) error {
		var err error
		applied2, err = AppliedMigrations(tx, false)
		return err
	}))
	require.Equal(applied, applied2)
}

func TestValidation(t *testing.T) {
	require, db := require.New(t), mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	ctx := t.Context()
	migrationsDB := newTestMigrationsDB(t)
	m := []Migration{
		{
			Name: "repeated_name",
			Up: func(db kv.RwDB, dirs datadir.Dirs, progress []byte, BeforeCommit Callback, logger log.Logger) (err error) {
				tx, err := db.BeginRw(t.Context())
				if err != nil {
					return err
				}
				defer tx.Rollback()

				if err := BeforeCommit(tx, nil, true); err != nil {
					return err
				}
				return tx.Commit()
			},
		},
		{
			Name: "repeated_name",
			Up: func(db kv.RwDB, dirs datadir.Dirs, progress []byte, BeforeCommit Callback, logger log.Logger) (err error) {
				tx, err := db.BeginRw(t.Context())
				if err != nil {
					return err
				}
				defer tx.Rollback()

				if err := BeforeCommit(tx, nil, true); err != nil {
					return err
				}
				return tx.Commit()
			},
		},
	}
	migrator := NewMigrator(dbcfg.ChainDB)
	migrator.Migrations = m
	logger := log.New()
	err := migrator.Apply(db, migrationsDB, "", "", logger)
	require.ErrorIs(err, ErrMigrationNonUniqueName)

	var applied map[string][]byte
	require.NoError(migrationsDB.View(ctx, func(tx kv.Tx) error {
		var err error
		applied, err = AppliedMigrations(tx, false)
		require.NoError(err)
		require.Empty(applied)
		return nil
	}))
}

func TestCommitCallRequired(t *testing.T) {
	require, db := require.New(t), mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	ctx := t.Context()
	migrationsDB := newTestMigrationsDB(t)
	m := []Migration{
		{
			Name: "one",
			Up: func(db kv.RwDB, dirs datadir.Dirs, progress []byte, BeforeCommit Callback, logger log.Logger) (err error) {
				// don't call BeforeCommit
				return nil
			},
		},
	}
	migrator := NewMigrator(dbcfg.ChainDB)
	migrator.Migrations = m
	logger := log.New()
	err := migrator.Apply(db, migrationsDB, "", "", logger)
	require.ErrorIs(err, ErrMigrationCommitNotCalled)

	var applied map[string][]byte
	require.NoError(migrationsDB.View(ctx, func(tx kv.Tx) error {
		var err error
		applied, err = AppliedMigrations(tx, false)
		require.NoError(err)
		require.Empty(applied)
		return nil
	}))
}

func TestFailureAfterCommitCallbackNotRecorded(t *testing.T) {
	require, db := require.New(t), mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	migrationsDB := newTestMigrationsDB(t)
	errUp := errors.New("up failed")
	migrator := NewMigrator(dbcfg.ChainDB)
	migrator.Migrations = []Migration{{
		Name: "one",
		Up: func(db kv.RwDB, dirs datadir.Dirs, progress []byte, BeforeCommit Callback, logger log.Logger) (err error) {
			tx, err := db.BeginRw(t.Context())
			if err != nil {
				return err
			}
			defer tx.Rollback()
			if err := BeforeCommit(tx, nil, true); err != nil {
				return err
			}
			return errUp
		},
	}}
	require.ErrorIs(migrator.Apply(db, migrationsDB, "", "", log.New()), errUp)

	require.NoError(migrationsDB.View(t.Context(), func(tx kv.Tx) error {
		applied, err := AppliedMigrations(tx, false)
		require.NoError(err)
		require.Empty(applied)
		return nil
	}))
}

func TestDropCodeCacheTable(t *testing.T) {
	require, db := require.New(t), mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := tx.CreateTable(kv.CodeCacheDeprecated); err != nil {
			return err
		}
		return tx.Put(kv.CodeCacheDeprecated, []byte{1}, []byte{2})
	}))
	noop := func(kv.RwTx, []byte, bool) error { return nil }
	for range 2 {
		require.NoError(dropCodeCacheTable.Up(db, datadir.Dirs{}, nil, noop, log.New()))
		require.NoError(db.Update(t.Context(), func(tx kv.RwTx) error {
			exists, err := tx.ExistsTable(kv.CodeCacheDeprecated)
			require.False(exists)
			return err
		}))
	}
}

func TestTxLookupUpgradeKeepsRows(t *testing.T) {
	const blocks = 20_000
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	hash := func(block uint64) common.Hash { return sha256.Sum256(binary.BigEndian.AppendUint64(nil, block)) }
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for block := range uint64(blocks) {
			h := hash(block)
			v := binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, block), block*10)
			if err := tx.Put(kv.TxLookup, h[:], v); err != nil {
				return err
			}
		}
		return tx.Put(kv.TxLookup, make([]byte, length.Hash), []byte{1}) // not a valid row
	}))
	migrator := &Migrator{Migrations: []Migration{dropCodeCacheTable}}
	migrationsDB := newTestMigrationsDB(t)
	for range 2 { // the second upgrade finds nothing to do
		require.NoError(t, migrator.Apply(db, migrationsDB, t.TempDir(), "", log.New()))
		require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
			rows, err := tx.Count(kv.TxLookup)
			require.NoError(t, err)
			require.EqualValues(t, blocks, rows)
			for block := range uint64(blocks) {
				blockNum, txNum, err := rawdb.ReadTxLookupEntry(tx, hash(block))
				require.NoError(t, err)
				require.NotNil(t, blockNum, "block %d", block)
				require.Equal(t, [2]uint64{block, block * 10}, [2]uint64{*blockNum, *txNum})
			}
			return nil
		}))
	}
}

type failingDB struct {
	kv.RwDB
	table string
}

func (db failingDB) Update(ctx context.Context, f func(tx kv.RwTx) error) error {
	return db.RwDB.Update(ctx, func(tx kv.RwTx) error { return f(failingTx{tx, db.table}) })
}

type failingTx struct {
	kv.RwTx
	table string
}

func (tx failingTx) Put(table string, k, v []byte) error {
	if table == tx.table {
		return errors.New("disk full")
	}
	return tx.RwTx.Put(table, k, v)
}

func (tx failingTx) ClearTable(table string) error {
	if table == tx.table {
		return errors.New("disk full")
	}
	return tx.RwTx.ClearTable(table)
}

func TestFailedApplyKeepsTxLookupAndVersionInSync(t *testing.T) {
	for _, failingTable := range []string{kv.TxLookup, kv.DatabaseInfo} {
		t.Run(failingTable, func(t *testing.T) {
			db, migrationsDB := mdbxtest.NewTestDB(t, dbcfg.ChainDB), newTestMigrationsDB(t)
			migrator := NewMigrator(dbcfg.ChainDB)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				return tx.Put(kv.TxLookup, make([]byte, length.Hash), make([]byte, 16))
			}))
			require.NoError(t, migrationsDB.Update(t.Context(), func(tx kv.RwTx) error {
				for _, m := range migrator.Migrations {
					if err := tx.Put(kv.Migrations, []byte(m.Name), []byte{1}); err != nil {
						return err
					}
				}
				return nil
			}))
			require.ErrorContains(t, migrator.Apply(failingDB{db, failingTable}, migrationsDB, t.TempDir(), "", log.New()), "disk full")
			legacy, err := HasLegacyTxLookup(db)
			require.NoError(t, err)
			require.True(t, legacy)
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				_, _, _, stamped, err := rawdb.ReadDBSchemaVersion(tx)
				require.False(t, stamped)
				return err
			}))
		})
	}
}

func TestVerifyVersionRefusesNewerDB(t *testing.T) {
	cur := &kv.DBSchemaVersion
	for _, newer := range [][2]uint32{{cur.Major, cur.Minor + 1}, {cur.Major + 1, 0}} {
		db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			var v [12]byte
			binary.BigEndian.PutUint32(v[:], newer[0])
			binary.BigEndian.PutUint32(v[4:], newer[1])
			return tx.Put(kv.DatabaseInfo, kv.DBSchemaVersionKey, v[:])
		}))
		err := NewMigrator(dbcfg.ChainDB).VerifyVersion(db, "/data/chaindata")
		require.ErrorContains(t, err, fmt.Sprintf("DB schema %d.%d", newer[0], newer[1]))
		require.ErrorContains(t, err, fmt.Sprintf("supports %d.%d", cur.Major, cur.Minor))
		require.ErrorContains(t, err, "remove /data/chaindata")
	}
}

func TestApplyMovesDomainValsStepToFront(t *testing.T) {
	for _, versioned := range []bool{true, false} { // Erigon 3.8 writes no version to a re-created chaindata
		t.Run(fmt.Sprintf("versioned=%t", versioned), func(t *testing.T) { testApplyMovesDomainValsStepToFront(t, versioned) })
	}
}

func testApplyMovesDomainValsStepToFront(t *testing.T, versioned bool) {
	opts := mdbx.New(dbcfg.ChainDB, log.New()).Path(t.TempDir())
	legacyDB := opts.WithTableCfg(mdbxtest.LegacyDomainVals).MustOpen()
	step := func(s uint64) []byte { return binary.BigEndian.AppendUint64(nil, ^s) }
	row := func(parts ...[]byte) []byte { return bytes.Join(parts, nil) }
	require.NoError(t, legacyDB.Update(t.Context(), func(tx kv.RwTx) error {
		for _, r := range []struct {
			table string
			k, v  []byte
		}{
			{kv.TblAccountVals, []byte("addr-1"), row(step(1), []byte("old"))},
			{kv.TblAccountVals, []byte("addr-1"), row(step(2), []byte("new"))},
			{kv.TblAccountVals, []byte("addr-1"), row(step(2), []byte("unused"))}, // old readers take the first row of a step
			{kv.TblAccountVals, []byte("addr-2"), step(2)},                        // deleted account
			{kv.TblCodeVals, row([]byte("addr-1"), step(2)), []byte("code")},
			{kv.TblCodeVals, row([]byte("addr-2"), step(1)), []byte{}},
			{kv.TblCommitmentBinVals, []byte("branch"), row(step(2), []byte("value"))},
		} {
			if err := tx.Put(r.table, r.k, r.v); err != nil {
				return err
			}
		}
		if !versioned {
			return nil
		}
		v := binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 7), 1)
		return tx.Put(kv.DatabaseInfo, kv.DBSchemaVersionKey, binary.BigEndian.AppendUint32(v, 0))
	}))
	legacyDB.Close()
	db := opts.MustOpen()
	defer func() { db.Close() }()

	migrator := NewMigrator(dbcfg.ChainDB)
	require.ErrorContains(t, migrator.StampVersion(db, ""), "older DB schema")
	dirs := datadir.New(t.TempDir())
	migrationsDB, err := OpenMigrationsDB(dirs.Migrations, log.New())
	require.NoError(t, err)
	defer migrationsDB.Close()
	for range 2 { // the upgrade must run once
		require.NoError(t, migrator.Apply(db, migrationsDB, dirs.DataDir, "", log.New()))
		require.NoError(t, migrator.StampVersion(db, ""))
		got := map[string][]string{}
		require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
			for _, table := range []string{kv.TblAccountVals, kv.TblCodeVals, kv.TblCommitmentBinVals} {
				if err := tx.ForEach(table, nil, func(k, v []byte) error {
					got[table] = append(got[table], fmt.Sprintf("%d %s=%s", ^binary.BigEndian.Uint64(k), k[8:], v))
					return nil
				}); err != nil {
					return err
				}
			}
			return nil
		}))
		require.Equal(t, map[string][]string{
			kv.TblAccountVals:       {"2 addr-1=new", "2 addr-2=", "1 addr-1=old"},
			kv.TblCodeVals:          {"2 addr-1=code", "1 addr-2="},
			kv.TblCommitmentBinVals: {"2 branch=value"},
		}, got)
		db.Close()
		db = opts.MustOpen()
		for _, table := range []string{kv.TblAccountVals, kv.TblStorageVals, kv.TblCommitmentVals, kv.TblCommitmentBinVals, kv.TblReceiptVals} {
			require.Zero(t, db.AllTables()[table].Flags&kv.DupSort, table)
		}
	}
}

func TestVerifyVersionQuotesChaindataInRemoveHint(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		var v [12]byte
		binary.BigEndian.PutUint32(v[:], kv.DBSchemaVersion.Major-1)
		return tx.Put(kv.DatabaseInfo, kv.DBSchemaVersionKey, v[:])
	}))
	err := NewMigrator(dbcfg.ChainDB).VerifyVersion(db, "/data/my node/it's $HOME/chaindata")
	require.ErrorContains(t, err, `rm -rf '/data/my node/it'\''s $HOME/chaindata'`)
	err = NewMigrator(dbcfg.ChainDB).VerifyVersion(db, "")
	require.ErrorContains(t, err, "`rm -rf <chaindata>`")
}

func TestApplyUpgradesDomainValsInDatadirTemp(t *testing.T) {
	defer func(size datasize.ByteSize) { etl.BufferOptimalSize = size }(etl.BufferOptimalSize)
	etl.BufferOptimalSize = datasize.KB // spill to disk
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(t.TempDir()).WithTableCfg(mdbxtest.LegacyDomainVals).MustOpen()
	defer db.Close()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for i := range uint64(1000) {
			if err := tx.Put(kv.TblAccountVals, binary.BigEndian.AppendUint64(nil, i), binary.BigEndian.AppendUint64(nil, ^uint64(1))); err != nil {
				return err
			}
		}
		return nil
	}))
	dirs := datadir.New(t.TempDir())
	migrationsDB, err := OpenMigrationsDB(dirs.Migrations, log.New())
	require.NoError(t, err)
	defer migrationsDB.Close()

	// only <datadir>/temp is cleaned after a kill, so the upgrade must not use the directory of a migration
	migrator := &Migrator{Migrations: []Migration{{Name: "last", Up: func(db kv.RwDB, dirs datadir.Dirs, _ []byte, done Callback, _ log.Logger) error {
		return db.Update(t.Context(), func(tx kv.RwTx) error {
			return errors.Join(dir.RemoveAll(dirs.Tmp), done(tx, nil, true))
		})
	}}}}
	require.NoError(t, migrator.Apply(db, migrationsDB, dirs.DataDir, "", log.New()))
}

func TestDomainValsUpgradeRefusesMixedLayouts(t *testing.T) {
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(t.TempDir()).WithTableCfg(func(cfg kv.TableCfg) kv.TableCfg {
		cfg = mdbxtest.LegacyDomainVals(cfg)
		cfg[kv.TblReceiptVals] = kv.TableCfgItem{}
		return cfg
	}).MustOpen()
	defer db.Close()
	step := binary.BigEndian.AppendUint64(nil, ^uint64(1))
	upgrade := func(tx kv.RwTx) error { return upgradeDomainVals(tx, db.AllTables(), t.TempDir(), log.New()) }
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.TblReceiptVals, append(step, 0), []byte{42})
	}))
	require.ErrorContains(t, db.Update(t.Context(), upgrade), "already has step-first keys")
}

func TestFailedDomainValsUpgradeKeepsOldRows(t *testing.T) {
	opts := mdbx.New(dbcfg.ChainDB, log.New()).Path(t.TempDir())
	db := opts.WithTableCfg(mdbxtest.LegacyDomainVals).MustOpen()
	defer func() { db.Close() }()
	v := binary.BigEndian.AppendUint64(nil, ^uint64(1))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return tx.Put(kv.TblAccountVals, []byte("addr"), v) }))
	failed := errors.New("failed")
	require.ErrorIs(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return errors.Join(upgradeDomainVals(tx, db.AllTables(), t.TempDir(), log.New()), failed)
	}), failed)

	db.Close()
	db = opts.MustOpen()
	require.True(t, kv.HasLegacyDomainVals(db))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		got, err := tx.GetOne(kv.TblAccountVals, []byte("addr"))
		require.Equal(t, v, got)
		return err
	}))
}

func TestStampVersionRefusesAnyLegacyDomainTable(t *testing.T) {
	opts := mdbx.New(dbcfg.ChainDB, log.New()).Path(t.TempDir())
	opts.WithTableCfg(func(c kv.TableCfg) kv.TableCfg {
		c = mdbxtest.LegacyDomainVals(c)
		delete(c, kv.TblAccountVals)
		return c
	}).MustOpen().Close()
	db := opts.MustOpen() // creates the missing table with the new flags
	defer db.Close()
	require.ErrorContains(t, NewMigrator(dbcfg.ChainDB).StampVersion(db, ""), "older DB schema")
}
