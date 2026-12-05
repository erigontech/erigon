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
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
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

func TestVerifyVersionRefusesLegacyDomainVals(t *testing.T) {
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(t.TempDir()).WithTableCfg(mdbxtest.LegacyDomainVals).MustOpen()
	defer db.Close()
	require.ErrorContains(t, NewMigrator(dbcfg.ChainDB).VerifyVersion(db, ""), "older DB schema")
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
