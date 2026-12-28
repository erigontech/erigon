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
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	kv2 "github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/rawdb"
)

// migrations apply sequentially in order of this array, skips applied migrations
// it allows - don't worry about merge conflicts and use switch branches
// see also dbutils.Migrations - it stores context in which each transaction was exectured - useful for bug-reports
//
// Idempotency is expected
// Best practices to achieve Idempotency:
//   - in dbutils/bucket.go add suffix for existing bucket variable, create new bucket with same variable name.
//     Example:
//   - SyncStageProgress = []byte("SSP1")
//   - SyncStageProgressOld1 = []byte("SSP1")
//   - SyncStageProgress = []byte("SSP2")
//   - in the beginning of migration: check that old bucket exists, clear new bucket
//   - in the end:drop old bucket (not in defer!).
//   - if you need migrate multiple buckets - create separate migration for each bucket
//   - write test - and check that it's safe to apply same migration twice
var migrations = map[kv.Label][]Migration{
	dbcfg.ChainDB: {
		dbSchemaVersion5,
		ResetStageTxnLookup,
		dbSchemaVersion6,
		dbSchemaVersion7,
		dropLegacyE2Tables,
		createPtcWindowEpochTable,
		createExecutionPayloadEnvelopeSignaturesTable,
		dropCodeCacheTable,
		createPQRegistrationsTable,
	},
	dbcfg.TxPoolDB: {},
	dbcfg.SentryDB: {},
}

type (
	Callback  func(tx kv.RwTx, progress []byte, isDone bool) error
	Migration struct {
		Name string
		Up   func(db kv.RwDB, dirs datadir.Dirs, progress []byte, BeforeCommit Callback, logger log.Logger) error
	}
)

var (
	ErrMigrationNonUniqueName   = errors.New("please provide unique migration name")
	ErrMigrationCommitNotCalled = errors.New("migration before-commit function was not called")
	ErrMigrationETLFilesDeleted = errors.New(
		"db migration progress was interrupted after extraction step and ETL files was deleted, please contact development team for help or re-sync from scratch",
	)
)

// OpenMigrationsDB opens (or creates) the dedicated migrations-tracking database at the given
// directory. Only the kv.Migrations table is opened; all other tables are excluded. The DB
// survives deletion of any other sub-database (e.g. chaindata) so migration state persists
// across datadir clean-ups.
//
// MapSize is capped at 1 GB: the DB only tracks migration names (kilobytes
// even with thousands of migrations) and the default 2 TB MDBX reservation
// would otherwise consume process address space at a rate that limits how
// many engine-api testers can coexist in one process.
func OpenMigrationsDB(migrationsDir string, logger log.Logger) (kv.RwDB, error) {
	dir.MustExist(migrationsDir)
	return kv2.New(dbcfg.MigrationsDB, logger).
		Path(migrationsDir).
		MapSize(1 * datasize.GB).
		Open(context.Background())
}

func NewMigrator(label kv.Label) *Migrator {
	return &Migrator{
		Migrations: migrations[label],
	}
}

type Migrator struct {
	Migrations []Migration
}

// AppliedMigrations returns the set of migration names that have already been recorded as
// complete. tx must be a read transaction on the migrations-tracking DB (opened via
// OpenMigrationsDB), NOT on the target database.
func AppliedMigrations(tx kv.Tx, withPayload bool) (map[string][]byte, error) {
	applied := map[string][]byte{}
	err := tx.ForEach(kv.Migrations, nil, func(k []byte, v []byte) error {
		if bytes.HasPrefix(k, []byte("_progress_")) {
			return nil
		}
		if withPayload {
			applied[string(bytes.Clone(k))] = bytes.Clone(v)
		} else {
			applied[string(bytes.Clone(k))] = []byte{}
		}
		return nil
	})
	return applied, err
}

// HasPendingMigrations reports whether any registered migrations have not yet been applied.
// migrationsDB must be the database returned by OpenMigrationsDB.
func (m *Migrator) HasPendingMigrations(migrationsDB kv.RwDB) (bool, error) {
	var has bool
	if err := migrationsDB.View(context.Background(), func(tx kv.Tx) error {
		pending, err := m.PendingMigrations(tx)
		if err != nil {
			return err
		}
		has = len(pending) > 0
		return nil
	}); err != nil {
		return false, err
	}
	return has, nil
}

// PendingMigrations returns the subset of registered migrations that have not yet been applied.
// tx must be a read transaction on the migrations-tracking DB.
func (m *Migrator) PendingMigrations(tx kv.Tx) ([]Migration, error) {
	applied, err := AppliedMigrations(tx, false)
	if err != nil {
		return nil, err
	}

	counter := 0
	for i := range m.Migrations {
		v := m.Migrations[i]
		if _, ok := applied[v.Name]; ok {
			continue
		}
		counter++
	}

	pending := make([]Migration, 0, counter)
	for i := range m.Migrations {
		v := m.Migrations[i]
		if _, ok := applied[v.Name]; ok {
			continue
		}
		pending = append(pending, v)
	}
	return pending, nil
}

func (m *Migrator) VerifyVersion(db kv.RwDB, chaindata string) error {
	removeTarget := "<chaindata>"
	if chaindata != "" {
		removeTarget = dir.ShellQuote(chaindata)
	}
	if err := db.View(context.Background(), func(tx kv.Tx) error {
		major, minor, _, ok, err := rawdb.ReadDBSchemaVersion(tx)
		if err != nil {
			return fmt.Errorf("reading DB schema version: %w", err)
		}
		if ok {
			switch {
			case major > kv.DBSchemaVersion.Major || major == kv.DBSchemaVersion.Major && minor > kv.DBSchemaVersion.Minor:
				return fmt.Errorf("%s was written by a newer Erigon (DB schema %d.%d), this Erigon supports %d.%d: run the newer Erigon, or remove %s to rebuild it from snapshots",
					chaindata, major, minor, kv.DBSchemaVersion.Major, kv.DBSchemaVersion.Minor, chaindata)
			case major < kv.DBSchemaVersion.Major:
				return fmt.Errorf(
					"cannot switch major DB version, db: %d, erigon: %d, try `rm -rf %s` if you are sure that you are running right version of erigon on right datadir",
					major, kv.DBSchemaVersion.Major, removeTarget,
				)
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("migrator.VerifyVersion: %w", err)
	}

	return nil
}

// NeedsUpgrade reports whether db has an older schema, so Apply must run with exclusive access:
// an older rpcdaemon that has db open checks the version only at startup.
func NeedsUpgrade(db kv.RoDB) (bool, error) {
	if kv.HasLegacyDomainVals(db) {
		return true, nil
	}
	var older bool
	if err := db.View(context.Background(), func(tx kv.Tx) error {
		major, minor, _, ok, err := rawdb.ReadDBSchemaVersion(tx)
		older = ok && (major < kv.DBSchemaVersion.Major || major == kv.DBSchemaVersion.Major && minor < kv.DBSchemaVersion.Minor)
		return err
	}); err != nil || older {
		return older, err
	}
	return HasLegacyTxLookup(db)
}

// StampVersion refuses a DB from a newer schema or one that Apply must convert, then marks it with this binary's schema.
// It runs on every open: applied migrations are recorded outside chaindata, so a re-created chaindata has no pending ones.
func (m *Migrator) StampVersion(db kv.RwDB, chaindata string) error {
	if err := m.VerifyVersion(db, chaindata); err != nil {
		return err
	}
	if kv.HasLegacyDomainVals(db) {
		return fmt.Errorf("%s has domain values of an older DB schema", chaindata)
	}
	return db.Update(context.Background(), rawdb.WriteDBSchemaVersion)
}

// ExclusiveOpts are the options to open a DB with before Apply. A write that does not fit on the disk
// must fail the commit: with a write map or a deferred sync it can get lost after a successful commit.
func ExclusiveOpts(opts kv2.MdbxOpts) kv2.MdbxOpts {
	return opts.Exclusive(true).WriteMap(false).Durable()
}

// Apply runs all pending migrations in order.
//
//   - db is the target database being migrated (e.g. chaindata).
//   - migrationsDB is the dedicated migrations-tracking database (opened via OpenMigrationsDB).
//     Applied-migration records are written here, so they survive deletion of the target DB.
//   - dataDir is the root data directory (used to set up per-migration temp dirs).
//   - chaindata is the path to the target DB directory (used only in error messages).
func (m *Migrator) Apply(db kv.RwDB, migrationsDB kv.RwDB, dataDir, chaindata string, logger log.Logger) error {
	if len(m.Migrations) == 0 {
		return nil
	}
	dirs := datadir.New(dataDir)

	var applied map[string][]byte
	if err := migrationsDB.View(context.Background(), func(tx kv.Tx) error {
		var err error
		applied, err = AppliedMigrations(tx, false)
		if err != nil {
			return fmt.Errorf("reading applied migrations: %w", err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := m.VerifyVersion(db, chaindata); err != nil {
		return fmt.Errorf("migrator.Apply: %w", err)
	}

	// migration names must be unique, protection against people's mistake
	uniqueNameCheck := map[string]bool{}
	for i := range m.Migrations {
		_, ok := uniqueNameCheck[m.Migrations[i].Name]
		if ok {
			return fmt.Errorf("%w, duplicate: %s", ErrMigrationNonUniqueName, m.Migrations[i].Name)
		}
		uniqueNameCheck[m.Migrations[i].Name] = true
	}

	for i := range m.Migrations {
		v := m.Migrations[i]
		if _, ok := applied[v.Name]; ok {
			continue
		}

		callbackCalled := false // commit function must be called if no error, protection against people's mistake
		var stagesProgress []byte

		logger.Info("Apply migration", "name", v.Name)
		var progress []byte
		if err := migrationsDB.View(context.Background(), func(tx kv.Tx) (err error) {
			progress, err = tx.GetOne(kv.Migrations, []byte("_progress_"+v.Name))
			return err
		}); err != nil {
			return fmt.Errorf("migrator.Apply: %w", err)
		}

		// Each migration gets its own sub-directory inside dirs.Migrations for ETL temp files.
		migrationDirs := dirs
		migrationDirs.Tmp = filepath.Join(dirs.Migrations, v.Name)
		dir.MustExist(migrationDirs.Tmp)
		if err := v.Up(db, migrationDirs, progress, func(tx kv.RwTx, key []byte, isDone bool) error {
			if !isDone {
				if key != nil {
					// Persist resumable progress in the migrations DB.
					if err := migrationsDB.Update(context.Background(), func(migTx kv.RwTx) error {
						return migTx.Put(kv.Migrations, []byte("_progress_"+v.Name), key)
					}); err != nil {
						return err
					}
				}
				return nil
			}
			callbackCalled = true

			// Capture the target DB's stage state for bug-report context.
			var err error
			stagesProgress, err = json.Marshal(tx)
			return err
		}, logger); err != nil {
			return fmt.Errorf("migrator.Apply.Up: %s, %w", v.Name, err)
		}

		if !callbackCalled {
			return fmt.Errorf("%w: %s", ErrMigrationCommitNotCalled, v.Name)
		}
		// Recorded only after Up committed: the migrations DB is a separate env.
		if err := migrationsDB.Update(context.Background(), func(migTx kv.RwTx) error {
			if err := migTx.Put(kv.Migrations, []byte(v.Name), stagesProgress); err != nil {
				return err
			}
			return migTx.Delete(kv.Migrations, []byte("_progress_"+v.Name))
		}); err != nil {
			return fmt.Errorf("migrator.Apply: %s, %w", v.Name, err)
		}
		logger.Info("Applied migration", "name", v.Name)
	}
	legacyTxLookup, err := HasLegacyTxLookup(db)
	if err != nil {
		return fmt.Errorf("migrator.Apply: %w", err)
	}
	if err := db.Update(context.Background(), func(tx kv.RwTx) error {
		if kv.HasLegacyDomainVals(db) {
			if err := upgradeDomainVals(tx, db.AllTables(), dirs.Tmp, logger); err != nil {
				return err
			}
		}
		if legacyTxLookup {
			if err := upgradeTxLookup(tx, dirs.Tmp, logger); err != nil {
				return err
			}
		}
		return rawdb.WriteDBSchemaVersion(tx)
	}); err != nil {
		return fmt.Errorf("migrator.Apply: %w", err)
	}
	logger.Info(
		"Updated DB schema to",
		"version",
		fmt.Sprintf(
			"%d.%d.%d",
			kv.DBSchemaVersion.Major,
			kv.DBSchemaVersion.Minor,
			kv.DBSchemaVersion.Patch,
		),
	)
	return nil
}
