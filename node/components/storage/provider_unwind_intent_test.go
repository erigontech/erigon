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

package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// The cut commits the tip and the trim removes the files afterwards, so the
// target has to be in the same tx as the cut: a process that dies between the
// two otherwise leaves files covering a range the DB has disowned, and the
// next start reads them as coverage.
func TestUnwindRecordsItsTargetInTheCutsOwnTx(t *testing.T) {
	t.Parallel()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	p := &Provider{ChainDB: db}

	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	// Fails at the first sub-op that needs a BlockReader, well after the
	// record would be written.
	require.Error(t, p.Unwind(t.Context(), 1000, UnwindOpts{Tx: tx}))

	toBlock, ok, err := kvcfg.UnwindTo(tx)
	require.NoError(t, err)
	require.True(t, ok, "the cut must write its target down before it touches any state")
	require.Equal(t, uint64(1000), toBlock)
}

// The record stands for work the files still owe. Finalize is that work, so it
// is what discharges the record.
func TestFinalizeUnwindClearsTheRecord(t *testing.T) {
	t.Parallel()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tmpDir := t.TempDir()
	p := &Provider{ChainDB: db, snapDir: tmpDir}

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return kvcfg.SetUnwindTo(tx, 1000)
	}))

	stageOneFile(t, p, tmpDir, "accounts.0-128.kv")
	require.NoError(t, p.FinalizeUnwind())

	_, ok, err := readUnwindTo(t, db)
	require.NoError(t, err)
	require.False(t, ok, "finalize did the work the record stood for")
}

// A standing record at startup means the trim never ran. Startup owes it: the
// files past the target come off, and only then is the record discharged.
func TestStartupResumesTheTrimTheRecordNames(t *testing.T) {
	t.Parallel()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tmpDir := t.TempDir()
	inv := snapshot.NewInventory()
	p := &Provider{ChainDB: db, snapDir: tmpDir, Inventory: inv}

	past := "v1.1-001000-001001-headers.seg"
	require.NoError(t, os.WriteFile(filepath.Join(tmpDir, past), []byte("x"), 0o600))
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{Name: past, Local: true, FromBlock: 1000000, ToBlock: 1001000}))

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return kvcfg.SetUnwindTo(tx, 1000)
	}))

	require.NoError(t, p.resumeRecordedUnwind(t.Context()))

	require.NoFileExists(t, filepath.Join(tmpDir, past),
		"a file past the recorded target is what the trim owed")
	_, ok, err := readUnwindTo(t, db)
	require.NoError(t, err)
	require.False(t, ok, "the resume discharges the record it acted on")
}

func readUnwindTo(t *testing.T, db kv.RoDB) (uint64, bool, error) {
	t.Helper()
	var (
		toBlock uint64
		ok      bool
		readErr error
	)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		toBlock, ok, readErr = kvcfg.UnwindTo(tx)
		return nil
	}))
	return toBlock, ok, readErr
}
