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

package commitmentdb_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	v3 "github.com/erigontech/erigon/execution/commitment/v3"
)

const boundedReaderStepSize = 16

type stepRow struct {
	step    kv.Step
	value   []byte
	deleted bool
}

// commitmentRowsAtSteps writes one commitment row per step, each in its own
// committed batch so the values table ends up with a row per step rather than
// one row holding the newest write.
func commitmentRowsAtSteps(t *testing.T, key []byte, rows ...stepRow) kv.TemporalRwDB {
	t.Helper()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()),
		temporaltest.WithStepSize(boundedReaderStepSize))
	for i, row := range rows {
		txNum := row.step.LastTxNum(boundedReaderStepSize)
		func() {
			tx, err := db.BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			require.NoError(t, rawdbv3.TxNums.Append(tx, uint64(i+1), txNum))
			domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithParaTrieDB(db))
			require.NoError(t, err)
			defer domains.Close()
			if row.deleted {
				require.NoError(t, domains.DomainDel(kv.CommitmentDomain, tx, key, txNum, nil))
			} else {
				require.NoError(t, domains.DomainPut(kv.CommitmentDomain, tx, key, row.value, txNum, nil))
			}
			require.NoError(t, domains.Flush(t.Context(), tx))
			require.NoError(t, tx.Commit())
		}()
	}
	return db
}

func readBounded(t *testing.T, db kv.TemporalRwDB, key []byte, maxStep kv.Step) ([]byte, kv.Step) {
	t.Helper()
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	enc, step, err := commitmentdb.NewStepBoundedStateReader(tx, maxStep, uint64(maxStep)*boundedReaderStepSize).
		Read(kv.CommitmentDomain, key, boundedReaderStepSize)
	require.NoError(t, err)
	return enc, step
}

func boundedReaderKey(t *testing.T) []byte {
	t.Helper()
	var addrHash [32]byte
	addrHash[0] = 0x41
	return v3.StorageNodeKey(addrHash, []byte{0xa, 0x6}, nil)
}

// The anchor wipes the whole boundary step and refills it from this read, so
// the read has to answer from the row that wipe uncovers. Reading the files
// alone answers a record the boundary step was shadowing — or, here, nothing
// at all — and a refill measured against that drops the write as a no-op.
func TestStepBoundedReaderAnswersTheRowBelowTheWipedStep(t *testing.T) {
	t.Parallel()
	key := boundedReaderKey(t)
	below := []byte("the row the wipe uncovers")
	db := commitmentRowsAtSteps(t, key,
		stepRow{step: 1, value: below},
		stepRow{step: 2, value: []byte("the boundary step, about to be wiped")},
	)
	enc, step := readBounded(t, db, key, 2)
	require.Equal(t, below, enc)
	require.Equal(t, kv.Step(1), step)
}

// A tombstone below the boundary is the case that broke a parent's claim: the
// refill must see the delete, not fall past it.
func TestStepBoundedReaderAnswersATombstoneBelowTheWipedStep(t *testing.T) {
	t.Parallel()
	key := boundedReaderKey(t)
	db := commitmentRowsAtSteps(t, key,
		stepRow{step: 0, value: []byte("a record two steps down")},
		stepRow{step: 1, deleted: true},
		stepRow{step: 2, value: []byte("the boundary step, about to be wiped")},
	)
	enc, step := readBounded(t, db, key, 2)
	require.Empty(t, enc)
	require.Equal(t, kv.Step(1), step)
}

// The boundary step's own rows are the stale shadow the recompute exists to
// replace, so the bound must exclude them even though a file ending at that
// step is a valid baseline.
func TestStepBoundedReaderIgnoresTheStepItIsAbout(t *testing.T) {
	t.Parallel()
	key := boundedReaderKey(t)
	db := commitmentRowsAtSteps(t, key,
		stepRow{step: 2, value: []byte("the boundary step, about to be wiped")},
	)
	enc, _ := readBounded(t, db, key, 2)
	require.Nil(t, enc)
}
