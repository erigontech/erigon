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

package integrity_test

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	v3 "github.com/erigontech/erigon/execution/commitment/v3"
)

func masks(child, leaf uint16) []byte {
	record := binary.BigEndian.AppendUint16([]byte{0x00}, child)
	return binary.BigEndian.AppendUint16(record, leaf)
}

func maskOf(nibs []int) uint16 {
	var mask uint16
	for _, nib := range nibs {
		mask |= uint16(1) << nib
	}
	return mask
}

// branchRecord claims one child record per nibble, with no leaves and no
// extensions.
func branchRecord(t *testing.T, depth int, nibs ...int) []byte {
	t.Helper()
	record := append(masks(maskOf(nibs), 0), make([]byte, 32*len(nibs))...)
	require.NoError(t, v3.Validate(record, depth))
	return record
}

// leafRecord holds each nibble's value inside itself, so it claims nothing.
func leafRecord(t *testing.T, depth int, nibs ...int) []byte {
	t.Helper()
	mask := maskOf(nibs)
	record := masks(mask, mask)
	for range nibs {
		record = append(record, make([]byte, v3.PackedLen(64-depth-1))...)
		record = append(record, 1, 0xff)
	}
	require.NoError(t, v3.Validate(record, depth))
	return record
}

type commitmentEntry struct {
	path    []byte
	value   []byte
	deleted bool
}

func deletedAfter(path []byte, value []byte) []commitmentEntry {
	return []commitmentEntry{{path: path, value: value}, {path: path, deleted: true}}
}

func storeCommitment(t *testing.T, entries ...commitmentEntry) kv.TemporalRwDB {
	t.Helper()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(t, err)
	defer domains.Close()
	var addrHash [32]byte
	addrHash[0] = 0x9e
	for i, e := range entries {
		key := v3.StorageNodeKey(addrHash, e.path, nil)
		txNum := uint64(i + 1)
		if e.deleted {
			require.NoError(t, domains.DomainDel(kv.CommitmentDomain, tx, key, txNum, nil))
			continue
		}
		require.NoError(t, domains.DomainPut(kv.CommitmentDomain, tx, key, e.value, txNum, nil))
	}
	require.NoError(t, domains.Flush(t.Context(), tx))
	require.NoError(t, tx.Commit())
	return db
}

func TestCommitmentClaimsPassesWhenEveryClaimedChildIsARecord(t *testing.T) {
	t.Parallel()
	db := storeCommitment(t,
		commitmentEntry{path: nil, value: branchRecord(t, 0, 1, 2)},
		commitmentEntry{path: []byte{1}, value: leafRecord(t, 1, 3, 4)},
		commitmentEntry{path: []byte{2}, value: leafRecord(t, 1, 5, 6)},
	)
	require.NoError(t, integrity.CheckCommitmentClaims(t.Context(), db, true, log.New()))
}

func TestCommitmentClaimsReportsAChildTheStoreDeleted(t *testing.T) {
	t.Parallel()
	entries := []commitmentEntry{
		{path: nil, value: branchRecord(t, 0, 1, 2)},
		{path: []byte{1}, value: leafRecord(t, 1, 3, 4)},
	}
	entries = append(entries, deletedAfter([]byte{2}, leafRecord(t, 1, 5, 6))...)
	err := integrity.CheckCommitmentClaims(t.Context(), storeCommitment(t, entries...), true, log.New())
	require.ErrorIs(t, err, integrity.ErrIntegrity)
	require.ErrorContains(t, err, "claims nibble 2")
	require.ErrorContains(t, err, "is tombstone")
}

func TestCommitmentClaimsReportsAChildNoLayerHolds(t *testing.T) {
	t.Parallel()
	db := storeCommitment(t,
		commitmentEntry{path: nil, value: branchRecord(t, 0, 1, 2)},
		commitmentEntry{path: []byte{1}, value: leafRecord(t, 1, 3, 4)},
	)
	err := integrity.CheckCommitmentClaims(t.Context(), db, true, log.New())
	require.ErrorIs(t, err, integrity.ErrIntegrity)
	require.ErrorContains(t, err, "claims nibble 2")
	require.ErrorContains(t, err, "is nothing")
}

func TestCommitmentClaimsIsOneOfTheChecksARunCanName(t *testing.T) {
	t.Parallel()
	require.Contains(t, integrity.AllChecks, integrity.CommitmentClaims)
}

func TestCommitmentClaimsPassesOnAnEmptyDatadir(t *testing.T) {
	t.Parallel()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	require.NoError(t, integrity.CheckCommitmentClaims(t.Context(), db, true, log.New()))
}
