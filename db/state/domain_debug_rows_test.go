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

package state

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDebugDBRowsSeesEveryStepAKeyWasWrittenIn(t *testing.T) {
	t.Parallel()
	const stepSize = 16
	db, d := testDbAndDomain(t)
	rwTx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()

	dt := d.beginForTests()
	defer dt.Close()
	writer := dt.NewWriter(db)
	defer writer.Close()

	key := []byte("a key written three times")
	require.NoError(t, writer.PutWithPrev(key, []byte("in step 0"), 1, nil))
	require.NoError(t, writer.PutWithPrev(key, []byte("in step 1"), stepSize+1, []byte("in step 0")))
	require.NoError(t, writer.PutWithPrev(key, []byte{}, 3*stepSize+1, []byte("in step 1")))
	require.NoError(t, writer.Flush(t.Context(), rwTx))

	rows, err := dt.DebugDBRows(rwTx, key)
	require.NoError(t, err)
	require.Equal(t, []DomainDBRow{
		{Step: 3, Value: []byte{}},
		{Step: 1, Value: []byte("in step 1")},
		{Step: 0, Value: []byte("in step 0")},
	}, rows, "newest step first, and a delete marker is a row like any other")
}

func TestDebugDBRowsReturnsNothingForAKeyTheTableNeverHeld(t *testing.T) {
	t.Parallel()
	db, d := testDbAndDomain(t)
	rwTx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()

	dt := d.beginForTests()
	defer dt.Close()
	writer := dt.NewWriter(db)
	defer writer.Close()
	require.NoError(t, writer.PutWithPrev([]byte("another key"), []byte("a value"), 1, nil))
	require.NoError(t, writer.Flush(t.Context(), rwTx))

	rows, err := dt.DebugDBRows(rwTx, []byte("a key written nowhere"))
	require.NoError(t, err)
	require.Empty(t, rows)
}
