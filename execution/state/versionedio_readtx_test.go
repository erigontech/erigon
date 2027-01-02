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
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// A code read from storage keeps pointing into the read tx's pages. After that tx is gone, a prune commit frees the
// pages and a later commit reuses them; the record must still give the code it read.
func TestReadSetStorageCodeAcrossReadTxReuse(t *testing.T) {
	const neighbours = 2000
	ctx := t.Context()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	addrOf := func(i uint32) []byte {
		var a common.Address
		binary.BigEndian.PutUint32(a[:], i)
		return a[:]
	}
	target := addrOf(neighbours / 2)
	code := bytes.Repeat([]byte{0x5b}, 100)

	tx, sd := temporaltest.NewTestTxSD(t, db)
	for i := range uint32(neighbours) {
		v := code
		if !bytes.Equal(addrOf(i), target) {
			v = bytes.Repeat([]byte{byte(i)}, 100)
		}
		require.NoError(t, sd.DomainPut(kv.CodeDomain, tx, addrOf(i), v, 1, nil))
	}
	require.NoError(t, sd.Flush(ctx, tx))
	require.NoError(t, tx.Commit())

	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	stored, _, err := roTx.GetLatest(kv.CodeDomain, target, kv.GetLatestOptions{})
	require.NoError(t, err)
	require.Equal(t, code, stored)
	addr := accounts.InternAddress(common.BytesToAddress(target))
	var reads ReadSet
	reads.SetCode(addr, VersionedRead[accounts.Code]{ReadHeader: ReadHeader{Source: StorageRead}, Val: accounts.NewCode(stored)})
	reads.DropStorageCodeBytes()
	roTx.Rollback()

	pruneTx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer pruneTx.Rollback()
	c, err := pruneTx.RwCursor(kv.TblCodeVals)
	require.NoError(t, err)
	defer c.Close()
	for k, _, err := c.First(); k != nil; k, _, err = c.Next() {
		require.NoError(t, err)
		if !bytes.HasSuffix(k, target) {
			require.NoError(t, c.DeleteCurrent())
		}
	}
	c.Close()
	require.NoError(t, pruneTx.Commit())

	junk := bytes.Repeat([]byte{0xfe}, 100)
	rwTx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	for i := range uint32(neighbours) {
		require.NoError(t, rwTx.Put(kv.TblCodeVals, append(addrOf(neighbours+i), 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe), junk))
	}
	require.NoError(t, rwTx.Commit())

	readTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer readTx.Rollback()
	readSD, err := execctx.NewSharedDomains(ctx, readTx, log.New())
	require.NoError(t, err)
	defer readSD.Close()
	stateReader := NewReaderV3(readSD.AsStateGetter(readTx, execctxapi.StateGetterOptions{}))
	got, err := NewVersionedStateReader(0, reads, nil, stateReader).ReadAccountCode(addr)
	require.NoError(t, err)
	require.Equal(t, code, got)
}
