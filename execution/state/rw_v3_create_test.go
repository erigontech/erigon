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

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type accountReadCounter struct {
	kv.TemporalTx
	account []byte
	reads   int
}

func (c *accountReadCounter) GetLatest(name kv.Domain, k []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if name != kv.AccountsDomain {
		return c.TemporalTx.GetLatest(name, k, opts)
	}
	c.reads++
	return c.account, 0, nil
}

// applyCreate applies a contract creation over the given committed account record and returns
// how many account reads it made and the prev value its changeset records for the account.
func applyCreate(t *testing.T, committed []byte) (reads int, prev []byte) {
	t.Helper()
	_, tx, domains := NewTestRwTx(t)
	changes := &changeset.StateChangeSet{}
	domains.SetChangesetAccumulator(changes)
	addr := accounts.InternAddress(common.HexToAddress("0xc1"))
	writes := &WriteSet{}
	writes.SetCreateContract(addr, &VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: CreateContractPath}, Val: true})
	writes.SetNonce(addr, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: NoncePath}, Val: 1})
	writes.SetBalance(addr, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath}, Val: *uint256.NewInt(7)})
	roTx := &accountReadCounter{TemporalTx: tx, account: committed}
	require.NoError(t, ApplyWrites(writes, domains, roTx, 1, 1, false))
	diff := changes.Diffs[kv.AccountsDomain].GetDiffSet()
	require.Len(t, diff, 1)
	return roTx.reads, diff[0].Value
}

func TestApplyWritesCreateAtAbsentAddressReadsOnce(t *testing.T) {
	reads, prev := applyCreate(t, nil)
	require.Equal(t, 1, reads)
	require.Empty(t, prev)
}

func TestApplyWritesCreateOverExistingAccountKeepsItAsPrev(t *testing.T) {
	acc := accounts.NewAccount()
	acc.Balance = *uint256.NewInt(3)
	record := accounts.SerialiseV3(&acc)
	reads, prev := applyCreate(t, record)
	require.Equal(t, 1, reads)
	require.Equal(t, record, prev, "an unwind of the creation restores this record")
}
