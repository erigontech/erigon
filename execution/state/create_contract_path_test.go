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

package state

import (
	"testing"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/stretchr/testify/require"
)

// CreateContractPath is the signal a contract (not a plain account) was created;
// the apply path consumes it to clear stale storage before re-creation (rw_v3
// DomainDelPrefix, mirroring Writer.CreateContract). This pins the distinct
// write-side signal — contract creation records CreateContractPath, a plain
// account creation does not.
func TestCreateContractPath_ContractOnlySignal(t *testing.T) {
	t.Parallel()
	_, tx, domains := NewTestRwTx(t)
	vm := NewVersionMap(nil)
	ibs := NewWithVersionMap(NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{})), vm)
	ibs.WithTxContext(0, 1)

	contract := getAddress(1)
	require.NoError(t, ibs.CreateAccount(contract, true))
	if _, ok := ibs.writes.GetCreateContract(contract); !ok {
		t.Fatal("contract creation must record CreateContractPath (drives apply-side storage clear)")
	}

	plain := getAddress(2)
	require.NoError(t, ibs.CreateAccount(plain, false))
	if _, ok := ibs.writes.GetCreateContract(plain); ok {
		t.Fatal("non-contract account creation must not set CreateContractPath")
	}
}

// A contract create stamps the authoritative incarnation onto the Address record.
// A fresh account creates at incarnation 1 (prevInc 0 + 1).
func TestCreateStampsIncarnationOnRecord(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	ibs, vm := newNoMaterializeIBS(NewNoopReader())
	defer ibs.Close()
	startNoMaterializeTx(ibs, vm, 0)

	require.NoError(t, ibs.CreateAccount(addr, true))

	vw, ok := ibs.writes.GetAccountValues(addr)
	require.True(t, ok, "contract create writes the Address record")
	require.Equal(t, uint64(1), vw.Val.account.Incarnation, "record carries the authoritative incarnation, not NewAccount's 0")
}

// CreateAccount records its balance read only for conflict detection; Reset
// turns detection back on.
func TestNoConflictDetectionCreateAccountRecordsNoConflictReads(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	ibs, vm := newNoMaterializeIBS(NewNoopReader())
	defer ibs.Close()
	balanceRead := func() bool {
		reads := ibs.Reads()
		_, balance := reads.GetBalance(addr)
		return balance
	}

	startNoMaterializeTx(ibs, vm, 0)
	ibs.SetNoConflictDetection()
	require.NoError(t, ibs.CreateAccount(addr, true))
	require.False(t, balanceRead(), "no conflict detection records no balance read")

	startNoMaterializeTx(ibs, vm, 0)
	require.NoError(t, ibs.CreateAccount(addr, true))
	require.True(t, balanceRead(), "after Reset the balance read is recorded again")
}
