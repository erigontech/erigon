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

package execmodule

import (
	"bytes"
	"context"
	"testing"
	"time"

	mapset "github.com/deckarep/golang-set/v2"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

type warmupStorageReadDB struct {
	kv.TemporalRwDB
	keys chan []byte
}

func (db warmupStorageReadDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	return db.wrap(db.TemporalRwDB.BeginTemporalRo(ctx))
}

func (db warmupStorageReadDB) wrap(tx kv.TemporalTx, err error) (kv.TemporalTx, error) {
	if err != nil {
		return nil, err
	}
	return warmupStorageReadTx{TemporalTx: tx, keys: db.keys}, nil
}

type warmupStorageReadTx struct {
	kv.TemporalTx
	keys chan []byte
}

func (tx warmupStorageReadTx) GetLatest(domain kv.Domain, key []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if domain == kv.StorageDomain {
		tx.keys <- bytes.Clone(key)
	}
	return tx.TemporalTx.GetLatest(domain, key, opts)
}

func TestMempoolWarmupReadsStorageAtNextAmsterdamSlot(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	config := chain.AllProtocolChanges
	head := &types.Header{
		Number: *uint256.NewInt(5), GasLimit: 1_000_000, BaseFee: uint256.NewInt(1),
		SlotNumber: common.NewUint64(19), Time: 19 * config.SecondsPerSlot(),
	}
	from, to := common.Address{18: 1}, common.Address{18: 2}
	code := []byte{byte(vm.SLOTNUM), byte(vm.SLOAD), byte(vm.STOP)}
	sender := accounts.SerialiseV3(&accounts.Account{Balance: *uint256.NewInt(1_000_000)})
	contract := accounts.SerialiseV3(&accounts.Account{CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash(code))})
	tx, domains := temporaltest.NewTestTxSD(t, db)
	domains.SetTxNum(10)
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, tx, from[:], sender, 10, nil))
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, tx, to[:], contract, 10, nil))
	require.NoError(t, domains.DomainPut(kv.CodeDomain, tx, to[:], code, 10, nil))
	rawdb.WriteHeadBlockHash(tx, head.Hash())
	require.NoError(t, stages.SaveStageProgress(tx, stages.Execution, head.Number.Uint64()))
	require.NoError(t, domains.Commit(t.Context(), tx))

	txn := types.NewTransaction(0, to, new(uint256.Int), 60_000, uint256.NewInt(2), nil)
	txn.SetSender(accounts.InternAddress(from))
	module := newMempoolWarmupTestModule(t.Context(), func(_ context.Context, _ common.Hash, _, _ uint64, _ int, seen mapset.Set[[32]byte]) (types.Transactions, error) {
		if seen.Contains(txn.Hash()) {
			return nil, nil
		}
		return types.Transactions{txn}, nil
	})
	keys := make(chan []byte, 2)
	module.config = config
	module.db = warmupStorageReadDB{TemporalRwDB: db, keys: keys}
	t.Cleanup(module.resetMempoolWarmup)
	module.prepareMempoolWarmup()(head)

	select {
	case key := <-keys:
		var slot common.Hash
		slot[len(slot)-1] = 20
		want := append(bytes.Clone(to[:]), slot[:]...)
		require.Equal(t, want, key, "SLOTNUM should resolve to the predicted child slot")
	case <-time.After(time.Second):
		t.Fatal("warmup did not read contract storage")
	}
}
