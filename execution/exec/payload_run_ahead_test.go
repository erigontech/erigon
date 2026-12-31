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

package exec

import (
	"context"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/cache"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

const runAheadItems = 64

type runAheadContract struct {
	addr  common.Address
	code  []byte
	slots [][]byte
}

func runAheadClone(i int) common.Address { return common.Address{17: 1, 19: byte(i)} }

func requireSlot(p *program.Program) *program.Program {
	return p.Op(vm.SLOAD, vm.ISZERO, vm.ISZERO).AssertEq(1)
}

func countDown(body func(p *program.Program)) []byte {
	p, loop := program.New().Push(runAheadItems).Jumpdest()
	body(p)
	return p.Push(1).Op(vm.SWAP1, vm.SUB, vm.DUP1).Push(loop).Op(vm.JUMPI, vm.STOP).Bytes()
}

func slotLoopContracts() []runAheadContract {
	contract := runAheadContract{addr: mempoolWarmupTo, code: countDown(func(p *program.Program) { requireSlot(p.Op(vm.DUP1)) })}
	for i := range runAheadItems {
		contract.slots = append(contract.slots, mempoolWarmupSlot(byte(i+1)))
	}
	return []runAheadContract{contract}
}

func indexedSlotContracts() []runAheadContract {
	contract := runAheadContract{addr: mempoolWarmupTo, code: countDown(func(p *program.Program) {
		requireSlot(p.Op(vm.DUP1, vm.SLOAD))
	})}
	for i := range runAheadItems {
		contract.slots = append(contract.slots, mempoolWarmupSlot(byte(i+1)))
	}
	for i := range runAheadItems {
		slot := mempoolWarmupSlot(byte(i + 1))
		slot[30] = 1
		contract.slots = append(contract.slots, slot)
	}
	return []runAheadContract{contract}
}

func cloneLoopContracts() []runAheadContract {
	base := runAheadClone(0)
	contracts := []runAheadContract{{addr: mempoolWarmupTo, code: countDown(func(p *program.Program) {
		p.Op(vm.PUSH0, vm.PUSH0, vm.PUSH0, vm.PUSH0, vm.PUSH0, vm.DUP6).Push(base).Op(vm.ADD, vm.GAS, vm.CALL).AssertEq(1)
	})}}
	clone := requireSlot(program.New().Push0()).Op(vm.STOP).Bytes()
	for i := range runAheadItems {
		contracts = append(contracts, runAheadContract{addr: runAheadClone(i + 1), code: clone, slots: [][]byte{mempoolWarmupSlot(0)}})
	}
	return contracts
}

func runAheadStored(contracts []runAheadContract) (accountKeys []string, slots map[string][]byte) {
	slots = map[string][]byte{}
	for i, contract := range contracts {
		accountKeys = append(accountKeys, string(contract.addr[:]))
		for j, slot := range contract.slots {
			slots[string(append(contract.addr[:], slot...))] = []byte{byte(i + 1), byte(j + 1)}
		}
	}
	return accountKeys, slots
}

func newRunAheadDB(t *testing.T, contracts []runAheadContract) (kv.TemporalRoDB, *BlockReadAheader, *cache.StateCache) {
	t.Helper()
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	stateCache := newTestStateCache()
	t.Cleanup(stateCache.Close)
	rwTx, domains := temporaltest.NewTestTxSD(t, db)
	domains.BindStateCache(stateCache)
	domains.SetTxNum(10)
	sender := accounts.SerialiseV3(&accounts.Account{Balance: *uint256.NewInt(1_000_000_000_000_000)})
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, mempoolWarmupFrom[:], sender, 10, nil))
	for _, contract := range contracts {
		account := accounts.SerialiseV3(&accounts.Account{CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash(contract.code))})
		require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, contract.addr[:], account, 10, nil))
		require.NoError(t, domains.DomainPut(kv.CodeDomain, rwTx, contract.addr[:], contract.code, 10, nil))
	}
	_, slots := runAheadStored(contracts)
	for key, value := range slots {
		require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, []byte(key), value, 10, nil))
	}
	require.NoError(t, domains.Commit(t.Context(), rwTx))
	stateCache.Applier().Clear()
	bra := NewBlockReadAheader()
	bra.SetStateCache(stateCache)
	bra.SetRunAhead(nil, chain.TestChainOsakaConfig, nil)
	return db, bra, stateCache
}

func runAheadPayload(gas uint64) (*types.Header, *types.Body) {
	header := mempoolWarmupChild(&types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000})
	header.BaseFee, header.ExcessBlobGas = uint256.NewInt(1), new(uint64)
	txn := types.NewTransaction(0, mempoolWarmupTo, new(uint256.Int), gas, uint256.NewInt(1), nil)
	txn.SetSender(accounts.InternAddress(mempoolWarmupFrom))
	return header, &types.Body{Transactions: types.Transactions{txn}}
}

func warmPayload(t *testing.T, db kv.TemporalRoDB, bra *BlockReadAheader, gas uint64) {
	t.Helper()
	header, body := runAheadPayload(gas)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		bra.AddHeaderAndBody(t.Context(), db, tx, header, body)
		return nil
	}))
	waitCtx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	bra.WaitForWarmup(waitCtx)
	require.NoError(t, waitCtx.Err(), "the warmup must end")
}

func TestRunAheadFindsColdKeysInOneRound(t *testing.T) {
	for _, tc := range []struct {
		name      string
		contracts []runAheadContract
		accounts  int
		slots     int
	}{
		{"slots of one loop", slotLoopContracts(), 0, runAheadItems - 1},
		{"slots named by slots", indexedSlotContracts(), 0, runAheadItems - 1},
		{"calls to clones", cloneLoopContracts(), runAheadItems + 3 - runAheadAccountReads, runAheadItems - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, bra, _ := newRunAheadDB(t, tc.contracts)
			header, body := runAheadPayload(10_000_000)
			queue := make(chan runAheadKey, runAheadQueue)
			asked := map[kv.Domain]int{}
			done := make(chan struct{})
			go func() {
				defer close(done)
				for k := range queue {
					asked[k.domain]++
					k.loads.Done()
				}
			}()
			codeReads := 0
			tracked := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.CodeDomain, onRead: func([]byte, kv.GetLatestOptions) { codeReads++ }}
			require.NoError(t, tracked.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
				rounds, err := bra.runHeavyTxn(t.Context(), tx, header, body.Transactions[0], queue)
				require.Equal(t, 2, rounds, "the second round must find no new key")
				return err
			}))
			close(queue)
			<-done
			require.Equal(t, tc.slots, asked[kv.StorageDomain])
			require.Equal(t, tc.accounts, asked[kv.AccountsDomain])
			require.LessOrEqual(t, codeReads, runAheadAccountReads, "a guessed account must use the code of its source")
		})
	}
}

func TestRunAheadLoadsStoredValues(t *testing.T) {
	for name, contracts := range map[string][]runAheadContract{"slots": slotLoopContracts(), "slots named by slots": indexedSlotContracts(), "clones": cloneLoopContracts()} {
		t.Run(name, func(t *testing.T) {
			db, bra, stateCache := newRunAheadDB(t, contracts)
			slow := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.StorageDomain, onRead: func([]byte, kv.GetLatestOptions) { time.Sleep(time.Millisecond) }}
			warmPayload(t, slow, bra, 10_000_000)
			accountKeys, slots := runAheadStored(contracts)
			for key, want := range slots {
				got, ok := stateCache.View(nil).Get(kv.StorageDomain, []byte(key))
				require.True(t, ok, "slot %x", key)
				require.Equal(t, want, got, "the cache must hold the stored value, not a guess")
			}
			for i, key := range accountKeys {
				got, ok := stateCache.View(nil).Get(kv.AccountsDomain, []byte(key))
				require.True(t, ok, "account %x", key)
				code, ok := stateCache.View(nil).GetCodeByAddressHash([]byte(key))
				require.True(t, ok, "code of %x", key)
				require.Equal(t, contracts[i].code, code)
				require.Equal(t, accounts.InternCodeHash(crypto.Keccak256Hash(contracts[i].code)).Value(), common.Hash(accounts.DeserialiseV3CodeHash(got)))
			}
		})
	}
}

func TestRunAheadSkipsLightTransactions(t *testing.T) {
	db, bra, stateCache := newRunAheadDB(t, slotLoopContracts())
	warmPayload(t, db, bra, runAheadMinGas-1)
	_, slots := runAheadStored(slotLoopContracts())
	for key := range slots {
		_, ok := stateCache.View(nil).Get(kv.StorageDomain, []byte(key))
		require.False(t, ok, "slot %x", key)
	}
}

func TestRunAheadWithFewReadTransactions(t *testing.T) {
	contracts := slotLoopContracts()
	db, bra, stateCache := newRunAheadDB(t, contracts)
	header, body := runAheadPayload(10_000_000)
	_, slots := runAheadStored(contracts)
	for i := range int64(200) {
		stateCache.Applier().Clear()
		limited := &mempoolWarmupReadDB{TemporalRoDB: db, maxTxs: 1 + i%4}
		require.ErrorIs(t, bra.runHeavyTxns(t.Context(), limited, header, body.Transactions, 4), kv.ErrReadTxLimitExceeded)
		require.Zero(t, limited.open.Load())
		loaded := 0
		for key := range slots {
			if _, ok := stateCache.View(nil).Get(kv.StorageDomain, []byte(key)); ok {
				loaded++
			}
		}
		if loaded > 1 {
			require.Equal(t, len(slots), loaded, "a loader without a read transaction must leave the keys to the others")
		}
	}
}

func TestRunAheadLoadsAccountWithCode(t *testing.T) {
	contracts := slotLoopContracts()
	db, _, stateCache := newRunAheadDB(t, contracts)
	addr := contracts[0].addr
	require.NoError(t, db.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
		return loadRunAheadKey(t.Context(), readAheadGetter(tx, stateCache, true), runAheadKey{domain: kv.AccountsDomain, key: addr[:]})
	}))
	code, ok := stateCache.View(nil).GetCodeByAddressHash(addr[:])
	require.True(t, ok)
	require.Equal(t, contracts[0].code, code)
}

func TestRunAheadCancelStopsRunningTransaction(t *testing.T) {
	const gas = 100_000_000_000_000
	p, loop := program.New().Jumpdest()
	db, bra, _ := newRunAheadDB(t, []runAheadContract{{addr: mempoolWarmupTo, code: p.Jump(loop).Bytes()}})
	bra.SetRunAhead(nil, chain.TestChainBerlinConfig, nil)
	header, body := runAheadPayload(gas)
	header.GasLimit = gas
	ctx, cancel := context.WithCancel(t.Context())
	timer := time.AfterFunc(50*time.Millisecond, cancel)
	require.ErrorIs(t, bra.runHeavyTxns(ctx, db, header, body.Transactions, 4), context.Canceled)
	require.False(t, timer.Stop(), "the transaction must run until the cancel")
}
