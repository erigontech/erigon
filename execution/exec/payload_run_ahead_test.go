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
	"bytes"
	"context"
	"crypto/ecdsa"
	"errors"
	"io"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/execution/cache"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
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

var runAheadKeyPair = func() *ecdsa.PrivateKey {
	key, err := crypto.GenerateKey()
	if err != nil {
		panic(err)
	}
	return key
}()

func (c runAheadContract) account() []byte {
	return accounts.SerialiseV3(&accounts.Account{Nonce: uint64(c.addr[19]), CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash(c.code))})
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

func indexedSlotContracts(store bool) []runAheadContract {
	contract := runAheadContract{addr: mempoolWarmupTo, code: countDown(func(p *program.Program) {
		requireSlot(p.Op(vm.DUP1, vm.SLOAD))
		if store {
			p.Push(1).Op(vm.DUP2).Push(0x200).Op(vm.ADD, vm.SSTORE)
		}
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
		p.Op(vm.PUSH0, vm.PUSH0, vm.PUSH0, vm.PUSH0, vm.PUSH0, vm.DUP6).Push(base).Op(vm.ADD)
		p.Op(vm.DUP1, vm.EXTCODESIZE, vm.POP, vm.GAS, vm.CALL).AssertEq(1)
	})}}
	clone := requireSlot(program.New().Push0()).Op(vm.STOP).Bytes()
	for i := range runAheadItems {
		contracts = append(contracts, runAheadContract{addr: runAheadClone(i + 1), code: clone, slots: [][]byte{mempoolWarmupSlot(0)}})
	}
	return contracts
}

func runAheadSlots(contracts []runAheadContract) map[string][]byte {
	slots := map[string][]byte{}
	for i, contract := range contracts {
		for j, slot := range contract.slots {
			slots[string(append(contract.addr[:], slot...))] = []byte{byte(i + 1), byte(j + 1)}
		}
	}
	return slots
}

func newRunAheadDB(t *testing.T, contracts []runAheadContract) (kv.TemporalRoDB, *BlockReadAheader, *cache.StateCache) {
	t.Helper()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	stateCache := newTestStateCache()
	t.Cleanup(stateCache.Close)
	rwTx, domains := temporaltest.NewTestTxSD(t, db)
	domains.BindStateCache(stateCache)
	domains.SetTxNum(10)
	sender := accounts.SerialiseV3(&accounts.Account{Balance: *uint256.NewInt(1_000_000_000_000_000)})
	from := crypto.PubkeyToAddress(runAheadKeyPair.PublicKey)
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, from[:], sender, 10, nil))
	for _, contract := range contracts {
		require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, contract.addr[:], contract.account(), 10, nil))
		require.NoError(t, domains.DomainPut(kv.CodeDomain, rwTx, contract.addr[:], contract.code, 10, nil))
	}
	for key, value := range runAheadSlots(contracts) {
		require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, []byte(key), value, 10, nil))
	}
	require.NoError(t, domains.Commit(t.Context(), rwTx))
	stateCache.Applier().Clear()
	bra := NewBlockReadAheader()
	bra.SetStateCache(stateCache)
	bra.SetRunAhead(nil, chain.TestChainOsakaConfig, nil)
	return db, bra, stateCache
}

func runAheadPayload(t *testing.T, gas uint64, data ...byte) (*types.Header, *types.Body) {
	t.Helper()
	header := mempoolWarmupChild(&types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000})
	header.BaseFee, header.ExcessBlobGas = uint256.NewInt(1), new(uint64)
	txn, err := types.SignTx(types.NewTransaction(0, mempoolWarmupTo, new(uint256.Int), gas, uint256.NewInt(1), data), *types.LatestSignerForChainID(nil), runAheadKeyPair)
	require.NoError(t, err)
	return header, &types.Body{Transactions: types.Transactions{txn}}
}

func warmPayload(t *testing.T, db kv.TemporalRoDB, bra *BlockReadAheader, gas uint64, data ...byte) types.Transaction {
	t.Helper()
	header, body := runAheadPayload(t, gas, data...)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		bra.AddHeaderAndBody(t.Context(), db, tx, header, body)
		return nil
	}))
	waitCtx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	bra.WaitForWarmup(waitCtx)
	require.NoError(t, waitCtx.Err(), "the warmup must end")
	return body.Transactions[0]
}

func TestRunAheadCreatesAccountWithoutConflictRead(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	header := mempoolWarmupChild(&types.Header{GasLimit: runAheadMinGas})
	config := chain.TestChainBerlinConfig
	evm := newWarmupEVM(t.Context(), nil, nil, config, nil, header, ts)
	txn := types.NewTransaction(0, mempoolWarmupTo, uint256.NewInt(1), runAheadMinGas, uint256.NewInt(1), nil)
	txn.SetSender(accounts.InternAddress(mempoolWarmupFrom))
	msg, err := txn.AsMessage(*types.MakeSigner(config, header.Number.Uint64(), header.Time), header.BaseFee, evm.ChainRules())
	require.NoError(t, err)
	require.NoError(t, ts.SetBalance(msg.From(), *uint256.NewInt(runAheadMinGas + 1), tracing.BalanceChangeUnspecified))

	require.NoError(t, applyWarmupMessage(t.Context(), evm, ts, msg, protocol.NewGasPool(header.GasLimit, 0)))
	_, created := ts.Writes().GetIncarnation(msg.To())
	require.True(t, created)
	reads := ts.Reads()
	_, read := reads.GetIncarnation(msg.To())
	require.False(t, read)
}

func TestRunAheadFindsColdKeysInOneRound(t *testing.T) {
	for _, tc := range []struct {
		name      string
		contracts []runAheadContract
		slots     int
		accounts  int
	}{
		{"slots of one loop", slotLoopContracts(), runAheadItems - 1, 0},
		{"slots named by slots", indexedSlotContracts(false), runAheadItems - 1, 0},
		{"reads and writes", indexedSlotContracts(true), 2 * (runAheadItems - 1), 0},
		{"calls to clones", cloneLoopContracts(), runAheadItems - 1, runAheadItems + 3 - runAheadAccountReads},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, bra, _ := newRunAheadDB(t, tc.contracts)
			header, body := runAheadPayload(t, 10_000_000)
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
				rounds, err := bra.runHeavyTxn(t.Context(), tx, header, body.Transactions[0], queue, nil)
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
	for name, contracts := range map[string][]runAheadContract{"slots": slotLoopContracts(), "slots named by slots": indexedSlotContracts(false), "clones": cloneLoopContracts()} {
		t.Run(name, func(t *testing.T) {
			db, bra, stateCache := newRunAheadDB(t, contracts)
			slow := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.StorageDomain, onRead: func([]byte, kv.GetLatestOptions) { time.Sleep(time.Millisecond) }}
			txn := warmPayload(t, slow, bra, 10_000_000)
			_, ok := txn.GetSender()
			require.False(t, ok, "the run must not write to the transactions of the block")
			for key, want := range runAheadSlots(contracts) {
				got, ok := stateCache.View(nil).Get(kv.StorageDomain, []byte(key))
				require.True(t, ok, "slot %x", key)
				require.Equal(t, want, got, "the cache must hold the stored value, not a guess")
			}
			for _, contract := range contracts {
				got, ok := stateCache.View(nil).Get(kv.AccountsDomain, contract.addr[:])
				require.True(t, ok, "account %x", contract.addr)
				require.Equal(t, contract.account(), got, "the cache must hold the stored account, not a guess")
				code, ok := stateCache.View(nil).GetCodeByAddressHash(contract.addr[:])
				require.True(t, ok, "code of %x", contract.addr)
				require.Equal(t, contract.code, code)
			}
		})
	}
}

func loadedRunAheadSlots(stateCache *cache.StateCache, contracts []runAheadContract) (loaded, total int) {
	slots := runAheadSlots(contracts)
	for key := range slots {
		if _, ok := stateCache.View(nil).Get(kv.StorageDomain, []byte(key)); ok {
			loaded++
		}
	}
	return loaded, len(slots)
}

func TestRunAheadSstorePreservesSloadGuess(t *testing.T) {
	contracts := indexedSlotContracts(true)
	db, bra, stateCache := newRunAheadDB(t, contracts)
	warmPayload(t, db, bra, 10_000_000)
	loaded, total := loadedRunAheadSlots(stateCache, contracts)
	require.Equal(t, total, loaded)
}

func TestRunAheadReplacesGuessedCode(t *testing.T) {
	contracts := cloneLoopContracts()
	last := &contracts[1]
	last.code = requireSlot(program.New().Push(1)).Op(vm.STOP).Bytes()
	last.slots = [][]byte{mempoolWarmupSlot(1)}
	db, bra, stateCache := newRunAheadDB(t, contracts)
	warmPayload(t, db, bra, 10_000_000)
	_, ok := stateCache.View(nil).Get(kv.StorageDomain, append(last.addr[:], last.slots[0]...))
	require.True(t, ok, "only the real code reads slot 1")
}

func ownSlotContracts() []runAheadContract {
	base := runAheadClone(0)
	contracts := []runAheadContract{{addr: mempoolWarmupTo, code: countDown(func(p *program.Program) {
		p.Push(32).Op(vm.PUSH0, vm.PUSH0, vm.PUSH0, vm.PUSH0, vm.DUP6).Push(base).Op(vm.ADD, vm.GAS, vm.CALL).AssertEq(1)
		p.Op(vm.RETURNDATASIZE).AssertEq(32).Op(vm.PUSH0, vm.MLOAD).AssertEq(1)
	})}}
	for i := range runAheadItems {
		code := program.New().Push(i+1).Op(vm.SLOAD).AssertEq(uint64(i+2)<<8|1).Push(1).Op(vm.PUSH0, vm.MSTORE).Return(0, 32).Bytes()
		contracts = append(contracts, runAheadContract{addr: runAheadClone(i + 1), code: code, slots: [][]byte{mempoolWarmupSlot(byte(i + 1))}})
	}
	return contracts
}

func TestRunAheadGoesOnAfterAGuessReverts(t *testing.T) {
	contracts := ownSlotContracts()
	db, bra, stateCache := newRunAheadDB(t, contracts)
	warmPayload(t, db, bra, 10_000_000)
	loaded, total := loadedRunAheadSlots(stateCache, contracts)
	require.Equal(t, total, loaded, "a guess that reverts one call must not hide the slots of the calls after it")
}

func TestRunAheadKeepsARevertWithoutGuesses(t *testing.T) {
	callee := runAheadClone(1)
	code := program.New().Call(nil, callee, 0, 0, 0, 0, 0).Op(vm.SLOAD, vm.STOP).Bytes()
	contracts := []runAheadContract{
		{addr: mempoolWarmupTo, code: code, slots: [][]byte{mempoolWarmupSlot(0), mempoolWarmupSlot(1)}},
		{addr: callee, code: program.New().Push0().Push0().Op(vm.REVERT).Bytes()},
	}
	db, bra, stateCache := newRunAheadDB(t, contracts)
	warmPayload(t, db, bra, 10_000_000)
	_, failed := stateCache.View(nil).Get(kv.StorageDomain, append(mempoolWarmupTo[:], mempoolWarmupSlot(0)...))
	_, succeeded := stateCache.View(nil).Get(kv.StorageDomain, append(mempoolWarmupTo[:], mempoolWarmupSlot(1)...))
	require.True(t, failed, "the slot read after a failed call")
	require.False(t, succeeded, "the slot read after a successful call")
}

func TestRunAheadKeepsARevertInARoundAfterGuesses(t *testing.T) {
	callee := runAheadClone(1)
	p, loop := program.New().Push(runAheadItems).Jumpdest()
	p.Op(vm.DUP1, vm.SLOAD, vm.POP).Push(1).Op(vm.SWAP1, vm.SUB, vm.DUP1).Push(loop).Op(vm.JUMPI)
	p.Call(nil, callee, 0, 0, 0, 0, 0).Push(0x100).Op(vm.ADD, vm.SLOAD, vm.STOP)
	contract := runAheadContract{addr: mempoolWarmupTo, code: p.Bytes(), slots: slotLoopContracts()[0].slots}
	for called := range 2 {
		slot := mempoolWarmupSlot(byte(called))
		slot[30] = 1
		contract.slots = append(contract.slots, slot)
	}
	contracts := []runAheadContract{contract, {addr: callee, code: program.New().Push0().Push0().Op(vm.REVERT).Bytes()}}
	db, bra, stateCache := newRunAheadDB(t, contracts)
	warmPayload(t, db, bra, 10_000_000)
	loaded, total := loadedRunAheadSlots(stateCache, contracts)
	require.Equal(t, total, loaded, "the first round follows a forgiven call, the last round a failed one")
}

func TestRunAheadHintsAddressesInCalldata(t *testing.T) {
	word := func(tail ...byte) []byte { return common.LeftPadBytes(tail, 32) }
	first := common.HexToAddress("0xd52c765872067bf6bf487f5c8a559fcd38553a12")
	second := common.HexToAddress("0x9008d19f58aabd9ed0d60971565aa8510560ab41")
	nested := slices.Concat([]byte{0x52, 0x29, 0x07, 0x3f}, word(first[:]...), word(), word(0x80), word(1), word(0x44),
		[]byte{0x09, 0x5e, 0xa7, 0xb3}, word(second[:]...), bytes.Repeat([]byte{0xff}, 32))
	many := []common.Address{first}
	repeated := bytes.Repeat(word(first[:]...), 1100)
	for i := range 1100 {
		addr := second
		addr[0], addr[1] = byte(i>>8)+1, byte(i)
		many = append(many, addr)
		repeated = append(repeated, word(addr[:]...)...)
	}
	for _, tc := range []struct {
		name string
		data []byte
		free int
		want []common.Address
	}{
		{"nested calls", nested, 2048, []common.Address{first, second}},
		{"more than the bound", repeated, 2048, many[:1024]},
		{"full channel", nested, 1, []common.Address{first}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, bra, _ := newRunAheadDB(t, []runAheadContract{{addr: mempoolWarmupTo, code: []byte{byte(vm.STOP)}}})
			header, body := runAheadPayload(t, 10_000_000, tc.data...)
			queue, hints := make(chan runAheadKey), make(chan runAheadKey, tc.free)
			asks := make(chan int, 1)
			go func() {
				n := 0
				for k := range queue {
					n++
					k.loads.Done()
				}
				asks <- n
			}()
			rounds := 0
			err := db.ViewTemporal(t.Context(), func(tx kv.TemporalTx) (err error) {
				rounds, err = bra.runHeavyTxn(t.Context(), tx, header, body.Transactions[0], queue, hints)
				return err
			})
			close(queue)
			require.NoError(t, err)
			require.Zero(t, <-asks, "the run must not ask for a hinted address")
			require.Equal(t, 1, rounds)
			close(hints)
			var hinted []common.Address
			for k := range hints {
				require.Equal(t, kv.AccountsDomain, k.domain)
				require.Nil(t, k.loads, "no round may wait for a hint")
				hinted = append(hinted, common.Address(k.key))
			}
			require.Equal(t, tc.want, hinted)
		})
	}
}

func TestRunAheadLoadsAnAddressBeforeTheRunReadsIt(t *testing.T) {
	hinted := runAheadContract{addr: common.HexToAddress("0xd52c765872067bf6bf487f5c8a559fcd38553a12"), code: []byte{byte(vm.STOP)}}
	db, bra, stateCache := newRunAheadDB(t, append(slotLoopContracts(), hinted))
	loading := make(chan struct{})
	hintRead := sync.OnceFunc(func() { close(loading) })
	gated := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.AccountsDomain, onRead: func(key []byte, _ kv.GetLatestOptions) {
		if bytes.Equal(key, hinted.addr[:]) {
			hintRead()
			return
		}
		select {
		case <-loading:
		case <-time.After(5 * time.Second):
			t.Error("the run reads its accounts before a loader takes the hint")
		}
	}}
	warmPayload(t, gated, bra, 10_000_000, common.LeftPadBytes(hinted.addr[:], 32)...)
	got, ok := stateCache.View(nil).Get(kv.AccountsDomain, hinted.addr[:])
	require.True(t, ok, "no transaction reads this account, only its address is in the calldata")
	require.Equal(t, hinted.account(), got)
}

func TestRunAheadLoadsHintsOnlyWhenIdle(t *testing.T) {
	contracts := cloneLoopContracts()
	db, bra, stateCache := newRunAheadDB(t, contracts)
	queue, hints := make(chan runAheadKey, runAheadQueue), make(chan runAheadKey, runAheadHints)
	var loads sync.WaitGroup
	for _, contract := range contracts[1:] {
		loads.Add(1)
		queue <- runAheadKey{domain: kv.StorageDomain, key: append(contract.addr[:], contract.slots[0]...), loads: &loads}
		hints <- runAheadKey{domain: kv.AccountsDomain, key: contract.addr[:]}
	}
	close(queue)
	var loaded atomic.Int64
	require.NoError(t, bra.loadRunAheadKeys(t.Context(), db, queue, hints, &loaded))
	require.EqualValues(t, runAheadItems, loaded.Load(), "every asked key")
	require.Len(t, hints, runAheadItems, "no hint while keys wait")

	queue = make(chan runAheadKey)
	loaderErr := make(chan error, 1)
	go func() { loaderErr <- bra.loadRunAheadKeys(t.Context(), db, queue, hints, &loaded) }()
	idle := assert.Eventually(t, func() bool { return loaded.Load() == 2*runAheadItems }, 20*time.Second, time.Millisecond)
	close(queue)
	require.NoError(t, <-loaderErr)
	require.True(t, idle, "an idle loader takes every hint")
	for _, contract := range contracts[1:] {
		code, ok := stateCache.View(nil).GetCodeByAddressHash(contract.addr[:])
		require.True(t, ok, "code of %x", contract.addr)
		require.Equal(t, contract.code, code)
	}
}

func TestRunAheadDropsAHintItsLoaderCannotRead(t *testing.T) {
	db, bra, _ := newRunAheadDB(t, slotLoopContracts())
	queue, hints := make(chan runAheadKey, 1), make(chan runAheadKey, 1)
	hints <- runAheadKey{domain: kv.AccountsDomain, key: mempoolWarmupTo[:]}
	refused := errors.New("no read transaction")
	failing := &mempoolWarmupReadDB{TemporalRoDB: db, onBegin: func(context.Context) error {
		close(queue)
		return refused
	}}
	var loaded atomic.Int64
	require.NotPanics(t, func() {
		require.ErrorIs(t, bra.loadRunAheadKeys(t.Context(), failing, queue, hints, &loaded), refused)
	})
	require.Zero(t, loaded.Load())
}

func TestRunAheadStopsAfterFourRounds(t *testing.T) {
	p, loop := program.New().Push(1).Jumpdest()
	p.Op(vm.DUP1, vm.SLOAD, vm.DUP1, vm.SWAP2, vm.EQ, vm.ISZERO).Push(loop).Op(vm.JUMPI)
	contract := runAheadContract{addr: mempoolWarmupTo, code: p.Bytes(), slots: [][]byte{mempoolWarmupSlot(1)}}
	for i := range 5 {
		slot := mempoolWarmupSlot(byte(i + 1))
		slot[30] = 1
		contract.slots = append(contract.slots, slot)
	}
	contracts := []runAheadContract{contract}
	db, bra, stateCache := newRunAheadDB(t, contracts)
	warmPayload(t, db, bra, 10_000_000)
	loaded, _ := loadedRunAheadSlots(stateCache, contracts)
	require.Equal(t, 5, loaded, "one initial slot and one new link per round")
}

func TestRunAheadPrioritizesHeavyCalls(t *testing.T) {
	first := types.NewTransaction(0, mempoolWarmupTo, nil, runAheadMinGas, nil, nil)
	second := types.NewTransaction(1, mempoolWarmupTo, nil, params.MaxTxnGasLimit, nil, nil)
	create := types.NewContractCreation(2, nil, params.MaxTxnGasLimit, nil, nil)
	txns := types.Transactions{first, second, create}
	require.Equal(t, types.Transactions{second, first}, heavyTxns(txns))
	require.Equal(t, types.Transactions{first, second, create}, txns)
}

func TestRunAheadSkipsTransactionsOutsideGasRange(t *testing.T) {
	contracts := slotLoopContracts()
	db, bra, stateCache := newRunAheadDB(t, contracts)
	bra.SetRunAhead(nil, chain.TestChainBerlinConfig, nil)
	for _, gas := range []uint64{runAheadMinGas - 1, params.MaxTxnGasLimit + 1} {
		header, body := runAheadPayload(t, gas)
		require.NoError(t, bra.runHeavyTxns(t.Context(), db, header, body.Transactions, 4))
		loaded, _ := loadedRunAheadSlots(stateCache, contracts)
		require.Zero(t, loaded, "gas limit %d", gas)
	}
}

func TestRunAheadSkipsHeaderWithoutBlobGasPrice(t *testing.T) {
	contracts := slotLoopContracts()
	db, bra, stateCache := newRunAheadDB(t, contracts)
	header, body := runAheadPayload(t, 10_000_000)
	*header.ExcessBlobGas = math.MaxUint64
	require.NotPanics(t, func() {
		require.NoError(t, bra.runHeavyTxns(t.Context(), db, header, body.Transactions, 4))
	})
	loaded, _ := loadedRunAheadSlots(stateCache, contracts)
	require.Zero(t, loaded)
}

func TestRunAheadWithFewReadTransactions(t *testing.T) {
	contracts := slotLoopContracts()
	db, bra, stateCache := newRunAheadDB(t, contracts)
	header, body := runAheadPayload(t, 10_000_000)
	for i := range int64(200) {
		stateCache.Applier().Clear()
		var blocking atomic.Int64
		limited := &mempoolWarmupReadDB{TemporalRoDB: db, maxTxs: 1 + i%4, onBegin: func(ctx context.Context) error {
			if !kv.IsNonBlockingAcquire(ctx) {
				blocking.Add(1)
			}
			return nil
		}}
		if err := bra.runHeavyTxns(t.Context(), limited, header, body.Transactions, 4); err != nil {
			require.ErrorIs(t, err, kv.ErrReadTxLimitExceeded)
		}
		require.Zero(t, limited.open.Load())
		require.Zero(t, blocking.Load(), "the run must not wait for a read transaction")
		if loaded, total := loadedRunAheadSlots(stateCache, contracts); limited.maxTxs > 1 {
			require.Equal(t, total, loaded, "a loader without a read transaction must leave the keys to the others")
		}
	}
}

func TestRunAheadRunsOnWithoutARefusedRunner(t *testing.T) {
	contracts := slotLoopContracts()
	db, bra, stateCache := newRunAheadDB(t, contracts)
	header, body := runAheadPayload(t, 10_000_000)
	body.Transactions = append(body.Transactions, body.Transactions[0])
	for range 50 {
		stateCache.Applier().Clear()
		var begun atomic.Int64
		limited := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.StorageDomain, onBegin: func(context.Context) error {
			if begun.Add(1) == 2 {
				return kv.ErrReadTxLimitExceeded
			}
			return nil
		}, onRead: func([]byte, kv.GetLatestOptions) { time.Sleep(10 * time.Microsecond) }}
		if err := bra.runHeavyTxns(t.Context(), limited, header, body.Transactions, 4); err != nil {
			require.ErrorIs(t, err, kv.ErrReadTxLimitExceeded)
		}
		loaded, total := loadedRunAheadSlots(stateCache, contracts)
		require.Equal(t, total, loaded, "a refused runner must not stop the other one")
	}
}

func TestRunAheadEndsOnLoaderReadError(t *testing.T) {
	contracts := slotLoopContracts()
	db, bra, stateCache := newRunAheadDB(t, contracts)
	header, body := runAheadPayload(t, 10_000_000)
	failed := errors.New("read failed")
	for i, slot := range []int{runAheadItems - 2, runAheadItems / 2, 0, runAheadItems - 2, runAheadItems - 2, runAheadItems - 2} {
		stateCache.Applier().Clear()
		maxTxs := int64(0)
		if i > 2 {
			maxTxs = 2
		}
		broken := &mempoolWarmupReadDB{TemporalRoDB: db, maxTxs: maxTxs, domain: kv.StorageDomain, readErr: failed, errKey: append(mempoolWarmupTo[:], contracts[0].slots[slot]...)}
		done := make(chan error, 1)
		go func() { done <- bra.runHeavyTxns(t.Context(), broken, header, body.Transactions, 4) }()
		select {
		case err := <-done:
			require.ErrorIs(t, err, failed, "a refused loader must not hide the failed read")
		case <-time.After(20 * time.Second):
			t.Fatal("a failed read must not leave the run waiting")
		}
		require.Zero(t, broken.open.Load())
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
	header, body := runAheadPayload(t, gas)
	header.GasLimit = gas
	ctx, cancel := context.WithCancel(t.Context())
	timer := time.AfterFunc(50*time.Millisecond, cancel)
	require.NoError(t, db.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
		_, err := bra.runHeavyTxn(ctx, tx, header, body.Transactions[0], nil, nil)
		require.ErrorIs(t, err, context.Canceled)
		return nil
	}))
	require.False(t, timer.Stop(), "the transaction must run until the cancel")
}

type unreadableTxn struct {
	types.Transaction
	onCopy func()
}

func (txn unreadableTxn) MarshalBinary(io.Writer) error {
	txn.onCopy()
	return errors.New("unreadable")
}

func TestRunAheadCancelStopsSkippedTransactions(t *testing.T) {
	db, bra, _ := newRunAheadDB(t, slotLoopContracts())
	header, body := runAheadPayload(t, 10_000_000)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	copies := 0
	txn := unreadableTxn{Transaction: body.Transactions[0], onCopy: func() {
		copies++
		cancel()
	}}
	require.ErrorIs(t, bra.runHeavyTxns(ctx, db, header, types.Transactions{txn, txn, txn}, 1), context.Canceled)
	require.Equal(t, 1, copies, "no transaction may start after the cancel")
}
