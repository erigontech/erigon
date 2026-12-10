package state

import (
	"fmt"
	"math/big"
	"math/rand"
	"sync"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func BenchmarkSeedEmptyRemovals(b *testing.B) {
	for _, tc := range []struct{ balances, storage, slots, balanceStep, zeroEvery int }{
		{balances: 32, balanceStep: 2, zeroEvery: 2},
		{balances: 256, balanceStep: 2, zeroEvery: 2},
		{balances: 1024, balanceStep: 2, zeroEvery: 2},
		{balances: 2, storage: 256, slots: 1, balanceStep: 2, zeroEvery: 2},
		{balances: 256, storage: 256, slots: 1, balanceStep: 2, zeroEvery: 2},
		{balances: 768, storage: 3200, slots: 1, balanceStep: 1, zeroEvery: 385},
		{balances: 768, storage: 3200, slots: 1, balanceStep: 1, zeroEvery: 257},
		{balances: 768, storage: 3200, slots: 1, balanceStep: 1, zeroEvery: 170},
		{balances: 256, storage: 1024, slots: 1024, balanceStep: 4, zeroEvery: 256},
		{balances: 256, storage: 1024, slots: 1024, balanceStep: 4, zeroEvery: 128},
	} {
		removals := tc.balances / tc.zeroEvery
		b.Run(fmt.Sprintf("balances=%d/storage=%d/removals=%d/slots=%d", tc.balances, tc.storage, removals, tc.slots), func(b *testing.B) {
			bal := types.BlockAccessList{{
				Address:      common.Address{19: 1},
				NonceChanges: []*types.NonceChange{{Index: uint32(2*max(tc.balances, tc.storage) + 1), Value: 1}},
			}}
			for i := range tc.balances {
				bal[0].BalanceChanges = append(bal[0].BalanceChanges, &types.BalanceChange{
					Index: uint32(tc.balanceStep*i + 1), Value: *uint256.NewInt(uint64((i + 1) % tc.zeroEvery)),
				})
			}
			for slot := range tc.slots {
				changes := make([]*types.StorageChange, 0, tc.storage/tc.slots)
				for i := slot; i < tc.storage; i += tc.slots {
					changes = append(changes, &types.StorageChange{Index: uint32(2*i + 2), Value: *uint256.NewInt(uint64(i + 1))})
				}
				key := accounts.InternKey(common.BigToHash(big.NewInt(int64(slot + 1))))
				bal[0].StorageChanges = append(bal[0].StorageChanges, types.SlotChanges{Slot: key, Changes: changes})
			}
			benchmarkSeedEmptyRemovals(b, bal, removals)
		})
	}
}

func BenchmarkSeedEmptyRemovalsWithNonzeroNonce(b *testing.B) {
	const balances = 256
	ac := types.AccountChanges{
		Address:      common.Address{19: 1},
		NonceChanges: []*types.NonceChange{{Index: 2, Value: 1}},
	}
	for i := range balances {
		ac.BalanceChanges = append(ac.BalanceChanges, &types.BalanceChange{
			Index: uint32(2*i + 1), Value: *uint256.NewInt(uint64(i % 2)),
		})
	}
	for i := range 16 {
		slot := types.SlotChanges{Slot: accounts.InternKey(common.Hash{31: byte(i + 1)})}
		for j := range balances - 1 {
			slot.Changes = append(slot.Changes, &types.StorageChange{
				Index: uint32(2*j + 2), Value: *uint256.NewInt(uint64(j + 1)),
			})
		}
		ac.StorageChanges = append(ac.StorageChanges, slot)
	}
	benchmarkSeedEmptyRemovals(b, types.BlockAccessList{ac}, 1)
}

func benchmarkSeedEmptyRemovals(b *testing.B, bal types.BlockAccessList, wantRemovals int) {
	b.Helper()
	require.NoError(b, bal.Validate())
	base := &emptyReader{}
	var vm *VersionMap
	for b.Loop() {
		b.StopTimer()
		vm = NewVersionMap(bal)
		b.StartTimer()
		require.NoError(b, vm.SeedEmptyRemovals(true, false, base))
	}
	require.Len(b, vm.derivedRemovals, wantRemovals)
}

func BenchmarkWriteTimeSameLocationDifferentTxIdx(b *testing.B) {
	mvh2 := NewVersionMap(nil)
	ap2 := getAddress(2)

	const n = 10000
	randInts := make([]int, n)
	for i := range randInts {
		randInts[i] = rand.Intn(1000000000000000)
	}

	for i := 0; b.Loop(); i++ {
		idx := randInts[i%n]
		writeFor(mvh2, ap2, ValuesPath, accounts.NilKey, Version{0, 0, idx, 1}, valueFor(ValuesPath, idx, 1), true)
	}
}

func BenchmarkReadTimeSameLocationDifferentTxIdx(b *testing.B) {
	mvh2 := NewVersionMap(nil)
	ap2 := getAddress(2)
	txIdxSlice := []int{}

	for b.Loop() {
		txIdx := rand.Intn(1000000000000000)
		txIdxSlice = append(txIdxSlice, txIdx)
		writeFor(mvh2, ap2, ValuesPath, accounts.NilKey, Version{0, 0, txIdx, 1}, valueFor(ValuesPath, txIdx, 1), true)
	}

	b.ResetTimer()

	for _, value := range txIdxSlice {
		readFor(mvh2, ap2, ValuesPath, accounts.NilKey, value)
	}
}

func BenchmarkMarkWritesValidated(b *testing.B) {
	const n = 4096
	vm := NewVersionMap(nil)
	writes := make([]*WriteSet, n)
	addrs := make([]accounts.Address, 0, 2*n)
	addrAt := func(i int) accounts.Address {
		return accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i))))
	}
	for i := range n {
		sender, recipient := addrAt(2*i+1), addrAt(2*i+2)
		v := Version{TxIndex: i, Incarnation: 1}
		ws := &WriteSet{}
		ws.SetBalance(sender, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: sender, Path: BalancePath, Key: accounts.NilKey, Version: v}, Val: *uint256.NewInt(uint64(i))})
		ws.SetNonce(sender, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: sender, Path: NoncePath, Key: accounts.NilKey, Version: v}, Val: uint64(i)})
		ws.SetBalance(recipient, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: recipient, Path: BalancePath, Key: accounts.NilKey, Version: v}, Val: *uint256.NewInt(uint64(i))})
		vm.FlushWrites(ws, false)
		writes[i] = ws
		addrs = append(addrs, sender, recipient)
	}
	for _, readers := range []int{0, 8} {
		b.Run(fmt.Sprintf("readers=%d", readers), func(b *testing.B) {
			stop := make(chan struct{})
			var wg sync.WaitGroup
			for r := range readers {
				wg.Go(func() {
					for j := r; ; j++ {
						select {
						case <-stop:
							return
						default:
						}
						vm.ReadBalance(addrs[j%len(addrs)], n+1)
					}
				})
			}
			i := 0
			for b.Loop() {
				vm.MarkWritesValidated(writes[i], nil)
				if i++; i == n {
					i = 0
				}
			}
			close(stop)
			wg.Wait()
		})
	}
}

// BenchmarkValidateAccountReads validates 200 account reads of a block with an access list: reads
// of accounts that the list's existence marker records, reads of accounts that the list does not
// change, absent reads of accounts without cells, and absent reads of accounts that a later tx
// creates.
func BenchmarkValidateAccountReads(b *testing.B) {
	const n = 200
	present, unchanged, absent, created := make([]accounts.Address, n), make([]accounts.Address, n), make([]accounts.Address, n), make([]accounts.Address, n)
	bal := make(types.BlockAccessList, 2*n)
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}}
	for i := range n {
		present[i] = accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i + 1))))
		unchanged[i] = accounts.InternAddress(common.BigToAddress(big.NewInt(int64(n + i + 1))))
		absent[i] = accounts.InternAddress(common.BigToAddress(big.NewInt(int64(2*n + i + 1))))
		acc := accounts.NewAccount()
		acc.Balance = *uint256.NewInt(1)
		reader.accounts[present[i]] = &acc
		reader.accounts[unchanged[i]] = &acc
		bal[i] = types.AccountChanges{Address: present[i].Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(2)}}}
		created[i] = accounts.InternAddress(common.BigToAddress(big.NewInt(int64(3*n + i + 1))))
		bal[n+i] = types.AccountChanges{Address: created[i].Value(), BalanceChanges: []*types.BalanceChange{{Index: 5, Value: *uint256.NewInt(2)}}}
	}
	vm := NewVersionMap(bal)
	vm.SeedAddresses()
	for _, tc := range []struct {
		name  string
		addrs []accounts.Address
	}{
		{"present from the marker", present},
		{"present from the base", unchanged},
		{"absent without cells", absent},
		{"absent with cells", created},
	} {
		b.Run(tc.name, func(b *testing.B) {
			ts := NewWithVersionMap(reader, vm)
			defer ts.Close()
			ts.WithTxContext(1, 2)
			for _, addr := range tc.addrs {
				_, err := ts.Exist(addr)
				require.NoError(b, err)
			}
			rs := ReadSet{accountValues: ts.Reads().accountValues}
			require.Len(b, rs.accountValues, n)
			b.ReportAllocs()
			for b.Loop() {
				if vm.ValidateReadSet(2, rs, validateEqualVersion, false, "") != VersionValid {
					b.Fatal("read set is invalid")
				}
			}
		})
	}
}

// A sender writes its account record in every tx of a block; the lifecycle check of each
// later tx must not cost a walk over all of them.
func BenchmarkAccountLifecycleLongLivePath(b *testing.B) {
	for _, n := range []int{16, 4096} {
		b.Run(fmt.Sprintf("cells=%d", n), func(b *testing.B) {
			vm := NewVersionMap(nil)
			addr := getAddress(3)
			acc := accounts.NewAccount()
			for i := range n {
				acc.Nonce = uint64(i)
				vm.WriteAccountValues(addr, Version{TxIndex: i}, &acc, true)
			}
			for b.Loop() {
				if state, _, _, _ := vm.AccountLifecycleAt(addr, n); state != LifecycleLive {
					b.Fatal(state)
				}
			}
		})
	}
}
