package state

import (
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// Balance and nonce come from the finalized key-set, so the view neither waits for
// the version-map entry lock nor yields a differing cell at txIdx.
func TestVersionMapWriteView_BalanceNonceSkipEntryLock(t *testing.T) {
	t.Parallel()
	const txIdx = 4
	addr := getAddress(7)
	v := Version{TxIndex: txIdx}
	keys := &WriteSet{}
	keys.SetBalance(addr, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: v}, Val: *uint256.NewInt(250)})
	keys.SetNonce(addr, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: NoncePath, Version: v}, Val: 9})
	vm := NewVersionMap(nil)
	vm.FlushWrites(keys, true)
	writeFor(vm, addr, BalancePath, accounts.NilKey, v, *uint256.NewInt(1), true)
	writeFor(vm, addr, NoncePath, accounts.NilKey, v, uint64(1), true)
	view := NewVersionMapWriteView(keys, vm, txIdx)

	e := vm.load(addr)
	e.mu.Lock()
	done := make(chan struct{})
	var bal uint256.Int
	var nonce uint64
	go func() {
		defer close(done)
		for _, vw := range view.Balances() {
			bal = vw.Val
		}
		for _, vw := range view.Nonces() {
			nonce = vw.Val
		}
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		e.mu.Unlock()
		<-done
		t.Fatal("balance/nonce iteration waited for the entry lock")
	}
	e.mu.Unlock()
	require.Equal(t, *uint256.NewInt(250), bal)
	require.Equal(t, uint64(9), nonce)
}

func TestVersionMapWriteView_GettersReturnTheViewValues(t *testing.T) {
	t.Parallel()

	const txIdx = 4
	addr := getAddress(1)
	keys := &WriteSet{}
	keys.SetBalance(addr, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath}, Val: *uint256.NewInt(250)})
	keys.SetIncarnation(addr, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: IncarnationPath}, Val: 1})
	vm := NewVersionMap(nil)
	writeFor(vm, addr, IncarnationPath, accounts.NilKey, Version{TxIndex: txIdx}, uint64(9), true)
	view := NewVersionMapWriteView(keys, vm, txIdx)

	bal, ok := view.GetBalance(addr)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(250), bal.Val)
	inc, ok := view.GetIncarnation(addr)
	require.True(t, ok)
	require.Equal(t, uint64(9), inc.Val)
	raw, _ := keys.GetIncarnation(addr)
	require.Equal(t, uint64(1), raw.Val, "the key-set keeps its own values")
	require.Panics(t, func() { view.GetCodeSize(addr) }, "a view has no version-map value for code size")
	require.Panics(t, func() { view.GetAddress(addr) }, "a view has no version-map value for the account")
}

// TestVersionMapWriteView_FallsBackToKeySetOnMapMiss proves the wrapper is
// base-complete: when the versionMap has no cell for a key at txIdx (e.g. a
// normalize-filled field, or the 7702 SetCode short-circuit whose codeHash/code
// were resolved from committed state into the writeset, not the map), the view
// must yield the key-set's resolved value — not a zero. Reading vm-only and
// dropping the key-set value would persist an empty codeHash/code (wrong leaf).
func TestVersionMapWriteView_FallsBackToKeySetOnMapMiss(t *testing.T) {
	t.Parallel()

	const txIdx = 4
	addr := getAddress(2)
	designator := accounts.NewCode([]byte{0xef, 0x01, 0x00, 0x11, 0x22})

	// key-set carries the normalize-resolved codeHash + code; the versionMap has
	// NO cell for either at txIdx (the short-circuit / fill case).
	keys := &WriteSet{}
	keys.SetCodeHash(addr, &VersionedWrite[accounts.CodeHash]{WriteHeader: WriteHeader{Address: addr, Path: CodeHashPath}, Val: designator.Hash})
	keys.SetCode(addr, &VersionedWrite[accounts.Code]{WriteHeader: WriteHeader{Address: addr, Path: CodePath}, Val: designator})

	vm := NewVersionMap(nil)
	view := NewVersionMapWriteView(keys, vm, txIdx)

	gotHash := false
	for _, vw := range view.CodeHashes() {
		require.Equal(t, designator.Hash, vw.Val, "codeHash must fall back to the resolved key-set value on a versionMap miss")
		gotHash = true
	}
	require.True(t, gotHash, "codeHash key should be iterated")

	gotCode := false
	for _, vw := range view.Codes() {
		require.Equal(t, designator.Bytes, vw.Val.Bytes, "code must fall back to the resolved key-set value on a versionMap miss")
		gotCode = true
	}
	require.True(t, gotCode, "code key should be iterated")
}

// A self-destruct present in the key-set but absent from the versionMap (a
// Normalize-synthesized SD, or a not-yet-resolved cell) must still be published
// as true — the view reproduces its backing WriteSet. Every other value iterator
// falls back to the key-set value on a map miss; SelfDestructs must too, else
// ApplyWrites never deletes the account.
func TestVersionMapWriteView_SelfDestructFallsBackToKeySetOnMapMiss(t *testing.T) {
	t.Parallel()

	const txIdx = 4
	addr := getAddress(3)

	keys := &WriteSet{}
	keys.SetSelfDestruct(addr, &VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath}, Val: true})

	vm := NewVersionMap(nil) // no SelfDestruct cell for addr
	view := NewVersionMapWriteView(keys, vm, txIdx)

	got := false
	seen := false
	for _, vw := range view.SelfDestructs() {
		seen = true
		got = vw.Val
	}
	require.True(t, seen, "the self-destruct key should be iterated")
	require.True(t, got, "SelfDestructs must fall back to the key-set value on a versionMap miss, not drop the delete")
}

// StorageChanges drops a write whose final value equals what the tx would have
// read, and keeps one that only looks equal: after a destruct the slot baseline
// is zero, so writing the pre-destruct value back is a real change.
func TestVersionMapWriteView_StorageChanges(t *testing.T) {
	t.Parallel()

	const priorTx, myTx = 2, 5
	addr := getAddress(1)
	unchanged := accounts.InternKey(uint256.NewInt(0x11).Bytes32())
	changed := accounts.InternKey(uint256.NewInt(0x22).Bytes32())
	val100, val200 := *uint256.NewInt(100), *uint256.NewInt(200)

	// Real execution stamps each write from the tx's own prior read: a write-back of
	// the value the tx read is ValueUnchanged; a genuine update is ValueChanged.
	keys := &WriteSet{}
	keys.SetStorage(addr, unchanged, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: StoragePath, Key: unchanged, valStatus: ValueUnchanged}, Val: val100})
	keys.SetStorage(addr, changed, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: StoragePath, Key: changed, valStatus: ValueChanged}, Val: val200})

	vm := NewVersionMap(nil)
	writeFor(vm, addr, StoragePath, unchanged, Version{TxIndex: priorTx}, val100, true)
	writeFor(vm, addr, StoragePath, changed, Version{TxIndex: priorTx}, val100, true)
	writeFor(vm, addr, StoragePath, unchanged, Version{TxIndex: myTx}, val100, true)
	writeFor(vm, addr, StoragePath, changed, Version{TxIndex: myTx}, val200, true)

	view := NewVersionMapWriteView(keys, vm, myTx)

	all := map[accounts.StorageKey]bool{}
	for _, inner := range view.Storages() {
		for k := range inner {
			all[k] = true
		}
	}
	require.True(t, all[unchanged] && all[changed], "Storages must still yield every write")

	got := map[accounts.StorageKey]uint256.Int{}
	for _, inner := range view.StorageChanges() {
		for k, vw := range inner {
			got[k] = vw.Val
		}
	}
	require.Equal(t, map[accounts.StorageKey]uint256.Int{changed: val200}, got,
		"only the slot stamped changed survives; the ValueUnchanged no-op is dropped")

	// After a destruct the tx reads zero, so writing the pre-destruct value back is
	// stamped ValueCreated at write time (not Unchanged) — a real change that survives.
	// The status rides on the write, so no vm re-derivation or destruct guard is needed.
	revivedKeys := &WriteSet{}
	revivedKeys.SetStorage(addr, unchanged, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: StoragePath, Key: unchanged, valStatus: ValueCreated}, Val: val100})
	revived := map[accounts.StorageKey]uint256.Int{}
	for _, inner := range NewVersionMapWriteView(revivedKeys, vm, myTx).StorageChanges() {
		for k, vw := range inner {
			revived[k] = vw.Val
		}
	}
	require.Equal(t, val100, revived[unchanged],
		"a post-destruct write-back is stamped Created, so it survives")
}

func TestStorageValueStatus(t *testing.T) {
	t.Parallel()
	zero := uint256.Int{}
	a, b := *uint256.NewInt(100), *uint256.NewInt(200)
	require.Equal(t, ValueUnchanged, storageValueStatus(a, a), "value == prev")
	require.Equal(t, ValueUnchanged, storageValueStatus(zero, zero), "absent stays absent")
	require.Equal(t, ValueCreated, storageValueStatus(zero, a), "absent -> value")
	require.Equal(t, ValueDeleted, storageValueStatus(a, zero), "value -> absent")
	require.Equal(t, ValueChanged, storageValueStatus(a, b), "value -> different value")
}

// TestVersionMapWriteView_BalanceKeepsDeleteStamp pins that the view carries the
// writer's delete stamp on a balance write, both when the value is re-read from
// the versionMap and when it falls back to the key-set: the commitment projection
// decides delete-vs-revive from that stamp.
func TestVersionMapWriteView_BalanceKeepsDeleteStamp(t *testing.T) {
	t.Parallel()

	const txIdx = 2
	burned := getAddress(1)
	missed := getAddress(2)

	keys := &WriteSet{}
	for _, addr := range []accounts.Address{burned, missed} {
		vw := &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: Version{TxIndex: txIdx}}}
		vw.valStatus = ValueDeleted
		keys.SetBalance(addr, vw)
	}

	flushed := &WriteSet{}
	vw := &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: burned, Path: BalancePath, Version: Version{TxIndex: txIdx}}}
	vw.valStatus = ValueDeleted
	flushed.SetBalance(burned, vw)
	vm := NewVersionMap(nil)
	vm.FlushWrites(flushed, true)

	seen := 0
	for addr, vw := range NewVersionMapWriteView(keys, vm, txIdx).Balances() {
		require.True(t, vw.Deletes(), "balance write for %x lost its delete stamp", addr)
		seen++
	}
	require.Equal(t, 2, seen)
}

// An account the tx creates and self-destructs publishes no writes when it was absent
// before the tx. When it was funded at base, funded by an earlier tx of the block, or
// left empty by an earlier tx, it folds to the balance-deleted removal verdict, which
// WithoutVanished leaves in place.
func TestWithoutVanished_CreatedAndDestroyedInTx(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0xC4EA7ED"))
	run := func(t *testing.T, reader StateReader, vm *VersionMap) *WriteSet {
		t.Helper()
		ts := NewWithVersionMap(reader, vm)
		t.Cleanup(ts.Close)
		ts.WithTxContext(1, 1)
		require.NoError(t, ts.CreateAccount(addr, true))
		require.NoError(t, ts.SetNonce(addr, 1, tracing.NonceChangeNewContract))
		require.NoError(t, ts.SetCode(addr, []byte{0x33, 0xff}, tracing.CodeChangeContractCreation))
		_, err := ts.Selfdestruct(addr, false)
		require.NoError(t, err)
		ws := finalizedWrites(t, ts, &chain.Rules{IsSpuriousDragon: true, IsCancun: true})
		vm.FlushWrites(ws, true)
		out, err := WithoutVanished(ws, vm, 1, false, reader)
		require.NoError(t, err)
		return out
	}
	removed := func(ws *WriteSet) bool {
		bal, ok := ws.GetBalance(addr)
		return ok && bal.Deletes()
	}
	vanished := func(ws *WriteSet) bool {
		_, sd := ws.GetSelfDestruct(addr)
		_, bal := ws.GetBalance(addr)
		return !sd && !bal
	}
	require.True(t, vanished(run(t, &minimalStateReader{}, NewVersionMap(nil))), "absent before the tx: no writes")
	require.True(t, removed(run(t, newAccountStateReader(addr), NewVersionMap(nil))), "a CREATE onto a pre-funded address deletes it")

	funded := NewVersionMap(nil)
	w := &WriteSet{}
	w.SetBalance(addr, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: Version{TxIndex: 0}}, Val: *uint256.NewInt(5)})
	funded.FlushWrites(w, true)
	require.True(t, removed(run(t, &minimalStateReader{}, funded)), "an earlier tx of the block funded the address")

	// Before EIP-161 an earlier tx can leave an empty account that only its AddressPath cell records.
	empty := NewVersionMap(nil)
	w = &WriteSet{}
	w.SetAddress(addr, &VersionedWrite[*accounts.Account]{WriteHeader: WriteHeader{Address: addr, Path: AddressPath, Version: Version{TxIndex: 0}}, Val: &accounts.Account{CodeHash: accounts.EmptyCodeHash}})
	empty.FlushWrites(w, true)
	require.True(t, removed(run(t, &minimalStateReader{}, empty)), "an earlier tx of the block left an empty account")
}

func TestWithoutVanished_CreatedEmptyTouch(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0xE4E7"))
	run := func(t *testing.T, reader StateReader) *WriteSet {
		t.Helper()
		vm := NewVersionMap(nil)
		ts := NewWithVersionMap(reader, vm)
		t.Cleanup(ts.Close)
		ts.WithTxContext(1, 1)
		require.NoError(t, ts.TouchAccount(addr))
		ws := finalizedWrites(t, ts, &chain.Rules{IsSpuriousDragon: true})
		vm.FlushWrites(ws, true)
		out, err := WithoutVanished(ws, vm, 1, false, reader)
		require.NoError(t, err)
		return out
	}
	out := run(t, &minimalStateReader{})
	_, sd := out.GetSelfDestruct(addr)
	_, bal := out.GetBalance(addr)
	require.False(t, sd || bal, "a touch of an absent account publishes no writes")

	existing := accounts.NewAccount()
	out = run(t, &accountStateReader{accounts: map[accounts.Address]*accounts.Account{addr: &existing}})
	b, ok := out.GetBalance(addr)
	require.True(t, ok && b.Deletes(), "a touched existing empty account keeps its removal")
}

// The view's value iterators reuse one VersionedWrite per call, so ranging one costs
// no allocation per yielded element.
func TestVersionMapWriteView_IteratorsDoNotAllocatePerElement(t *testing.T) {
	code := accounts.NewCode([]byte{0x60, 0x00})
	viewOf := func(n int) *WriteSet {
		keys := &WriteSet{}
		for i := range n {
			addr := getAddress(100 + i)
			keys.SetBalance(addr, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath}, Val: *uint256.NewInt(uint64(i))})
			keys.SetNonce(addr, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: NoncePath}, Val: uint64(i)})
			keys.SetIncarnation(addr, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: IncarnationPath}, Val: 1})
			keys.SetCodeHash(addr, &VersionedWrite[accounts.CodeHash]{WriteHeader: WriteHeader{Address: addr, Path: CodeHashPath}, Val: code.Hash})
			keys.SetCode(addr, &VersionedWrite[accounts.Code]{WriteHeader: WriteHeader{Address: addr, Path: CodePath}, Val: code})
			keys.SetSelfDestruct(addr, &VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath}, Val: true})
		}
		return NewVersionMapWriteView(keys, NewVersionMap(nil), 4)
	}
	small, large := viewOf(2), viewOf(16)
	for name, rangeAll := range map[string]func(*WriteSet){
		"Balances": func(v *WriteSet) {
			for range v.Balances() {
			}
		},
		"Nonces": func(v *WriteSet) {
			for range v.Nonces() {
			}
		},
		"Incarnations": func(v *WriteSet) {
			for range v.Incarnations() {
			}
		},
		"CodeHashes": func(v *WriteSet) {
			for range v.CodeHashes() {
			}
		},
		"Codes": func(v *WriteSet) {
			for range v.Codes() {
			}
		},
		"SelfDestructs": func(v *WriteSet) {
			for range v.SelfDestructs() {
			}
		},
	} {
		perElement := (testing.AllocsPerRun(20, func() { rangeAll(large) }) - testing.AllocsPerRun(20, func() { rangeAll(small) })) / 14
		assert.Less(t, perElement, 0.5, "%s allocates %v per yielded element", name, perElement)
	}
}

// Consumers range every category of every tx's writes, so a category the tx did not
// write must cost no allocation. This holds only while each iterator inlines.
func TestWriteSetIteratorsOverEmptyCategoriesDoNotAllocate(t *testing.T) {
	for name, ws := range map[string]*WriteSet{"raw": {}, "view": NewVersionMapWriteView(&WriteSet{}, NewVersionMap(nil), 0)} {
		allocs := testing.AllocsPerRun(20, func() {
			for range ws.Balances() {
			}
			for range ws.Nonces() {
			}
			for range ws.Incarnations() {
			}
			for range ws.CodeHashes() {
			}
			for range ws.Codes() {
			}
			for range ws.SelfDestructs() {
			}
			for range ws.CreateContracts() {
			}
			for range ws.Storages() {
			}
			for range ws.StorageChanges() {
			}
			for range ws.AccountChanges() {
			}
		})
		assert.Zero(t, allocs, "%s: ranging empty categories costs %v allocations", name, allocs)
	}
}

// A net-zero (ValueUnchanged) write publishes the write-set value it carries, not the
// version-map value, and StorageChanges filters the net-zero write from the leaf set.
func TestVersionMapWriteView_NetZeroStorageWritePublishesItsValue(t *testing.T) {
	t.Parallel()

	const txIdx = 1
	addr := getAddress(3)
	key := accounts.InternKey(common.Hash{0x04})
	vm := NewVersionMap(types.BlockAccessList{{Address: addr.Value(), StorageChanges: []types.SlotChanges{{Slot: key, Changes: []*types.StorageChange{{Index: txIdx + 1, Value: *uint256.NewInt(42)}}}}}})
	keys := &WriteSet{}
	keys.SetStorage(addr, key, &VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: addr, Path: StoragePath, Key: key, Version: Version{TxIndex: txIdx}, valStatus: ValueUnchanged},
		Val:         *uint256.NewInt(5),
	})

	vm.FlushWrites(keys, false)

	view := NewVersionMapWriteView(keys, vm, txIdx)

	published := 0
	for _, inner := range view.Storages() {
		for _, vw := range inner {
			require.Equal(t, *uint256.NewInt(5), vw.Val)
			published++
		}
	}
	require.Equal(t, 1, published)

	changed := 0
	for _, inner := range view.StorageChanges() {
		changed += len(inner)
	}
	require.Equal(t, 0, changed, "net-zero write is filtered from StorageChanges")
}

func TestVersionMapWriteView_FilterKeepsVersionMapValues(t *testing.T) {
	t.Parallel()
	const txIdx = 4
	addr := getAddress(8)
	keys := &WriteSet{}
	keys.SetIncarnation(addr, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: IncarnationPath}, Val: 1})
	vm := NewVersionMap(nil)
	writeFor(vm, addr, IncarnationPath, accounts.NilKey, Version{TxIndex: txIdx}, uint64(9), true)

	filtered := NewVersionMapWriteView(keys, vm, txIdx).Filter(func(WriteHeader) bool { return true })
	for _, vw := range filtered.Incarnations() {
		require.Equal(t, uint64(9), vw.Val)
	}
}

func TestVersionMapWriteView_ReleasePanics(t *testing.T) {
	t.Parallel()
	addr := getAddress(9)
	keys := &WriteSet{}
	keys.SetNonce(addr, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: NoncePath}, Val: 1})
	for _, vm := range []*VersionMap{NewVersionMap(nil), nil} {
		for _, view := range []*WriteSet{NewVersionMapWriteView(keys, vm, 4), NewVersionMapWriteView(keys, vm, 4).Filter(func(WriteHeader) bool { return true })} {
			require.Panics(t, view.ReleaseMaps, "a view would return the source's maps to the pool")
			require.Panics(t, view.ReleaseAndReset)
		}
	}
	_, ok := keys.GetNonce(addr)
	require.True(t, ok)
}

func TestVersionMapWriteView_MutatorsPanic(t *testing.T) {
	t.Parallel()
	addr := getAddress(10)
	keys := &WriteSet{}
	keys.SetNonce(addr, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: NoncePath}, Val: 1})
	view := NewVersionMapWriteView(keys, NewVersionMap(nil), 4)
	require.Panics(t, func() { view.DelNonce(addr) }, "a view would return the source's cell to the pool")
	require.Panics(t, func() { view.SetNonce(addr, &VersionedWrite[uint64]{Val: 2}) })
	require.Panics(t, func() { view.SetStorage(addr, accounts.NilKey, &VersionedWrite[uint256.Int]{}) })
	require.Panics(t, func() { view.SetEmptyRemoval(addr, Version{}) })
	require.Panics(t, func() { view.Finalize() })
	vw, ok := keys.GetNonce(addr)
	require.True(t, ok)
	require.Equal(t, uint64(1), vw.Val)
}

func TestApplyWrites_SelfDestructAfterNonceWrite(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		rules    *chain.Rules
		preserve bool
		balance  uint64
	}{
		{"account deleted", &chain.Rules{IsSpuriousDragon: true}, false, 0},
		{"EIP-8246 keeps the balance", &chain.Rules{IsSpuriousDragon: true, IsAmsterdam: true}, true, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, tx, domains := NewTestRwTx(t)
			addr := accounts.InternAddress(common.HexToAddress("0x5dead"))
			av := addr.Value()
			pre := accounts.NewAccount()
			pre.Nonce = 1
			pre.Balance.SetUint64(10)
			pre.Incarnation = 1
			domains.SetTxNum(1)
			require.NoError(t, domains.DomainPut(kv.AccountsDomain, tx, av[:], accounts.SerialiseV3(&pre), 1, nil))

			vm := NewVersionMap(nil)
			ts := NewWithVersionMap(NewReaderV3(domains.AsGetter(tx)), vm)
			defer ts.Close()
			ts.WithTxContext(1, 0)
			ts.SetVersion(0)
			require.NoError(t, ts.SetBalance(addr, *uint256.NewInt(tc.balance), tracing.BalanceChangeUnspecified))
			require.NoError(t, ts.SetNonce(addr, 4, tracing.NonceChangeUnspecified))
			_, err := ts.Selfdestruct(addr, tc.preserve)
			require.NoError(t, err)
			ws, err := ts.FinalizedWrites(tc.rules)
			require.NoError(t, err)
			ts.FlushWritesToVersionMap(ws)

			domains.SetTxNum(2)
			require.NoError(t, ApplyWrites(NewVersionMapWriteView(ws, vm, 0), domains, tx, 1, 2, false))
			enc, _, err := domains.GetLatest(kv.AccountsDomain, tx, av[:])
			require.NoError(t, err)
			if tc.balance == 0 {
				require.Empty(t, enc)
				return
			}
			var acc accounts.Account
			require.NoError(t, accounts.DeserialiseV3(&acc, enc))
			require.Zero(t, acc.Nonce)
			require.Equal(t, tc.balance, acc.Balance.Uint64())
		})
	}
}
