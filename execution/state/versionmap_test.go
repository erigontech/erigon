package state

import (
	"fmt"
	"math/big"
	"math/rand"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

var randomness = rand.Intn(10) + 10

// valueFor returns a typed test value matching the AccountPath's value-type
// contract enforced by the typed AddressEntry. Tests pass the path so the
// VersionMap stores type-correct values without runtime conversion errors.
// Most tests pass AddressPath since the original byte-based helper was used
// almost exclusively for AddressPath; per-path-specific tests pass their path.
func valueFor(path AccountPath, txIdx, inc int) any {
	seed := uint64(txIdx*100 + inc)
	switch path {
	case BalancePath, StoragePath:
		return *uint256.NewInt(seed)
	case NoncePath, IncarnationPath:
		return seed
	case CodeSizePath:
		return int(seed)
	case SelfDestructPath, CreateContractPath:
		return (txIdx+inc)%2 == 1
	case CodePath:
		return accounts.NewCode(fmt.Appendf(nil, "%ver:%ver:%ver", txIdx*5, txIdx+inc, inc*5))
	case CodeHashPath:
		var h common.Hash
		h[0] = byte(txIdx)
		h[1] = byte(inc)
		return accounts.InternCodeHash(h)
	case AddressPath:
		a := &accounts.Account{}
		a.Balance.SetUint64(seed)
		return a
	}
	return nil
}

func getAddress(i int) accounts.Address {
	addr := common.BigToAddress(big.NewInt(int64(i % randomness)))
	return accounts.InternAddress(addr)
}

// writeFor dispatches a typed Write by path so the path-parameterized tests
// keep driving the VersionMap through one call shape after the generic
// Write(data any) primitive was removed.
func writeFor(vm *VersionMap, addr accounts.Address, path AccountPath, key accounts.StorageKey, v Version, value any, complete bool) {
	switch path {
	case AddressPath:
		vm.WriteAddress(addr, v, value.(*accounts.Account), complete)
	case SelfDestructPath:
		vm.WriteSelfDestruct(addr, v, value.(bool), complete)
	case BalancePath:
		vm.WriteBalance(addr, v, value.(uint256.Int), complete)
	case NoncePath:
		vm.WriteNonce(addr, v, value.(uint64), complete)
	case IncarnationPath:
		vm.WriteIncarnation(addr, v, value.(uint64), complete)
	case CodePath:
		vm.WriteCode(addr, v, value.(accounts.Code), complete)
	case CodeHashPath:
		vm.WriteCodeHash(addr, v, value.(accounts.CodeHash), complete)
	case CodeSizePath:
		vm.WriteCodeSize(addr, v, value.(int), complete)
	case CreateContractPath:
		vm.WriteCreateContract(addr, v, value.(bool), complete)
	case StoragePath:
		vm.WriteStorage(addr, key, v, value.(uint256.Int), complete)
	default:
		panic(fmt.Sprintf("writeFor: unhandled path %s", path))
	}
}

// readFor dispatches a typed Read by path, returning the typed value as any
// alongside the ReadResult metadata.
func readFor(vm *VersionMap, addr accounts.Address, path AccountPath, key accounts.StorageKey, txIdx int) (any, ReadResult, bool) {
	switch path {
	case AddressPath:
		return vm.ReadAddress(addr, txIdx)
	case SelfDestructPath:
		return vm.ReadSelfDestruct(addr, txIdx)
	case BalancePath:
		return vm.ReadBalance(addr, txIdx)
	case NoncePath:
		return vm.ReadNonce(addr, txIdx)
	case IncarnationPath:
		return vm.ReadIncarnation(addr, txIdx)
	case CodePath:
		return vm.ReadCode(addr, txIdx)
	case CodeHashPath:
		return vm.ReadCodeHash(addr, txIdx)
	case CodeSizePath:
		return vm.ReadCodeSize(addr, txIdx)
	case CreateContractPath:
		return vm.ReadCreateContract(addr, txIdx)
	case StoragePath:
		return vm.ReadStorage(addr, key, txIdx)
	default:
		panic(fmt.Sprintf("readFor: unhandled path %s", path))
	}
}

func TestHelperFunctions(t *testing.T) {
	t.Parallel()

	ap1 := getAddress(1)
	ap2 := getAddress(2)

	mvh := NewVersionMap(nil)

	writeFor(mvh, ap1, AddressPath, accounts.NilKey, Version{0, 0, 0, 1}, valueFor(AddressPath, 0, 1), true)
	writeFor(mvh, ap1, AddressPath, accounts.NilKey, Version{0, 0, 0, 2}, valueFor(AddressPath, 0, 2), true)
	_, res, _ := readFor(mvh, ap1, AddressPath, accounts.NilKey, 0)
	require.Equal(t, UnknownDep, res.DepIdx())
	require.Equal(t, -1, int(res.Incarnation()))
	require.Equal(t, 2, res.Status())

	writeFor(mvh, ap2, AddressPath, accounts.NilKey, Version{0, 0, 1, 1}, valueFor(AddressPath, 1, 1), true)
	writeFor(mvh, ap2, AddressPath, accounts.NilKey, Version{0, 0, 1, 2}, valueFor(AddressPath, 1, 2), true)
	_, res, _ = readFor(mvh, ap2, AddressPath, accounts.NilKey, 1)
	require.Equal(t, UnknownDep, res.DepIdx())
	require.Equal(t, -1, int(res.Incarnation()))
	require.Equal(t, 2, res.Status())

	writeFor(mvh, ap1, AddressPath, accounts.NilKey, Version{0, 0, 2, 1}, valueFor(AddressPath, 2, 1), true)
	writeFor(mvh, ap1, AddressPath, accounts.NilKey, Version{0, 0, 2, 2}, valueFor(AddressPath, 2, 2), true)
	resVal, res, _ := readFor(mvh, ap1, AddressPath, accounts.NilKey, 2)
	require.Equal(t, 0, res.DepIdx())
	require.Equal(t, 2, int(res.Incarnation()))
	require.Equal(t, valueFor(AddressPath, 0, 2), resVal)
	require.Equal(t, 0, res.Status())
}

func TestFlushMVWrite(t *testing.T) {
	t.Parallel()

	ap1 := getAddress(1)
	ap2 := getAddress(2)

	mvh := NewVersionMap(nil)

	var res ReadResult
	var resVal any

	// A WriteSet holds at most one AddressPath cell per address, so each
	// versioned write is flushed in its own WriteSet to reproduce the
	// accumulation TestMVWriteRead drives through sequential Write calls.
	flushAddress := func(addr accounts.Address, ver Version) {
		ws := &WriteSet{}
		ws.SetAddress(addr, &VersionedWrite[*accounts.Account]{
			WriteHeader: WriteHeader{Address: addr, Path: AddressPath, Version: ver},
			Val:         valueFor(AddressPath, ver.TxIndex, int(ver.Incarnation)).(*accounts.Account),
		})
		mvh.FlushWrites(ws, true)
	}

	flushAddress(ap1, Version{0, 0, 0, 1})
	flushAddress(ap1, Version{0, 0, 0, 2})
	flushAddress(ap2, Version{0, 0, 1, 1})
	flushAddress(ap2, Version{0, 0, 1, 2})
	flushAddress(ap1, Version{0, 0, 2, 1})
	flushAddress(ap1, Version{0, 0, 2, 2})

	_, res, _ = readFor(mvh, ap1, AddressPath, accounts.NilKey, 0)
	require.Equal(t, UnknownDep, res.DepIdx())
	require.Equal(t, -1, int(res.Incarnation()))
	require.Equal(t, 2, res.Status())

	_, res, _ = readFor(mvh, ap2, AddressPath, accounts.NilKey, 1)
	require.Equal(t, UnknownDep, res.DepIdx())
	require.Equal(t, -1, int(res.Incarnation()))
	require.Equal(t, 2, res.Status())

	resVal, res, _ = readFor(mvh, ap1, AddressPath, accounts.NilKey, 2)
	require.Equal(t, 0, res.DepIdx())
	require.Equal(t, 2, int(res.Incarnation()))
	require.Equal(t, valueFor(AddressPath, 0, 2), resVal)
	require.Equal(t, 0, res.Status())
}

// TODO - handle panic

func TestLowerIncarnation(t *testing.T) {
	t.Parallel()

	ap1 := getAddress(1)

	mvh := NewVersionMap(nil)

	writeFor(mvh, ap1, AddressPath, accounts.NilKey, Version{0, 0, 0, 2}, valueFor(AddressPath, 0, 2), true)
	readFor(mvh, ap1, AddressPath, accounts.NilKey, 0)
	writeFor(mvh, ap1, AddressPath, accounts.NilKey, Version{0, 0, 1, 2}, valueFor(AddressPath, 1, 2), true)
	writeFor(mvh, ap1, AddressPath, accounts.NilKey, Version{0, 0, 0, 5}, valueFor(AddressPath, 0, 5), true)
	writeFor(mvh, ap1, AddressPath, accounts.NilKey, Version{0, 0, 1, 5}, valueFor(AddressPath, 1, 5), true)
}

func TestIncompleteWriteReadsAsEstimate(t *testing.T) {
	t.Parallel()

	ap1 := getAddress(1)

	mvh := NewVersionMap(nil)

	// A speculative (incomplete) write is born ESTIMATE: a later read observes it
	// as a dependency at incarnation -1 until the writer completes.
	writeFor(mvh, ap1, AddressPath, accounts.NilKey, Version{0, 0, 7, 2}, valueFor(AddressPath, 7, 2), false)
	_, res, _ := readFor(mvh, ap1, AddressPath, accounts.NilKey, 9)
	require.Equal(t, 7, res.depIdx)
	require.Equal(t, -1, int(res.incarnation), "an incomplete write is an estimate dependency")

	// Completing the write at a higher incarnation promotes it to a concrete value.
	writeFor(mvh, ap1, AddressPath, accounts.NilKey, Version{0, 0, 7, 4}, valueFor(AddressPath, 7, 4), true)
	resVal, res, _ := readFor(mvh, ap1, AddressPath, accounts.NilKey, 9)
	require.Equal(t, 7, res.depIdx)
	require.Equal(t, 4, int(res.incarnation), "a completed write is a concrete dependency")
	require.Equal(t, valueFor(AddressPath, 7, 4), resVal)
}

func TestMVHashMapBasics(t *testing.T) {
	t.Parallel()

	// memory locations
	ap1 := getAddress(1)
	ap2 := getAddress(2)
	ap3 := getAddress(3)

	mvh := NewVersionMap(nil)

	_, res, _ := readFor(mvh, ap1, AddressPath, accounts.NilKey, 5)
	require.Equal(t, UnknownDep, res.depIdx)

	writeFor(mvh, ap1, AddressPath, accounts.NilKey, Version{0, 0, 10, 1}, valueFor(AddressPath, 10, 1), true)

	_, res, _ = readFor(mvh, ap1, AddressPath, accounts.NilKey, 9)
	require.Equal(t, UnknownDep, res.depIdx, "reads that should go the the DB return dependency -2")
	_, res, _ = readFor(mvh, ap1, AddressPath, accounts.NilKey, 10)
	require.Equal(t, UnknownDep, res.depIdx, "Read returns entries from smaller txns, not txn 10")

	// Reads for a higher txn return the entry written by txn 10.
	resVal, res, _ := readFor(mvh, ap1, AddressPath, accounts.NilKey, 15)
	require.Equal(t, 10, res.depIdx, "reads for a higher txn return the entry written by txn 10.")
	require.Equal(t, 1, int(res.incarnation))
	require.Equal(t, valueFor(AddressPath, 10, 1), resVal)

	// More writes.
	writeFor(mvh, ap1, AddressPath, accounts.NilKey, Version{0, 0, 12, 0}, valueFor(AddressPath, 12, 0), true)
	writeFor(mvh, ap1, AddressPath, accounts.NilKey, Version{0, 0, 8, 3}, valueFor(AddressPath, 8, 3), true)

	// Verify reads.
	resVal, res, _ = readFor(mvh, ap1, AddressPath, accounts.NilKey, 15)
	require.Equal(t, 12, res.depIdx)
	require.Equal(t, 0, int(res.incarnation))
	require.Equal(t, valueFor(AddressPath, 12, 0), resVal)

	resVal, res, _ = readFor(mvh, ap1, AddressPath, accounts.NilKey, 11)
	require.Equal(t, 10, res.depIdx)
	require.Equal(t, 1, int(res.incarnation))
	require.Equal(t, valueFor(AddressPath, 10, 1), resVal)

	resVal, res, _ = readFor(mvh, ap1, AddressPath, accounts.NilKey, 10)
	require.Equal(t, 8, res.depIdx)
	require.Equal(t, 3, int(res.incarnation))
	require.Equal(t, valueFor(AddressPath, 8, 3), resVal)

	// Delete the entry written by 10, write to a different ap.
	mvh.Delete(ap1, AddressPath, accounts.NilKey, 10, true)
	writeFor(mvh, ap2, AddressPath, accounts.NilKey, Version{0, 0, 10, 2}, valueFor(AddressPath, 10, 2), true)

	// Read by txn 11 no longer observes entry from txn 10.
	resVal, res, _ = readFor(mvh, ap1, AddressPath, accounts.NilKey, 11)
	require.Equal(t, 8, res.depIdx)
	require.Equal(t, 3, int(res.incarnation))
	require.Equal(t, valueFor(AddressPath, 8, 3), resVal)

	// Reads, writes for ap2 and ap3.
	writeFor(mvh, ap2, AddressPath, accounts.NilKey, Version{0, 0, 5, 0}, valueFor(AddressPath, 5, 0), true)
	writeFor(mvh, ap3, AddressPath, accounts.NilKey, Version{0, 0, 20, 4}, valueFor(AddressPath, 20, 4), true)

	resVal, res, _ = readFor(mvh, ap2, AddressPath, accounts.NilKey, 10)
	require.Equal(t, 5, res.depIdx)
	require.Equal(t, 0, int(res.incarnation))
	require.Equal(t, valueFor(AddressPath, 5, 0), resVal)

	resVal, res, _ = readFor(mvh, ap3, AddressPath, accounts.NilKey, 21)
	require.Equal(t, 20, res.depIdx)
	require.Equal(t, 4, int(res.incarnation))
	require.Equal(t, valueFor(AddressPath, 20, 4), resVal)

	// Clear ap1 and ap3.
	mvh.Delete(ap1, AddressPath, accounts.NilKey, 12, true)
	mvh.Delete(ap1, AddressPath, accounts.NilKey, 8, true)
	mvh.Delete(ap3, AddressPath, accounts.NilKey, 20, true)

	// Reads from ap1 and ap3 go to db.
	_, res, _ = readFor(mvh, ap1, AddressPath, accounts.NilKey, 30)
	require.Equal(t, UnknownDep, res.depIdx)

	_, res, _ = readFor(mvh, ap3, AddressPath, accounts.NilKey, 30)
	require.Equal(t, UnknownDep, res.depIdx)

	// No-op delete at ap2 - doesn't panic because ap2 does exist
	mvh.Delete(ap2, AddressPath, accounts.NilKey, 11, true)

	// Read entry by txn 10 at ap2.
	resVal, res, _ = readFor(mvh, ap2, AddressPath, accounts.NilKey, 15)
	require.Equal(t, 10, res.depIdx)
	require.Equal(t, 2, int(res.incarnation))
	require.Equal(t, valueFor(AddressPath, 10, 2), resVal)
}

// TestValidateRead_HasBAL_NoBypassForAddressPath verifies that when HasBAL is
// true, AddressPath is NOT bypassed — a new MVReadResultDone entry on
// AddressPath means a real state change (e.g. account creation) from a
// concurrent worker, and the read must be invalidated.
func TestValidateRead_HasBAL_NoBypassForAddressPath(t *testing.T) {
	t.Parallel()

	addr := getAddress(42)
	checkVersionEqual := func(readVersion, writeVersion Version) VersionValidity {
		if readVersion == writeVersion {
			return VersionValid
		}
		return VersionInvalid
	}

	vm := NewVersionMap(nil)
	vm.HasBAL = true

	// A concurrent worker wrote to AddressPath at txIndex 0.
	writeFor(vm, addr, AddressPath, accounts.NilKey, Version{TxIndex: 0, Incarnation: 1}, valueFor(AddressPath, 0, 1), true)

	// Tx 2 originally read from storage (no map entry at execution time).
	io := NewVersionedIO(2)
	rs := ReadSet{}
	rs.SetAddress(addr, VersionedRead[AccountView]{
		ReadHeader: ReadHeader{Source: StorageRead, Version: Version{TxIndex: 2, Incarnation: 1}},
	})
	io.RecordReads(Version{TxIndex: 2, Incarnation: 1}, rs)

	valid := vm.ValidateVersion(2, io, checkVersionEqual, false, "")
	require.Equal(t, VersionInvalid, valid,
		"HasBAL should NOT bypass invalidation for AddressPath — new entry means real state change")
}

// TestValidateRead_NoHasBAL_InvalidatesAllPaths verifies the baseline behavior
// without HasBAL: any StorageRead that now finds a MVReadResultDone entry
// should be invalidated, regardless of path.
func TestValidateRead_NoHasBAL_InvalidatesAllPaths(t *testing.T) {
	t.Parallel()

	addr := getAddress(42)
	checkVersionEqual := func(readVersion, writeVersion Version) VersionValidity {
		if readVersion == writeVersion {
			return VersionValid
		}
		return VersionInvalid
	}

	for _, path := range []AccountPath{BalancePath, NoncePath, AddressPath} {
		t.Run(path.String(), func(t *testing.T) {
			vm := NewVersionMap(nil) // HasBAL = false
			require.False(t, vm.HasBAL)

			// A concurrent worker wrote at txIndex 0.
			writeFor(vm, addr, path, accounts.NilKey, Version{TxIndex: 0, Incarnation: 1}, valueFor(path, 0, 1), true)

			// Tx 2 originally read from storage (no map entry).
			io := NewVersionedIO(2)
			rs := ReadSet{}
			rs.SetHeader(addr, path, accounts.NilKey, ReadHeader{Source: StorageRead, Version: Version{TxIndex: 2, Incarnation: 1}})
			io.RecordReads(Version{TxIndex: 2, Incarnation: 1}, rs)

			valid := vm.ValidateVersion(2, io, checkVersionEqual, false, "")
			require.Equal(t, VersionInvalid, valid,
				"without HasBAL, StorageRead finding MVReadResultDone should invalidate for %s", path)
		})
	}
}

const complexityTestEntries = 100_000

func TestTimeComplexity(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()

	// reads and writes that cycle through 10-19 addresses, so each address builds a version history
	mvh1 := NewVersionMap(nil)

	for i := range complexityTestEntries {
		ap1 := getAddress(i)
		writeFor(mvh1, ap1, AddressPath, accounts.NilKey, Version{0, 0, i, 1}, valueFor(AddressPath, i, 1), true)
		readFor(mvh1, ap1, AddressPath, accounts.NilKey, i)
	}

	// reads and writes with dependency at the same memory location
	mvh2 := NewVersionMap(nil)
	ap2 := getAddress(2)

	for i := range complexityTestEntries {
		writeFor(mvh2, ap2, AddressPath, accounts.NilKey, Version{0, 0, i, 1}, valueFor(AddressPath, i, 1), true)
		readFor(mvh2, ap2, AddressPath, accounts.NilKey, i)
	}
}

func TestWriteTimeSameLocationDifferentTxnIdx(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()

	mvh1 := NewVersionMap(nil)
	ap1 := getAddress(1)

	for i := range complexityTestEntries {
		writeFor(mvh1, ap1, AddressPath, accounts.NilKey, Version{0, 0, i, 1}, valueFor(AddressPath, i, 1), true)
	}
}

func TestWriteTimeSameLocationSameTxnIdx(t *testing.T) {
	t.Parallel()

	mvh1 := NewVersionMap(nil)
	ap1 := getAddress(1)

	// Incarnation is int16; a tx never re-executes past ~task-count anyway (the
	// scheduler gives up well before), so this hot-cell throughput loop stays inside
	// the type's range rather than exercising an impossible incarnation count.
	for i := range 30000 {
		writeFor(mvh1, ap1, AddressPath, accounts.NilKey, Version{0, 0, 1, Incarnation(i)}, valueFor(AddressPath, i, 1), true)
	}
}

func TestWriteTimeDifferentLocation(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()

	mvh1 := NewVersionMap(nil)

	for i := range complexityTestEntries {
		ap1 := getAddress(i)
		writeFor(mvh1, ap1, AddressPath, accounts.NilKey, Version{0, 0, i, 1}, valueFor(AddressPath, i, 1), true)
	}
}

func TestReadTimeSameLocation(t *testing.T) {
	t.Parallel()

	mvh1 := NewVersionMap(nil)
	ap1 := getAddress(1)

	writeFor(mvh1, ap1, AddressPath, accounts.NilKey, Version{0, 0, 1, 1}, valueFor(AddressPath, 1, 1), true)

	for range 1000000 {
		readFor(mvh1, ap1, AddressPath, accounts.NilKey, 2)
	}
}

// TestValidateRead_StoragePath_RemovalUnderBALSubsumed pins that the removal case the old
// balTrusted + selfDestructInRange special case handled is subsumed by checkVersion: under
// BAL, a cold origin read (version {originIndex}) of a slot later self-destructed is
// invalidated because the live wipe anchor's version mismatches the origin's. The removal
// cannot appear in the BAL (EIP-7928 has no removal field), yet version validation catches
// it with no value compare and no BAL-specific exemption.
func TestValidateRead_StoragePath_RemovalUnderBALSubsumed(t *testing.T) {
	t.Parallel()

	addr := getAddress(42)
	key := accounts.InternKey(common.BigToHash(big.NewInt(7)))

	vm := NewVersionMap(nil)
	vm.HasBAL = true
	vm.StoreOriginStorage(addr, key, *uint256.NewInt(100))
	// A self-destruct at tx3 with no revival wipes the account's pre-block storage.
	writeFor(vm, addr, SelfDestructPath, accounts.NilKey, Version{TxIndex: 3, Incarnation: 1}, true, true)

	io := NewVersionedIO(10)
	rs := ReadSet{}
	rs.SetStorage(addr, key, VersionedRead[uint256.Int]{
		ReadHeader: ReadHeader{Source: StorageRead, Version: Version{TxIndex: originIndex}},
		Val:        *uint256.NewInt(100),
	})
	io.RecordReads(Version{TxIndex: 5, Incarnation: 1}, rs)

	// The validator stands on the wipe anchor (tx3), not the origin — so the cold origin
	// read version-mismatches and is rejected, even with HasBAL set.
	_, live, _, _ := liveStorageValue(vm, addr, key, 5)
	require.Equal(t, 3, live.Version().TxIndex, "the live anchor is the wipe (tx3), not the origin")
	require.Equal(t, VersionInvalid, vm.ValidateVersion(5, io, checkVersionEqual, false, ""),
		"a cold origin read under a later destruct invalidates by version even under BAL")
}

// TestOneValuePerVersion_WriteSideForbidsValueChange proves the invariant that lets
// version-only OCC validation stand alone: a value can only change by re-execution,
// which bumps the incarnation, so a (TxIndex, Incarnation) uniquely identifies one
// value. Completing a published version with a different value is therefore a
// one-value-per-version violation and panics under assert. Because a version-
// consistent read is thus always value-consistent, no read-side re-check of the
// value is required for correctness.
func TestOneValuePerVersion_WriteSideForbidsValueChange(t *testing.T) {
	// Not parallel: this test toggles the process-global dbg.AssertEnabled, which
	// markCellComplete reads from other tests' MarkWritesComplete calls.
	defer func(prev bool) { dbg.AssertEnabled = prev }(dbg.AssertEnabled)
	dbg.AssertEnabled = true

	addr := getAddress(44)
	vm := NewVersionMap(nil)

	// Publish TX 5's balance at (5,1) = 100: the speculative value a later reader consumes.
	published := newWriteSet(
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: 5, Incarnation: 1}}, Val: *uint256.NewInt(100)},
	)
	vm.FlushWrites(published, false)

	// Completing that same version with a different value is exactly the divergence a
	// read-side value check would have caught. The write side rejects it outright, so
	// the divergence can never reach a committed state for a reader to observe.
	diverged := newWriteSet(
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: 5, Incarnation: 1}}, Val: *uint256.NewInt(42)},
	)
	require.Panics(t, func() { vm.MarkWritesComplete(diverged) },
		"a changed value at a published version must panic — one value per version")
}

// TestOneValuePerVersion_StorageCellForbidsValueChange is the storage analog: completing a
// published storage cell with a different value at the same (TxIndex, Incarnation) panics.
// This is what lets storage-read validation stand on version alone — a version uniquely
// identifies one value, so a version-equal read is value-equal with no read-side compare.
func TestOneValuePerVersion_StorageCellForbidsValueChange(t *testing.T) {
	defer func(prev bool) { dbg.AssertEnabled = prev }(dbg.AssertEnabled)
	dbg.AssertEnabled = true

	addr := getAddress(54)
	key := accounts.InternKey(common.BigToHash(big.NewInt(7)))
	vm := NewVersionMap(nil)

	published := newWriteSet(
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: StoragePath, Key: key, Version: Version{TxIndex: 5, Incarnation: 1}}, Val: *uint256.NewInt(100)},
	)
	vm.FlushWrites(published, false)

	diverged := newWriteSet(
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: StoragePath, Key: key, Version: Version{TxIndex: 5, Incarnation: 1}}, Val: *uint256.NewInt(200)},
	)
	require.Panics(t, func() { vm.MarkWritesComplete(diverged) },
		"a changed storage value at a published version must panic — one value per version")
}

// A fresh CREATE tx (CreateContract + Incarnation, no self-destruct) that re-executes with the
// same field value must not re-version its value cells: the structural paths bump, but Balance
// keeps its incarnation (no-bump), so later readers that bound to it stay valid instead of
// cascading into re-execution. A self-destruct this tx is the one case that disqualifies the
// no-bump — a reincarnation can leave a field coincidentally equal across the removal.
func TestNoBump_ValuePathKeepsVersionUnlessSelfDestructed(t *testing.T) {
	t.Parallel()
	// A tx that creates a contract (CreateContract + Incarnation) and, when withSD, also
	// self-destructs it — writing balance 100 each time.
	flush := func(vm *VersionMap, addr accounts.Address, inc Incarnation, withSD bool) {
		v := Version{TxIndex: 5, Incarnation: inc}
		ws := &WriteSet{}
		ws.SetBalance(addr, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: v}, Val: *uint256.NewInt(100)})
		ws.SetCreateContract(addr, &VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: CreateContractPath, Version: v}, Val: true})
		ws.SetIncarnation(addr, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: IncarnationPath, Version: v}, Val: 1})
		if withSD {
			ws.SetSelfDestruct(addr, &VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath, Version: v}, Val: true})
		}
		vm.FlushWrites(ws, false)
	}
	balCellInc := func(vm *VersionMap, addr accounts.Address) Incarnation {
		e := vm.load(addr)
		require.NotNil(t, e)
		c, ok := e.Balance.Get(5)
		require.True(t, ok, "a balance cell exists at txIndex 5")
		return c.loadInc()
	}

	t.Run("fresh create equal-value re-exec keeps the balance cell version", func(t *testing.T) {
		t.Parallel()
		addr := getAddress(80)
		vm := NewVersionMap(nil)
		flush(vm, addr, 0, false)
		flush(vm, addr, 1, false) // re-exec with the same balance at a fresh incarnation
		require.Equal(t, Incarnation(0), balCellInc(vm, addr),
			"a fresh create's equal-value re-exec no-bumps the balance, keeping incarnation 0 so readers stay valid")
	})

	t.Run("self-destruct this tx bumps the balance cell despite an equal value", func(t *testing.T) {
		t.Parallel()
		addr := getAddress(81)
		vm := NewVersionMap(nil)
		flush(vm, addr, 0, true)
		flush(vm, addr, 1, true) // re-exec with a coincidentally equal balance
		require.Equal(t, Incarnation(1), balCellInc(vm, addr),
			"a self-destruct this tx disqualifies the no-bump, so the balance cell re-versions")
	})
}

// CreateAccount writes a SelfDestruct=false marker. For a fresh address that marker
// is not a removal, so an equal-value re-exec keeps the balance version. After a
// destruct in an earlier tx it is a reincarnation, so the balance re-versions.
func TestNoBump_CreateAccountMarker(t *testing.T) {
	t.Parallel()
	createWrites := func(vm *VersionMap, addr accounts.Address, inc Incarnation) *WriteSet {
		ts := NewWithVersionMap(newAccountStateReader(), vm)
		ts.WithTxContext(1, 5)
		ts.SetVersion(inc)
		require.NoError(t, ts.CreateAccount(addr, true))
		require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(100), tracing.BalanceChangeUnspecified))
		writes, err := ts.FinalizedWrites(&chain.Rules{})
		require.NoError(t, err)
		sd, ok := writes.selfDestruct[addr]
		require.True(t, ok && !sd.Val, "CreateAccount writes a SelfDestruct=false marker")
		return writes
	}
	balCellInc := func(vm *VersionMap, addr accounts.Address) Incarnation {
		c, ok := vm.load(addr).Balance.Get(5)
		require.True(t, ok)
		return c.loadInc()
	}

	t.Run("fresh address keeps the balance version", func(t *testing.T) {
		t.Parallel()
		addr := getAddress(82)
		vm := NewVersionMap(nil)
		vm.FlushWrites(createWrites(vm, addr, 0), false)
		vm.FlushWrites(createWrites(vm, addr, 1), false)
		require.Equal(t, Incarnation(0), balCellInc(vm, addr))
	})

	t.Run("revival after an earlier destruct re-versions the balance", func(t *testing.T) {
		t.Parallel()
		addr := getAddress(83)
		vm := NewVersionMap(nil)
		writeFor(vm, addr, SelfDestructPath, accounts.NilKey, Version{TxIndex: 3}, true, true)
		vm.FlushWrites(createWrites(vm, addr, 0), false)
		vm.FlushWrites(createWrites(vm, addr, 1), false)
		require.Equal(t, Incarnation(1), balCellInc(vm, addr))
	})
}

// The finalize flush (complete) of an equal value must keep the incarnation that the
// Estimate re-flush kept, or the readers bound to it re-execute at commit.
func TestNoBump_CompleteFlushKeepsEqualValueVersion(t *testing.T) {
	t.Parallel()
	addr := getAddress(84)
	flush := func(vm *VersionMap, inc Incarnation, val uint64, complete bool) {
		ws := &WriteSet{}
		ws.SetBalance(addr, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: Version{TxIndex: 5, Incarnation: inc}}, Val: *uint256.NewInt(val)})
		vm.FlushWrites(ws, complete)
	}
	cell := func(vm *VersionMap) *WriteCell[uint256.Int] {
		c, ok := vm.load(addr).Balance.Get(5)
		require.True(t, ok)
		return c
	}

	vm := NewVersionMap(nil)
	flush(vm, 0, 100, false)
	flush(vm, 1, 100, false)
	flush(vm, 1, 100, true)
	require.Equal(t, Incarnation(0), cell(vm).loadInc(), "an equal value at commit keeps the version")
	require.Equal(t, FlagDone, cell(vm).loadFlag())

	vm = NewVersionMap(nil)
	flush(vm, 0, 100, false)
	flush(vm, 1, 100, false)
	flush(vm, 1, 101, true)
	require.Equal(t, Incarnation(1), cell(vm).loadInc(), "a changed value at commit re-versions")
}

// TestOriginStorageIsWriteOnce pins the other half of the structural guarantee: the
// committed origin a cold read anchors on (version {originIndex,0}) is immutable. A second
// store with a different value is ignored, so the origin version maps to one value — a cold
// read that version-matches the origin is value-matched, no read-side compare needed.
func TestOriginStorageIsWriteOnce(t *testing.T) {
	t.Parallel()
	addr := getAddress(55)
	key := accounts.InternKey(common.BigToHash(big.NewInt(7)))
	vm := NewVersionMap(nil)

	vm.StoreOriginStorage(addr, key, *uint256.NewInt(100))
	vm.StoreOriginStorage(addr, key, *uint256.NewInt(200)) // ignored: origin is write-once

	val, rr, ok := vm.ReadStorage(addr, key, 10)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(100), val, "the origin keeps its first value; a later store cannot change it")
	require.Equal(t, originIndex, rr.Version().TxIndex, "and it resolves at the origin version")
}

func checkVersionEqual(readVersion, writeVersion Version) VersionValidity {
	if readVersion == writeVersion {
		return VersionValid
	}
	return VersionInvalid
}

// A cold storage read anchored on the published origin, with nothing shadowing it, stays
// valid: its recorded origin version equals the live origin version, and the live value
// still equals what the read saw.
func TestValidateRead_StoragePath_ColdOriginRead_StaysValid(t *testing.T) {
	t.Parallel()
	addr := getAddress(56)
	key := accounts.InternKey(common.BigToHash(big.NewInt(7)))
	origin := *uint256.NewInt(100)

	vm := NewVersionMap(nil)
	vm.StoreOriginStorage(addr, key, origin)

	io := NewVersionedIO(10)
	rs := ReadSet{}
	rs.SetStorage(addr, key, VersionedRead[uint256.Int]{
		ReadHeader: ReadHeader{Source: StorageRead, Version: Version{TxIndex: originIndex}},
		Val:        origin,
	})
	io.RecordReads(Version{TxIndex: 10, Incarnation: 1}, rs)

	liveVal, _, ok := vm.ReadStorage(addr, key, 10)
	require.True(t, ok)
	require.Equal(t, origin, liveVal, "the live value still equals the origin the read saw")
	require.Equal(t, VersionValid, vm.ValidateVersion(10, io, checkVersionEqual, false, ""),
		"a cold read of the unchanged origin validates on version alone")
}

// A cold read of the pre-block origin is stale once any later write moves the slot's
// version — even a net-zero (ValueUnchanged) write that re-published a value different from
// what the cold read saw. The version moved, so the read must re-execute; the live value
// proves the stale origin read must not stand, with no value compare in the code.
func TestValidateRead_StoragePath_StaleColdRead_InvalidByVersion(t *testing.T) {
	t.Parallel()
	addr := getAddress(57)
	key := accounts.InternKey(common.BigToHash(big.NewInt(7)))

	vm := NewVersionMap(nil)
	vm.StoreOriginStorage(addr, key, *uint256.NewInt(100))
	shadow := newWriteSet(
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: StoragePath, Key: key, Version: Version{TxIndex: 5, Incarnation: 1}, valStatus: ValueUnchanged}, Val: *uint256.NewInt(200)},
	)
	vm.FlushWrites(shadow, true)

	io := NewVersionedIO(10)
	rs := ReadSet{}
	rs.SetStorage(addr, key, VersionedRead[uint256.Int]{
		ReadHeader: ReadHeader{Source: StorageRead, Version: Version{TxIndex: originIndex}},
		Val:        *uint256.NewInt(100),
	})
	io.RecordReads(Version{TxIndex: 10, Incarnation: 1}, rs)

	liveVal, _, ok := vm.ReadStorage(addr, key, 10)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(200), liveVal, "the live value (200) diverged from the stale cold read (100)")
	require.Equal(t, VersionInvalid, vm.ValidateVersion(10, io, checkVersionEqual, false, ""),
		"the stale cold read is rejected on version alone, despite the shadow cell being net-zero")
}

// TestFlushEstimate_ValidTxNotMarkedEstimate verifies that when
// FlushWrites is called with complete=true for a valid TX,
// the entries are FlagDone (not FlagEstimate). This is critical:
// marking valid TX writes as Estimate causes downstream TXs to
// abort with ErrDependency, leading to livelocks.
func TestFlushEstimate_ValidTxNotMarkedEstimate(t *testing.T) {
	t.Parallel()

	addr := getAddress(42)
	vm := NewVersionMap(nil)

	// Simulate: TX 5 is valid, flushed as Done (complete=true).
	writes := newWriteSet(
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: 5, Incarnation: 1}}, Val: *uint256.NewInt(100)},
	)
	vm.FlushWrites(writes, true)

	// TX 10 reads should see FlagDone → MVReadResultDone.
	_, res, _ := readFor(vm, addr, BalancePath, accounts.NilKey, 10)
	require.Equal(t, MVReadResultDone, res.Status(),
		"valid TX flush should produce Done entries, not Estimate")
	require.Equal(t, 5, res.DepIdx())
	require.Equal(t, 1, int(res.Incarnation()))

	// Simulate: TX 7 is invalid, flushed as Estimate (complete=false).
	writes2 := newWriteSet(
		&VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: addr, Path: NoncePath, Key: accounts.NilKey, Version: Version{TxIndex: 7, Incarnation: 2}}, Val: uint64(5)},
	)
	vm.FlushWrites(writes2, false)

	// TX 10 reads NoncePath should see FlagEstimate → MVReadResultDependency.
	_, res2, _ := readFor(vm, addr, NoncePath, accounts.NilKey, 10)
	require.Equal(t, MVReadResultDependency, res2.Status(),
		"invalid TX flush should produce Estimate entries")
	require.Equal(t, 7, res2.DepIdx())
}

func TestFlushEstimateRacingMarkWritesCompleteKeepsDone(t *testing.T) {
	prevAssert := dbg.AssertEnabled
	dbg.AssertEnabled = false
	t.Cleanup(func() { dbg.AssertEnabled = prevAssert })

	addr := getAddress(45)
	vm := NewVersionMap(nil)
	writes := newWriteSet(
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: Version{TxIndex: 5, Incarnation: 1}}, Val: *uint256.NewInt(100)},
	)
	rerun := newWriteSet(cloneVW(writes.balance[addr]))
	vm.FlushWrites(writes, false)
	vm.MarkWritesValidated(writes, nil)
	cell := writes.balance[addr].cell
	const iterations = 10000
	downgraded := 0
	for range iterations {
		cell.setState(1, FlagValidated)
		var ready atomic.Int32
		var workers sync.WaitGroup
		workers.Go(func() {
			ready.Add(1)
			for ready.Load() != 2 {
				runtime.Gosched()
			}
			for range 16 {
				vm.FlushWrites(rerun, false)
			}
		})
		workers.Go(func() {
			ready.Add(1)
			for ready.Load() != 2 {
				runtime.Gosched()
			}
			runtime.Gosched()
			vm.MarkWritesComplete(writes)
		})
		workers.Wait()
		if cell.loadFlag() != FlagDone {
			downgraded++
		}
	}
	require.Zerof(t, downgraded, "%d of %d iterations downgraded Done", downgraded, iterations)
}

func TestMarkWritesCompleteRunsUnderReadersOfTheEntry(t *testing.T) {
	t.Parallel()

	addr := getAddress(45)
	vm := NewVersionMap(nil)
	writes := newWriteSet(
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: 5, Incarnation: 1}}, Val: *uint256.NewInt(100)},
	)
	vm.FlushWrites(writes, false)

	e := vm.load(addr)
	e.mu.RLock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		vm.MarkWritesComplete(writes)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		e.mu.RUnlock()
		t.Fatal("MarkWritesComplete waited for a reader of the entry")
	}
	e.mu.RUnlock()

	v, res, _ := readFor(vm, addr, BalancePath, accounts.NilKey, 10)
	require.Equal(t, MVReadResultDone, res.Status())
	require.Equal(t, 1, int(res.Incarnation()))
	require.Equal(t, *uint256.NewInt(100), v)
}

// TestMarkWritesComplete_FlagFlipPreservesValue verifies the commit-boundary
// Estimate→Done transition advances only the status, leaving the speculative
// value intact. It also checks that the assert-gated consistency checks fire
// under ERIGON_ASSERT, and that a missing cell always fails.
func TestMarkWritesComplete_FlagFlipPreservesValue(t *testing.T) {
	addr := getAddress(46)
	vm := NewVersionMap(nil)

	// Worker flushes TX 5's write as an Estimate (the speculative publish).
	writes := newWriteSet(
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: 5, Incarnation: 1}}, Val: *uint256.NewInt(100)},
	)
	vm.FlushWrites(writes, false)

	_, res, _ := readFor(vm, addr, BalancePath, accounts.NilKey, 10)
	require.Equal(t, MVReadResultDependency, res.Status(), "estimate flush reads back as a dependency")

	// Advance to Done without rewriting the value — production path, no asserts.
	vm.MarkWritesComplete(writes)

	val, res2, _ := readFor(vm, addr, BalancePath, accounts.NilKey, 10)
	require.Equal(t, MVReadResultDone, res2.Status(), "MarkWritesComplete must advance Estimate to Done")
	require.Equal(t, 5, res2.DepIdx())
	require.Equal(t, 1, int(res2.Incarnation()))
	require.Equal(t, *uint256.NewInt(100), val, "the flag flip must not change the value")

	// A missing Estimate cell always fails (structural, not assert-gated).
	missing := newWriteSet(
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: getAddress(47), Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: 5, Incarnation: 1}}, Val: *uint256.NewInt(100)},
	)
	require.Panics(t, func() { vm.MarkWritesComplete(missing) }, "completing a missing cell must panic")

	// The consistency checks (changed value, stale incarnation) are assert-gated.
	defer func(prev bool) { dbg.AssertEnabled = prev }(dbg.AssertEnabled)
	dbg.AssertEnabled = true

	mismatch := newWriteSet(
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: 5, Incarnation: 1}}, Val: *uint256.NewInt(999)},
	)
	require.Panics(t, func() { vm.MarkWritesComplete(mismatch) },
		"completing with a changed value must panic under assert")

	// Only a cell NEWER than the committing run is a violation: the equal-value
	// write-side no-bump leaves the cell at an earlier incarnation on purpose.
	staleRun := newWriteSet(
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: 5, Incarnation: 0}}, Val: *uint256.NewInt(100)},
	)
	require.Panics(t, func() { vm.MarkWritesComplete(staleRun) },
		"completing a run older than the cell must panic under assert")

	laterRun := newWriteSet(
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: 5, Incarnation: 2}}, Val: *uint256.NewInt(100)},
	)
	require.NotPanics(t, func() { vm.MarkWritesComplete(laterRun) },
		"a cell kept at an earlier incarnation by the no-bump rule is legitimate")
}

func validateEqualVersion(readVersion, writeVersion Version) VersionValidity {
	if readVersion == writeVersion {
		return VersionValid
	}
	return VersionInvalid
}

type fixedAccountReader struct {
	minimalStateReader
	acc *accounts.Account
}

func (r *fixedAccountReader) ReadAccountData(accounts.Address) (*accounts.Account, error) {
	return r.acc, nil
}

// TestValidateRead_PriorAccountCreation_DetectedViaIncarnationPath covers the
// validateReadImpl AddressPath→IncarnationPath cross-check (versionmap.go): a
// prior tx created the account (writing IncarnationPath, which the BAL does not
// pre-populate), so a speculative storage-fallback AddressPath read is stale and
// must invalidate. Restored after the typed-vio rework removed the original.
func TestValidateRead_PriorAccountCreation_DetectedViaIncarnationPath(t *testing.T) {
	t.Parallel()
	addr := getAddress(99)

	vm := NewVersionMap(nil)
	vm.HasBAL = true
	// Post-flush state after tx 0 creates the account: BAL pre-populated
	// Balance/Nonce/CodeHash; the worker additionally flushed Incarnation
	// (CreateAccount writes it, BAL does not). AddressPath was BAL-filtered out.
	writeFor(vm, addr, BalancePath, accounts.NilKey, Version{TxIndex: 0, Incarnation: 0}, *uint256.NewInt(1_000), true)
	writeFor(vm, addr, NoncePath, accounts.NilKey, Version{TxIndex: 0, Incarnation: 0}, uint64(0), true)
	writeFor(vm, addr, IncarnationPath, accounts.NilKey, Version{TxIndex: 0, Incarnation: 0}, uint64(1), true)

	// Tx 1 speculatively read AddressPath from storage (no map entry at exec).
	io := NewVersionedIO(2)
	rs := ReadSet{}
	rs.SetAddress(addr, VersionedRead[AccountView]{
		ReadHeader: ReadHeader{Source: StorageRead, Version: UnknownVersion},
	})
	io.RecordReads(Version{TxIndex: 1, Incarnation: 0}, rs)

	require.Equal(t, VersionInvalid, vm.ValidateVersion(1, io, validateEqualVersion, false, ""),
		"a prior IncarnationPath write (account created) must invalidate the stale AddressPath storage read")
}

// TestValidateRead_SDStaleness_InvalidatesPreDestructRead covers the
// validateReadImpl SD-staleness branch: a later tx self-destructed the account
// with no revival, so a version-consistent pre-destruct BalancePath read is
// stale and must invalidate. Restored after the typed-vio rework.
func TestValidateRead_SDStaleness_InvalidatesPreDestructRead(t *testing.T) {
	t.Parallel()
	addr := getAddress(77)

	vm := NewVersionMap(nil)
	writeFor(vm, addr, BalancePath, accounts.NilKey, Version{TxIndex: 0, Incarnation: 0}, *uint256.NewInt(1_000), true)
	writeFor(vm, addr, SelfDestructPath, accounts.NilKey, Version{TxIndex: 2, Incarnation: 0}, true, true)

	// Tx 5 read BalancePath as a MapRead at (0,0) — consistent on Balance alone,
	// but stale because tx 2's destruct came after.
	io := NewVersionedIO(5)
	rs := ReadSet{}
	rs.SetBalance(addr, VersionedRead[uint256.Int]{
		ReadHeader: ReadHeader{Source: MapRead, Version: Version{TxIndex: 0, Incarnation: 0}},
		Val:        *uint256.NewInt(1_000),
	})
	io.RecordReads(Version{TxIndex: 5, Incarnation: 0}, rs)

	require.Equal(t, VersionInvalid, vm.ValidateVersion(5, io, validateEqualVersion, false, ""),
		"a later self-destruct with no revival must invalidate the pre-destruct BalancePath read")
}

// TestValidateRead_SDStaleness_RevivalKeepsReadValid is the converse: a revival
// write (NoncePath) after the destruct re-creates the account, so the
// pre-destruct read stays valid. Guards the revivalLimit branch.
func TestValidateRead_SDStaleness_RevivalKeepsReadValid(t *testing.T) {
	t.Parallel()
	addr := getAddress(78)

	vm := NewVersionMap(nil)
	writeFor(vm, addr, BalancePath, accounts.NilKey, Version{TxIndex: 0, Incarnation: 0}, *uint256.NewInt(1_000), true)
	writeFor(vm, addr, SelfDestructPath, accounts.NilKey, Version{TxIndex: 2, Incarnation: 0}, true, true)
	writeFor(vm, addr, NoncePath, accounts.NilKey, Version{TxIndex: 3, Incarnation: 0}, uint64(1), true)

	io := NewVersionedIO(5)
	rs := ReadSet{}
	rs.SetBalance(addr, VersionedRead[uint256.Int]{
		ReadHeader: ReadHeader{Source: MapRead, Version: Version{TxIndex: 0, Incarnation: 0}},
		Val:        *uint256.NewInt(1_000),
	})
	io.RecordReads(Version{TxIndex: 5, Incarnation: 0}, rs)

	require.Equal(t, VersionValid, vm.ValidateVersion(5, io, validateEqualVersion, false, ""),
		"a revival write after the destruct re-creates the account — the read stays valid")
}

// TestValidateRead_BALStorage_InvalidatedByInRangeRemoval pins the consensus fix: on a
// BAL block, a storage slot served from the committed origin is trusted only while the
// account lives. A Done self-destruct between the origin read and the validating tx wipes
// the slot, so the origin read is stale and must invalidate — EIP-7928 carries no removal
// field, so the BAL exemption cannot cover an in-range removal. Fails on main (which
// validates the origin read), passes here.
func TestValidateRead_BALStorage_InvalidatedByInRangeRemoval(t *testing.T) {
	t.Parallel()
	addr := getAddress(123)
	key := accounts.InternKey(common.BigToHash(big.NewInt(1)))

	vm := NewVersionMap(nil)
	vm.HasBAL = true
	// Committed-origin slot value (seeded at originIndex) and a Done self-destruct at tx 3.
	writeFor(vm, addr, StoragePath, key, Version{TxIndex: originIndex, Incarnation: 0}, *uint256.NewInt(7), true)
	writeFor(vm, addr, SelfDestructPath, accounts.NilKey, Version{TxIndex: 3, Incarnation: 0}, true, true)

	// Tx 5 read the slot cold, served from the origin at {originIndex, 0}.
	io := NewVersionedIO(6)
	rs := ReadSet{}
	rs.SetStorage(addr, key, VersionedRead[uint256.Int]{
		ReadHeader: ReadHeader{Source: StorageRead, Version: Version{TxIndex: originIndex, Incarnation: 0}},
		Val:        *uint256.NewInt(7),
	})
	io.RecordReads(Version{TxIndex: 5, Incarnation: 0}, rs)

	require.Equal(t, VersionInvalid, vm.ValidateVersion(5, io, validateEqualVersion, false, ""),
		"a slot wiped by an in-range self-destruct must invalidate the committed-origin read, even on a BAL block")
}

// A revival writes SelfDestruct=false above the destruct and no nonce, so a nonce read
// from before the destruct is stale; one rewritten after the destruct stays valid.
func TestValidateRead_NonceBeforeDestructStaleAfterRevival(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		rewrite bool
		want    VersionValidity
	}{
		{"stale", false, VersionInvalid},
		{"rewritten", true, VersionValid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			addr := getAddress(79)
			vm := NewVersionMap(nil)
			writeFor(vm, addr, NoncePath, accounts.NilKey, Version{TxIndex: 0}, uint64(1), true)
			writeFor(vm, addr, SelfDestructPath, accounts.NilKey, Version{TxIndex: 1}, true, true)
			writeFor(vm, addr, SelfDestructPath, accounts.NilKey, Version{TxIndex: 2}, false, true)
			writeFor(vm, addr, BalancePath, accounts.NilKey, Version{TxIndex: 2}, *uint256.NewInt(1), true)
			read := VersionedRead[uint64]{ReadHeader: ReadHeader{Source: MapRead, Version: Version{TxIndex: 0}}, Val: 1}
			if tc.rewrite {
				writeFor(vm, addr, NoncePath, accounts.NilKey, Version{TxIndex: 2}, uint64(0), true)
				read = VersionedRead[uint64]{ReadHeader: ReadHeader{Source: MapRead, Version: Version{TxIndex: 2}}}
			}

			io := NewVersionedIO(4)
			rs := ReadSet{}
			rs.SetNonce(addr, read)
			io.RecordReads(Version{TxIndex: 3}, rs)
			require.Equal(t, tc.want, vm.ValidateVersion(3, io, validateEqualVersion, false, ""))
		})
	}
}

// Tx 0 deploys code, tx 1 destroys the account and tx 2 revives it with a value
// transfer or a fee credit, neither of which writes code. A code or code-size read
// from before the destruct is stale, as the read path, which returns empty code
// here, says.
func TestValidateRead_CodeBeforeDestructStaleAfterRevival(t *testing.T) {
	t.Parallel()
	runtime := accounts.NewCode([]byte{0x33, 0xff})
	revivals := []struct {
		name     string
		transfer bool
	}{{"value transfer", true}, {"fee credit", false}}
	reads := []struct {
		name   string
		record func(rs *ReadSet, addr accounts.Address, hdr ReadHeader)
	}{
		{"code", func(rs *ReadSet, addr accounts.Address, hdr ReadHeader) {
			rs.SetCode(addr, VersionedRead[accounts.Code]{ReadHeader: hdr, Val: runtime})
		}},
		{"code size", func(rs *ReadSet, addr accounts.Address, hdr ReadHeader) {
			rs.SetCodeSize(addr, VersionedRead[int]{ReadHeader: hdr, Val: runtime.Len()})
		}},
	}
	for _, revival := range revivals {
		for _, read := range reads {
			t.Run(revival.name+"/"+read.name, func(t *testing.T) {
				t.Parallel()
				addr := getAddress(80)
				vm := NewVersionMap(nil)
				writeFor(vm, addr, CodePath, accounts.NilKey, Version{TxIndex: 0}, runtime, true)
				writeFor(vm, addr, CodeSizePath, accounts.NilKey, Version{TxIndex: 0}, runtime.Len(), true)
				writeFor(vm, addr, CodeHashPath, accounts.NilKey, Version{TxIndex: 0}, runtime.Hash, true)
				writeFor(vm, addr, SelfDestructPath, accounts.NilKey, Version{TxIndex: 1}, true, true)
				writeFor(vm, addr, BalancePath, accounts.NilKey, Version{TxIndex: 1}, uint256.Int{}, true)
				revived := &accounts.Account{Balance: *uint256.NewInt(1), CodeHash: accounts.EmptyCodeHash}
				writeFor(vm, addr, AddressPath, accounts.NilKey, Version{TxIndex: 2}, revived, true)
				writeFor(vm, addr, BalancePath, accounts.NilKey, Version{TxIndex: 2}, *uint256.NewInt(1), true)
				writeFor(vm, addr, CodeHashPath, accounts.NilKey, Version{TxIndex: 2}, accounts.EmptyCodeHash, true)
				if revival.transfer {
					writeFor(vm, addr, IncarnationPath, accounts.NilKey, Version{TxIndex: 2}, uint64(0), true)
					writeFor(vm, addr, SelfDestructPath, accounts.NilKey, Version{TxIndex: 2}, false, true)
				}

				io := NewVersionedIO(4)
				rs := ReadSet{}
				read.record(&rs, addr, ReadHeader{Source: MapRead, Version: Version{TxIndex: 0}})
				io.RecordReads(Version{TxIndex: 3}, rs)
				require.Equal(t, VersionInvalid, vm.ValidateVersion(3, io, validateEqualVersion, false, ""))
			})
		}
	}
}

// TestVersionedWritePoolReuse_NoStaleFields guards the *VersionedWrite[T] pool
// invariant: getVW* returns a recycled cell that may still hold a prior write's
// contents, so the record path MUST wholesale-overwrite it. It drives the
// production recorder (recordWriteBalance → getVWBalance) after seeding the pool
// with a fully-poisoned cell, asserting nothing from the prior write survives —
// including Key/Reason, which a balance write omits and which a field-by-field
// assignment would leak. Not parallel: it seeds the process-global vwPoolBalance,
// so it must run without a concurrent pool user.
func TestVersionedWritePoolReuse_NoStaleFields(t *testing.T) {
	_, tx, domains := NewTestRwTx(t)
	vm := NewVersionMap(nil)
	ts := NewWithVersionMap(NewReaderV3(domains.AsGetter(tx)), vm)
	defer ts.Close()
	ts.WithTxContext(0, 3)

	// Seed the pool so the recorder's getVWBalance hands back a poisoned cell.
	vwPoolBalance.Put(&VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{
			Address: getAddress(1),
			Path:    NoncePath,
			Key:     accounts.InternKey([32]byte{0xff}),
			Version: Version{TxIndex: 999, Incarnation: 7},
		},
		Val: *uint256.NewInt(0xdead),
	})

	addr := getAddress(2)
	want := *uint256.NewInt(42)
	ts.recordWriteBalance(addr, want)

	vw, ok := ts.writes.GetBalance(addr)
	require.True(t, ok, "recordWriteBalance must record a balance write")
	require.Equal(t, addr, vw.Address, "Address must not retain the recycled value")
	require.Equal(t, BalancePath, vw.Path, "Path must not retain the recycled value")
	require.Equal(t, accounts.StorageKey{}, vw.Key, "Key must reset to zero (BalancePath has no key)")
	require.True(t, vw.Val.Eq(&want), "Val must not retain the recycled value")
}

// TestBALPrePop_SameSenderTxs_NoConflicts ports the same-sender BAL
// conflict-detection coverage to the typed VersionMap API: when the BAL
// pre-populates balance/nonce for a run of same-sender txs, each tx's recorded
// reads must validate without spurious conflicts.
func TestBALPrePop_SameSenderTxs_NoConflicts(t *testing.T) {
	t.Parallel()

	sender := getAddress(7)
	coinbase := getAddress(8)
	const numTxs = 9

	checkVersionEqual := func(readVersion, writeVersion Version) VersionValidity {
		if readVersion == writeVersion {
			return VersionValid
		}
		return VersionInvalid
	}

	vm := NewVersionMap(nil)
	vm.HasBAL = true

	for i := range numTxs {
		writeFor(vm, sender, BalancePath, accounts.NilKey, Version{TxIndex: i, Incarnation: 0}, *uint256.NewInt(uint64(1000 - i)), true)
		writeFor(vm, sender, NoncePath, accounts.NilKey, Version{TxIndex: i, Incarnation: 0}, uint64(i+1), true)
		writeFor(vm, coinbase, BalancePath, accounts.NilKey, Version{TxIndex: i, Incarnation: 0}, *uint256.NewInt(uint64((i + 1) * 50)), true)
	}

	sourceFor := func(r ReadResult) ReadSource {
		if r.Status() == MVReadResultDone {
			return MapRead
		}
		return StorageRead
	}

	io := NewVersionedIO(numTxs)
	for txIdx := range numTxs {
		rs := ReadSet{}
		rs.SetAddress(sender, VersionedRead[AccountView]{ReadHeader: ReadHeader{Source: StorageRead, Version: UnknownVersion}})
		balVal, balRes, _ := readFor(vm, sender, BalancePath, accounts.NilKey, txIdx)
		bv, _ := balVal.(uint256.Int)
		rs.SetBalance(sender, VersionedRead[uint256.Int]{ReadHeader: ReadHeader{Source: sourceFor(balRes), Version: balRes.Version()}, Val: bv})
		nonceVal, nonceRes, _ := readFor(vm, sender, NoncePath, accounts.NilKey, txIdx)
		nv, _ := nonceVal.(uint64)
		rs.SetNonce(sender, VersionedRead[uint64]{ReadHeader: ReadHeader{Source: sourceFor(nonceRes), Version: nonceRes.Version()}, Val: nv})
		rs.SetAddress(coinbase, VersionedRead[AccountView]{ReadHeader: ReadHeader{Source: StorageRead, Version: UnknownVersion}})
		cbBalVal, cbBalRes, _ := readFor(vm, coinbase, BalancePath, accounts.NilKey, txIdx)
		cbv, _ := cbBalVal.(uint256.Int)
		rs.SetBalance(coinbase, VersionedRead[uint256.Int]{ReadHeader: ReadHeader{Source: sourceFor(cbBalRes), Version: cbBalRes.Version()}, Val: cbv})
		io.RecordReads(Version{TxIndex: txIdx, Incarnation: 0}, rs)
	}

	for txIdx := range numTxs {
		valid := vm.ValidateVersion(txIdx, io, checkVersionEqual, false, "")
		require.Equal(t, VersionValid, valid,
			"tx %d: BAL-pre-populated reads should validate without conflicts; got %s", txIdx, valid)
	}
}

// TestNoBAL_SameSenderTxs_DetectsConflicts is the safety counterpart: without a
// BAL, a run of same-sender txs whose recorded StorageReads predate tx 0's
// flushed balance/nonce must each invalidate (else parallel exec would commit
// stale balances/nonces).
func TestNoBAL_SameSenderTxs_DetectsConflicts(t *testing.T) {
	t.Parallel()

	sender := getAddress(11)
	const numTxs = 9

	checkVersionEqual := func(readVersion, writeVersion Version) VersionValidity {
		if readVersion == writeVersion {
			return VersionValid
		}
		return VersionInvalid
	}

	vm := NewVersionMap(nil)
	require.False(t, vm.HasBAL, "test exercises the no-BAL path")

	origBalance := *uint256.NewInt(1_000_000)
	origNonce := uint64(42)
	io := NewVersionedIO(numTxs)
	for txIdx := range numTxs {
		rs := ReadSet{}
		rs.SetBalance(sender, VersionedRead[uint256.Int]{ReadHeader: ReadHeader{Source: StorageRead, Version: UnknownVersion}, Val: origBalance})
		rs.SetNonce(sender, VersionedRead[uint64]{ReadHeader: ReadHeader{Source: StorageRead, Version: UnknownVersion}, Val: origNonce})
		rs.SetAddress(sender, VersionedRead[AccountView]{ReadHeader: ReadHeader{Source: StorageRead, Version: UnknownVersion}})
		io.RecordReads(Version{TxIndex: txIdx, Incarnation: 0}, rs)
	}

	postBalance := *uint256.NewInt(900_000)
	postNonce := origNonce + 1
	ws := &WriteSet{}
	ws.SetBalance(sender, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: sender, Path: BalancePath, Version: Version{TxIndex: 0, Incarnation: 0}}, Val: postBalance})
	ws.SetNonce(sender, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: sender, Path: NoncePath, Version: Version{TxIndex: 0, Incarnation: 0}}, Val: postNonce})
	vm.FlushWrites(ws, true)

	require.Equal(t, VersionValid, vm.ValidateVersion(0, io, checkVersionEqual, false, ""),
		"tx 0 should validate (no prior writes to conflict with)")

	for txIdx := 1; txIdx < numTxs; txIdx++ {
		valid := vm.ValidateVersion(txIdx, io, checkVersionEqual, false, "")
		require.Equal(t, VersionInvalid, valid,
			"tx %d: recorded StorageRead of sender.BalancePath conflicts with tx 0's flushed Done; got %s", txIdx, valid)
	}
}

// TestGetCodeAfterDestructThenRevivalIsEmpty pins that code written before an
// in-block SELFDESTRUCT is not served after a revival that rewrote no code:
// the destruct wipes the code and the revival (SelfDestruct=false) must not
// resurrect it. CodeSize must agree.
func TestGetCodeAfterDestructThenRevivalIsEmpty(t *testing.T) {
	t.Parallel()
	addr := getAddress(104)

	vm := NewVersionMap(nil)
	writeFor(vm, addr, CodePath, accounts.NilKey, Version{TxIndex: 0}, accounts.NewCode([]byte{0x60, 0x00}), true)
	writeFor(vm, addr, SelfDestructPath, accounts.NilKey, Version{TxIndex: 1}, true, true)
	writeFor(vm, addr, SelfDestructPath, accounts.NilKey, Version{TxIndex: 2}, false, true)
	writeFor(vm, addr, IncarnationPath, accounts.NilKey, Version{TxIndex: 2}, uint64(2), true)

	reader := newAccountStateReader(addr)
	ts := NewWithVersionMap(NewVersionedStateReader(3, ReadSet{}, vm, reader), vm)
	ts.WithTxContext(0, 3)
	ts.SetVersion(0)

	code, err := ts.GetCode(addr)
	require.NoError(t, err)
	require.Empty(t, code, "the destruct removed the code and the revival did not write any")

	size, err := ts.GetCodeSize(addr)
	require.NoError(t, err)
	require.Zero(t, size, "code size must agree with code")
}

// TestValidateRead_CodeReadMustSeeLaterSD pins that a code read recorded before a
// later in-block SELFDESTRUCT (that this reader did not observe) is invalidated,
// so the reader re-executes and sees the wiped code.
func TestValidateRead_CodeReadMustSeeLaterSD(t *testing.T) {
	addr := getAddress(161)
	code := []byte{0x60, 0x00}
	newIO := func(readVer Version) *VersionedIO {
		io := NewVersionedIO(6)
		rs := ReadSet{}
		rs.SetCode(addr, VersionedRead[accounts.Code]{ReadHeader: ReadHeader{Source: MapRead, Version: readVer}, Val: accounts.NewCode(code)})
		io.RecordReads(Version{TxIndex: 5, Incarnation: 0}, rs)
		return io
	}
	vm := NewVersionMap(nil)
	vm.WriteCode(addr, Version{TxIndex: 3}, accounts.NewCode(code), true)
	vm.WriteSelfDestruct(addr, Version{TxIndex: 4}, true, true)
	vm.WriteIncarnation(addr, Version{TxIndex: 4}, 1, true)
	t.Run("version-churn value-equal read sees the later SD", func(t *testing.T) {
		require.Equal(t, VersionInvalid, vm.ValidateVersion(5, newIO(Version{TxIndex: 0}), validateEqualVersion, true, ""))
	})
	t.Run("version-match read sees the later SD", func(t *testing.T) {
		require.Equal(t, VersionInvalid, vm.ValidateVersion(5, newIO(Version{TxIndex: 3}), validateEqualVersion, true, ""))
	})
}

// Destroyed-and-unrevived is not non-existent under EIP-8246: a self-destruct
// that preserves a non-zero balance leaves the account alive, so a nil record
// read racing the destroyer's flush must invalidate and re-execute. Only a
// cell-evidenced dead account (no live sub-field floors) relaxes the
// created-account incarnation check.
func TestValidateRead_NilReadOfPreservedBalanceDestructInvalid(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0x82, 0x46})
	checkVersionEqual := func(readVersion, writeVersion Version) VersionValidity {
		if readVersion == writeVersion {
			return VersionValid
		}
		return VersionInvalid
	}
	newIO := func() *VersionedIO {
		io := NewVersionedIO(2)
		rs := ReadSet{}
		rs.SetAddress(addr, VersionedRead[AccountView]{
			ReadHeader: ReadHeader{Source: StorageRead, Version: UnknownVersion},
		})
		io.RecordReads(Version{TxIndex: 1}, rs)
		return io
	}
	t.Run("preserved non-zero balance keeps the account alive", func(t *testing.T) {
		vm := NewVersionMap(nil)
		vm.WriteSelfDestruct(addr, Version{TxIndex: 0}, true, true)
		vm.WriteBalance(addr, Version{TxIndex: 0}, *uint256.NewInt(3), true)
		vm.WriteIncarnation(addr, Version{TxIndex: 0}, 1, true)
		require.Equal(t, VersionInvalid, vm.ValidateVersion(1, newIO(), checkVersionEqual, true, ""))
	})
	t.Run("zero-balance destroyed account stays relaxed", func(t *testing.T) {
		vm := NewVersionMap(nil)
		vm.WriteSelfDestruct(addr, Version{TxIndex: 0}, true, true)
		vm.WriteBalance(addr, Version{TxIndex: 0}, uint256.Int{}, true)
		vm.WriteIncarnation(addr, Version{TxIndex: 0}, 1, true)
		require.Equal(t, VersionValid, vm.ValidateVersion(1, newIO(), checkVersionEqual, true, ""))
	})
}

// A self-destruct shadowed by a later revival cell must still invalidate
// pre-destruct reads: re-creation flushes SelfDestruct=false above the true
// cell, so latest-only probing misses the wipe. The read path already
// range-scans its floors; validation must mirror it or a stale slot value
// validates while a fresh read returns zero.
func TestValidateRead_StorageReadMustSeeShadowedSD(t *testing.T) {
	addr := getAddress(170)
	key := accounts.InternKey(common.BigToHash(big.NewInt(9)))
	val := *uint256.NewInt(5)
	checkVersionEqual := func(readVersion, writeVersion Version) VersionValidity {
		if readVersion == writeVersion {
			return VersionValid
		}
		return VersionInvalid
	}
	newVM := func() *VersionMap {
		vm := NewVersionMap(nil)
		vm.WriteStorage(addr, key, Version{TxIndex: 0}, val, true)
		vm.WriteStorage(addr, key, Version{TxIndex: 1}, val, true)
		vm.WriteSelfDestruct(addr, Version{TxIndex: 2}, true, true)
		vm.WriteIncarnation(addr, Version{TxIndex: 2}, 1, true)
		vm.WriteSelfDestruct(addr, Version{TxIndex: 3}, false, true)
		vm.WriteAddress(addr, Version{TxIndex: 3}, &accounts.Account{Nonce: 1, CodeHash: accounts.EmptyCodeHash}, true)
		vm.WriteBalance(addr, Version{TxIndex: 3}, *uint256.NewInt(1), true)
		vm.WriteNonce(addr, Version{TxIndex: 3}, 1, true)
		return vm
	}
	newIO := func(readVer Version) *VersionedIO {
		io := NewVersionedIO(6)
		rs := ReadSet{}
		rs.SetStorage(addr, key, VersionedRead[uint256.Int]{
			ReadHeader: ReadHeader{Source: MapRead, Version: readVer},
			Val:        val,
		})
		io.RecordReads(Version{TxIndex: 5, Incarnation: 0}, rs)
		return io
	}
	t.Run("version-match read sees the shadowed SD", func(t *testing.T) {
		require.Equal(t, VersionInvalid, newVM().ValidateVersion(5, newIO(Version{TxIndex: 1}), checkVersionEqual, true, ""))
	})
	t.Run("value tiebreaker sees the shadowed SD", func(t *testing.T) {
		require.Equal(t, VersionInvalid, newVM().ValidateVersion(5, newIO(Version{TxIndex: 0}), checkVersionEqual, true, ""))
	})
}

// A BAL code change determines the code's size and hash, so the pre-population
// must write those derived cells too: an EXTCODESIZE/EXTCODEHASH reader of a
// just-created contract otherwise misses the map, falls through to the DB, and
// races the creator's flush.
func TestBALPrePopulatesDerivedCodeCells(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xcd, 0x01})
	bytecode := []byte{0x60, 0x00, 0x60, 0x00, 0xf3}
	vm := NewVersionMap([]types.AccountChanges{{
		Address:     addr.Value(),
		CodeChanges: []*types.CodeChange{{Index: 3, Bytecode: bytecode}},
	}})
	size, sres, ok := vm.ReadCodeSize(addr, 5)
	require.True(t, ok)
	require.Equal(t, MVReadResultDone, sres.Status())
	require.Equal(t, len(bytecode), size)
	hash, hres, ok := vm.ReadCodeHash(addr, 5)
	require.True(t, ok)
	require.Equal(t, MVReadResultDone, hres.Status())
	require.Equal(t, accounts.NewCode(bytecode).Hash, hash)
	_, _, ok = vm.ReadCodeSize(addr, 2)
	require.False(t, ok)
}

func TestBALPrePopulatesDerivedCodeCells_ClearedCode(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xcd, 0x02})
	vm := NewVersionMap([]types.AccountChanges{{
		Address:     addr.Value(),
		CodeChanges: []*types.CodeChange{{Index: 3, Bytecode: nil}},
	}})
	size, sres, ok := vm.ReadCodeSize(addr, 5)
	require.True(t, ok)
	require.Equal(t, MVReadResultDone, sres.Status())
	require.Zero(t, size)
	hash, hres, ok := vm.ReadCodeHash(addr, 5)
	require.True(t, ok)
	require.Equal(t, MVReadResultDone, hres.Status())
	require.Equal(t, accounts.EmptyCodeHash, hash)
}

// The provisional marker must not outlive its load: once a load concludes
// "absent" (no cells, no DB record — the no-BAL shape) the EVM has consumed
// that answer, so a later load in the same tx that finds the creator's flush
// must abort as a dependency, not silently adopt the new cell.
func TestAbsentConclusionThenCreatorFlushAborts(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xfc, 0x02})
	vm := NewVersionMap(nil)
	ts := NewWithVersionMap(&minimalStateReader{}, vm)
	defer ts.Close()
	ts.txIndex = 9
	exists, err := ts.Exist(addr)
	require.NoError(t, err)
	require.False(t, exists)
	ws := &WriteSet{}
	ws.SetAddress(addr, &VersionedWrite[*accounts.Account]{
		WriteHeader: WriteHeader{Address: addr, Path: AddressPath, Version: Version{TxIndex: 0}},
		Val:         &accounts.Account{CodeHash: accounts.EmptyCodeHash},
	})
	ws.SetNonce(addr, &VersionedWrite[uint64]{
		WriteHeader: WriteHeader{Address: addr, Path: NoncePath, Version: Version{TxIndex: 0}},
		Val:         1,
	})
	vm.FlushWrites(ws, true)
	// The read-once fast path serves the repeat probe from the recorded read —
	// consistent with the absence the EVM already consumed, never a silent
	// adoption of the fresh cell — and commit-time validation catches the
	// conflict and re-executes.
	exists, err = ts.Exist(addr)
	require.NoError(t, err)
	require.False(t, exists)
	io := NewVersionedIO(10)
	io.RecordReads(Version{TxIndex: 9}, ts.reads)
	require.Equal(t, VersionInvalid, vm.ValidateVersion(9, io, validateEqualVersion, true, ""))
}

// A cold account-field read resolves the account through readAccountInternal;
// when that probe is served from the read set (the reconciled Address entry of
// an earlier load), the field read must be recorded with the entry's
// UNDERLYING source, not the synthetic ReadSetRead — validation rejects
// tx-reads-sourced entries at MVReadResultNone, and since every re-execution
// repeats the same flow, the tx livelocks into "too many validator-invalid
// retries".
func TestColdFieldReadAfterReconciledLoadValidates(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0x15, 0x24})
	checkVersionEqual := func(readVersion, writeVersion Version) VersionValidity {
		if readVersion == writeVersion {
			return VersionValid
		}
		return VersionInvalid
	}
	code := accounts.NewCode([]byte{0x60, 0x00, 0xf3})
	reader := &codeReader{addr: addr, account: &accounts.Account{Nonce: 1, Balance: *uint256.NewInt(5), CodeHash: code.Hash}, code: code.Bytes}
	vm := NewVersionMap(nil)
	ts := NewWithVersionMap(reader, vm)
	defer ts.Close()
	ts.WithTxContext(1, 60)
	ts.SetVersion(0)
	exists, err := ts.Exist(addr)
	require.NoError(t, err)
	require.True(t, exists)
	ch, err := ts.GetCodeHash(addr)
	require.NoError(t, err)
	require.Equal(t, code.Hash, ch)
	if tr, ok := ts.reads.GetCodeHash(addr); ok {
		require.NotEqual(t, ReadSetRead, tr.Source)
	}
	ts.PublishOrigins()
	io := NewVersionedIO(61)
	io.RecordReads(Version{TxIndex: 60}, ts.reads)
	require.Equal(t, VersionValid, vm.ValidateVersion(60, io, checkVersionEqual, true, ""))
}

// A DB-present account resolved after an AddressPath map-miss must reconcile
// the recorded nil map-read marker with the loaded record: leaving the nil in
// place spuriously invalidates the reader once a later record cell (e.g. the
// calcFees coinbase record) is flushed at validation time.
func TestAccountBase_ReconcilesDBLoadedRecordRead(t *testing.T) {
	mvhm := NewVersionMap(nil)
	addr := accounts.InternAddress([20]byte{0xdb, 0x01})
	mvhm.WriteBalance(addr, Version{TxIndex: 2}, *uint256.NewInt(700), true)
	dbAcc := &accounts.Account{Balance: *uint256.NewInt(100), CodeHash: accounts.EmptyCodeHash}
	ts := NewWithVersionMap(&fixedAccountReader{acc: dbAcc}, mvhm)
	defer ts.Close()
	ts.txIndex = 5
	acc, _, _, err := ts.accountBase(addr, true)
	require.NoError(t, err)
	require.NotNil(t, acc)
	bal, err := ts.GetBalance(addr)
	require.NoError(t, err)
	assert.Equal(t, *uint256.NewInt(700), bal)
	rd, ok := ts.reads.GetAddress(addr)
	require.True(t, ok)
	require.NotNil(t, rd.Val)
	require.NotNil(t, rd.Val.Account())
}

// Cells proving only an EIP-161-empty state must not synthesize: an
// existing-empty account is not gas-equivalent to a non-existent one.
func TestAccountBase_NoSynthesisForEmpty(t *testing.T) {
	mvhm := NewVersionMap(nil)
	addr := accounts.InternAddress([20]byte{0xba, 0x03})
	mvhm.WriteBalance(addr, Version{TxIndex: 2}, uint256.Int{}, true)
	ts := NewWithVersionMap(&minimalStateReader{}, mvhm)
	defer ts.Close()
	ts.txIndex = 5
	acc, _, _, err := ts.accountBase(addr, true)
	require.NoError(t, err)
	assert.Nil(t, acc)
}

// An estimate (non-Done) cell is a racing speculative write — no synthesis.
func TestAccountBase_NoSynthesisFromEstimate(t *testing.T) {
	mvhm := NewVersionMap(nil)
	addr := accounts.InternAddress([20]byte{0xba, 0x04})
	mvhm.WriteBalance(addr, Version{TxIndex: 2}, *uint256.NewInt(500), false)
	ts := NewWithVersionMap(&minimalStateReader{}, mvhm)
	defer ts.Close()
	ts.txIndex = 5
	acc, _, _, err := ts.accountBase(addr, true)
	require.NoError(t, err)
	assert.Nil(t, acc)
}

// A burn (SELFDESTRUCT with preserveBalance=false) must not be synthesized: the
// balance write is stamped ValueDeleted, so even a non-zero pre-destruct balance
// reads as absent — the reader keys on the stamp, not the cell value.
func TestAccountBase_NoSynthesisAfterSelfDestruct(t *testing.T) {
	mvhm := NewVersionMap(nil)
	addr := accounts.InternAddress([20]byte{0xba, 0x05})
	runRevivalTx(t, mvhm, 2, func(ts *TransactionState) {
		require.NoError(t, ts.CreateAccount(addr, true))
		require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(500), tracing.BalanceChangeTransfer))
		_, err := ts.Selfdestruct(addr, false)
		require.NoError(t, err)
	})
	ts := NewWithVersionMap(&minimalStateReader{}, mvhm)
	defer ts.Close()
	ts.txIndex = 5
	acc, _, _, err := ts.accountBase(addr, true)
	require.NoError(t, err)
	assert.Nil(t, acc)
}

// A nil AddressPath storage read of a created-then-destroyed account stays
// valid: the Incarnation cell belongs to a dead account. A later revival makes
// the same nil read stale again.
func TestValidateRead_NilReadOfDestroyedAccountStaysValid(t *testing.T) {
	t.Parallel()
	addr := getAddress(77)
	newIO := func() *VersionedIO {
		io := NewVersionedIO(4)
		rs := ReadSet{}
		rs.SetAddress(addr, VersionedRead[AccountView]{
			ReadHeader: ReadHeader{Source: StorageRead, Version: UnknownVersion},
		})
		io.RecordReads(Version{TxIndex: 3, Incarnation: 0}, rs)
		return io
	}
	vm := NewVersionMap(nil)
	vm.WriteSelfDestruct(addr, Version{TxIndex: 1}, true, true)
	vm.WriteIncarnation(addr, Version{TxIndex: 1}, 1, true)
	valid := vm.ValidateVersion(3, newIO(), validateEqualVersion, true, "")
	require.Equal(t, VersionValid, valid)
	vm.WriteBalance(addr, Version{TxIndex: 2}, *uint256.NewInt(100), true)
	valid = vm.ValidateVersion(3, newIO(), validateEqualVersion, true, "")
	require.Equal(t, VersionInvalid, valid)
}

// An address is destroyed twice, with a re-creation after each destruct. Reads
// of its wiped slots are anchored on the later destruct, so removing that
// destruct invalidates the read of the slot written between the two destructs.
func TestValidateRead_WipedSlotReadInvalidatedWhenLaterDestructGoes(t *testing.T) {
	addr := getAddress(231)
	keyA := accounts.InternKey(common.BigToHash(big.NewInt(1)))
	keyB := accounts.InternKey(common.BigToHash(big.NewInt(2)))
	val := *uint256.NewInt(7)
	newVM := func(withSecondDestruct bool) *VersionMap {
		vm := NewVersionMap(nil)
		vm.WriteStorage(addr, keyB, Version{TxIndex: 5}, val, true)
		vm.WriteSelfDestruct(addr, Version{TxIndex: 10}, true, true)
		vm.WriteIncarnation(addr, Version{TxIndex: 10}, 1, true)
		vm.WriteSelfDestruct(addr, Version{TxIndex: 11}, false, true)
		vm.WriteAddress(addr, Version{TxIndex: 11}, &accounts.Account{Nonce: 1, CodeHash: accounts.EmptyCodeHash}, true)
		vm.WriteNonce(addr, Version{TxIndex: 11}, 1, true)
		vm.WriteStorage(addr, keyA, Version{TxIndex: 15}, val, true)
		if withSecondDestruct {
			vm.WriteSelfDestruct(addr, Version{TxIndex: 20}, true, true)
			vm.WriteIncarnation(addr, Version{TxIndex: 20}, 2, true)
			vm.WriteSelfDestruct(addr, Version{TxIndex: 21}, false, true)
			vm.WriteAddress(addr, Version{TxIndex: 21}, &accounts.Account{Nonce: 1, CodeHash: accounts.EmptyCodeHash}, true)
			vm.WriteNonce(addr, Version{TxIndex: 21}, 1, true)
		}
		return vm
	}
	vm := newVM(true)
	ts := NewWithVersionMap(&emptyReader{}, vm)
	defer ts.Close()
	ts.WithTxContext(1, 30)
	ts.SetVersion(0)
	a, err := ts.GetState(addr, keyA)
	require.NoError(t, err)
	require.True(t, a.IsZero(), "slot A was wiped by the tx20 destruct")
	b, err := ts.GetState(addr, keyB)
	require.NoError(t, err)
	require.True(t, b.IsZero(), "slot B was wiped by both destructs")
	ts.PublishOrigins()
	reads := ts.Reads()
	for _, key := range []accounts.StorageKey{keyA, keyB} {
		read, ok := reads.GetStorage(addr, key)
		require.True(t, ok)
		require.Equal(t, 20, read.Version.TxIndex, "the read is anchored on the later destruct")
	}
	io := NewVersionedIO(31)
	io.RecordReads(Version{TxIndex: 30, Incarnation: 0}, reads)
	require.Equal(t, VersionValid, vm.ValidateVersion(30, io, validateEqualVersion, false, ""))

	readA, _ := reads.GetStorage(addr, keyA)
	onlyA := ReadSet{}
	onlyA.SetStorage(addr, keyA, readA)
	ioA := NewVersionedIO(31)
	ioA.RecordReads(Version{TxIndex: 30, Incarnation: 0}, onlyA)
	require.Equal(t, VersionInvalid, newVM(false).ValidateVersion(30, ioA, validateEqualVersion, false, ""),
		"slot A reads 7 once the tx20 destruct is gone")
}

// A nonce read with no nonce cell is validated against the account record: a
// later record with a different nonce, or one still being written, invalidates it.
func TestValidateRead_FoldedNonceChangedOrEstimateInvalidates(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xee, 0x2d})
	newIO := func() *VersionedIO {
		io := NewVersionedIO(100)
		rs := ReadSet{}
		rs.SetNonce(addr, VersionedRead[uint64]{
			ReadHeader: ReadHeader{Source: MapRead, Version: Version{TxIndex: 4}, fromRecord: true},
			Val:        69,
		})
		io.RecordReads(Version{TxIndex: 99}, rs)
		return io
	}
	t.Run("changed nonce in a later record invalidates", func(t *testing.T) {
		vm := NewVersionMap(nil)
		vm.WriteAddress(addr, Version{TxIndex: 4}, &accounts.Account{Nonce: 69, CodeHash: accounts.EmptyCodeHash}, true)
		vm.WriteAddress(addr, Version{TxIndex: 98}, &accounts.Account{Nonce: 70, Balance: *uint256.NewInt(123), CodeHash: accounts.EmptyCodeHash}, true)
		require.Equal(t, VersionInvalid, vm.ValidateVersion(99, newIO(), validateEqualVersion, false, ""))
	})
	t.Run("estimate record cannot prove equality", func(t *testing.T) {
		vm := NewVersionMap(nil)
		vm.WriteAddress(addr, Version{TxIndex: 4}, &accounts.Account{Nonce: 69, CodeHash: accounts.EmptyCodeHash}, true)
		vm.WriteAddress(addr, Version{TxIndex: 98}, nil, false)
		require.Equal(t, VersionInvalid, vm.ValidateVersion(99, newIO(), validateEqualVersion, false, ""))
	})
	t.Run("unchanged record validates", func(t *testing.T) {
		vm := NewVersionMap(nil)
		vm.WriteAddress(addr, Version{TxIndex: 4}, &accounts.Account{Nonce: 69, CodeHash: accounts.EmptyCodeHash}, true)
		require.Equal(t, VersionValid, vm.ValidateVersion(99, newIO(), validateEqualVersion, false, ""))
	})
}

// A balance-only revival writes no nonce or code cells, so a committed read of
// those fields taken before the destruct has no cell to version-mismatch
// against. The destruct wiped them, so the non-empty committed values are stale.
func TestCommittedReadsBeforeDestructWithBalanceOnlyRevival(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		read func(*TransactionState, accounts.Address) (bool, error)
	}{
		{"nonce", func(ts *TransactionState, a accounts.Address) (bool, error) {
			v, err := ts.GetNonce(a)
			return v != 0, err
		}},
		{"code hash", func(ts *TransactionState, a accounts.Address) (bool, error) {
			v, err := ts.GetCodeHash(a)
			return !v.IsEmpty(), err
		}},
		{"code size", func(ts *TransactionState, a accounts.Address) (bool, error) {
			v, err := ts.GetCodeSize(a)
			return v != 0, err
		}},
		{"code", func(ts *TransactionState, a accounts.Address) (bool, error) {
			v, err := ts.GetCode(a)
			return len(v) != 0, err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			addr := accounts.InternAddress([20]byte{0xc0, 0xe0})
			reader := &codeReader{addr: addr, account: &accounts.Account{Nonce: 1, CodeHash: accounts.InternCodeHash([32]byte{0xaa})}, code: []byte{0x60, 0x00}}
			vm := NewVersionMap(nil)
			ts := NewWithVersionMap(reader, vm)
			defer ts.Close()
			ts.WithTxContext(1, 2)
			ts.SetVersion(0)
			nonEmpty, err := tt.read(ts, addr)
			require.NoError(t, err)
			require.True(t, nonEmpty)
			ts.PublishOrigins()
			io := NewVersionedIO(3)
			io.RecordReads(Version{TxIndex: 2}, ts.reads)
			require.Equal(t, VersionValid, vm.ValidateVersion(2, io, validateEqualVersion, true, ""))

			vm.WriteSelfDestruct(addr, Version{TxIndex: 0}, true, true)
			vm.WriteIncarnation(addr, Version{TxIndex: 0}, 1, true)
			vm.WriteAddress(addr, Version{TxIndex: 1}, &accounts.Account{Balance: *uint256.NewInt(1), CodeHash: accounts.EmptyCodeHash}, true)
			vm.WriteBalance(addr, Version{TxIndex: 1}, *uint256.NewInt(1), true)
			require.Equal(t, VersionInvalid, vm.ValidateVersion(2, io, validateEqualVersion, true, ""))
		})
	}
}

func TestCodeHashReadAfterSelfDestruct(t *testing.T) {
	for _, tc := range []struct {
		name             string
		eip8246          bool
		preservedBalance uint64
		want             VersionValidity
	}{
		{"pre_amsterdam", false, 0, VersionInvalid},
		{"amsterdam_deleted", true, 0, VersionInvalid},
		{"amsterdam_preserved", true, 7, VersionValid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := accounts.InternAddress([20]byte{0xc0, 1})
			vm := NewVersionMap(nil)
			account := accounts.NewAccount()
			account.Balance.SetUint64(5)
			vm.WriteAddress(addr, Version{TxIndex: 0}, &account, true)
			vm.WriteBalance(addr, Version{TxIndex: 0}, account.Balance, true)
			vm.WriteCodeHash(addr, Version{TxIndex: 0}, accounts.EmptyCodeHash, true)

			ts := NewWithVersionMap(&minimalStateReader{}, vm)
			t.Cleanup(ts.Close)
			ts.WithTxContext(1, 2)
			codeHash, err := ts.GetCodeHash(addr)
			require.NoError(t, err)
			require.Equal(t, accounts.EmptyCodeHash, codeHash)

			io := NewVersionedIO(3)
			io.RecordReads(Version{TxIndex: 2}, ts.Reads())
			vm.WriteSelfDestruct(addr, Version{TxIndex: 1}, true, true)
			vm.WriteBalance(addr, Version{TxIndex: 1}, *uint256.NewInt(tc.preservedBalance), true)

			require.Equal(t, tc.want, vm.ValidateVersion(2, io, validateEqualVersion, true, ""))
		})
	}
}

// A writer that finds an existing entry must latch too. Otherwise a creator
// descheduled between publishing the entry and latching lets a second writer
// complete a cell while load still takes the empty fast path.
func TestVersionMapLatchesWhenTheEntryAlreadyExists(t *testing.T) {
	m := NewVersionMap(nil)
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))

	// The entry is published, as a creator does, but the latch is not yet set.
	lazyMap(&m.s).LoadOrStore(addr, &AddressEntry{})
	require.Nil(t, m.load(addr), "the latch is what load keys on")

	m.WriteNonce(addr, Version{TxIndex: 0}, 7, true)
	require.NotNil(t, m.load(addr), "a completed write must be visible")
}

func TestValidateRead_ChangedValueInvalidatesStorageRead(t *testing.T) {
	t.Parallel()

	addr := getAddress(42)
	checkVersionEqual := func(readVersion, writeVersion Version) VersionValidity {
		if readVersion == writeVersion {
			return VersionValid
		}
		return VersionInvalid
	}

	for _, path := range []AccountPath{BalancePath, NoncePath, AddressPath} {
		t.Run(path.String(), func(t *testing.T) {
			vm := NewVersionMap(nil)

			// A concurrent worker wrote at txIndex 0.
			writeFor(vm, addr, path, accounts.NilKey, Version{TxIndex: 0, Incarnation: 1}, valueFor(path, 0, 1), true)

			// Tx 2 originally read from storage (no map entry).
			io := NewVersionedIO(2)
			rs := ReadSet{}
			rs.SetHeader(addr, path, accounts.NilKey, ReadHeader{Source: StorageRead, Version: Version{TxIndex: 2, Incarnation: 1}})
			io.RecordReads(Version{TxIndex: 2, Incarnation: 1}, rs)

			valid := vm.ValidateVersion(2, io, checkVersionEqual, false, "")
			require.Equal(t, VersionInvalid, valid)
		})
	}
}

func TestValidateRead_NewAddressEntryInvalidatesStorageRead(t *testing.T) {
	t.Parallel()

	addr := getAddress(42)
	checkVersionEqual := func(readVersion, writeVersion Version) VersionValidity {
		if readVersion == writeVersion {
			return VersionValid
		}
		return VersionInvalid
	}

	vm := NewVersionMap(nil)

	// A concurrent worker wrote to AddressPath at txIndex 0.
	writeFor(vm, addr, AddressPath, accounts.NilKey, Version{TxIndex: 0, Incarnation: 1}, valueFor(AddressPath, 0, 1), true)

	// Tx 2 originally read from storage (no map entry at execution time).
	io := NewVersionedIO(2)
	rs := ReadSet{}
	rs.SetAddress(addr, VersionedRead[AccountView]{
		ReadHeader: ReadHeader{Source: StorageRead, Version: Version{TxIndex: 2, Incarnation: 1}},
	})
	io.RecordReads(Version{TxIndex: 2, Incarnation: 1}, rs)

	valid := vm.ValidateVersion(2, io, checkVersionEqual, false, "")
	require.Equal(t, VersionInvalid, valid)
}

func TestValidateRead_CodeReadRevivedWithoutCode(t *testing.T) {
	addr := getAddress(211)
	code := []byte{0x60, 0x00}
	newVM := func() *VersionMap {
		vm := NewVersionMap(nil)
		vm.WriteCode(addr, Version{TxIndex: 1}, accounts.NewCode(code), true)
		vm.WriteSelfDestruct(addr, Version{TxIndex: 2}, true, true)
		vm.WriteIncarnation(addr, Version{TxIndex: 2}, 1, true)
		vm.WriteSelfDestruct(addr, Version{TxIndex: 3}, false, true)
		vm.WriteAddress(addr, Version{TxIndex: 3}, &accounts.Account{Balance: *uint256.NewInt(1), CodeHash: accounts.EmptyCodeHash}, true)
		vm.WriteBalance(addr, Version{TxIndex: 3}, *uint256.NewInt(1), true)
		return vm
	}
	newIO := func(hdr ReadHeader, readVal []byte) *VersionedIO {
		io := NewVersionedIO(6)
		rs := ReadSet{}
		rs.SetCode(addr, VersionedRead[accounts.Code]{ReadHeader: hdr, Val: accounts.NewCode(readVal)})
		io.RecordReads(Version{TxIndex: 5, Incarnation: 0}, rs)
		return io
	}
	t.Run("cold read of dead bytes invalidates", func(t *testing.T) {
		require.Equal(t, VersionInvalid, newVM().ValidateVersion(5, newIO(ReadHeader{Source: StorageRead, Version: UnknownVersion}, code), validateEqualVersion, false, ""))
	})
	t.Run("version-match read of dead bytes invalidates", func(t *testing.T) {
		require.Equal(t, VersionInvalid, newVM().ValidateVersion(5, newIO(ReadHeader{Source: MapRead, Version: Version{TxIndex: 1}}, code), validateEqualVersion, false, ""))
	})
	t.Run("wiped empty read at the cell version stays valid", func(t *testing.T) {
		require.Equal(t, VersionValid, newVM().ValidateVersion(5, newIO(ReadHeader{Source: MapRead, Version: Version{TxIndex: 1}}, nil), validateEqualVersion, false, ""))
	})
}

func TestValidateRead_StaleCodeReadOfDestroyedAccountMustInvalidate(t *testing.T) {
	addr := getAddress(151)
	io := NewVersionedIO(4)
	rs := ReadSet{}
	rs.SetCode(addr, VersionedRead[accounts.Code]{
		ReadHeader: ReadHeader{Source: StorageRead, Version: UnknownVersion},
		Val:        accounts.NewCode([]byte{0x60, 0x00}),
	})
	io.RecordReads(Version{TxIndex: 3, Incarnation: 0}, rs)
	vm := NewVersionMap(nil)
	vm.WriteSelfDestruct(addr, Version{TxIndex: 1}, true, true)
	vm.WriteIncarnation(addr, Version{TxIndex: 1}, 1, true)
	require.Equal(t, VersionInvalid, vm.ValidateVersion(3, io, validateEqualVersion, false, ""))
}

func TestGetStateObject_SelfDestructedButBALFunded_StaysAlive(t *testing.T) {
	mvhm := NewVersionMap(nil)
	addr := accounts.InternAddress([20]byte{0x5d, 0x03})
	mvhm.WriteSelfDestruct(addr, Version{TxIndex: 2}, true, true)
	mvhm.WriteBalance(addr, Version{TxIndex: 3}, *uint256.NewInt(1000), true)
	dbAcc := &accounts.Account{CodeHash: accounts.EmptyCodeHash}
	ts := NewWithVersionMap(&fixedAccountReader{acc: dbAcc}, mvhm)
	defer ts.Close()
	ts.txIndex = 5
	exists, err := ts.Exist(addr)
	require.NoError(t, err)
	require.True(t, exists)
	bal, err := ts.GetBalance(addr)
	require.NoError(t, err)
	assert.Equal(t, *uint256.NewInt(1000), bal)
}

// TestMetamorphicShadowedDestruct_ReaderValidatorRoundTrip pins the reader↔validator
// round-trip for a shadowed destruct (SELFDESTRUCT at tx2, revived SelfDestruct=false
// at tx3): a tx reading the wiped field at tx5 must get the post-wipe value from the
// reader AND have that recorded read validate, or the tx livelocks re-reaching the same
// conclusion. The code read additionally invalidates once a tx4 redeploy lands above the
// wipe. CodeHashPath is intentionally omitted: a revived (latest-SD-false) account's
// CodeHashPath cell is not wiped by the lifecycle gate (only Code/CodeSize/Storage/Nonce
// are), so GetCodeHash returns the shadowed cell.
func TestMetamorphicShadowedDestruct_ReaderValidatorRoundTrip(t *testing.T) {
	code := []byte{0x60, 0x00}
	newVM := func(addr accounts.Address) *VersionMap {
		vm := NewVersionMap(nil)
		vm.WriteCode(addr, Version{TxIndex: 1}, accounts.NewCode(code), true)
		vm.WriteCodeHash(addr, Version{TxIndex: 1}, accounts.InternCodeHash([32]byte{0xaa}), true)
		vm.WriteCodeSize(addr, Version{TxIndex: 1}, len(code), true)
		vm.WriteNonce(addr, Version{TxIndex: 1}, 1, true)
		vm.WriteStorage(addr, accounts.InternKey(common.BigToHash(big.NewInt(1))), Version{TxIndex: 1}, *uint256.NewInt(5), true)
		vm.WriteSelfDestruct(addr, Version{TxIndex: 2}, true, true)
		vm.WriteIncarnation(addr, Version{TxIndex: 2}, 1, true)
		vm.WriteSelfDestruct(addr, Version{TxIndex: 3}, false, true)
		vm.WriteAddress(addr, Version{TxIndex: 3}, &accounts.Account{Balance: *uint256.NewInt(1), CodeHash: accounts.EmptyCodeHash}, true)
		vm.WriteBalance(addr, Version{TxIndex: 3}, *uint256.NewInt(1), true)
		return vm
	}
	newIBS := func(vm *VersionMap) *TransactionState {
		ts := NewWithVersionMap(&emptyReader{}, vm)
		t.Cleanup(ts.Close)
		ts.WithTxContext(0, 5)
		ts.SetVersion(0)
		return ts
	}
	validate := func(vm *VersionMap, ts *TransactionState) VersionValidity {
		io := NewVersionedIO(6)
		io.RecordReads(Version{TxIndex: 5, Incarnation: 0}, ts.reads)
		return vm.ValidateVersion(5, io, validateEqualVersion, true, "")
	}
	t.Run("code read is witnessed and a redeploy flush invalidates it", func(t *testing.T) {
		addr := getAddress(220)
		vm := newVM(addr)
		ts := newIBS(vm)
		got, err := ts.GetCode(addr)
		require.NoError(t, err)
		require.Empty(t, got)
		_, recorded := ts.reads.GetCode(addr)
		require.True(t, recorded)
		require.Equal(t, VersionValid, validate(vm, ts))
		vm.WriteCode(addr, Version{TxIndex: 4}, accounts.NewCode(code), true)
		require.Equal(t, VersionInvalid, validate(vm, ts))
	})
	t.Run("nonce read serves the wipe and validates", func(t *testing.T) {
		addr := getAddress(221)
		vm := newVM(addr)
		ts := newIBS(vm)
		nonce, err := ts.GetNonce(addr)
		require.NoError(t, err)
		require.Equal(t, uint64(0), nonce)
		require.Equal(t, VersionValid, validate(vm, ts))
		vm.WriteNonce(addr, Version{TxIndex: 4}, 2, true)
		require.Equal(t, VersionInvalid, validate(vm, ts))
	})
	t.Run("code size read serves the wipe and validates", func(t *testing.T) {
		addr := getAddress(222)
		vm := newVM(addr)
		ts := newIBS(vm)
		size, err := ts.GetCodeSize(addr)
		require.NoError(t, err)
		require.Equal(t, 0, size)
		require.Equal(t, VersionValid, validate(vm, ts))
	})
	t.Run("storage wiped-zero read validates without livelock", func(t *testing.T) {
		addr := getAddress(224)
		key := accounts.InternKey(common.BigToHash(big.NewInt(1)))
		vm := newVM(addr)
		ts := newIBS(vm)
		v, err := ts.GetState(addr, key)
		require.NoError(t, err)
		require.True(t, v.IsZero())
		require.Equal(t, VersionValid, validate(vm, ts))
	})
}

// storageWriteSet is the write set of a run of the tx at index 1 that writes val to addr's slot.
func storageWriteSet(addr accounts.Address, slot accounts.StorageKey, incarnation Incarnation, val uint64, status valueStatus) *WriteSet {
	ws := &WriteSet{}
	ws.SetStorage(addr, slot, &VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: addr, Path: StoragePath, Key: slot, Version: Version{TxIndex: 1, Incarnation: incarnation}, valStatus: status},
		Val:         *uint256.NewInt(val),
	})
	return ws
}

// On a BAL block a net-zero storage write is not materialized, so a later reader resolves the
// floor. A cell that an earlier run of the tx left with a changed value must go too, whether it is
// still an estimate or already validated: the reader would wait for it forever, or take its stale
// value. A slot the access list seeds at the tx keeps the access list's value.
func TestFlushNetZeroRerunClearsEarlierRunsCell(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xbe, 0xef})
	low := accounts.InternAddress([20]byte{0xaa})
	high := accounts.InternAddress([20]byte{0xff})
	slot := accounts.InternKey(common.Hash{0x04})
	otherSlot := accounts.InternKey(common.Hash{0x05})
	at := func(index uint32, val uint64) []*types.StorageChange {
		return []*types.StorageChange{{Index: index, Value: *uint256.NewInt(val)}}
	}
	lowBalance := types.AccountChanges{Address: low.Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(1)}}}
	seeded := types.BlockAccessList{lowBalance, {Address: addr.Value(), StorageChanges: []types.SlotChanges{
		{Slot: accounts.InternKey(common.Hash{0x03}), Changes: at(2, 7)},
		{Slot: slot, Changes: []*types.StorageChange{{Index: 1, Value: *uint256.NewInt(6)}, {Index: 2, Value: *uint256.NewInt(42)}}},
	}}}
	for _, test := range []struct {
		name         string
		bal          types.BlockAccessList
		earlier      string
		earlierValue uint64
		otherWrite   bool
		wantIdx      int
		wantVal      uint64
	}{
		{name: "no earlier cell", wantIdx: originIndex, wantVal: 5},
		{name: "no earlier cell, account in the access list", bal: types.BlockAccessList{lowBalance, {Address: addr.Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(1)}}}}, wantIdx: originIndex, wantVal: 5},
		{name: "earlier cell is an estimate", earlier: "estimate", wantIdx: originIndex, wantVal: 5},
		{name: "earlier cell is validated", earlier: "validated", wantIdx: originIndex, wantVal: 5},
		{name: "earlier cell, the access list seeds another slot of the account", bal: types.BlockAccessList{lowBalance, {Address: addr.Value(), StorageChanges: []types.SlotChanges{{Slot: otherSlot, Changes: at(2, 42)}}}}, earlier: "estimate", wantIdx: originIndex, wantVal: 5},
		{name: "earlier cell, the access list seeds the slot at another tx", bal: types.BlockAccessList{lowBalance, {Address: addr.Value(), StorageChanges: []types.SlotChanges{{Slot: slot, Changes: at(3, 42)}}}}, earlier: "estimate", wantIdx: originIndex, wantVal: 5},
		{name: "earlier cell, the access list seeds the slot of other accounts", bal: types.BlockAccessList{{Address: low.Value(), StorageChanges: []types.SlotChanges{{Slot: slot, Changes: at(2, 42)}}}, {Address: high.Value(), StorageChanges: []types.SlotChanges{{Slot: slot, Changes: at(2, 42)}}}}, earlier: "estimate", wantIdx: originIndex, wantVal: 5},
		{name: "cell from the block access list", bal: seeded, wantIdx: 1, wantVal: 42},
		{name: "cell from the block access list, another slot written", bal: seeded, otherWrite: true, wantIdx: 1, wantVal: 42},
		{name: "cell from the block access list, validated", bal: seeded, earlier: "validated", earlierValue: 42, wantIdx: 1, wantVal: 42},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			bal := test.bal
			if bal == nil {
				bal = types.BlockAccessList{lowBalance}
			}
			require.NoError(t, bal.Validate())
			vm := NewVersionMap(bal)
			vm.StoreOriginStorage(addr, slot, *uint256.NewInt(5))
			if test.earlier != "" {
				first := storageWriteSet(addr, slot, 0, test.earlierValue, ValueChanged)
				vm.FlushWrites(first, false)
				if test.earlier == "validated" {
					vm.MarkWritesValidated(first, func(accounts.Address) bool { return false })
				}
			}

			rerun := storageWriteSet(addr, slot, 1, 5, ValueUnchanged)
			if test.otherWrite {
				rerun.SetStorage(addr, otherSlot, &VersionedWrite[uint256.Int]{
					WriteHeader: WriteHeader{Address: addr, Path: StoragePath, Key: otherSlot, Version: Version{TxIndex: 1, Incarnation: 1}, valStatus: ValueChanged},
					Val:         *uint256.NewInt(1),
				})
			}
			vm.FlushWrites(rerun, false)

			val, res, ok := vm.ReadStorage(addr, slot, 2)
			require.True(t, ok)
			require.Equal(t, MVReadResultDone, res.Status())
			require.Equal(t, test.wantIdx, res.DepIdx())
			require.Equal(t, *uint256.NewInt(test.wantVal), val)
		})
	}
}

// Origin storage is written once per cold slot by every tx that reads it, so seeding a
// slot must not box its key and value.
func TestVersionMapStoreOriginStorageAllocations(t *testing.T) {
	vm := NewVersionMap(nil)
	addr := getAddress(1)
	keys := make([]accounts.StorageKey, 2000)
	for i := range keys {
		keys[i] = accounts.InternKey(uint256.NewInt(uint64(i + 1)).Bytes32())
	}
	i := 0
	perNewSlot := testing.AllocsPerRun(1000, func() {
		vm.StoreOriginStorage(addr, keys[i], *uint256.NewInt(uint64(i)))
		i++
	})
	require.Less(t, perNewSlot, 1.5, "seeding a new slot allocates %v times", perNewSlot)

	perSeededSlot := testing.AllocsPerRun(1000, func() {
		vm.StoreOriginStorage(addr, keys[0], *uint256.NewInt(7))
	})
	require.Zero(t, perSeededSlot, "re-seeding a slot allocates %v times", perSeededSlot)

	v, ok := vm.LoadOriginStorage(addr, keys[0])
	require.True(t, ok)
	require.Equal(t, uint64(0), v.Uint64(), "origin storage is write-once")
}

var newVersionMapSink *VersionMap

// One VersionMap is built per RPC call and most never seed an origin slot, so the
// origin storage table must not be allocated up front.
func TestNewVersionMapAllocations(t *testing.T) {
	allocs := testing.AllocsPerRun(1000, func() {
		newVersionMapSink = NewVersionMap(nil)
	})
	require.LessOrEqual(t, allocs, 1.0, "NewVersionMap allocates %v times", allocs)

	_, ok := newVersionMapSink.LoadOriginStorage(getAddress(1), accounts.InternKey(uint256.NewInt(1).Bytes32()))
	require.False(t, ok)
}

func TestValidateReadSetKeepsAnEstimateInvalid(t *testing.T) {
	t.Parallel()
	addr := getAddress(1)
	vm := NewVersionMap(nil)
	writeFor(vm, addr, BalancePath, accounts.NilKey, Version{TxIndex: 1}, *uint256.NewInt(5), false)
	reads := ReadSet{}
	reads.SetHeader(addr, BalancePath, accounts.NilKey, ReadHeader{Source: MapRead, Version: Version{TxIndex: 0}})

	accept := func(Version, Version) VersionValidity { return VersionValid }
	require.Equal(t, VersionInvalid, vm.ValidateReadSet(2, reads, accept, false, ""), "an unresolved Estimate must stay invalid")

	var writer Version
	collect := func(_, wv Version) VersionValidity { writer = wv; return VersionStale }
	require.Equal(t, VersionStale, vm.ValidateReadSet(2, reads, collect, false, ""))
	require.Equal(t, 1, writer.TxIndex, "a callback that collects stale writers must see the Estimate writer")
}

// A net-zero re-run that resets a cell to the access list's value must not leave the version under
// which an earlier run published another value there: a reader of that value would stay valid.
func TestFlushNetZeroRerunInvalidatesReaderOfEarlierRun(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xbe, 0xef})
	slot := accounts.InternKey(common.Hash{0x04})
	vm := NewVersionMap(types.BlockAccessList{{Address: addr.Value(), StorageChanges: []types.SlotChanges{{Slot: slot, Changes: []*types.StorageChange{{Index: 2, Value: *uint256.NewInt(42)}}}}}})
	for incarnation, val := range []uint64{42, 9} {
		ws := storageWriteSet(addr, slot, Incarnation(incarnation), val, ValueChanged)
		vm.FlushWrites(ws, false)
		vm.MarkWritesValidated(ws, func(accounts.Address) bool { return false })
	}
	reads := ReadSet{}
	reads.SetStorage(addr, slot, VersionedRead[uint256.Int]{ReadHeader: ReadHeader{Source: MapRead, Version: Version{TxIndex: 1, Incarnation: 1}}, Val: *uint256.NewInt(9)})
	require.Equal(t, VersionValid, vm.ValidateReadSet(2, reads, validateEqualVersion, false, ""))

	vm.FlushWrites(storageWriteSet(addr, slot, 2, 5, ValueUnchanged), false)

	require.Equal(t, VersionInvalid, vm.ValidateReadSet(2, reads, validateEqualVersion, false, ""))
	val, res, ok := vm.ReadStorage(addr, slot, 2)
	require.True(t, ok)
	require.Equal(t, MVReadResultDone, res.Status())
	require.Equal(t, 1, res.DepIdx())
	require.Equal(t, *uint256.NewInt(42), val)
}

// Readers combine a true destruct's flag with other cells' flags, so marking an entry with one
// must wait for its readers.
func TestMarkWritesCompleteWaitsForReadersOfADestructEntry(t *testing.T) {
	t.Parallel()

	addr := getAddress(52)
	vm := NewVersionMap(nil)
	writes := newWriteSet(
		&VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath, Key: accounts.NilKey, Version: Version{TxIndex: 3, Incarnation: 1}}, Val: true},
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: 3, Incarnation: 1}}, Val: uint256.Int{}},
	)
	vm.FlushWrites(writes, false)

	e := vm.load(addr)
	e.mu.RLock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		vm.MarkWritesComplete(writes)
	}()
	// A writer waiting for Lock makes TryRLock fail; a mark under RLock finishes instead.
	for {
		select {
		case <-done:
			e.mu.RUnlock()
			t.Fatal("MarkWritesComplete marked a destruct entry under a reader")
		default:
		}
		if !e.mu.TryRLock() {
			break
		}
		e.mu.RUnlock()
		runtime.Gosched()
	}
	e.mu.RUnlock()
	<-done
	_, res, _ := readFor(vm, addr, BalancePath, accounts.NilKey, 10)
	require.Equal(t, MVReadResultDone, res.Status())
}

// A created account carries only SelfDestruct=false markers, which no reader combines with other
// flags, so marking it must not wait for its readers.
func TestMarkWritesCompleteRunsUnderReadersOfACreatedEntry(t *testing.T) {
	t.Parallel()

	addr := getAddress(53)
	vm := NewVersionMap(nil)
	writes := newWriteSet(
		&VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath, Key: accounts.NilKey, Version: Version{TxIndex: 3, Incarnation: 1}}, Val: false},
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: 3, Incarnation: 1}}, Val: *uint256.NewInt(5)},
	)
	vm.FlushWrites(writes, false)

	e := vm.load(addr)
	e.mu.RLock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		vm.MarkWritesComplete(writes)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		e.mu.RUnlock()
		<-done
		t.Fatal("MarkWritesComplete waited for a reader of a created entry")
	}
	e.mu.RUnlock()
	_, res, _ := readFor(vm, addr, SelfDestructPath, accounts.NilKey, 10)
	require.Equal(t, MVReadResultDone, res.Status())
	_, res, _ = readFor(vm, addr, BalancePath, accounts.NilKey, 10)
	require.Equal(t, MVReadResultDone, res.Status())
}

// A revived account carries an earlier destruct, so marking its creation marker must wait for readers.
func TestMarkWritesCompleteWaitsForReadersOfARevivedEntry(t *testing.T) {
	t.Parallel()

	addr := getAddress(54)
	vm := NewVersionMap(nil)
	vm.FlushWrites(newWriteSet(&VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath, Key: accounts.NilKey, Version: Version{TxIndex: 1, Incarnation: 1}}, Val: true}), true)
	writes := newWriteSet(
		&VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath, Key: accounts.NilKey, Version: Version{TxIndex: 3, Incarnation: 1}}, Val: false},
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: 3, Incarnation: 1}}, Val: *uint256.NewInt(5)},
	)
	vm.FlushWrites(writes, false)

	e := vm.load(addr)
	e.mu.RLock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		vm.MarkWritesComplete(writes)
	}()
	for {
		select {
		case <-done:
			e.mu.RUnlock()
			t.Fatal("MarkWritesComplete marked a revived entry under a reader")
		default:
		}
		if !e.mu.TryRLock() {
			break
		}
		e.mu.RUnlock()
		runtime.Gosched()
	}
	e.mu.RUnlock()
	<-done
}

// A created account that is then destroyed in the block holds a false marker below the true
// destruct; marking the destruct must still wait for readers.
func TestMarkWritesCompleteWaitsForReadersOfACreatedThenDestroyedEntry(t *testing.T) {
	t.Parallel()

	addr := getAddress(55)
	vm := NewVersionMap(nil)
	vm.FlushWrites(newWriteSet(&VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath, Key: accounts.NilKey, Version: Version{TxIndex: 1, Incarnation: 1}}, Val: false}), true)
	writes := newWriteSet(
		&VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath, Key: accounts.NilKey, Version: Version{TxIndex: 3, Incarnation: 1}}, Val: true},
		&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: 3, Incarnation: 1}}, Val: uint256.Int{}},
	)
	vm.FlushWrites(writes, false)

	e := vm.load(addr)
	e.mu.RLock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		vm.MarkWritesComplete(writes)
	}()
	for {
		select {
		case <-done:
			e.mu.RUnlock()
			t.Fatal("MarkWritesComplete marked a destroyed entry under a reader")
		default:
		}
		if !e.mu.TryRLock() {
			break
		}
		e.mu.RUnlock()
		runtime.Gosched()
	}
	e.mu.RUnlock()
	<-done
}

// A read that records a dependency cancels the run; a cleared cancel is not called.
func TestDependencyReadCancelsTheRun(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xca"))
	read := func(set bool) (*TransactionState, int) {
		vm := NewVersionMap(nil)
		vm.WriteBalance(addr, Version{TxIndex: 1}, *uint256.NewInt(1), false) // tx 1 still runs
		ts := NewWithVersionMap(NewNoopReader(), vm)
		t.Cleanup(ts.Close)
		ts.WithTxContext(1, 2)
		var cancels int
		ts.SetCancel(func() { cancels++ })
		if !set {
			ts.SetCancel(nil)
		}
		_, err := ts.GetBalance(addr)
		require.NoError(t, err)
		return ts, cancels
	}

	ts, cancels := read(true)
	require.True(t, ts.HadInvalidRead())
	require.Equal(t, 1, cancels, "a run that records a dependency is cancelled")
	_, cancels = read(false)
	require.Zero(t, cancels, "a cleared cancel is not called")
}

// An account's Root is derived by commitment, not part of the versioned value, so completing
// an Address cell with an account that differs only in Root is not a one-value-per-version violation.
func TestOneValuePerVersion_AddressCellIgnoresRoot(t *testing.T) {
	defer func(prev bool) { dbg.AssertEnabled = prev }(dbg.AssertEnabled)
	dbg.AssertEnabled = true

	addr := getAddress(57)
	vm := NewVersionMap(nil)
	ver := Version{TxIndex: 5, Incarnation: 1}

	published := newWriteSet(&VersionedWrite[*accounts.Account]{
		WriteHeader: WriteHeader{Address: addr, Path: AddressPath, Key: accounts.NilKey, Version: ver},
		Val:         &accounts.Account{Balance: *uint256.NewInt(100), CodeHash: accounts.EmptyCodeHash, Root: empty.RootHash},
	})
	vm.FlushWrites(published, false)

	zeroRoot := newWriteSet(&VersionedWrite[*accounts.Account]{
		WriteHeader: WriteHeader{Address: addr, Path: AddressPath, Key: accounts.NilKey, Version: ver},
		Val:         &accounts.Account{Balance: *uint256.NewInt(100), CodeHash: accounts.EmptyCodeHash},
	})
	require.NotPanics(t, func() { vm.MarkWritesComplete(zeroRoot) })
}

// A panic inside a flush (here the Done->Estimate assert) must not leave the account's lock held:
// the self-loop worker recovers it, and every later reader of the account would block forever.
func TestFlushWritesPanicReleasesAccountLock(t *testing.T) {
	prev := dbg.AssertEnabled
	dbg.AssertEnabled = true
	t.Cleanup(func() { dbg.AssertEnabled = prev })

	vm := NewVersionMap(nil)
	addr := accounts.InternAddress(common.Address{0xab})
	ws := &WriteSet{}
	ws.SetSelfDestruct(addr, &VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath, Version: Version{TxIndex: 0}}, Val: true})
	vm.FlushWrites(ws, true)
	require.Panics(t, func() { vm.FlushWrites(ws, false) }, "a Done cell downgraded to Estimate trips the assert")

	read := make(chan struct{})
	go func() {
		vm.ReadSelfDestruct(addr, 1)
		close(read)
	}()
	select {
	case <-read:
	case <-time.After(5 * time.Second):
		t.Fatal("a read after the recovered panic blocks on the account lock")
	}
}

// TestReadResultFitsInRegisters pins ReadResult to at most 4 fields: the compiler keeps a struct in
// registers only up to that size, and every version-map read returns one.
func TestReadResultFitsInRegisters(t *testing.T) {
	require.LessOrEqual(t, reflect.TypeFor[ReadResult]().NumField(), 4)
}

// A flush that panics must release the account lock, or the account's readers block forever
// after the executor recovers the panic.
func TestFlushWrites_PanicReleasesTheAccountLock(t *testing.T) {
	t.Parallel()

	addr := getAddress(45)
	vm := NewVersionMap(nil)
	balanceWrite := func(incarnation Incarnation, val uint64) *WriteSet {
		return newWriteSet(
			&VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: 5, Incarnation: incarnation}}, Val: *uint256.NewInt(val)},
		)
	}
	vm.FlushWrites(balanceWrite(2, 100), false)

	require.Panics(t, func() { vm.FlushWrites(balanceWrite(1, 42), false) })
	e := vm.load(addr)
	require.True(t, e.mu.TryLock(), "the account lock is still held after the panic")
	e.mu.Unlock()
}

func balanceWrite(addr accounts.Address, v Version, val uint64) *WriteSet {
	return newWriteSet(&VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: v},
		Val:         *uint256.NewInt(val),
	})
}

func balanceFlag(t *testing.T, vm *VersionMap, addr accounts.Address, txIdx int) statusFlag {
	t.Helper()
	c, ok := vm.load(addr).Balance.Get(txIdx)
	require.True(t, ok)
	return c.loadFlag()
}

func TestMarkWritesValidatedDoesNotWaitForTheEntryLock(t *testing.T) {
	t.Parallel()
	for name, stamped := range map[string]bool{"unstamped": false, "stamped": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			vm := NewVersionMap(nil)
			if stamped {
				vm.InitStamps(8)
			}
			addr := accounts.InternAddress(common.HexToAddress("0x10"))
			ws := flushPath(vm, addr, 3, BalancePath)
			e := vm.load(addr)
			e.mu.Lock()
			done := make(chan struct{})
			go func() {
				defer close(done)
				vm.MarkWritesValidated(ws, nil)
			}()
			select {
			case <-done:
			case <-time.After(time.Second):
				e.mu.Unlock()
				<-done
				t.Fatal("the mark waited for the entry lock")
			}
			e.mu.Unlock()
			require.Equal(t, FlagValidated, balanceFlag(t, vm, addr, 3))
		})
	}
}

func TestMarkWritesValidatedLocksADestructedAccount(t *testing.T) {
	t.Parallel()
	vm := NewVersionMap(nil)
	addr := accounts.InternAddress(common.HexToAddress("0x11"))
	flushPath(vm, addr, 1, SelfDestructPath)
	ws := flushPath(vm, addr, 3, BalancePath)
	e := vm.load(addr)
	e.mu.RLock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		vm.MarkWritesValidated(ws, nil)
	}()
	select {
	case <-done:
		e.mu.RUnlock()
		t.Fatal("a destructed account was marked while a reader held its lock")
	case <-time.After(50 * time.Millisecond):
	}
	e.mu.RUnlock()
	<-done
	require.Equal(t, FlagValidated, balanceFlag(t, vm, addr, 3))
}

// A flush that matches a BAL-seeded Done cell leaves it Done; marking the tx validated must not
// demote it, on the lock-free path and on the locked one a lower destruct takes.
func TestMarkWritesValidatedKeepsASeededDoneCell(t *testing.T) {
	t.Parallel()
	for name, destructed := range map[string]bool{"lock-free": false, "locked": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			addr := accounts.InternAddress(common.HexToAddress("0x15"))
			vm := NewVersionMap(types.BlockAccessList{{Address: addr.Value(), BalanceChanges: []*types.BalanceChange{{Index: 4, Value: *uint256.NewInt(7)}}}})
			if destructed {
				vm.MarkWritesValidated(flushPath(vm, addr, 1, SelfDestructPath), nil)
			}
			ws := balanceWrite(addr, Version{TxIndex: 3}, 7)
			vm.FlushWrites(ws, false)
			require.Equal(t, FlagDone, balanceFlag(t, vm, addr, 3), "a flush that matches the seed is a no-op")
			vm.MarkWritesValidated(ws, nil)
			require.Equal(t, FlagDone, balanceFlag(t, vm, addr, 3))
			if destructed {
				state, _, _, _ := vm.ResolvedAccountLifecycleAt(addr, 5)
				require.Equal(t, LifecycleRevived, state, "the seeded balance revives the account")
			}
		})
	}
}

func TestMarkWritesValidatedPanicsOnANewerIncarnation(t *testing.T) {
	t.Parallel()
	vm := NewVersionMap(nil)
	addr := accounts.InternAddress(common.HexToAddress("0x12"))
	stale := balanceWrite(addr, Version{TxIndex: 3}, 1)
	vm.FlushWrites(stale, false)
	vm.FlushWrites(balanceWrite(addr, Version{TxIndex: 3, Incarnation: 1}, 2), false)
	require.Panics(t, func() { vm.MarkWritesValidated(stale, nil) })
	require.Equal(t, FlagEstimate, balanceFlag(t, vm, addr, 3))
}

func TestMarkWritesValidatedPanicClosesStampBracket(t *testing.T) {
	t.Parallel()
	vm := NewVersionMap(nil)
	vm.InitStamps(8)
	addr := accounts.InternAddress(common.HexToAddress("0x17"))
	first := balanceWrite(addr, Version{TxIndex: 3}, 1)
	vm.FlushWrites(first, false)
	vm.FlushWrites(balanceWrite(addr, Version{TxIndex: 3, Incarnation: 1}, 2), false)
	require.Panics(t, func() { vm.MarkWritesValidated(first, nil) })
	require.True(t, vm.QuietBelow(4, vm.WriteSeq()))
}

func TestMarkWritesMarksAWriteSetMergedBeforeItsFlush(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		mark func(*VersionMap, *WriteSet)
		want statusFlag
	}{
		"validated": {func(vm *VersionMap, ws *WriteSet) { vm.MarkWritesValidated(ws, nil) }, FlagValidated},
		"complete":  {func(vm *VersionMap, ws *WriteSet) { vm.MarkWritesComplete(ws) }, FlagDone},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			vm := NewVersionMap(nil)
			a := accounts.InternAddress(common.HexToAddress("0x13"))
			b := accounts.InternAddress(common.HexToAddress("0x14"))
			first, second := balanceWrite(a, Version{TxIndex: 3}, 1), balanceWrite(b, Version{TxIndex: 3}, 2)
			merged := first.Merge(second)
			vm.FlushWrites(first, false)
			vm.FlushWrites(second, false)
			tc.mark(vm, merged)
			require.Equal(t, tc.want, balanceFlag(t, vm, a, 3))
			require.Equal(t, tc.want, balanceFlag(t, vm, b, 3))
		})
	}
}

func TestMarkWritesValidatedPanicsOnACellRecreatedAtANewerIncarnation(t *testing.T) {
	t.Parallel()
	vm := NewVersionMap(nil)
	addr := accounts.InternAddress(common.HexToAddress("0x15"))
	stale := balanceWrite(addr, Version{TxIndex: 3}, 1)
	vm.FlushWrites(stale, false)
	vm.Delete(addr, BalancePath, accounts.NilKey, 3, true)
	vm.FlushWrites(balanceWrite(addr, Version{TxIndex: 3, Incarnation: 1}, 2), false)
	require.Panics(t, func() { vm.MarkWritesValidated(stale, nil) })
	require.Equal(t, FlagEstimate, balanceFlag(t, vm, addr, 3))
}

func TestMarkWritesValidatedMarksACellRecreatedAtTheSameIncarnation(t *testing.T) {
	t.Parallel()
	vm := NewVersionMap(nil)
	addr := accounts.InternAddress(common.HexToAddress("0x16"))
	first := balanceWrite(addr, Version{TxIndex: 3}, 1)
	vm.FlushWrites(first, false)
	vm.Delete(addr, BalancePath, accounts.NilKey, 3, true)
	vm.FlushWrites(balanceWrite(addr, Version{TxIndex: 3}, 1), false)
	vm.MarkWritesValidated(first, nil)
	require.Equal(t, FlagValidated, balanceFlag(t, vm, addr, 3))
}

// A read of the base skips validation only while no tx wrote a storage, lifecycle or address cell of the account;
// each such cell below the reader makes the read stale.
func TestValidateReadSet_BaseReadOfQuietAccountSkipsValidation(t *testing.T) {
	t.Parallel()
	base := ReadHeader{Source: StorageRead, Version: Version{TxIndex: originIndex}}
	for _, tc := range []struct {
		name  string
		path  AccountPath
		value any
		read  ReadHeader
		want  VersionValidity
		quiet bool // a base read of an account with no storage, lifecycle or address cell
	}{
		{"no cells", 0, nil, base, VersionValid, true},
		{"balance write", BalancePath, *uint256.NewInt(5), base, VersionValid, true},
		{"storage write", StoragePath, *uint256.NewInt(8), base, VersionInvalid, false},
		{"self-destruct", SelfDestructPath, true, base, VersionInvalid, false},
		{"address write", AddressPath, &accounts.Account{Incarnation: 1}, base, VersionValid, false},
		{"incarnation write", IncarnationPath, uint64(1), base, VersionInvalid, false},
		{"create contract", CreateContractPath, true, base, VersionInvalid, false},
		{"read of a removed write", 0, nil, ReadHeader{Source: MapRead, Version: Version{TxIndex: 1}}, VersionInvalid, false},
		{"read of an aborted write", StoragePath, *uint256.NewInt(8), ReadHeader{Source: MapRead, Version: Version{TxIndex: 1, Incarnation: 1}}, VersionInvalid, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			addr := getAddress(91)
			key := accounts.InternKey(common.Hash{0x07})
			vm := NewVersionMap(nil)
			if tc.value != nil {
				writeFor(vm, addr, tc.path, key, Version{TxIndex: 1}, tc.value, true)
			}

			rs := ReadSet{}
			rs.SetStorage(addr, key, VersionedRead[uint256.Int]{
				ReadHeader: tc.read,
				Val:        *uint256.NewInt(7),
			})
			checks := 0
			countChecks := func(read, write Version) VersionValidity {
				checks++
				return validateEqualVersion(read, write)
			}
			require.Equal(t, tc.want, vm.ValidateReadSet(3, rs, countChecks, false, ""))
			if tc.read == base {
				require.Equal(t, !tc.quiet, checks > 0, "only a quiet account skips the version checks")
			}
		})
	}
}

// A base read of an account path skips validation only while no tx wrote a cell of that path, a lifecycle cell or an
// address cell; a write on another path does not stop the skip.
func TestValidateReadSet_BaseReadOfQuietAccountPathSkipsValidation(t *testing.T) {
	t.Parallel()
	field := ReadHeader{Source: MapRead, Version: Version{TxIndex: originIndex}, fromRecord: true}
	stored := ReadHeader{Source: StorageRead, Version: UnknownVersion}
	balance := func(rs *ReadSet, addr accounts.Address, hdr ReadHeader) {
		rs.SetBalance(addr, VersionedRead[uint256.Int]{ReadHeader: hdr})
	}
	nonce := func(rs *ReadSet, addr accounts.Address, hdr ReadHeader) {
		rs.SetNonce(addr, VersionedRead[uint64]{ReadHeader: hdr})
	}
	incarnation := func(rs *ReadSet, addr accounts.Address, hdr ReadHeader) {
		rs.SetIncarnation(addr, VersionedRead[uint64]{ReadHeader: hdr})
	}
	codeHash := func(rs *ReadSet, addr accounts.Address, hdr ReadHeader) {
		rs.SetCodeHash(addr, VersionedRead[accounts.CodeHash]{ReadHeader: hdr})
	}
	codeSize := func(rs *ReadSet, addr accounts.Address, hdr ReadHeader) {
		rs.SetCodeSize(addr, VersionedRead[int]{ReadHeader: hdr})
	}
	code := func(rs *ReadSet, addr accounts.Address, hdr ReadHeader) {
		rs.SetCode(addr, VersionedRead[accounts.Code]{ReadHeader: hdr, Val: accounts.NewCode([]byte{0x01})})
	}
	exists := func(rs *ReadSet, addr accounts.Address, hdr ReadHeader) {
		hdr.fromRecord = false
		rs.SetAddress(addr, VersionedRead[AccountView]{ReadHeader: hdr})
	}
	hash := accounts.InternCodeHash(common.Hash{0x01})
	for _, tc := range []struct {
		name  string
		read  func(rs *ReadSet, addr accounts.Address, hdr ReadHeader)
		path  AccountPath
		value any
		hdr   ReadHeader
		want  VersionValidity
	}{
		{"balance read, no cells", balance, 0, nil, field, VersionValid},
		{"balance read, code hash written", balance, CodeHashPath, hash, field, VersionValid},
		{"balance read, balance written", balance, BalancePath, *uint256.NewInt(1), field, VersionInvalid},
		{"balance read, address written", balance, AddressPath, &accounts.Account{Incarnation: 1}, field, VersionInvalid},
		{"nonce read, nonce written", nonce, NoncePath, uint64(1), field, VersionInvalid},
		{"nonce read, created", nonce, IncarnationPath, uint64(1), field, VersionInvalid},
		{"incarnation read, nonce written", incarnation, NoncePath, uint64(1), field, VersionValid},
		{"existence read, balance written", exists, BalancePath, *uint256.NewInt(1), field, VersionValid},
		{"existence read, created", exists, IncarnationPath, uint64(1), field, VersionInvalid},
		{"absent account read, balance written", exists, BalancePath, *uint256.NewInt(1), stored, VersionValid},
		{"code hash read, code hash written", codeHash, CodeHashPath, hash, field, VersionInvalid},
		{"code size read, code size written", codeSize, CodeSizePath, 3, stored, VersionInvalid},
		{"code read, balance written", code, BalancePath, *uint256.NewInt(1), stored, VersionValid},
		{"code read, code written", code, CodePath, accounts.NewCode([]byte{0x02}), stored, VersionInvalid},
		{"code read, destructed", code, SelfDestructPath, true, stored, VersionInvalid},
		{"balance read of a removed write", balance, 0, nil, ReadHeader{Source: MapRead, Version: Version{TxIndex: 1}}, VersionInvalid},
		{"balance read of a removed write, record kept", balance, AddressPath, &accounts.Account{}, ReadHeader{Source: MapRead, Version: Version{TxIndex: 1}}, VersionInvalid},
		{"code hash read of a removed write, record kept", codeHash, AddressPath, &accounts.Account{}, ReadHeader{Source: MapRead, Version: Version{TxIndex: 1}}, VersionInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			addr := getAddress(92)
			vm := NewVersionMap(nil)
			if tc.hdr == field {
				vm.StoreOriginAccount(addr, &accounts.Account{})
			}
			if tc.value != nil {
				writeFor(vm, addr, tc.path, accounts.NilKey, Version{TxIndex: 1}, tc.value, true)
			}

			rs := ReadSet{}
			tc.read(&rs, addr, tc.hdr)
			checks := 0
			countChecks := func(read, write Version) VersionValidity {
				checks++
				return validateEqualVersion(read, write)
			}
			require.Equal(t, tc.want, vm.ValidateReadSet(3, rs, countChecks, false, ""))
			if tc.want == VersionValid {
				require.Zero(t, checks, "a base read of a quiet path is not validated")
			}
		})
	}
}

// A net-zero storage write has no BAL cell, so it must not count as already seeded.
func TestWritesAlreadySeededRefusesANetZeroStorageWrite(t *testing.T) {
	vm := NewVersionMap(nil)
	vm.HasBAL = true
	addr := accounts.InternAddress(common.HexToAddress("0xaa"))
	seeded, netZero := accounts.InternKey(common.HexToHash("0x01")), accounts.InternKey(common.HexToHash("0x02"))
	vm.WriteStorage(addr, seeded, Version{TxIndex: 1}, *uint256.NewInt(1), true)
	ws := &WriteSet{}
	ws.SetStorage(addr, netZero, &VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: addr, Path: StoragePath, Key: netZero, Version: Version{TxIndex: 1}, valStatus: ValueUnchanged},
		Val:         *uint256.NewInt(5),
	})

	require.False(t, vm.WritesAlreadySeeded(addr, ws))
}

func seededSlotBAL(addr accounts.Address, slot accounts.StorageKey) types.BlockAccessList {
	return types.BlockAccessList{{Address: addr.Value(), StorageChanges: []types.SlotChanges{{Slot: slot, Changes: []*types.StorageChange{{Index: 2, Value: *uint256.NewInt(42)}}}}}}
}

// The net-zero reset puts the access list value back as Done, but a reader may hold the value an
// earlier run published there.
func TestWritesAlreadySeededRefusesACellTheNetZeroResetMadeDone(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xbe, 0xef})
	slot := accounts.InternKey(common.Hash{0x04})
	vm := NewVersionMap(seededSlotBAL(addr, slot))
	for incarnation, val := range []uint64{42, 9} {
		ws := storageWriteSet(addr, slot, Incarnation(incarnation), val, ValueChanged)
		vm.FlushWrites(ws, false)
		vm.MarkWritesValidated(ws, func(accounts.Address) bool { return false })
	}
	vm.FlushWrites(storageWriteSet(addr, slot, 2, 5, ValueUnchanged), false)

	require.False(t, vm.WritesAlreadySeeded(addr, storageWriteSet(addr, slot, 3, 42, ValueChanged)))
}

// A run overwrote the seed and a re-run dropped the write: the access list's value is back, but a
// reader may hold the overwritten value.
func TestWritesAlreadySeededRefusesASeedADroppedWritePutBack(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xbe, 0xef})
	slot := accounts.InternKey(common.Hash{0x04})
	vm := NewVersionMap(seededSlotBAL(addr, slot))
	vm.FlushWrites(storageWriteSet(addr, slot, 1, 9, ValueChanged), false)
	vm.DropWrite(addr, StoragePath, slot, Version{TxIndex: 1, Incarnation: 2})
	require.Equal(t, *uint256.NewInt(42), requireDoneCell(t, vm.load(addr).Storage[slot], 1, 2).Value)

	require.False(t, vm.WritesAlreadySeeded(addr, storageWriteSet(addr, slot, 3, 42, ValueChanged)))
}

// The same for a balance, also where the run wrote the seeded value with another status.
func TestWritesAlreadySeededRefusesABalanceADroppedWritePutBack(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xbe, 0xef})
	balance := func(inc Incarnation, val uint64, status valueStatus) *WriteSet {
		ws := &WriteSet{}
		ws.SetBalance(addr, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: Version{TxIndex: 1, Incarnation: inc}, valStatus: status}, Val: *uint256.NewInt(val)})
		return ws
	}
	for _, tc := range []struct {
		name   string
		val    uint64
		status valueStatus
	}{
		{"other value", 9, ValueChanged},
		{"equal value with another status", 42, ValueCreated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			vm := NewVersionMap(types.BlockAccessList{{Address: addr.Value(), BalanceChanges: []*types.BalanceChange{{Index: 2, Value: *uint256.NewInt(42)}}}})
			vm.FlushWrites(balance(1, tc.val, tc.status), false)
			vm.DropWrite(addr, BalancePath, accounts.NilKey, Version{TxIndex: 1, Incarnation: 2})
			require.Equal(t, *uint256.NewInt(42), requireDoneCell(t, vm.load(addr).Balance, 1, 2).Value)

			require.False(t, vm.WritesAlreadySeeded(addr, balance(3, 42, ValueChanged)))
		})
	}
}

// A run wrote a slot's seeded value with another status, which keeps the cell Done. Only a balance's
// status has readers, so the drop keeps the seed's version and its readers stay valid.
func TestDropWriteKeepsTheVersionOfASlotARunWroteEqually(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xbe, 0xef})
	slot := accounts.InternKey(common.Hash{0x04})
	vm := NewVersionMap(seededSlotBAL(addr, slot))
	vm.FlushWrites(storageWriteSet(addr, slot, 1, 42, ValueCreated), false)

	vm.DropWrite(addr, StoragePath, slot, Version{TxIndex: 1, Incarnation: 2})
	requireDoneCell(t, vm.load(addr).Storage[slot], 1, 0)
}

func TestWritesAlreadySeededKeepsTheSeedThroughValidation(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xbe, 0xef})
	slot := accounts.InternKey(common.Hash{0x04})
	vm := NewVersionMap(seededSlotBAL(addr, slot))
	ws := storageWriteSet(addr, slot, 0, 42, ValueChanged)
	vm.FlushWrites(ws, false)
	vm.MarkWritesValidated(ws, func(accounts.Address) bool { return false })

	require.True(t, vm.WritesAlreadySeeded(addr, storageWriteSet(addr, slot, 0, 42, ValueChanged)))
}

// Completion moves the seeded Done cell to Done again through a CAS that must keep the seed bit.
func TestWritesAlreadySeededKeepsTheSeedThroughCompletion(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xbe, 0xef})
	slot := accounts.InternKey(common.Hash{0x04})
	vm := NewVersionMap(seededSlotBAL(addr, slot))
	ws := storageWriteSet(addr, slot, 0, 42, ValueChanged)
	vm.FlushWrites(ws, false)
	vm.MarkWritesComplete(ws)

	require.True(t, vm.WritesAlreadySeeded(addr, storageWriteSet(addr, slot, 0, 42, ValueChanged)))
}

func TestWritesAlreadySeededRefusesACellATxOverwrote(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xbe, 0xef})
	slot := accounts.InternKey(common.Hash{0x04})
	vm := NewVersionMap(seededSlotBAL(addr, slot))
	require.True(t, vm.WritesAlreadySeeded(addr, storageWriteSet(addr, slot, 0, 42, ValueChanged)))

	vm.FlushWrites(storageWriteSet(addr, slot, 0, 9, ValueChanged), true)
	vm.FlushWrites(storageWriteSet(addr, slot, 1, 42, ValueChanged), true)

	require.False(t, vm.WritesAlreadySeeded(addr, storageWriteSet(addr, slot, 2, 42, ValueChanged)))
}

// The first run of tx 1 deploys a contract at x and credits it; the re-run only credits x. Both
// runs write the same account record, which keeps its version, but only the deployment writes the
// nonce and the incarnation to their own cells. A read of such a cell in tx 2 is invalid once the
// re-run drops the cell, and the read of the re-run of tx 2 is valid. The access list has only
// the credit, so it seeds no nonce cell that the drop could put back.
func TestFieldReadOfADroppedCellIsInvalid(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0x5eed"))
	credit := types.BlockAccessList{{Address: x.Value(), BalanceChanges: []*types.BalanceChange{{Index: 2, Value: *uint256.NewInt(7)}}}}
	for _, tc := range []struct {
		name string
		read func(*TransactionState, accounts.Address) (uint64, error)
		bal  types.BlockAccessList
	}{
		{"nonce", (*TransactionState).GetNonce, nil},
		{"incarnation", (*TransactionState).GetIncarnation, nil},
		{"nonce with an access list", (*TransactionState).GetNonce, credit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			base := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}}
			vm := NewVersionMap(tc.bal)
			if tc.bal != nil {
				vm.SeedAddresses()
				require.NoError(t, vm.SeedEmptyRemovals(true, false, base))
			}
			runTx1 := func(inc Incarnation, deploy bool) *WriteSet {
				ts := NewWithVersionMap(base, vm)
				defer ts.Close()
				ts.WithTxContext(1, 1)
				ts.SetVersion(inc)
				if deploy {
					require.NoError(t, ts.CreateAccount(x, true))
					require.NoError(t, ts.SetNonce(x, 1, tracing.NonceChangeContractCreator))
					require.NoError(t, ts.SetCode(x, nil, tracing.CodeChangeContractCreation))
				}
				require.NoError(t, ts.AddBalance(x, *uint256.NewInt(7), tracing.BalanceChangeUnspecified))
				writes, err := ts.FinalizedWrites(&chain.Rules{IsAmsterdam: true})
				require.NoError(t, err)
				return writes
			}
			readInTx2 := func() (uint64, ReadSet) {
				ts := NewWithVersionMap(base, vm)
				defer ts.Close()
				ts.WithTxContext(1, 2)
				v, err := tc.read(ts, x)
				require.NoError(t, err)
				return v, ts.Reads()
			}

			deployed := runTx1(0, true)
			vm.FlushWrites(deployed, false)
			vm.MarkWritesValidated(deployed, nil)
			v, reads := readInTx2()
			require.Equal(t, uint64(1), v)
			require.Equal(t, VersionValid, vm.ValidateReadSet(2, reads, validateEqualVersion, false, ""))

			credited := runTx1(1, false)
			for h := range deployed.AllHeaders() {
				if !credited.Has(h) {
					vm.DropWrite(h.Address, h.Path, h.Key, Version{TxIndex: 1, Incarnation: 1})
				}
			}
			vm.FlushWrites(credited, false)
			vm.MarkWritesValidated(credited, nil)
			_, rr, _ := vm.ReadAddress(x, 2)
			require.Equal(t, Version{TxIndex: 1}, rr.Version(), "the equal record keeps its version")

			require.Equal(t, VersionInvalid, vm.ValidateReadSet(2, reads, validateEqualVersion, false, ""))
			v, reads = readInTx2()
			require.Equal(t, uint64(0), v)
			require.Equal(t, VersionValid, vm.ValidateReadSet(2, reads, validateEqualVersion, false, ""))
		})
	}
}

func TestValSkip_AccountOriginAfterIncarnationRead(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	base := newAccountStateReader(addr)
	vm := NewVersionMap(types.BlockAccessList{{
		Address:        addr.Value(),
		BalanceChanges: []*types.BalanceChange{{Index: 2}},
		NonceChanges:   []*types.NonceChange{{Index: 3, Value: 3}},
	}})
	require.NoError(t, vm.SeedEmptyRemovals(true, false, base))
	vm.InitStamps(5)

	toucher := newAmsterdamIBS(base, vm, 2)
	defer toucher.Close()
	require.NoError(t, toucher.AddBalance(addr, uint256.Int{}, tracing.BalanceChangeUnspecified))
	toucher.EndTransaction()
	writes := finalizedWrites(t, toucher, amsterdamRules)
	defer writes.ReleaseAndReset()
	vm.FlushWrites(writes, false)
	vm.MarkWritesValidated(writes, nil)

	creator := newAmsterdamIBS(base, vm, 4)
	defer creator.Close()
	require.NoError(t, creator.CreateAccount(addr, true))
	reads := creator.Reads()
	inc, ok := reads.GetIncarnation(addr)
	require.True(t, ok)
	require.Equal(t, StorageRead, inc.Source)
	require.Equal(t, UnknownVersion, inc.Version)
	stamp := vm.WriteSeq()
	require.Equal(t, VersionValid, validateReads(vm, creator, 4))

	publisher := newAmsterdamIBS(base, vm, 1)
	defer publisher.Close()
	_, err := publisher.GetNonce(addr)
	require.NoError(t, err)
	publisher.PublishOrigins()
	_, published := vm.LoadOriginAccount(addr)
	require.True(t, published)
	require.True(t, vm.QuietBelow(4, stamp))
	require.Equal(t, VersionValid, validateReads(vm, creator, 4))
}

// A nonce written before the deletion belongs to the removed account and does not keep it alive.
func TestNetAbsentDestructIgnoresFieldsWrittenBeforeDeletion(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0x27, 0x54, 0x9})
	for _, tc := range []struct {
		name   string
		write  func(vm *VersionMap)
		absent bool
	}{
		{"nonce before deletion", func(vm *VersionMap) { vm.WriteNonce(addr, Version{TxIndex: 0}, 1, true) }, true},
		{"nonce written by the deleting tx", func(vm *VersionMap) { vm.WriteNonce(addr, Version{TxIndex: 1}, 1, true) }, false},
		{"balance retained by the deleting tx", func(vm *VersionMap) { vm.WriteBalance(addr, Version{TxIndex: 1}, *uint256.NewInt(5), true) }, false},
		{"recreated in a later tx", func(vm *VersionMap) { vm.WriteNonce(addr, Version{TxIndex: 2}, 1, true) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vm := NewVersionMap(nil)
			tc.write(vm)
			vm.WriteSelfDestruct(addr, Version{TxIndex: 1}, true, true)
			require.Equal(t, tc.absent, vm.netAbsentDestruct(addr, 3))
		})
	}
}
