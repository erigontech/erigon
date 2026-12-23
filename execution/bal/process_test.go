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

package bal_test

import (
	"fmt"
	"math/big"
	"sort"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	balpkg "github.com/erigontech/erigon/execution/bal"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// sliceTxIO is a read-only state.TxIO over per-tx read and write sets, for driving
// a TxIO consumer in tests. TxIndex -1 is the pre-block system call, so slot i
// holds TxIndex i-1.
type sliceTxIO struct {
	reads  []state.ReadSet
	writes []*state.WriteSet
}

func newSliceTxIO(numTx int) *sliceTxIO {
	return &sliceTxIO{reads: make([]state.ReadSet, numTx+1), writes: make([]*state.WriteSet, numTx+1)}
}

func (io *sliceTxIO) setReads(txIndex int, rs state.ReadSet)    { io.reads[txIndex+1] = rs }
func (io *sliceTxIO) setWrites(txIndex int, ws *state.WriteSet) { io.writes[txIndex+1] = ws }

func (io *sliceTxIO) Len() int { return len(io.reads) }

func (io *sliceTxIO) ReadSet(txIndex int) state.ReadSet {
	if i := txIndex + 1; i >= 0 && i < len(io.reads) {
		return io.reads[i]
	}
	return state.ReadSet{}
}

func (io *sliceTxIO) WriteSet(txIndex int) *state.WriteSet {
	if i := txIndex + 1; i >= 0 && i < len(io.writes) {
		return io.writes[i]
	}
	return nil
}

func (io *sliceTxIO) VersionMap() *state.VersionMap { return nil }

func TestCreateBALOrdering(t *testing.T) {
	addrA := accounts.InternAddress(common.HexToAddress("0x0000000000000000000000000000000000000001"))
	addrB := accounts.InternAddress(common.HexToAddress("0x0000000000000000000000000000000000000002"))
	slot1 := accounts.InternKey(common.BigToHash(big.NewInt(1)))
	slot2 := accounts.InternKey(common.BigToHash(big.NewInt(2)))

	readSets := map[int]state.ReadSet{}
	writeSets := map[int]*state.WriteSet{}

	// Pre-execution read to ensure addrA appears even without writes.
	addBalanceRead(readSets, -1, addrA, uint64(5))

	// Transaction 0: storage reads (out of order, with duplicates) and two writes to same slot.
	addStorageRead(readSets, 0, addrB, slot2)
	addStorageRead(readSets, 0, addrB, slot1)
	addStorageRead(readSets, 0, addrB, slot1)

	addStorageWrite(writeSets, 0, addrB, slot2, 10)
	addStorageWrite(writeSets, 0, addrB, slot2, 20) // later write with same index should win

	// Transaction 1: storage write to another slot.
	addStorageWrite(writeSets, 1, addrB, slot1, 5)

	// Post-execution: balance update for addrA.
	addBalanceWrite(writeSets, 2, addrA, 99)

	b := recordAll(readSets, writeSets)

	bal := balpkg.Create(0, b, nil, "", log.New())

	if len(bal) != 2 {
		t.Fatalf("expected two accounts in BAL, got %d", len(bal))
	}

	// Addresses must be sorted lexicographically.
	if bal[0].Address != addrA.Value() || bal[1].Address != addrB.Value() {
		t.Fatalf("unexpected account ordering: %x, %x", bal[0].Address, bal[1].Address)
	}

	// addrA should have a single balance change at post-exec index 3 (two txs => len+1).
	if len(bal[0].BalanceChanges) != 1 {
		t.Fatalf("expected 1 balance change for addrA, got %d", len(bal[0].BalanceChanges))
	}
	if bal[0].BalanceChanges[0].Index != 3 {
		t.Fatalf("expected post-exec index 3 for addrA balance change, got %d", bal[0].BalanceChanges[0].Index)
	}
	if bal[0].BalanceChanges[0].Value.Uint64() != 99 {
		t.Fatalf("unexpected balance value for addrA: %s", bal[0].BalanceChanges[0].Value.String())
	}

	accountB := bal[1]

	// Storage reads are only recorded for slots without writes.
	if len(accountB.StorageReads) != 0 {
		t.Fatalf("unexpected storage reads: %+v", accountB.StorageReads)
	}

	// Storage slots should be sorted lexicographically.
	if len(accountB.StorageChanges) != 2 {
		t.Fatalf("expected two storage slots for addrB, got %d", len(accountB.StorageChanges))
	}

	if accountB.StorageChanges[0].Slot != slot1 || accountB.StorageChanges[1].Slot != slot2 {
		t.Fatalf("storage slots not sorted: %x %x", accountB.StorageChanges[0].Slot, accountB.StorageChanges[1].Slot)
	}

	slot1Changes := accountB.StorageChanges[0].Changes
	if len(slot1Changes) != 1 || slot1Changes[0].Index != 2 || slot1Changes[0].Value.Uint64() != 5 {
		changes := make([]types.StorageChange, len(slot1Changes))
		for i, change := range slot1Changes {
			changes[i] = *change
		}
		t.Fatalf("unexpected slot1 change: %+v", changes)
	}

	slot2Changes := accountB.StorageChanges[1].Changes
	if len(slot2Changes) != 1 || slot2Changes[0].Index != 1 || slot2Changes[0].Value.Uint64() != 20 {
		t.Fatalf("slot2 changes not deduplicated or unsorted: %+v", slot2Changes)
	}
}

func addStorageRead(readSets map[int]state.ReadSet, txIdx int, addr accounts.Address, slot accounts.StorageKey) {
	addStorageReadVal(readSets, txIdx, addr, slot, *uint256.NewInt(0))
}

func addStorageReadVal(readSets map[int]state.ReadSet, txIdx int, addr accounts.Address, slot accounts.StorageKey, val uint256.Int) {
	rs := readSets[txIdx]
	rs.SetStorage(addr, slot, state.VersionedRead[uint256.Int]{Val: val})
	readSets[txIdx] = rs
}

func addBalanceRead(readSets map[int]state.ReadSet, txIdx int, addr accounts.Address, value uint64) {
	rs := readSets[txIdx]
	rs.SetBalance(addr, state.VersionedRead[uint256.Int]{Val: *uint256.NewInt(value)})
	readSets[txIdx] = rs
}

func writeSetFor(writeSets map[int]*state.WriteSet, txIdx int) *state.WriteSet {
	ws := writeSets[txIdx]
	if ws == nil {
		ws = &state.WriteSet{}
		writeSets[txIdx] = ws
	}
	return ws
}

func addStorageWrite(writeSets map[int]*state.WriteSet, txIdx int, addr accounts.Address, slot accounts.StorageKey, value uint64) {
	writeSetFor(writeSets, txIdx).SetStorage(addr, slot, &state.VersionedWrite[uint256.Int]{WriteHeader: state.WriteHeader{Address: addr, Path: state.StoragePath, Key: slot, Version: state.Version{TxIndex: txIdx}}, Val: *uint256.NewInt(value)})
}

func addBalanceWrite(writeSets map[int]*state.WriteSet, txIdx int, addr accounts.Address, value uint64) {
	writeSetFor(writeSets, txIdx).SetBalance(addr, &state.VersionedWrite[uint256.Int]{WriteHeader: state.WriteHeader{Address: addr, Path: state.BalancePath, Version: state.Version{TxIndex: txIdx}}, Val: *uint256.NewInt(value)})
}

func recordAll(reads map[int]state.ReadSet, writes map[int]*state.WriteSet) *state.BlockAccessListBuilder {
	indexSet := map[int]struct{}{}
	for txIdx := range reads {
		indexSet[txIdx] = struct{}{}
	}
	for txIdx := range writes {
		indexSet[txIdx] = struct{}{}
	}
	indices := make([]int, 0, len(indexSet))
	for txIdx := range indexSet {
		indices = append(indices, txIdx)
	}
	sort.Ints(indices)

	b := state.NewBlockAccessListBuilder()
	for _, txIdx := range indices {
		if ws, ok := writes[txIdx]; ok {
			b.AddAt(txIdx, reads[txIdx], ws)
		} else {
			b.AddAt(txIdx, reads[txIdx], nil)
		}
	}
	return b
}

// TestBALBlock943Direct constructs the BAL for bal-devnet-2 block 943
// (first Amsterdam block, 0 user txs) directly and verifies the hash
// matches the known-good value from the devnet header.
//
// Block 943 system calls:
//   - txIndex=-1: EIP-4788 beacon root (2 storage writes), EIP-2935 block hash (1 storage write)
//   - txIndex=0 (finalize): EIP-7002 withdrawal request dequeue (4 SLOADs + 4 SSTOREs, all net-zero),
//     EIP-7251 consolidation request dequeue (4 SLOADs + 4 SSTOREs, all net-zero)
//
// The system address (0xff..fe) is filtered out per EIP-7928.
// A list built from a prefix of the txs while they are published, then finished
// from the block's VersionedIO, equals one built at block end.
func TestCreateBALFromPublishedPrefix(t *testing.T) {
	addrA := accounts.InternAddress(common.HexToAddress("0x0000000000000000000000000000000000000001"))
	addrB := accounts.InternAddress(common.HexToAddress("0x0000000000000000000000000000000000000002"))
	slot1 := accounts.InternKey(common.BigToHash(big.NewInt(1)))

	io := newSliceTxIO(4)
	readSets := map[int]state.ReadSet{}
	writeSets := map[int]*state.WriteSet{}
	addBalanceRead(readSets, -1, addrA, uint64(5))
	addStorageRead(readSets, 0, addrB, slot1)
	addStorageWrite(writeSets, 0, addrB, slot1, 10)
	addStorageWrite(writeSets, 1, addrB, slot1, 5)
	addBalanceWrite(writeSets, 2, addrA, 99)
	for txIdx, rs := range readSets {
		io.setReads(txIdx, rs)
	}
	for txIdx, ws := range writeSets {
		io.setWrites(txIdx, ws)
	}

	want := balpkg.Create(0, nil, io, "", log.New()).Hash()
	for last := -1; last <= 2; last++ {
		b := state.NewBlockAccessListBuilder()
		for i := -1; i <= last; i++ {
			b.Add(i, io.ReadSet(i), io.WriteSet(i))
		}
		if got := balpkg.Create(0, b, io, "", log.New()).Hash(); got != want {
			t.Fatalf("prefix up to tx %d: hash %x, want %x", last, got, want)
		}
	}
}

func TestBALBlock943Direct(t *testing.T) {
	expectedHash := common.HexToHash("0x0e9aff2d3f1c6d5083afd44ef786e54858d50004845d5ae2f0437dd61b83d00d")

	// System contract addresses (sorted lexicographically)
	eip7002Addr := accounts.InternAddress(common.HexToAddress("0x00000961Ef480Eb55e80D19ad83579A64c007002")) // EIP-7002 Withdrawal Requests
	eip7251Addr := accounts.InternAddress(common.HexToAddress("0x0000BBdDc7CE488642fb579F8B00f3a590007251")) // EIP-7251 Consolidation Requests
	eip2935Addr := accounts.InternAddress(common.HexToAddress("0x0000F90827F1C53a10cb7A02335B175320002935")) // EIP-2935 Block Hash Store
	eip4788Addr := accounts.InternAddress(common.HexToAddress("0x000F3df6D732807Ef1319fB7B8bB8522d0Beac02")) // EIP-4788 Beacon Roots

	// Storage slots and values for block 943 (from RPC)
	slot4788Timestamp := accounts.InternKey(common.BigToHash(big.NewInt(0x1747))) // timestamp % 8191
	slot4788Root := accounts.InternKey(common.BigToHash(big.NewInt(0x3746)))      // (timestamp % 8191) + 8191
	slot2935 := accounts.InternKey(common.BigToHash(big.NewInt(0x3ae)))           // (blockNum-1) % 8191

	val4788Timestamp := uint256.NewInt(0x69862afc)
	val4788Root := new(uint256.Int)
	val4788Root.SetBytes(common.Hex2Bytes("6d29857d40bc9c49248f83435de3c0f4df64b701e77c8550a40b4981802ccc9c"))
	val2935 := new(uint256.Int)
	val2935.SetBytes(common.Hex2Bytes("52b76c49b7b2892ef00b543e27480f8e57ca399e8ddf4a2aba127b263988885c"))

	// EIP-7002 and EIP-7251 dequeue contracts read slots 0-3 (excess, count, head, tail)
	// when queue is empty. All SSTOREs write 0 back to zero-valued slots (net-zero → reads only).
	slot0 := accounts.InternKey(common.BigToHash(big.NewInt(0)))
	slot1 := accounts.InternKey(common.BigToHash(big.NewInt(1)))
	slot2 := accounts.InternKey(common.BigToHash(big.NewInt(2)))
	slot3 := accounts.InternKey(common.BigToHash(big.NewInt(3)))

	// Construct BAL directly. Addresses must be sorted lexicographically:
	// 0x00000961... < 0x0000BBdD... < 0x0000F908... < 0x000F3df6...
	bal := types.BlockAccessList{
		// EIP-7002: only storage reads (empty queue, all writes are net-zero)
		{
			Address:      eip7002Addr.Value(),
			StorageReads: []common.Hash{slot0.Value(), slot1.Value(), slot2.Value(), slot3.Value()},
		},
		// EIP-7251: only storage reads (empty queue, all writes are net-zero)
		{
			Address:      eip7251Addr.Value(),
			StorageReads: []common.Hash{slot0.Value(), slot1.Value(), slot2.Value(), slot3.Value()},
		},
		// EIP-2935: 1 storage change at accessIndex 0 (system call txIndex=-1)
		{
			Address: eip2935Addr.Value(),
			StorageChanges: []types.SlotChanges{
				{
					Slot:    slot2935,
					Changes: []*types.StorageChange{{Index: 0, Value: *val2935}},
				},
			},
		},
		// EIP-4788: 2 storage changes at accessIndex 0 (system call txIndex=-1)
		{
			Address: eip4788Addr.Value(),
			StorageChanges: []types.SlotChanges{
				{
					Slot:    slot4788Timestamp,
					Changes: []*types.StorageChange{{Index: 0, Value: *val4788Timestamp}},
				},
				{
					Slot:    slot4788Root,
					Changes: []*types.StorageChange{{Index: 0, Value: *val4788Root}},
				},
			},
		},
	}

	if err := bal.Validate(); err != nil {
		t.Fatalf("BAL validation failed: %v", err)
	}

	got := bal.Hash()
	t.Logf("BAL hash: %s", got.Hex())
	t.Logf("BAL debug: %s", bal.DebugString())
	if got != expectedHash {
		t.Fatalf("BAL hash mismatch:\n  got:      %s\n  expected: %s", got.Hex(), expectedHash.Hex())
	}
}

// TestBALBlock943ViaVersionedIO constructs the BAL through VersionedIO
// (the same path used during block execution) and verifies the hash.
func TestBALBlock943ViaVersionedIO(t *testing.T) {
	expectedHash := common.HexToHash("0x0e9aff2d3f1c6d5083afd44ef786e54858d50004845d5ae2f0437dd61b83d00d")

	// System address, system contracts
	systemAddr := accounts.InternAddress(common.HexToAddress("0xfffffffffffffffffffffffffffffffffffffffe"))
	eip7002Addr := accounts.InternAddress(common.HexToAddress("0x00000961Ef480Eb55e80D19ad83579A64c007002"))
	eip7251Addr := accounts.InternAddress(common.HexToAddress("0x0000BBdDc7CE488642fb579F8B00f3a590007251"))
	eip2935Addr := accounts.InternAddress(common.HexToAddress("0x0000F90827F1C53a10cb7A02335B175320002935"))
	eip4788Addr := accounts.InternAddress(common.HexToAddress("0x000F3df6D732807Ef1319fB7B8bB8522d0Beac02"))

	// Storage slots and values
	slot4788Timestamp := accounts.InternKey(common.BigToHash(big.NewInt(0x1747)))
	slot4788Root := accounts.InternKey(common.BigToHash(big.NewInt(0x3746)))
	slot2935 := accounts.InternKey(common.BigToHash(big.NewInt(0x3ae)))
	slot0 := accounts.InternKey(common.BigToHash(big.NewInt(0)))
	slot1 := accounts.InternKey(common.BigToHash(big.NewInt(1)))
	slot2 := accounts.InternKey(common.BigToHash(big.NewInt(2)))
	slot3 := accounts.InternKey(common.BigToHash(big.NewInt(3)))

	val4788Timestamp := uint256.NewInt(0x69862afc)
	val4788Root := new(uint256.Int)
	val4788Root.SetBytes(common.Hex2Bytes("6d29857d40bc9c49248f83435de3c0f4df64b701e77c8550a40b4981802ccc9c"))
	val2935 := new(uint256.Int)
	val2935.SetBytes(common.Hex2Bytes("52b76c49b7b2892ef00b543e27480f8e57ca399e8ddf4a2aba127b263988885c"))

	// Block 943 has 0 user txs. Tasks: txIndex=-1 (Initialize), txIndex=0 (Finalize).
	// NewVersionedIO(numTx) where numTx is the count of user transactions (0).
	// However, the Finalize task at txIndex=0 needs to be accommodated.
	readSets := map[int]state.ReadSet{}
	writeSets := map[int]*state.WriteSet{}

	// === txIndex=-1: Initialize system calls (EIP-4788, EIP-2935) ===

	// EIP-4788 contract: balance read+write (no-op), 2 storage writes
	addBalanceRead(readSets, -1, eip4788Addr, 0)
	addBalanceWrite(writeSets, -1, eip4788Addr, 0)
	addStorageWrite(writeSets, -1, eip4788Addr, slot4788Timestamp, val4788Timestamp.Uint64())
	writeSetFor(writeSets, -1).SetStorage(eip4788Addr, slot4788Root, &state.VersionedWrite[uint256.Int]{WriteHeader: state.WriteHeader{Address: eip4788Addr, Path: state.StoragePath, Key: slot4788Root, Version: state.Version{TxIndex: -1}}, Val: *val4788Root})

	// EIP-2935 contract: balance read+write (no-op), 1 storage write
	addBalanceRead(readSets, -1, eip2935Addr, 0)
	addBalanceWrite(writeSets, -1, eip2935Addr, 0)
	writeSetFor(writeSets, -1).SetStorage(eip2935Addr, slot2935, &state.VersionedWrite[uint256.Int]{WriteHeader: state.WriteHeader{Address: eip2935Addr, Path: state.StoragePath, Key: slot2935, Version: state.Version{TxIndex: -1}}, Val: *val2935})

	// === txIndex=0: Finalize system calls (EIP-7002, EIP-7251 dequeue) ===
	// Empty queue: read slots 0-3, write 0 back to each (net-zero → reads only)

	// EIP-7002: balance read+write (no-op), storage reads + net-zero writes
	addBalanceRead(readSets, 0, eip7002Addr, 0)
	addBalanceWrite(writeSets, 0, eip7002Addr, 0)
	addStorageRead(readSets, 0, eip7002Addr, slot0)
	addStorageRead(readSets, 0, eip7002Addr, slot1)
	addStorageRead(readSets, 0, eip7002Addr, slot2)
	addStorageRead(readSets, 0, eip7002Addr, slot3)
	addStorageWrite(writeSets, 0, eip7002Addr, slot0, 0) // net-zero: write 0 to 0-valued slot
	addStorageWrite(writeSets, 0, eip7002Addr, slot1, 0)
	addStorageWrite(writeSets, 0, eip7002Addr, slot2, 0)
	addStorageWrite(writeSets, 0, eip7002Addr, slot3, 0)

	// EIP-7251: balance read+write (no-op), storage reads + net-zero writes
	addBalanceRead(readSets, 0, eip7251Addr, 0)
	addBalanceWrite(writeSets, 0, eip7251Addr, 0)
	addStorageRead(readSets, 0, eip7251Addr, slot0)
	addStorageRead(readSets, 0, eip7251Addr, slot1)
	addStorageRead(readSets, 0, eip7251Addr, slot2)
	addStorageRead(readSets, 0, eip7251Addr, slot3)
	addStorageWrite(writeSets, 0, eip7251Addr, slot0, 0)
	addStorageWrite(writeSets, 0, eip7251Addr, slot1, 0)
	addStorageWrite(writeSets, 0, eip7251Addr, slot2, 0)
	addStorageWrite(writeSets, 0, eip7251Addr, slot3, 0)

	b := recordAll(readSets, writeSets)

	bal := balpkg.Create(943, b, nil, "", log.New())

	t.Logf("BAL accounts: %d", len(bal))
	for i, ac := range bal {
		t.Logf("  [%d] %s: storage_changes=%d storage_reads=%d balance_changes=%d nonce_changes=%d code_changes=%d",
			i, ac.Address.Hex(),
			len(ac.StorageChanges), len(ac.StorageReads),
			len(ac.BalanceChanges), len(ac.NonceChanges), len(ac.CodeChanges))
		for _, sc := range ac.StorageChanges {
			for _, ch := range sc.Changes {
				t.Logf("    slot %s [%d] -> %s", sc.Slot.Value().Hex(), ch.Index, ch.Value.Hex())
			}
		}
		for _, sr := range ac.StorageReads {
			t.Logf("    read slot %s", sr.Hex())
		}
	}

	got := bal.Hash()
	t.Logf("BAL hash: %s", got.Hex())
	if got != expectedHash {
		t.Logf("BAL debug: %s", bal.DebugString())
		t.Fatalf("BAL hash mismatch:\n  got:      %s\n  expected: %s", got.Hex(), expectedHash.Hex())
	}

	// Verify system address is absent
	for _, ac := range bal {
		if ac.Address == systemAddr.Value() {
			t.Fatal("system address should be absent from BAL")
		}
	}

	_ = fmt.Sprintf // suppress unused import
}

func TestProcessChecksBALSidecarAndComputedBAL(t *testing.T) {
	computed := balpkg.Create(1, state.NewBlockAccessListBuilder(), nil, "", log.New())
	computedBytes, err := types.EncodeBlockAccessListBytes(computed)
	require.NoError(t, err)
	other := types.BlockAccessList{{Address: common.HexToAddress("0x01")}}
	otherBytes, err := types.EncodeBlockAccessListBytes(other)
	require.NoError(t, err)
	sidecar := func(raw []byte) *types.BlockAccessListSidecar {
		s, err := types.DecodeBlockAccessListSidecar(raw)
		require.NoError(t, err)
		return s
	}

	process := func(headerHash common.Hash, stored *types.BlockAccessListSidecar) error {
		h := &types.Header{Number: *uint256.NewInt(1), GasLimit: 60_000_000, BlockAccessListHash: &headerHash}
		_, err := balpkg.Process(stored, h, state.NewBlockAccessListBuilder(), nil, true, false, "", log.New())
		return err
	}
	require.NoError(t, process(computed.Hash(), sidecar(computedBytes)))
	require.NoError(t, process(computed.Hash(), nil))
	require.ErrorContains(t, process(computed.Hash(), sidecar(otherBytes)), "hash mismatch")
	require.ErrorContains(t, process(computed.Hash(), types.NewBlockAccessListSidecar(other)), "hash mismatch")
	require.ErrorContains(t, process(other.Hash(), sidecar(otherBytes)), "block access list mismatch")
	require.ErrorContains(t, process(other.Hash(), nil), "block access list mismatch")
}

// executedBALSidecar returns a builder factory (each call yields a fresh,
// single-use builder equivalent to the executed block's IO), the computed BAL,
// and its sidecar.
func executedBALSidecar(t *testing.T) (func() *state.BlockAccessListBuilder, types.BlockAccessList, *types.BlockAccessListSidecar) {
	addr := accounts.InternAddress(common.HexToAddress("0x01"))
	slot := accounts.InternKey(common.BigToHash(big.NewInt(1)))
	writeSets := map[int]*state.WriteSet{}
	addBalanceWrite(writeSets, 0, addr, 7)
	addStorageWrite(writeSets, 1, addr, slot, 9)
	newBuilder := func() *state.BlockAccessListBuilder { return recordAll(map[int]state.ReadSet{}, writeSets) }

	computed := balpkg.Create(1, newBuilder(), nil, "", log.New())
	raw, err := types.EncodeBlockAccessListBytes(computed)
	require.NoError(t, err)
	sidecar, err := types.DecodeBlockAccessListSidecar(raw)
	require.NoError(t, err)
	return newBuilder, computed, sidecar
}

func TestProcessReturnsTheSidecarListWhenItMatches(t *testing.T) {
	newBuilder, computed, sidecar := executedBALSidecar(t)
	headerHash := computed.Hash()
	for _, test := range []struct {
		name     string
		gasLimit uint64
		bogota   bool
	}{
		{"within the pre-Bogota limit", 60_000_000, false},
		{"within the Bogota allowance", types.BalItemCost, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			h := &types.Header{Number: *uint256.NewInt(1), GasLimit: test.gasLimit, BlockAccessListHash: &headerHash}
			got, err := balpkg.Process(sidecar, h, newBuilder(), nil, true, test.bogota, "", log.New())
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.Same(t, &sidecar.BlockAccessList()[0], &got[0])
		})
	}
}

func TestProcessAppliesTheBogotaAllowanceToTheComputedList(t *testing.T) {
	newBuilder, computed, _ := executedBALSidecar(t)
	headerHash := computed.Hash()
	h := &types.Header{Number: *uint256.NewInt(1), GasLimit: types.BalItemCost, BlockAccessListHash: &headerHash}

	_, err := balpkg.Process(nil, h, newBuilder(), nil, true, false, "", log.New())
	require.ErrorIs(t, err, rules.ErrInvalidBlock)
	_, err = balpkg.Process(nil, h, newBuilder(), nil, true, true, "", log.New())
	require.NoError(t, err)
}

func TestProcessRejectsAMatchingSidecarTheHeaderDoesNotAllow(t *testing.T) {
	process := func(headerHash *common.Hash, gasLimit uint64) error {
		newBuilder, _, sidecar := executedBALSidecar(t)
		h := &types.Header{Number: *uint256.NewInt(1), GasLimit: gasLimit, BlockAccessListHash: headerHash}
		_, err := balpkg.Process(sidecar, h, newBuilder(), nil, true, false, "", log.New())
		return err
	}
	_, computed, _ := executedBALSidecar(t)
	computedHash := computed.Hash()
	require.ErrorContains(t, process(&common.Hash{1}, 60_000_000), "hash mismatch")
	require.ErrorIs(t, process(&computedHash, types.BalItemCost), rules.ErrInvalidBlock)
	require.ErrorContains(t, process(nil, 60_000_000), "BlockAccessListHash is nil")
}
