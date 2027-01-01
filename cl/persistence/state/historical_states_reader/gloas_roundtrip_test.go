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

package historical_states_reader

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/snapshotsynctest"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

// compressSSZ encodes an SSZ-encodable object and zstd-compresses the result.
// This matches the storage format used by the beacon state antiquary for
// per-slot GLOAS fields.
func compressSSZ(t *testing.T, obj interface {
	EncodeSSZ(buf []byte) ([]byte, error)
},
) []byte {
	t.Helper()
	sszData, err := obj.EncodeSSZ(nil)
	require.NoError(t, err)
	return compressRawSSZ(t, sszData)
}

// compressRawSSZ zstd-compresses raw bytes (already SSZ-encoded).
func compressRawSSZ(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, err := zstd.NewWriter(&buf)
	require.NoError(t, err)
	_, err = enc.Write(raw)
	require.NoError(t, err)
	require.NoError(t, enc.Close())
	return buf.Bytes()
}

// compressZeros returns a valid zstd-compressed stream of n zero bytes.
func compressZeros(t *testing.T, n int) []byte {
	t.Helper()
	return compressRawSSZ(t, make([]byte, n))
}

// mockGetValFn builds a GetValFn backed by an in-memory map[table][key] -> value.
func mockGetValFn(data map[string]map[string][]byte) state_accessors.GetValFn {
	return func(table string, key []byte) ([]byte, error) {
		if t, ok := data[table]; ok {
			if v, ok2 := t[string(key)]; ok2 {
				return v, nil
			}
		}
		return nil, nil
	}
}

// ---------------------------------------------------------------------------
// Unit tests for readCompressedSSZ / ReadQueueSSZ helpers
// ---------------------------------------------------------------------------

// TestReadCompressedSSZ_ExecutionPayloadBid round-trips an ExecutionPayloadBid
// through compress -> store -> readCompressedSSZ, including BlobKzgCommitments.
func TestReadCompressedSSZ_ExecutionPayloadBid(t *testing.T) {
	// Build a bid with non-empty BlobKzgCommitments to exercise the variable-length field.
	commitments := solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48)
	c1 := &cltypes.KZGCommitment{}
	copy(c1[:], bytes.Repeat([]byte{0xAA}, 48))
	c2 := &cltypes.KZGCommitment{}
	copy(c2[:], bytes.Repeat([]byte{0xBB}, 48))
	commitments.Append(c1)
	commitments.Append(c2)

	bid := &cltypes.ExecutionPayloadBid{
		ParentBlockHash:       common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111"),
		ParentBlockRoot:       common.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222"),
		BlockHash:             common.HexToHash("0x3333333333333333333333333333333333333333333333333333333333333333"),
		PrevRandao:            common.HexToHash("0x4444444444444444444444444444444444444444444444444444444444444444"),
		FeeRecipient:          common.HexToAddress("0x6666666666666666666666666666666666666666"),
		GasLimit:              30_000_000,
		BuilderIndex:          7,
		Slot:                  1000,
		Value:                 5_000_000_000,
		ExecutionPayment:      1_000_000_000,
		BlobKzgCommitments:    *commitments,
		ExecutionRequestsRoot: common.HexToHash("0x5555555555555555555555555555555555555555555555555555555555555555"),
	}

	slot := uint64(1000)
	key := string(base_encoding.Encode64ToBytes4(slot))
	compressed := compressSSZ(t, bid)

	getter := mockGetValFn(map[string]map[string][]byte{
		kv.LatestExecutionPayloadBidTable: {key: compressed},
	})

	got := new(cltypes.ExecutionPayloadBid)
	require.NoError(t, readCompressedSSZ(getter, slot, kv.LatestExecutionPayloadBidTable, got, int(clparams.GloasVersion)))

	require.Equal(t, bid.ParentBlockHash, got.ParentBlockHash)
	require.Equal(t, bid.ParentBlockRoot, got.ParentBlockRoot)
	require.Equal(t, bid.BlockHash, got.BlockHash)
	require.Equal(t, bid.PrevRandao, got.PrevRandao)
	require.Equal(t, bid.FeeRecipient, got.FeeRecipient)
	require.Equal(t, bid.GasLimit, got.GasLimit)
	require.Equal(t, bid.BuilderIndex, got.BuilderIndex)
	require.Equal(t, bid.Slot, got.Slot)
	require.Equal(t, bid.Value, got.Value)
	require.Equal(t, bid.ExecutionPayment, got.ExecutionPayment)
	require.Equal(t, bid.ExecutionRequestsRoot, got.ExecutionRequestsRoot)
	// BlobKzgCommitments: the only variable-length field — verify count and content.
	require.Equal(t, 2, got.BlobKzgCommitments.Len())
	gotC0 := got.BlobKzgCommitments.Get(0)
	gotC1 := got.BlobKzgCommitments.Get(1)
	require.Equal(t, c1[:], gotC0[:])
	require.Equal(t, c2[:], gotC1[:])
}

// TestReadCompressedSSZ_MissingData verifies that readCompressedSSZ returns
// ErrMissingGloasData when the table contains no entry for the requested slot,
// rather than silently producing a zero-valued object.
func TestReadCompressedSSZ_MissingData(t *testing.T) {
	slot := uint64(500)
	getter := mockGetValFn(map[string]map[string][]byte{})

	bid := new(cltypes.ExecutionPayloadBid)
	err := readCompressedSSZ(getter, slot, kv.LatestExecutionPayloadBidTable, bid, int(clparams.GloasVersion))
	require.ErrorIs(t, err, ErrMissingGloasData)
	require.ErrorContains(t, err, kv.LatestExecutionPayloadBidTable)
	require.ErrorContains(t, err, "500")
}

func TestReadCompressedSSZ_CorruptPtcWindowIsNotMissing(t *testing.T) {
	const slot = uint64(64)
	key := string(base_encoding.Encode64ToBytes4(slot))
	windowSize := solid.NewUint64VectorOfVectors(64, 512).EncodingSizeSSZ()
	for _, tc := range []struct {
		name string
		row  []byte
	}{
		{name: "invalid zstd", row: []byte("invalid")},
		{name: "wrong SSZ length", row: compressRawSSZ(t, []byte{1})},
		{name: "oversized SSZ", row: compressRawSSZ(t, make([]byte, windowSize+1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			getter := mockGetValFn(map[string]map[string][]byte{
				kv.PtcWindowEpochTable: {key: tc.row},
			})
			window := solid.NewUint64VectorOfVectors(64, 512)
			err := readCompressedSSZ(getter, slot, kv.PtcWindowEpochTable, window, int(clparams.GloasVersion))
			require.Error(t, err)
			require.NotErrorIs(t, err, ErrMissingGloasData)
		})
	}
}

// TestReadRequiredQueueSSZ_MissingDump verifies that ReadBuildersSSZ and
// ReadRequiredQueueSSZ return ErrMissingGloasData when the dump table has no
// entry for the target dump slot after the fork.
func TestReadRequiredQueueSSZ_MissingDump(t *testing.T) {
	// Use a slot that is NOT dump-aligned so the function computes a dump slot
	// and looks it up.
	slot := uint64(clparams.SlotsPerDump + 10) // dump slot = SlotsPerDump, query slot = SlotsPerDump+10
	forkSlot := uint64(32)
	getter := mockGetValFn(map[string]map[string][]byte{})

	builders := solid.NewStaticListSSZ[*cltypes.Builder](1024, new(cltypes.Builder).EncodingSizeSSZ())
	err := ReadBuildersSSZ(getter, slot, forkSlot, 1024, builders)
	require.ErrorIs(t, err, ErrMissingGloasData)
	require.ErrorContains(t, err, kv.BuildersDump)

	// Same for BuilderPendingWithdrawals
	bpw := solid.NewStaticListSSZ[*cltypes.BuilderPendingWithdrawal](1024, new(cltypes.BuilderPendingWithdrawal).EncodingSizeSSZ())
	err = ReadRequiredQueueSSZ(getter, slot, forkSlot, kv.BuilderPendingWithdrawalsDump, kv.BuilderPendingWithdrawals, bpw)
	require.ErrorIs(t, err, ErrMissingGloasData)
	require.ErrorContains(t, err, kv.BuilderPendingWithdrawalsDump)

	// Same for PayloadExpectedWithdrawals
	pew := solid.NewStaticListSSZ[*cltypes.Withdrawal](16, new(cltypes.Withdrawal).EncodingSizeSSZ())
	err = ReadRequiredQueueSSZ(getter, slot, forkSlot, kv.PayloadExpectedWithdrawalsDump, kv.PayloadExpectedWithdrawals, pew)
	require.ErrorIs(t, err, ErrMissingGloasData)
	require.ErrorContains(t, err, kv.PayloadExpectedWithdrawalsDump)

	dumpSlot := uint64(clparams.SlotsPerDump)
	forkJustBeforeDump := dumpSlot - 32
	afterForkBuilders := solid.NewStaticListSSZ[*cltypes.Builder](1024, new(cltypes.Builder).EncodingSizeSSZ())
	err = ReadBuildersSSZ(getter, dumpSlot, forkJustBeforeDump, 1024, afterForkBuilders)
	require.ErrorIs(t, err, ErrMissingGloasData)
	require.ErrorContains(t, err, kv.BuildersDump)
}

// TestReadBuildersSSZ_MissedForkSlotBlock verifies that a missing dump at
// the fork slot starts from an empty list: the antiquary writes no Gloas dump
// when the fork-slot block is missed, and the first Gloas diff holds the full list.
func TestReadBuildersSSZ_MissedForkSlotBlock(t *testing.T) {
	forkSlot := uint64(clparams.SlotsPerDump)
	slot := forkSlot + 1

	builders := solid.NewStaticListSSZ[*cltypes.Builder](1024, new(cltypes.Builder).EncodingSizeSSZ())
	builders.Append(&cltypes.Builder{Pubkey: common.Bytes48{0x01}, Balance: 100})
	builders.Append(&cltypes.Builder{Pubkey: common.Bytes48{0x02}, Balance: 200})

	diff := encodeBuildersRow(t, readerBuilders(), builders)

	getter := mockGetValFn(map[string]map[string][]byte{
		kv.Builders: {string(base_encoding.Encode64ToBytes4(slot)): diff},
	})

	got := solid.NewStaticListSSZ[*cltypes.Builder](1024, new(cltypes.Builder).EncodingSizeSSZ())
	require.NoError(t, ReadBuildersSSZ(getter, slot, forkSlot, 1024, got))
	require.Equal(t, 2, got.Len())
	require.Equal(t, common.Bytes48{0x01}, got.Get(0).Pubkey)
	require.Equal(t, common.Bytes48{0x02}, got.Get(1).Pubkey)
}

// TestReadBuildersSSZ_MissingDumpAtForkSlotWithBlock verifies that a
// missing dump at a fork slot with a block replays the full-list diff stored at
// the fork slot itself.
func TestReadBuildersSSZ_MissingDumpAtForkSlotWithBlock(t *testing.T) {
	forkSlot := uint64(clparams.SlotsPerDump)
	slot := forkSlot + 1
	newList := func() *solid.ListSSZ[*cltypes.Builder] {
		return solid.NewStaticListSSZ[*cltypes.Builder](1024, new(cltypes.Builder).EncodingSizeSSZ())
	}

	atFork := newList()
	atFork.Append(&cltypes.Builder{Pubkey: common.Bytes48{0x01}, Balance: 100})
	forkDiff := encodeBuildersRow(t, newList(), atFork)

	afterFork := newList()
	afterFork.Append(&cltypes.Builder{Pubkey: common.Bytes48{0x01}, Balance: 100})
	afterFork.Append(&cltypes.Builder{Pubkey: common.Bytes48{0x02}, Balance: 200})
	nextDiff := encodeBuildersRow(t, atFork, afterFork)

	getter := mockGetValFn(map[string]map[string][]byte{
		kv.Builders: {
			string(base_encoding.Encode64ToBytes4(forkSlot)): forkDiff,
			string(base_encoding.Encode64ToBytes4(slot)):     nextDiff,
		},
	})

	got := newList()
	require.NoError(t, ReadBuildersSSZ(getter, slot, forkSlot, 1024, got))
	require.Equal(t, 2, got.Len())
	require.Equal(t, common.Bytes48{0x01}, got.Get(0).Pubkey)
	require.Equal(t, common.Bytes48{0x02}, got.Get(1).Pubkey)
}

// TestReadBuildersSSZ_WithData verifies that ReadBuildersSSZ succeeds and
// returns correct data when the dump at the fork slot is populated.
func TestReadBuildersSSZ_WithData(t *testing.T) {
	builders := solid.NewStaticListSSZ[*cltypes.Builder](1024, new(cltypes.Builder).EncodingSizeSSZ())
	builders.Append(&cltypes.Builder{
		Pubkey: common.Bytes48{0x01}, Balance: 100,
	})

	sszData, err := builders.EncodeSSZ(nil)
	require.NoError(t, err)
	compressed := compressRawSSZ(t, sszData)

	slot := uint64(clparams.SlotsPerDump) // dump-aligned
	dumpKey := string(base_encoding.Encode64ToBytes4(slot))

	getter := mockGetValFn(map[string]map[string][]byte{
		kv.BuildersDump: {dumpKey: compressed},
	})

	got := solid.NewStaticListSSZ[*cltypes.Builder](1024, new(cltypes.Builder).EncodingSizeSSZ())
	require.NoError(t, ReadBuildersSSZ(getter, slot, slot, 1024, got))
	require.Equal(t, 1, got.Len())
	require.Equal(t, common.Bytes48{0x01}, got.Get(0).Pubkey)
}

// TestReadCompressedSSZ_BuilderPendingPayments round-trips a BuilderPendingPayments
// VectorSSZ through compress -> readCompressedSSZ.
func TestReadCompressedSSZ_BuilderPendingPayments(t *testing.T) {
	slotsPerEpoch := uint64(32)
	payments := solid.NewVectorSSZ[*cltypes.BuilderPendingPayment](int(2 * slotsPerEpoch))
	// Populate a couple of entries.
	payments.Set(0, &cltypes.BuilderPendingPayment{
		Weight: 100,
		Withdrawal: &cltypes.BuilderPendingWithdrawal{
			FeeRecipient: common.HexToAddress("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
			Amount:       500,
			BuilderIndex: 3,
		},
	})
	payments.Set(1, &cltypes.BuilderPendingPayment{
		Weight: 200,
		Withdrawal: &cltypes.BuilderPendingWithdrawal{
			FeeRecipient: common.HexToAddress("0xcccccccccccccccccccccccccccccccccccccccc"),
			Amount:       1000,
			BuilderIndex: 5,
		},
	})

	sszData, err := payments.EncodeSSZ(nil)
	require.NoError(t, err)
	compressed := compressRawSSZ(t, sszData)

	slot := uint64(2000)
	key := string(base_encoding.Encode64ToBytes4(slot))

	getter := mockGetValFn(map[string]map[string][]byte{
		kv.BuilderPendingPaymentsTable: {key: compressed},
	})

	got := solid.NewVectorSSZ[*cltypes.BuilderPendingPayment](int(2 * slotsPerEpoch))
	require.NoError(t, readCompressedSSZ(getter, slot, kv.BuilderPendingPaymentsTable, got, int(clparams.GloasVersion)))

	require.Equal(t, payments.Length(), got.Length())
	p0 := got.Get(0)
	require.Equal(t, uint64(100), p0.Weight)
	require.Equal(t, uint64(500), p0.Withdrawal.Amount)
	require.Equal(t, uint64(3), p0.Withdrawal.BuilderIndex)

	p1 := got.Get(1)
	require.Equal(t, uint64(200), p1.Weight)
	require.Equal(t, uint64(1000), p1.Withdrawal.Amount)
	require.Equal(t, uint64(5), p1.Withdrawal.BuilderIndex)
}

// TestReadBuildersSSZ_Dump writes a Builders dump at a SlotsPerDump-aligned
// slot after the fork and reads every field back.
func TestReadBuildersSSZ_Dump(t *testing.T) {
	// Create a list with two builders
	builders := solid.NewStaticListSSZ[*cltypes.Builder](1024, new(cltypes.Builder).EncodingSizeSSZ())
	builders.Append(&cltypes.Builder{
		Pubkey:            common.Bytes48{0x01, 0x02, 0x03},
		Version:           1,
		ExecutionAddress:  common.HexToAddress("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
		Balance:           1_000_000,
		DepositEpoch:      10,
		WithdrawableEpoch: 100,
	})
	builders.Append(&cltypes.Builder{
		Pubkey:            common.Bytes48{0x04, 0x05, 0x06},
		Version:           2,
		ExecutionAddress:  common.HexToAddress("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
		Balance:           2_000_000,
		DepositEpoch:      20,
		WithdrawableEpoch: 200,
	})

	// Serialize and compress the dump
	sszData, err := builders.EncodeSSZ(nil)
	require.NoError(t, err)
	compressed := compressRawSSZ(t, sszData)

	// Place at a SlotsPerDump-aligned slot
	slot := uint64(clparams.SlotsPerDump) // = 1536
	dumpKey := string(base_encoding.Encode64ToBytes4(slot))

	getter := mockGetValFn(map[string]map[string][]byte{
		kv.BuildersDump: {dumpKey: compressed},
	})

	got := solid.NewStaticListSSZ[*cltypes.Builder](1024, new(cltypes.Builder).EncodingSizeSSZ())
	require.NoError(t, ReadBuildersSSZ(getter, slot, 0, 1024, got))

	require.Equal(t, 2, got.Len())

	b0 := got.Get(0)
	require.Equal(t, common.Bytes48{0x01, 0x02, 0x03}, b0.Pubkey)
	require.Equal(t, uint8(1), b0.Version)
	require.Equal(t, uint64(1_000_000), b0.Balance)
	require.Equal(t, uint64(10), b0.DepositEpoch)
	require.Equal(t, uint64(100), b0.WithdrawableEpoch)

	b1 := got.Get(1)
	require.Equal(t, common.Bytes48{0x04, 0x05, 0x06}, b1.Pubkey)
	require.Equal(t, uint8(2), b1.Version)
	require.Equal(t, uint64(2_000_000), b1.Balance)
}

// TestReadQueueSSZ_BuilderPendingWithdrawals_DumpOnly tests ReadQueueSSZ for
// BuilderPendingWithdrawals using a dump snapshot with no diffs.
func TestReadQueueSSZ_BuilderPendingWithdrawals_DumpOnly(t *testing.T) {
	list := solid.NewStaticListSSZ[*cltypes.BuilderPendingWithdrawal](
		1024, new(cltypes.BuilderPendingWithdrawal).EncodingSizeSSZ(),
	)
	list.Append(&cltypes.BuilderPendingWithdrawal{
		FeeRecipient: common.HexToAddress("0xdddddddddddddddddddddddddddddddddddddd"),
		Amount:       777,
		BuilderIndex: 42,
	})

	sszData, err := list.EncodeSSZ(nil)
	require.NoError(t, err)
	compressed := compressRawSSZ(t, sszData)

	slot := uint64(0)
	dumpKey := string(base_encoding.Encode64ToBytes4(slot))

	getter := mockGetValFn(map[string]map[string][]byte{
		kv.BuilderPendingWithdrawalsDump: {dumpKey: compressed},
	})

	got := solid.NewStaticListSSZ[*cltypes.BuilderPendingWithdrawal](
		1024, new(cltypes.BuilderPendingWithdrawal).EncodingSizeSSZ(),
	)
	require.NoError(t, ReadQueueSSZ(getter, slot, kv.BuilderPendingWithdrawalsDump, kv.BuilderPendingWithdrawals, got))

	require.Equal(t, 1, got.Len())
	w0 := got.Get(0)
	require.Equal(t, uint64(777), w0.Amount)
	require.Equal(t, uint64(42), w0.BuilderIndex)
}

func TestReadQueueSSZ_BuilderPendingWithdrawals_DumpWithDiff(t *testing.T) {
	newList := func() *solid.ListSSZ[*cltypes.BuilderPendingWithdrawal] {
		return solid.NewStaticListSSZ[*cltypes.BuilderPendingWithdrawal](1024, new(cltypes.BuilderPendingWithdrawal).EncodingSizeSSZ())
	}
	first := &cltypes.BuilderPendingWithdrawal{Amount: 1, BuilderIndex: 1}
	second := &cltypes.BuilderPendingWithdrawal{Amount: 2, BuilderIndex: 2}
	dump := newList()
	dump.Append(first)
	sszDump, err := dump.EncodeSSZ(nil)
	require.NoError(t, err)

	updated := newList()
	updated.Append(first)
	updated.Append(second)
	encoder := base_encoding.NewSSZQueueEncoder(func(a, b *cltypes.BuilderPendingWithdrawal) bool { return *a == *b })
	encoder.Initialize(dump)
	var diff bytes.Buffer
	require.NoError(t, encoder.WriteDiff(&diff, updated))

	getter := mockGetValFn(map[string]map[string][]byte{
		kv.BuilderPendingWithdrawalsDump: {string(base_encoding.Encode64ToBytes4(0)): compressRawSSZ(t, sszDump)},
		kv.BuilderPendingWithdrawals:     {string(base_encoding.Encode64ToBytes4(1)): diff.Bytes()},
	})

	got := newList()
	require.NoError(t, ReadQueueSSZ(getter, 1, kv.BuilderPendingWithdrawalsDump, kv.BuilderPendingWithdrawals, got))
	require.Equal(t, 2, got.Len())
	require.Equal(t, *first, *got.Get(0))
	require.Equal(t, *second, *got.Get(1))
}

// TestReadQueueSSZ_EmptyDumpNoDiffs ensures ReadQueueSSZ returns an empty list
// when neither dump nor diffs are present.
func TestReadQueueSSZ_EmptyDumpNoDiffs(t *testing.T) {
	getter := mockGetValFn(map[string]map[string][]byte{})
	slot := uint64(100)

	got := solid.NewStaticListSSZ[*cltypes.BuilderPendingWithdrawal](1024, new(cltypes.BuilderPendingWithdrawal).EncodingSizeSSZ())
	require.NoError(t, ReadQueueSSZ(getter, slot, kv.BuilderPendingWithdrawalsDump, kv.BuilderPendingWithdrawals, got))
	require.Equal(t, 0, got.Len())
}

// TestReadCompressedSSZ_ExecutionPayloadAvailability tests round-trip for the
// execution_payload_availability bit-vector (GLOAS field).
func TestReadCompressedSSZ_ExecutionPayloadAvailability(t *testing.T) {
	slotsPerHistoricalRoot := int(clparams.MainnetBeaconConfig.SlotsPerHistoricalRoot)
	bv := solid.NewBitVector(slotsPerHistoricalRoot)
	// Set a few bits
	require.NoError(t, bv.SetBitAt(0, true))
	require.NoError(t, bv.SetBitAt(42, true))
	require.NoError(t, bv.SetBitAt(slotsPerHistoricalRoot-1, true))

	sszData, err := bv.EncodeSSZ(nil)
	require.NoError(t, err)
	compressed := compressRawSSZ(t, sszData)

	slot := uint64(3000)
	key := string(base_encoding.Encode64ToBytes4(slot))

	getter := mockGetValFn(map[string]map[string][]byte{
		kv.ExecutionPayloadAvailabilityTable: {key: compressed},
	})

	got := solid.NewBitVector(slotsPerHistoricalRoot)
	require.NoError(t, readCompressedSSZ(getter, slot, kv.ExecutionPayloadAvailabilityTable, got, int(clparams.GloasVersion)))

	require.True(t, got.GetBitAt(0))
	require.True(t, got.GetBitAt(42))
	require.True(t, got.GetBitAt(slotsPerHistoricalRoot-1))
	require.False(t, got.GetBitAt(1))
	require.False(t, got.GetBitAt(100))
}

func TestReadQueueSSZWrapsCorruptDiff(t *testing.T) {
	withdrawals := solid.NewStaticListSSZ[*cltypes.BuilderPendingWithdrawal](1024, new(cltypes.BuilderPendingWithdrawal).EncodingSizeSSZ())
	withdrawals.Append(&cltypes.BuilderPendingWithdrawal{Amount: 100})
	dump, err := withdrawals.EncodeSSZ(nil)
	require.NoError(t, err)

	diff := make([]byte, 4)
	binary.LittleEndian.PutUint32(diff, uint32(withdrawals.Len()+1))
	dumpSlot := uint64(clparams.SlotsPerDump)
	diffSlot := dumpSlot + 1
	getter := mockGetValFn(map[string]map[string][]byte{
		kv.BuilderPendingWithdrawalsDump: {string(base_encoding.Encode64ToBytes4(dumpSlot)): compressRawSSZ(t, dump)},
		kv.BuilderPendingWithdrawals:     {string(base_encoding.Encode64ToBytes4(diffSlot)): diff},
	})

	tests := []struct {
		name string
		read func(*solid.ListSSZ[*cltypes.BuilderPendingWithdrawal]) error
	}{
		{
			name: "optional dump",
			read: func(out *solid.ListSSZ[*cltypes.BuilderPendingWithdrawal]) error {
				return ReadQueueSSZ(getter, diffSlot, kv.BuilderPendingWithdrawalsDump, kv.BuilderPendingWithdrawals, out)
			},
		},
		{
			name: "required dump",
			read: func(out *solid.ListSSZ[*cltypes.BuilderPendingWithdrawal]) error {
				return ReadRequiredQueueSSZ(getter, diffSlot, 0, kv.BuilderPendingWithdrawalsDump, kv.BuilderPendingWithdrawals, out)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			out := solid.NewStaticListSSZ[*cltypes.BuilderPendingWithdrawal](1024, new(cltypes.BuilderPendingWithdrawal).EncodingSizeSSZ())
			err := test.read(out)
			require.ErrorIs(t, err, base_encoding.ErrCorruptQueueDiff)
			require.ErrorContains(t, err, kv.BuilderPendingWithdrawals)
			require.ErrorContains(t, err, fmt.Sprint(diffSlot))
		})
	}
}

// ---------------------------------------------------------------------------
// Integration test: ReadHistoricalState() end-to-end for GLOAS
// ---------------------------------------------------------------------------

type gloasHistoricalStateFixture struct {
	db                                 kv.RwDB
	reader                             *HistoricalStatesReader
	expectedLatestBlockHash            common.Hash
	expectedNextWithdrawalBuilderIndex uint64
	expectedBid                        *cltypes.ExecutionPayloadBid
	expectedBuilders                   *solid.ListSSZ[*cltypes.Builder]
	expectedBPW                        *solid.ListSSZ[*cltypes.BuilderPendingWithdrawal]
	expectedPEW                        *solid.ListSSZ[*cltypes.Withdrawal]
}

func seedGloasHistoricalState(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64) *gloasHistoricalStateFixture {
	t.Helper()
	return seedHistoricalState(t, cfg, slot, clparams.GloasVersion)
}

func seedHistoricalState(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64, version clparams.StateVersion) *gloasHistoricalStateFixture {
	t.Helper()
	require.Zero(t, slot%cfg.SlotsPerEpoch)

	genesisState, err := initial_state.GetGenesisState(t.Context(), chainspec.MainnetChainID)
	require.NoError(t, err)
	numValidators := uint64(genesisState.ValidatorLength())

	expectedLatestBlockHash := common.HexToHash("0xabcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789")
	expectedNextWithdrawalBuilderIndex := uint64(42)

	expectedBid := &cltypes.ExecutionPayloadBid{
		ParentBlockHash:       common.HexToHash("0x1100000000000000000000000000000000000000000000000000000000000011"),
		BlockHash:             common.HexToHash("0x2200000000000000000000000000000000000000000000000000000000000022"),
		BuilderIndex:          7,
		Slot:                  slot,
		Value:                 5_000_000_000,
		BlobKzgCommitments:    *solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
		ExecutionRequestsRoot: common.HexToHash("0x3300000000000000000000000000000000000000000000000000000000000033"),
	}

	expectedBuilders := solid.NewStaticListSSZ[*cltypes.Builder](int(cfg.BuilderRegistryLimit), new(cltypes.Builder).EncodingSizeSSZ())
	expectedBuilders.Append(&cltypes.Builder{
		Pubkey: common.Bytes48{0xAA}, Version: 1, Balance: 999,
		ExecutionAddress: common.HexToAddress("0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"),
	})

	expectedBPW := solid.NewStaticListSSZ[*cltypes.BuilderPendingWithdrawal](
		int(cfg.BuilderPendingWithdrawalsLimit), new(cltypes.BuilderPendingWithdrawal).EncodingSizeSSZ(),
	)
	expectedBPW.Append(&cltypes.BuilderPendingWithdrawal{
		FeeRecipient: common.HexToAddress("0xdddddddddddddddddddddddddddddddddddddddd"),
		Amount:       777, BuilderIndex: 3,
	})

	expectedPEW := solid.NewStaticListSSZ[*cltypes.Withdrawal](
		int(cfg.MaxWithdrawalsPerPayload), new(cltypes.Withdrawal).EncodingSizeSSZ(),
	)

	expectedEPA := solid.NewBitVector(int(cfg.SlotsPerHistoricalRoot))
	require.NoError(t, expectedEPA.SetBitAt(7, true))
	require.NoError(t, expectedEPA.SetBitAt(100, true))

	expectedBPP := solid.NewVectorSSZ[*cltypes.BuilderPendingPayment](int(2 * cfg.SlotsPerEpoch))
	expectedBPP.Set(3, &cltypes.BuilderPendingPayment{
		Weight: 12345,
		Withdrawal: &cltypes.BuilderPendingWithdrawal{
			FeeRecipient: common.HexToAddress("0xff00ff00ff00ff00ff00ff00ff00ff00ff00ff00"),
			Amount:       9876,
			BuilderIndex: 11,
		},
	})

	expectedPtcWindow := solid.NewUint64VectorOfVectors(int((2+cfg.MinSeedLookahead)*cfg.SlotsPerEpoch), int(cfg.PtcSize))
	expectedPtcWindow.Get(2).Set(5, 42)

	slotData := &state_accessors.SlotData{
		Version:                      version,
		ValidatorLength:              numValidators,
		Eth1DataLength:               1,
		Eth1Data:                     genesisState.Eth1Data(),
		Eth1DepositIndex:             genesisState.Eth1DepositIndex(),
		Fork:                         genesisState.Fork(),
		NextWithdrawalIndex:          0,
		NextWithdrawalValidatorIndex: 0,
		DepositRequestsStartIndex:    0,
		NextWithdrawalBuilderIndex:   expectedNextWithdrawalBuilderIndex,
		LatestBlockHash:              expectedLatestBlockHash,
	}

	epochData := &state_accessors.EpochData{
		TotalActiveBalance:          1_000_000,
		JustificationBits:           &cltypes.JustificationBits{},
		CurrentJustifiedCheckpoint:  genesisState.CurrentJustifiedCheckpoint(),
		PreviousJustifiedCheckpoint: genesisState.PreviousJustifiedCheckpoint(),
		FinalizedCheckpoint:         genesisState.FinalizedCheckpoint(),
		HistoricalSummariesLength:   0,
		HistoricalRootsLength:       0,
		ProposerLookahead:           solid.NewUint64VectorSSZ(int((1 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch)),
		BeaconConfig:                cfg,
		Version:                     version,
	}

	var slotDataBuf bytes.Buffer
	require.NoError(t, slotData.Serialize(&slotDataBuf))

	var epochDataBuf bytes.Buffer
	require.NoError(t, epochData.Serialize(&epochDataBuf))

	slotKey := base_encoding.Encode64ToBytes4(slot)
	roundedSlot := cfg.RoundSlotToEpoch(slot)
	roundedKey := base_encoding.Encode64ToBytes4(roundedSlot)
	genesisKey := base_encoding.Encode64ToBytes4(0)
	dumpKey := base_encoding.Encode64ToBytes4(slot - slot%clparams.SlotsPerDump)

	block := cltypes.NewSignedBeaconBlock(cfg, cfg.GetCurrentStateVersion(slot/cfg.SlotsPerEpoch))
	block.Block.Slot = slot
	block.Block.ProposerIndex = 0
	block.Block.Body.SyncAggregate = cltypes.NewSyncAggregate()

	mockReader := tests.NewMockBlockReader()
	mockReader.U[slot] = block

	genesisBalances := make([]byte, numValidators*8)
	compressedBalances := compressRawSSZ(t, genesisBalances)
	compressedEffBalances := compressRawSSZ(t, genesisBalances)
	compressedSlashings := compressZeros(t, int(cfg.EpochsPerSlashingsVector)*8)
	compressedInactivity := compressZeros(t, int(numValidators)*8)
	intraRandaoMix := make([]byte, 32)

	compressedBid := compressSSZ(t, expectedBid)
	compressedEPA := compressSSZ(t, expectedEPA)
	compressedBPP := compressSSZ(t, expectedBPP)
	compressedPtcWindow := compressSSZ(t, expectedPtcWindow)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	zeroHash := make([]byte, 32)
	for e := range slot / cfg.SlotsPerEpoch {
		require.NoError(t, tx.Put(kv.RandaoMixes, base_encoding.Encode64ToBytes4(e*cfg.SlotsPerEpoch), zeroHash))
	}
	for i := range slot {
		k := base_encoding.Encode64ToBytes4(i)
		require.NoError(t, tx.Put(kv.BlockRoot, k, zeroHash))
		require.NoError(t, tx.Put(kv.StateRoot, k, zeroHash))
	}

	require.NoError(t, tx.Put(kv.StatesProcessingProgress, kv.StatesProcessingKey, slotKey))
	require.NoError(t, tx.Put(kv.SlotData, slotKey, slotDataBuf.Bytes()))
	require.NoError(t, tx.Put(kv.EpochData, roundedKey, epochDataBuf.Bytes()))
	require.NoError(t, tx.Put(kv.BalancesDump, dumpKey, compressedBalances))
	require.NoError(t, tx.Put(kv.EffectiveBalancesDump, dumpKey, compressedEffBalances))
	require.NoError(t, tx.Put(kv.ValidatorEffectiveBalance, slotKey, listDiff(t, genesisBalances, genesisBalances)))
	require.NoError(t, tx.Put(kv.IntraRandaoMixes, slotKey, intraRandaoMix))
	require.NoError(t, tx.Put(kv.ValidatorSlashings, genesisKey, compressedSlashings))
	require.NoError(t, tx.Put(kv.InactivityScores, genesisKey, compressedInactivity))
	require.NoError(t, tx.Put(kv.LatestExecutionPayloadBidTable, slotKey, compressedBid))
	require.NoError(t, tx.Put(kv.ExecutionPayloadAvailabilityTable, slotKey, compressedEPA))
	require.NoError(t, tx.Put(kv.BuilderPendingPaymentsTable, slotKey, compressedBPP))
	require.NoError(t, tx.Put(kv.PtcWindowEpochTable, roundedKey, compressedPtcWindow))

	require.NoError(t, tx.Commit())

	vt := state_accessors.NewStaticValidatorTable()
	genesisState.ForEachValidator(func(validator solid.ValidatorView, index, _ int) bool {
		require.NoError(t, vt.AddValidator(validator, uint64(index), genesisState.Slot()))
		return true
	})
	vt.SetSlot(slot)

	sn := synced_data.NewSyncedDataManager(cfg, true)
	require.NoError(t, sn.OnHeadState(genesisState))

	return &gloasHistoricalStateFixture{
		db:                                 db,
		reader:                             NewHistoricalStatesReader(cfg, mockReader, vt, genesisState, nil, sn),
		expectedLatestBlockHash:            expectedLatestBlockHash,
		expectedNextWithdrawalBuilderIndex: expectedNextWithdrawalBuilderIndex,
		expectedBid:                        expectedBid,
		expectedBuilders:                   expectedBuilders,
		expectedBPW:                        expectedBPW,
		expectedPEW:                        expectedPEW,
	}
}

func putGloasForkSlotQueues(t *testing.T, tx kv.RwTx, fixture *gloasHistoricalStateFixture, slot uint64) {
	t.Helper()
	var diff bytes.Buffer
	buildersDiff := encodeBuildersRow(t, readerBuilders(), fixture.expectedBuilders)
	require.NoError(t, tx.Put(kv.Builders, base_encoding.Encode64ToBytes4(slot), buildersDiff))

	diff.Reset()
	bpwEncoder := base_encoding.NewSSZQueueEncoder[*cltypes.BuilderPendingWithdrawal](func(a, b *cltypes.BuilderPendingWithdrawal) bool { return *a == *b })
	require.NoError(t, bpwEncoder.WriteDiff(&diff, fixture.expectedBPW))
	require.NoError(t, tx.Put(kv.BuilderPendingWithdrawals, base_encoding.Encode64ToBytes4(slot), diff.Bytes()))

	diff.Reset()
	pewEncoder := base_encoding.NewSSZQueueEncoder[*cltypes.Withdrawal](func(a, b *cltypes.Withdrawal) bool { return *a == *b })
	require.NoError(t, pewEncoder.WriteDiff(&diff, fixture.expectedPEW))
	require.NoError(t, tx.Put(kv.PayloadExpectedWithdrawals, base_encoding.Encode64ToBytes4(slot), diff.Bytes()))
}

// TestReadHistoricalState_GloasQueuesBeforeFirstDump uses a fork slot that is
// not aligned to SlotsPerDump and a pre-fork dump slot above zero, so the
// pre-fork dump is absent. The state is rebuilt from the full-list diffs
// written at the fork slot.
func TestReadHistoricalState_GloasQueuesBeforeFirstDump(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch = 0, 0
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 49
	cfg.GloasForkEpoch = 49
	slot := cfg.GloasForkEpoch * cfg.SlotsPerEpoch
	fixture := seedGloasHistoricalState(t, &cfg, slot)

	tx, err := fixture.db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	putGloasForkSlotQueues(t, tx, fixture, slot)
	require.NoError(t, tx.Commit())

	roTx, err := fixture.db.BeginRo(context.Background())
	require.NoError(t, err)
	defer roTx.Rollback()

	reconstructed, err := fixture.reader.ReadHistoricalState(context.Background(), roTx, slot)
	require.NoError(t, err)
	require.Equal(t, 1, reconstructed.GetBuilders().Len())
	require.Equal(t, common.Bytes48{0xAA}, reconstructed.GetBuilders().Get(0).Pubkey)
	require.Equal(t, uint64(999), reconstructed.GetBuilders().Get(0).Balance)
	require.Equal(t, 1, reconstructed.GetBuilderPendingWithdrawals().Len())
	require.Equal(t, uint64(777), reconstructed.GetBuilderPendingWithdrawals().Get(0).Amount)
	require.Equal(t, uint64(3), reconstructed.GetBuilderPendingWithdrawals().Get(0).BuilderIndex)
	require.Equal(t, 0, reconstructed.GetPayloadExpectedWithdrawals().Len())
}

// The word of the dump slot and all later words are missing in one segment. The rows from the fork on are in the tables.
func TestReadHistoricalState_WithAMissingSegmentWord(t *testing.T) {
	const dumpSlot = clparams.SlotsPerDump
	for _, forkSlot := range []uint64{dumpSlot, dumpSlot + 32} {
		cfg := clparams.MainnetBeaconConfig
		cfg.AltairForkEpoch, cfg.BellatrixForkEpoch = 0, 0
		cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0
		cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0
		cfg.GloasForkEpoch = forkSlot / cfg.SlotsPerEpoch
		fixture := seedGloasHistoricalState(t, &cfg, forkSlot)
		require.NoError(t, fixture.db.Update(t.Context(), func(tx kv.RwTx) error {
			putGloasForkSlotQueues(t, tx, fixture, forkSlot)
			return nil
		}))
		for _, table := range []string{
			kv.BuildersDump, kv.BuilderPendingWithdrawalsDump, kv.PayloadExpectedWithdrawalsDump,
			kv.Builders, kv.BuilderPendingWithdrawals, kv.PayloadExpectedWithdrawals,
			kv.SlotData, kv.ValidatorEffectiveBalance, kv.ActiveValidatorIndicies,
		} {
			t.Run(fmt.Sprintf("fork at %d/%s", forkSlot, table), func(t *testing.T) {
				fixture.reader.stateSn = snapshotsynctest.OpenShortStateSegment(t, table, dumpSlot, func(uint64) []byte { return nil })
				require.NoError(t, fixture.db.View(t.Context(), func(tx kv.Tx) error {
					got, err := fixture.reader.ReadHistoricalState(t.Context(), tx, forkSlot)
					require.NoError(t, err)
					require.Equal(t, readerBuilderBalances(fixture.expectedBuilders), readerBuilderBalances(got.GetBuilders()))
					require.Equal(t, 1, got.GetBuilderPendingWithdrawals().Len())
					require.Equal(t, fixture.expectedBPW.Get(0), got.GetBuilderPendingWithdrawals().Get(0))
					require.Zero(t, got.GetPayloadExpectedWithdrawals().Len())
					return nil
				}))
			})
		}
	}
}

// Slots 1 to 1023 have no block. The segment lost the words of slots 990 to 999.
func TestReadHistoricalState_MissingWordsAtSlotsWithoutABlock(t *testing.T) {
	const slot, firstLost = 1024, 990
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch = 0, 0
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0
	cfg.GloasForkEpoch = 0
	fixture := seedGloasHistoricalState(t, &cfg, slot)
	require.NoError(t, fixture.db.Update(t.Context(), func(tx kv.RwTx) error {
		putGloasForkSlotQueues(t, tx, fixture, slot)
		return nil
	}))
	read := func(t *testing.T) common.Hash {
		var root common.Hash
		require.NoError(t, fixture.db.View(t.Context(), func(tx kv.Tx) error {
			got, err := fixture.reader.ReadHistoricalState(t.Context(), tx, slot)
			require.NoError(t, err)
			root, err = got.HashSSZ()
			return err
		}))
		return root
	}
	want := read(t)
	for _, table := range []string{
		kv.SlotData, kv.ValidatorEffectiveBalance, kv.InactivityScores, kv.ValidatorSlashings, kv.Eth1DataVotes,
		kv.PendingDeposits, kv.PendingConsolidations, kv.PendingPartialWithdrawals,
		kv.Builders, kv.BuilderPendingWithdrawals, kv.PayloadExpectedWithdrawals,
	} {
		t.Run(table, func(t *testing.T) {
			fixture.reader.stateSn = snapshotsynctest.OpenShortStateSegment(t, table, firstLost, func(slot uint64) (row []byte) {
				require.NoError(t, fixture.db.View(t.Context(), func(tx kv.Tx) error {
					v, err := tx.GetOne(table, base_encoding.Encode64ToBytes4(slot))
					row = bytes.Clone(v)
					return err
				}))
				return row
			})
			require.Equal(t, want, read(t))
		})
	}
}

// The slots before the fork have blocks, and all their words are missing.
func TestReadGloasQueuesStartAtTheForkAfterAMissingDump(t *testing.T) {
	const forkSlot = clparams.SlotsPerDump + 32
	withdrawals := solid.NewStaticListSSZ[*cltypes.Withdrawal](16, new(cltypes.Withdrawal).EncodingSizeSSZ())
	withdrawals.Append(&cltypes.Withdrawal{Index: 7})
	var queueDiff bytes.Buffer
	require.NoError(t, base_encoding.NewSSZQueueEncoder[*cltypes.Withdrawal](func(a, b *cltypes.Withdrawal) bool { return *a == *b }).WriteDiff(&queueDiff, withdrawals))
	builders := readerBuilders()
	builders.Append(&cltypes.Builder{Balance: 9})
	rows := map[string][]byte{
		kv.Builders:                   encodeBuildersRow(t, readerBuilders(), builders),
		kv.PayloadExpectedWithdrawals: queueDiff.Bytes(),
		kv.SlotData:                   {1},
	}
	getter := func(table string, key []byte) ([]byte, error) {
		if base_encoding.Decode64FromBytes4(key) < forkSlot {
			return nil, snapshotsync.ErrMissingWord
		}
		return rows[table], nil
	}
	gotBuilders := readerBuilders()
	require.NoError(t, ReadBuildersSSZ(getter, forkSlot, forkSlot, readerBuilderLimit, gotBuilders))
	require.Equal(t, readerBuilderBalances(builders), readerBuilderBalances(gotBuilders))
	gotWithdrawals := solid.NewStaticListSSZ[*cltypes.Withdrawal](16, new(cltypes.Withdrawal).EncodingSizeSSZ())
	require.NoError(t, ReadRequiredQueueSSZ(getter, forkSlot, forkSlot, kv.PayloadExpectedWithdrawalsDump, kv.PayloadExpectedWithdrawals, gotWithdrawals))
	require.Equal(t, 1, gotWithdrawals.Len())
	require.Equal(t, uint64(7), gotWithdrawals.Get(0).Index)
}

func TestReadGloasQueuesKeepTheErrorOfARequiredDump(t *testing.T) {
	getter := func(table string, _ []byte) ([]byte, error) {
		if table == kv.BuildersDump || table == kv.PayloadExpectedWithdrawalsDump {
			return nil, snapshotsync.ErrMissingWord
		}
		return nil, nil
	}
	for name, slots := range map[string]struct{ slot, forkSlot uint64 }{
		"Gloas from genesis":  {1, 0},
		"dump after the fork": {clparams.SlotsPerDump + 1, clparams.SlotsPerDump - 1},
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorIs(t, ReadBuildersSSZ(getter, slots.slot, slots.forkSlot, readerBuilderLimit, readerBuilders()), snapshotsync.ErrMissingWord)
			withdrawals := solid.NewStaticListSSZ[*cltypes.Withdrawal](16, new(cltypes.Withdrawal).EncodingSizeSSZ())
			require.ErrorIs(t, ReadRequiredQueueSSZ(getter, slots.slot, slots.forkSlot, kv.PayloadExpectedWithdrawalsDump, kv.PayloadExpectedWithdrawals, withdrawals), snapshotsync.ErrMissingWord)
		})
	}
}

// TestReadHistoricalState_GloasQueuesMissingDumpAfterFork reads a slot whose
// dump slot is after the fork slot while the Gloas queue dumps are missing.
func TestReadHistoricalState_GloasQueuesMissingDumpAfterFork(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch = 0, 0
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0
	cfg.GloasForkEpoch = 1
	slot := uint64(clparams.SlotsPerDump)
	fixture := seedGloasHistoricalState(t, &cfg, slot)

	roTx, err := fixture.db.BeginRo(context.Background())
	require.NoError(t, err)
	defer roTx.Rollback()

	_, err = fixture.reader.ReadHistoricalState(context.Background(), roTx, slot)
	require.ErrorIs(t, err, ErrMissingGloasData)
}

// TestReadHistoricalState_GloasFieldsReconstruction populates a memdb with the
// minimal data needed for ReadHistoricalState() to succeed at a GLOAS-version
// slot, then verifies that all 9 GLOAS fields are correctly reconstructed.
func TestReadHistoricalState_GloasFieldsReconstruction(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch = 0, 0
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0
	cfg.GloasForkEpoch = 0
	slot := cfg.SlotsPerEpoch
	fixture := seedGloasHistoricalState(t, &cfg, slot)

	expectedLatestBlockHash := fixture.expectedLatestBlockHash
	expectedNextWithdrawalBuilderIndex := fixture.expectedNextWithdrawalBuilderIndex
	expectedBid := fixture.expectedBid
	expectedBuilders := fixture.expectedBuilders
	expectedBPW := fixture.expectedBPW
	expectedPEW := fixture.expectedPEW

	buildersSSZ, err := expectedBuilders.EncodeSSZ(nil)
	require.NoError(t, err)
	bpwSSZ, err := expectedBPW.EncodeSSZ(nil)
	require.NoError(t, err)
	pewSSZ, err := expectedPEW.EncodeSSZ(nil)
	require.NoError(t, err)

	tx, err := fixture.db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	genesisKey := base_encoding.Encode64ToBytes4(0)
	require.NoError(t, tx.Put(kv.BuildersDump, genesisKey, compressRawSSZ(t, buildersSSZ)))
	require.NoError(t, tx.Put(kv.Builders, base_encoding.Encode64ToBytes4(slot), encodeBuildersRow(t, expectedBuilders, expectedBuilders)))
	require.NoError(t, tx.Put(kv.BuilderPendingWithdrawalsDump, genesisKey, compressRawSSZ(t, bpwSSZ)))
	require.NoError(t, tx.Put(kv.PayloadExpectedWithdrawalsDump, genesisKey, compressRawSSZ(t, pewSSZ)))
	require.NoError(t, tx.Commit())

	roTx, err := fixture.db.BeginRo(context.Background())
	require.NoError(t, err)
	defer roTx.Rollback()

	reconstructed, err := fixture.reader.ReadHistoricalState(context.Background(), roTx, slot)
	require.NoError(t, err)
	require.NotNil(t, reconstructed, "ReadHistoricalState must not return nil for a GLOAS slot")

	// ---- Verify version ----
	require.Equal(t, clparams.GloasVersion, reconstructed.Version())

	// ---- Verify all 9 GLOAS fields ----

	// 1. NextWithdrawalBuilderIndex (from SlotData)
	require.Equal(t, expectedNextWithdrawalBuilderIndex, reconstructed.GetNextWithdrawalBuilderIndex(),
		"NextWithdrawalBuilderIndex mismatch")

	// 2. LatestBlockHash (from SlotData)
	require.Equal(t, expectedLatestBlockHash, reconstructed.GetLatestBlockHash(),
		"LatestBlockHash mismatch")

	// 3. LatestExecutionPayloadBid (from kv.LatestExecutionPayloadBidTable)
	gotBid := reconstructed.GetLatestExecutionPayloadBid()
	require.NotNil(t, gotBid, "LatestExecutionPayloadBid must not be nil")
	require.Equal(t, expectedBid.ParentBlockHash, gotBid.ParentBlockHash)
	require.Equal(t, expectedBid.BlockHash, gotBid.BlockHash)
	require.Equal(t, expectedBid.BuilderIndex, gotBid.BuilderIndex)
	require.Equal(t, expectedBid.Slot, gotBid.Slot)
	require.Equal(t, expectedBid.Value, gotBid.Value)
	require.Equal(t, expectedBid.ExecutionRequestsRoot, gotBid.ExecutionRequestsRoot)

	// 4. Builders (from kv.BuildersDump/kv.Builders queue)
	gotBuilders := reconstructed.GetBuilders()
	require.NotNil(t, gotBuilders, "Builders must not be nil")
	require.Equal(t, 1, gotBuilders.Len(), "expected 1 builder")
	require.Equal(t, common.Bytes48{0xAA}, gotBuilders.Get(0).Pubkey)
	require.Equal(t, uint64(999), gotBuilders.Get(0).Balance)

	// 5. BuilderPendingWithdrawals (from kv.BuilderPendingWithdrawalsDump/kv.BuilderPendingWithdrawals queue)
	gotBPW := reconstructed.GetBuilderPendingWithdrawals()
	require.NotNil(t, gotBPW, "BuilderPendingWithdrawals must not be nil")
	require.Equal(t, 1, gotBPW.Len(), "expected 1 builder pending withdrawal")
	require.Equal(t, uint64(777), gotBPW.Get(0).Amount)
	require.Equal(t, uint64(3), gotBPW.Get(0).BuilderIndex)

	// 6. PayloadExpectedWithdrawals (from kv.PayloadExpectedWithdrawalsDump/kv.PayloadExpectedWithdrawals queue)
	gotPEW := reconstructed.GetPayloadExpectedWithdrawals()
	require.NotNil(t, gotPEW, "PayloadExpectedWithdrawals must not be nil")
	require.Equal(t, 0, gotPEW.Len(), "expected empty payload expected withdrawals")

	// 7. ExecutionPayloadAvailability (from kv.ExecutionPayloadAvailabilityTable)
	// We seeded bits 7 and 100 as true; verify content, not just shape.
	gotEPA := reconstructed.GetExecutionPayloadAvailability()
	require.NotNil(t, gotEPA, "ExecutionPayloadAvailability must not be nil")
	require.True(t, gotEPA.GetBitAt(7), "ExecutionPayloadAvailability bit 7 should be set")
	require.True(t, gotEPA.GetBitAt(100), "ExecutionPayloadAvailability bit 100 should be set")
	require.False(t, gotEPA.GetBitAt(0), "ExecutionPayloadAvailability bit 0 should be unset")
	require.False(t, gotEPA.GetBitAt(50), "ExecutionPayloadAvailability bit 50 should be unset")

	// 8. BuilderPendingPayments (from kv.BuilderPendingPaymentsTable)
	// We seeded a non-zero entry at index 3; verify content.
	gotBPPState := reconstructed.GetBuilderPendingPayments()
	require.NotNil(t, gotBPPState, "BuilderPendingPayments must not be nil")
	require.Equal(t, int(2*cfg.SlotsPerEpoch), gotBPPState.Length())
	gotPayment := gotBPPState.Get(3)
	require.Equal(t, uint64(12345), gotPayment.Weight, "BuilderPendingPayments[3].Weight mismatch")
	require.Equal(t, uint64(9876), gotPayment.Withdrawal.Amount, "BuilderPendingPayments[3].Withdrawal.Amount mismatch")
	require.Equal(t, uint64(11), gotPayment.Withdrawal.BuilderIndex, "BuilderPendingPayments[3].Withdrawal.BuilderIndex mismatch")
	// Verify a zero-valued slot is still zero (proves we didn't corrupt adjacent entries).
	require.Equal(t, uint64(0), gotBPPState.Get(0).Weight, "BuilderPendingPayments[0] should be zero")

	// 9. PtcWindow (from kv.PtcWindowEpochTable)
	// We seeded outer=2, inner=5 as value 42; verify content.
	gotPtcWindow := reconstructed.GetPtcWindow()
	require.NotNil(t, gotPtcWindow, "PtcWindow must not be nil")
	require.Equal(t, int((2+cfg.MinSeedLookahead)*cfg.SlotsPerEpoch), gotPtcWindow.Length())
	require.Equal(t, uint64(42), gotPtcWindow.Get(2).Get(5), "PtcWindow[2][5] should be 42")
	require.Equal(t, uint64(0), gotPtcWindow.Get(0).Get(0), "PtcWindow[0][0] should be zero")
}

func TestReadHistoricalState_GloasValidatorRootUsesProgressiveLayout(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	slot := cfg.SlotsPerEpoch
	fixture := seedGloasHistoricalState(t, cfg, slot)
	tx, err := fixture.db.BeginRo(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	reconstructed, err := fixture.reader.ReadHistoricalState(context.Background(), tx, slot)
	require.NoError(t, err)
	require.NotNil(t, reconstructed)
	require.Equal(t, clparams.GloasVersion, reconstructed.Version())
	require.Nil(t, reconstructed.GetProposerLookahead(), "only the first Fulu epoch may derive a missing lookahead")

	got, err := reconstructed.Validators().HashSSZProgressive()
	require.NoError(t, err)
	_, err = reconstructed.Validators().HashSSZ()
	require.Error(t, err)
	want, err := merkle_tree.ProgressiveListRoot(validatorLeafRoots(t, reconstructed.Validators()), uint64(reconstructed.ValidatorLength()))
	require.NoError(t, err)
	require.Equal(t, want, got)
	_, err = reconstructed.HashSSZ()
	require.NoError(t, err)
}

func TestReadHistoricalState_MissingRandaoMixRow(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	slot := cfg.SlotsPerEpoch
	fixture := seedGloasHistoricalState(t, cfg, slot)
	rw, err := fixture.db.BeginRw(context.Background())
	require.NoError(t, err)
	defer rw.Rollback()
	require.NoError(t, rw.Delete(kv.RandaoMixes, base_encoding.Encode64ToBytes4(0)))

	_, err = fixture.reader.ReadHistoricalState(context.Background(), rw, slot)
	require.ErrorIs(t, err, ErrRandaoMixUnavailable)
}

func validatorLeafRoots(t *testing.T, validators *solid.ValidatorSet) [][32]byte {
	t.Helper()
	roots := make([][32]byte, validators.Length())
	for i := range roots {
		root, err := validators.Get(i).HashSSZ()
		require.NoError(t, err)
		roots[i] = root
	}
	return roots
}

func TestReadHistoricalState_FuluLookaheadWhenGloasStartsInSameEpoch(t *testing.T) {
	const forkEpoch = 49
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 0, 0, 0, 0, 0
	cfg.FuluForkEpoch, cfg.GloasForkEpoch = forkEpoch, forkEpoch
	slot := forkEpoch * cfg.SlotsPerEpoch
	fixture := seedGloasHistoricalState(t, &cfg, slot)
	genesis := fixture.reader.genesisState

	n := genesis.ValidatorLength()
	vt := fixture.reader.validatorTable
	vt.SetSlot(genesis.Slot())
	for i := 0; i < n; i += 3 {
		require.NoError(t, vt.AddSlashed(uint64(i), genesis.Slot(), true))
	}
	vt.SetSlot(slot)
	reader := fixture.reader

	preUpgradeEpochData := &state_accessors.EpochData{
		TotalActiveBalance:          1_000_000,
		JustificationBits:           &cltypes.JustificationBits{},
		CurrentJustifiedCheckpoint:  genesis.CurrentJustifiedCheckpoint(),
		PreviousJustifiedCheckpoint: genesis.PreviousJustifiedCheckpoint(),
		FinalizedCheckpoint:         genesis.FinalizedCheckpoint(),
		BeaconConfig:                &cfg,
		Version:                     clparams.ElectraVersion,
	}
	var epochDataBuf bytes.Buffer
	require.NoError(t, preUpgradeEpochData.Serialize(&epochDataBuf))
	effectiveBalances := make([]byte, n*8)
	for i := range n {
		binary.LittleEndian.PutUint64(effectiveBalances[i*8:], cfg.MaxEffectiveBalance)
	}

	tx, err := fixture.db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.Put(kv.EpochData, base_encoding.Encode64ToBytes4(slot), epochDataBuf.Bytes()))
	putGloasForkSlotQueues(t, tx, fixture, slot)
	require.NoError(t, tx.Put(kv.EffectiveBalancesDump, base_encoding.Encode64ToBytes4(slot-slot%clparams.SlotsPerDump), compressRawSSZ(t, effectiveBalances)))

	got, err := reader.ReadHistoricalState(context.Background(), tx, slot)
	require.NoError(t, err)
	require.Equal(t, clparams.GloasVersion, got.Version())
	require.NotNil(t, got.GetProposerLookahead())
	gotLookahead, err := got.GetProposerLookahead().EncodeSSZ(nil)
	require.NoError(t, err)

	// The pre-Gloas selection rule is the one UpgradeToFulu applies.
	got.SetVersion(clparams.FuluVersion)
	require.NoError(t, got.InitProposerLookahead(forkEpoch))
	want, err := got.GetProposerLookahead().EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, want, gotLookahead)

	got.SetVersion(clparams.GloasVersion)
	require.NoError(t, got.InitProposerLookahead(forkEpoch))
	gloasLookahead, err := got.GetProposerLookahead().EncodeSSZ(nil)
	require.NoError(t, err)
	require.NotEqual(t, want, gloasLookahead, "the setup must tell the Fulu rule from the Gloas rule")
}

func TestInitFuluProposerLookaheadWhenGloasStartsInSameEpoch(t *testing.T) {
	const forkEpoch = 259
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 0, 0, 0, 0, 0
	cfg.FuluForkEpoch, cfg.GloasForkEpoch = forkEpoch, forkEpoch

	_, electraPre, _ := tests.GetElectraRandom()
	s := state.New(&cfg)
	require.NoError(t, electraPre.CopyInto(s))
	for i := 0; i < s.ValidatorLength(); i += 3 {
		require.NoError(t, s.SetValidatorSlashed(i, true))
	}
	require.NoError(t, transition.DefaultMachine.ProcessSlots(s, forkEpoch*cfg.SlotsPerEpoch))
	require.Equal(t, clparams.GloasVersion, s.Version())
	want, err := s.GetProposerLookahead().EncodeSSZ(nil)
	require.NoError(t, err)
	wantRoot, err := s.HashSSZ()
	require.NoError(t, err)

	// The setup must tell the Fulu selection rule from the Gloas one.
	plain, err := s.Copy()
	require.NoError(t, err)
	require.NoError(t, plain.InitProposerLookahead(forkEpoch))
	plainLookahead, err := plain.GetProposerLookahead().EncodeSSZ(nil)
	require.NoError(t, err)
	require.NotEqual(t, want, plainLookahead)

	reader := NewHistoricalStatesReader(&cfg, nil, nil, state.New(&cfg), nil, nil)
	got := plain
	require.NoError(t, reader.initFuluProposerLookahead(got))
	require.Equal(t, clparams.GloasVersion, got.Version())
	gotLookahead, err := got.GetProposerLookahead().EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, want, gotLookahead)
	gotRoot, err := got.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantRoot, gotRoot)
}

func TestReadHistoricalState_HezePQRegistrations(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch = 0, 0
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0
	cfg.GloasForkEpoch, cfg.HezeForkEpoch = 0, 0
	slot := cfg.SlotsPerEpoch
	fixture := seedHistoricalState(t, &cfg, slot, clparams.HezeVersion)

	expected := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
	expected.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: 3, PQData: common.Bytes80{1}})
	expected.Builders.Append(&solid.BuilderPQRegistration{BuilderPubkey: common.Bytes48{2}, PQData: common.Bytes40{3}})

	tx, err := fixture.db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	genesisKey := base_encoding.Encode64ToBytes4(0)
	buildersSSZ, err := fixture.expectedBuilders.EncodeSSZ(nil)
	require.NoError(t, err)
	bpwSSZ, err := fixture.expectedBPW.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, tx.Put(kv.BuildersDump, genesisKey, compressRawSSZ(t, buildersSSZ)))
	require.NoError(t, tx.Put(kv.Builders, base_encoding.Encode64ToBytes4(slot), encodeBuildersRow(t, fixture.expectedBuilders, fixture.expectedBuilders)))
	require.NoError(t, tx.Put(kv.BuilderPendingWithdrawalsDump, genesisKey, compressRawSSZ(t, bpwSSZ)))
	require.NoError(t, tx.Put(kv.PayloadExpectedWithdrawalsDump, genesisKey, compressRawSSZ(t, nil)))
	require.NoError(t, tx.Put(kv.PQRegistrations, base_encoding.Encode64ToBytes4(slot-1), pqRow(t, base_encoding.PQRegistrationsRowFull, base_encoding.PQRegistrationsNoPreviousRow, expected)))
	require.NoError(t, tx.Commit())

	roTx, err := fixture.db.BeginRo(context.Background())
	require.NoError(t, err)
	defer roTx.Rollback()
	reconstructed, err := fixture.reader.ReadHistoricalState(context.Background(), roTx, slot)
	require.NoError(t, err)
	require.Equal(t, clparams.HezeVersion, reconstructed.Version())
	wantValidators, err := expected.Validators.HashSSZ()
	require.NoError(t, err)
	gotValidators, err := reconstructed.GetValidatorPQRegistrations().HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantValidators, gotValidators)
	wantBuilders, err := expected.Builders.HashSSZ()
	require.NoError(t, err)
	gotBuilders, err := reconstructed.GetBuilderPQRegistrations().HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantBuilders, gotBuilders)
}

func TestReadPQRegistrationsMissingRow(t *testing.T) {
	getter := mockGetValFn(map[string]map[string][]byte{})
	out := solid.NewPQRegistrations(clparams.MainnetBeaconConfig.ValidatorRegistryLimit, clparams.MainnetBeaconConfig.BuilderRegistryLimit)
	err := ReadPQRegistrations(getter, 5, out)
	require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
}

func TestReadPQRegistrationsRejectsNonCanonicalOffsets(t *testing.T) {
	raw := make([]byte, 8+solid.SizeValidatorPQRegistration)
	binary.LittleEndian.PutUint32(raw[0:], uint32(len(raw)))
	binary.LittleEndian.PutUint32(raw[4:], uint32(len(raw)))
	getter := mockGetValFn(map[string]map[string][]byte{
		kv.PQRegistrations: {string(base_encoding.Encode64ToBytes4(0)): pqRawRow(t, base_encoding.PQRegistrationsRowFull, base_encoding.PQRegistrationsNoPreviousRow, raw)},
	})
	out := solid.NewPQRegistrations(clparams.MainnetBeaconConfig.ValidatorRegistryLimit, clparams.MainnetBeaconConfig.BuilderRegistryLimit)
	require.Error(t, ReadPQRegistrations(getter, 0, out))
}

func TestReadPQRegistrationsFailsOnOldestBadDiffBeforeDecompressingLater(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	base := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
	base.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: 1})
	growsWithoutWrites := make([]byte, 16)
	binary.LittleEndian.PutUint32(growsWithoutWrites, 5)
	getter := mockGetValFn(map[string]map[string][]byte{
		kv.PQRegistrations: {
			string(base_encoding.Encode64ToBytes4(0)): pqRow(t, base_encoding.PQRegistrationsRowFull, base_encoding.PQRegistrationsNoPreviousRow, base),
			string(base_encoding.Encode64ToBytes4(1)): pqRawRow(t, base_encoding.PQRegistrationsRowDiff, 0, growsWithoutWrites),
			string(base_encoding.Encode64ToBytes4(2)): append(base_encoding.AppendPQRegistrationsRowHeader(nil, base_encoding.PQRegistrationsRowDiff, 1), 0xff, 0xff),
		},
	})
	err := ReadPQRegistrations(getter, 2, solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit))
	require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
	require.ErrorContains(t, err, "diff row at slot 1")
	require.NotContains(t, err.Error(), "slot 2")
}

func pqRawRow(t *testing.T, kind byte, previousSlot uint64, payload []byte) []byte {
	t.Helper()
	return append(base_encoding.AppendPQRegistrationsRowHeader(nil, kind, previousSlot), compressRawSSZ(t, payload)...)
}

func pqRow(t *testing.T, kind byte, previousSlot uint64, lists *solid.PQRegistrations) []byte {
	t.Helper()
	raw, err := lists.EncodeSSZ(nil)
	require.NoError(t, err)
	return pqRawRow(t, kind, previousSlot, raw)
}

func pqDiffRow(t *testing.T, previousSlot uint64, pre, post *solid.PQRegistrations) []byte {
	t.Helper()
	payload, err := base_encoding.EncodePQRegistrationsDiff(pre, post)
	require.NoError(t, err)
	return pqRawRow(t, base_encoding.PQRegistrationsRowDiff, previousSlot, payload)
}

func copyPQLists(t *testing.T, p *solid.PQRegistrations) *solid.PQRegistrations {
	t.Helper()
	raw, err := p.EncodeSSZ(nil)
	require.NoError(t, err)
	cpy := solid.NewPQRegistrations(uint64(p.Validators.Cap()), uint64(p.Builders.Cap()))
	require.NoError(t, cpy.DecodeSSZ(raw, 0))
	return cpy
}

func TestReadPQRegistrationsAppliesDiffsOnFullRow(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	newLists := func() *solid.PQRegistrations {
		return solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
	}
	validator := func(index uint64, data byte) *solid.ValidatorPQRegistration {
		r := &solid.ValidatorPQRegistration{ValidatorIndex: index}
		r.PQData[0] = data
		return r
	}
	builder := func(pubkey byte) *solid.BuilderPQRegistration {
		return &solid.BuilderPQRegistration{BuilderPubkey: common.Bytes48{pubkey}, PQData: common.Bytes40{1}}
	}

	// slot -> lists live at that slot; the row stored at the slot is a full row for slot 0 and a diff otherwise.
	live := map[uint64]*solid.PQRegistrations{}
	cur := newLists()
	cur.Validators.Append(validator(1, 1))
	cur.Validators.Append(validator(2, 1))
	cur.Validators.Append(validator(3, 1))
	cur.Builders.Append(builder(1))
	live[0] = copyPQLists(t, cur)
	edits := map[uint64]func(l *solid.PQRegistrations){
		2: func(l *solid.PQRegistrations) { l.Validators.Append(validator(9, 1)) },
		4: func(l *solid.PQRegistrations) { l.Validators.Set(0, validator(1, 2)) },
		5: func(l *solid.PQRegistrations) {
			l.Validators.Set(1, l.Validators.Get(l.Validators.Len()-1))
			l.Validators.Truncate(l.Validators.Len() - 1)
		},
		7: func(l *solid.PQRegistrations) { l.Builders.Append(builder(4)) },
		8: func(l *solid.PQRegistrations) { l.Validators.Set(0, validator(1, 3)) },
	}
	rows := map[string][]byte{string(base_encoding.Encode64ToBytes4(0)): pqRow(t, base_encoding.PQRegistrationsRowFull, base_encoding.PQRegistrationsNoPreviousRow, cur)}
	previousRow := uint64(0)
	for slot := uint64(1); slot <= 9; slot++ {
		if edit := edits[slot]; edit != nil {
			prev := copyPQLists(t, cur)
			edit(cur)
			rows[string(base_encoding.Encode64ToBytes4(slot))] = pqDiffRow(t, previousRow, prev, cur)
			previousRow = slot
		}
		live[slot] = copyPQLists(t, cur)
	}
	getter := mockGetValFn(map[string]map[string][]byte{kv.PQRegistrations: rows})

	for slot, want := range live {
		got := newLists()
		require.NoError(t, ReadPQRegistrations(getter, slot, got), "slot %d", slot)
		wantRaw, err := want.EncodeSSZ(nil)
		require.NoError(t, err)
		gotRaw, err := got.EncodeSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, wantRaw, gotRaw, "slot %d", slot)
	}
}

func TestReadPQRegistrationsDiffWithoutFullRow(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	pre := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
	post := copyPQLists(t, pre)
	post.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: 1})
	getter := mockGetValFn(map[string]map[string][]byte{
		kv.PQRegistrations: {string(base_encoding.Encode64ToBytes4(3)): pqDiffRow(t, base_encoding.PQRegistrationsNoPreviousRow, pre, post)},
	})
	err := ReadPQRegistrations(getter, 5, solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit))
	require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
}

func TestReadPQRegistrationsNamesTheSlotOfACorruptDiff(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	empty := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
	one := copyPQLists(t, empty)
	one.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: 1})
	corrupt := map[string][]byte{
		"invalid diff layout": pqRawRow(t, base_encoding.PQRegistrationsRowDiff, 1, []byte{1, 2, 3}),
		"invalid compression": append(base_encoding.AppendPQRegistrationsRowHeader(nil, base_encoding.PQRegistrationsRowDiff, 1), 1, 2, 3),
	}
	for name, row := range corrupt {
		t.Run(name, func(t *testing.T) {
			getter := mockGetValFn(map[string]map[string][]byte{
				kv.PQRegistrations: {
					string(base_encoding.Encode64ToBytes4(0)): pqRow(t, base_encoding.PQRegistrationsRowFull, base_encoding.PQRegistrationsNoPreviousRow, empty),
					string(base_encoding.Encode64ToBytes4(1)): pqDiffRow(t, 0, empty, one),
					string(base_encoding.Encode64ToBytes4(2)): row,
					string(base_encoding.Encode64ToBytes4(3)): pqDiffRow(t, 2, empty, one),
				},
			})
			err := ReadPQRegistrations(getter, 4, solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit))
			require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
			require.ErrorContains(t, err, "diff row at slot 2")
		})
	}
}

func TestReadPQRegistrationsRejectsUnknownRowKind(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	getter := mockGetValFn(map[string]map[string][]byte{
		kv.PQRegistrations: {
			string(base_encoding.Encode64ToBytes4(0)): {0xFF, 1, 2, 3},
		},
	})
	err := ReadPQRegistrations(getter, 0, solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit))
	require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
}

func TestReadPQRegistrationsClassifiesCorruptFullRows(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	empty := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
	post := copyPQLists(t, empty)
	post.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: 1})
	diff := pqDiffRow(t, 0, empty, post)

	fullRows := map[string][]byte{
		"invalid compression": append(base_encoding.AppendPQRegistrationsRowHeader(nil, base_encoding.PQRegistrationsRowFull, base_encoding.PQRegistrationsNoPreviousRow), 1, 2, 3),
		"invalid SSZ":         pqRawRow(t, base_encoding.PQRegistrationsRowFull, base_encoding.PQRegistrationsNoPreviousRow, []byte{1, 2, 3}),
	}
	for name, full := range fullRows {
		for _, withDiff := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/diff=%t", name, withDiff), func(t *testing.T) {
				rows := map[string][]byte{string(base_encoding.Encode64ToBytes4(0)): full}
				if withDiff {
					rows[string(base_encoding.Encode64ToBytes4(1))] = diff
				}
				getter := mockGetValFn(map[string]map[string][]byte{kv.PQRegistrations: rows})
				err := ReadPQRegistrations(getter, 1, solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit))
				require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
				require.ErrorContains(t, err, "slot 0")
			})
		}
	}
}

func TestReadPQRegistrationsRejectsBrokenChain(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	const dump = clparams.SlotsPerDump
	cur := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
	cur.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: 1})
	rows := map[string][]byte{string(base_encoding.Encode64ToBytes4(dump)): pqRow(t, base_encoding.PQRegistrationsRowFull, base_encoding.PQRegistrationsNoPreviousRow, cur)}
	for slot := uint64(dump + 1); slot <= dump+3; slot++ {
		prev := copyPQLists(t, cur)
		cur.Validators.Set(0, &solid.ValidatorPQRegistration{ValidatorIndex: 1, PQData: common.Bytes80{byte(slot)}})
		rows[string(base_encoding.Encode64ToBytes4(slot))] = pqDiffRow(t, slot-1, prev, cur)
	}
	read := func(slot uint64) error {
		getter := mockGetValFn(map[string]map[string][]byte{kv.PQRegistrations: rows})
		return ReadPQRegistrations(getter, slot, solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit))
	}
	require.NoError(t, read(dump+3))

	delete(rows, string(base_encoding.Encode64ToBytes4(dump+2)))
	require.NoError(t, read(dump+1), "the interval before the lost row is intact")
	for _, slot := range []uint64{dump + 3, dump + 4} {
		err := read(slot)
		require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired, "slot %d", slot)
		require.ErrorContains(t, err, fmt.Sprintf("slot %d", dump+3))
		require.ErrorContains(t, err, fmt.Sprintf("slot %d", dump+2))
	}
	err := read(dump + 2)
	require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired, "the read slot is the lost row")
	require.ErrorContains(t, err, fmt.Sprintf("slot %d", dump+3))
	require.ErrorContains(t, err, fmt.Sprintf("slot %d", dump+1))

	rows[string(base_encoding.Encode64ToBytes4(dump+2))] = pqDiffRow(t, dump+1, copyPQLists(t, cur), cur)
	rows[string(base_encoding.Encode64ToBytes4(dump+3))] = []byte{0xFF, 1, 2, 3, 4, 5}
	err = read(dump + 2)
	require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired, "the first row after the read slot is unreadable")
	require.ErrorContains(t, err, fmt.Sprintf("slot %d", dump+3))
}

// Each slot without a row has a missing word.
func TestReadPQRegistrationsWithMissingWords(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	const dump = clparams.SlotsPerDump
	newLists := func() *solid.PQRegistrations {
		return solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
	}
	cur := newLists()
	cur.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: 1})
	full := pqRow(t, base_encoding.PQRegistrationsRowFull, base_encoding.PQRegistrationsNoPreviousRow, cur)
	diff := func(slot, previousSlot uint64) []byte {
		prev := copyPQLists(t, cur)
		cur.Validators.Set(0, &solid.ValidatorPQRegistration{ValidatorIndex: 1, PQData: common.Bytes80{byte(slot - dump)}})
		return pqDiffRow(t, previousSlot, prev, cur)
	}
	rows := map[uint64][]byte{dump: full, dump + 5: diff(dump+5, dump), dump + 9: diff(dump+9, dump+5)}
	for _, tc := range []struct {
		name     string
		slot     uint64
		lost     uint64
		wantByte byte
		wantErr  bool
	}{
		{"before the first diff", dump + 3, 0, 0, false},
		{"between two diffs", dump + 7, 0, 5, false},
		{"at the last row", dump + 9, 0, 9, false},
		{"no later row", dump + 12, 0, 9, true},
		{"lost row before the slot", dump + 7, dump + 5, 0, true},
		{"lost row in the chain", dump + 9, dump + 5, 0, true},
		{"lost row after the slot", dump + 3, dump + 5, 0, true},
		{"lost full row", dump + 3, dump, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := map[string][]byte{}
			for slot, row := range rows {
				if slot != tc.lost {
					table[string(base_encoding.Encode64ToBytes4(slot))] = row
				}
			}
			got := newLists()
			err := ReadPQRegistrations(withMissingWords(mockGetValFn(map[string]map[string][]byte{kv.PQRegistrations: table}), kv.PQRegistrations), tc.slot, got)
			if tc.wantErr {
				require.ErrorIs(t, err, snapshotsync.ErrMissingWord)
				return
			}
			require.NoError(t, err)
			require.Equal(t, common.Bytes80{tc.wantByte}, got.Validators.Get(0).PQData)
		})
	}
}

func TestReadPQRegistrationsRejectsUnreadableRowAfterGenesisRow(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	cur := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
	rows := map[string][]byte{
		string(base_encoding.Encode64ToBytes4(0)): pqRow(t, base_encoding.PQRegistrationsRowFull, base_encoding.PQRegistrationsNoPreviousRow, cur),
		string(base_encoding.Encode64ToBytes4(5)): {0xFF, 1, 2, 3, 4, 5},
	}
	getter := mockGetValFn(map[string]map[string][]byte{kv.PQRegistrations: rows})
	err := ReadPQRegistrations(getter, 2, solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit))
	require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
}

func TestReadPQRegistrationsRejectsLostLastDiffOfInterval(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	const dump = clparams.SlotsPerDump
	cur := solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit)
	cur.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: 1})
	rows := map[string][]byte{string(base_encoding.Encode64ToBytes4(dump)): pqRow(t, base_encoding.PQRegistrationsRowFull, base_encoding.PQRegistrationsNoPreviousRow, cur)}
	for slot := uint64(dump + 1); slot <= dump+2; slot++ {
		prev := copyPQLists(t, cur)
		cur.Validators.Set(0, &solid.ValidatorPQRegistration{ValidatorIndex: 1, PQData: common.Bytes80{byte(slot)}})
		rows[string(base_encoding.Encode64ToBytes4(slot))] = pqDiffRow(t, slot-1, prev, cur)
	}
	rows[string(base_encoding.Encode64ToBytes4(2*dump))] = pqRow(t, base_encoding.PQRegistrationsRowFull, dump+2, cur)
	delete(rows, string(base_encoding.Encode64ToBytes4(dump+2)))
	for _, slot := range []uint64{dump + 2, dump + 100} {
		getter := mockGetValFn(map[string]map[string][]byte{kv.PQRegistrations: rows})
		err := ReadPQRegistrations(getter, slot, solid.NewPQRegistrations(cfg.ValidatorRegistryLimit, cfg.BuilderRegistryLimit))
		require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired, "slot %d", slot)
	}
}
