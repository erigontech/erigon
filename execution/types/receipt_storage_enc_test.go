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

package types

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/rlp"
)

// storageReceiptGolden is the RCacheDomain encoding of storageReceiptFixture,
// captured before the encoder was made allocation-free.
const storageReceiptGolden = "f9014302018301e24007f90120f85e9400000000000000000000000000000000000000a0f842a00000000000000000000000000000000000000000000000000000000000000011a000000000000000000000000000000000000000000000000000000000000000228401020300f85e9400000000000000000000000000000000000000a1f842a00000000000000000000000000000000000000000000000000000000000000011a000000000000000000000000000000000000000000000000000000000000000228401020301f85e9400000000000000000000000000000000000000a2f842a00000000000000000000000000000000000000000000000000000000000000011a0000000000000000000000000000000000000000000000000000000000000002284010203020494000000000000000000000000000000000000dead825208"

func storageReceiptFixture() *ReceiptForStorage {
	logs := make(Logs, 3)
	for i := range logs {
		logs[i] = &Log{
			Address: common.HexToAddress(fmt.Sprintf("0x%02x", 0xa0+i)),
			Topics:  []common.Hash{common.HexToHash("0x11"), common.HexToHash("0x22")},
			Data:    []byte{0x01, 0x02, 0x03, byte(i)},
			Index:   hexutil.Uint(7 + i),
		}
	}
	r := &Receipt{
		Type:                     DynamicFeeTxType,
		Status:                   ReceiptStatusSuccessful,
		CumulativeGasUsed:        123456,
		Logs:                     logs,
		GasUsed:                  21000,
		ContractAddress:          common.HexToAddress("0xdead"),
		TransactionIndex:         4,
		FirstLogIndexWithinBlock: 7,
	}
	return (*ReceiptForStorage)(r)
}

// The RCacheDomain holds these bytes across restarts, so the storage encoding
// is a format: pin it against a golden so an encoder rewrite cannot move it.
func TestReceiptForStorage_EncodingIsStable(t *testing.T) {
	t.Parallel()
	got, err := rlp.EncodeToBytes(storageReceiptFixture())
	require.NoError(t, err)
	require.Equal(t, storageReceiptGolden, hex.EncodeToString(got))
}

func TestReceiptForStorage_RoundTrip(t *testing.T) {
	t.Parallel()
	enc, err := rlp.EncodeToBytes(storageReceiptFixture())
	require.NoError(t, err)

	var got ReceiptForStorage
	require.NoError(t, rlp.DecodeBytes(enc, &got))

	want := storageReceiptFixture()
	require.Equal(t, want.CumulativeGasUsed, got.CumulativeGasUsed)
	require.Equal(t, want.ContractAddress, got.ContractAddress)
	require.Equal(t, want.TransactionIndex, got.TransactionIndex)
	require.Equal(t, want.FirstLogIndexWithinBlock, got.FirstLogIndexWithinBlock)
	require.Len(t, got.Logs, len(want.Logs))
	for i, l := range got.Logs {
		require.Equal(t, want.Logs[i].Address, l.Address)
		require.Equal(t, want.Logs[i].Topics, l.Topics)
		require.Equal(t, []byte(want.Logs[i].Data), []byte(l.Data))
	}
}

func encodeStorageReceiptWithLogs(t *testing.T, nLogs int) []byte {
	t.Helper()
	r := storageReceiptFixture()
	base := r.Logs
	r.Logs = nil
	for len(r.Logs) < nLogs {
		r.Logs = append(r.Logs, base[len(r.Logs)%len(base)])
	}
	enc, err := rlp.EncodeToBytes(r)
	require.NoError(t, err)
	return enc
}

// One arena backs every Log, but only on a slice-backed stream. Both paths must
// decode to the same thing.
func TestDecodeLogsForStorageBothPaths(t *testing.T) {
	t.Parallel()
	for _, n := range []int{0, 1, 2, 5, 130} {
		enc := encodeStorageReceiptWithLogs(t, n)
		var arenaed, grown ReceiptForStorage
		require.NoError(t, rlp.DecodeBytes(enc, &arenaed))
		require.NoError(t, rlp.Decode(bytes.NewReader(enc), &grown))
		require.Equal(t, &arenaed, &grown, "%d logs", n)
		require.Len(t, arenaed.Logs, n)
	}
}

// The arena is sized from attacker-controlled bytes: a payload of one-byte items
// must not allocate a Log for each, since a stored log needs at least 24 bytes.
func TestDecodeLogsForStorageArenaBounded(t *testing.T) {
	// No t.Parallel: TotalAlloc is process-wide, so a parallel sibling's
	// allocations would land inside the measured window.
	items := 40000
	logList := append([]byte{0xf9, byte(items >> 8), byte(items)}, make([]byte, items)...)

	s := rlp.NewBytesStream(logList)
	defer rlp.PutStream(s)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err := decodeLogsForStorage(s) // malformed: must error, not balloon
	runtime.ReadMemStats(&after)
	require.Error(t, err)

	grew := after.TotalAlloc - before.TotalAlloc
	// The cap holds this near 300KB and its absence pushes it past 6MB, so the
	// limit sits between them with room for background allocation.
	require.Less(t, grew, uint64(32*len(logList)),
		"decoding %d bytes allocated %d", len(logList), grew)
}

// The receipt encoders must write the same bytes as the reflection encoding of the RLP structs.
func TestReceiptEncodersMatchReflection(t *testing.T) {
	t.Parallel()
	long := bytes.Repeat([]byte{0xab}, 300)
	logs := Logs{
		{Address: common.HexToAddress("0x01"), Index: 5},
		{Address: common.HexToAddress("0x02"), Topics: []common.Hash{{1}, {2}, {3}, {4}}, Data: long, Index: 6},
		{Address: common.HexToAddress("0x03"), Topics: []common.Hash{{5}}, Data: []byte{0x7f}, Index: 7},
	}
	receipts := []*Receipt{
		{Type: LegacyTxType, Status: ReceiptStatusSuccessful},
		{Type: LegacyTxType, PostState: bytes.Repeat([]byte{9}, 32), CumulativeGasUsed: 1 << 40, Logs: logs[:1]},
		{Type: DynamicFeeTxType, Status: ReceiptStatusFailed, CumulativeGasUsed: 127, GasUsed: 128, TransactionIndex: 300},
		{
			Type: BlobTxType, Status: ReceiptStatusSuccessful, CumulativeGasUsed: 30_000_000, Logs: logs, GasUsed: 21_000,
			ContractAddress: common.HexToAddress("0xdead"), TransactionIndex: 1, FirstLogIndexWithinBlock: 5,
		},
		{Type: AccessListTxType, Status: ReceiptStatusSuccessful, Logs: logs, FirstLogIndexWithinBlock: 0},
	}
	for i, r := range receipts {
		r.Bloom = CreateBloom(Receipts{r})

		want, err := rlp.EncodeToBytes(&receiptRLP{r.statusEncoding(), r.CumulativeGasUsed, r.Bloom, r.Logs})
		require.NoError(t, err)
		var got bytes.Buffer
		Receipts{r}.EncodeIndex(0, &got)
		if r.Type != LegacyTxType {
			want = append([]byte{r.Type}, want...)
		}
		require.Equal(t, want, got.Bytes(), "consensus encoding of receipt %d", i)

		storageLogs := make([]rlpStorageLog, len(r.Logs))
		for j, l := range r.Logs {
			storageLogs[j] = rlpStorageLog{Address: l.Address, Topics: l.Topics, Data: l.Data}
		}
		firstLogIndex := r.FirstLogIndexWithinBlock
		if firstLogIndex == 0 && len(r.Logs) > 0 {
			firstLogIndex = uint32(r.Logs[0].Index)
		}
		want, err = rlp.EncodeToBytes(&storedReceiptRLP{
			Type: r.Type, PostStateOrStatus: r.statusEncoding(), CumulativeGasUsed: r.CumulativeGasUsed, FirstLogIndex: firstLogIndex,
			Logs: storageLogs, TransactionIndex: r.TransactionIndex, ContractAddress: r.ContractAddress, GasUsed: r.GasUsed,
		})
		require.NoError(t, err)
		gotStorage, err := rlp.EncodeToBytes((*ReceiptForStorage)(r))
		require.NoError(t, err)
		require.Equal(t, want, gotStorage, "storage encoding of receipt %d", i)

		r.SetEncodedLogs(r.Logs.RLPList())
		var fromEncoded bytes.Buffer
		Receipts{r}.EncodeIndex(0, &fromEncoded)
		require.Equal(t, got.Bytes(), fromEncoded.Bytes(), "consensus encoding of receipt %d from encoded logs", i)
		storageFromEncoded, err := rlp.EncodeToBytes((*ReceiptForStorage)(r))
		require.NoError(t, err)
		require.Equal(t, gotStorage, storageFromEncoded, "storage encoding of receipt %d from encoded logs", i)
	}
}
