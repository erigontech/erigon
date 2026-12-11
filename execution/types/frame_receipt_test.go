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
	"crypto/sha256"
	"encoding/json"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/rlp"
)

func TestFrameReceiptEncoding(t *testing.T) {
	t.Parallel()
	payer := common.BytesToAddress(bytes.Repeat([]byte{0x11}, 20))
	log := &Log{Address: common.BytesToAddress(bytes.Repeat([]byte{0x22}, 20)), Topics: []common.Hash{common.HexToHash("0x01"), common.HexToHash("0x02")}, Data: []byte{0, 0x80, 0xff}}
	frames := []FrameReceipt{
		{Status: 1, GasUsed: mdgas.MdGas{Execution: 8000}, Logs: Logs{}},
		{Status: 1, GasUsed: mdgas.MdGas{Execution: 41000, State: 32000}, Logs: Logs{log, log}},
		{Status: 0, GasUsed: mdgas.MdGas{Execution: 30000}, Logs: Logs{}},
		{Status: 2, Logs: Logs{}},
	}
	r := &Receipt{Type: FrameTxType, CumulativeGasUsed: 121000, Payer: &payer, FrameReceipts: frames, Logs: Logs{log, log}}
	got, err := r.MarshalBinary()
	require.NoError(t, err)
	// The EIP receipt example fixes both its wire encoding and its trie value.
	require.Equal(t, common.HexToHash("a89810c4594b4f8029b81ff7d84df13edf2f1aa4e8e3455c5a57a61a08d4852e"), common.Hash(sha256.Sum256(got)))
	var trie bytes.Buffer
	Receipts{r}.EncodeIndex(0, &trie)
	require.Equal(t, common.FromHex("063f3e7983830488e65ac01775115047df92b1d644a089de428c2235f4124ea779"), trie.Bytes())
	var decoded Receipt
	require.NoError(t, decoded.UnmarshalBinary(got))
	require.Equal(t, r.Payer, decoded.Payer)
	require.Equal(t, r.FrameReceipts, decoded.FrameReceipts)
	require.Equal(t, r.Logs, decoded.Logs)
	require.Equal(t, CreateBloom(Receipts{r}), decoded.Bloom)
	enveloped, err := rlp.EncodeToBytes(r)
	require.NoError(t, err)
	decoded = Receipt{}
	require.NoError(t, rlp.DecodeBytes(enveloped, &decoded))
	require.Equal(t, r.FrameReceipts, decoded.FrameReceipts)
	require.Equal(t, CreateBloom(Receipts{r}), decoded.Bloom)
	var network bytes.Buffer
	require.NoError(t, r.EncodeRLP69(&network))
	wantNetwork, err := rlp.EncodeToBytes([]any{uint64(6), got[1:]})
	require.NoError(t, err)
	require.Equal(t, wantNetwork, network.Bytes())
}

func TestFrameReceiptRejectsInvalidSSZ(t *testing.T) {
	r := &Receipt{Type: FrameTxType, Payer: new(common.Address), FrameReceipts: []FrameReceipt{{Logs: Logs{{Data: []byte{0xaa}}}}}}
	data, err := r.MarshalBinary()
	require.NoError(t, err)
	frameStart := 1 + 1 + txReceiptFixed + 4
	logStart := frameStart + 1 + frameReceiptFixed + 4
	for _, at := range []int{1, 30, frameStart, frameStart + 18, logStart + 20} {
		invalid := bytes.Clone(data)
		invalid[at]++
		require.Error(t, new(Receipt).UnmarshalBinary(invalid), "offset or selector at %d", at)
	}
	invalid := bytes.Clone(data)
	invalid[frameStart+1] = byte(ReceiptStatusSkipped + 1)
	require.Error(t, new(Receipt).UnmarshalBinary(invalid), "unknown receipt status")
	invalid = bytes.Clone(data)
	invalid[logStart+24]++ // one data byte would be part of a topic
	require.Error(t, new(Receipt).UnmarshalBinary(invalid), "partial log topic")
	r.FrameReceipts[0].Logs[0].Topics = make([]common.Hash, maxFrameLogTopics+1)
	_, err = r.MarshalBinary()
	require.Error(t, err)
	// A canonical offset alone does not make five topics a valid bounded List.
	data[logStart+24] = frameLogFixed + 32*(maxFrameLogTopics+1)
	data = append(data, make([]byte, 32*(maxFrameLogTopics+1))...)
	require.Error(t, new(Receipt).UnmarshalBinary(data))
}

func FuzzFrameReceiptSSZRoundTrip(f *testing.F) {
	receipt := Receipt{Payer: new(common.Address), FrameReceipts: []FrameReceipt{
		{Status: ReceiptStatusSuccessful, Logs: Logs{{Topics: []common.Hash{{1}}, Data: []byte{2}}}},
		{Status: ReceiptStatusSkipped},
	}}
	seed, err := receipt.appendFrameSSZ(nil)
	require.NoError(f, err)
	f.Add(seed)
	f.Fuzz(func(t *testing.T, data []byte) {
		var decoded Receipt
		if err := decoded.decodeFrameSSZ(data); err != nil {
			return
		}
		encoded, err := decoded.appendFrameSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, data, encoded)
	})
}

func TestFrameReceiptCopy(t *testing.T) {
	t.Parallel()
	payer := common.HexToAddress("0x1234")
	log := &Log{Address: payer, Topics: []common.Hash{}, Data: []byte{1}}
	r := &Receipt{
		Type: FrameTxType, Payer: &payer, BlockNumber: uint256.NewInt(1), Logs: Logs{log}, BlobGasUsed: 131_072,
		FrameReceipts: []FrameReceipt{{Status: 1, Logs: Logs{log}}},
	}
	copy := r.Copy()
	require.Equal(t, r.Payer, copy.Payer)
	require.Equal(t, r.FrameReceipts, copy.FrameReceipts)
	require.Same(t, copy.Logs[0], copy.FrameReceipts[0].Logs[0])
	require.Equal(t, r.BlobGasUsed, copy.BlobGasUsed)
	copy.Payer[0] = 1
	copy.FrameReceipts[0].Logs[0].Data[0] = 2
	require.NotEqual(t, r.Payer, copy.Payer)
	require.Equal(t, byte(1), r.FrameReceipts[0].Logs[0].Data[0])
}

func TestFrameReceiptStorage(t *testing.T) {
	t.Parallel()
	payer := common.HexToAddress("0x1234")
	log := &Log{Address: payer, Topics: []common.Hash{{1}}, Data: []byte{2}}
	r := &Receipt{
		Type: FrameTxType, CumulativeGasUsed: 12_000, Payer: &payer,
		FrameReceipts: []FrameReceipt{{Status: 1, GasUsed: mdgas.MdGas{Execution: 100, State: 200}, Logs: Logs{log}}},
		Logs:          Logs{log},
		GasUsed:       300, FirstLogIndexWithinBlock: 4, TransactionIndex: 5,
	}
	b, err := rlp.EncodeToBytes((*ReceiptForStorage)(r))
	require.NoError(t, err)
	var stored ReceiptForStorage
	require.NoError(t, rlp.DecodeBytes(b, &stored))
	require.Equal(t, r.Payer, stored.Payer)
	require.Equal(t, r.FrameReceipts, stored.FrameReceipts)
	require.Equal(t, r.GasUsed, stored.GasUsed)
	require.Equal(t, r.FirstLogIndexWithinBlock, stored.FirstLogIndexWithinBlock)
	require.Equal(t, r.TransactionIndex, stored.TransactionIndex)
	require.Equal(t, r.Logs, stored.Logs)
	require.True(t, stored.Bloom.IsEmpty(), "storage decoding must leave bloom calculation to the caller")
	require.Nil(t, stored.derivedBloom.Load())
	require.Equal(t, CreateBloom(Receipts{r}), *(*Receipt)(&stored).LogsBloom())
	require.True(t, stored.Bloom.IsEmpty(), "lazy bloom calculation must not modify the shared Bloom field")
}

func TestFrameReceiptJSON(t *testing.T) {
	payer := common.Address{1}
	receipt := &Receipt{Type: FrameTxType, Payer: &payer, Logs: Logs{}, FrameReceipts: []FrameReceipt{{Status: 1, GasUsed: mdgas.MdGas{Execution: 100, State: 200}}}}
	data, err := json.Marshal(receipt)
	require.NoError(t, err)
	var decoded Receipt
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.Equal(t, receipt.Payer, decoded.Payer)
	require.Len(t, decoded.FrameReceipts, 1)
	require.Equal(t, receipt.FrameReceipts[0].GasUsed, decoded.FrameReceipts[0].GasUsed)
}

func TestFrameReceiptDecodeReuse(t *testing.T) {
	payer := common.Address{1}
	frame := &Receipt{Type: FrameTxType, Payer: &payer, FrameReceipts: []FrameReceipt{{Status: 1, Logs: Logs{}}}}
	legacy := &Receipt{Status: ReceiptStatusSuccessful}
	for _, envelope := range []bool{false, true} {
		var decoded Receipt
		for _, receipt := range []*Receipt{frame, legacy} {
			var data []byte
			var err error
			if envelope {
				data, err = rlp.EncodeToBytes(receipt)
				require.NoError(t, err)
				err = rlp.DecodeBytes(data, &decoded)
			} else {
				data, err = receipt.MarshalBinary()
				require.NoError(t, err)
				err = decoded.UnmarshalBinary(data)
			}
			require.NoError(t, err)
			require.Equal(t, receipt.Payer, decoded.Payer)
			require.Equal(t, receipt.FrameReceipts, decoded.FrameReceipts)
		}
	}
}
