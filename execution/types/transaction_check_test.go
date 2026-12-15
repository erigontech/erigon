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
	"math"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func checkTransactionSamples(t *testing.T) [][]byte {
	to := common.Address{0x1}
	sender := common.Address{0x2}
	accessList := AccessList{{Address: to, StorageKeys: []common.Hash{{0x1}, {0x2}}}, {Address: sender}}
	commonTx := func() CommonTx {
		return CommonTx{
			Nonce: 7, To: &to, GasLimit: 21_000, Value: *uint256.NewInt(5), Data: []byte{0, 1, 0x80},
			V: *uint256.NewInt(1), R: *uint256.NewInt(0xffff), S: *uint256.NewInt(0x1234),
		}
	}
	dynamicFee := func() DynamicFeeTransaction {
		return DynamicFeeTransaction{
			CommonTx:   commonTx(),
			ChainID:    *uint256.NewInt(1),
			TipCap:     *uint256.NewInt(2),
			FeeCap:     *uint256.NewInt(300),
			AccessList: accessList,
		}
	}
	frame := func(nonceKeys []uint256.Int, nonce uint64, limits ...mdgas.MdGas) *FrameTransaction {
		txn := &FrameTransaction{
			ChainID:       *uint256.NewInt(1),
			NonceKeys:     nonceKeys,
			Nonce:         nonce,
			SenderAddress: sender,
			Signatures: []FrameSignature{
				{Scheme: FrameSignatureSecp256k1, Signer: to[:], Message: bytes.Repeat([]byte{0x3}, 32), Signature: []byte{1, 0, 2}},
				{Scheme: FrameSignatureP256, Signature: []byte{0, 0}},
			},
			Fees:                FrameFees{MaxFee: *uint256.NewInt(1000), TipCap: *uint256.NewInt(1)},
			BlobVersionedHashes: []common.Hash{{0x1, 0x2}},
		}
		for i, l := range limits {
			f := Frame{Mode: FrameSender, Flags: uint8(i), Limits: l, Data: []byte{0, 0x7f}}
			if i == 1 {
				f.Target = &to
				f.Value = *uint256.NewInt(3)
			}
			txn.Frames = append(txn.Frames, f)
		}
		return txn
	}
	blob := &BlobTx{DynamicFeeTransaction: dynamicFee(), MaxFeePerBlobGas: *uint256.NewInt(9), BlobVersionedHashes: []common.Hash{{0x1}, {0x1, 0x2}}}
	setCode := &SetCodeTransaction{DynamicFeeTransaction: dynamicFee(), Authorizations: []Authorization{
		{ChainID: *uint256.NewInt(1), Address: to, Nonce: 3, YParity: 1, R: *uint256.NewInt(4), S: *uint256.NewInt(5)},
	}}
	txns := []Transaction{
		&LegacyTx{CommonTx: commonTx(), GasPrice: *uint256.NewInt(10)},
		&LegacyTx{CommonTx: CommonTx{GasLimit: 53_000, Data: []byte{0x60}}},
		&AccessListTx{LegacyTx: LegacyTx{CommonTx: commonTx(), GasPrice: *uint256.NewInt(10)}, ChainID: *uint256.NewInt(1), AccessList: accessList},
		new(dynamicFee()),
		blob,
		setCode,
		frame(nil, 1, mdgas.MdGas{Execution: 1000, State: 5}, mdgas.MdGas{Execution: 7}),
		frame([]uint256.Int{*uint256.NewInt(0), *uint256.NewInt(0x1234)}, math.MaxUint64, mdgas.MdGas{Execution: 1}),
		frame(nil, 1, mdgas.MdGas{Execution: math.MaxUint64 - 100_000}),
		frame(nil, 1, mdgas.MdGas{Execution: math.MaxUint64}, mdgas.MdGas{Execution: 1}),
		frame(nil, 1, mdgas.MdGas{Execution: math.MaxUint64 / 2}, mdgas.MdGas{State: math.MaxUint64 / 2}),
	}
	samples := make([][]byte, len(txns))
	for i, txn := range txns {
		var buf bytes.Buffer
		require.NoError(t, txn.MarshalBinary(&buf))
		samples[i] = buf.Bytes()
	}
	return samples
}

// mutations returns data with each prefix and each byte replaced by a few values that change its RLP meaning.
func mutations(data []byte) [][]byte {
	out := [][]byte{data}
	for i := range data {
		out = append(out, data[:i])
		for _, b := range []byte{data[i] ^ 1, 0, 0x7f, 0x80, 0x81, 0xb8, 0xc0, 0xc1, 0xf8, 0xff} {
			mutated := bytes.Clone(data)
			mutated[i] = b
			out = append(out, mutated)
		}
		out = append(out, append(bytes.Clone(data[:i+1]), data[i:]...))
	}
	return append(out, append(bytes.Clone(data), 0))
}

// decodeTransactionBinary returns what CheckTransactionBinary checks with the decoder.
func decodeTransactionBinary(data []byte) ([]common.Hash, error) {
	txn, err := UnmarshalTransactionFromBinary(data, false)
	if err != nil {
		return nil, err
	}
	if frame, ok := txn.(*FrameTransaction); ok {
		if _, _, _, err := frame.GasLimits(); err != nil {
			return nil, err
		}
	}
	return txn.GetBlobHashes(), nil
}

func TestCheckTransactionBinaryMatchesDecoder(t *testing.T) {
	for _, sample := range checkTransactionSamples(t) {
		for _, data := range mutations(sample) {
			if len(data) > 0 && data[0] >= 0x80 && data[0] < 0xc0 {
				continue // a typed transaction inside an RLP string, which payloads reject before decoding
			}
			wantHashes, wantErr := decodeTransactionBinary(data)
			var hashes []common.Hash
			err := CheckTransactionBinary(data, func(h common.Hash) { hashes = append(hashes, h) })
			if wantErr != nil {
				require.Error(t, err, "%x decodes with %v", data, wantErr)
				continue
			}
			require.NoError(t, err, "%x", data)
			require.Equal(t, len(wantHashes), len(hashes), "%x", data)
			for i := range hashes {
				require.Equal(t, wantHashes[i], hashes[i], "%x", data)
			}
		}
	}
}

func TestCheckTransactionBinaryRegisteredType(t *testing.T) {
	registerFakeTxType(t)
	var buf bytes.Buffer
	require.NoError(t, (&fakeRegisteredTx{}).MarshalBinary(&buf))
	require.NoError(t, CheckTransactionBinary(buf.Bytes(), func(common.Hash) {}))
	require.ErrorIs(t, CheckTransactionBinary([]byte{0x7b, 0xc0}, func(common.Hash) {}), ErrTxTypeNotSupported)
}

func TestCheckTransactionBinaryDoesNotAllocate(t *testing.T) {
	for _, sample := range checkTransactionSamples(t) {
		var count int
		allocs := testing.AllocsPerRun(10, func() {
			_ = CheckTransactionBinary(sample, func(common.Hash) { count++ })
		})
		require.Zero(t, allocs, "%x", sample)
	}
}

func blockAccessListSamples(t *testing.T) [][]byte {
	adopted := accounts.InternCodeHash(common.Hash{0x5})
	bals := []BlockAccessList{
		{},
		{{Address: common.Address{0x1}}},
		{
			{
				Address: common.Address{0x1},
				StorageChanges: []SlotChanges{
					{Slot: accounts.InternKey(common.Hash{}), Changes: []*StorageChange{{Index: 0, Value: *uint256.NewInt(1)}, {Index: 3}}},
					{Slot: accounts.InternKey(common.Hash{31: 0x80}), Changes: []*StorageChange{{Index: 2, Value: *uint256.NewInt(0x1234)}}},
				},
				StorageReads:   []common.Hash{{31: 0x7f}, {0x1}},
				BalanceChanges: []*BalanceChange{{Index: 1, Value: *uint256.NewInt(7)}, {Index: 4}},
				NonceChanges:   []*NonceChange{{Index: 2, Value: 1}},
				CodeChanges:    []*CodeChange{{Index: 1, Bytecode: []byte{0x60, 0}}, {Index: 2, CodeHash: adopted}},
			},
			{Address: common.Address{0x2}, StorageReads: []common.Hash{{31: 0x2}}, CodeChanges: []*CodeChange{{Index: 3}}},
		},
	}
	samples := make([][]byte, len(bals))
	for i, bal := range bals {
		var err error
		samples[i], err = EncodeBlockAccessListBytes(bal)
		require.NoError(t, err)
	}
	return samples
}

// decodeBlockAccessListForBlock returns the items of data, or the error of the checks CheckBlockAccessListBytes makes.
func decodeBlockAccessListForBlock(data []byte, txCount int) (uint64, error) {
	sidecar, err := DecodeBlockAccessListSidecarForBlock(bytes.Clone(data), math.MaxUint64, txCount)
	if err != nil {
		return 0, err
	}
	if err := sidecar.ValidateForBlock(math.MaxUint64, txCount); err != nil {
		return 0, err
	}
	var items uint64
	bal := sidecar.BlockAccessList()
	for i := range bal {
		items += 1 + uint64(len(bal[i].StorageChanges)+len(bal[i].StorageReads))
	}
	return items, nil
}

func TestCheckBlockAccessListBytesMatchesDecoder(t *testing.T) {
	for _, sample := range blockAccessListSamples(t) {
		for _, data := range mutations(sample) {
			for _, txCount := range []int{0, 1, 3} {
				wantItems, wantErr := decodeBlockAccessListForBlock(data, txCount)
				items, err := CheckBlockAccessListBytes(data, txCount)
				if wantErr != nil {
					require.Error(t, err, "%x with %d transactions fails with %v", data, txCount, wantErr)
					continue
				}
				require.NoError(t, err, "%x with %d transactions", data, txCount)
				require.Equal(t, wantItems, items, "%x", data)
			}
		}
	}
}

func TestCheckBlockAccessListBytesDoesNotAllocate(t *testing.T) {
	for _, sample := range blockAccessListSamples(t) {
		allocs := testing.AllocsPerRun(10, func() {
			_, _ = CheckBlockAccessListBytes(sample, 3)
		})
		require.Zero(t, allocs, "%x", sample)
	}
}
