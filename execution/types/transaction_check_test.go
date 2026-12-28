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
	frame := func(nonce uint64, limits ...mdgas.MdGas) *FrameTransaction {
		txn := &FrameTransaction{
			ChainID:             *uint256.NewInt(1),
			Nonce:               nonce,
			SenderAddress:       sender,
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
		frame(1, mdgas.MdGas{Execution: 1000, State: 5}, mdgas.MdGas{Execution: 7}),
		frame(math.MaxUint64, mdgas.MdGas{Execution: 1}),
		frame(1, mdgas.MdGas{Execution: math.MaxUint64 - 100_000}),
		frame(1, mdgas.MdGas{Execution: math.MaxUint64}, mdgas.MdGas{Execution: 1}),
		frame(1, mdgas.MdGas{Execution: math.MaxUint64 / 2}, mdgas.MdGas{State: math.MaxUint64 / 2}),
	}
	samples := make([][]byte, len(txns))
	for i, txn := range txns {
		var buf bytes.Buffer
		require.NoError(t, txn.MarshalBinary(&buf))
		samples[i] = buf.Bytes()
	}
	return samples
}

// CheckTransactionBinary reports the blob versioned hashes of each built-in type in order, and rejects a truncated
// encoding and a frame transaction whose gas limits overflow.
func TestCheckTransactionBinary(t *testing.T) {
	samples := checkTransactionSamples(t)
	overflowing := map[int]bool{len(samples) - 2: true, len(samples) - 1: true} // the last two frame samples
	for i, sample := range samples {
		var hashes []common.Hash
		err := CheckTransactionBinary(sample, func(h common.Hash) { hashes = append(hashes, h) })
		if overflowing[i] {
			require.ErrorContains(t, err, "frame gas limit overflow", "%x", sample)
			continue
		}
		require.NoError(t, err, "%x", sample)
		txn, err := UnmarshalTransactionFromBinary(sample, false)
		require.NoError(t, err)
		require.Equal(t, len(txn.GetBlobHashes()), len(hashes), "%x", sample)
		for j, h := range txn.GetBlobHashes() {
			require.Equal(t, h, hashes[j], "%x", sample)
		}
		require.Error(t, CheckTransactionBinary(sample[:len(sample)-1], func(common.Hash) {}), "%x", sample)
	}
	var hashes []common.Hash
	blob := samples[4]
	require.Equal(t, byte(BlobTxType), blob[0])
	require.NoError(t, CheckTransactionBinary(blob, func(h common.Hash) { hashes = append(hashes, h) }))
	require.Equal(t, []common.Hash{{0x1}, {0x1, 0x2}}, hashes)
}

func TestCheckTransactionBinaryRegisteredType(t *testing.T) {
	registerFakeTxType(t)
	var buf bytes.Buffer
	require.NoError(t, (&fakeRegisteredTx{}).MarshalBinary(&buf))
	require.NoError(t, CheckTransactionBinary(buf.Bytes(), func(common.Hash) {}))
	require.ErrorIs(t, CheckTransactionBinary([]byte{0x7b, 0xc0}, func(common.Hash) {}), ErrTxTypeNotSupported)
}

const frameWrapperTxType = 0x7d

// frameWrapperTx is a registered type that unwraps to a frame transaction.
type frameWrapperTx struct {
	*FrameTransaction
}

func (tx *frameWrapperTx) Unwrap() Transaction { return tx.FrameTransaction }

// A registered type that unwraps to a frame transaction is checked like one.
func TestCheckTransactionBinaryRegisteredFrameWrapper(t *testing.T) {
	RegisterTxType(frameWrapperTxType, TxTypeSpec{New: func() Transaction { return &frameWrapperTx{new(FrameTransaction)} }})
	t.Cleanup(func() { unregisterTxType(frameWrapperTxType) })
	encode := func(limits ...mdgas.MdGas) []byte {
		txn := &FrameTransaction{ChainID: *uint256.NewInt(1), SenderAddress: common.Address{0x2}, BlobVersionedHashes: []common.Hash{{0x1}}}
		for _, l := range limits {
			txn.Frames = append(txn.Frames, Frame{Mode: FrameSender, Limits: l})
		}
		var buf bytes.Buffer
		require.NoError(t, txn.MarshalBinary(&buf))
		data := buf.Bytes()
		data[0] = frameWrapperTxType
		return data
	}

	var hashes []common.Hash
	require.NoError(t, CheckTransactionBinary(encode(mdgas.MdGas{Execution: 21_000}), func(h common.Hash) { hashes = append(hashes, h) }))
	require.Equal(t, []common.Hash{{0x1}}, hashes)

	overflow := encode(mdgas.MdGas{Execution: math.MaxUint64}, mdgas.MdGas{Execution: 1})
	_, err := UnmarshalTransactionFromBinary(overflow, false)
	require.NoError(t, err)
	require.ErrorContains(t, CheckTransactionBinary(overflow, func(common.Hash) {}), "frame gas limit overflow")
}

// A transaction type byte of zero is not a legacy transaction: the decoder rejects it.
func TestCheckTransactionBinaryRejectsZeroTypeByte(t *testing.T) {
	legacy := checkTransactionSamples(t)[0]
	require.GreaterOrEqual(t, legacy[0], byte(0xc0))
	data := append([]byte{LegacyTxType}, legacy...)
	_, wantErr := UnmarshalTransactionFromBinary(data, false)
	require.ErrorIs(t, wantErr, ErrTxTypeNotSupported)
	require.ErrorIs(t, CheckTransactionBinary(data, func(common.Hash) {}), ErrTxTypeNotSupported)
}
