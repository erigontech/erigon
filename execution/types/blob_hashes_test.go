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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/rlp"
)

func referenceBlobHashes(txs [][]byte) ([]common.Hash, error) {
	decoded, err := DecodeTransactions(txs)
	if err != nil {
		return nil, err
	}
	hashes := []common.Hash{}
	for _, txn := range decoded {
		hashes = append(hashes, txn.GetBlobHashes()...)
	}
	return hashes, nil
}

func requireTo(tx Transaction) Transaction {
	to := common.Address{0x01, 0x02}
	switch v := tx.(type) {
	case *BlobTx:
		if v.To == nil {
			v.To = &to
		}
	case *SetCodeTransaction:
		if v.To == nil {
			v.To = &to
		}
	}
	return tx
}

func TestBlobHashesFromTransactionsBinaryEqualsReference(t *testing.T) {
	tr := NewTRand()
	blobHashes := []common.Hash{{0x01, 2, 3}, {0x01, 4, 5}}
	frameHashes := []common.Hash{{0x01, 6, 7}}

	txns := Transactions{
		requireTo(tr.RandTransaction(LegacyTxType)),
		requireTo(tr.RandTransaction(AccessListTxType)),
		requireTo(tr.RandTransaction(DynamicFeeTxType)),
		requireTo(tr.RandTransaction(BlobTxType)),
		requireTo(tr.RandTransaction(SetCodeTxType)),
	}
	blob := requireTo(tr.RandTransaction(BlobTxType)).(*BlobTx)
	blob.BlobVersionedHashes = blobHashes
	txns = append(txns, blob)

	frame := tr.RandTransaction(FrameTxType).(*FrameTransaction)
	frame.BlobVersionedHashes = frameHashes
	txns = append(txns, frame)

	raw, err := MarshalTransactionsBinary(txns)
	require.NoError(t, err)

	got, err := BlobHashesFromTransactionsBinary(raw)
	require.NoError(t, err)
	want, err := referenceBlobHashes(raw)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestBlobHashesFromTransactionsBinaryMalformed(t *testing.T) {
	tr := NewTRand()
	for _, ty := range []int{BlobTxType, FrameTxType} {
		raw, err := MarshalTransactionsBinary(Transactions{requireTo(tr.RandTransaction(ty))})
		require.NoError(t, err)
		require.NotEmpty(t, raw[0])

		truncated := raw[0][:len(raw[0])/2]
		_, wantErr := referenceBlobHashes([][]byte{truncated})
		_, gotErr := BlobHashesFromTransactionsBinary([][]byte{truncated})
		require.Error(t, wantErr)
		require.Error(t, gotErr)
	}
}

func TestBlobHashesFromTransactionsBinaryRejectsUndecodable(t *testing.T) {
	for name, raw := range map[string][]byte{
		"empty":            {},
		"legacy type byte": {LegacyTxType, 0xc0},
		"unknown type":     {0x05, 0xc0},
		"last typed id":    {0x7f, 0xc0},
	} {
		t.Run(name, func(t *testing.T) {
			_, wantErr := referenceBlobHashes([][]byte{raw})
			require.Error(t, wantErr)
			_, gotErr := BlobHashesFromTransactionsBinary([][]byte{raw})
			require.Error(t, gotErr)
		})
	}
}

func TestBlobHashesFromTransactionsBinaryRLPStringEnvelope(t *testing.T) {
	blob := requireTo(NewTRand().RandTransaction(BlobTxType)).(*BlobTx)
	blob.BlobVersionedHashes = []common.Hash{{0x01, 8, 9}}
	raw, err := MarshalTransactionsBinary(Transactions{blob})
	require.NoError(t, err)
	wrapped, err := rlp.EncodeToBytes(raw[0])
	require.NoError(t, err)

	want, err := referenceBlobHashes([][]byte{wrapped})
	require.NoError(t, err)
	require.Equal(t, blob.BlobVersionedHashes, want)
	got, err := BlobHashesFromTransactionsBinary([][]byte{wrapped})
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestBlobHashesFromTransactionsBinarySkipsByTypeByte(t *testing.T) {
	hashes, err := BlobHashesFromTransactionsBinary([][]byte{{AccessListTxType}, {DynamicFeeTxType}, {SetCodeTxType}, {0xc0}})
	require.NoError(t, err)
	require.Nil(t, hashes)
}

// The CL must not reject a transaction the EL accepts, so the BlobTx reader may only
// fail where the decoder fails, and must return the decoder's hashes otherwise.
func FuzzBlobHashesFromTransactionsBinaryMatchesDecoder(f *testing.F) {
	tr := NewTRand()
	for _, hashes := range [][]common.Hash{nil, {{0x01, 1}}, {{0x01, 2}, {0x01, 3}, {0x02, 4}}} {
		blob := requireTo(tr.RandTransaction(BlobTxType)).(*BlobTx)
		blob.BlobVersionedHashes = hashes
		raw, err := MarshalTransactionsBinary(Transactions{blob})
		require.NoError(f, err)
		f.Add(raw[0])
		f.Add(append(raw[0], 0))
		f.Add(raw[0][:len(raw[0])-1])
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) == 0 || raw[0] != BlobTxType {
			return
		}
		want, wantErr := referenceBlobHashes([][]byte{raw})
		got, gotErr := BlobHashesFromTransactionsBinary([][]byte{raw})
		if wantErr != nil {
			return
		}
		require.NoError(t, gotErr)
		require.Equal(t, len(want), len(got))
		for i := range want {
			require.Equal(t, want[i], got[i])
		}
	})
}
