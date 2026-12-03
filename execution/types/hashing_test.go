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

package types

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/rlp"
)

func genTransactions(n uint64) Transactions {
	txs := Transactions{}

	for i := range n {
		tx := NewTransaction(i, common.Address{}, uint256.NewInt(1000+i), 10+i, uint256.NewInt(1000+i), fmt.Appendf(nil, "hello%d", i))
		txs = append(txs, tx)
	}

	return txs
}

func TestEncodeUint(t *testing.T) {
	t.Parallel()
	for i := range 64000 {
		bbOld := bytes.NewBuffer(make([]byte, 10))
		bbNew := bytes.NewBuffer(make([]byte, 10))
		bbOld.Reset()
		bbNew.Reset()
		_ = rlp.Encode(bbOld, uint(i))

		bbNew.Reset()
		encodeUint(uint(i), bbNew)

		if !bytes.Equal(bbOld.Bytes(), bbNew.Bytes()) {
			t.Errorf("unexpected byte sequence. got: %x (expected %x)", bbNew.Bytes(), bbOld.Bytes())
		}
	}
}

func TestDeriveSha(t *testing.T) {
	t.Parallel()
	tests := []DerivableList{
		Transactions{},
		genTransactions(1),
		genTransactions(2),
		genTransactions(4),
		genTransactions(10),
		genTransactions(100),
		genTransactions(1000),
		genTransactions(10000),
		genTransactions(100000),
	}

	for _, test := range tests {
		checkDeriveSha(t, test)
	}
}

func TestDeriveShaEmbeddedTransactionNodes(t *testing.T) {
	// The legacy trie and DeriveSha share a value encoder. The expected roots come from go-ethereum v1.16.3's StackTrie.
	for count, want := range map[int]string{
		1:    "0x0a22538e258cc5df49e685e0903b35196a0834bb07497561d8eb5122f6163fc8",
		2:    "0x73c6eb7717974412a73ed0709ae761bebd4dd007f2d4fc083f44bef1fbb69ec7",
		17:   "0x8f1a7153894727bcee7bf2d213fbafb179cd14c12171ef3126691823bea8c87e",
		129:  "0xefd4691e4748056da46668c8fc0c122e457ca8e8d112353ccae8be772aecad6b",
		130:  "0x3c9a7608fd0be6c7bd4b824c061e75a469bddcfdb93749bab7aa0042709fc771",
		7331: "0xcdeb51ff3001651454a9cf9f6f1e63c1f1bf82ea0fad99d2483e9909da10bc23",
	} {
		txs := make(BinaryTransactions, count)
		for i := range txs {
			txs[i] = []byte{0x99}
		}
		wantRoot := common.HexToHash(want)
		if got := DeriveSha(txs); got != wantRoot {
			t.Errorf("root of %d transactions: got %x, want %s", count, got, want)
		}
		if got := legacyDeriveSha(txs); got != wantRoot {
			t.Errorf("legacy root of %d transactions: got %x, want %s", count, got, want)
		}
	}
}

func checkDeriveSha(t *testing.T, list DerivableList) {
	t.Helper()

	legacySha := legacyDeriveSha(list)
	deriveSha := DeriveSha(list)
	if !hashesEqual(legacySha, deriveSha) {
		t.Errorf("unexpected hash: %v (expected: %v)\n", deriveSha.Hex(), legacySha.Hex())
	}
}

func hashesEqual(h1, h2 common.Hash) bool {
	if len(h1) != len(h2) {
		return false
	}
	return h1.Hex() == h2.Hex()
}

func legacyDeriveSha(list DerivableList) common.Hash {
	keybuf := new(bytes.Buffer)
	valbuf := new(bytes.Buffer)
	trie := trie.NewTestRLPTrie(common.Hash{})
	for i := 0; i < list.Len(); i++ {
		keybuf.Reset()
		valbuf.Reset()
		_ = rlp.Encode(keybuf, uint(i))
		list.EncodeIndex(i, valbuf)
		trie.Update(keybuf.Bytes(), bytes.Clone(valbuf.Bytes()))
	}
	return trie.Hash()
}

var (
	smallTxList = genTransactions(100)
	largeTxList = genTransactions(100000)

	benchHeader = &Header{
		ParentHash:  common.Hash{1, 2, 3},
		UncleHash:   common.Hash{4, 5, 6},
		Root:        common.Hash{10, 11, 12},
		TxHash:      common.Hash{13, 14, 15},
		ReceiptHash: common.Hash{16, 17, 18},
		Difficulty:  *uint256.NewInt(1_000_000),
		Number:      *uint256.NewInt(20_000_000),
		GasLimit:    30_000_000,
		GasUsed:     15_000_000,
		Time:        1_700_000_000,
		Extra:       make([]byte, 32),
		BaseFee:     uint256.NewInt(7),
	}
)

func TestIsBuiltinTransactionEncodingWrappedLegacyList(t *testing.T) {
	legacy, err := rlp.EncodeToBytes(new(LegacyTx))
	if err != nil {
		t.Fatal(err)
	}
	stored, err := rlp.EncodeToBytes(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if got := IsBuiltinTransactionEncoding(stored); got {
		t.Fatalf("IsBuiltinTransactionEncoding(%x) = %t, want false for a legacy list inside an RLP string", stored, got)
	}
}

func TestIsBuiltinTransactionEncodingAcceptsBuiltinEnvelopes(t *testing.T) {
	legacy, err := rlp.EncodeToBytes(new(LegacyTx))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		stored []byte
	}{
		{"legacy list", legacy},
		{"access list", []byte{AccessListTxType, 0xc0}},
		{"dynamic fee", []byte{DynamicFeeTxType, 0xc0}},
		{"blob", []byte{BlobTxType, 0xc0}},
		{"set code", []byte{SetCodeTxType, 0xc0}},
		{"frame", []byte{FrameTxType, 0xc0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsBuiltinTransactionEncoding(tc.stored); !got {
				t.Fatalf("IsBuiltinTransactionEncoding(%x) = false, want true", tc.stored)
			}
			if tc.stored[0] >= 0xc0 {
				return
			}
			wrapped, err := rlp.EncodeToBytes(tc.stored)
			if err != nil {
				t.Fatal(err)
			}
			if got := IsBuiltinTransactionEncoding(wrapped); !got {
				t.Fatalf("IsBuiltinTransactionEncoding(%x) = false, want true for an RLP-wrapped envelope", wrapped)
			}
		})
	}
	for _, stored := range [][]byte{nil, {0x00, 0xc0}, {0x7b, 0xc0}} {
		if got := IsBuiltinTransactionEncoding(stored); got {
			t.Fatalf("IsBuiltinTransactionEncoding(%x) = true, want false", stored)
		}
	}
}
