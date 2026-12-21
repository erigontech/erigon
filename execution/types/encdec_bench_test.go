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
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func BenchmarkHeaderRLP(b *testing.B) {
	tr := NewTRand()
	header := tr.RandHeader()
	var buf bytes.Buffer
	b.Run(`Encode`, func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			buf.Reset()
			_ = header.EncodeRLP(&buf)
		}
	})
	b.Run(`Decode`, func(b *testing.B) {
		b.ReportAllocs()
		buf.Reset()
		_ = header.EncodeRLP(&buf)
		var v Header
		for b.Loop() {
			_ = rlp.DecodeBytes(buf.Bytes(), &v)
		}
	})
}

func BenchmarkLegacyTxRLP(b *testing.B) {
	tr := NewTRand()
	txn := tr.RandTransaction(LegacyTxType)
	var buf bytes.Buffer

	for b.Loop() {
		buf.Reset()
		_ = txn.EncodeRLP(&buf)
	}
}

func BenchmarkAccessListTxRLP(b *testing.B) {
	tr := NewTRand()
	txn := tr.RandTransaction(AccessListTxType)
	var buf bytes.Buffer

	for b.Loop() {
		buf.Reset()
		_ = txn.EncodeRLP(&buf)
	}
}

func BenchmarkDynamicFeeTxRLP(b *testing.B) {
	tr := NewTRand()
	txn := tr.RandTransaction(DynamicFeeTxType)
	var buf bytes.Buffer

	for b.Loop() {
		buf.Reset()
		_ = txn.EncodeRLP(&buf)
	}
}

func BenchmarkBlobTxRLP(b *testing.B) {
	tr := NewTRand()
	txn := tr.RandTransaction(BlobTxType)
	var buf bytes.Buffer

	for b.Loop() {
		buf.Reset()
		_ = txn.EncodeRLP(&buf)
	}
}

func BenchmarkSetCodeTxRLP(b *testing.B) {
	tr := NewTRand()
	txn := tr.RandTransaction(SetCodeTxType)
	var buf bytes.Buffer

	for b.Loop() {
		buf.Reset()
		_ = txn.EncodeRLP(&buf)
	}
}

// BenchmarkDecodeTransactionRLP covers the encoding transactions have inside a
// block body and in snapshot files: typed transactions are wrapped in an RLP
// string envelope.
func BenchmarkDecodeTransactionRLP(b *testing.B) {
	for _, tt := range benchTxTypes {
		b.Run(tt.name, func(b *testing.B) {
			enc := encodeTxRLP(b, randCallTransaction(b, tt.txType))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := DecodeTransaction(enc); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkUnmarshalTransactionFromBinary covers the canonical EIP-2718
// encoding used on the wire and by the RPC API: no envelope.
func BenchmarkUnmarshalTransactionFromBinary(b *testing.B) {
	for _, tt := range benchTxTypes {
		b.Run(tt.name, func(b *testing.B) {
			enc := encodeTxBinary(b, randCallTransaction(b, tt.txType))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := UnmarshalTransactionFromBinary(enc, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkDecodeOptionalAddress(b *testing.B) {
	run := func(b *testing.B, addr *common.Address) {
		b.Helper()
		var buf bytes.Buffer
		if err := EncodeOptionalAddress(addr, &buf, make([]byte, 21)); err != nil {
			b.Fatal(err)
		}
		enc := buf.Bytes()
		b.ReportAllocs()
		var dst *common.Address
		for b.Loop() {
			s := rlp.NewBytesStream(enc)
			if err := DecodeOptionalAddress(&dst, s); err != nil {
				b.Fatal(err)
			}
			rlp.PutStream(s)
		}
	}
	b.Run("Address", func(b *testing.B) {
		addr := common.HexToAddress("0x000000000000000000000000000000000000dEaD")
		run(b, &addr)
	})
	b.Run("Nil", func(b *testing.B) { run(b, nil) })
}

func BenchmarkWithdrawalRLP(b *testing.B) {
	tr := NewTRand()
	w := tr.RandWithdrawal()
	var buf bytes.Buffer

	for b.Loop() {
		buf.Reset()
		_ = w.EncodeRLP(&buf)
	}
}

func BenchmarkLogRLP(b *testing.B) {
	tr := NewTRand()
	log := tr.RandLogFixed()
	var buf bytes.Buffer

	b.Run(`Encode`, func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			buf.Reset()
			logStorage := (*LogForStorage)(log)
			_ = logStorage.EncodeRLP(&buf)
		}
	})

	b.Run(`Decode`, func(b *testing.B) {
		b.ReportAllocs()
		buf.Reset()
		logStorage := (*LogForStorage)(log)
		_ = logStorage.EncodeRLP(&buf)
		var decoded LogForStorage
		for b.Loop() {
			_ = rlp.DecodeBytes(buf.Bytes(), &decoded)
		}
	})
}

func BenchmarkDeriveFieldsV4ForCachedReceipt(b *testing.B) {
	tr := NewTRand()
	receipt := tr.RandReceiptFixed()
	blockHash, txnHash := tr.RandHash(), tr.RandHash()

	b.Run(`bloom`, func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			receipt.DeriveFieldsV4ForCachedReceipt(blockHash, 123456, txnHash, true)
		}
	})
	b.Run(`no-bloom`, func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			receipt.DeriveFieldsV4ForCachedReceipt(blockHash, 123456, txnHash, false)
		}
	})
}

func BenchmarkReceiptRLP(b *testing.B) {
	tr := NewTRand()
	receipt := tr.RandReceiptFixed()
	var buf bytes.Buffer

	b.Run(`Encode`, func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			buf.Reset()
			receiptStorage := (*ReceiptForStorage)(receipt)
			_ = receiptStorage.EncodeRLP(&buf)
		}
	})

	b.Run(`Decode`, func(b *testing.B) {
		b.ReportAllocs()
		buf.Reset()
		receiptStorage := (*ReceiptForStorage)(receipt)
		_ = receiptStorage.EncodeRLP(&buf)
		var decoded ReceiptForStorage
		for b.Loop() {
			_ = rlp.DecodeBytes(buf.Bytes(), &decoded)
		}
	})
}

func BenchmarkLogJSON(b *testing.B) {
	tr := NewTRand()

	mkLog := func() *Log {
		l := tr.RandLogFixed()
		l.BlockNumber = hexutil.Uint64(tr.rnd.Uint64())
		l.TxHash = tr.RandHash()
		l.TxIndex = hexutil.Uint(tr.rnd.Intn(200))
		l.BlockHash = tr.RandHash()
		l.Index = hexutil.Uint(tr.rnd.Intn(500))
		return l
	}

	log := mkLog()

	b.Run("Log/Single", func(b *testing.B) {
		b.ReportAllocs()
		var err error
		for b.Loop() {
			benchJSONSink, err = json.Marshal(log)
		}
		require.NoError(b, err)
	})

	logs := make([]*Log, 100)
	for i := range logs {
		logs[i] = mkLog()
	}
	b.Run("Log/Batch100", func(b *testing.B) {
		b.ReportAllocs()
		var err error
		for b.Loop() {
			benchJSONSink, err = json.Marshal(logs)
		}
		require.NoError(b, err)
	})

	rpcLog := StampedLog(log, 1700000000)
	b.Run("Log/Stamped", func(b *testing.B) {
		b.ReportAllocs()
		var err error
		for b.Loop() {
			benchJSONSink, err = json.Marshal(rpcLog)
		}
		require.NoError(b, err)
	})
}

func BenchmarkLogJSONUnmarshal(b *testing.B) {
	tr := NewTRand()

	mkLog := func() *Log {
		l := tr.RandLogFixed()
		l.BlockNumber = hexutil.Uint64(tr.rnd.Uint64())
		l.TxHash = tr.RandHash()
		l.TxIndex = hexutil.Uint(tr.rnd.Intn(200))
		l.BlockHash = tr.RandHash()
		l.Index = hexutil.Uint(tr.rnd.Intn(500))
		return l
	}

	log := mkLog()
	encoded, err := json.Marshal(log)
	require.NoError(b, err)

	b.Run("Log/Single", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = json.Unmarshal(encoded, &benchLogSink)
		}
	})

	rpcLog := StampedLog(log, 1700000000)
	rpcEncoded, err := json.Marshal(rpcLog)
	require.NoError(b, err)
	var rpcSink Log
	b.Run("Log/Stamped", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = json.Unmarshal(rpcEncoded, &rpcSink)
		}
	})
}

// randCallTransaction returns a transaction of the given type that has a non-nil
// To, i.e. a call rather than a contract creation. Blob transactions cannot
// encode without one. The seed is fixed so that payload sizes stay comparable
// across runs.
func randCallTransaction(b *testing.B, txType int) Transaction {
	b.Helper()
	tr := &TRand{rnd: rand.New(rand.NewSource(1))}
	for range 100 {
		if txn := tr.RandTransaction(txType); txn.GetTo() != nil {
			return txn
		}
	}
	b.Fatalf("no transaction of type %d with a non-nil To", txType)
	return nil
}

func encodeTxRLP(b *testing.B, txn Transaction) []byte {
	b.Helper()
	var buf bytes.Buffer
	if err := txn.EncodeRLP(&buf); err != nil {
		b.Fatal(err)
	}
	return buf.Bytes()
}

func encodeTxBinary(b *testing.B, txn Transaction) []byte {
	b.Helper()
	var buf bytes.Buffer
	if err := txn.MarshalBinary(&buf); err != nil {
		b.Fatal(err)
	}
	return buf.Bytes()
}

var benchTxTypes = []struct {
	name   string
	txType int
}{
	{"Legacy", LegacyTxType},
	{"AccessList", AccessListTxType},
	{"DynamicFee", DynamicFeeTxType},
	{"Blob", BlobTxType},
	{"SetCode", SetCodeTxType},
}

var benchJSONSink []byte

var benchLogSink Log

// Both readers, because only the slice-backed one can be pre-walked: a
// *bytes.Reader leaves Peek empty, which is the path the txn pool takes.
func BenchmarkDecodeAccessList(b *testing.B) {
	for _, tuples := range []int{1, 10, 100} {
		al := sampleAL(tuples, 2)
		var buf bytes.Buffer
		if err := rlp.EncodeListPrefix(accessListSize(al), &buf, make([]byte, 9)); err != nil {
			b.Fatal(err)
		}
		if err := encodeAccessList(al, &buf, make([]byte, 33)); err != nil {
			b.Fatal(err)
		}
		enc := buf.Bytes()

		b.Run(fmt.Sprintf("slice/tuples%03d", tuples), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				s := rlp.NewBytesStream(enc)
				var got AccessList
				if err := decodeAccessList(&got, s); err != nil {
					b.Fatal(err)
				}
				rlp.PutStream(s)
			}
		})

		b.Run(fmt.Sprintf("streamed/tuples%03d", tuples), func(b *testing.B) {
			b.ReportAllocs()
			r := bytes.NewReader(nil)
			for b.Loop() {
				r.Reset(enc)
				var got AccessList
				if err := decodeAccessList(&got, rlp.NewStream(r, 0)); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func balBenchAddress(i int) (a common.Address) {
	a[0], a[1], a[2] = byte(i>>16), byte(i>>8), byte(i)
	return a
}

func balBenchSlot(i int) (h common.Hash) {
	binary.BigEndian.PutUint32(h[:], uint32(i))
	h[31] = 0xab
	return h
}

func balBenchValue(i int) uint256.Int { return *uint256.NewInt(uint64(i)*1_000_003 + 1e18) }

// budgetBlockAccessList fills the decode budget of gasLimit: gasLimit/BalItemCost items split in thirds between accounts,
// written slots and storage reads. Each of the gasLimit/21000 txs changes one sender's balance and nonce and the
// coinbase balance; each written slot has one change.
func budgetBlockAccessList(gasLimit uint64) (bal BlockAccessList, txCount int) {
	items, txCount := int(gasLimit/BalItemCost), int(gasLimit/21_000)
	bal = make(BlockAccessList, items/3)
	for i := range bal {
		bal[i].Address = balBenchAddress(i)
		bal[i].StorageChanges = []SlotChanges{{Slot: accounts.InternKey(balBenchSlot(0)), Changes: []*StorageChange{{Index: uint32(i%txCount + 1), Value: balBenchValue(i)}}}}
		bal[i].StorageReads = []common.Hash{balBenchSlot(1)}
	}
	for i := range min(txCount, len(bal)-1) {
		bal[i].BalanceChanges = []*BalanceChange{{Index: uint32(i + 1), Value: balBenchValue(i)}}
		bal[i].NonceChanges = []*NonceChange{{Index: uint32(i + 1), Value: uint64(i)}}
	}
	coinbase := &bal[len(bal)-1]
	for i := range txCount {
		coinbase.BalanceChanges = append(coinbase.BalanceChanges, &BalanceChange{Index: uint32(i + 1), Value: balBenchValue(i)})
	}
	return bal, txCount
}

func BenchmarkDecodeBlockAccessListSidecar(b *testing.B) {
	const accountCount, txCount = 98 * 1024, 14_000
	address, slot, value := balBenchAddress, balBenchSlot, balBenchValue

	addrOnly := make(BlockAccessList, accountCount)
	for i := range addrOnly {
		addrOnly[i].Address = address(i)
	}

	transfers := make(BlockAccessList, 2*txCount+1)
	for i := range 2 * txCount {
		transfers[i].Address = address(i)
		transfers[i].BalanceChanges = []*BalanceChange{{Index: uint32(i/2 + 1), Value: value(i)}}
		transfers[i].NonceChanges = []*NonceChange{{Index: uint32(i/2 + 1), Value: uint64(i)}}
	}
	coinbase := &transfers[2*txCount]
	coinbase.Address = address(2 * txCount)
	for i := range txCount {
		coinbase.BalanceChanges = append(coinbase.BalanceChanges, &BalanceChange{Index: uint32(i + 1), Value: value(i)})
	}

	storage := make(BlockAccessList, 10_000)
	for i := range storage {
		storage[i].Address = address(i)
		for j := range 4 {
			storage[i].StorageChanges = append(storage[i].StorageChanges, SlotChanges{
				Slot:    accounts.InternKey(slot(2 * j)),
				Changes: []*StorageChange{{Index: uint32(i%txCount + 1), Value: value(j)}},
			})
			storage[i].StorageReads = append(storage[i].StorageReads, slot(2*j+1))
		}
	}

	budget60, txs60 := budgetBlockAccessList(60_000_000)
	budget300, txs300 := budgetBlockAccessList(300_000_000)
	for _, c := range []struct {
		name     string
		bal      BlockAccessList
		gasLimit uint64
		txCount  int
	}{
		{"addr-only", addrOnly, 300_000_000, txCount},
		{"transfers", transfers, 300_000_000, txCount},
		{"storage", storage, 300_000_000, txCount},
		{"budget-60M", budget60, 60_000_000, txs60},
		{"budget-300M", budget300, 300_000_000, txs300},
	} {
		enc, err := EncodeBlockAccessListBytes(c.bal)
		require.NoError(b, err)
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(enc)))
			for b.Loop() {
				if _, err := DecodeBlockAccessListSidecarForBlock(enc, c.gasLimit, c.txCount, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
