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
	"fmt"
	"testing"

	"github.com/erigontech/erigon/execution/rlp"
)

func BenchmarkReceiptForStorageEncode(b *testing.B) {
	for _, copies := range []int{1, 16, 1024} {
		r := storageReceiptFixture()
		base := r.Logs
		r.Logs = nil
		for range copies {
			r.Logs = append(r.Logs, base...)
		}
		b.Run(fmt.Sprintf("logs%04d", len(r.Logs)), func(b *testing.B) {
			var buf bytes.Buffer
			b.ReportAllocs()
			for b.Loop() {
				buf.Reset()
				if err := r.EncodeRLP(&buf); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkFrameReceiptForStorageEncode(b *testing.B) {
	r := storageReceiptFixture()
	payer := r.ContractAddress
	frames := []FrameReceipt{{Status: 1, Logs: r.Logs}, {Status: 1, Logs: r.Logs}}
	f := &ReceiptForStorage{Type: FrameTxType, CumulativeGasUsed: r.CumulativeGasUsed, Payer: &payer, FrameReceipts: frames, GasUsed: r.GasUsed}
	var buf bytes.Buffer
	b.ReportAllocs()
	for b.Loop() {
		buf.Reset()
		if err := f.EncodeRLP(&buf); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReceiptForStorageDecode(b *testing.B) {
	for _, copies := range []int{1, 4, 16, 64} {
		r := storageReceiptFixture()
		base := r.Logs
		r.Logs = nil
		for range copies {
			r.Logs = append(r.Logs, base...)
		}
		enc, err := rlp.EncodeToBytes(r)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("logs%03d", len(r.Logs)), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var got ReceiptForStorage
				if err := rlp.DecodeBytes(enc, &got); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
