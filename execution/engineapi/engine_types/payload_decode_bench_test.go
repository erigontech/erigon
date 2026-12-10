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

package engine_types

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
)

func randBytes(rng *rand.Rand, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(rng.Uint32())
	}
	return b
}

// benchPayload is a mainnet-sized block (txs of 100..800 bytes) with an optional BAL.
func benchPayload(txs, balBytes int) *ExecutionPayload {
	rng := rand.New(rand.NewPCG(1, 2))
	p := &ExecutionPayload{
		LogsBloom:     randBytes(rng, 256),
		BlockNumber:   21_000_000,
		GasLimit:      36_000_000,
		GasUsed:       18_000_000,
		Timestamp:     1_700_000_000,
		ExtraData:     randBytes(rng, 16),
		BaseFeePerGas: (*hexutil.U256)(uint256.NewInt(7_000_000_000)),
		BlobGasUsed:   new(hexutil.Uint64),
		ExcessBlobGas: new(hexutil.Uint64),
		Transactions:  make([]hexutil.Bytes, txs),
	}
	for i := range p.Transactions {
		p.Transactions[i] = randBytes(rng, 100+rng.IntN(700))
	}
	for i := range 16 {
		p.Withdrawals = append(p.Withdrawals, &types.Withdrawal{Index: hexutil.Uint64(i), Validator: hexutil.Uint64(i * 7), Address: common.Address{byte(i)}, Amount: 12345})
	}
	if balBytes > 0 {
		bal := hexutil.Bytes(randBytes(rng, balBytes))
		p.BlockAccessList = &bal
	}
	return p
}

var payloadCases = []struct {
	name     string
	txs, bal int
}{
	{"mainnet", 250, 0},
	{"mainnetBAL", 250, 150_000},
	{"bigBAL", 50, 2_650_000},
}

func BenchmarkPayloadDecodeStd(b *testing.B) {
	for _, c := range payloadCases {
		in, err := json.Marshal(benchPayload(c.txs, c.bal))
		if err != nil {
			b.Fatal(err)
		}
		b.Run(c.name, func(b *testing.B) {
			b.SetBytes(int64(len(in)))
			for b.Loop() {
				var p ExecutionPayload
				if err := json.Unmarshal(in, &p); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkPayloadDecodeHexFloor hex-decodes the payload's byte fields only: no decoder can do less.
func BenchmarkPayloadDecodeHexFloor(b *testing.B) {
	for _, c := range payloadCases {
		p := benchPayload(c.txs, c.bal)
		var srcs [][]byte
		total := 0
		for _, tx := range p.Transactions {
			srcs = append(srcs, []byte(hex.EncodeToString(tx)))
		}
		if p.BlockAccessList != nil {
			srcs = append(srcs, []byte(hex.EncodeToString(*p.BlockAccessList)))
		}
		for _, s := range srcs {
			total += len(s)
		}
		b.Run(c.name, func(b *testing.B) {
			b.SetBytes(int64(total))
			for b.Loop() {
				for _, s := range srcs {
					dst := make([]byte, len(s)/2)
					if _, err := hex.Decode(dst, s); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

type benchEngine struct{}

func (benchEngine) NewPayloadV4(_ context.Context, p *ExecutionPayload, _ []common.Hash, _ *common.Hash, _ []hexutil.Bytes) (*PayloadStatus, error) {
	return &PayloadStatus{Status: ValidStatus, LatestValidHash: &p.BlockHash}, nil
}

// BenchmarkPayloadServeHTTP is the whole server path of one engine_newPayloadV4 call:
// body read, message parse, argument decode, call and response.
func BenchmarkPayloadServeHTTP(b *testing.B) {
	srv := rpc.NewServer(0, false, false, false, log.Root(), time.Hour)
	if err := srv.RegisterName("engine", benchEngine{}); err != nil {
		b.Fatal(err)
	}
	for _, c := range payloadCases {
		payload, err := json.Marshal(benchPayload(c.txs, c.bal))
		if err != nil {
			b.Fatal(err)
		}
		body := append([]byte(`{"jsonrpc":"2.0","id":1,"method":"engine_newPayloadV4","params":[`), payload...)
		body = append(body, `,[],"0x0000000000000000000000000000000000000000000000000000000000000000",[]]}`...)
		b.Run(c.name, func(b *testing.B) {
			b.SetBytes(int64(len(body)))
			for b.Loop() {
				req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, req)
				if w.Code != http.StatusOK || !bytes.Contains(w.Body.Bytes(), []byte("VALID")) {
					b.Fatal(w.Code, w.Body.String())
				}
			}
		})
	}
}
