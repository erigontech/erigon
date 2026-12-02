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

package engineapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
)

type intakeStub struct {
	srv  *EngineServer
	root common.Hash
}

func (s *intakeStub) NewPayloadV4(ctx context.Context, payload *engine_types.ExecutionPayload,
	expectedBlobHashes []common.Hash, parentBeaconBlockRoot *common.Hash,
	executionRequests []hexutil.Bytes,
) (*engine_types.PayloadStatus, error) {
	txs, _, _, status := s.srv.decodePayloadTransactions(payload.Transactions, uint64(payload.GasLimit), false, false, nil)
	if status != nil {
		return status, nil
	}
	s.root = types.DeriveSha(types.BinaryTransactions(txs))
	return &engine_types.PayloadStatus{Status: engine_types.ValidStatus}, nil
}

// BenchmarkNewPayloadIntake measures the request bytes to the decoded transactions and the tx root.
func BenchmarkNewPayloadIntake(b *testing.B) {
	for _, c := range []struct {
		name  string
		numTx int
		sizes []int
	}{
		{"txs=300", 300, benchTxDataSizes},
		{"calldata=1MB", 1, []int{1 << 20}},
	} {
		req := string(makeBenchNewPayloadRequestSized(b, c.numTx, c.sizes))
		b.Run(c.name, func(b *testing.B) {
			stub := &intakeStub{srv: NewEngineServer(log.New(), preAmsterdamChainConfig(), &stubExecutionModule{}, nil, false, false, false, true, nil, nil, 0, 0)}
			srv := rpc.NewServer(50, false, false, true, log.New(), 0)
			if err := srv.RegisterName("engine", stub); err != nil {
				b.Fatal(err)
			}
			defer srv.Stop()
			b.ReportAllocs()
			b.SetBytes(int64(len(req)))
			for b.Loop() {
				r := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/", strings.NewReader(req))
				r.Header.Set("content-type", "application/json")
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, r)
				if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), string(engine_types.ValidStatus)) {
					b.Fatalf("status %d: %s", w.Code, w.Body.String())
				}
			}
		})
	}
}
