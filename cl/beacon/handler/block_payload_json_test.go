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

package handler

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/node/ethconfig"
)

type failingExecutionReader struct {
	*snapshot_format.MockBlockReader
}

func (failingExecutionReader) TransactionsAndWithdrawals(uint64, common.Hash) (*solid.TransactionsSSZ, *solid.ListSSZ[*cltypes.Withdrawal], error) {
	return nil, nil, errors.New("execution body unavailable")
}

func TestGetBeaconBlockPayloadTransactionsIsAnArray(t *testing.T) {
	db, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	cfg := handler.beaconChainCfg

	for _, version := range []clparams.StateVersion{clparams.BellatrixVersion, clparams.CapellaVersion, clparams.DenebVersion, clparams.ElectraVersion} {
		for _, tc := range []struct {
			name      string
			blockHash common.Hash
			txs       [][]byte
			elFails   bool
			want      []any
		}{
			{name: "zero block hash", elFails: true, want: []any{}},
			{name: "no transactions", blockHash: common.Hash{1}, want: []any{}},
			{name: "one transaction", blockHash: common.Hash{2}, txs: [][]byte{{1, 2}}, want: []any{"0x0102"}},
			{name: "retrieval error", blockHash: common.Hash{3}, elFails: true},
		} {
			t.Run(version.String()+"/"+tc.name, func(t *testing.T) {
				block := cltypes.NewSignedBeaconBlock(cfg, version)
				block.Block.Body.SyncAggregate = cltypes.NewSyncAggregateWithSize(int(cfg.SyncCommitteeSize) / 8)
				payload := block.Block.Body.ExecutionPayload
				payload.BlockHash = tc.blockHash
				payload.Extra = solid.NewExtraData()
				payload.Transactions = solid.NewTransactionsSSZFromTransactions(tc.txs)
				if version >= clparams.CapellaVersion {
					payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
				}
				root, err := block.Block.HashSSZ()
				require.NoError(t, err)

				tx, err := db.BeginRw(t.Context())
				require.NoError(t, err)
				defer tx.Rollback()
				require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false))
				require.NoError(t, tx.Commit())

				snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{}, cfg, datadir.New(t.TempDir()), log.Root())
				defer snapshots.Close()
				var el snapshot_format.ExecutionBlockReaderByNumber = &snapshot_format.MockBlockReader{Block: payload}
				if tc.elFails {
					el = failingExecutionReader{}
				}
				handler.blockReader = freezeblocks.NewBeaconSnapshotReader(snapshots, el, cfg)

				rec := httptest.NewRecorder()
				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/v2/beacon/blocks/0x%x", root), http.NoBody)
				handler.mux.ServeHTTP(rec, req)
				if tc.want == nil {
					require.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
					require.Contains(t, rec.Body.String(), "execution body unavailable")
					return
				}
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

				var body struct {
					Data struct {
						Message struct {
							Body struct {
								ExecutionPayload map[string]any `json:"execution_payload"`
							} `json:"body"`
						} `json:"message"`
					} `json:"data"`
				}
				require.NoError(t, json.NewDecoder(rec.Body).Decode(&body))
				require.Equal(t, tc.want, body.Data.Message.Body.ExecutionPayload["transactions"])
			})
		}
	}
}
