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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/ssz"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/node/ethconfig"
)

type beaconDataResponse struct {
	Version   string          `json:"version"`
	Finalized bool            `json:"finalized"`
	Data      json.RawMessage `json:"data"`
}

type failingExecutionReader struct {
	*snapshot_format.MockBlockReader
}

func (failingExecutionReader) TransactionsAndWithdrawals(uint64, common.Hash) (*solid.TransactionsSSZ, *solid.ListSSZ[*cltypes.Withdrawal], error) {
	return nil, nil, errors.New("execution body unavailable")
}

func newStoredBlock(t *testing.T, db kv.RwDB, cfg *clparams.BeaconChainConfig, version clparams.StateVersion, slot uint64, blockHash common.Hash, txs [][]byte) *cltypes.SignedBeaconBlock {
	block := cltypes.NewSignedBeaconBlock(cfg, version)
	block.Signature = common.Bytes96{byte(slot), 1}
	block.Block.Slot = slot
	block.Block.Body.SyncAggregate = cltypes.NewSyncAggregateWithSize(int(cfg.SyncCommitteeSize) / 8)
	payload := block.Block.Body.ExecutionPayload
	payload.BlockHash = blockHash
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(txs)
	if version >= clparams.CapellaVersion {
		payload.Withdrawals = cltypes.NewExecutionPayloadWithdrawals(version, cfg)
	}

	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
	require.NoError(t, tx.Commit())
	return block
}

func serveBeaconGet(t *testing.T, handler *ApiHandler, path, accept string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody)
	req.Header.Set("Accept", accept)
	rec := httptest.NewRecorder()
	require.NotPanics(t, func() { handler.ServeHTTP(rec, req) })
	return rec
}

func getBeaconData(t *testing.T, handler *ApiHandler, path, accept string, version clparams.StateVersion, into ssz.EncodableSSZ) (beaconDataResponse, []byte) {
	rec := serveBeaconGet(t, handler, path, accept)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, version.String(), rec.Header().Get("Eth-Consensus-Version"))
	require.Equal(t, accept, rec.Header().Get("Content-Type"))
	body := rec.Body.Bytes()
	var response beaconDataResponse
	if accept == "application/json" {
		require.NoError(t, json.Unmarshal(body, &response))
		require.Equal(t, version.String(), response.Version)
		require.NoError(t, json.Unmarshal(response.Data, into))
	} else {
		require.NoError(t, into.DecodeSSZ(body, int(version)))
	}
	return response, body
}

func requireHeaderRoot(t *testing.T, handler *ApiHandler, id string, block *cltypes.SignedBeaconBlock) common.Hash {
	fullRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	rec := serveBeaconGet(t, handler, "/eth/v1/beacon/headers/"+id, "application/json")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var response struct {
		Data struct {
			Root   common.Hash                     `json:"root"`
			Header cltypes.SignedBeaconBlockHeader `json:"header"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response))
	require.Equal(t, common.Hash(fullRoot), response.Data.Root)
	messageRoot, err := response.Data.Header.Header.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.Hash(fullRoot), common.Hash(messageRoot))
	return response.Data.Root
}

func checkBlindedResponse(t *testing.T, got *cltypes.SignedBlindedBeaconBlock, block *cltypes.SignedBeaconBlock, headerRoot, transactionsRoot common.Hash) {
	gotRoot, err := got.Block.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, block.Signature, got.Signature)
	assert.Equal(t, headerRoot, common.Hash(gotRoot), "blinded message root against /headers")
	header := got.Block.Body.ExecutionPayload
	assert.Equal(t, transactionsRoot, header.TransactionsRoot, "transactions_root")
	if block.Version() >= clparams.CapellaVersion {
		withdrawalsRoot, err := block.Block.Body.ExecutionPayload.Withdrawals.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, common.Hash(withdrawalsRoot), header.WithdrawalsRoot)
	}
}

func TestGetGenesisBlockFromSnapshot(t *testing.T) {
	db, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	minimal := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&minimal)
	emptyTransactionsRoot := common.HexToHash("0x7ffe241ea60187fdb0187bfa22de35d1f9bed7ab061d9401fd47e34a54fbede1")

	for _, preset := range []struct {
		name string
		cfg  *clparams.BeaconChainConfig
	}{
		{"mainnet", handler.beaconChainCfg},
		{"minimal", &minimal},
	} {
		for _, version := range []clparams.StateVersion{clparams.BellatrixVersion, clparams.CapellaVersion, clparams.DenebVersion, clparams.ElectraVersion, clparams.FuluVersion} {
			t.Run(preset.name+"/"+version.String(), func(t *testing.T) {
				cfg := preset.cfg
				genesis := newStoredBlock(t, db, cfg, version, 0, common.Hash{}, nil)
				preMerge := newStoredBlock(t, db, cfg, version, 1, common.Hash{}, nil)

				snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{}, cfg, datadir.New(t.TempDir()), log.Root())
				defer snapshots.Close()
				handler.blockReader = freezeblocks.NewBeaconSnapshotReader(snapshots, failingExecutionReader{}, cfg)

				for _, id := range []string{"genesis", "0"} {
					for _, format := range []struct{ name, accept string }{{"json", "application/json"}, {"ssz", "application/octet-stream"}} {
						t.Run("blinded/"+id+"/"+format.name, func(t *testing.T) {
							got := cltypes.NewSignedBlindedBeaconBlock(cfg, version)
							response, _ := getBeaconData(t, handler, "/eth/v1/beacon/blinded_blocks/"+id, format.accept, version, got)
							if format.name == "json" {
								require.True(t, response.Finalized)
							}
							checkBlindedResponse(t, got, genesis, requireHeaderRoot(t, handler, id, genesis), emptyTransactionsRoot)
						})
						t.Run("full/"+id+"/"+format.name, func(t *testing.T) {
							got := cltypes.NewSignedBeaconBlock(cfg, version)
							response, body := getBeaconData(t, handler, "/eth/v2/beacon/blocks/"+id, format.accept, version, got)
							if format.name == "json" {
								require.True(t, response.Finalized)
								want, err := json.Marshal(genesis)
								require.NoError(t, err)
								require.JSONEq(t, string(want), string(response.Data))
							} else {
								want, err := genesis.EncodeSSZ(nil)
								require.NoError(t, err)
								require.Equal(t, want, body)
							}
							gotRoot, err := got.Block.HashSSZ()
							require.NoError(t, err)
							require.Equal(t, requireHeaderRoot(t, handler, id, genesis), common.Hash(gotRoot))
						})
					}
				}

				for _, format := range []struct{ name, accept string }{{"json", "application/json"}, {"ssz", "application/octet-stream"}} {
					t.Run("blinded/pre-merge slot 1/"+format.name, func(t *testing.T) {
						got := cltypes.NewSignedBlindedBeaconBlock(cfg, version)
						getBeaconData(t, handler, "/eth/v1/beacon/blinded_blocks/1", format.accept, version, got)
						checkBlindedResponse(t, got, preMerge, requireHeaderRoot(t, handler, "1", preMerge), emptyTransactionsRoot)
					})
				}

				header, err := genesis.Block.Body.ExecutionPayload.PayloadHeader()
				require.NoError(t, err)
				require.Equal(t, common.Hash{}, header.TransactionsRoot)

				merged := newStoredBlock(t, db, cfg, version, 2, common.Hash{2}, [][]byte{{1, 2}})
				transactionsRoot, err := merged.Block.Body.ExecutionPayload.Transactions.HashSSZ()
				require.NoError(t, err)
				require.NotEqual(t, emptyTransactionsRoot, common.Hash(transactionsRoot))
				handler.blockReader = freezeblocks.NewBeaconSnapshotReader(snapshots, &snapshot_format.MockBlockReader{Block: merged.Block.Body.ExecutionPayload}, cfg)
				for _, format := range []struct{ name, accept string }{{"json", "application/json"}, {"ssz", "application/octet-stream"}} {
					t.Run("blinded/execution block hash/"+format.name, func(t *testing.T) {
						got := cltypes.NewSignedBlindedBeaconBlock(cfg, version)
						getBeaconData(t, handler, "/eth/v1/beacon/blinded_blocks/2", format.accept, version, got)
						checkBlindedResponse(t, got, merged, requireHeaderRoot(t, handler, "2", merged), transactionsRoot)
					})
				}

				handler.blockReader = freezeblocks.NewBeaconSnapshotReader(snapshots, failingExecutionReader{}, cfg)
				rec := serveBeaconGet(t, handler, "/eth/v1/beacon/blinded_blocks/2", "application/json")
				require.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
				require.Contains(t, rec.Body.String(), "execution body unavailable")
			})
		}
	}
}

func TestGetBlindedBlockOutsidePayloadForks(t *testing.T) {
	db, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	cfg := handler.beaconChainCfg
	snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{}, cfg, datadir.New(t.TempDir()), log.Root())
	defer snapshots.Close()
	handler.blockReader = freezeblocks.NewBeaconSnapshotReader(snapshots, failingExecutionReader{}, cfg)

	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.AltairVersion} {
		for _, format := range []struct{ name, accept string }{{"json", "application/json"}, {"ssz", "application/octet-stream"}} {
			t.Run(version.String()+"/"+format.name, func(t *testing.T) {
				block := newStoredBlock(t, db, cfg, version, 1, common.Hash{}, nil)
				got := cltypes.NewSignedBlindedBeaconBlock(cfg, version)
				getBeaconData(t, handler, "/eth/v1/beacon/blinded_blocks/1", format.accept, version, got)
				gotRoot, err := got.Block.HashSSZ()
				require.NoError(t, err)
				require.Equal(t, requireHeaderRoot(t, handler, "1", block), common.Hash(gotRoot))
				require.Equal(t, block.Signature, got.Signature)
			})
		}
	}

	t.Run("gloas", func(t *testing.T) {
		block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
		block.Block.Slot = 2
		tx, err := db.BeginRw(t.Context())
		require.NoError(t, err)
		defer tx.Rollback()
		require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
		require.NoError(t, tx.Commit())

		rec := serveBeaconGet(t, handler, "/eth/v1/beacon/blinded_blocks/2", "application/json")
		require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		require.Contains(t, rec.Body.String(), cltypes.ErrGloasCannotBlind.Error())
	})
}
