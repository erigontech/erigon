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
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
)

type gatedBeaconBlockReader struct {
	freezeblocks.BeaconSnapshotReader
	entered chan struct{}
	release chan struct{}
}

func (r *gatedBeaconBlockReader) ReadBlockByRoot(context.Context, kv.Tx, common.Hash) (*cltypes.SignedBeaconBlock, error) {
	close(r.entered)
	<-r.release
	return nil, nil
}

type noFullReadReader struct {
	freezeblocks.BeaconSnapshotReader
	t *testing.T
}

func (r noFullReadReader) ReadBeaconBlockBodyBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	blinded, err := r.ReadBlindedBlockBySlot(ctx, tx, slot)
	if errors.Is(err, cltypes.ErrGloasCannotBlind) {
		return r.BeaconSnapshotReader.ReadBeaconBlockBodyBySlot(ctx, tx, slot)
	}
	if err != nil || blinded == nil {
		return nil, err
	}
	var withdrawals *solid.ListSSZ[*cltypes.Withdrawal]
	if blinded.Version() >= clparams.CapellaVersion {
		withdrawals = cltypes.NewExecutionPayloadWithdrawals(blinded.Version(), &clparams.MainnetBeaconConfig)
	}
	return blinded.Full(&solid.TransactionsSSZ{}, withdrawals), nil
}

func (r noFullReadReader) ReadBlockByRoot(_ context.Context, _ kv.Tx, root common.Hash) (*cltypes.SignedBeaconBlock, error) {
	r.t.Errorf("full block read for canonical root %x", root)
	return nil, snapshot_format.ErrExecutionBodyNotFound
}

func (r noFullReadReader) ReadBlockBySlot(_ context.Context, _ kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	r.t.Errorf("full block read for canonical slot %d", slot)
	return nil, snapshot_format.ErrExecutionBodyNotFound
}

func TestGetBlindedBlockMissingExecutionBody(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), false)
	block := blocks[len(blocks)-1].Block
	payload := block.Body.ExecutionPayload
	require.NotZero(t, payload.BlockHash)
	require.Positive(t, payload.Transactions.Len()+payload.Withdrawals.Len())
	root, err := block.HashSSZ()
	require.NoError(t, err)
	path := fmt.Sprintf("/eth/v1/beacon/blinded_blocks/0x%x", root)
	want := get(t, handler, path)
	require.Equal(t, http.StatusOK, want.Code, want.Body.String())

	handler.blockReader = noFullReadReader{handler.blockReader, t}
	got := get(t, handler, path)
	require.Equal(t, http.StatusOK, got.Code, got.Body.String())
	require.JSONEq(t, want.Body.String(), got.Body.String())
}

func TestGetBeaconBlockAttestationsMissingExecutionBody(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), false)
	root, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	path := fmt.Sprintf("/eth/v1/beacon/blocks/0x%x/attestations", root)
	want := get(t, handler, path)
	require.Equal(t, http.StatusOK, want.Code, want.Body.String())

	handler.blockReader = noFullReadReader{handler.blockReader, t}
	got := get(t, handler, path)
	require.Equal(t, http.StatusOK, got.Code, got.Body.String())
	require.JSONEq(t, want.Body.String(), got.Body.String())
}

func TestCanonicalBlockReportsOptimisticStatus(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), false)
	root, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)

	for _, endpoint := range []string{
		"/eth/v1/beacon/blocks/0x%x/attestations",
		"/eth/v1/beacon/blinded_blocks/0x%x",
		"/eth/v1/beacon/blobs/0x%x",
	} {
		path := fmt.Sprintf(endpoint, root)
		t.Run(path, func(t *testing.T) {
			for _, optimistic := range []bool{false, true} {
				forkchoiceStore.IsRootOptimisticVal = optimistic
				got := get(t, handler, path)
				require.Equal(t, http.StatusOK, got.Code, got.Body.String())
				require.Contains(t, got.Body.String(), fmt.Sprintf(`"execution_optimistic":%t`, optimistic))
			}
		})
	}
}

func TestNonCanonicalMissingExecutionBodyNotFound(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), false)
	handler.blockReader = executionBodyPrunedBlockReader{MockBlockReader: handler.blockReader.(*tests.MockBlockReader)}
	root := common.Hash{0x42}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteHeaderSlot(tx, root, blocks[len(blocks)-1].Block.Slot)
	}))

	for _, tc := range []struct{ method, endpoint string }{
		{http.MethodGet, "/eth/v1/beacon/blocks/0x%x/attestations"},
		{http.MethodGet, "/eth/v1/beacon/blinded_blocks/0x%x"},
		{http.MethodGet, "/eth/v1/beacon/blobs/0x%x"},
		{http.MethodPost, "/eth/v1/beacon/rewards/sync_committee/0x%x"},
	} {
		path := fmt.Sprintf(tc.endpoint, root)
		t.Run(path, func(t *testing.T) {
			got := httptest.NewRecorder()
			handler.mux.ServeHTTP(got, httptest.NewRequestWithContext(t.Context(), tc.method, path, http.NoBody))
			require.Equal(t, http.StatusNotFound, got.Code, got.Body.String())
			require.Contains(t, got.Body.String(), "execution body not found")
		})
	}
}

func TestNonCanonicalMissingExecutionBodyUsesImportedBlock(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), false)
	handler.blockReader = executionBodyPrunedBlockReader{MockBlockReader: handler.blockReader.(*tests.MockBlockReader)}
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot = blocks[len(blocks)-1].Block.Slot
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	forkchoiceStore.Blocks[root] = block
	forkchoiceStore.Headers[root] = block.SignedBeaconBlockHeader().Header
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteHeaderSlot(tx, root, block.Block.Slot)
	}))

	for _, tc := range []struct{ endpoint, want string }{
		{"/eth/v1/beacon/blocks/0x%x/attestations", `"data":[]`},
		{"/eth/v1/beacon/blinded_blocks/0x%x", fmt.Sprintf(`"slot":"%d"`, block.Block.Slot)},
		{"/eth/v1/beacon/blobs/0x%x", `"data":[]`},
	} {
		path := fmt.Sprintf(tc.endpoint, root)
		t.Run(path, func(t *testing.T) {
			for _, validated := range []bool{false, true} {
				forkchoiceStore.PayloadStatusByRootMap = nil
				if validated {
					forkchoiceStore.PayloadStatusByRootMap = map[common.Hash]execution_client.PayloadStatus{root: execution_client.PayloadStatusValidated}
				}
				got := get(t, handler, path)
				require.Equal(t, http.StatusOK, got.Code, got.Body.String())
				require.Contains(t, got.Body.String(), tc.want)
				require.Contains(t, got.Body.String(), fmt.Sprintf(`"execution_optimistic":%t`, !validated))
			}
		})
	}
}

func TestImportedBlockNotInBlockStore(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), false)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot++
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	forkchoiceStore.Blocks[root] = block
	forkchoiceStore.Headers[root] = block.SignedBeaconBlockHeader().Header
	forkchoiceStore.FinalizedSlotVal = block.Block.Slot

	for _, indexed := range []bool{false, true} {
		if indexed {
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				return beacon_indicies.WriteHeaderSlot(tx, root, block.Block.Slot)
			}))
		}
		for _, endpoint := range []string{
			"/eth/v2/beacon/blocks/0x%x",
			"/eth/v1/beacon/blocks/0x%x/attestations",
			"/eth/v1/beacon/blinded_blocks/0x%x",
			"/eth/v1/beacon/blobs/0x%x",
		} {
			path := fmt.Sprintf(endpoint, root)
			t.Run(fmt.Sprintf("indexed=%t%s", indexed, path), func(t *testing.T) {
				got := get(t, handler, path)
				require.Equal(t, http.StatusOK, got.Code, got.Body.String())
				require.Contains(t, got.Body.String(), `"finalized":false`)
			})
		}
	}
}

func TestBlockEndpointsServeAnImportedBlockBeforeItIsWritten(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	handler.beaconChainCfg.FuluForkEpoch = 1
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot = blocks[len(blocks)-1].Block.Slot + 1
	require.Equal(t, clparams.FuluVersion, handler.ethClock.StateVersionByEpoch(block.Block.Slot/handler.beaconChainCfg.SlotsPerEpoch))
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Blocks[root] = block
	fcu.Headers[root] = block.SignedBeaconBlockHeader().Header
	fcu.HeadVal, fcu.HeadSlotVal = root, block.Block.Slot
	fcu.BlockRewardsVal = map[common.Hash]*eth2.BlockRewardsCollector{root: {Attestations: 7}}
	require.NoError(t, handler.blobStoage.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{{
		Blob:                     cltypes.Blob{1},
		SignedBlockHeader:        block.SignedBeaconBlockHeader(),
		CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
	}}))
	columns := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), handler.beaconChainCfg, beaconevents.NewEventEmitter())
	require.NoError(t, columns.WriteColumnSidecars(t.Context(), root, 0, makeTestDataColumnSidecar(block.Block.Slot, 0)))
	handler.columnStorage = columns

	endpoints := []string{
		"/eth/v1/beacon/rewards/blocks/",
		"/eth/v1/beacon/blob_sidecars/",
		"/eth/v1/debug/beacon/data_column_sidecars/",
	}
	ids := []string{common.Hash(root).Hex(), "head"}
	read := func() map[string]string {
		bodies := map[string]string{}
		for _, endpoint := range endpoints {
			for _, id := range ids {
				got := get(t, handler, endpoint+id)
				require.Equal(t, http.StatusOK, got.Code, "%s%s: %s", endpoint, id, got.Body.String())
				bodies[endpoint+id] = got.Body.String()
			}
		}
		return bodies
	}

	before := read()
	for _, id := range ids {
		_, indices := decodeDataColumnSidecars(t, get(t, handler, "/eth/v1/debug/beacon/data_column_sidecars/"+id), clparams.FuluVersion)
		require.Equal(t, []uint64{0}, indices)
	}
	for _, endpoint := range endpoints {
		got := get(t, handler, endpoint+common.Hash{0x42}.Hex())
		require.Equal(t, http.StatusNotFound, got.Code, "%s: %s", endpoint, got.Body.String())
	}

	handler.blockReader.(*tests.MockBlockReader).U[block.Block.Slot] = block
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false)
	}))
	for path, body := range read() {
		require.JSONEq(t, body, before[path], path)
	}
}

func TestGetBeaconBlockByRootUsesImportedBlockBeforePersistence(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot++
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	forkchoiceStore.Blocks[root] = block
	forkchoiceStore.Headers[root] = block.SignedBeaconBlockHeader().Header

	for name, reader := range map[string]freezeblocks.BeaconSnapshotReader{
		"not persisted":     handler.blockReader,
		"no execution body": executionBodyPrunedBlockReader{MockBlockReader: handler.blockReader.(*tests.MockBlockReader)},
	} {
		handler.blockReader = reader
		for _, version := range []string{"v1", "v2"} {
			t.Run(name+"/"+version, func(t *testing.T) {
				request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/%s/beacon/blocks/0x%x", version, root), http.NoBody)
				recorder := httptest.NewRecorder()

				handler.ServeHTTP(recorder, request)

				require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
				require.Contains(t, recorder.Body.String(), fmt.Sprintf(`"slot":"%d"`, block.Block.Slot))
			})
		}
	}
}

func TestGetBeaconBlockByRootSamplesOptimisticStatusAfterFallback(t *testing.T) {
	for _, endpoint := range []string{
		"/eth/v2/beacon/blocks/0x%x",
		"/eth/v1/beacon/blocks/0x%x/attestations",
		"/eth/v1/beacon/blinded_blocks/0x%x",
		"/eth/v1/beacon/blobs/0x%x",
	} {
		t.Run(endpoint, func(t *testing.T) {
			_, blocks, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
			block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
			block.Block.Slot++
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			reader := &gatedBeaconBlockReader{
				BeaconSnapshotReader: handler.blockReader,
				entered:              make(chan struct{}),
				release:              make(chan struct{}),
			}
			handler.blockReader = reader
			response := make(chan *httptest.ResponseRecorder, 1)
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf(endpoint, root), http.NoBody)

			go func() {
				recorder := httptest.NewRecorder()
				handler.ServeHTTP(recorder, request)
				response <- recorder
			}()

			select {
			case <-reader.entered:
			case recorder := <-response:
				require.Fail(t, "answered without a block read", recorder.Body.String())
			}
			forkchoiceStore.IsRootOptimisticVal = true
			forkchoiceStore.Blocks[root] = block
			forkchoiceStore.Headers[root] = block.SignedBeaconBlockHeader().Header
			close(reader.release)
			recorder := <-response

			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			require.Contains(t, recorder.Body.String(), `"execution_optimistic":true`)
		})
	}
}

func TestGetBeaconBlockByRootKeepsPersistedBlockFastPath(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	block := blocks[len(blocks)-1]
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)

	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/%s/beacon/blocks/0x%x", version, root), http.NoBody)
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, request)

			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			require.Contains(t, recorder.Body.String(), fmt.Sprintf(`"slot":"%d"`, block.Block.Slot))
		})
	}
}

func TestGetBeaconBlockByRootRejectsUnvalidatedForkchoiceBlock(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot++
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	forkchoiceStore.Blocks[root] = block

	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/%s/beacon/blocks/0x%x", version, root), http.NoBody)
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, request)

			require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
		})
	}
}

func TestGetBeaconBlockByRootRejectsUnavailableForkchoiceBlock(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot++
	mismatchedRoot := common.Hash{0xff}
	forkchoiceStore.Blocks[mismatchedRoot] = block
	forkchoiceStore.Headers[mismatchedRoot] = block.SignedBeaconBlockHeader().Header
	headerOnlyRoot := common.Hash{0xdd}
	forkchoiceStore.Headers[headerOnlyRoot] = block.SignedBeaconBlockHeader().Header
	nilBlockRoot := common.Hash{0xcc}
	forkchoiceStore.Blocks[nilBlockRoot] = &cltypes.SignedBeaconBlock{}
	forkchoiceStore.Headers[nilBlockRoot] = block.SignedBeaconBlockHeader().Header
	nilBodyRoot := common.Hash{0xbb}
	nilBodyBlock := block.Clone().(*cltypes.SignedBeaconBlock)
	nilBodyBlock.Block.Body = nil
	forkchoiceStore.Blocks[nilBodyRoot] = nilBodyBlock
	forkchoiceStore.Headers[nilBodyRoot] = block.SignedBeaconBlockHeader().Header

	for name, source := range map[string]struct {
		reader  freezeblocks.BeaconSnapshotReader
		message string
	}{
		"not persisted":     {handler.blockReader, "block not found"},
		"no execution body": {executionBodyPrunedBlockReader{MockBlockReader: handler.blockReader.(*tests.MockBlockReader)}, "execution body not found"},
	} {
		handler.blockReader = source.reader
		for _, testCase := range []struct {
			name string
			root common.Hash
		}{
			{name: "unknown", root: common.Hash{0xee}},
			{name: "mismatched", root: mismatchedRoot},
			{name: "header only", root: headerOnlyRoot},
			{name: "nil block", root: nilBlockRoot},
			{name: "nil body", root: nilBodyRoot},
		} {
			t.Run(name+"/"+testCase.name, func(t *testing.T) {
				for _, version := range []string{"v1", "v2"} {
					t.Run(version, func(t *testing.T) {
						request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/%s/beacon/blocks/0x%x", version, testCase.root), http.NoBody)
						recorder := httptest.NewRecorder()

						handler.ServeHTTP(recorder, request)

						require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
						require.Contains(t, recorder.Body.String(), source.message)
					})
				}
			})
		}
	}
}

type failingBlockReader struct {
	*tests.MockBlockReader
}

func (failingBlockReader) ReadBlockByRoot(context.Context, kv.Tx, common.Hash) (*cltypes.SignedBeaconBlock, error) {
	return nil, errors.New("read block: disk failure")
}

func TestGetBeaconBlockByRootReportsReadFailure(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot++
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	forkchoiceStore.Blocks[root] = block
	forkchoiceStore.Headers[root] = block.SignedBeaconBlockHeader().Header
	handler.blockReader = failingBlockReader{MockBlockReader: handler.blockReader.(*tests.MockBlockReader)}

	for name, requested := range map[string]common.Hash{"fork choice copy": root, "no fork choice copy": {0xee}} {
		t.Run(name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/v2/beacon/blocks/0x%x", requested), http.NoBody)
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, request)

			require.Equal(t, http.StatusInternalServerError, recorder.Code, recorder.Body.String())
			require.Contains(t, recorder.Body.String(), "disk failure")
		})
	}
}

func TestGetBeaconBlockByRootOptimisticStatusWithoutExecutionBody(t *testing.T) {
	_, blocks, _, preState, _, handler, opPool, synced, _, params := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	encoded, err := preState.EncodeSSZ(nil)
	require.NoError(t, err)
	anchor := state.New(handler.beaconChainCfg)
	require.NoError(t, anchor.DecodeSSZ(encoded, int(clparams.BellatrixVersion)))
	next := 0
	for next == 0 || anchor.Slot()%handler.beaconChainCfg.SlotsPerEpoch != 0 {
		require.NoError(t, transition.TransitionState(anchor, blocks[next], nil, false))
		next++
	}
	block := blocks[next]
	require.NotEqual(t, common.Hash{}, block.Block.Body.ExecutionPayload.BlockHash)
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	handler.blockReader = executionBodyPrunedBlockReader{MockBlockReader: handler.blockReader.(*tests.MockBlockReader)}

	for _, testCase := range []struct {
		name       string
		withEngine bool
		newPayload bool
		noStatus   bool
		optimistic bool
	}{
		{name: "no engine", newPayload: true, optimistic: true},
		{name: "validated by the engine", withEngine: true, newPayload: true},
		{name: "imported without an engine verdict", withEngine: true, optimistic: true},
		{name: "imported after the engine gave no status", withEngine: true, noStatus: true, optimistic: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			var engine execution_client.ExecutionEngine
			if testCase.withEngine {
				mockEngine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
				if testCase.newPayload {
					mockEngine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusValidated, nil)
				}
				if testCase.noStatus {
					mockEngine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusNone, errors.New("engine failed"))
				}
				engine = mockEngine
			}
			anchorState, err := anchor.Copy()
			require.NoError(t, err)
			graph, err := fork_graph.NewForkGraphDisk(anchorState, synced, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
			require.NoError(t, err)
			store, err := forkchoice.NewForkChoiceStore(handler.ethClock, anchorState, engine, opPool, graph, beaconevents.NewEventEmitter(), synced.(*synced_data.SyncedDataManager), nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), params, false, nil)
			require.NoError(t, err)
			store.OnTick(utils.SecondsToMilliseconds(anchorState.GenesisTime() + block.Block.Slot*handler.beaconChainCfg.SecondsPerSlot))
			if testCase.noStatus {
				require.ErrorIs(t, store.OnBlock(t.Context(), block, true, true, false), forkchoice.ErrNewPayloadNoStatus)
			}
			require.NoError(t, store.OnBlock(t.Context(), block, testCase.newPayload, true, false))
			handler.forkchoiceStore = store
			handler.engine = engine
			for _, version := range []string{"v1", "v2"} {
				t.Run(version, func(t *testing.T) {
					request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/%s/beacon/blocks/0x%x", version, root), http.NoBody)
					recorder := httptest.NewRecorder()

					handler.ServeHTTP(recorder, request)

					require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
					require.Contains(t, recorder.Body.String(), fmt.Sprintf(`"execution_optimistic":%t`, testCase.optimistic))
				})
			}
		})
	}
}

func TestExpectedWithdrawalsNextBlockWithoutExecutionBody(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), true)
	handler.blockReader = executionBodyPrunedBlockReader{MockBlockReader: handler.blockReader.(*tests.MockBlockReader)}
	get := func() *httptest.ResponseRecorder {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/v1/builder/states/%d/expected_withdrawals", blocks[0].Block.Slot), http.NoBody)
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		return recorder
	}

	recorder := get()
	require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "execution body not found")

	root, err := blocks[1].Block.HashSSZ()
	require.NoError(t, err)
	forkchoiceStore.Headers[root] = blocks[1].SignedBeaconBlockHeader().Header
	forkchoiceStore.Blocks[root] = blocks[1]
	recorder = get()
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

type importOnHeaderReadBlockReader struct {
	freezeblocks.BeaconSnapshotReader
	importBlock func()
}

func (r *importOnHeaderReadBlockReader) ReadHeaderByRoot(context.Context, kv.Tx, common.Hash) (*cltypes.SignedBeaconBlockHeader, error) {
	r.importBlock()
	return nil, nil
}

func TestBlockRewardsReadsTheOptimisticStatusAfterTheBlockLookup(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot = blocks[len(blocks)-1].Block.Slot + 1
	header := block.SignedBeaconBlockHeader().Header
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	fcu.BlockRewardsVal = map[common.Hash]*eth2.BlockRewardsCollector{root: {}}
	// Fork choice reports a root it does not know as not optimistic.
	fcu.IsRootOptimisticFn = func(r common.Hash) bool { return fcu.Headers[r] != nil }
	handler.blockReader = &importOnHeaderReadBlockReader{
		BeaconSnapshotReader: handler.blockReader,
		importBlock:          func() { fcu.Blocks[root], fcu.Headers[root] = block, header },
	}

	got := get(t, handler, "/eth/v1/beacon/rewards/blocks/"+common.Hash(root).Hex())
	require.Equal(t, http.StatusOK, got.Code, got.Body.String())
	require.Contains(t, got.Body.String(), `"execution_optimistic":true`)
}

func TestBlockRewardsOfAFinalizedBlockThatWasNeverWrittenIsNotFound(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot = blocks[len(blocks)-1].Block.Slot + 1
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Blocks[root], fcu.Headers[root] = block, block.SignedBeaconBlockHeader().Header
	fcu.BlockRewardsVal = map[common.Hash]*eth2.BlockRewardsCollector{root: {}}
	fcu.FinalizedSlotVal = block.Block.Slot

	got := get(t, handler, "/eth/v1/beacon/rewards/blocks/"+common.Hash(root).Hex())
	require.Equal(t, http.StatusNotFound, got.Code, got.Body.String())
}

func TestStateByRootOfAHeadThatIsNotWrittenYet(t *testing.T) {
	db, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot = blocks[len(blocks)-1].Block.Slot + 1
	block.Block.StateRoot = common.Hash{0x5b}
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Blocks[root], fcu.Headers[root] = block, block.SignedBeaconBlockHeader().Header
	fcu.HeadVal, fcu.HeadSlotVal = root, block.Block.Slot
	fcu.StateAtBlockRootVal[root] = postState

	read := func(stateRoot common.Hash) (answers []string) {
		for _, endpoint := range []string{"root", "fork", "validators", "validators/0", "validator_balances"} {
			got := get(t, handler, "/eth/v1/beacon/states/"+stateRoot.Hex()+"/"+endpoint)
			answers = append(answers, fmt.Sprintf("%d %s %s", got.Code, endpoint, got.Body.String()))
		}
		return answers
	}

	before := read(block.Block.StateRoot)
	unknown := read(common.Hash{0x42})
	for _, answer := range unknown {
		require.True(t, strings.HasPrefix(answer, "404 "), answer)
	}

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false)
	}))
	after := read(block.Block.StateRoot)
	for _, answer := range after {
		require.True(t, strings.HasPrefix(answer, "200 "), answer)
	}
	require.Equal(t, after, before)
	require.Equal(t, unknown, read(common.Hash{0x42}))
}

func TestStateRootStaysServedAfterTheHeadMovesAway(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	imported := func(stateRoot common.Hash) common.Hash {
		block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
		block.Block.Slot = blocks[len(blocks)-1].Block.Slot + 1
		block.Block.StateRoot = stateRoot
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		fcu.Blocks[root], fcu.Headers[root] = block, block.SignedBeaconBlockHeader().Header
		fcu.HeadSlotVal = block.Block.Slot
		return root
	}
	stateRootA := common.Hash{0x5a}
	path := "/eth/v1/beacon/states/" + stateRootA.Hex() + "/root"

	fcu.HeadVal = imported(stateRootA)
	got := get(t, handler, path)
	require.Equal(t, http.StatusOK, got.Code, got.Body.String())

	fcu.HeadVal = imported(common.Hash{0x5b})
	got = get(t, handler, path)
	require.Equal(t, http.StatusOK, got.Code, got.Body.String())
}

func TestValidatorByPublicKeyMatchesByIndexInAStateAheadOfTheHead(t *testing.T) {
	db, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot = blocks[len(blocks)-1].Block.Slot + 1
	block.Block.StateRoot = common.Hash{0x5b}
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Blocks[root], fcu.Headers[root] = block, block.SignedBeaconBlockHeader().Header
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false)
	}))
	st, err := postState.Copy()
	require.NoError(t, err)
	index := st.ValidatorLength()
	pubkey := common.Bytes48{0x99, 0x42}
	validator := solid.NewValidator()
	validator.SetPublicKey(pubkey)
	require.NoError(t, st.AddValidator(validator, 32))
	fcu.StateAtBlockRootVal[root] = st

	base := "/eth/v1/beacon/states/" + block.Block.StateRoot.Hex()
	post := func(id string) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, base+"/validators", strings.NewReader(`{"ids":["`+id+`"]}`))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	read := func(id string) (answers []string) {
		for _, got := range []*httptest.ResponseRecorder{
			get(t, handler, base+"/validators/"+id),
			get(t, handler, base+"/validators?id="+id),
			post(id),
			get(t, handler, base+"/validator_balances?id="+id),
		} {
			answers = append(answers, fmt.Sprintf("%d %s", got.Code, got.Body.String()))
		}
		return answers
	}

	byIndex := read(strconv.Itoa(index))
	for _, answer := range byIndex {
		require.True(t, strings.HasPrefix(answer, "200 "), answer)
		require.Contains(t, answer, `"index":"`+strconv.Itoa(index)+`"`)
	}
	require.Equal(t, byIndex, read(common.Bytes48(pubkey).Hex()))

	unknown := read(common.Bytes48{0x77}.Hex())
	require.True(t, strings.HasPrefix(unknown[0], "404 "), unknown[0])
	for _, answer := range unknown[1:] {
		require.Contains(t, answer, `"data":[]`)
	}
}

func TestValidatorPublicKeyIsResolvedInTheRequestedStateWithOneLoad(t *testing.T) {
	db, blocks, _, _, postState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot = blocks[len(blocks)-1].Block.Slot + 1
	block.Block.StateRoot = common.Hash{0x5b}
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Blocks[root], fcu.Headers[root] = block, block.SignedBeaconBlockHeader().Header
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false)
	}))
	withValidators := func(pubkeys ...common.Bytes48) *state.CachingBeaconState {
		st, err := postState.Copy()
		require.NoError(t, err)
		for _, pubkey := range pubkeys {
			validator := solid.NewValidator()
			validator.SetPublicKey(pubkey)
			require.NoError(t, st.AddValidator(validator, 32))
		}
		return st
	}
	// The synced head is on another branch, where the key has the index of another validator of the requested state.
	pubkey, other, unknownToHead := common.Bytes48{0x99, 0x42}, common.Bytes48{0x99, 0x43}, common.Bytes48{0x99, 0x44}
	require.NoError(t, syncedData.(*synced_data.SyncedDataManager).OnHeadState(withValidators(pubkey)))
	requested := withValidators(other, pubkey, unknownToHead)
	loads := 0
	fcu.GetStateAtBlockRootFn = func(common.Hash) (*state.CachingBeaconState, error) {
		loads++
		return requested, nil
	}

	base := "/eth/v1/beacon/states/" + block.Block.StateRoot.Hex()
	post := func(path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, base+path, strings.NewReader(body)))
		return w
	}
	for key, index := range map[common.Bytes48]int{pubkey: requested.ValidatorLength() - 2, unknownToHead: requested.ValidatorLength() - 1} {
		id := key.Hex()
		for name, request := range map[string]func() *httptest.ResponseRecorder{
			"validator":               func() *httptest.ResponseRecorder { return get(t, handler, base+"/validators/"+id) },
			"validators":              func() *httptest.ResponseRecorder { return get(t, handler, base+"/validators?id="+id) },
			"validators POST":         func() *httptest.ResponseRecorder { return post("/validators", `{"ids":["`+id+`"]}`) },
			"validator_balances":      func() *httptest.ResponseRecorder { return get(t, handler, base+"/validator_balances?id="+id) },
			"validator_balances POST": func() *httptest.ResponseRecorder { return post("/validator_balances", `["`+id+`"]`) },
		} {
			t.Run(name, func(t *testing.T) {
				loads = 0
				got := request()
				require.Equal(t, http.StatusOK, got.Code, got.Body.String())
				require.Contains(t, got.Body.String(), `"index":"`+strconv.Itoa(index)+`"`)
				require.Equal(t, 1, loads)
			})
		}
	}
}

// Both answers need more than the block: the next canonical block, and a committee cache that is kept per period.
func TestSiblingThatIsNotIndexedHasNoWithdrawalsOrSyncCommittees(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	sibling := blocks[0].Clone().(*cltypes.SignedBeaconBlock)
	sibling.Block.Slot = blocks[0].Block.Slot
	sibling.Block.StateRoot = common.Hash{0x5b}
	root, err := sibling.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Blocks[root], fcu.Headers[root] = sibling, sibling.SignedBeaconBlockHeader().Header
	committees := [2]*solid.SyncCommittee{{}, {}}
	fcu.GetSyncCommitteesVal[handler.beaconChainCfg.SyncCommitteePeriod(sibling.Block.Slot)] = committees

	stateRoot := sibling.Block.StateRoot.Hex()
	for _, path := range []string{
		"/eth/v1/builder/states/" + stateRoot + "/expected_withdrawals",
		"/eth/v1/beacon/states/" + stateRoot + "/sync_committees",
	} {
		got := get(t, handler, path)
		require.Equal(t, http.StatusNotFound, got.Code, "%s: %s", path, got.Body.String())
	}
}

func TestValidatorPublicKeyIsResolvedInTheEmptySlotState(t *testing.T) {
	f := newEmptySlotFixture(t, clparams.Phase0Version, 8300)
	pubkey := common.Bytes48{0x99, 0x42}
	parent, err := f.parent.Copy()
	require.NoError(t, err)
	validator := solid.NewValidator()
	validator.SetPublicKey(pubkey)
	require.NoError(t, parent.AddValidator(validator, 32))
	f.fcu.GetStateAtBlockRootFn = func(common.Hash) (*state.CachingBeaconState, error) { return parent.Copy() }

	id := common.Bytes48(pubkey).Hex()
	for _, endpoint := range []string{"/validators/" + id, "/validators?id=" + id, "/validator_balances?id=" + id} {
		require.Contains(t, string(f.get(t, endpoint).Data), `"index":"`+strconv.Itoa(parent.ValidatorLength()-1)+`"`, endpoint)
	}
}

func TestValidatorPublicKeyIsResolvedForAHistoricalState(t *testing.T) {
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	slot := blocks[len(blocks)-1].Block.Slot
	lowest := slot + 1
	fcu.LowestAvailableSlotVal = &lowest
	pubkey := postState.ValidatorSet().Get(1).PublicKey()

	id := common.Bytes48(pubkey).Hex()
	base := "/eth/v1/beacon/states/" + strconv.FormatUint(slot, 10)
	for _, path := range []string{"/validators/" + id, "/validators?id=" + id, "/validator_balances?id=" + id} {
		got := get(t, handler, base+path)
		require.Equal(t, http.StatusOK, got.Code, "%s: %s", path, got.Body.String())
		require.Contains(t, got.Body.String(), `"index":"1"`, path)
	}
}
