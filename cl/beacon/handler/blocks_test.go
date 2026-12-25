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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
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

type missingExecutionBodyReader struct {
	freezeblocks.BeaconSnapshotReader
}

func (missingExecutionBodyReader) ReadBlockByRoot(context.Context, kv.Tx, common.Hash) (*cltypes.SignedBeaconBlock, error) {
	return nil, fmt.Errorf("read block: %w", snapshot_format.ErrExecutionBodyNotFound)
}

func (r missingExecutionBodyReader) ReadBeaconBlockBodyBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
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

type noFullReadReader struct {
	missingExecutionBodyReader
	t *testing.T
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

	handler.blockReader = noFullReadReader{missingExecutionBodyReader{handler.blockReader}, t}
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

	handler.blockReader = noFullReadReader{missingExecutionBodyReader{handler.blockReader}, t}
	got := get(t, handler, path)
	require.Equal(t, http.StatusOK, got.Code, got.Body.String())
	require.JSONEq(t, want.Body.String(), got.Body.String())
}

func TestNonCanonicalMissingExecutionBodyNotFound(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), false)
	handler.blockReader = missingExecutionBodyReader{handler.blockReader}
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
			require.Contains(t, got.Body.String(), "block not found")
		})
	}
}

func TestNonCanonicalMissingExecutionBodyUsesImportedBlock(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), false)
	handler.blockReader = missingExecutionBodyReader{handler.blockReader}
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
			got := get(t, handler, path)
			require.Equal(t, http.StatusOK, got.Code, got.Body.String())
			require.Contains(t, got.Body.String(), tc.want)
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
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteHeaderSlot(tx, root, block.Block.Slot)
	}))

	for _, endpoint := range []string{
		"/eth/v2/beacon/blocks/0x%x",
		"/eth/v1/beacon/blocks/0x%x/attestations",
		"/eth/v1/beacon/blinded_blocks/0x%x",
		"/eth/v1/beacon/blobs/0x%x",
	} {
		path := fmt.Sprintf(endpoint, root)
		t.Run(path, func(t *testing.T) {
			got := get(t, handler, path)
			require.Equal(t, http.StatusOK, got.Code, got.Body.String())
			require.Contains(t, got.Body.String(), `"finalized":false`)
		})
	}
}

func TestGetBeaconBlockByRootMissingExecutionBody(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	handler.blockReader = missingExecutionBodyReader{handler.blockReader}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v2/beacon/blocks/"+common.Hash{0x42}.Hex(), http.NoBody)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "block not found")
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
		"no execution body": missingExecutionBodyReader{handler.blockReader},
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
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/v2/beacon/blocks/0x%x", root), http.NoBody)

	go func() {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		response <- recorder
	}()

	<-reader.entered
	forkchoiceStore.IsRootOptimisticVal = true
	forkchoiceStore.Blocks[root] = block
	forkchoiceStore.Headers[root] = block.SignedBeaconBlockHeader().Header
	close(reader.release)
	recorder := <-response

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), `"execution_optimistic":true`)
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
		t.Run(testCase.name, func(t *testing.T) {
			for _, version := range []string{"v1", "v2"} {
				t.Run(version, func(t *testing.T) {
					request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/%s/beacon/blocks/0x%x", version, testCase.root), http.NoBody)
					recorder := httptest.NewRecorder()

					handler.ServeHTTP(recorder, request)

					require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
				})
			}
		})
	}
}
