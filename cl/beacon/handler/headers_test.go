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

package handler

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	antiquarytests "github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
)

type gatedBeaconHeaderReader struct {
	freezeblocks.BeaconSnapshotReader
	entered chan struct{}
	release chan struct{}
}

func (r *gatedBeaconHeaderReader) ReadHeaderByRoot(context.Context, kv.Tx, common.Hash) (*cltypes.SignedBeaconBlockHeader, error) {
	close(r.entered)
	<-r.release
	return nil, nil
}

type failingBeaconHeaderReader struct {
	freezeblocks.BeaconSnapshotReader
	err error
}

func (r *failingBeaconHeaderReader) ReadHeaderByRoot(context.Context, kv.Tx, common.Hash) (*cltypes.SignedBeaconBlockHeader, error) {
	return nil, r.err
}

func TestGetHeadersIncludesFinalized(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	blockRoot, err := blocks[0].Block.HashSSZ()
	require.NoError(t, err)
	canonicalOnlyBlockRoot, err := blocks[1].Block.HashSSZ()
	require.NoError(t, err)
	parentRoot := blocks[0].Block.ParentRoot
	canonicalOnlyParentRoot := blocks[1].Block.ParentRoot
	missingParentRoot := common.Hash{0xbe, 0xef}
	nonCanonicalBlock := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.Phase0Version)
	nonCanonicalBlock.Block.Slot = blocks[len(blocks)-1].Block.Slot + 1
	nonCanonicalBlock.Block.ParentRoot = parentRoot
	nonCanonicalBlock.Block.StateRoot = common.Hash{0xca, 0xfe}
	nonCanonicalRoot, err := nonCanonicalBlock.Block.HashSSZ()
	require.NoError(t, err)
	blockReader := handler.blockReader.(*antiquarytests.MockBlockReader)
	blockReader.U[nonCanonicalBlock.Block.Slot] = nonCanonicalBlock
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, nonCanonicalBlock, false))
	require.NoError(t, tx.Commit())

	type expectedHeader struct {
		root      common.Hash
		canonical bool
	}

	for _, tc := range []struct {
		name          string
		parentRoot    common.Hash
		finalizedSlot uint64
		finalized     bool
		expected      []expectedHeader
	}{
		{
			name:          "not finalized",
			parentRoot:    parentRoot,
			finalizedSlot: 0,
			finalized:     false,
			expected: []expectedHeader{
				{root: common.Hash(blockRoot), canonical: true},
				{root: common.Hash(nonCanonicalRoot), canonical: false},
			},
		},
		{
			name:          "finalized",
			parentRoot:    canonicalOnlyParentRoot,
			finalizedSlot: math.MaxUint64,
			finalized:     true,
			expected: []expectedHeader{
				{root: common.Hash(canonicalOnlyBlockRoot), canonical: true},
			},
		},
		{
			name:          "non canonical child keeps envelope not finalized",
			parentRoot:    parentRoot,
			finalizedSlot: math.MaxUint64,
			finalized:     false,
			expected: []expectedHeader{
				{root: common.Hash(blockRoot), canonical: true},
				{root: common.Hash(nonCanonicalRoot), canonical: false},
			},
		},
		{
			name:          "no matching headers",
			parentRoot:    missingParentRoot,
			finalizedSlot: math.MaxUint64,
			finalized:     false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcu.FinalizedSlotVal = tc.finalizedSlot
			server := httptest.NewServer(handler.mux)
			defer server.Close()

			req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/headers?parent_root=0x"+common.Bytes2Hex(tc.parentRoot[:]), nil)
			require.NoError(t, err)
			resp, err := server.Client().Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			require.Equal(t, http.StatusOK, resp.StatusCode)

			var body struct {
				Finalized           *bool `json:"finalized"`
				ExecutionOptimistic *bool `json:"execution_optimistic"`
				Data                []struct {
					Root      common.Hash `json:"root"`
					Canonical bool        `json:"canonical"`
				} `json:"data"`
			}
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
			require.NotNil(t, body.ExecutionOptimistic)
			require.NotNil(t, body.Finalized)
			require.Equal(t, tc.finalized, *body.Finalized)
			require.Len(t, body.Data, len(tc.expected))
			for i, expected := range tc.expected {
				require.Equal(t, expected.root, body.Data[i].Root)
				require.Equal(t, expected.canonical, body.Data[i].Canonical)
			}
		})
	}
}

func TestGetHeadersListsEveryBlockOfTheSlot(t *testing.T) {
	db, blocks, _, _, _, handler, _, syncData, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	head := blocks[len(blocks)-1]
	headRoot, err := head.Block.HashSSZ()
	require.NoError(t, err)
	missingBlockRowRoot, err := blocks[0].Block.HashSSZ()
	require.NoError(t, err)
	orphanSlot := head.Block.Slot + 1
	handler.enableMemoizedHeadState = true
	headManager := syncData.(*synced_data.SyncedDataManager)
	headManager.OnSelectedHead(headRoot, head.Block.Slot)

	blockReader := handler.blockReader.(*antiquarytests.MockBlockReader)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	writeFork := func(slot uint64) common.Hash {
		block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.Phase0Version)
		block.Block.Slot = slot
		block.Block.ParentRoot = head.Block.ParentRoot
		block.Block.StateRoot = common.Hash{0xca, 0xfe}
		blockReader.U[slot+1000] = block
		require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false))
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		return root
	}
	forkRoot, orphanRoot := writeFork(head.Block.Slot), writeFork(orphanSlot)
	require.NoError(t, tx.Delete(kv.BeaconBlocks, dbutils.BlockBodyKey(blocks[0].Block.Slot, missingBlockRowRoot)))
	require.NoError(t, tx.Commit())

	type expectedHeader struct {
		Root      common.Hash `json:"root"`
		Canonical bool        `json:"canonical"`
	}
	headAndFork := []expectedHeader{{Root: headRoot, Canonical: true}, {Root: forkRoot}}
	slotQuery := func(slot uint64) string { return "?slot=" + strconv.FormatUint(slot, 10) }
	headQuery := slotQuery(head.Block.Slot)
	parentQuery := "parent_root=0x" + common.Bytes2Hex(head.Block.ParentRoot[:])

	check := func(t *testing.T, query string, expected []expectedHeader) {
		recorder := get(t, handler, "/eth/v1/beacon/headers"+query)
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		var body struct {
			Data []expectedHeader `json:"data"`
		}
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
		require.Equal(t, expected, body.Data, "query %q", query)
	}

	for _, tc := range []struct {
		name     string
		query    string
		expected []expectedHeader
	}{
		{name: "slot with fork", query: headQuery, expected: headAndFork},
		{name: "slot with only a non canonical block", query: slotQuery(orphanSlot), expected: []expectedHeader{{Root: orphanRoot}}},
		{name: "empty slot", query: slotQuery(orphanSlot + 1), expected: []expectedHeader{}},
		{name: "canonical block without a block row", query: slotQuery(blocks[0].Block.Slot), expected: []expectedHeader{{Root: missingBlockRowRoot, Canonical: true}}},
		{name: "slot and parent root", query: headQuery + "&" + parentQuery, expected: headAndFork},
		{name: "parent root at another slot", query: slotQuery(orphanSlot) + "&" + parentQuery, expected: []expectedHeader{{Root: orphanRoot}}},
		{name: "unknown parent root", query: "?parent_root=0x" + strings.Repeat("be", 32), expected: []expectedHeader{}},
		{name: "head slot", expected: headAndFork},
	} {
		t.Run(tc.name, func(t *testing.T) { check(t, tc.query, tc.expected) })
	}

	t.Run("head slot without a memoized head", func(t *testing.T) {
		handler.enableMemoizedHeadState = false
		defer func() { handler.enableMemoizedHeadState = true }()
		fcu.HeadVal, fcu.HeadSlotVal = headRoot, head.Block.Slot
		check(t, "", headAndFork)
	})

	t.Run("head slot before database promotion", func(t *testing.T) {
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return beacon_indicies.MarkRootCanonical(tx, head.Block.Slot, forkRoot)
		}))
		check(t, "", headAndFork)
		check(t, headQuery, headAndFork)
		check(t, headQuery+"&"+parentQuery, headAndFork)
		check(t, "?"+parentQuery, append(headAndFork, expectedHeader{Root: orphanRoot}))

		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return beacon_indicies.TruncateCanonicalChain(tx, head.Block.Slot)
		}))
		check(t, "", headAndFork)
		check(t, headQuery, headAndFork)
		check(t, headQuery+"&"+parentQuery, headAndFork)
		check(t, "?"+parentQuery, append(headAndFork, expectedHeader{Root: orphanRoot}))
	})

	t.Run("head slot before block persistence", func(t *testing.T) {
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return tx.Delete(kv.BeaconBlocks, dbutils.BlockBodyKey(head.Block.Slot, headRoot))
		}))
		delete(blockReader.U, head.Block.Slot)
		fcu.Blocks[headRoot] = head
		fcu.Headers[headRoot] = head.SignedBeaconBlockHeader().Header
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return tx.Put(kv.ParentRootToBlockRoots, head.Block.ParentRoot[:], slices.Concat(forkRoot[:], orphanRoot[:]))
		}))
		check(t, "", headAndFork)
		check(t, headQuery, headAndFork)
		check(t, headQuery+"&"+parentQuery, headAndFork)
		check(t, "?"+parentQuery, append(headAndFork, expectedHeader{Root: orphanRoot}))
	})

	t.Run("selected head after the state head", func(t *testing.T) {
		headManager.OnSelectedHead(orphanRoot, orphanSlot)
		selected := []expectedHeader{{Root: orphanRoot, Canonical: true}}
		check(t, "", selected)
		check(t, slotQuery(orphanSlot), selected)

		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, head, true); err != nil {
				return err
			}
			return tx.Put(kv.ParentRootToBlockRoots, head.Block.ParentRoot[:], slices.Concat(headRoot[:], forkRoot[:], orphanRoot[:]))
		}))
		fcu.AncestorFn = func(root common.Hash, slot uint64) forkchoice.ForkChoiceNode {
			require.Equal(t, orphanRoot, root)
			if slot >= orphanSlot {
				return forkchoice.ForkChoiceNode{Root: orphanRoot}
			}
			return forkchoice.ForkChoiceNode{Root: head.Block.ParentRoot}
		}
		check(t, "?"+parentQuery, append(selected, expectedHeader{Root: headRoot}, expectedHeader{Root: forkRoot}))
		check(t, headQuery, []expectedHeader{{Root: forkRoot}, {Root: headRoot}})

		blockReader.U[head.Block.Slot] = head
		recorder := get(t, handler, "/eth/v1/beacon/headers/0x"+common.Bytes2Hex(headRoot[:]))
		var body struct {
			Data expectedHeader `json:"data"`
		}
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
		require.Equal(t, expectedHeader{Root: headRoot}, body.Data)

		recorder = get(t, handler, "/eth/v1/beacon/headers/"+strconv.FormatUint(head.Block.Slot, 10))
		require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
		recorder = get(t, handler, "/eth/v1/beacon/headers/"+strconv.FormatUint(orphanSlot, 10))
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
		require.Equal(t, selected[0], body.Data)
	})

	t.Run("no head state", func(t *testing.T) {
		handler.syncedData = synced_data.NewSyncedDataManager(handler.beaconChainCfg, true)
		check(t, "", []expectedHeader{})
		check(t, slotQuery(orphanSlot), []expectedHeader{{Root: orphanRoot}})
	})
}

func TestGetHeadersFinalizedBlockIsCanonical(t *testing.T) {
	db, blocks, _, _, _, handler, _, syncData, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	handler.enableMemoizedHeadState = true
	finalizedSlot := blocks[1].Block.Slot
	finalizedRoot, err := blocks[1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.FinalizedCheckpointVal.Root = finalizedRoot
	fcu.FinalizedSlotVal = finalizedSlot + 1

	check := func(t *testing.T, selected *cltypes.SignedBeaconBlock) {
		selectedRoot, err := selected.Block.HashSSZ()
		require.NoError(t, err)
		syncData.(*synced_data.SyncedDataManager).OnSelectedHead(selectedRoot, selected.Block.Slot)
		slot := strconv.FormatUint(finalizedSlot, 10)
		for _, query := range []string{"/" + slot, "/finalized", "/0x" + common.Bytes2Hex(finalizedRoot[:]), "?slot=" + slot} {
			recorder := get(t, handler, "/eth/v1/beacon/headers"+query)
			require.Equal(t, http.StatusOK, recorder.Code, "query %q: %s", query, recorder.Body)
			require.Contains(t, recorder.Body.String(), `"finalized":true`, "query %q", query)
			require.Contains(t, recorder.Body.String(), `"canonical":true`, "query %q", query)
		}
	}
	t.Run("selected head before the finalized block", func(t *testing.T) { check(t, blocks[0]) })
	t.Run("slot id looks up the canonical root once", func(t *testing.T) {
		calls := fcu.AncestorCalls.Load()
		recorder := get(t, handler, "/eth/v1/beacon/headers/"+strconv.FormatUint(finalizedSlot, 10))
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		require.EqualValues(t, 1, fcu.AncestorCalls.Load()-calls)
	})
	t.Run("no database row", func(t *testing.T) {
		fcu.AncestorFn = func(root common.Hash, slot uint64) forkchoice.ForkChoiceNode {
			if root == finalizedRoot && slot >= finalizedSlot {
				return forkchoice.ForkChoiceNode{Root: finalizedRoot}
			}
			return forkchoice.ForkChoiceNode{}
		}
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return beacon_indicies.TruncateCanonicalChain(tx, finalizedSlot)
		}))
		check(t, blocks[0])
		check(t, blocks[len(blocks)-1])
	})
}

func TestGetHeadersSelectedHeadAtOrBeforeFinalizedSlot(t *testing.T) {
	_, blocks, _, _, _, handler, _, syncData, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	selected, canonical := blocks[0], blocks[len(blocks)-1]
	selectedRoot, err := selected.Block.HashSSZ()
	require.NoError(t, err)
	canonicalRoot, err := canonical.Block.HashSSZ()
	require.NoError(t, err)
	fcu.FinalizedCheckpointVal.Root = selectedRoot
	syncData.(*synced_data.SyncedDataManager).OnSelectedHead(selectedRoot, selected.Block.Slot)

	slot := strconv.FormatUint(canonical.Block.Slot, 10)
	check := func(t *testing.T, finalizedSlot uint64) {
		fcu.FinalizedSlotVal = finalizedSlot
		require.Greater(t, canonical.Block.Slot, finalizedSlot)
		for _, query := range []string{"/" + slot, "/0x" + common.Bytes2Hex(canonicalRoot[:]), "?slot=" + slot} {
			t.Run(query, func(t *testing.T) {
				recorder := get(t, handler, "/eth/v1/beacon/headers"+query)
				require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
				require.Contains(t, recorder.Body.String(), `"root":"0x`+common.Bytes2Hex(canonicalRoot[:]))
				require.Contains(t, recorder.Body.String(), `"canonical":true`)
				require.Contains(t, recorder.Body.String(), `"finalized":false`)
			})
		}
	}
	for _, memoized := range []bool{true, false} {
		handler.enableMemoizedHeadState = memoized
		t.Run("memoized="+strconv.FormatBool(memoized), func(t *testing.T) {
			t.Run("at", func(t *testing.T) { check(t, selected.Block.Slot) })
			t.Run("before", func(t *testing.T) { check(t, selected.Block.Slot+1) })
		})
	}
}

func TestGetHeadHeaderIsCanonicalBeforeDatabasePromotion(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	head := blocks[len(blocks)-1]
	headRoot, err := head.Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = head.Block.Slot

	require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
		return beacon_indicies.TruncateCanonicalChain(tx, head.Block.Slot)
	}))

	server := httptest.NewServer(handler.mux)
	defer server.Close()
	req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/headers/head", nil)
	require.NoError(t, err)
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var body struct {
		Data headerResponse `json:"data"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Equal(t, common.Hash(headRoot), body.Data.Root)
	require.True(t, body.Data.Canonical)
}

func TestGetHeaderByRootUsesImportedBlockBeforePersistence(t *testing.T) {
	_, blocks, _, _, _, handler, _, syncData, forkchoiceStore, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot++
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	forkchoiceStore.Blocks[root] = block
	forkchoiceStore.Headers[root] = block.SignedBeaconBlockHeader().Header
	handler.enableMemoizedHeadState = true
	syncData.(*synced_data.SyncedDataManager).OnSelectedHead(root, block.Block.Slot)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/headers/0x"+common.Bytes2Hex(root[:]), http.NoBody)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var response struct {
		Data headerResponse `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	require.Equal(t, common.Hash(root), response.Data.Root)
	require.True(t, response.Data.Canonical)
	require.Equal(t, block.Block.Slot, response.Data.Header.Header.Slot)
}

func TestGetHeaderByRootKeepsLiveSideBranchNonCanonical(t *testing.T) {
	_, blocks, _, _, _, handler, _, syncData, forkchoiceStore, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot++
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	forkchoiceStore.Blocks[root] = block
	forkchoiceStore.Headers[root] = block.SignedBeaconBlockHeader().Header
	handler.enableMemoizedHeadState = true
	syncData.(*synced_data.SyncedDataManager).OnSelectedHead(common.Hash{0xaa}, block.Block.Slot+1)
	forkchoiceStore.Ancestors[block.Block.Slot] = forkchoice.ForkChoiceNode{Root: common.Hash{0xbb}}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/headers/0x"+common.Bytes2Hex(root[:]), http.NoBody)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var response struct {
		Data headerResponse `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	require.False(t, response.Data.Canonical)
}

func TestGetHeaderByRootRejectsUnavailableForkchoiceBlock(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot++
	unvalidatedRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	forkchoiceStore.Blocks[unvalidatedRoot] = block
	mismatchedRoot := common.Hash{0xff}
	forkchoiceStore.Blocks[mismatchedRoot] = block
	forkchoiceStore.Headers[mismatchedRoot] = block.SignedBeaconBlockHeader().Header
	headerOnlyRoot := common.Hash{0xdd}
	forkchoiceStore.Headers[headerOnlyRoot] = block.SignedBeaconBlockHeader().Header

	for _, testCase := range []struct {
		name string
		root common.Hash
	}{
		{name: "unknown", root: common.Hash{0xee}},
		{name: "unvalidated", root: unvalidatedRoot},
		{name: "mismatched", root: mismatchedRoot},
		{name: "header only", root: headerOnlyRoot},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/headers/0x"+common.Bytes2Hex(testCase.root[:]), http.NoBody)
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, request)

			require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
		})
	}
}

func TestGetHeaderByRootPreservesDatabaseReaderError(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot++
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	forkchoiceStore.Blocks[root] = block
	forkchoiceStore.Headers[root] = block.SignedBeaconBlockHeader().Header
	databaseErr := errors.New("header database unavailable")
	handler.blockReader = &failingBeaconHeaderReader{BeaconSnapshotReader: handler.blockReader, err: databaseErr}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/headers/0x"+common.Bytes2Hex(root[:]), http.NoBody)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusInternalServerError, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), databaseErr.Error())
}

func TestGetHeaderByRootSamplesOptimisticStatusAfterFallback(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	block := blocks[len(blocks)-1].Clone().(*cltypes.SignedBeaconBlock)
	block.Block.Slot++
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	reader := &gatedBeaconHeaderReader{
		BeaconSnapshotReader: handler.blockReader,
		entered:              make(chan struct{}),
		release:              make(chan struct{}),
	}
	handler.blockReader = reader
	response := make(chan *httptest.ResponseRecorder, 1)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/headers/0x"+common.Bytes2Hex(root[:]), http.NoBody)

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
