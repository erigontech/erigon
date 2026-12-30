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
	"fmt"
	"net/http"
	"slices"

	"github.com/go-chi/chi/v5"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
)

func (a *ApiHandler) getHeaders(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()

	querySlot, err := beaconhttp.Uint64FromQueryParams(r, "slot")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	queryParentHash, err := beaconhttp.HashFromQueryParams(r, "parent_root")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	finalizedSlot := a.forkchoiceStore.FinalizedSlot()
	selectedRoot, selectedSlot := a.memoizedSelectedHead()
	canonicalRoots := make(map[uint64]common.Hash)
	canonicalRootAt := func(slot uint64) (common.Hash, error) {
		if root, ok := canonicalRoots[slot]; ok {
			return root, nil
		}
		root, err := a.canonicalRootAt(tx, selectedRoot, selectedSlot, slot)
		canonicalRoots[slot] = root
		return root, err
	}
	var candidates []common.Hash
	switch {
	case queryParentHash != nil:
		// get all blocks with this parent
		blockRoots, err := beacon_indicies.ReadBlockRootsByParentRoot(tx, *queryParentHash)
		if err != nil {
			return nil, err
		}
		candidates = putFirst(blockRoots, selectedRoot)
	case querySlot != nil:
		canonicalRoot, err := canonicalRootAt(*querySlot)
		if err != nil {
			return nil, err
		}
		candidates, err = blockRootsAtSlot(tx, canonicalRoot, *querySlot)
		if err != nil {
			return nil, err
		}
	case a.syncedData.HeadSlot() != 0:
		if selectedRoot == (common.Hash{}) {
			var statusCode int
			selectedRoot, selectedSlot, statusCode, err = a.getSelectedHead()
			if err != nil {
				return nil, beaconhttp.NewEndpointError(statusCode, err)
			}
		}
		candidates, err = blockRootsAtSlot(tx, selectedRoot, selectedSlot)
		if err != nil {
			return nil, err
		}
	}
	// Now we assemble the response
	anyOptimistic := false
	allFinalized := true
	headers := make([]*headerResponse, 0, len(candidates))
	for _, root := range candidates {
		signedHeader, err := a.readHeaderByRoot(ctx, tx, root)
		if err != nil {
			return nil, err
		}
		if signedHeader == nil || (queryParentHash != nil && signedHeader.Header.ParentRoot != *queryParentHash) || (querySlot != nil && signedHeader.Header.Slot != *querySlot) {
			continue
		}

		canonicalRoot, err := canonicalRootAt(signedHeader.Header.Slot)
		if err != nil {
			return nil, err
		}
		finalized := canonicalRoot == root && signedHeader.Header.Slot <= finalizedSlot
		headers = append(headers, &headerResponse{
			Root:      root,
			Canonical: canonicalRoot == root,
			Header:    signedHeader,
		})
		anyOptimistic = anyOptimistic || a.forkchoiceStore.IsRootOptimistic(root)
		allFinalized = allFinalized && finalized
	}
	return newBeaconResponse(headers).WithFinalized(len(headers) > 0 && allFinalized).WithOptimistic(anyOptimistic), nil
}

func blockRootsAtSlot(tx kv.Tx, first common.Hash, slot uint64) ([]common.Hash, error) {
	roots, err := beacon_indicies.ReadBlockRootsAtSlot(tx, slot)
	if err != nil {
		return nil, err
	}
	return putFirst(roots, first), nil
}

func putFirst(roots []common.Hash, first common.Hash) []common.Hash {
	if first == (common.Hash{}) {
		return roots
	}
	return slices.Insert(slices.DeleteFunc(roots, func(root common.Hash) bool { return root == first }), 0, first)
}

func (a *ApiHandler) getHeader(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()
	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	blockId, err := beaconhttp.BlockIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	selectedRoot, selectedSlot := a.memoizedSelectedHead()
	slot := blockId.GetSlot()
	var root common.Hash
	if slot != nil {
		root, err = a.canonicalRootAt(tx, selectedRoot, selectedSlot, *slot)
	} else {
		root, err = a.rootFromBlockId(tx, blockId)
	}
	if err != nil {
		return nil, err
	}

	signedHeader, err := a.readHeaderByRoot(ctx, tx, root)
	if err != nil {
		return nil, err
	}

	if signedHeader == nil || (slot != nil && signedHeader.Header.Slot != *slot) {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("block not found %s", chi.URLParam(r, "block_id")))
	}
	canonicalRoot := root
	if slot == nil {
		canonicalRoot, err = a.canonicalRootAt(tx, selectedRoot, selectedSlot, signedHeader.Header.Slot)
		if err != nil {
			return nil, err
		}
	}
	canonical := blockId.Head() || canonicalRoot == root

	return newBeaconResponse(&headerResponse{
		Root:      root,
		Canonical: canonical,
		Header:    signedHeader,
	}).WithFinalized(canonical && signedHeader.Header.Slot <= a.forkchoiceStore.FinalizedSlot()).
		WithOptimistic(a.forkchoiceStore.IsRootOptimistic(root)), nil
}

func (a *ApiHandler) memoizedSelectedHead() (common.Hash, uint64) {
	if !a.enableMemoizedHeadState {
		return common.Hash{}, 0
	}
	root, slot, _ := a.syncedData.SelectedHead()
	return root, slot
}

func (a *ApiHandler) canonicalRootAt(tx kv.Tx, selectedRoot common.Hash, selectedSlot, slot uint64) (common.Hash, error) {
	finalizedSlot := a.forkchoiceStore.FinalizedSlot()
	if selectedSlot <= finalizedSlot {
		selectedRoot = common.Hash{}
	}
	descendant := selectedRoot
	if slot <= finalizedSlot {
		descendant = a.forkchoiceStore.FinalizedCheckpoint().Root
	} else if slot >= selectedSlot && selectedRoot != (common.Hash{}) {
		return selectedRoot, nil
	}
	if descendant != (common.Hash{}) {
		if root := a.forkchoiceStore.Ancestor(descendant, slot).Root; root != (common.Hash{}) {
			return root, nil
		}
	}
	return beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
}

func (a *ApiHandler) readHeaderByRoot(ctx context.Context, tx kv.Tx, root common.Hash) (*cltypes.SignedBeaconBlockHeader, error) {
	signedHeader, err := a.blockReader.ReadHeaderByRoot(ctx, tx, root)
	if err != nil || signedHeader != nil {
		return signedHeader, err
	}
	blk, header, ok := a.liveBlockAndHeader(root)
	if !ok {
		return nil, nil
	}
	headerRoot, err := header.HashSSZ()
	if err != nil {
		return nil, err
	}
	if headerRoot != root {
		return nil, nil
	}
	return &cltypes.SignedBeaconBlockHeader{Header: header.Copy(), Signature: blk.Signature}, nil
}
