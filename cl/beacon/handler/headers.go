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
	canonicalRoots := make(map[uint64]common.Hash)
	canonicalRootAt := func(slot uint64) (common.Hash, error) {
		if root, ok := canonicalRoots[slot]; ok {
			return root, nil
		}
		root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		canonicalRoots[slot] = root
		return root, err
	}
	if a.enableMemoizedHeadState {
		if root, slot, ok := a.syncedData.SelectedHead(); ok {
			canonicalRoots[slot] = root
		}
	}
	var candidates []common.Hash
	switch {
	case queryParentHash != nil:
		// get all blocks with this parent
		blockRoots, err := beacon_indicies.ReadBlockRootsByParentRoot(tx, *queryParentHash)
		if err != nil {
			return nil, err
		}
		candidates = append(candidates, blockRoots...)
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
		root, slot, statusCode, err := a.getSelectedHead()
		if err != nil {
			return nil, beaconhttp.NewEndpointError(statusCode, err)
		}
		canonicalRoots[slot] = root
		candidates, err = blockRootsAtSlot(tx, root, slot)
		if err != nil {
			return nil, err
		}
	}
	// Now we assemble the response
	anyOptimistic := false
	allFinalized := true
	finalizedSlot := a.forkchoiceStore.FinalizedSlot()
	headers := make([]*headerResponse, 0, len(candidates))
	for _, root := range candidates {
		signedHeader, _, err := a.readHeaderByRoot(ctx, tx, root)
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
	if err != nil || first == (common.Hash{}) {
		return roots, err
	}
	roots = slices.DeleteFunc(roots, func(root common.Hash) bool { return root == first })
	return append([]common.Hash{first}, roots...), nil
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
	root, err := a.rootFromBlockId(tx, blockId)
	if err != nil {
		return nil, err
	}

	signedHeader, live, err := a.readHeaderByRoot(ctx, tx, root)
	if err != nil {
		return nil, err
	}

	if signedHeader == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("block not found %x", root))
	}
	var canonicalRoot common.Hash
	canonicalRoot, err = beacon_indicies.ReadCanonicalBlockRoot(tx, signedHeader.Header.Slot)
	if err != nil {
		return nil, err
	}
	canonical := blockId.Head() || canonicalRoot == root
	if live && !canonical && a.enableMemoizedHeadState {
		if selectedRoot, _, ok := a.syncedData.SelectedHead(); ok {
			canonical = selectedRoot == root || a.forkchoiceStore.Ancestor(selectedRoot, signedHeader.Header.Slot).Root == root
		}
	}

	return newBeaconResponse(&headerResponse{
		Root:      root,
		Canonical: canonical,
		Header:    signedHeader,
	}).WithFinalized(canonical && signedHeader.Header.Slot <= a.forkchoiceStore.FinalizedSlot()).
		WithOptimistic(a.forkchoiceStore.IsRootOptimistic(root)), nil
}

func (a *ApiHandler) readHeaderByRoot(ctx context.Context, tx kv.Tx, root common.Hash) (*cltypes.SignedBeaconBlockHeader, bool, error) {
	signedHeader, err := a.blockReader.ReadHeaderByRoot(ctx, tx, root)
	if err != nil || signedHeader != nil {
		return signedHeader, false, err
	}
	blk, header, ok := a.liveBlockAndHeader(root)
	if !ok {
		return nil, false, nil
	}
	headerRoot, err := header.HashSSZ()
	if err != nil {
		return nil, false, err
	}
	if headerRoot != root {
		return nil, false, nil
	}
	return &cltypes.SignedBeaconBlockHeader{Header: header.Copy(), Signature: blk.Signature}, true, nil
}
