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
	"errors"
	"fmt"
	"math"
	"net/http"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
)

type headerResponse struct {
	Root      common.Hash                      `json:"root"`
	Canonical bool                             `json:"canonical"`
	Header    *cltypes.SignedBeaconBlockHeader `json:"header"`
}

func (a *ApiHandler) rootFromBlockId(tx kv.Tx, blockId *beaconhttp.SegmentID) (root common.Hash, err error) {
	switch {
	case blockId.Head():
		var statusCode int
		root, _, statusCode, err = a.getSelectedHead()
		if err != nil {
			return common.Hash{}, beaconhttp.NewEndpointError(statusCode, err)
		}
	case blockId.Finalized():
		root = a.forkchoiceStore.FinalizedCheckpoint().Root
	case blockId.Justified():
		root = a.forkchoiceStore.JustifiedCheckpoint().Root
	case blockId.Genesis():
		root, err = beacon_indicies.ReadCanonicalBlockRoot(tx, 0)
		if err != nil {
			return common.Hash{}, err
		}
		if root == (common.Hash{}) {
			return common.Hash{}, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("genesis block not found"))
		}
	case blockId.GetSlot() != nil:
		slot := *blockId.GetSlot()
		if slot > math.MaxUint32 {
			return common.Hash{}, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("block not found %d", slot))
		}
		root, err = beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		if err != nil {
			return common.Hash{}, err
		}
		if root == (common.Hash{}) {
			return common.Hash{}, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("block not found %d", slot))
		}
	case blockId.GetRoot() != nil:
		// first check if it exists
		root = *blockId.GetRoot()
	default:
		return common.Hash{}, beaconhttp.NewEndpointError(http.StatusInternalServerError, errors.New("cannot parse block id"))
	}
	return
}

func (a *ApiHandler) GetEthV1BeaconBlock(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()
	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockId, err := beaconhttp.BlockIdFromRequest(r)
	if err != nil {
		return nil, err
	}
	root, err := a.rootFromBlockId(tx, blockId)
	if err != nil {
		return nil, err
	}

	blk, isOptimistic, err := a.readBlockByRoot(ctx, tx, root)
	if err != nil {
		return nil, err
	}
	if blk == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("block not found %x", root))
	}
	// Check if the block is canonical
	var canonicalRoot common.Hash
	canonicalRoot, err = beacon_indicies.ReadCanonicalBlockRoot(tx, blk.Block.Slot)
	if err != nil {
		return nil, err
	}
	return newBeaconResponse(blk).
		WithFinalized(root == canonicalRoot && blk.Block.Slot <= a.forkchoiceStore.FinalizedSlot()).
		WithVersion(blk.Version()).WithOptimistic(isOptimistic), nil
}

func (a *ApiHandler) readBlockByRoot(ctx context.Context, tx kv.Tx, root common.Hash) (blk *cltypes.SignedBeaconBlock, optimistic bool, err error) {
	blk, err = a.blockReader.ReadBlockByRoot(ctx, tx, root)
	status, _ := a.forkchoiceStore.GetRecentExecutionPayloadStatusByRoot(root)
	unverified := status != execution_client.PayloadStatusValidated && errors.Is(err, snapshot_format.ErrExecutionBodyNotFound)
	blk, err = a.orLiveBlockByRoot(root, blk, err)
	return blk, unverified || a.forkchoiceStore.IsRootOptimistic(root), err
}

func (a *ApiHandler) orLiveBlockByRoot(root common.Hash, blk *cltypes.SignedBeaconBlock, readErr error) (*cltypes.SignedBeaconBlock, error) {
	if errors.Is(readErr, snapshot_format.ErrExecutionBodyNotFound) {
		live, err := a.readLiveBlockByRoot(root)
		if err == nil && live == nil {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, readErr)
		}
		return live, err
	}
	if readErr != nil || blk != nil {
		return blk, readErr
	}
	return a.readLiveBlockByRoot(root)
}

// orLiveBlockSlot returns nil for an unknown block. A block that fork choice just imported is above finality and is
// indexed shortly after. Finalized history without indices stays not found, since its finalized flag cannot be derived.
func (a *ApiHandler) orLiveBlockSlot(tx kv.Tx, root common.Hash) (*uint64, error) {
	slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
	if err != nil || slot != nil {
		return slot, err
	}
	header, ok := a.forkchoiceStore.GetHeader(root)
	if !ok || root == a.forkchoiceStore.FinalizedCheckpoint().Root || header.Slot <= a.forkchoiceStore.FinalizedSlot() {
		return nil, nil
	}
	return &header.Slot, nil
}

func canonicalSlotOf(tx kv.Tx, root common.Hash) (uint64, bool, error) {
	slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
	if err != nil || slot == nil {
		return 0, false, err
	}
	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, *slot)
	if err != nil {
		return 0, false, err
	}
	return *slot, canonicalRoot == root, nil
}

func (a *ApiHandler) readConsensusBlockByRoot(ctx context.Context, tx kv.Tx, root common.Hash) (blk *cltypes.SignedBeaconBlock, canonical, optimistic bool, err error) {
	slot, canonical, err := canonicalSlotOf(tx, root)
	if err != nil {
		return nil, false, false, err
	}
	if canonical {
		blk, err = a.blockReader.ReadBeaconBlockBodyBySlot(ctx, tx, slot)
		return blk, true, a.forkchoiceStore.IsRootOptimistic(root), err
	}
	blk, optimistic, err = a.readBlockByRoot(ctx, tx, root)
	return blk, false, optimistic, err
}

func (a *ApiHandler) readBlindedBlockByRoot(ctx context.Context, tx kv.Tx, root common.Hash) (blinded *cltypes.SignedBlindedBeaconBlock, canonical, optimistic bool, err error) {
	slot, canonical, err := canonicalSlotOf(tx, root)
	if err != nil {
		return nil, false, false, err
	}
	if canonical {
		blinded, err = a.blockReader.ReadBlindedBlockBySlot(ctx, tx, slot)
		return blinded, true, a.forkchoiceStore.IsRootOptimistic(root), err
	}
	blk, optimistic, err := a.readBlockByRoot(ctx, tx, root)
	if err != nil || blk == nil {
		return nil, false, false, err
	}
	blinded, err = blk.Blinded()
	return blinded, false, optimistic, err
}

func (a *ApiHandler) readLiveBlockByRoot(root common.Hash) (*cltypes.SignedBeaconBlock, error) {
	blk, _, ok := a.liveBlockAndHeader(root)
	if !ok {
		return nil, nil
	}
	blockRoot, err := blk.Block.HashSSZ()
	if err != nil {
		return nil, err
	}
	if blockRoot != root {
		return nil, nil
	}
	return blk, nil
}

func (a *ApiHandler) liveBlockAndHeader(root common.Hash) (*cltypes.SignedBeaconBlock, *cltypes.BeaconBlockHeader, bool) {
	header, ok := a.forkchoiceStore.GetHeader(root)
	if !ok || header == nil {
		return nil, nil, false
	}
	blk, ok := a.forkchoiceStore.GetBlock(root)
	if !ok || blk == nil || blk.Block == nil || blk.Block.Body == nil {
		return nil, nil, false
	}
	return blk, header, true
}

func (a *ApiHandler) GetEthV1BlindedBlock(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()
	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockId, err := beaconhttp.BlockIdFromRequest(r)
	if err != nil {
		return nil, err
	}
	root, err := a.rootFromBlockId(tx, blockId)
	if err != nil {
		return nil, err
	}
	blk, canonical, isOptimistic, err := a.readBlindedBlockByRoot(ctx, tx, root)
	if errors.Is(err, cltypes.ErrGloasCannotBlind) {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	if err != nil {
		return nil, err
	}
	if blk == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("block not found %x", root))
	}
	if blk.Version() >= clparams.BellatrixVersion {
		if err := blk.Block.Body.ExecutionPayload.SetPreMergeTransactionsRoot(); err != nil {
			return nil, err
		}
	}
	return newBeaconResponse(blk).
		WithFinalized(canonical && blk.Block.Slot <= a.forkchoiceStore.FinalizedSlot()).
		WithVersion(blk.Version()).WithOptimistic(isOptimistic), nil
}

func (a *ApiHandler) GetEthV1BeaconBlockAttestations(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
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
	blk, canonical, isOptimistic, err := a.readConsensusBlockByRoot(ctx, tx, root)
	if err != nil {
		return nil, err
	}
	if blk == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("block not found %x", root))
	}
	return newBeaconResponse(blk.Block.Body.Attestations).
		WithFinalized(canonical && blk.Block.Slot <= a.forkchoiceStore.FinalizedSlot()).
		WithVersion(blk.Version()).WithOptimistic(isOptimistic), nil
}

func (a *ApiHandler) GetEthV1BeaconBlockRoot(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()
	blockId, err := beaconhttp.BlockIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	if blockId.Head() {
		// Validators sign sync committee messages with this root, so it waits for the current slot's block like
		// attestation data does. The fork choice head computation publishes the selected head read below.
		if slot := a.ethClock.GetCurrentSlot(); a.importInProgress(slot) {
			a.waitForImportedHead(ctx, slot, &a.headRootWaitedSlot)
		} else {
			a.forkchoiceStore.TryGetHeadNode()
		}
	}
	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	root, err := a.rootFromBlockId(tx, blockId)
	if err != nil {
		return nil, err
	}
	// check if the root exist
	slot, err := a.orLiveBlockSlot(tx, root)
	if err != nil {
		return nil, err
	}
	if slot == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("block not found %x", root))
	}
	// Read after the lookups, so the status belongs to the block found and not to a root fork choice did not know yet.
	isOptimistic := a.forkchoiceStore.IsRootOptimistic(root)
	// Check if the block is canonical
	var canonicalRoot common.Hash
	canonicalRoot, err = beacon_indicies.ReadCanonicalBlockRoot(tx, *slot)
	if err != nil {
		return nil, err
	}
	return newBeaconResponse(struct {
		Root common.Hash `json:"root"`
	}{Root: root}).WithFinalized(canonicalRoot == root && *slot <= a.forkchoiceStore.FinalizedSlot()).WithOptimistic(isOptimistic), nil
}
