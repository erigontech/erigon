// Copyright 2022 The Erigon Authors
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

package handlers

import (
	"errors"
	"math"
	"slices"
	"time"

	"github.com/libp2p/go-libp2p/core/network"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
)

const (
	MaxRequestsBlocks = 96
)

func (c *ConsensusHandlers) beaconBlocksByRangeHandler(s network.Stream) error {
	start := c.now()
	req := &cltypes.BeaconBlocksByRangeRequest{}
	if err := ssz_snappy.DecodeAndReadFixedSizeNoForkDigest(s, req, clparams.Phase0Version); err != nil {
		return replyInvalidRequestOnDecodeErr(s, err)
	}

	if req.StartSlot+req.Count < req.StartSlot {
		return ssz_snappy.EncodeAndWrite(s, &emptyString{}, InvalidRequestPrefix)
	}

	if req.StartSlot > c.ethClock.GetCurrentSlot() {
		return nil
	}

	limit, waited, err := c.startDBRequest(s, requestCost(req.Count, 1, MaxRequestsBlocks))
	if err != nil {
		return err
	}
	start = start.Add(waited)

	tx, err := c.indiciesDB.BeginRo(c.ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Serve only blocks in [start_slot, start_slot+count): empty slots are left out, not replaced by
	// later blocks. Search up to MAX_REQUEST_BLOCKS_DENEB slots and answer with at most
	// MaxRequestsBlocks blocks; the spec allows a response with fewer blocks than requested.
	endSlot := req.StartSlot + min(req.Count, c.beaconConfig.MaxRequestBlocksDeneb)
	encoder := ssz_snappy.NewEncoder(s)
	written := 0
	nextSlot := max(req.StartSlot, 1)
	blockNotHeld := false
	for slot := req.StartSlot; slot < endSlot && written < limit && !c.responseBudgetSpent(start, written); slot++ {
		block, frozen, err := c.beaconDB.ReadBlockBySlotWithCoverage(c.ctx, tx, slot)
		if err != nil {
			if errors.Is(err, snapshot_format.ErrExecutionBodyNotFound) {
				blockNotHeld = true
				break
			}
			if errors.Is(err, snapshotsync.ErrMissingWord) {
				continue // not proven empty, so nextSlot stays
			}
			return err
		}
		if block == nil {
			if frozen && slot == nextSlot {
				nextSlot++
			}
			continue
		}
		if slot > nextSlot {
			linked, err := c.isLastRootBefore(tx, block.Block.ParentRoot, nextSlot)
			if err != nil {
				return err
			}
			if !linked {
				blockNotHeld = true
				break
			}
		}

		if c.responseBudgetSpent(start, written) {
			break
		}
		if err := c.writeBlockChunk(s, start, encoder, block); err != nil {
			return err
		}
		written++
		nextSlot = slot + 1
	}

	if written > 0 || req.Count == 0 {
		return nil
	}
	code := byte(ResourceUnavailablePrefix)
	blocks, empty, err := c.readRangeOfHead(tx, nextSlot, endSlot)
	if err != nil {
		log.Debug("[Sentinel] beaconBlocksByRange: cannot read the range of the head", "start", nextSlot, "end", endSlot, "err", err)
		code = ServerErrorPrefix
	}
	if empty && !blockNotHeld && req.StartSlot > 0 {
		return nil
	}
	for _, block := range blocks {
		if written >= limit || c.responseBudgetSpent(start, written) {
			break
		}
		if err := c.writeBlockChunk(s, start, encoder, block); err != nil {
			return err
		}
		written++
	}
	if written > 0 {
		return nil
	}
	if err := c.renewChunkWriteDeadline(s, start); err != nil {
		return err
	}
	return ssz_snappy.EncodeAndWrite(s, &emptyString{}, code)
}

func (c *ConsensusHandlers) writeBlockChunk(s network.Stream, start time.Time, encoder *ssz_snappy.Encoder, block *cltypes.SignedBeaconBlock) error {
	forkDigest, err := c.ethClock.ComputeForkDigest(block.Block.Slot / c.beaconConfig.SlotsPerEpoch)
	if err != nil {
		return err
	}
	if err := c.writeChunkHeader(s, start, forkDigest); err != nil {
		return err
	}
	return encoder.Encode(block)
}

func (c *ConsensusHandlers) readRangeOfHead(tx kv.Tx, startSlot, endSlot uint64) (blocks []*cltypes.SignedBeaconBlock, empty bool, err error) {
	if startSlot >= endSlot {
		return nil, true, nil
	}
	head, headSlot, err := c.forkChoiceReader.GetHeadNode()
	if err != nil {
		return nil, false, err
	}
	if headSlot < startSlot {
		return nil, true, nil
	}
	root := c.forkChoiceReader.Ancestor(head.Root, endSlot-1).Root
	header, ok := c.forkChoiceReader.GetHeader(root)
	if !ok {
		empty, err = c.indexedRangeIsEmpty(tx, startSlot, endSlot)
		return nil, empty, err
	}
	if header.Slot < startSlot {
		return nil, true, nil
	}
	for header.Slot >= startSlot {
		if block, held := c.forkChoiceReader.GetBlock(root); held {
			blocks = append(blocks, block)
		} else {
			blocks = nil
		}
		if header.Slot == startSlot {
			break
		}
		root = header.ParentRoot
		if header, ok = c.forkChoiceReader.GetHeader(root); !ok {
			linked, err := c.isLastRootBefore(tx, root, startSlot)
			if err != nil || !linked {
				return nil, false, err
			}
			break
		}
	}
	slices.Reverse(blocks)
	return blocks, false, nil
}

func (c *ConsensusHandlers) indexedRangeIsEmpty(tx kv.Tx, startSlot, endSlot uint64) (bool, error) {
	var followingSlot uint64
	var followingRoot common.Hash
	if err := beacon_indicies.RangeBlockRoots(tx, startSlot, math.MaxUint64, func(slot uint64, root common.Hash) bool {
		followingSlot, followingRoot = slot, root
		return false
	}); err != nil || followingSlot < endSlot {
		return false, err
	}
	parentRoot, err := beacon_indicies.ReadParentBlockRoot(tx, followingRoot)
	if err != nil {
		return false, err
	}
	return c.isLastRootBefore(tx, parentRoot, startSlot)
}

func (c *ConsensusHandlers) isLastRootBefore(tx kv.Tx, blockRoot common.Hash, slot uint64) (bool, error) {
	if blockRoot == (common.Hash{}) {
		return false, nil
	}
	lastRoot, err := beacon_indicies.ReadLastCanonicalBlockRootBefore(tx, slot)
	if err != nil || lastRoot == blockRoot {
		return err == nil, err
	}
	for range min(slot, c.beaconConfig.MaxRequestBlocksDeneb) {
		slot--
		header, err := c.beaconDB.ReadFrozenHeaderBySlot(slot)
		if errors.Is(err, snapshotsync.ErrMissingWord) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if header != nil {
			root, err := header.Header.HashSSZ()
			return root == blockRoot, err
		}
		indexedRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		if err != nil || indexedRoot != (common.Hash{}) {
			return false, err
		}
	}
	return false, nil
}

func (c *ConsensusHandlers) beaconBlocksByRootHandler(s network.Stream) error {
	start := c.now()
	// BeaconBlocksByRoot v2 keeps the original request limit until Deneb activates.
	maxRoots := c.beaconConfig.MaxRequestBlocks
	if c.ethClock.GetCurrentEpoch() >= c.beaconConfig.DenebForkEpoch {
		maxRoots = c.beaconConfig.MaxRequestBlocksDeneb
	}
	var req solid.HashListSSZ = solid.NewHashList(int(maxRoots))
	if err := ssz_snappy.DecodeAndReadNoForkDigestMax(s, req, clparams.Phase0Version, maxRoots*length.Hash); err != nil {
		return replyInvalidRequestOnDecodeErr(s, err)
	}

	if req.Length() == 0 {
		return ssz_snappy.EncodeAndWrite(s, &emptyString{}, ResourceUnavailablePrefix)
	}

	// Cap the charge at the response limit so peers retain credit for the remaining roots.
	limit, waited, err := c.startDBRequest(s, requestCost(uint64(req.Length()), 1, MaxRequestsBlocks))
	if err != nil {
		return err
	}
	start = start.Add(waited)

	tx, err := c.indiciesDB.BeginRo(c.ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	encoder := ssz_snappy.NewEncoder(s)
	seen := make(map[common.Hash]struct{}, req.Length())
	// Only successfully written blocks count toward the response limit; missing or
	// duplicate roots must not prevent later known blocks from being served.
	written := 0
	for i := 0; i < req.Length() && written < limit && !c.responseBudgetSpent(start, written); i++ {
		blockRoot := req.Get(i)
		if _, ok := seen[blockRoot]; ok {
			continue
		}
		seen[blockRoot] = struct{}{}
		block, err := c.beaconDB.ReadBlockByRoot(c.ctx, tx, blockRoot)
		if errors.Is(err, snapshot_format.ErrExecutionBodyNotFound) || errors.Is(err, snapshotsync.ErrMissingWord) {
			block, err = nil, nil
		}
		if err != nil {
			return err
		}
		// If the block is not in the database, check the fork choice store.
		// Recently received blocks (e.g. via gossip) may not have been persisted yet.
		if block == nil && c.forkChoiceReader != nil {
			block, _ = c.forkChoiceReader.GetBlock(blockRoot)
		}
		if block == nil {
			log.Debug("[Sentinel] beaconBlocksByRoot: block not found", "root", blockRoot)
			continue
		}

		if c.responseBudgetSpent(start, written) {
			break
		}
		if err := c.writeBlockChunk(s, start, encoder, block); err != nil {
			return err
		}
		written++
	}

	return nil
}

type emptyString struct{}

func (e *emptyString) EncodeSSZ(xs []byte) ([]byte, error) {
	return append(xs, 0), nil
}

func (e *emptyString) EncodingSizeSSZ() int {
	return 1
}
