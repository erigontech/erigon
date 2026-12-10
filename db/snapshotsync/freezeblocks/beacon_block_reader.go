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

package freezeblocks

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/execution/types"
)

var zstdReaderPool = sync.Pool{
	New: func() any {
		r, err := zstd.NewReader(nil)
		if err != nil {
			panic(err)
		}
		return r
	},
}

// getZstdReader returns a pooled decoder reading r. Release with putZstdReader.
func getZstdReader(r io.Reader) (*zstd.Decoder, error) {
	reader := zstdReaderPool.Get().(*zstd.Decoder)
	if err := reader.Reset(r); err != nil {
		putZstdReader(reader)
		return nil, err
	}
	return reader, nil
}

func putZstdReader(reader *zstd.Decoder) {
	// Reset fails only on a closed decoder, which can never be revived.
	if err := reader.Reset(nil); err != nil {
		return
	}
	zstdReaderPool.Put(reader)
}

type BeaconSnapshotReader interface {
	// ReadBlockBySlot reads the block at the given slot.
	// If the block is not present, it returns nil.
	ReadBlockBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error)
	ReadBlockByRoot(ctx context.Context, tx kv.Tx, blockRoot common.Hash) (*cltypes.SignedBeaconBlock, error)
	ReadHeaderByRoot(ctx context.Context, tx kv.Tx, blockRoot common.Hash) (*cltypes.SignedBeaconBlockHeader, error)
	// ReadBeaconBlockBodyBySlot reads a block without full execution payload data (no transactions/
	// withdrawals). Works for both pre- and post-GLOAS blocks. Use ReadBlockBySlot when full EL
	// data is needed.
	ReadBeaconBlockBodyBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error)
	// ReadBlindedBlockBySlot reads the canonical block at slot as stored, before it is promoted with empty
	// execution data, so hashing it yields the block's real roots. It returns nil if there is no block and an
	// error for a Gloas block, which is stored full.
	ReadBlindedBlockBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBlindedBeaconBlock, error)

	FrozenSlots() uint64
	// CacheBlockBody caches a recently produced block's execution body so it can
	// be returned immediately before the EL commits to its database.
	CacheBlockBody(blockNumber uint64, blockHash common.Hash, transactions [][]byte, withdrawals []*types.Withdrawal)
}

type beaconSnapshotReader struct {
	sn *CaplinSnapshots

	eth1Getter snapshot_format.ExecutionBlockReaderByNumber
	cfg        *clparams.BeaconChainConfig
}

func NewBeaconSnapshotReader(snapshots *CaplinSnapshots, eth1Getter snapshot_format.ExecutionBlockReaderByNumber, cfg *clparams.BeaconChainConfig) BeaconSnapshotReader {
	return &beaconSnapshotReader{sn: snapshots, eth1Getter: eth1Getter, cfg: cfg}
}

func (r *beaconSnapshotReader) FrozenSlots() uint64 {
	return r.sn.BlocksAvailable()
}

// BlocksAvailable returns the last frozen slot, and also 0 when there are no segments at all, so 0 alone does not
// mean that the genesis block is frozen.
func (r *beaconSnapshotReader) frozen(slot uint64) bool {
	available := r.sn.BlocksAvailable()
	return available > 0 && slot <= available
}

func (r *beaconSnapshotReader) CacheBlockBody(blockNumber uint64, blockHash common.Hash, transactions [][]byte, withdrawals []*types.Withdrawal) {
	if r.eth1Getter != nil {
		r.eth1Getter.CacheBody(blockNumber, blockHash, transactions, withdrawals)
	}
}

func (r *beaconSnapshotReader) ReadBlockBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	if r.eth1Getter == nil {
		return nil, nil
	}
	view := r.sn.View()
	defer view.Close()

	var buf []byte
	if !r.frozen(slot) {
		blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		if err != nil {
			return nil, err
		}
		if blockRoot == (common.Hash{}) {
			return nil, nil
		}
		buf, err = tx.GetOne(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, blockRoot))
		if err != nil {
			return nil, err
		}
	} else {
		seg, ok := view.BeaconBlocksSegment(slot)
		if !ok {
			return nil, nil
		}

		idxSlot := seg.Src().Index()

		if idxSlot == nil {
			return nil, nil
		}
		blockOffset, err := slotOffset(idxSlot, slot)
		if err != nil {
			return nil, err
		}

		gg := seg.Src().MakeGetter()
		gg.Reset(blockOffset)
		if !gg.HasNext() {
			return nil, nil
		}

		buf, _ = gg.Next(buf[:0])
	}
	if len(buf) == 0 {
		return nil, nil
	}

	// Decompress this thing
	reader, err := getZstdReader(bytes.NewReader(buf))
	if err != nil {
		return nil, err
	}
	defer putZstdReader(reader)

	// Use pooled readers to avoid allocations.
	return snapshot_format.ReadBlockFromSnapshot(reader, r.eth1Getter, r.cfg)
}

func (r *beaconSnapshotReader) ReadBeaconBlockBodyBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	return readStoredBlockBySlot(r, tx, slot, func(reader io.Reader) (*cltypes.SignedBeaconBlock, error) {
		return snapshot_format.ReadBeaconBlockBodyFromSnapshot(reader, r.cfg)
	})
}

func (r *beaconSnapshotReader) ReadBlindedBlockBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBlindedBeaconBlock, error) {
	return readStoredBlockBySlot(r, tx, slot, func(reader io.Reader) (*cltypes.SignedBlindedBeaconBlock, error) {
		return snapshot_format.ReadBlindedBlockFromSnapshot(reader, r.cfg)
	})
}

func readStoredBlockBySlot[T any](r *beaconSnapshotReader, tx kv.Tx, slot uint64, decode func(io.Reader) (*T, error)) (*T, error) {
	view := r.sn.View()
	defer view.Close()

	var buf []byte
	if !r.frozen(slot) {
		if tx == nil {
			return nil, fmt.Errorf("no mdbx transaction provided for slot %d", slot)
		}
		blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		if err != nil {
			return nil, err
		}
		if blockRoot == (common.Hash{}) {
			return nil, nil
		}
		buf, err = tx.GetOne(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, blockRoot))
		if err != nil {
			return nil, err
		}
	} else {
		seg, ok := view.BeaconBlocksSegment(slot)
		if !ok {
			return nil, nil
		}

		idxSlot := seg.Src().Index()

		if idxSlot == nil {
			return nil, nil
		}
		blockOffset, err := slotOffset(idxSlot, slot)
		if err != nil {
			return nil, err
		}

		gg := seg.Src().MakeGetter()
		gg.Reset(blockOffset)
		if !gg.HasNext() {
			return nil, nil
		}

		buf, _ = gg.Next(buf[:0])
	}
	if len(buf) == 0 {
		return nil, nil
	}

	// Decompress this thing
	reader, err := getZstdReader(bytes.NewReader(buf))
	if err != nil {
		return nil, err
	}
	defer putZstdReader(reader)

	// Use pooled readers to avoid allocations.
	return decode(reader)
}

func (r *beaconSnapshotReader) ReadBlockByRoot(ctx context.Context, tx kv.Tx, root common.Hash) (*cltypes.SignedBeaconBlock, error) {
	view := r.sn.View()
	defer view.Close()

	slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
	if err != nil {
		return nil, err
	}
	if slot == nil {
		return nil, nil
	}

	var buf []byte
	if !r.frozen(*slot) {
		buf, err = tx.GetOne(kv.BeaconBlocks, dbutils.BlockBodyKey(*slot, root))
		if err != nil {
			return nil, err
		}
	} else {
		// Find canonical block
		canonicalBlockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, *slot)
		if err != nil {
			return nil, err
		}
		// root non-canonical? BAD
		if canonicalBlockRoot != root {
			return nil, nil
		}

		seg, ok := view.BeaconBlocksSegment(*slot)
		if !ok {
			return nil, nil
		}

		idxSlot := seg.Src().Index()

		if idxSlot == nil {
			return nil, nil
		}
		blockOffset, err := slotOffset(idxSlot, *slot)
		if err != nil {
			return nil, err
		}

		gg := seg.Src().MakeGetter()
		gg.Reset(blockOffset)
		if !gg.HasNext() {
			return nil, nil
		}

		buf, _ = gg.Next(buf[:0])
	}

	if len(buf) == 0 {
		return nil, nil
	}
	// Decompress this thing
	reader, err := getZstdReader(bytes.NewReader(buf))
	if err != nil {
		return nil, err
	}
	defer putZstdReader(reader)

	// Use pooled readers to avoid allocations.
	return snapshot_format.ReadBlockFromSnapshot(reader, r.eth1Getter, r.cfg)
}

func (r *beaconSnapshotReader) ReadHeaderByRoot(ctx context.Context, tx kv.Tx, root common.Hash) (*cltypes.SignedBeaconBlockHeader, error) {
	view := r.sn.View()
	defer view.Close()

	slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
	if err != nil {
		return nil, err
	}
	if slot == nil {
		return nil, nil
	}

	if !r.frozen(*slot) {
		h, _, err := beacon_indicies.ReadSignedHeaderByBlockRoot(tx, root)
		return h, err
	}
	// Find canonical block
	canonicalBlockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, *slot)
	if err != nil {
		return nil, err
	}
	// root non-canonical? BAD
	if canonicalBlockRoot != root {
		return nil, nil
	}

	h, _, _, err := r.sn.ReadHeader(*slot, tx)
	return h, err
}

func slotOffset(idx *recsplit.Index, slot uint64) (uint64, error) {
	if slot < idx.BaseDataID() {
		return 0, fmt.Errorf("slot %d is before the base data id %d", slot, idx.BaseDataID())
	}
	if end := idx.BaseDataID() + idx.KeyCount(); slot >= end {
		return 0, fmt.Errorf("slot %d is at or after the index end %d", slot, end)
	}
	return idx.OrdinalLookup(slot - idx.BaseDataID()), nil
}
