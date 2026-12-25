package das

import (
	"context"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	peerdasutils "github.com/erigontech/erigon/cl/das/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

// ImportColumnsFromBlobs builds the data column sidecars of a Fulu or Gloas block from an
// engine_getBlobsV2 response and stores the columns this node keeps. The response
// must hold every blob of the block, each with one proof per cell; otherwise nothing
// is stored. The cell proofs are not verified: the EL verified them when it admitted
// the blob transaction, and the Fulu p2p spec says to skip verification of blobs
// retrieved from the local EL. It returns the sidecars to publish: those on the subnets
// this node subscribes to. A non-nil claim is called before the write with the stored
// columns that are also in the publication set; the caller publishes them afterwards. A failed
// write still triggers a recovery check. With a claim, the method also returns the publication set with the write error.
func (d *peerdas) ImportColumnsFromBlobs(ctx context.Context, block *cltypes.SignedBeaconBlock, blobs [][]byte, cellProofs [][][]byte, claim func([]*cltypes.DataColumnSidecar)) ([]*cltypes.DataColumnSidecar, error) {
	commitments := block.GetBlobKzgCommitments()
	if commitments == nil {
		return nil, errors.New("block has no blob kzg commitments")
	}
	cellsAndProofs, err := d.cellsOfBlobs(commitments.Len(), blobs, cellProofs)
	if err != nil {
		return nil, err
	}
	blockRoot, err := block.Block.HashSSZ()
	if err != nil {
		return nil, err
	}
	var sidecars []*cltypes.DataColumnSidecar
	if block.Version() >= clparams.GloasVersion {
		sidecars, err = peerdasutils.GetDataColumnSidecarsGloas(d.beaconConfig, block.Block.Slot, blockRoot, cellsAndProofs)
	} else {
		sidecars, err = fuluDataColumnSidecars(block, commitments, cellsAndProofs)
	}
	if err != nil {
		return nil, err
	}
	return d.storeColumnsFromBlobs(ctx, block.Block.Slot, blockRoot, sidecars, claim)
}

// ImportFuluColumnsFromBlobs is ImportColumnsFromBlobs without a claim for the Fulu block of a data column sidecar, which
// carries the block header, commitments and inclusion proof the other columns need.
func (d *peerdas) ImportFuluColumnsFromBlobs(ctx context.Context, column *cltypes.DataColumnSidecar, blobs [][]byte, cellProofs [][][]byte) ([]*cltypes.DataColumnSidecar, error) {
	if column.Version() >= clparams.GloasVersion || column.SignedBlockHeader == nil || column.SignedBlockHeader.Header == nil || column.KzgCommitments == nil {
		return nil, errors.New("not a fulu data column sidecar")
	}
	cellsAndProofs, err := d.cellsOfBlobs(column.KzgCommitments.Len(), blobs, cellProofs)
	if err != nil {
		return nil, err
	}
	header := column.SignedBlockHeader.Header
	blockRoot, err := header.HashSSZ()
	if err != nil {
		return nil, err
	}
	sidecars, err := peerdasutils.GetDataColumnSidecars(column.SignedBlockHeader, column.KzgCommitments, column.KzgCommitmentsInclusionProof, cellsAndProofs)
	if err != nil {
		return nil, err
	}
	return d.storeColumnsFromBlobs(ctx, header.Slot, blockRoot, sidecars, nil)
}

func (d *peerdas) cellsOfBlobs(commitments int, blobs [][]byte, cellProofs [][][]byte) ([]peerdasutils.CellsAndKZGProofs, error) {
	if len(blobs) != commitments || len(cellProofs) != commitments {
		return nil, fmt.Errorf("incomplete blobs: got %d blobs and %d proof sets for %d commitments", len(blobs), len(cellProofs), commitments)
	}
	numberOfColumns := int(d.beaconConfig.NumberOfColumns)
	for i, blob := range blobs {
		if len(blob) != cltypes.BYTES_PER_BLOB || len(cellProofs[i]) != numberOfColumns {
			return nil, fmt.Errorf("blob %d: got %d bytes and %d proofs", i, len(blob), len(cellProofs[i]))
		}
		for j, proof := range cellProofs[i] {
			if len(proof) != len(cltypes.KZGProof{}) {
				return nil, fmt.Errorf("blob %d: proof %d has %d bytes", i, j, len(proof))
			}
		}
	}
	cells, err := peerdasutils.ComputeBlobsCells(blobs)
	if err != nil {
		return nil, err
	}
	cellsAndProofs := make([]peerdasutils.CellsAndKZGProofs, len(blobs))
	for i := range blobs {
		cellsAndProofs[i] = peerdasutils.CellsAndKZGProofs{Blobs: cells[i], Proofs: make([]cltypes.KZGProof, numberOfColumns)}
		for j := range cellsAndProofs[i].Proofs {
			copy(cellsAndProofs[i].Proofs[j][:], cellProofs[i][j])
		}
	}
	return cellsAndProofs, nil
}

func (d *peerdas) storeColumnsFromBlobs(ctx context.Context, slot uint64, blockRoot common.Hash, sidecars []*cltypes.DataColumnSidecar, claim func([]*cltypes.DataColumnSidecar)) ([]*cltypes.DataColumnSidecar, error) {
	store := ColumnsToStore(d)
	stored := make([]*cltypes.DataColumnSidecar, 0, len(sidecars))
	for _, sidecar := range sidecars {
		if !store(sidecar.Index) {
			continue
		}
		stored = append(stored, sidecar)
	}
	var toPublish []*cltypes.DataColumnSidecar
	if claim != nil {
		toPublish = d.columnsToPublish(sidecars, stored)
		if len(toPublish) > 0 && len(stored) > 0 {
			claim(stored)
		}
	}
	_, writeErr := d.writeColumnSidecarsBatched(ctx, slot, blockRoot, stored)
	if err := d.TryScheduleRecover(slot, blockRoot); err != nil {
		log.Warn("[peerdas] failed to schedule blob recovery after EL import", "slot", slot, "blockRoot", blockRoot, "err", err)
	}
	if writeErr != nil && claim == nil {
		return nil, writeErr
	}
	if claim == nil {
		toPublish = d.columnsToPublish(sidecars, stored)
	}
	return toPublish, writeErr
}

// columnsToPublish returns the sidecars on the subnets this node subscribes to.
func (d *peerdas) columnsToPublish(sidecars, stored []*cltypes.DataColumnSidecar) []*cltypes.DataColumnSidecar {
	if d.caplinConfig.SubscribeAllTopics || d.IsArchivedMode() {
		return sidecars
	}
	if custody, err := d.state.GetMyCustodyColumns(); err != nil || len(custody) == 0 {
		return nil
	}
	return stored
}

func fuluDataColumnSidecars(block *cltypes.SignedBeaconBlock, commitments *solid.ListSSZ[*cltypes.KZGCommitment], cellsAndProofs []peerdasutils.CellsAndKZGProofs) ([]*cltypes.DataColumnSidecar, error) {
	inclusionProofRaw, err := block.Block.Body.KzgCommitmentsInclusionProof()
	if err != nil {
		return nil, err
	}
	inclusionProof := solid.NewHashVector(cltypes.KzgCommitmentsInclusionProofDepth)
	for i := range inclusionProofRaw {
		inclusionProof.Set(i, inclusionProofRaw[i])
	}
	return peerdasutils.GetDataColumnSidecars(block.SignedBeaconBlockHeader(), commitments, inclusionProof, cellsAndProofs)
}
