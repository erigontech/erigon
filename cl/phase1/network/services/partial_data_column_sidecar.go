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

package services

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

// maxPartialHeaders caps the validated Fulu headers kept for the cells that arrive after them.
const maxPartialHeaders = 64

var (
	verifyPartialDataColumnHeaderInclusionProof = das.VerifyPartialDataColumnHeaderInclusionProof
	verifyPartialCells                          = das.VerifyPartialCells
)

func (s *dataColumnSidecarService) ValidatePartial(ctx context.Context, columnIndex uint64, groupID *cltypes.PartialDataColumnGroupID, sidecar *cltypes.PartialDataColumnSidecar) error {
	cells, kzgCommitments, err := s.preparePartial(ctx, columnIndex, groupID, sidecar)
	if err != nil || len(cells) == 0 {
		return err
	}
	// [REJECT] The cell and proof data passes KZG verification.
	if err := verifyPartialCells(cells, kzgCommitments); err != nil {
		return fmt.Errorf("invalid kzg proofs for partial data column sidecar: %w", err)
	}
	return nil
}

func (s *dataColumnSidecarService) PreparePartial(ctx context.Context, columnIndex uint64, groupID *cltypes.PartialDataColumnGroupID, sidecar *cltypes.PartialDataColumnSidecar) ([]das.PartialCell, error) {
	cells, _, err := s.preparePartial(ctx, columnIndex, groupID, sidecar)
	return cells, err
}

// preparePartial applies every gossip rule except the KZG verification. It returns the cells left to verify and the
// commitments of their block. A Fulu message with only a header has no cells.
func (s *dataColumnSidecarService) preparePartial(ctx context.Context, columnIndex uint64, groupID *cltypes.PartialDataColumnGroupID, sidecar *cltypes.PartialDataColumnSidecar) ([]das.PartialCell, *solid.ListSSZ[*cltypes.KZGCommitment], error) {
	if s.syncDataManager.Syncing() {
		return nil, nil, ErrIgnore
	}
	isGloas := sidecar.Version() >= clparams.GloasVersion
	header := sidecar.GetHeader()
	numCells := utils.BitsOnCount(sidecar.CellsPresentBitmap.Bytes()) - 1 // without the length bit

	// [REJECT] The message contains at least one cell or, in Fulu, a header.
	if numCells == 0 && (isGloas || header == nil) {
		return nil, nil, errors.New("partial data column sidecar is empty")
	}
	// [REJECT] The cell count equals the number of set bits in the bitmap.
	if sidecar.PartialColumn.Len() != numCells {
		return nil, nil, fmt.Errorf("partial data column sidecar has %d cells but %d set bits", sidecar.PartialColumn.Len(), numCells)
	}
	// [REJECT] The proof count equals the number of set bits in the bitmap.
	if sidecar.KzgProofs.Len() != numCells {
		return nil, nil, fmt.Errorf("partial data column sidecar has %d proofs but %d set bits", sidecar.KzgProofs.Len(), numCells)
	}

	var kzgCommitments *solid.ListSSZ[*cltypes.KZGCommitment]
	var err error
	if isGloas {
		kzgCommitments, err = s.partialGloasCommitments(groupID, sidecar.Version())
	} else {
		kzgCommitments, err = s.partialFuluCommitments(ctx, groupID.BeaconBlockRoot, header, sidecar.Version())
	}
	if err != nil || numCells == 0 {
		return nil, nil, err
	}

	// [REJECT] The bitmap length equals the number of commitments.
	if sidecar.CellsPresentBitmap.Bits() != kzgCommitments.Len() {
		return nil, nil, fmt.Errorf("partial data column sidecar bitmap has %d bits for %d commitments", sidecar.CellsPresentBitmap.Bits(), kzgCommitments.Len())
	}
	cells := make([]das.PartialCell, numCells)
	for i, blob := range sidecar.CellsPresentBitmap.GetOnIndices() {
		cells[i] = das.PartialCell{
			Column: columnIndex,
			Blob:   blob,
			Cell:   sidecar.PartialColumn.Get(i),
			Proof:  sidecar.KzgProofs.Get(i),
		}
	}
	return cells, kzgCommitments, nil
}

// partialGloasCommitments returns the commitments of the group's block from its bid.
func (s *dataColumnSidecarService) partialGloasCommitments(groupID *cltypes.PartialDataColumnGroupID, version clparams.StateVersion) (*solid.ListSSZ[*cltypes.KZGCommitment], error) {
	blockRoot := groupID.BeaconBlockRoot
	// [IGNORE] The group ID's block has been seen.
	block, ok := s.importedBlock(blockRoot)
	if !ok {
		// [REJECT] The group ID's block passes validation.
		if s.forkChoice.FailedStateTransition(blockRoot) {
			return nil, fmt.Errorf("partial data column sidecar block %v failed validation", blockRoot)
		}
		return nil, ErrIgnore
	}
	// [REJECT] The group ID's slot matches the slot of the block.
	if groupID.Slot != block.Block.Slot {
		return nil, fmt.Errorf("partial data column group slot %d does not match block slot %d", groupID.Slot, block.Block.Slot)
	}
	if version != s.cfg.GetCurrentStateVersion(groupID.Slot/s.cfg.SlotsPerEpoch) {
		return nil, fmt.Errorf("%w: partial data column sidecar schema does not match slot", ErrIgnore)
	}
	bid := block.Block.Body.SignedExecutionPayloadBid
	if bid == nil || bid.Message == nil {
		return nil, errors.New("block does not have SignedExecutionPayloadBid")
	}
	return &bid.Message.BlobKzgCommitments, nil
}

// partialFuluCommitments returns the commitments of the block's validated header: the one in the message, or without
// one the one seen earlier on any subnet.
func (s *dataColumnSidecarService) partialFuluCommitments(ctx context.Context, blockRoot common.Hash, header *cltypes.PartialDataColumnHeader, version clparams.StateVersion) (*solid.ListSSZ[*cltypes.KZGCommitment], error) {
	validated, seen := s.partialHeaders.Get(blockRoot)
	known := validated
	if !seen {
		// [IGNORE] A valid corresponding header has been seen.
		if header == nil {
			return nil, ErrIgnore
		}
		known = header
	}
	if version != s.cfg.GetCurrentStateVersion(known.SignedBlockHeader.Header.Slot/s.cfg.SlotsPerEpoch) {
		return nil, fmt.Errorf("%w: partial data column sidecar schema does not match slot", ErrIgnore)
	}
	if !seen {
		if err := s.validatePartialHeader(ctx, blockRoot, header); err != nil {
			return nil, err
		}
		s.partialHeaders.Add(blockRoot, header)
		return header.KzgCommitments, nil
	}

	if header != nil {
		// [REJECT] The header equals the previously validated header of this block.
		same, err := equalPartialHeaders(validated, header)
		if err != nil {
			return nil, err
		}
		if !same {
			return nil, errors.New("partial data column header differs from the validated header of its block")
		}
	}
	// Only the rules that depend on the time and on finality can change for a validated header.
	validatedHeader := validated.SignedBlockHeader.Header
	finalizedCheckpoint, finalizedStartSlot, err := s.checkFuluHeaderSlot(validatedHeader.Slot)
	if err != nil {
		return nil, err
	}
	// The spec applies the ancestor rule to a header, but not to cells that arrive without one.
	if header != nil {
		if err := s.checkFinalizedAncestor(validatedHeader.ParentRoot, finalizedCheckpoint, finalizedStartSlot); err != nil {
			return nil, err
		}
	}
	return validated.KzgCommitments, nil
}

func equalPartialHeaders(a, b *cltypes.PartialDataColumnHeader) (bool, error) {
	encodedA, err := a.EncodeSSZ(nil)
	if err != nil {
		return false, err
	}
	encodedB, err := b.EncodeSSZ(nil)
	if err != nil {
		return false, err
	}
	return bytes.Equal(encodedA, encodedB), nil
}

func (s *dataColumnSidecarService) validatePartialHeader(ctx context.Context, groupRoot common.Hash, header *cltypes.PartialDataColumnHeader) error {
	blockHeader := header.SignedBlockHeader.Header
	// [REJECT] The header's block root matches the group ID.
	blockRoot, err := blockHeader.HashSSZ()
	if err != nil {
		return fmt.Errorf("failed to get block root: %w", err)
	}
	if blockRoot != groupRoot {
		return fmt.Errorf("partial data column header block root %v does not match group ID root %v", common.Hash(blockRoot), groupRoot)
	}
	// [REJECT] The header's commitments list is non-empty and respects the blob limit.
	epoch := blockHeader.Slot / s.cfg.SlotsPerEpoch
	if n, limit := header.KzgCommitments.Len(), s.cfg.GetBlobParameters(epoch).MaxBlobsPerBlock; n == 0 || uint64(n) > limit {
		return fmt.Errorf("partial data column header has %d commitments, want 1 to %d", n, limit)
	}
	parentSlot, err := s.validateFuluHeader(header.SignedBlockHeader)
	if err != nil {
		return err
	}
	// [REJECT] The inclusion proof is valid.
	if !verifyPartialDataColumnHeaderInclusionProof(header) {
		return errors.New("invalid inclusion proof for partial data column header")
	}
	return s.checkFuluProposer(ctx, blockRoot, blockHeader, parentSlot)
}
