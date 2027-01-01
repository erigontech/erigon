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
	"errors"
	"math"
	"sync"

	goethkzg "github.com/crate-crypto/go-eth-kzg"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	peerdasutils "github.com/erigontech/erigon/cl/das/utils"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto/kzg"
)

// partialVerifiers stubs the KZG and signature checks of a partial sidecar and records the calls.
type partialVerifiers struct {
	kzgErr     error
	kzgColumns []uint64
	blsCalls   int
}

func (t *dataColumnSidecarTestSuite) stubPartialVerifiers() *partialVerifiers {
	v := &partialVerifiers{}
	inclusionProof, kzgProofs := verifyPartialDataColumnHeaderInclusionProof, verifyPartialCells
	t.T().Cleanup(func() {
		verifyPartialDataColumnHeaderInclusionProof, verifyPartialCells = inclusionProof, kzgProofs
	})
	verifyPartialDataColumnHeaderInclusionProof = func(*cltypes.PartialDataColumnHeader) bool { return true }
	verifyPartialCells = func(cells []das.PartialCell, _ *solid.ListSSZ[*cltypes.KZGCommitment]) error {
		v.kzgColumns = append(v.kzgColumns, cells[0].Column)
		return v.kzgErr
	}
	blsVerify = func(_, _, _ []byte) (bool, error) {
		v.blsCalls++
		return true, nil
	}
	t.mockSyncedData.EXPECT().Syncing().Return(false).AnyTimes()
	t.mockSyncedData.EXPECT().ViewHeadState(gomock.Any()).Return(nil).AnyTimes()
	t.mockEthClock.EXPECT().GetCurrentSlot().Return(testSlot).AnyTimes()
	t.mockForkChoice.Headers[testParentRoot] = &cltypes.BeaconBlockHeader{Slot: testSlot - 1}
	return v
}

// createMockPartialSidecar returns a sidecar with the cell of a block's only blob.
func createMockPartialSidecar(version clparams.StateVersion) *cltypes.PartialDataColumnSidecar {
	sidecar := cltypes.NewPartialDataColumnSidecar(version)
	sidecar.CellsPresentBitmap = solid.BitlistFromBytes([]byte{0b11}, 1)
	sidecar.PartialColumn.Append(&cltypes.Cell{})
	sidecar.KzgProofs.Append(&cltypes.KZGProof{})
	return sidecar
}

func (t *dataColumnSidecarTestSuite) createMockPartialHeader(slot uint64) (*cltypes.PartialDataColumnHeader, *cltypes.PartialDataColumnGroupID) {
	header := cltypes.NewPartialDataColumnHeader()
	header.SignedBlockHeader.Header.Slot = slot
	header.SignedBlockHeader.Header.ParentRoot = testParentRoot
	header.SignedBlockHeader.Header.ProposerIndex = 1
	header.KzgCommitments.Append(&cltypes.KZGCommitment{1})
	root, err := header.SignedBlockHeader.Header.HashSSZ()
	t.Require().NoError(err)
	return header, &cltypes.PartialDataColumnGroupID{BeaconBlockRoot: root}
}

func (t *dataColumnSidecarTestSuite) TestValidatePartial_WhenSyncing_Ignores() {
	t.mockSyncedData.EXPECT().Syncing().Return(true)

	group := &cltypes.PartialDataColumnGroupID{BeaconBlockRoot: testBlockRoot, Slot: testSlot}
	err := t.dataColumnSidecarService.ValidatePartial(t.T().Context(), 0, group, createMockPartialSidecar(clparams.GloasVersion))

	t.ErrorIs(err, ErrIgnore)
}

func (t *dataColumnSidecarTestSuite) TestValidatePartial_Gloas() {
	verifiers := t.stubPartialVerifiers()
	t.activateGloas()
	failedRoot, unknownRoot, invalidPayloadRoot := common.Hash{0xfa}, common.Hash{0xaa}, common.Hash{0xee}
	t.importBlock(testBlockRoot, createMockGloasBlock(testSlot))
	t.mockForkChoice.InvalidBlocks = map[common.Hash]struct{}{failedRoot: {}, invalidPayloadRoot: {}}
	t.mockForkChoice.PayloadStatusByRootMap[invalidPayloadRoot] = execution_client.PayloadStatusInvalidated

	validate := func(root common.Hash, slot uint64) error {
		group := &cltypes.PartialDataColumnGroupID{BeaconBlockRoot: root, Slot: slot}
		return t.dataColumnSidecarService.ValidatePartial(t.T().Context(), 3, group, createMockPartialSidecar(clparams.GloasVersion))
	}

	t.ErrorIs(validate(unknownRoot, testSlot), ErrIgnore)
	t.ErrorIs(validate(invalidPayloadRoot, testSlot), ErrIgnore, "only the EL rejected the block")

	err := validate(failedRoot, testSlot)
	t.ErrorContains(err, "failed validation")
	t.NotErrorIs(err, ErrIgnore)

	err = validate(testBlockRoot, testSlot+1)
	t.ErrorContains(err, "does not match block slot")
	t.NotErrorIs(err, ErrIgnore)
	t.Empty(verifiers.kzgColumns)

	t.NoError(validate(testBlockRoot, testSlot))
	t.Equal([]uint64{3}, verifiers.kzgColumns)

	t.importBlock(invalidPayloadRoot, createMockGloasBlock(testSlot))
	t.NoError(validate(invalidPayloadRoot, testSlot), "an invalid payload does not make a Gloas block invalid")

	t.mockForkChoice.FinalizedCheckpointVal.Epoch = testEpoch
	t.NoError(validate(testBlockRoot, testSlot), "the slot is after the start of the finalized epoch")
	finalizedStartSlot := testEpoch * testSlotsPerEpoch
	t.importBlock(testBlockRoot, createMockGloasBlock(finalizedStartSlot))
	t.ErrorIs(validate(testBlockRoot, finalizedStartSlot), ErrIgnore)
	t.ErrorIs(validate(failedRoot, finalizedStartSlot), ErrIgnore)
	t.ErrorIs(validate(testBlockRoot, finalizedStartSlot-1), ErrIgnore, "finality is checked before the block's slot")

	empty := createMockPartialSidecar(clparams.GloasVersion)
	empty.CellsPresentBitmap = solid.BitlistFromBytes([]byte{0b10}, 1)
	group := &cltypes.PartialDataColumnGroupID{BeaconBlockRoot: testBlockRoot, Slot: finalizedStartSlot}
	err = t.dataColumnSidecarService.ValidatePartial(t.T().Context(), 3, group, empty)
	t.ErrorContains(err, "is empty")
	t.NotErrorIs(err, ErrIgnore)
}

func (t *dataColumnSidecarTestSuite) TestValidatePartial_IgnoresSchemaOfAnotherFork() {
	verifiers := t.stubPartialVerifiers()

	t.importBlock(testBlockRoot, createMockGloasBlock(testSlot))
	group := &cltypes.PartialDataColumnGroupID{BeaconBlockRoot: testBlockRoot, Slot: testSlot}
	t.ErrorIs(t.dataColumnSidecarService.ValidatePartial(t.T().Context(), 0, group, createMockPartialSidecar(clparams.GloasVersion)), ErrIgnore)

	t.activateGloas()
	header, fuluGroup := t.createMockPartialHeader(testSlot)
	sidecar := createMockPartialSidecar(clparams.FuluVersion)
	sidecar.Header.Append(header)
	t.ErrorIs(t.dataColumnSidecarService.ValidatePartial(t.T().Context(), 0, fuluGroup, sidecar), ErrIgnore)
	t.Empty(verifiers.kzgColumns)
}

func (t *dataColumnSidecarTestSuite) TestValidatePartial_FuluKeepsValidHeaderOfRejectedCells() {
	verifiers := t.stubPartialVerifiers()
	header, group := t.createMockPartialHeader(testSlot)
	cells := createMockPartialSidecar(clparams.FuluVersion)
	withHeader := createMockPartialSidecar(clparams.FuluVersion)
	withHeader.Header.Append(header)
	validate := func(column uint64, sidecar *cltypes.PartialDataColumnSidecar) error {
		return t.dataColumnSidecarService.ValidatePartial(t.T().Context(), column, group, sidecar)
	}

	t.ErrorIs(validate(0, cells), ErrIgnore)

	verifiers.kzgErr = errors.New("proof verification failed")
	err := validate(0, withHeader)
	t.ErrorContains(err, "invalid kzg proofs")
	t.NotErrorIs(err, ErrIgnore)

	verifiers.kzgErr = nil
	t.NoError(validate(1, cells))
	t.ErrorIs(validate(2, createMockPartialSidecar(clparams.ElectraVersion)), ErrIgnore, "the schema of another fork")
	t.Equal([]uint64{0, 1}, verifiers.kzgColumns)
}

func (t *dataColumnSidecarTestSuite) TestValidatePartial_FuluRepeatedHeader() {
	verifiers := t.stubPartialVerifiers()
	header, group := t.createMockPartialHeader(testSlot)
	encoded, err := header.EncodeSSZ(nil)
	t.Require().NoError(err)
	validate := func(change func(*cltypes.PartialDataColumnHeader)) error {
		decoded := cltypes.NewPartialDataColumnHeader()
		t.Require().NoError(decoded.DecodeSSZ(encoded, int(clparams.FuluVersion)))
		change(decoded)
		sidecar := cltypes.NewPartialDataColumnSidecar(clparams.FuluVersion)
		sidecar.Header.Append(decoded)
		return t.dataColumnSidecarService.ValidatePartial(t.T().Context(), 0, group, sidecar)
	}
	unchanged := func(*cltypes.PartialDataColumnHeader) {}

	t.NoError(validate(unchanged))
	t.NoError(validate(unchanged))
	t.Equal(1, verifiers.blsCalls)

	t.beaconConfig.GloasForkEpoch = testEpoch + 1
	for name, change := range map[string]func(*cltypes.PartialDataColumnHeader){
		"signature":            func(h *cltypes.PartialDataColumnHeader) { h.SignedBlockHeader.Signature[0] ^= 1 },
		"slot of another fork": func(h *cltypes.PartialDataColumnHeader) { h.SignedBlockHeader.Header.Slot += testSlotsPerEpoch },
	} {
		err = validate(change)
		t.ErrorContains(err, "differs from the validated header", name)
		t.NotErrorIs(err, ErrIgnore, name)
	}

	t.mockForkChoice.FinalizedCheckpointVal = solid.Checkpoint{Epoch: testEpoch - 1, Root: common.Hash{0xbb}}
	t.mockForkChoice.Ancestors[(testEpoch-1)*testSlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: testFinalizedRoot}
	err = validate(unchanged)
	t.ErrorContains(err, "finalized checkpoint is not an ancestor")
	t.NotErrorIs(err, ErrIgnore)
	t.Equal(1, verifiers.blsCalls)

	cells := createMockPartialSidecar(clparams.FuluVersion)
	t.NoError(t.dataColumnSidecarService.ValidatePartial(t.T().Context(), 0, group, cells), "the ancestor rule is only for headers")
}

func (t *dataColumnSidecarTestSuite) TestValidatePartial_FuluHeaderOnlyIgnoresBitmapLength() {
	t.stubPartialVerifiers()
	header, group := t.createMockPartialHeader(testSlot)
	sidecar := cltypes.NewPartialDataColumnSidecar(clparams.FuluVersion)
	sidecar.CellsPresentBitmap = solid.BitlistFromBytes([]byte{0b100000}, 5)
	sidecar.Header.Append(header)

	t.NoError(t.dataColumnSidecarService.ValidatePartial(t.T().Context(), 0, group, sidecar))
}

func (t *dataColumnSidecarTestSuite) TestValidatePartial_FuluConcurrentHeaders() {
	t.stubPartialVerifiers()
	blsVerify = func(_, _, _ []byte) (bool, error) { return true, nil }
	verifyPartialCells = func([]das.PartialCell, *solid.ListSSZ[*cltypes.KZGCommitment]) error { return nil }

	var wg sync.WaitGroup
	for column := range uint64(8) {
		header, group := t.createMockPartialHeader(testSlot)
		withHeader, cells := createMockPartialSidecar(clparams.FuluVersion), createMockPartialSidecar(clparams.FuluVersion)
		withHeader.Header.Append(header)
		wg.Go(func() {
			t.NoError(t.dataColumnSidecarService.ValidatePartial(t.T().Context(), column, group, withHeader))
			t.NoError(t.dataColumnSidecarService.ValidatePartial(t.T().Context(), column, group, cells))
		})
	}
	wg.Wait()
}

// TestValidatePartial_GloasRealCells sends one cell of a block with two blobs and checks it against the bid.
func (t *dataColumnSidecarTestSuite) TestValidatePartial_GloasRealCells() {
	const column = 5
	var commitments [2]cltypes.KZGCommitment
	var blob goethkzg.Blob
	for i := range commitments {
		blob[column*cltypes.BytesPerCell+1] = byte(i + 1)
		commitment, err := kzg.Ctx().BlobToKZGCommitment(&blob, 0)
		t.Require().NoError(err)
		commitments[i] = cltypes.KZGCommitment(commitment)
	}
	cells, proofs, err := peerdasutils.ComputeCellsAndKZGProofs(blob[:])
	t.Require().NoError(err)
	cell, proof := cells[column], proofs[column]
	t.mockSyncedData.EXPECT().Syncing().Return(false).AnyTimes()
	t.activateGloas()

	for _, version := range []clparams.StateVersion{clparams.GloasVersion, clparams.HezeVersion} {
		if version == clparams.HezeVersion {
			t.beaconConfig.HezeForkEpoch, t.beaconConfig.PQForkEpoch = testEpoch, math.MaxUint64
		}
		t.importBlock(testBlockRoot, createMockGloasBlock(testSlot))
		body := t.mockForkChoice.Blocks[testBlockRoot].Block.Body
		body.Version = version
		bid := body.SignedExecutionPayloadBid.Message
		bid.BlobKzgCommitments = *solid.NewStaticListSSZ[*cltypes.KZGCommitment](4, 48)
		bid.BlobKzgCommitments.Append(&commitments[0])
		bid.BlobKzgCommitments.Append(&commitments[1])

		sidecar := cltypes.NewPartialDataColumnSidecar(version)
		sidecar.CellsPresentBitmap = solid.BitlistFromBytes([]byte{0b110}, 2)
		sentCell := cell
		sidecar.PartialColumn.Append(&sentCell)
		sidecar.KzgProofs.Append(&proof)
		group := &cltypes.PartialDataColumnGroupID{BeaconBlockRoot: testBlockRoot, Slot: testSlot}
		validate := func() error {
			return t.dataColumnSidecarService.ValidatePartial(t.T().Context(), column, group, sidecar)
		}

		t.NoError(validate())
		sentCell[1] ^= 1
		t.ErrorContains(validate(), "invalid kzg proofs")
		sentCell = cell
		bid.BlobKzgCommitments.Set(1, &commitments[0])
		err := validate()
		t.ErrorContains(err, "invalid kzg proofs")
		t.NotErrorIs(err, ErrIgnore)
	}
}

func (t *dataColumnSidecarTestSuite) TestValidatePartial_FuluDoesNotKeepHeaderOfUnknownProposer() {
	t.stubPartialVerifiers()
	header, group := t.createMockPartialHeader(testSlot)
	sidecar := createMockPartialSidecar(clparams.FuluVersion)
	sidecar.Header.Append(header)

	t.setExpectedProposer(0, ErrIgnore)
	t.ErrorIs(t.dataColumnSidecarService.ValidatePartial(t.T().Context(), 0, group, sidecar), ErrIgnore)
	t.ErrorIs(t.dataColumnSidecarService.ValidatePartial(t.T().Context(), 0, group, createMockPartialSidecar(clparams.FuluVersion)), ErrIgnore)

	t.setExpectedProposer(2, nil)
	err := t.dataColumnSidecarService.ValidatePartial(t.T().Context(), 0, group, sidecar)
	t.ErrorContains(err, "does not match expected proposer")
	t.NotErrorIs(err, ErrIgnore)
}

func (t *dataColumnSidecarTestSuite) TestPreparePartial_SparseCells() {
	t.stubPartialVerifiers()
	t.activateGloas()
	t.importBlock(testBlockRoot, createMockGloasBlock(testSlot))
	bid := t.mockForkChoice.Blocks[testBlockRoot].Block.Body.SignedExecutionPayloadBid.Message
	bid.BlobKzgCommitments = *solid.NewStaticListSSZ[*cltypes.KZGCommitment](16, 48)
	for i := range 10 {
		bid.BlobKzgCommitments.Append(&cltypes.KZGCommitment{byte(i)})
	}
	sidecar := cltypes.NewPartialDataColumnSidecar(clparams.GloasVersion)
	sidecar.CellsPresentBitmap = solid.BitlistFromBytes([]byte{0b10000100, 0b110}, 10)
	for i := range 3 {
		sidecar.PartialColumn.Append(&cltypes.Cell{byte(i)})
		sidecar.KzgProofs.Append(&cltypes.KZGProof{byte(i)})
	}

	group := &cltypes.PartialDataColumnGroupID{BeaconBlockRoot: testBlockRoot, Slot: testSlot}
	service := t.dataColumnSidecarService.(*dataColumnSidecarService)
	cells, commitments, err := service.preparePartial(t.T().Context(), 7, group, sidecar)

	t.Require().NoError(err)
	t.Same(&bid.BlobKzgCommitments, commitments)
	t.Require().Len(cells, 3)
	for i, blob := range []int{2, 7, 9} {
		t.Equal(das.PartialCell{
			Column: 7,
			Blob:   blob,
			Cell:   &cltypes.Cell{byte(i)},
			Proof:  &cltypes.KZGProof{byte(i)},
		}, cells[i])
	}
}
