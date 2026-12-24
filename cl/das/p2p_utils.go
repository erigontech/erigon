package das

import (
	goethkzg "github.com/crate-crypto/go-eth-kzg"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/log/v3"
)

const (
	// get_generalized_index(BeaconBlockBody, 'blob_kzg_commitments') = 27
	BlobKzgCommitmentsGeneralizedIndex = 27
	// get_subtree_index(get_generalized_index(BeaconBlockBody, 'blob_kzg_commitments')) = 11
	BlobKzgCommitmentsSubtreeIndex = 11

	// floorlog2(get_generalized_index(BeaconBlockBody, 'blob_kzg_commitments')) = 4
	KZG_COMMITMENTS_INCLUSION_PROOF_DEPTH = 4
)

// VerifyDataColumnSidecar checks the sidecar's structure without needing its block.
// Gloas sidecars also need VerifyDataColumnSidecarWithCommitments once the block is available.
func VerifyDataColumnSidecar(sidecar *cltypes.DataColumnSidecar) bool {
	// The sidecar index must be within the valid range
	if sidecar.Index >= clparams.GetBeaconConfig().NumberOfColumns {
		return false
	}

	// Column and KzgProofs must exist and have matching lengths
	if sidecar.Column == nil || sidecar.KzgProofs == nil {
		return false
	}
	if sidecar.Column.Len() == 0 {
		return false
	}
	if sidecar.Column.Len() != sidecar.KzgProofs.Len() {
		return false
	}

	// For Fulu (pre-GLOAS): verify KzgCommitments matches
	if sidecar.Version() < clparams.GloasVersion {
		if sidecar.KzgCommitments == nil || sidecar.KzgCommitments.Len() == 0 {
			return false
		}
		if sidecar.KzgCommitments.Len() != sidecar.Column.Len() {
			return false
		}
	}

	return true
}

// VerifyDataColumnSidecarWithCommitments verifies if the data column sidecar is valid according to GLOAS protocol rules.
// [Modified in Gloas:EIP7732] kzg_commitments is now passed as a parameter.
// This function is re-entrant and thread-safe.
func VerifyDataColumnSidecarWithCommitments(sidecar *cltypes.DataColumnSidecar, kzgCommitments *solid.ListSSZ[*cltypes.KZGCommitment]) bool {
	// The sidecar index must be within the valid range
	if sidecar.Index >= clparams.GetBeaconConfig().NumberOfColumns {
		return false
	}

	// Column must exist and not be empty
	if sidecar.Column == nil || sidecar.Column.Len() == 0 {
		return false
	}

	// KzgProofs must exist
	if sidecar.KzgProofs == nil {
		return false
	}

	// [Modified in Gloas:EIP7732] len(sidecar.column) != len(kzg_commitments) or len(sidecar.column) != len(sidecar.kzg_proofs)
	if kzgCommitments == nil {
		return false
	}
	if sidecar.Column.Len() != kzgCommitments.Len() || sidecar.Column.Len() != sidecar.KzgProofs.Len() {
		return false
	}

	return true
}

// VerifyDataColumnSidecarKZGProofs verifies if the KZG proofs in the sidecar are correct.
// This function is re-entrant and thread-safe.
// For Fulu: uses KzgCommitments from the sidecar.
// For GLOAS: use VerifyDataColumnSidecarKZGProofsWithCommitments instead.
func VerifyDataColumnSidecarKZGProofs(sidecar *cltypes.DataColumnSidecar) bool {
	// For GLOAS: KzgCommitments are not in the sidecar, use VerifyDataColumnSidecarKZGProofsWithCommitments
	if sidecar.Version() >= clparams.GloasVersion {
		// GLOAS sidecars don't have KzgCommitments in the sidecar itself
		// Caller should use VerifyDataColumnSidecarKZGProofsWithCommitments with external commitments
		return true // Skip for now, caller must use the WithCommitments variant
	}

	// Fulu verification
	if sidecar.KzgCommitments == nil || sidecar.KzgCommitments.Len() == 0 {
		return false
	}

	return verifyKZGProofsBatch([]*cltypes.DataColumnSidecar{sidecar}, sidecar.KzgCommitments)
}

// VerifyDataColumnSidecarKZGProofsWithCommitments verifies if the KZG proofs in the sidecar are correct.
// [Modified in Gloas:EIP7732] kzg_commitments is now passed as a parameter.
// This function is re-entrant and thread-safe.
func VerifyDataColumnSidecarKZGProofsWithCommitments(sidecar *cltypes.DataColumnSidecar, kzgCommitments *solid.ListSSZ[*cltypes.KZGCommitment]) bool {
	if kzgCommitments == nil || kzgCommitments.Len() == 0 {
		return false
	}
	return verifyKZGProofsBatch([]*cltypes.DataColumnSidecar{sidecar}, kzgCommitments)
}

// verifyKZGProofsBatch verifies the cells of all sidecars with one batch verification. The sidecars share kzgCommitments.
func verifyKZGProofsBatch(sidecars []*cltypes.DataColumnSidecar, kzgCommitments *solid.ListSSZ[*cltypes.KZGCommitment]) bool {
	if len(sidecars) == 0 {
		return true
	}
	totalCells := 0
	for _, sidecar := range sidecars {
		totalCells += sidecar.Column.Len()
	}
	var (
		cellIndices     = make([]uint64, 0, totalCells)
		ckzgCommitments = make([]goethkzg.KZGCommitment, 0, totalCells)
		ckzgCells       = make([]*goethkzg.Cell, 0, totalCells)
		ckzgProofs      = make([]goethkzg.KZGProof, 0, totalCells)
	)
	for _, sidecar := range sidecars {
		if sidecar.Column.Len() != kzgCommitments.Len() || sidecar.KzgProofs.Len() != kzgCommitments.Len() {
			return false
		}
		for i := range kzgCommitments.Len() {
			ckzgCommitments = append(ckzgCommitments, goethkzg.KZGCommitment(*kzgCommitments.Get(i)))
		}
		for i := range sidecar.Column.Len() {
			// The column index represents the cell index for each proof
			cellIndices = append(cellIndices, sidecar.Index)
			ckzgCells = append(ckzgCells, (*goethkzg.Cell)(sidecar.Column.Get(i)))
		}
		for i := range sidecar.KzgProofs.Len() {
			ckzgProofs = append(ckzgProofs, goethkzg.KZGProof(*sidecar.KzgProofs.Get(i)))
		}
	}

	err := kzg.Ctx().VerifyCellKZGProofBatch(ckzgCommitments, cellIndices, ckzgCells, ckzgProofs)
	if err != nil {
		log.Warn("failed to verify cell kzg proofs", "error", err)
		return false
	}
	return true
}

// VerifyPartialDataColumnSidecarKZGProofs verifies the cells of one column that the sidecar's bitmap selects.
// kzgCommitments holds the commitments of all blobs of the block.
func VerifyPartialDataColumnSidecarKZGProofs(sidecar *cltypes.PartialDataColumnSidecar, kzgCommitments *solid.ListSSZ[*cltypes.KZGCommitment], columnIndex uint64) bool {
	blobIndices := sidecar.CellsPresentBitmap.GetOnIndices()
	if len(blobIndices) == 0 || sidecar.PartialColumn.Len() != len(blobIndices) || sidecar.KzgProofs.Len() != len(blobIndices) {
		return false
	}
	var (
		cellIndices = make([]uint64, len(blobIndices))
		commitments = make([]goethkzg.KZGCommitment, len(blobIndices))
		cells       = make([]*goethkzg.Cell, len(blobIndices))
		proofs      = make([]goethkzg.KZGProof, len(blobIndices))
	)
	for i, blobIndex := range blobIndices {
		if blobIndex >= kzgCommitments.Len() {
			return false
		}
		cellIndices[i] = columnIndex
		commitments[i] = goethkzg.KZGCommitment(*kzgCommitments.Get(blobIndex))
		cells[i] = (*goethkzg.Cell)(sidecar.PartialColumn.Get(i))
		proofs[i] = goethkzg.KZGProof(*sidecar.KzgProofs.Get(i))
	}
	if err := kzg.Ctx().VerifyCellKZGProofBatch(commitments, cellIndices, cells, proofs); err != nil {
		log.Debug("failed to verify partial data column cell kzg proofs", "error", err)
		return false
	}
	return true
}

// splitByKZGProofs splits the sidecars by whether their KZG proofs verify. A failed batch is re-checked column by column.
func splitByKZGProofs(sidecars []*cltypes.DataColumnSidecar, kzgCommitments *solid.ListSSZ[*cltypes.KZGCommitment]) (valid, invalid []*cltypes.DataColumnSidecar) {
	if verifyKZGProofsBatch(sidecars, kzgCommitments) {
		return sidecars, nil
	}
	for _, sidecar := range sidecars {
		if VerifyDataColumnSidecarKZGProofsWithCommitments(sidecar, kzgCommitments) {
			valid = append(valid, sidecar)
		} else {
			invalid = append(invalid, sidecar)
		}
	}
	return valid, invalid
}

// ComputeSubnetForDataColumnSidecar computes the subnet ID for a given data column sidecar index.
// This function is re-entrant and thread-safe.
func ComputeSubnetForDataColumnSidecar(columnIndex cltypes.ColumnIndex) uint64 {
	return columnIndex % clparams.GetBeaconConfig().DataColumnSidecarSubnetCount
}

// VerifyDataColumnSidecarInclusionProof verifies if the inclusion proof in the sidecar is correct.
// This function is re-entrant and thread-safe.
// Version-aware: handles both Fulu and GLOAS sidecars.
func VerifyDataColumnSidecarInclusionProof(sidecar *cltypes.DataColumnSidecar) bool {
	// GLOAS removes KzgCommitmentsInclusionProof from DataColumnSidecar
	// (consensus-specs v1.7.0-alpha.5). KZG commitments are verified against
	// the builder's bid instead, so no Merkle inclusion proof is needed here.
	if sidecar.Version() >= clparams.GloasVersion {
		return true
	}

	// Fulu verification
	if sidecar.KzgCommitmentsInclusionProof == nil || sidecar.KzgCommitments == nil || sidecar.SignedBlockHeader == nil {
		return false
	}

	return verifyKzgCommitmentsInclusionProof(sidecar.KzgCommitments, sidecar.KzgCommitmentsInclusionProof, sidecar.SignedBlockHeader)
}

// VerifyPartialDataColumnHeaderInclusionProof verifies that the header's commitments are included in its block.
func VerifyPartialDataColumnHeaderInclusionProof(header *cltypes.PartialDataColumnHeader) bool {
	return verifyKzgCommitmentsInclusionProof(header.KzgCommitments, header.KzgCommitmentsInclusionProof, header.SignedBlockHeader)
}

func verifyKzgCommitmentsInclusionProof(kzgCommitments *solid.ListSSZ[*cltypes.KZGCommitment], proof solid.HashVectorSSZ, signedHeader *cltypes.SignedBeaconBlockHeader) bool {
	// Convert branch to hashes for merkle proof verification
	branch := make([]common.Hash, proof.Length())
	for i := range branch {
		branch[i] = proof.Get(i)
	}

	hashRoot, err := kzgCommitments.HashSSZ()
	if err != nil {
		return false
	}
	// Verify the merkle branch
	return utils.IsValidMerkleBranch(
		hashRoot,
		branch,
		KZG_COMMITMENTS_INCLUSION_PROOF_DEPTH,
		BlobKzgCommitmentsSubtreeIndex,
		signedHeader.Header.BodyRoot,
	)
}
