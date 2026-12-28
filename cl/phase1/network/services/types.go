package services

import (
	"context"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/das"
	serviceinterface "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	"github.com/erigontech/erigon/common"
)

type PublishedBlockJob interface {
	Wait(context.Context) error
}

//go:generate mockgen -typed=true -destination=./mock_services/block_service_mock.go -package=mock_services . BlockService
type BlockService interface {
	serviceinterface.Service[*cltypes.SignedBeaconBlock]
	ValidateGossip(context.Context, *cltypes.SignedBeaconBlock) error
	CommitGossipReservation(*cltypes.SignedBeaconBlock)
	ReleaseGossipReservation(*cltypes.SignedBeaconBlock)
	ScheduleBlockForLaterProcessing(*cltypes.SignedBeaconBlock)
	SchedulePublishedBlockForLaterProcessing(*cltypes.SignedBeaconBlock, func(context.Context) error) PublishedBlockJob
	// PublishedBlock returns a block that this node published and that still waits for its import.
	PublishedBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool)
	// SetELColumnsDone sets the function called when the import of a block's columns from the EL's blobs ended, with or
	// without columns. Call it before the service runs.
	SetELColumnsDone(done func(root common.Hash, slot uint64))
}

//go:generate mockgen -typed=true -destination=./mock_services/blob_sidecars_service_mock.go -package=mock_services . BlobSidecarsService
type BlobSidecarsService serviceinterface.Service[*cltypes.BlobSidecar]

//go:generate mockgen -typed=true -destination=./mock_services/sync_committee_messages_service_mock.go -package=mock_services . SyncCommitteeMessagesService
type SyncCommitteeMessagesService interface {
	serviceinterface.Service[*SyncCommitteeMessageForGossip]
	// MarkPublished records that a caller successfully admitted the given,
	// already-verified message to the gossip publish queue, so a later
	// duplicate submission of the same content can be ignored instead of
	// spending another admission attempt on it. Content that does not match
	// what MarkPublished was called for makes no difference - only content
	// ProcessMessage itself verified can ever be marked published.
	MarkPublished(subnet, slot, validatorIndex uint64, beaconBlockRoot common.Hash, signature common.Bytes96)
}

//go:generate mockgen -typed=true -destination=./mock_services/sync_contribution_service_mock.go -package=mock_services . SyncContributionService
type SyncContributionService serviceinterface.Service[*SignedContributionAndProofForGossip]

//go:generate mockgen -typed=true -destination=./mock_services/aggregate_and_proof_service_mock.go -package=mock_services . AggregateAndProofService
type AggregateAndProofService serviceinterface.Service[*SignedAggregateAndProofForGossip]

//go:generate mockgen -typed=true -destination=./mock_services/attestation_service_mock.go -package=mock_services . AttestationService
type AttestationService serviceinterface.Service[*AttestationForGossip]

//go:generate mockgen -typed=true -destination=./mock_services/voluntary_exit_service_mock.go -package=mock_services . VoluntaryExitService
type VoluntaryExitService serviceinterface.Service[*SignedVoluntaryExitForGossip]

//go:generate mockgen -typed=true -destination=./mock_services/bls_to_execution_change_service_mock.go -package=mock_services . BLSToExecutionChangeService
type BLSToExecutionChangeService serviceinterface.Service[*SignedBLSToExecutionChangeForGossip]

//go:generate mockgen -typed=true -destination=./mock_services/proposer_slashing_service_mock.go -package=mock_services . ProposerSlashingService
type ProposerSlashingService serviceinterface.Service[*cltypes.ProposerSlashing]

//go:generate mockgen -typed=true -destination=./mock_services/data_column_sidecar_service_mock.go -package=mock_services . DataColumnSidecarService
type DataColumnSidecarService interface {
	serviceinterface.Service[*cltypes.DataColumnSidecar]
	// PublishColumns handles columns built from local EL blobs or recovered as if they arrived on gossip.
	PublishColumns(ctx context.Context, sidecars []*cltypes.DataColumnSidecar)
	// ClaimColumns marks the unseen columns of one block as seen and returns a function that publishes them.
	ClaimColumns(sidecars []*cltypes.DataColumnSidecar) (publish func(context.Context))
	// SetELColumnsImport sets the function called with each accepted Fulu column. Call it before the service runs.
	SetELColumnsImport(start func(context.Context, *cltypes.DataColumnSidecar))
	// ValidatePartial applies the gossip rules to the cells of one column of the group's block. A nil error accepts the
	// message, an ErrIgnore ignores it and any other error rejects it. The caller must not modify the sidecar's header
	// afterwards.
	ValidatePartial(ctx context.Context, columnIndex uint64, groupID *cltypes.PartialDataColumnGroupID, sidecar *cltypes.PartialDataColumnSidecar) error
	// PreparePartial is ValidatePartial without the KZG verification. It returns the cells left to verify.
	PreparePartial(ctx context.Context, columnIndex uint64, groupID *cltypes.PartialDataColumnGroupID, sidecar *cltypes.PartialDataColumnSidecar) ([]das.PartialCell, error)
	// ImportColumns stores verified Gloas columns of one block that came in cells, and publishes the ones that were not
	// seen yet. After an error, nothing was published.
	ImportColumns(ctx context.Context, sidecars []*cltypes.DataColumnSidecar) error
}

//go:generate mockgen -typed=true -destination=./mock_services/attester_slashing_service_mock.go -package=mock_services . AttesterSlashingService
type AttesterSlashingService serviceinterface.Service[*cltypes.AttesterSlashing]

//go:generate mockgen -typed=true -destination=./mock_services/execution_payload_service_mock.go -package=mock_services . ExecutionPayloadService
type ExecutionPayloadService serviceinterface.Service[*cltypes.SignedExecutionPayloadEnvelope]

//go:generate mockgen -typed=true -destination=./mock_services/execution_payload_bid_service_mock.go -package=mock_services . ExecutionPayloadBidService
type ExecutionPayloadBidService serviceinterface.Service[*cltypes.SignedExecutionPayloadBid]

//go:generate mockgen -typed=true -destination=./mock_services/payload_attestation_service_mock.go -package=mock_services . PayloadAttestationService
type PayloadAttestationService interface {
	serviceinterface.Service[*cltypes.PayloadAttestationMessage]
	ProcessRESTMessage(context.Context, *cltypes.PayloadAttestationMessage, func() error) error
}

//go:generate mockgen -typed=true -destination=./mock_services/proposer_preferences_service_mock.go -package=mock_services . ProposerPreferencesService
type ProposerPreferencesService serviceinterface.Service[*cltypes.SignedProposerPreferences]
