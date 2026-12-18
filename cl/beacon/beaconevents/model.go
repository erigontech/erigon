package beaconevents

import (
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
)

type EventStream struct {
	Event EventTopic `json:"event"`
	Data  any        `json:"data"`
}

type EventTopic string

// Operation event topics
const (
	OpAttestation               EventTopic = "attestation"
	OpSingleAttestation         EventTopic = "single_attestation"
	OpVoluntaryExit             EventTopic = "voluntary_exit"
	OpProposerSlashing          EventTopic = "proposer_slashing"
	OpAttesterSlashing          EventTopic = "attester_slashing"
	OpBlsToExecution            EventTopic = "bls_to_execution_change"
	OpContributionProof         EventTopic = "contribution_and_proof"
	OpBlobSidecar               EventTopic = "blob_sidecar"
	OpDataColumnSidecar         EventTopic = "data_column_sidecar"
	OpPayloadAttestationMessage EventTopic = "payload_attestation_message" // [New in Gloas:EIP7732]
	OpExecutionPayloadBid       EventTopic = "execution_payload_bid"       // [New in Gloas:EIP7732]
	OpExecutionPayloadAvailable EventTopic = "execution_payload_available" // [New in Gloas:EIP7732]
	OpExecutionPayload          EventTopic = "execution_payload"
	OpExecutionPayloadGossip    EventTopic = "execution_payload_gossip"
	OpProposerPreferences       EventTopic = "proposer_preferences"
)

type (
	// Operation event data types
	AttestationData               = solid.Attestation
	SingleAttestationData         = solid.SingleAttestation
	VoluntaryExitData             = cltypes.SignedVoluntaryExit
	ProposerSlashingData          = cltypes.ProposerSlashing
	AttesterSlashingData          = cltypes.AttesterSlashing
	BlsToExecutionChangesData     = cltypes.SignedBLSToExecutionChange
	ContributionAndProofData      = cltypes.SignedContributionAndProof
	BlobSidecarData               = cltypes.BlobSidecar
	PayloadAttestationMessageData = cltypes.PayloadAttestationMessage
	SignedExecutionPayloadBidData = cltypes.SignedExecutionPayloadBid
)

type VersionedPayloadAttestationMessage struct {
	Version string                         `json:"version"`
	Data    *PayloadAttestationMessageData `json:"data"`
}

type VersionedSignedExecutionPayloadBid struct {
	Version string                         `json:"version"`
	Data    *SignedExecutionPayloadBidData `json:"data"`
}

// DataColumnSidecarData includes block_root and slot for SSE events
type DataColumnSidecarData struct {
	BlockRoot                    common.Hash                            `json:"block_root"`
	Index                        uint64                                 `json:"index,string"`
	Slot                         uint64                                 `json:"slot,string"`
	Column                       *solid.ListSSZ[*cltypes.Cell]          `json:"column"`
	KzgCommitments               *solid.ListSSZ[*cltypes.KZGCommitment] `json:"kzg_commitments"`
	KzgProofs                    *solid.ListSSZ[*cltypes.KZGProof]      `json:"kzg_proofs"`
	SignedBlockHeader            *cltypes.SignedBeaconBlockHeader       `json:"signed_block_header"`
	KzgCommitmentsInclusionProof solid.HashVectorSSZ                    `json:"kzg_commitments_inclusion_proof"`
}

// NewDataColumnSidecarData creates a DataColumnSidecarData from a DataColumnSidecar
func NewDataColumnSidecarData(sidecar *cltypes.DataColumnSidecar) *DataColumnSidecarData {
	return &DataColumnSidecarData{
		BlockRoot:                    sidecar.BlockRoot,
		Index:                        sidecar.Index,
		Slot:                         sidecar.Slot,
		Column:                       sidecar.Column,
		KzgCommitments:               sidecar.KzgCommitments,
		KzgProofs:                    sidecar.KzgProofs,
		SignedBlockHeader:            sidecar.SignedBlockHeader,
		KzgCommitmentsInclusionProof: sidecar.KzgCommitmentsInclusionProof,
	}
}

// State event topics
const (
	StateHead                        EventTopic = "head"
	StateHeadV2                      EventTopic = "head_v2"
	StateBlock                       EventTopic = "block"
	StateBlockGossip                 EventTopic = "block_gossip"
	StateFinalizedCheckpoint         EventTopic = "finalized_checkpoint"
	StateChainReorg                  EventTopic = "chain_reorg"
	StateLightClientFinalityUpdate   EventTopic = "light_client_finality_update"
	StateLightClientOptimisticUpdate EventTopic = "light_client_optimistic_update"
	StatePayloadAttributes           EventTopic = "payload_attributes"
)

// State event data types
type HeadData struct {
	Slot                      uint64      `json:"slot,string"`
	Block                     common.Hash `json:"block"`
	State                     common.Hash `json:"state"`
	EpochTransition           bool        `json:"epoch_transition"`
	PreviousDutyDependentRoot common.Hash `json:"previous_duty_dependent_root"`
	CurrentDutyDependentRoot  common.Hash `json:"current_duty_dependent_root"`
	ExecutionOptimistic       bool        `json:"execution_optimistic"`
}

type HeadV2Data struct {
	Version string        `json:"version"`
	Data    HeadV2Content `json:"data"`
}

type HeadV2Content struct {
	Slot                      uint64      `json:"slot,string"`
	Block                     common.Hash `json:"block"`
	State                     common.Hash `json:"state"`
	PayloadStatus             string      `json:"payload_status"`
	EpochTransition           bool        `json:"epoch_transition"`
	CurrentEpochDependentRoot common.Hash `json:"current_epoch_dependent_root"`
	NextEpochDependentRoot    common.Hash `json:"next_epoch_dependent_root"`
	ExecutionOptimistic       bool        `json:"execution_optimistic"`
}

type ExecutionPayloadData struct {
	Slot                uint64      `json:"slot,string"`
	BuilderIndex        uint64      `json:"builder_index,string"`
	BlockHash           common.Hash `json:"block_hash"`
	BlockRoot           common.Hash `json:"block_root"`
	ExecutionOptimistic bool        `json:"execution_optimistic"`
}

type ExecutionPayloadGossipData struct {
	Slot         uint64      `json:"slot,string"`
	BuilderIndex uint64      `json:"builder_index,string"`
	BlockHash    common.Hash `json:"block_hash"`
	BlockRoot    common.Hash `json:"block_root"`
}

type VersionedSignedProposerPreferences struct {
	Version string                             `json:"version"`
	Data    *cltypes.SignedProposerPreferences `json:"data"`
}

func PayloadStatusName(status cltypes.PayloadStatus) string {
	switch status {
	case cltypes.PayloadStatusEmpty:
		return "empty"
	case cltypes.PayloadStatusFull:
		return "full"
	case cltypes.PayloadStatusPending:
		return "pending"
	default:
		return "unknown"
	}
}

type BlockData struct {
	Slot                uint64      `json:"slot,string"`
	Block               common.Hash `json:"block"`
	ExecutionOptimistic bool        `json:"execution_optimistic"`
	// From Gloas, taken from the block's execution payload bid.
	BuilderIndex *uint64      `json:"builder_index,string,omitempty"`
	BlockHash    *common.Hash `json:"block_hash,omitempty"`
}

type BlockGossipData struct {
	Slot  uint64      `json:"slot,string"`
	Block common.Hash `json:"block"`
}

type FinalizedCheckpointData struct {
	Block               common.Hash `json:"block"`
	State               common.Hash `json:"state"`
	Epoch               uint64      `json:"epoch,string"`
	ExecutionOptimistic bool        `json:"execution_optimistic"`
}

type ChainReorgData struct {
	Slot                uint64      `json:"slot,string"`
	Depth               uint64      `json:"depth,string"`
	OldHeadBlock        common.Hash `json:"old_head_block"`
	NewHeadBlock        common.Hash `json:"new_head_block"`
	OldHeadState        common.Hash `json:"old_head_state"`
	NewHeadState        common.Hash `json:"new_head_state"`
	Epoch               uint64      `json:"epoch,string"`
	ExecutionOptimistic bool        `json:"execution_optimistic"`
}

type LightClientFinalityUpdateData struct {
	Version string                            `json:"version"`
	Data    cltypes.LightClientFinalityUpdate `json:"data"`
}

type LightClientOptimisticUpdateData struct {
	Version string                              `json:"version"`
	Data    cltypes.LightClientOptimisticUpdate `json:"data"`
}

type ExecutionPayloadAvailableData struct {
	Slot      uint64      `json:"slot,string"`
	BlockRoot common.Hash `json:"block_root"`
}

type PayloadAttributesData struct {
	Version string                   `json:"version"`
	Data    PayloadAttributesContent `json:"data"`
}

type PayloadAttributes struct {
	Timestamp             uint64                 `json:"timestamp,string"`
	PrevRandao            common.Hash            `json:"prev_randao"`
	SuggestedFeeRecipient common.Address         `json:"suggested_fee_recipient"`
	Withdrawals           *[]*cltypes.Withdrawal `json:"withdrawals,omitempty"`
	ParentBeaconBlockRoot *common.Hash           `json:"parent_beacon_block_root,omitempty"`
	SlotNumber            *uint64                `json:"slot_number,string,omitempty"`
	TargetGasLimit        *uint64                `json:"target_gas_limit,string,omitempty"`
}

// NewPayloadAttributes encodes value as the PayloadAttributesV<N> of version.
func NewPayloadAttributes(version clparams.StateVersion, value *engine_types.PayloadAttributes) PayloadAttributes {
	attributes := PayloadAttributes{
		Timestamp:             uint64(value.Timestamp),
		PrevRandao:            value.PrevRandao,
		SuggestedFeeRecipient: value.SuggestedFeeRecipient,
	}
	if version.AfterOrEqual(clparams.CapellaVersion) {
		withdrawals := make([]*cltypes.Withdrawal, len(value.Withdrawals))
		for i, withdrawal := range value.Withdrawals {
			withdrawals[i] = &cltypes.Withdrawal{
				Index:     uint64(withdrawal.Index),
				Validator: uint64(withdrawal.Validator),
				Address:   withdrawal.Address,
				Amount:    uint64(withdrawal.Amount),
			}
		}
		attributes.Withdrawals = &withdrawals
	}
	if version.AfterOrEqual(clparams.DenebVersion) {
		attributes.ParentBeaconBlockRoot = value.ParentBeaconBlockRoot
	}
	if version.AfterOrEqual(clparams.GloasVersion) {
		attributes.SlotNumber = (*uint64)(value.SlotNumber)
		attributes.TargetGasLimit = (*uint64)(value.TargetGasLimit)
	}
	return attributes
}

type PayloadAttributesContent struct {
	ProposerIndex      uint64            `json:"proposer_index,string"`
	ProposalSlot       uint64            `json:"proposal_slot,string"`
	ParentBlockNumber  *uint64           `json:"parent_block_number,string,omitempty"`
	ParentBlockRoot    common.Hash       `json:"parent_block_root"`
	ParentBlockHash    common.Hash       `json:"parent_block_hash"`
	SafeBlockHash      *common.Hash      `json:"safe_block_hash,omitempty"`
	FinalizedBlockHash *common.Hash      `json:"finalized_block_hash,omitempty"`
	PayloadAttributes  PayloadAttributes `json:"payload_attributes"`
}
