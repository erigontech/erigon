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

package forkchoice

import (
	"context"
	"time"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/common"
)

type ForkChoiceStorage interface {
	ForkChoiceStorageWriter
	ForkChoiceStorageReader
}

type ForkChoiceStorageReader interface {
	// [Modified in Gloas:EIP7732] Returns ForkChoiceNode with payload status.
	Ancestor(root common.Hash, slot uint64) ForkChoiceNode
	AttestationData(headRoot common.Hash, slot uint64) (solid.AttestationData, bool)
	AnchorSlot() uint64
	RejectsAttesterSlashings(slot uint64) bool
	RejectsStandaloneAttesterSlashings() bool
	AnchorRoot() common.Hash
	AnchorExecutionPayloadBuilderIndex() (uint64, bool)
	Engine() execution_client.ExecutionEngine
	FinalizedCheckpoint() solid.Checkpoint
	FinalizedSlot() uint64
	LowestAvailableSlot() uint64
	GetEth1Hash(eth2Root common.Hash) common.Hash
	// GetFinalizedExecutionHash returns the EL block hash for finalized/justified checkpoints.
	GetFinalizedExecutionHash(eth2Root common.Hash) common.Hash
	GetExecutionFinalityHashes(head, finalizedFallback, safeFallback common.Hash) (common.Hash, common.Hash)
	GetHead(auxilliaryState *state.CachingBeaconState) (common.Hash, uint64, error)
	GetHeadNode() (ForkChoiceNode, uint64, error)
	GetHeadExecutionHash(head ForkChoiceNode) common.Hash
	LastExecutionHead() common.Hash
	TryGetHeadNode() (ForkChoiceNode, bool)
	HeadStateHasTargetShuffling(headState *state.CachingBeaconState, headRoot common.Hash, target solid.Checkpoint) bool
	TargetBeaconCommittee(target solid.Checkpoint, slot, committeeIndex uint64, claimBuild func() bool) ([]uint32, uint64, error)
	ResolveTargetCommittees(target solid.Checkpoint, claimBuild func() bool) (TargetCommitteeView, error)
	HighestSeen() uint64
	StallObserved(currentSlot uint64) bool
	HasImportedDescendantAfter(root common.Hash, slot uint64) bool
	BlockProcessing() bool
	PayloadImportInProgress(slot uint64) bool
	TryBeginPayloadPreparation(ctx context.Context, firstSlot, lastSlot uint64) (attemptCtx context.Context, finish func() bool, ok bool)
	JustifiedCheckpoint() solid.Checkpoint
	JustifiedSlot() uint64
	ProposerBoostRoot() common.Hash
	GetStateAtBlockRoot(blockRoot common.Hash) (*state.CachingBeaconState, error)
	GetOwnedStateAtBlockRoot(blockRoot common.Hash, reuse *state.CachingBeaconState) (*state.CachingBeaconState, error)
	// GetPooledStateAtBlockRoot returns a copy for a current root, else a replayed state. The caller
	// calls release once done and keeps nothing from the state after that.
	GetPooledStateAtBlockRoot(blockRoot common.Hash) (st *state.CachingBeaconState, release func(), err error)
	// State-view callbacks must not call fork choice, mutate the state or keep it after returning.
	ViewStateAtBlockRoot(blockRoot common.Hash, fn func(*state.CachingBeaconState) error) error
	// ViewNextEpochState calls fn with the precomputed epoch-start state advanced from parentRoot to slot, if any.
	// It must not be called inside a synced-data head view: the fork graph takes the head lock under its own lock.
	ViewNextEpochState(parentRoot common.Hash, slot uint64, fn func(*state.CachingBeaconState) error) (bool, error)
	ViewCurrentStateAtBlockRoot(blockRoot common.Hash, fn func(*state.CachingBeaconState) error) error
	GetFinalityCheckpoints(
		blockRoot common.Hash,
	) (solid.Checkpoint, solid.Checkpoint, solid.Checkpoint, bool)
	GetSyncCommittees(period uint64) (*solid.SyncCommittee, *solid.SyncCommittee, bool)
	Slot() uint64
	Time() uint64
	Participation(epoch uint64) (*solid.ParticipationBitList, bool)
	RandaoMix(blockRoot common.Hash, epoch uint64) (common.Hash, bool)
	BlockRewards(root common.Hash) (*eth2.BlockRewardsCollector, bool)
	TotalActiveBalance(root common.Hash) (uint64, bool)

	ForkNodes() []ForkNode
	Synced() bool
	GetLightClientBootstrap(blockRoot common.Hash) (*cltypes.LightClientBootstrap, bool)
	NewestLightClientUpdate() *cltypes.LightClientUpdate
	NewestLightClientFinalityUpdate() *cltypes.LightClientUpdate
	GetLightClientUpdates(startPeriod, endPeriod uint64) []*cltypes.LightClientUpdate
	GetHeader(blockRoot common.Hash) (*cltypes.BeaconBlockHeader, bool)
	// [New in Gloas:EIP7732] GetBlock returns the full block for a given block root.
	GetBlock(blockRoot common.Hash) (*cltypes.SignedBeaconBlock, bool)
	HasBlockChildAtOrAfter(blockRoot common.Hash, slot uint64) bool
	IsHeadLate(root common.Hash) bool
	HasBlockEquivocation(slot, proposerIndex uint64, exceptRoot common.Hash) bool
	// [New in Gloas:EIP7732] HasEnvelope reports whether an envelope is stored for a retained root
	// and is neither corrupt nor rejected. It does not read disk or imply EL validation.
	HasEnvelope(blockRoot common.Hash) bool
	IsEnvelopeRejected(blockRoot common.Hash) bool
	// GetGossipEnvelope returns a recent envelope that passed the gossip checks, stored or not, unless its payload
	// is known to be invalid.
	GetGossipEnvelope(blockRoot common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, bool)
	IsBlockInvalid(blockRoot common.Hash) bool
	// FailedStateTransition reports whether the block itself is invalid. Unlike IsBlockInvalid, it is false for a block
	// that is invalid only because the EL rejected its payload, or because it is below the anchor or the pruned boundary.
	FailedStateTransition(blockRoot common.Hash) bool
	IsPayloadProcessed(blockRoot common.Hash) bool
	// [New in Gloas:EIP7732] HasPendingExecutionPayloadEnvelope reports an envelope that is
	// waiting for its block, its data columns, or a retry of its execution check or storage.
	HasPendingExecutionPayloadEnvelope(blockRoot common.Hash) bool
	// [New in Gloas:EIP7732] ExecutionPayloadApplyInFlight reports an envelope held for import or past its signature
	// check with the apply still running.
	ExecutionPayloadApplyInFlight(blockRoot common.Hash) bool
	// [New in Gloas:EIP7732] PayloadVotesRuleOutFull reports PTC votes recorded for blockRoot that
	// already rule out building on its FULL variant.
	PayloadVotesRuleOutFull(blockRoot common.Hash) bool
	ExecutionPayloadReceivedBefore(blockRoot common.Hash, deadline time.Time) bool
	// IsPayloadVerified reports whether the EL has fully validated the payload.
	IsPayloadVerified(blockRoot common.Hash) bool
	// ExecutionPayloadInvalidated reports whether fork choice has marked the payload invalid by its beacon block
	// root or by its execution block hash.
	ExecutionPayloadInvalidated(blockRoot, executionBlockHash common.Hash) bool
	// [New in Gloas:EIP7732] ReadEnvelopeFromDisk reads a signed execution payload envelope from disk.
	ReadEnvelopeFromDisk(blockRoot common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error)
	GetRecentExecutionPayloadStatusByRoot(blockRoot common.Hash) (execution_client.PayloadStatus, bool)
	// [New in Gloas:EIP7732] IsBlobDataAvailable returns the local node's assessment of whether
	// blob data is available for the given block. Used by the payload_attestation_data API so PTC
	// validators can set the blob_data_available flag independently of payload_present.
	// Returns true if: (a) the block has no blob commitments (trivially available), or
	// (b) PeerDAS confirms all custody columns are locally available.
	IsBlobDataAvailable(blockRoot common.Hash) bool
	// [New in Gloas:EIP7732] ShouldExtendPayload returns whether the payload for the given
	// root should be extended. Used by prepare_execution_payload to decide FULL vs EMPTY path.
	ShouldExtendPayload(root common.Hash) bool
	// [New in Gloas:EIP7732] ShouldBuildOnFull returns whether the proposer should build on
	// the full payload for the given head node at proposalSlot.
	ShouldBuildOnFull(head ForkChoiceNode, proposalSlot uint64) bool

	GetBalances(blockRoot common.Hash) (solid.Uint64ListSSZ, error)
	GetPreviousParticipationIndicies(blockRoot common.Hash) (*solid.ParticipationBitList, error)
	GetValidatorSet(blockRoot common.Hash) (*solid.ValidatorSet, error)
	GetCurrentParticipationIndicies(blockRoot common.Hash) (*solid.ParticipationBitList, error)

	// New stuff added for ssz queues in the beacon state.
	GetPendingConsolidations(blockRoot common.Hash) (*solid.ListSSZ[*solid.PendingConsolidation], bool)
	GetPendingDeposits(blockRoot common.Hash) (*solid.ListSSZ[*solid.PendingDeposit], bool)
	GetPendingPartialWithdrawals(blockRoot common.Hash) (*solid.ListSSZ[*solid.PendingPartialWithdrawal], bool)
	GetProposerLookahead(blockRoot common.Hash) (solid.Uint64VectorSSZ, bool)

	ValidateOnAttestation(attestation *solid.Attestation) error
	IsRootOptimistic(root common.Hash) bool
	IsNodeOptimistic(node ForkChoiceNode) bool
	SelectedHeadOptimism(root common.Hash) (optimistic, ok bool)
	IsHeadOptimistic() bool
	GetPeerDas() das.PeerDas
	// GetRecentExecutionPayloadStatus looks up an execution hash in the bounded status cache.
	// A hit can carry an optimistic or invalidated status. A miss can mean the entry was
	// evicted even though fork choice still tracks the payload's ancestry.
	GetRecentExecutionPayloadStatus(executionBlockHash common.Hash) (execution_client.PayloadStatus, bool)
	// GetExecutionPayloadGasLimit looks up a cached gas limit by execution hash. Used by
	// block production; bid gossip uses GetGossipExecutionPayloadGasLimit.
	GetExecutionPayloadGasLimit(executionBlockHash common.Hash) (uint64, bool)
	// GetGossipExecutionPayloadGasLimit returns the gas limit of a pre-Gloas payload imported with its
	// block, or of a Gloas payload recorded by RecordGossipExecutionPayload after envelope gossip validation.
	GetGossipExecutionPayloadGasLimit(executionBlockHash common.Hash) (uint64, bool)
}

type ForkChoiceStorageWriter interface {
	LockExecutionHead(ctx context.Context) (unlock func(), err error)
	TryLockExecutionHead() (unlock func(), ok bool)
	RecordExecutionHead(hash common.Hash, fcuErr error)
	RecordGossipExecutionPayload(executionBlockHash common.Hash, gasLimit uint64)
	RecordGossipEnvelope(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope)
	BeginPayloadImport(uint64) func()
	BeginPendingPayloadEnvelope(common.Hash) func()
	OnAttestation(attestation *solid.Attestation, fromBlock, insert bool) error
	OnAttesterSlashing(attesterSlashing *cltypes.AttesterSlashing, test, validateKnown bool) error
	// OnBlock and OnBlockWithEquivocationCheck can return nil for old blocks they ignore.
	// Confirm initial acceptance through GetHeader before writing indices: an unvalidated
	// state root can overwrite another block's mapping. GetBlock can expose blocks before
	// validation finishes, so it does not prove acceptance.
	OnBlock(
		ctx context.Context,
		block *cltypes.SignedBeaconBlock,
		newPayload bool,
		fullValidation bool,
		checkDataAvaibility bool,
	) error
	OnBlockWithEquivocationCheck(
		ctx context.Context,
		block *cltypes.SignedBeaconBlock,
		newPayload bool,
		fullValidation bool,
		checkDataAvaibility bool,
	) error
	ValidateBlockForPublishing(block *cltypes.SignedBeaconBlock, rejectEquivocation bool) error
	// [New in Gloas:EIP7732] OnExecutionPayload processes an execution payload envelope from the builder.
	// checkBlobData: verify blob data availability via PeerDAS
	// validatePayload: call engine.NewPayload() to validate with EL
	OnExecutionPayload(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, checkBlobData, validatePayload bool) error
	// [New in Gloas:EIP7732] RetryPendingExecutionPayloadEnvelope applies the envelope queued for
	// blockRoot when its data is available and its retry is due, and returns when the next retry
	// is due, or zero when nothing is queued.
	RetryPendingExecutionPayloadEnvelope(ctx context.Context, blockRoot common.Hash) time.Time
	ValidateExecutionPayloadEnvelope(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error
	ClaimExecutionPayloadEnvelopeForGossip(context.Context, common.Hash, uint64) (ExecutionPayloadEnvelopeAdmissionToken, error)
	TryClaimExecutionPayloadEnvelopeForGossip(common.Hash, uint64) (ExecutionPayloadEnvelopeAdmissionToken, error)
	FinishExecutionPayloadEnvelopeForGossip(ExecutionPayloadEnvelopeAdmissionToken, bool)
	ForgetExecutionPayloadEnvelopeForGossip(common.Hash, uint64)
	ValidateExecutionPayloadEnvelopeForGossip(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error
	QueuePendingExecutionPayloadEnvelope(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time)
	// RecordValidatedEnvelopeArrival credits a gossip-validated copy and keeps its
	// signed identity so a delayed admission result can correct the time.
	RecordValidatedEnvelopeArrival(signed *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time)
	// RecordKnownEnvelopeArrival credits an exact signed match unless the payload is invalidated or rejected, or breaks
	// the gossip transaction limits.
	RecordKnownEnvelopeArrival(signed *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time)
	// RememberEnvelopeArrival saves an unverified POST time. It counts only for an
	// exact signed match with a gossip-validated, import-validated or stored copy.
	RememberEnvelopeArrival(signed *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time)
	// checkBlobData: run the data availability check; pass false only while holding every bid blob with KZG proofs verified here or received from this node's EL.
	ValidateExecutionPayloadEnvelopeForConsensus(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, checkBlobData bool) error
	OnExecutionPayloadAt(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, checkBlobData, validatePayload bool, receivedAt time.Time) error
	// ApplyLocalSelfBuildEnvelope skips BLS verification for envelopes produced by this
	// node and calls NewPayload when an EL is configured. Received envelopes, including
	// self-builds, go through OnExecutionPayloadAt to keep the original receipt time.
	ApplyLocalSelfBuildEnvelope(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error
	// [New in Gloas:EIP7732] OnGossipPayloadAttestationMessage processes a PTC attestation message from gossip.
	// ErrPayloadAttestationNotCurrentSlot means the message is valid gossip whose vote is not counted.
	// Otherwise it returns ErrIgnore for IGNORE conditions and other errors for REJECT conditions.
	OnGossipPayloadAttestationMessage(ctx context.Context, msg *cltypes.PayloadAttestationMessage, verifySignature PayloadAttestationSignatureVerifier) error
	// StoreAnchorEnvelope makes the anchor payload available to child blocks. The caller
	// checks the signature and commitments against the trusted checkpoint state before
	// storing the envelope and handles EL validation separately.
	StoreAnchorEnvelope(blockRoot common.Hash, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error
	AddPreverifiedBlobSidecar(blobSidecar *cltypes.BlobSidecar) error
	OnTick(timeMs uint64)
	SetSynced(synced bool)
	ProcessAttestingIndicies(attestation *solid.Attestation, attestionIndicies []uint64)
}
