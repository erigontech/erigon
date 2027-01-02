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
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/monitor"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/types"
)

// ErrPayloadValidationInterrupted marks a NewPayload that ended with its context, waiting for
// admission or inside the EL call, instead of with an EL verdict.
var ErrPayloadValidationInterrupted = errors.New("payload validation interrupted")

// ErrExecutionPayloadEnvelopeIndicesPending reports a persisted envelope whose database indices are queued for retry.
var ErrExecutionPayloadEnvelopeIndicesPending = errors.New("execution payload envelope indices pending")

// ErrExecutionPayloadEnvelopePersistenceFailed reports a validated envelope that could not be persisted.
var ErrExecutionPayloadEnvelopePersistenceFailed = errors.New("execution payload envelope persistence failed")

var (
	ErrInvalidExecutionPayloadEnvelope           = errors.New("invalid execution payload envelope")
	ErrExecutionPayloadColumnRead                = errors.New("checkDataAvailability: failed to check data availability")
	ErrExecutionPayloadEnvelopeBlockUnavailable  = fmt.Errorf("%w: execution payload envelope block unavailable", ErrIgnore)
	ErrExecutionPayloadEnvelopeStateUnavailable  = fmt.Errorf("%w: execution payload envelope state unavailable", ErrIgnore)
	ErrExecutionPayloadEnvelopeStateReplayFailed = fmt.Errorf("%w: execution payload envelope state replay failed", ErrIgnore)
	errPendingEnvelopeAgeBounded                 = errors.New("pending execution payload envelope is age bounded")
)

// Keep the Beacon API error text stable while classifying transient dependencies.
type envelopeDependencyError struct {
	error
	cause error
}

func (e envelopeDependencyError) Unwrap() error { return e.cause }

var blsVerify = bls.Verify

func (f *ForkChoiceStore) claimEnvelopeIndexRepair(root common.Hash, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, applied bool) (envelopeIndexRepairToken, bool, error) {
	return f.claimEnvelopeIndexRepairWith(root, signedEnvelope, applied, f.envelopeIndexRepairs.claim)
}

func (f *ForkChoiceStore) claimAnchorEnvelopeIndexRepair(root common.Hash, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, applied bool) (envelopeIndexRepairToken, bool, error) {
	return f.claimEnvelopeIndexRepairWith(root, signedEnvelope, applied, f.envelopeIndexRepairs.claimAnchor)
}

func (f *ForkChoiceStore) claimEnvelopeIndexRepairWith(
	root common.Hash,
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	applied bool,
	claim func(common.Hash) (envelopeIndexRepairToken, bool),
) (envelopeIndexRepairToken, bool, error) {
	if f.db == nil || (!applied && !f.forkGraph.HasEnvelope(root)) {
		return envelopeIndexRepairToken{}, false, nil
	}
	token, ok := claim(root)
	if !ok {
		return envelopeIndexRepairToken{}, false, nil
	}
	var persisted *cltypes.SignedExecutionPayloadEnvelope
	if !token.valuesKnown {
		if !applied {
			var err error
			signedEnvelope, err = f.forkGraph.ReadEnvelopeFromDisk(root)
			if err != nil {
				if !f.forkGraph.HasEnvelope(root) {
					f.envelopeIndexRepairs.complete(token)
				}
				return token, true, err
			}
			persisted = signedEnvelope
		}
		token = f.captureEnvelopeIndexRepairValues(token, signedEnvelope)
		if token.generation == 0 {
			return envelopeIndexRepairToken{}, false, nil
		}
		if !token.valuesKnown {
			if !f.forkGraph.HasEnvelope(root) {
				f.envelopeIndexRepairs.complete(token)
			}
			return token, true, errors.New("persisted execution payload envelope is incomplete")
		}
	}
	token.persisted = persisted
	return token, true, nil
}

// Register the notification under f.mu, before a second delivery can finish
// the repair. A later claim by the importer must not request it again.
func (f *ForkChoiceStore) trackStoredEnvelope(root common.Hash, signed *cltypes.SignedExecutionPayloadEnvelope) {
	if f.db == nil {
		return
	}
	repairs := &f.envelopeIndexRepairs
	repairs.mu.Lock()
	defer repairs.mu.Unlock()
	if token, ok := repairs.addLocked(root, envelopeIndexRepairCapacity); ok {
		payload := signed.Message.Payload
		token.setValues(payload.SlotNumber, payload.BlockNumber, payload.BlockHash, signed.Signature)
		token.notify = true
		repairs.entries[root] = token.envelopeIndexRepairEntry
	}
}

func (f *ForkChoiceStore) captureEnvelopeIndexRepairValues(token envelopeIndexRepairToken, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) envelopeIndexRepairToken {
	if signedEnvelope == nil || signedEnvelope.Message == nil || signedEnvelope.Message.Payload == nil {
		return token
	}
	return f.envelopeIndexRepairs.setValues(token, signedEnvelope.Message.Payload.SlotNumber, signedEnvelope.Message.Payload.BlockNumber, signedEnvelope.Message.Payload.BlockHash, signedEnvelope.Signature)
}

func envelopeForIndexRepair(token envelopeIndexRepairToken) *cltypes.SignedExecutionPayloadEnvelope {
	return &cltypes.SignedExecutionPayloadEnvelope{Signature: token.signature, Message: &cltypes.ExecutionPayloadEnvelope{
		Payload: &cltypes.Eth1Block{SlotNumber: token.slot, BlockNumber: token.blockNumber, BlockHash: token.blockHash},
	}}
}

func (f *ForkChoiceStore) ensureClaimedEnvelopeIndexRepair(
	ctx context.Context,
	blockRoot common.Hash,
	token envelopeIndexRepairToken,
	tracked bool,
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	applied bool,
) (*cltypes.SignedExecutionPayloadEnvelope, bool, error) {
	if tracked && token.valuesKnown {
		envelope, indexed, err := f.ensureKnownExecutionPayloadEnvelopeIndices(ctx, token, envelopeForIndexRepair(token))
		return envelope, token.notify || indexed, err
	}
	if token.persisted != nil && f.db != nil && f.forkGraph.HasEnvelope(blockRoot) {
		return f.ensureExecutionPayloadEnvelopeIndicesWithTrust(ctx, blockRoot, token.persisted, false, &token)
	}
	return f.ensureExecutionPayloadEnvelopeIndices(ctx, blockRoot, signedEnvelope, applied)
}

// validateEnvelopeAgainstBlock validates the envelope against the block and state.
// This includes:
//   - bid matching (slot, builder_index, block_hash)
//   - builder signature verification
func (f *ForkChoiceStore) validateEnvelopeAgainstBlock(
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	block *cltypes.SignedBeaconBlock,
	blockState abstract.BeaconState,
) error {
	return f.validateEnvelopeAgainstBlockInternal(signedEnvelope, block, blockState, false)
}

func (f *ForkChoiceStore) validateEnvelopeAgainstBlockAfterCommitments(
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	block *cltypes.SignedBeaconBlock,
	blockState abstract.BeaconState,
) error {
	return f.validateEnvelopeAgainstBlockInternal(signedEnvelope, block, blockState, true)
}

func validateEnvelopeAgainstBlockStateFree(
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	block *cltypes.SignedBeaconBlock,
) error {
	if signedEnvelope.Message == nil {
		log.Warn("[validateEnvelopeAgainstBlockStateFree] received signed envelope with nil message")
		return errors.New("signed envelope has nil message")
	}
	envelope := signedEnvelope.Message

	// [REJECT] block.slot equals envelope.payload.slot_number (EIP-7843)
	if envelope.Payload == nil {
		return errors.New("envelope missing payload")
	}
	if block.Block.Slot != envelope.Payload.SlotNumber {
		return fmt.Errorf("block slot %d != envelope.payload.slot_number %d",
			block.Block.Slot, envelope.Payload.SlotNumber)
	}

	// Get the bid from the block
	bid := block.Block.Body.GetSignedExecutionPayloadBid()
	if bid == nil || bid.Message == nil {
		return errors.New("block missing signed_execution_payload_bid")
	}

	// Validate envelope.builder_index == bid.builder_index
	if envelope.BuilderIndex != bid.Message.BuilderIndex {
		return fmt.Errorf("envelope builder_index %d != bid builder_index %d",
			envelope.BuilderIndex, bid.Message.BuilderIndex)
	}

	// Validate payload.block_hash == bid.block_hash
	if envelope.Payload.BlockHash != bid.Message.BlockHash {
		return fmt.Errorf("payload block_hash %v != bid block_hash %v",
			envelope.Payload.BlockHash, bid.Message.BlockHash)
	}

	// Validate hash_tree_root(envelope.execution_requests) == bid.execution_requests_root
	if envelope.ExecutionRequests == nil {
		return errors.New("envelope missing execution_requests")
	}
	if envelope.ExecutionRequests.Version() != block.Version() {
		return fmt.Errorf("envelope execution requests version %d does not match block version %d",
			envelope.ExecutionRequests.Version(), block.Version())
	}
	requestsRoot, err := envelope.ExecutionRequests.HashSSZ()
	if err != nil {
		return fmt.Errorf("failed to hash execution_requests: %w", err)
	}
	if requestsRoot != bid.Message.ExecutionRequestsRoot {
		return fmt.Errorf("execution_requests root %v != bid execution_requests_root %v",
			requestsRoot, bid.Message.ExecutionRequestsRoot)
	}
	return nil
}

func (f *ForkChoiceStore) validateEnvelopeAgainstBlockInternal(
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	block *cltypes.SignedBeaconBlock,
	blockState abstract.BeaconState,
	commitmentsValidated bool,
) error {
	if err := validateEnvelopeAgainstBlockStateFree(signedEnvelope, block); err != nil {
		return err
	}
	envelope := signedEnvelope.Message
	if !commitmentsValidated {
		if err := cltypes.ValidateExecutionPayloadEnvelopeCommitments(f.beaconCfg, block, signedEnvelope); err != nil {
			return fmt.Errorf("invalid execution payload envelope commitments: %w", err)
		}
	}

	// Validate envelope.parent_beacon_block_root == state.latest_block_header.parent_root
	if blockState != nil {
		latestBlockHeader := blockState.LatestBlockHeader()
		if envelope.ParentBeaconBlockRoot != latestBlockHeader.ParentRoot {
			return fmt.Errorf("envelope parent_beacon_block_root %v != latest_block_header parent_root %v",
				envelope.ParentBeaconBlockRoot, latestBlockHeader.ParentRoot)
		}
	}

	// Verify builder signature
	if err := f.verifyEnvelopeBuilderSignature(signedEnvelope, blockState, block.Block.Slot); err != nil {
		return fmt.Errorf("invalid builder signature: %w", err)
	}

	return nil
}

// verifyEnvelopeBuilderSignature verifies the builder's signature on the execution payload envelope.
// If builder_index is BUILDER_INDEX_SELF_BUILD, the proposer's pubkey is used; otherwise the builder's pubkey.
func (f *ForkChoiceStore) verifyEnvelopeBuilderSignature(
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	blockState abstract.BeaconState,
	blockSlot uint64,
) error {
	pk, err := EnvelopeSignerPubkey(blockState, signedEnvelope.Message.BuilderIndex, blockState.LatestBlockHeader().ProposerIndex)
	if err != nil {
		return err
	}

	// Get domain for builder signature
	epoch := state.GetEpochAtSlot(f.beaconCfg, blockSlot)
	domain, err := blockState.GetDomain(f.beaconCfg.DomainBeaconBuilder, epoch)
	if err != nil {
		return fmt.Errorf("failed to get domain: %w", err)
	}

	return VerifyEnvelopeSignature(signedEnvelope, domain, pk)
}

func EnvelopeSignerPubkey(beaconState abstract.BeaconState, builderIndex, proposerIndex uint64) (pk [48]byte, err error) {
	if builderIndex == clparams.BuilderIndexSelfBuild {
		// Self-build: use the proposer's pubkey
		validator, err := beaconState.ValidatorForValidatorIndex(int(proposerIndex))
		if err != nil {
			return pk, fmt.Errorf("failed to get proposer validator: %w", err)
		}
		return validator.PublicKey(), nil
	}
	// Builder: use the builder's pubkey
	builders := beaconState.GetBuilders()
	if builders == nil {
		return pk, errors.New("builders not found in state")
	}
	if builderIndex >= uint64(builders.Len()) {
		return pk, fmt.Errorf("builder index %d out of range (max: %d)", builderIndex, builders.Len())
	}
	builder := builders.Get(int(builderIndex))
	if builder == nil {
		return pk, errors.New("builder not found")
	}
	return builder.Pubkey, nil
}

func EnvelopeSignerAtHead(beaconCfg *clparams.BeaconChainConfig, head abstract.BeaconState, builderIndex, proposerIndex, slot uint64) (pk [48]byte, domain []byte, err error) {
	if pk, err = EnvelopeSignerPubkey(head, builderIndex, proposerIndex); err != nil {
		return pk, nil, err
	}
	domain, err = fork.ComputeDomainAtEpoch(beaconCfg, beaconCfg.DomainBeaconBuilder, state.GetEpochAtSlot(beaconCfg, slot), head.GenesisValidatorsRoot())
	return pk, domain, err
}

// VerifyEnvelopeSignature verifies the signature of the envelope message under the given domain.
func VerifyEnvelopeSignature(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, domain []byte, pk [48]byte) error {
	signingRoot, err := fork.ComputeSigningRoot(signedEnvelope.Message, domain)
	if err != nil {
		return fmt.Errorf("failed to compute signing root: %w", err)
	}

	valid, err := blsVerify(signedEnvelope.Signature[:], signingRoot[:], pk[:])
	if fault := eth2.EnvelopeSignatureFault(valid, err); fault != nil {
		return fmt.Errorf("invalid signature: %w", fault)
	}
	if err != nil {
		return fmt.Errorf("signature verification error: %w", err)
	}

	return nil
}

// checkDataAvailability checks if blob data is available for the execution payload.
// For GLOAS, blob_kzg_commitments are in the committed bid, not directly in BeaconBlock.
// Returns nil if data is available, ErrEIP7594ColumnDataNotAvailable if not available yet.
func (f *ForkChoiceStore) checkDataAvailability(
	block *cltypes.SignedBeaconBlock,
	beaconBlockRoot common.Hash,
) error {
	// Get committed bid from the block
	committedBid := block.Block.Body.GetSignedExecutionPayloadBid()
	if committedBid == nil || committedBid.Message == nil {
		// No bid means no blobs to check
		return nil
	}

	blobCommitments := &committedBid.Message.BlobKzgCommitments
	if blobCommitments.Len() == 0 {
		// No blobs to check
		return nil
	}

	if f.peerDas == nil {
		return ErrEIP7594ColumnDataNotAvailable
	}
	// Check PeerDAS data availability
	// Note: Unlike OnBlock, we don't skip this check even if EL has blobs,
	// because we need to ensure blobs are stored in CL's blob storage for beacon API.
	available, err := f.peerDas.IsDataAvailable(block.Block.Slot, beaconBlockRoot)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrExecutionPayloadColumnRead, err)
	}
	if !available {
		if f.syncedDataManager.Syncing() {
			// During sync, return error immediately to retry later
			return ErrEIP7594ColumnDataNotAvailable
		}
		// Not syncing - schedule deferred column data sync
		if err := f.peerDas.SyncColumnDataLater(block); err != nil {
			log.Warn("checkDataAvailability: failed to schedule deferred column data sync",
				"slot", block.Block.Slot, "beaconBlockRoot", beaconBlockRoot, "err", err)
		}
		// Return error so envelope can be queued for later processing
		return ErrEIP7594ColumnDataNotAvailable
	}

	return nil
}

// validatePayloadWithEL checks the payload with the EL after consensus and local blob validation.
func (f *ForkChoiceStore) validatePayloadWithEL(
	ctx context.Context,
	envelope *cltypes.ExecutionPayloadEnvelope,
	block *cltypes.SignedBeaconBlock,
	beaconBlockRoot common.Hash,
) (execution_client.PayloadStatus, error) {
	if f.engine == nil {
		return execution_client.PayloadStatusNone, nil
	}

	versionedHashes, err := executionPayloadVersionedHashes(block)
	if err != nil {
		return execution_client.PayloadStatusNone, err
	}

	// Get execution requests list
	var executionRequestsList []hexutil.Bytes
	if envelope.ExecutionRequests != nil {
		executionRequestsList = cltypes.GetExecutionRequestsList(f.beaconCfg, envelope.ExecutionRequests)
	}
	if executionRequestsList == nil {
		executionRequestsList = []hexutil.Bytes{}
	}

	// Call NewPayload to validate execution payload with EL
	parentBlockRoot := block.Block.ParentRoot
	payloadStatus, err := f.newPayloadWhileYieldingForkChoiceLock(ctx, envelope.Payload, &parentBlockRoot, versionedHashes, executionRequestsList)
	log.Trace("[validatePayloadWithEL] NewPayload", "status", payloadStatus, "beaconBlockRoot", beaconBlockRoot)
	return payloadStatus, err
}

func executionPayloadVersionedHashes(block *cltypes.SignedBeaconBlock) ([]common.Hash, error) {
	committedBid := block.Block.Body.GetSignedExecutionPayloadBid()
	if committedBid == nil || committedBid.Message == nil {
		return nil, errors.New("block missing execution payload bid")
	}
	return committedBid.Message.VersionedHashes(), nil
}

func (f *ForkChoiceStore) newPayloadWhileYieldingForkChoiceLock(
	ctx context.Context,
	payload *cltypes.Eth1Block,
	parentBlockRoot *common.Hash,
	versionedHashes []common.Hash,
	executionRequestsList []hexutil.Bytes,
) (execution_client.PayloadStatus, error) {
	f.mu.Unlock()
	defer f.mu.Lock()
	return f.withPayloadValidationAdmission(ctx, func() (execution_client.PayloadStatus, error) {
		return f.engine.NewPayload(ctx, payload, parentBlockRoot, versionedHashes, executionRequestsList)
	})
}

func (f *ForkChoiceStore) executionHashMarkedInvalid(executionBlockHash common.Hash) bool {
	if _, invalidated := f.invalidatedExecutionPayloads.Load(executionBlockHash); invalidated {
		return true
	}
	if f.inFlightInvalidPayloads != nil {
		if _, invalidated := f.inFlightInvalidPayloads.Load(executionBlockHash); invalidated {
			return true
		}
	}
	if f.executionPayloadStatus == nil {
		return false
	}
	status, ok := f.executionPayloadStatus.Get(executionBlockHash)
	return ok && status == execution_client.PayloadStatusInvalidated
}

// rootMarkedInvalid reports whether the payload for this beacon root is already known bad.
func (f *ForkChoiceStore) rootMarkedInvalid(blockRoot common.Hash) bool {
	if f.payloadStatusByRoot == nil {
		return false
	}
	status, ok := f.payloadStatusByRoot.Get(blockRoot)
	return ok && status == execution_client.PayloadStatusInvalidated
}

// newPayloadForBlockWhileYieldingForkChoiceLock validates a pre-Gloas block's payload with
// the EL without holding f.mu. stillAdmissible is best effort: it runs under a read lock
// when that lock is free and is skipped when it is not, so the admission token is never
// held waiting on f.mu. Verdicts it accepts reach the status caches before the token is
// released, so a queued caller can short-circuit instead of re-asking the EL.
func (f *ForkChoiceStore) newPayloadForBlockWhileYieldingForkChoiceLock(
	ctx context.Context,
	blockRoot common.Hash,
	stillAdmissible func() error,
	derivedExecutionHash func() (common.Hash, bool),
	payload *cltypes.Eth1Block,
	parentBlockRoot *common.Hash,
	versionedHashes []common.Hash,
	executionRequestsList []hexutil.Bytes,
	join func(),
) (execution_client.PayloadStatus, common.Hash, error) {
	var publishedInvalidHash common.Hash
	f.mu.Unlock()
	defer f.mu.Lock()
	if join != nil {
		// This defer runs first, so waiting for prepare never holds f.mu.
		defer join()
	}
	status, err := f.withPayloadValidationAdmission(ctx, func() (execution_client.PayloadStatus, error) {
		// The wait for the token can be long enough for the block to go stale. The check
		// needs f.mu, but this owns the global token, so never wait for it: whoever holds
		// the lock may be in a slow EL call of its own and every payload would queue
		// behind that. Skipping costs an EL round trip plus the status and optimistic
		// entries the caller records before its own re-check rejects the block.
		if f.mu.TryRLock() {
			err := stillAdmissible()
			f.mu.RUnlock()
			if err != nil {
				return execution_client.PayloadStatusNone, err
			}
		}
		// Invalid is terminal and outranks a validated marker, matching markPayloadStatus.
		// The claimed hash is safe to read: only derived hashes are ever written, so a hit
		// means this payload really is the one the EL rejected.
		if f.rootMarkedInvalid(blockRoot) || f.executionHashMarkedInvalid(payload.BlockHash) {
			return execution_client.PayloadStatusInvalidated, nil
		}
		if f.verifiedExecutionPayload != nil && f.verifiedExecutionPayload.Contains(blockRoot) {
			return execution_client.PayloadStatusValidated, nil
		}
		status, err := f.engine.NewPayload(ctx, payload, parentBlockRoot, versionedHashes, executionRequestsList)
		switch status {
		case execution_client.PayloadStatusValidated:
			// A VALID status alongside an error is contradictory; the caller rejects it.
			// A root invalidated during the call stays invalid, so do not revive it.
			if err == nil && f.verifiedExecutionPayload != nil && !f.rootMarkedInvalid(blockRoot) {
				f.verifiedExecutionPayload.Add(blockRoot, struct{}{})
			}
		case execution_client.PayloadStatusInvalidated:
			// Cache nothing unless the request named its own payload. A mismatched hash is
			// rejected for naming the wrong payload, which says nothing about the content
			// of either one, and a root verdict cached here is later promoted to the
			// claimed hash by the caller's early invalid branch.
			executionHash, derived := derivedExecutionHash()
			if !derived || executionHash != payload.BlockHash {
				break
			}
			// Both clients report INVALID with the reason attached, so this cannot be
			// gated on err.
			if f.payloadStatusByRoot != nil {
				f.payloadStatusByRoot.Add(blockRoot, status)
			}
			if f.executionPayloadStatus != nil {
				f.executionPayloadStatus.Add(executionHash, status)
			}
			if f.inFlightInvalidPayloads != nil {
				f.inFlightInvalidPayloads.Store(executionHash, struct{}{})
				publishedInvalidHash = executionHash
			}
		}
		return status, err
	})
	return status, publishedInvalidHash, err
}

func (f *ForkChoiceStore) validateEnvelopePersistenceCommitmentsWhileYieldingForkChoiceLock(
	block *cltypes.SignedBeaconBlock,
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	validatePayload bool,
) error {
	return f.withForkChoiceLockYielded(func() error {
		return f.validateEnvelopePersistenceCommitments(block, signedEnvelope, validatePayload)
	})
}

func (f *ForkChoiceStore) withForkChoiceLockYielded(run func() error) error {
	f.mu.Unlock()
	defer f.mu.Lock()
	return run()
}

func (f *ForkChoiceStore) validatePayloadHashFallbackLocked(blockRoot, executionBlockHash common.Hash, validate func() error) error {
	if err := f.withForkChoiceLockYielded(validate); err != nil {
		return err
	}
	return f.rejectKnownInvalidPayloadStatusLocked(execution_client.PayloadStatusNotValidated, blockRoot, executionBlockHash, payloadInEnvelope)
}

// Multiple beacon roots can claim the same execution hash. Verify that this payload
// produces the claimed hash before reusing a cached VALID verdict or recording INVALID.
// A completed NewPayload call with no status needs the same check before the envelope
// can be queued for retry. Cancellation leaves hash verification to a later attempt.
func (f *ForkChoiceStore) authenticatePayloadHashBeforeStatusProjectionLocked(
	payloadStatus execution_client.PayloadStatus,
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	block *cltypes.SignedBeaconBlock,
) error {
	envelope := signedEnvelope.Message
	blockRoot := envelope.BeaconBlockRoot
	executionBlockHash := envelope.Payload.BlockHash
	needsAuthentication := payloadStatus == execution_client.PayloadStatusNone || payloadStatus == execution_client.PayloadStatusInvalidated
	if !needsAuthentication && payloadStatus != execution_client.PayloadStatusValidated {
		needsAuthentication = f.payloadValidatedLocked(blockRoot, executionBlockHash)
	}
	if !needsAuthentication {
		return nil
	}
	if err := f.validatePayloadHashFallbackLocked(blockRoot, executionBlockHash, func() error {
		return cltypes.ValidateExecutionPayloadEnvelopeCommitments(f.beaconCfg, block, signedEnvelope)
	}); err != nil {
		if errors.Is(err, ErrInvalidExecutionPayloadEnvelope) {
			return err
		}
		return fmt.Errorf("%w: EL did not authenticate payload hash and local validation failed: %w", ErrInvalidExecutionPayloadEnvelope, err)
	}
	_, err := f.refreshEnvelopeBlockLocked(blockRoot)
	return err
}

func (f *ForkChoiceStore) withPayloadValidationAdmission(ctx context.Context, validate func() (execution_client.PayloadStatus, error)) (execution_client.PayloadStatus, error) {
	f.payloadValidationOnce.Do(func() {
		f.payloadValidationAdmission = make(chan struct{}, 1)
	})
	select {
	case f.payloadValidationAdmission <- struct{}{}:
		defer func() { <-f.payloadValidationAdmission }()
	case <-ctx.Done():
		return execution_client.PayloadStatusNone, fmt.Errorf("%w: %w", ErrPayloadValidationInterrupted, ctx.Err())
	}
	timeStartExec := time.Now()
	defer monitor.ObserveNewPayloadTime(timeStartExec)
	status, err := validate()
	if execution_client.ValidationInterrupted(ctx, status, err) {
		return status, fmt.Errorf("%w: %w", ErrPayloadValidationInterrupted, err)
	}
	return status, err
}

// NewPayloadWithAdmission serializes NewPayload calls from fork choice and sync retries.
// ErrPayloadValidationInterrupted means there is no verdict to record. For a Gloas
// verdict, pass both the status and the error to RecordGloasPayloadResult.
// PayloadStatusInvalidated with misc.ErrMismatchBlobHashes means the transactions disagree
// with this bid's blob commitments. Other bids may still use the same execution hash.
func (f *ForkChoiceStore) NewPayloadWithAdmission(
	ctx context.Context,
	payload *cltypes.Eth1Block,
	parentBlockRoot *common.Hash,
	versionedHashes []common.Hash,
	executionRequestsList []hexutil.Bytes,
) (execution_client.PayloadStatus, error) {
	if f.engine == nil {
		return execution_client.PayloadStatusNone, errors.New("execution client is not configured")
	}
	if payload != nil {
		finishImport := f.BeginPayloadImport(payload.SlotNumber)
		defer finishImport()
	}
	return f.withPayloadValidationAdmission(ctx, func() (execution_client.PayloadStatus, error) {
		// Stored envelopes may predate local blob validation. Detect mismatches here
		// because remote Engine API responses lose Go error identity.
		if payload != nil && payload.Version() >= clparams.GloasVersion && versionedHashes != nil {
			blobErr := ValidatePayloadBlobHashes(payload, versionedHashes)
			if errors.Is(blobErr, misc.ErrMismatchBlobHashes) {
				// A mismatch can reject this root's envelope only after we verify the claimed block hash.
				requestsHash := cltypes.ComputeExecutionRequestHash(executionRequestsList)
				if _, headerErr := payload.RlpHeader(parentBlockRoot, requestsHash, nil); headerErr != nil {
					return execution_client.PayloadStatusInvalidated, headerErr
				}
				execution_client.ScheduleBlockPurgeIfBlobsInvalid(f.engine, payload)
			}
			if blobErr != nil {
				return execution_client.PayloadStatusInvalidated, blobErr
			}
		}
		return f.engine.NewPayload(ctx, payload, parentBlockRoot, versionedHashes, executionRequestsList)
	})
}

// HoldGossipEnvelope keeps a validated copy for duplicates only if its blob hashes match the bid.
func HoldGossipEnvelope(store ForkChoiceStorageWriter, block *cltypes.SignedBeaconBlock, signed *cltypes.SignedExecutionPayloadEnvelope) bool {
	hashes, err := executionPayloadVersionedHashes(block)
	if err != nil || ValidatePayloadBlobHashes(signed.Message.Payload, hashes) != nil {
		return false
	}
	store.RecordGossipEnvelope(signed)
	return true
}

// ValidatePayloadBlobHashes compares the transaction blob hashes with versionedHashes in order.
// It returns misc.ErrMismatchBlobHashes for a mismatch, or a transaction decoding error.
// Callers must authenticate the payload's block hash before recording either error as a terminal failure.
func ValidatePayloadBlobHashes(payload *cltypes.Eth1Block, versionedHashes []common.Hash) error {
	actualHashes, err := types.BlobHashesFromTransactionsBinary(payload.Transactions.UnderlyngReference())
	if err != nil {
		return err
	}
	if !slices.Equal(actualHashes, versionedHashes) {
		return misc.ErrMismatchBlobHashes
	}
	return nil
}

// validateEnvelopeHashesLocked expects consensus checks to have passed and the signature
// on a received envelope to have been verified. It checks the payload's claimed block hash
// before recording a blob error as a terminal verdict. When validation was
// delegated to the engine, authenticate the hash locally for timing only.
func (f *ForkChoiceStore) validateEnvelopeHashesLocked(
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	block *cltypes.SignedBeaconBlock,
	verifyReceiptHash bool,
) (*cltypes.SignedBeaconBlock, bool, error) {
	envelope := signedEnvelope.Message
	root := envelope.BeaconBlockRoot
	versionedHashes, err := executionPayloadVersionedHashes(block)
	if err != nil {
		return nil, false, err
	}
	hashValid := true
	var blobErr error
	hashErr := f.withForkChoiceLockYielded(func() error {
		blobErr = ValidatePayloadBlobHashes(envelope.Payload, versionedHashes)
		if blobErr == nil {
			// The engine gives the verdict on the block hash, but only after an attestation may need the time.
			if verifyReceiptHash {
				hashValid = f.validateGossipPayloadHash(envelope) == nil
			}
			return nil
		}
		if err := cltypes.ValidateExecutionPayloadEnvelopeCommitments(f.beaconCfg, block, signedEnvelope); err != nil {
			return err
		}
		execution_client.ScheduleBlockPurgeIfBlobsInvalid(f.engine, envelope.Payload)
		return nil
	})
	block, err = f.refreshEnvelopeBlockLocked(root)
	if err != nil {
		return nil, false, fmt.Errorf("failed to refresh block after blob validation: %w", err)
	}
	if hashErr != nil {
		return nil, false, fmt.Errorf("%w: local payload hash validation failed: %w", ErrInvalidExecutionPayloadEnvelope, hashErr)
	}
	if blobErr != nil {
		f.recordGloasPayloadResultLocked(root, envelope.Payload, execution_client.PayloadStatusInvalidated, blobErr)
		return nil, false, fmt.Errorf("%w: local blob validation failed: %w", ErrInvalidExecutionPayloadEnvelope, blobErr)
	}
	if err := f.rejectKnownInvalidPayloadStatusLocked(execution_client.PayloadStatusNotValidated, root, envelope.Payload.BlockHash, payloadInEnvelope); err != nil {
		return nil, false, err
	}
	return block, hashValid, nil
}

// RecordGloasPayloadResult returns the status fork choice will use. A cached VALID
// survives an optimistic reply, and a known invalid parent makes its child INVALIDATED.
// The boolean is false if the beacon root is no longer retained or its envelope was rejected.
func (f *ForkChoiceStore) RecordGloasPayloadResult(root common.Hash, payload *cltypes.Eth1Block, status execution_client.PayloadStatus, validationErr error) (execution_client.PayloadStatus, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.recordGloasPayloadResultLocked(root, payload, status, validationErr)
}

func (f *ForkChoiceStore) recordGloasPayloadResultLocked(root common.Hash, payload *cltypes.Eth1Block, status execution_client.PayloadStatus, validationErr error) (execution_client.PayloadStatus, bool) {
	// On first import, a null latestValidHash can mean this bid's versioned hashes or
	// execution requests are wrong. After optimistic import, INVALID applies to the
	// payload and its tracked execution descendants.
	if errors.Is(validationErr, misc.ErrMismatchBlobHashes) ||
		(errors.Is(validationErr, execution_client.ErrInvalidEnvelope) && !f.optimisticallyImportedEnvelopeLocked(root, payload.BlockHash)) {
		f.rejectEnvelopeLocked(root)
		return execution_client.PayloadStatusNone, false
	}
	source := payloadInEnvelope
	if status == execution_client.PayloadStatusNotValidated && validationErr == nil {
		source = envelopeAcceptedByEL
	}
	return f.applyGloasPayloadStatusLocked(root, payload, status, validationErr, source)
}

// RestoreGloasPayloadStatus restores a stored envelope's status and gas limit without
// treating local availability or a cached status as a new EL verdict for this beacon root.
func (f *ForkChoiceStore) RestoreGloasPayloadStatus(root common.Hash, payload *cltypes.Eth1Block, status execution_client.PayloadStatus) (execution_client.PayloadStatus, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.applyGloasPayloadStatusLocked(root, payload, status, nil, payloadInEnvelope)
}

func (f *ForkChoiceStore) applyGloasPayloadStatusLocked(root common.Hash, payload *cltypes.Eth1Block, status execution_client.PayloadStatus, validationErr error, source payloadSource) (execution_client.PayloadStatus, bool) {
	if f.executionHashMarkedInvalid(payload.ParentHash) {
		status = execution_client.PayloadStatusInvalidated
	} else if status == execution_client.PayloadStatusNotValidated && f.payloadValidatedLocked(root, payload.BlockHash) {
		status = execution_client.PayloadStatusValidated
	}
	effective, retained := f.markPayloadStatusIfRetainedLocked(root, payload.BlockHash, status, source)
	if !retained {
		return effective, false
	}
	f.cacheExecutionPayloadGasLimit(root, payload)
	switch effective {
	case execution_client.PayloadStatusNotValidated:
		f.trackOptimisticPayloadLocked(root, payload, source)
	case execution_client.PayloadStatusValidated:
		f.validateOptimisticPayloadChainLocked(payload)
		f.validateAncestorsLocked(root)
	case execution_client.PayloadStatusInvalidated:
		f.invalidateGloasPayloadLocked(payload, validationErr)
	}
	return effective, true
}

// An invalid payload carried in a beacon block also invalidates its header.
// With a separate envelope, the block's EMPTY variant can remain viable.
type payloadSource uint8

const (
	payloadInBeaconBlock payloadSource = iota
	payloadInEnvelope
	// An optimistic NewPayload reply applies to this beacon root. Another bid can
	// use the same hash, and checkpoint sync can store an envelope before the EL replies.
	envelopeAcceptedByEL
)

type optimisticPayload struct {
	parentHash common.Hash
	roots      map[common.Hash]payloadSource // keyed by beacon block root
}

func (f *ForkChoiceStore) optimisticallyImportedEnvelopeLocked(root, hash common.Hash) bool {
	entry, ok := f.optimisticPayloads.Load(hash)
	return ok && entry.(*optimisticPayload).roots[root] == envelopeAcceptedByEL && f.forkGraph.HasEnvelope(root)
}

func (f *ForkChoiceStore) trackOptimisticPayloadLocked(root common.Hash, payload *cltypes.Eth1Block, source payloadSource) {
	if entry, ok := f.optimisticPayloads.Load(payload.BlockHash); ok {
		roots := entry.(*optimisticPayload).roots
		if roots[root] != envelopeAcceptedByEL {
			roots[root] = source
		}
		return
	}
	f.optimisticPayloads.Store(payload.BlockHash, &optimisticPayload{
		parentHash: payload.ParentHash,
		roots:      map[common.Hash]payloadSource{root: source},
	})
}

func (f *ForkChoiceStore) validateOptimisticPayloadChainLocked(payload *cltypes.Eth1Block) {
	f.resolveOptimisticPayloadLocked(payload.BlockHash, execution_client.PayloadStatusValidated)
	for parent := payload.ParentHash; ; {
		next, found := f.optimisticPayloads.Load(parent)
		if !found {
			return
		}
		f.resolveOptimisticPayloadLocked(parent, execution_client.PayloadStatusValidated)
		parent = next.(*optimisticPayload).parentHash
	}
}

func (f *ForkChoiceStore) invalidateGloasPayloadLocked(payload *cltypes.Eth1Block, validationErr error) {
	// Retain the parent link even when INVALID is the first verdict for this payload.
	f.invalidatedExecutionPayloads.Store(payload.BlockHash, &optimisticPayload{parentHash: payload.ParentHash})

	// Include the ancestors back to the child of latestValidHash only if the
	// retained links reach it. An unknown latestValidHash invalidates just the
	// reported payload and its descendants.
	invalidHashes := []common.Hash{payload.BlockHash}
	if invalid, ok := errors.AsType[*execution_client.InvalidPayloadError](validationErr); ok {
		visited := make(map[common.Hash]bool)
		for parent := payload.ParentHash; parent != invalid.LatestValidHash; {
			entry, ok := f.optimisticPayloads.Load(parent)
			if !ok {
				// A previous verdict can move a link out of the optimistic set.
				entry, _ = f.invalidatedExecutionPayloads.Load(parent)
			}
			next, _ := entry.(*optimisticPayload)
			if next == nil || visited[parent] {
				invalidHashes = invalidHashes[:1]
				break
			}
			visited[parent] = true
			invalidHashes = append(invalidHashes, parent)
			parent = next.parentHash
		}
	}
	f.invalidateOptimisticPayloadsLocked(invalidHashes)
}

// Each invalid execution hash cuts off its optimistic descendants across beacon roots and forks.
func (f *ForkChoiceStore) invalidateOptimisticPayloadsLocked(pending []common.Hash) {
	childrenByParent := make(map[common.Hash][]common.Hash)
	f.optimisticPayloads.Range(func(hash, entry any) bool {
		parent := entry.(*optimisticPayload).parentHash
		childrenByParent[parent] = append(childrenByParent[parent], hash.(common.Hash))
		return true
	})
	var invalid []common.Hash
	for len(pending) != 0 {
		hash := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if _, optimistic := f.optimisticPayloads.Load(hash); optimistic {
			invalid = append(invalid, hash)
		}
		pending = append(pending, childrenByParent[hash]...)
		delete(childrenByParent, hash)
	}
	f.recordInvalidHashesLocked(invalid)
	for _, hash := range invalid {
		f.resolveOptimisticPayloadLocked(hash, execution_client.PayloadStatusInvalidated)
	}
}

func (f *ForkChoiceStore) resolveOptimisticPayloadLocked(hash common.Hash, status execution_client.PayloadStatus) {
	entry, ok := f.optimisticPayloads.Load(hash)
	if !ok {
		return
	}
	payload := entry.(*optimisticPayload)
	for root, source := range payload.roots {
		f.markPayloadStatusIfRetainedLocked(root, hash, status, source)
		if source != payloadInBeaconBlock {
			continue
		}
		switch status {
		case execution_client.PayloadStatusValidated:
			f.optimisticStore.ValidateChain(root)
		case execution_client.PayloadStatusInvalidated:
			f.optimisticStore.InvalidateSubtree(root)
		}
	}
	if status == execution_client.PayloadStatusInvalidated {
		payload.roots = nil
		f.invalidatedExecutionPayloads.Store(hash, payload)
	} else if f.executionPayloadStatus != nil && !f.executionHashMarkedInvalid(hash) {
		f.executionPayloadStatus.Add(hash, status)
	}
	f.optimisticPayloads.Delete(hash)
}

func (f *ForkChoiceStore) pruneOptimisticPayloads() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.optimisticStore.PruneRoots(func(root common.Hash) bool {
		_, retained := f.forkGraph.GetHeader(root)
		return !retained
	})

	linksToPrune := make(map[common.Hash]*optimisticPayload)
	hashOnlyVerdictsToPrune := make(map[common.Hash]struct{})
	collect := func(key, entry any) bool {
		hash := key.(common.Hash)
		if link, ok := entry.(*optimisticPayload); ok {
			linksToPrune[hash] = link
		} else if entry == nil && len(f.executionPayloadRoots[hash]) == 0 {
			hashOnlyVerdictsToPrune[hash] = struct{}{}
		}
		return true
	}
	f.optimisticPayloads.Range(collect)
	f.invalidatedExecutionPayloads.Range(collect)
	if len(linksToPrune) == 0 && len(hashOnlyVerdictsToPrune) == 0 {
		return
	}
	keepChain := func(hash common.Hash) {
		for {
			link, ok := linksToPrune[hash]
			if !ok {
				return
			}
			delete(linksToPrune, hash)
			hash = link.parentHash
		}
	}
	if bid := f.anchorExecutionPayloadBid; bid != nil {
		keepChain(bid.BlockHash)
		keepChain(bid.ParentBlockHash)
	}
	// An EMPTY node can still build on a payload whose beacon block was pruned.
	f.forkGraph.RangeRetainedBlocks(func(_ common.Hash, block *cltypes.BeaconBlock) {
		if bid := block.Body.SignedExecutionPayloadBid; bid != nil && bid.Message != nil {
			keepChain(bid.Message.BlockHash)
			keepChain(bid.Message.ParentBlockHash)
		} else if payload := block.Body.ExecutionPayload; payload != nil {
			delete(hashOnlyVerdictsToPrune, payload.BlockHash)
			keepChain(payload.BlockHash)
			keepChain(payload.ParentHash)
		}
	})
	if len(f.blockImportsInFlight) != 0 {
		for hash, link := range linksToPrune {
			for root := range link.roots {
				if _, importing := f.blockImportsInFlight[root]; importing {
					keepChain(hash)
					break
				}
			}
		}
	}
	for hash := range hashOnlyVerdictsToPrune {
		f.invalidatedExecutionPayloads.Delete(hash)
	}
	for hash, link := range linksToPrune {
		switch {
		case link.roots != nil:
			f.optimisticPayloads.Delete(hash)
		case len(f.executionPayloadRoots[hash]) != 0:
			// Drop the unreachable parent link. An in-flight import of a cached beacon
			// root can still need the INVALID verdict.
			f.invalidatedExecutionPayloads.Store(hash, nil)
		default:
			f.invalidatedExecutionPayloads.Delete(hash)
		}
	}
}

func (f *ForkChoiceStore) applyPayloadValidationResultLocked(
	payloadStatus execution_client.PayloadStatus,
	validationErr error,
	envelope *cltypes.ExecutionPayloadEnvelope,
) error {
	beaconBlockRoot := envelope.BeaconBlockRoot
	executionBlockHash := envelope.Payload.BlockHash
	if err := validatePayloadValidationResult(payloadStatus, validationErr); err != nil {
		return err
	}
	if err := f.rejectKnownInvalidPayloadStatusLocked(payloadStatus, beaconBlockRoot, executionBlockHash, payloadInEnvelope); err != nil {
		return err
	}
	if payloadStatus != execution_client.PayloadStatusValidated && payloadStatus != execution_client.PayloadStatusInvalidated && f.payloadValidatedLocked(beaconBlockRoot, executionBlockHash) {
		f.markPayloadStatusIfRetainedLocked(beaconBlockRoot, executionBlockHash, execution_client.PayloadStatusValidated, payloadInEnvelope)
		return nil
	}
	if payloadStatus == execution_client.PayloadStatusNone {
		// SYNCING and ACCEPTED allow optimistic import. With no usable verdict from the EL
		// or the cache, a new envelope must wait for another NewPayload call before persistence.
		return fmt.Errorf("%w: %w", ErrIgnore, errors.Join(ErrNewPayloadNoStatus, validationErr))
	}
	var retained bool
	payloadStatus, retained = f.recordGloasPayloadResultLocked(beaconBlockRoot, envelope.Payload, payloadStatus, validationErr)
	if !retained {
		if f.IsEnvelopeRejected(beaconBlockRoot) {
			return fmt.Errorf("%w: execution engine rejected the envelope", ErrInvalidExecutionPayloadEnvelope)
		}
		return fmt.Errorf("%w: block disappeared during payload validation for beacon_block_root %v", ErrIgnore, beaconBlockRoot)
	}

	switch payloadStatus {
	case execution_client.PayloadStatusNotValidated:
		log.Trace("validatePayloadWithEL: payload is not validated yet", "beaconBlockRoot", beaconBlockRoot)
	case execution_client.PayloadStatusInvalidated:
		log.Warn("validatePayloadWithEL: payload is invalid", "beaconBlockRoot", beaconBlockRoot, "err", validationErr)
		return fmt.Errorf("%w: execution payload is invalid", ErrInvalidExecutionPayloadEnvelope)
	case execution_client.PayloadStatusValidated:
		log.Trace("validatePayloadWithEL: payload is validated", "beaconBlockRoot", beaconBlockRoot)
	}

	return nil
}

func validatePayloadValidationResult(payloadStatus execution_client.PayloadStatus, validationErr error) error {
	if validationErr != nil && payloadStatus != execution_client.PayloadStatusNone && payloadStatus != execution_client.PayloadStatusInvalidated {
		return fmt.Errorf("validatePayloadWithEL: newPayload failed: %w", validationErr)
	}
	if payloadStatus < execution_client.PayloadStatusNone || payloadStatus > execution_client.PayloadStatusValidated {
		return fmt.Errorf("validatePayloadWithEL: unexpected payload status %d", payloadStatus)
	}
	return nil
}

func (f *ForkChoiceStore) rejectKnownInvalidPayloadStatusLocked(payloadStatus execution_client.PayloadStatus, blockRoot, executionBlockHash common.Hash, location payloadSource) error {
	if f.IsEnvelopeRejected(blockRoot) {
		return fmt.Errorf("%w: envelope previously rejected for root %x", ErrInvalidExecutionPayloadEnvelope, blockRoot)
	}
	if payloadStatus == execution_client.PayloadStatusInvalidated || !f.payloadInvalidatedLocked(blockRoot, executionBlockHash) {
		return nil
	}
	f.markPayloadStatusIfRetainedLocked(blockRoot, executionBlockHash, execution_client.PayloadStatusInvalidated, location)
	return fmt.Errorf("%w: execution payload was invalidated while validation was in progress", ErrInvalidExecutionPayloadEnvelope)
}

// A pre-Gloas verdict always applies to the reported payload and its execution descendants.
// Earlier payloads qualify only when their execution hashes lead back to latestValidHash
// without crossing finality or a validated payload. The ancestor walk stops at the
// justified chain because pre-Gloas fork choice starts its head search there.
func (f *ForkChoiceStore) invalidatePreGloasPayloadLocked(newPayloadErr error, invalidBlock *cltypes.BeaconBlock) error {
	invalidHashes := []common.Hash{invalidBlock.Body.ExecutionPayload.BlockHash}
	defer func() { f.invalidateOptimisticPayloadsLocked(invalidHashes) }()

	var invalidPayload *execution_client.InvalidPayloadError
	if !errors.As(newPayloadErr, &invalidPayload) {
		return nil
	}
	type ancestor struct {
		root  common.Hash
		block *cltypes.BeaconBlock
	}
	var ancestors []ancestor
	finalizedSlot := f.computeStartSlotAtEpoch(f.finalizedCheckpoint.Load().(solid.Checkpoint).Epoch)
	parentHash := invalidBlock.Body.ExecutionPayload.ParentHash
	for root := invalidBlock.ParentRoot; parentHash != invalidPayload.LatestValidHash; {
		block, ok := f.forkGraph.GetBlock(root)
		if !ok || block.Block.Body.ExecutionPayload == nil || block.Block.Body.ExecutionPayload.BlockHash != parentHash {
			return nil
		}
		if verified, _ := f.forkGraph.PayloadAccepted(root); verified || block.Block.Slot <= finalizedSlot || f.payloadValidatedLocked(root, parentHash) {
			return nil
		}
		ancestors = append(ancestors, ancestor{root, block.Block})
		parentHash = block.Block.Body.ExecutionPayload.ParentHash
		root = block.Block.ParentRoot
	}
	if len(ancestors) == 0 {
		return nil
	}
	justifiedChain := f.justifiedChainDownTo(ancestors[len(ancestors)-1].block.Slot)
	for i, a := range ancestors {
		if _, onJustifiedChain := justifiedChain[a.root]; onJustifiedChain {
			log.Error("[OnBlock] EL reports the justified checkpoint chain as invalid, keeping its blocks optimistic",
				"justifiedRoot", f.JustifiedCheckpoint().Root, "invalidAncestor", a.root, "latestValidHash", invalidPayload.LatestValidHash)
			ancestors = ancestors[:i]
			break
		}
		invalidHashes = append(invalidHashes, a.block.Body.ExecutionPayload.BlockHash)
	}
	f.recordInvalidHashesLocked(invalidHashes[1:])
	for _, a := range ancestors {
		f.markPayloadStatusLocked(a.root, a.block.Body.ExecutionPayload.BlockHash, execution_client.PayloadStatusInvalidated)
		if err := f.optimisticStore.InvalidateBlock(a.root, a.block); err != nil {
			return fmt.Errorf("failed to remove block from optimistic store: %w", err)
		}
	}
	return nil
}

// justifiedChainDownTo returns the justified root and its ancestors at or above slot.
func (f *ForkChoiceStore) justifiedChainDownTo(slot uint64) map[common.Hash]struct{} {
	chain := map[common.Hash]struct{}{}
	for root := f.JustifiedCheckpoint().Root; ; {
		header, ok := f.forkGraph.GetHeader(root)
		if !ok || header.Slot < slot {
			return chain
		}
		chain[root] = struct{}{}
		root = header.ParentRoot
	}
}

// rejectInvalidatedPayloadLocked rejects a pre-Gloas block whose payload is already known to be invalid.
func (f *ForkChoiceStore) rejectInvalidatedPayloadLocked(blockRoot common.Hash, block *cltypes.BeaconBlock) error {
	executionBlockHash := block.Body.ExecutionPayload.BlockHash
	if !f.payloadInvalidatedLocked(blockRoot, executionBlockHash) {
		return nil
	}
	f.markPayloadStatusLocked(blockRoot, executionBlockHash, execution_client.PayloadStatusInvalidated)
	if err := f.optimisticStore.InvalidateBlock(blockRoot, block); err != nil {
		return fmt.Errorf("failed to remove block from optimistic store: %w", err)
	}
	return invalidBlockError(errors.New("block is invalid"))
}

func (f *ForkChoiceStore) payloadInvalidatedLocked(blockRoot, executionBlockHash common.Hash) bool {
	return f.rootMarkedInvalid(blockRoot) || f.executionHashMarkedInvalid(executionBlockHash)
}

func (f *ForkChoiceStore) ExecutionPayloadInvalidated(blockRoot, executionBlockHash common.Hash) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.payloadInvalidatedLocked(blockRoot, executionBlockHash)
}

func (f *ForkChoiceStore) payloadValidatedLocked(blockRoot, executionBlockHash common.Hash) bool {
	if f.IsPayloadVerified(blockRoot) {
		return true
	}
	if f.payloadStatusByRoot != nil {
		if status, ok := f.payloadStatusByRoot.Get(blockRoot); ok && status == execution_client.PayloadStatusValidated {
			return true
		}
	}
	if f.executionPayloadStatus != nil {
		if status, ok := f.executionPayloadStatus.Get(executionBlockHash); ok && status == execution_client.PayloadStatusValidated {
			return true
		}
	}
	return false
}

// Another import can store the envelope while NewPayload runs without the fork-choice lock.
// A terminal verdict still applies to that payload. A (false, nil) result leaves an optimistic
// reply for the caller to record after it checks that the block is still retained.
func (f *ForkChoiceStore) applyTerminalPayloadValidationResultLocked(
	payloadStatus execution_client.PayloadStatus,
	validationErr error,
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	block *cltypes.SignedBeaconBlock,
	missingMode missingEnvelopeMode,
	enqueue func(common.Hash, *cltypes.SignedExecutionPayloadEnvelope) bool,
	caller string,
) (bool, error) {
	envelope := signedEnvelope.Message
	root := envelope.BeaconBlockRoot
	if errors.Is(validationErr, ErrPayloadValidationInterrupted) {
		// Cancellation gives no verdict. A new import queues the envelope if it still needs storing.
		if missingMode == queueMissingEnvelope && !f.forkGraph.HasEnvelope(root) {
			enqueue(root, signedEnvelope)
		}
		return false, validationErr
	}
	if err := validatePayloadValidationResult(payloadStatus, validationErr); err != nil {
		return false, err
	}
	if err := f.authenticatePayloadHashBeforeStatusProjectionLocked(payloadStatus, signedEnvelope, block); err != nil {
		if missingMode == queueMissingEnvelope && errors.Is(err, ErrIgnore) {
			enqueue(root, signedEnvelope)
		}
		return false, fmt.Errorf("%s: payload hash authentication failed: %w", caller, err)
	}
	if payloadStatus == execution_client.PayloadStatusNotValidated &&
		!f.payloadInvalidatedLocked(root, envelope.Payload.BlockHash) &&
		!f.payloadValidatedLocked(root, envelope.Payload.BlockHash) {
		return false, nil
	}
	err := f.applyPayloadValidationResultLocked(payloadStatus, validationErr, envelope)
	if errors.Is(err, ErrNewPayloadNoStatus) && missingMode == queueMissingEnvelope && !f.forkGraph.HasEnvelope(root) {
		enqueue(root, signedEnvelope)
	}
	return true, err
}

func (f *ForkChoiceStore) refreshEnvelopeBlockLocked(beaconBlockRoot common.Hash) (*cltypes.SignedBeaconBlock, error) {
	if f.IsEnvelopeRejected(beaconBlockRoot) {
		return nil, fmt.Errorf("%w: envelope previously rejected for root %x", ErrInvalidExecutionPayloadEnvelope, beaconBlockRoot)
	}
	block, ok := f.forkGraph.GetBlock(beaconBlockRoot)
	if !ok || block == nil {
		return nil, fmt.Errorf("%w: block disappeared during payload validation for beacon_block_root %v", ErrIgnore, beaconBlockRoot)
	}
	return block, nil
}

type missingEnvelopeMode bool

const (
	retryQueuedEnvelope  missingEnvelopeMode = false
	queueMissingEnvelope missingEnvelopeMode = true
)

// applyEnvelope processes envelope mutations under f.mu and yields it during validation.
// It returns true only when this call persists the envelope.
func (f *ForkChoiceStore) applyEnvelope(
	ctx context.Context,
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	checkBlobData bool,
	validatePayload bool,
	commitmentsValidated bool,
	missingMode missingEnvelopeMode,
	receivedAt time.Time,
) (bool, error) {
	if signedEnvelope.Message == nil {
		log.Warn("[applyEnvelope] received signed envelope with nil message")
		return false, fmt.Errorf("%w: signed envelope has nil message", ErrInvalidExecutionPayloadEnvelope)
	}

	if signedEnvelope.Message.Payload != nil && !f.forkGraph.HasEnvelope(signedEnvelope.Message.BeaconBlockRoot) {
		// Warm the payload root caches outside f.mu.
		_, _ = signedEnvelope.Message.Payload.HashSSZ()
	}
	var replayedState *state.CachingBeaconState
	var verifiedOffLock bool
	releaseValidation := func() {}
	if validatePayload && commitmentsValidated {
		var err error
		replayedState, verifiedOffLock, releaseValidation, err = f.replayAndVerifyEnvelopeOffLock(signedEnvelope)
		defer releaseValidation()
		if err != nil {
			if errors.Is(err, ErrExecutionPayloadEnvelopeStateUnavailable) {
				f.queuePendingEnvelope(signedEnvelope, missingMode, receivedAt)
			}
			return false, err
		}
	}
	f.mu.Lock()
	releaseValidation()
	defer f.mu.Unlock()

	return f.applyEnvelopeCoordinated(ctx, signedEnvelope, checkBlobData, validatePayload, commitmentsValidated, missingMode, receivedAt, replayedState, verifiedOffLock)
}

func (f *ForkChoiceStore) replayAndVerifyEnvelopeOffLock(
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
) (*state.CachingBeaconState, bool, func(), error) {
	noRelease := func() {}
	validate := func(block *cltypes.SignedBeaconBlock, blockState *state.CachingBeaconState) error {
		if err := f.validateEnvelopeAgainstBlockAfterCommitments(signedEnvelope, block, blockState); err != nil {
			return fmt.Errorf("%w: OnExecutionPayload: envelope validation failed: %w", ErrInvalidExecutionPayloadEnvelope, err)
		}
		return nil
	}
	root := signedEnvelope.Message.BeaconBlockRoot
	block, verified, err := func() (*cltypes.SignedBeaconBlock, bool, error) {
		f.mu.RLock()
		defer f.mu.RUnlock()
		if f.forkGraph.HasEnvelope(root) {
			return nil, false, nil
		}
		block, ok := f.forkGraph.GetBlock(root)
		if !ok || block == nil {
			return nil, false, nil
		}
		if current := f.forkGraph.CurrentStateLocked(root); current != nil {
			err := validate(block, current)
			return block, err == nil, err
		}
		return block, false, nil
	}()
	if err != nil {
		return nil, false, noRelease, err
	}
	if block == nil {
		return nil, false, noRelease, nil
	}
	if verified {
		return nil, true, noRelease, nil
	}

	validation := f.envelopeValidationSemaphore()
	validation <- struct{}{}
	releaseValidation := sync.OnceFunc(func() { <-validation })
	releaseOnReturn := true
	defer func() {
		if releaseOnReturn {
			releaseValidation()
		}
	}()
	if f.forkGraph.HasEnvelope(root) {
		return nil, false, noRelease, nil
	}

	blockState, err := f.forkGraph.ReplayState(root)
	if err != nil {
		return nil, false, noRelease, fmt.Errorf("%w: OnExecutionPayload: failed to get block state: %w", errPendingEnvelopeAgeBounded, err)
	}
	if blockState == nil {
		return nil, false, noRelease, fmt.Errorf("%w: OnExecutionPayload: state unavailable for beacon_block_root %v", ErrExecutionPayloadEnvelopeStateUnavailable, root)
	}
	if err := validate(block, blockState); err != nil {
		return nil, false, noRelease, err
	}
	releaseOnReturn = false
	return blockState, true, releaseValidation, nil
}

// A bid's execution parent can be several beacon blocks back. Find the largest gas limit
// that parent permits. If the parent is unavailable, gossip uses the bid's gas limit
// as the bound for the transaction-count check.
func (f *ForkChoiceStore) maxPayloadGasLimit(block *cltypes.BeaconBlock) uint64 {
	bid := block.Body.SignedExecutionPayloadBid.Message
	for {
		parent, ok := f.forkGraph.GetBlock(block.ParentRoot)
		if !ok || parent == nil || parent.Block == nil || parent.Block.Slot >= block.Slot {
			return bid.GasLimit
		}
		block = parent.Block
		parentBid := block.Body.GetSignedExecutionPayloadBid()
		var gasLimit uint64
		if parentBid != nil && parentBid.Message != nil {
			if parentBid.Message.BlockHash != bid.ParentBlockHash {
				continue
			}
			gasLimit = parentBid.Message.GasLimit
		} else if payload := block.Body.ExecutionPayload; payload != nil && payload.BlockHash == bid.ParentBlockHash {
			gasLimit = payload.GasLimit
		} else {
			return bid.GasLimit
		}
		delta := max(gasLimit/1024, 1) - 1
		return gasLimit + min(delta, math.MaxUint64-gasLimit)
	}
}

func (f *ForkChoiceStore) validateGossipTransactions(block *cltypes.BeaconBlock, payload *cltypes.Eth1Block) error {
	if payload.Transactions.Len() == 0 {
		return nil
	}
	if block == nil || block.Body == nil || block.Body.SignedExecutionPayloadBid == nil || block.Body.SignedExecutionPayloadBid.Message == nil {
		return errors.New("missing execution payload bid")
	}
	if f.beaconCfg.MinTransactionGas == 0 || uint64(payload.Transactions.Len()) > f.maxPayloadGasLimit(block)/f.beaconCfg.MinTransactionGas {
		return errors.New("execution payload contains too many transactions")
	}
	for _, tx := range payload.Transactions.UnderlyngReference() {
		if len(tx) == 0 {
			return errors.New("execution payload contains an empty transaction")
		}
	}
	return nil
}

// Storage proves identity but sync can store an envelope without running gossip validation.
// A timing correction must not replay state or change the import result.
func (f *ForkChoiceStore) RecordKnownEnvelopeArrival(signed *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) {
	if receivedAt.IsZero() {
		return
	}
	root, payload := signed.Message.BeaconBlockRoot, signed.Message.Payload
	f.mu.RLock()
	defer f.mu.RUnlock()
	if payload.Transactions.Len() > 0 {
		block, ok := f.forkGraph.GetBlock(root)
		if !ok || block == nil || f.validateGossipTransactions(block.Block, payload) != nil {
			return
		}
	}
	f.recordValidatedEnvelopeArrivalLocked(signed, receivedAt)
}

func (f *ForkChoiceStore) validateGossipPayloadHash(envelope *cltypes.ExecutionPayloadEnvelope) error {
	requestsHash := cltypes.ComputeExecutionRequestHash(cltypes.GetExecutionRequestsList(f.beaconCfg, envelope.ExecutionRequests))
	_, err := envelope.Payload.RlpHeader(&envelope.ParentBeaconBlockRoot, requestsHash, nil)
	return err
}

func (f *ForkChoiceStore) ValidateExecutionPayloadEnvelopeForGossip(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error {
	if err := f.validateExecutionPayloadEnvelopeInput(signedEnvelope); err != nil {
		return err
	}
	root := signedEnvelope.Message.BeaconBlockRoot
	block, err := func() (*cltypes.SignedBeaconBlock, error) {
		f.mu.RLock()
		defer f.mu.RUnlock()
		block, ok := f.forkGraph.GetBlock(root)
		if !ok || block == nil || block.Block == nil {
			if f.forkGraph.IsBlockInvalid(root) {
				return nil, fmt.Errorf("beacon block %v failed validation", root)
			}
			return nil, envelopeDependencyError{fmt.Errorf("%w: beacon block %v is unavailable", ErrIgnore, root), ErrExecutionPayloadEnvelopeBlockUnavailable}
		}
		finalizedSlot := f.computeStartSlotAtEpoch(f.FinalizedCheckpoint().Epoch)
		if signedEnvelope.Message.Payload.SlotNumber < finalizedSlot {
			return nil, fmt.Errorf("%w: envelope slot %d is before finalized slot %d", ErrIgnore, signedEnvelope.Message.Payload.SlotNumber, finalizedSlot)
		}
		return block, nil
	}()
	if err != nil {
		return err
	}
	if err := validateEnvelopeAgainstBlockStateFree(signedEnvelope, block); err != nil {
		return fmt.Errorf("execution payload envelope failed gossip validation: %w", err)
	}
	envelope := signedEnvelope.Message
	payload := envelope.Payload
	bid := block.Block.Body.SignedExecutionPayloadBid.Message
	if envelope.ParentBeaconBlockRoot != block.Block.ParentRoot || payload.PrevRandao != bid.PrevRandao || payload.GasLimit != bid.GasLimit {
		return errors.New("execution payload envelope does not match block parent, randao or gas limit")
	}
	if err := f.validateGossipTransactions(block.Block, payload); err != nil {
		return err
	}
	if err := f.validateGossipPayloadHash(envelope); err != nil {
		return err
	}
	_, _ = payload.HashSSZ()
	validateState := func(st *state.CachingBeaconState) error {
		if err := eth2.ValidatePayloadAgainstState(st, payload); err != nil {
			return err
		}
		return f.verifyEnvelopeBuilderSignature(signedEnvelope, st, block.Block.Slot)
	}

	validated, err := func() (bool, error) {
		f.mu.RLock()
		defer f.mu.RUnlock()
		if blockState := f.forkGraph.CurrentStateLocked(root); blockState != nil {
			if err := validateState(blockState); err != nil {
				return false, fmt.Errorf("execution payload envelope failed gossip validation: %w", err)
			}
			return true, nil
		}
		return false, nil
	}()
	if err != nil {
		return err
	}
	if !validated {
		if err := func() error {
			validation := f.envelopeValidationSemaphore()
			validation <- struct{}{}
			defer func() { <-validation }()
			blockState, err := f.forkGraph.ReplayState(root)
			if err != nil {
				return fmt.Errorf("%w: beacon block state %v: %w", ErrExecutionPayloadEnvelopeStateReplayFailed, root, err)
			}
			if blockState == nil {
				return fmt.Errorf("%w: beacon block state %v is unavailable", ErrExecutionPayloadEnvelopeStateUnavailable, root)
			}
			if err := validateState(blockState); err != nil {
				return fmt.Errorf("execution payload envelope failed gossip validation: %w", err)
			}
			return nil
		}(); err != nil {
			return err
		}
	}
	finalizedSlot := f.computeStartSlotAtEpoch(f.FinalizedCheckpoint().Epoch)
	if signedEnvelope.Message.Payload.SlotNumber < finalizedSlot {
		return fmt.Errorf("%w: envelope slot %d is before finalized slot %d", ErrIgnore, signedEnvelope.Message.Payload.SlotNumber, finalizedSlot)
	}
	return nil
}

// acquireExecutionPayloadValidationRead returns with f.mu held and never waits for it while holding validation capacity.
func (f *ForkChoiceStore) acquireExecutionPayloadValidationRead(ctx context.Context) (func(), error) {
	validation := f.envelopeValidationSemaphore()
	for {
		select {
		case validation <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if f.mu.TryRLock() {
			return func() { <-validation }, nil
		}
		<-validation
		f.mu.RLock()
		f.mu.RUnlock() //nolint:gocritic,staticcheck // This pair waits for a queued writer before retrying.
	}
}

func (f *ForkChoiceStore) envelopeValidationSemaphore() chan struct{} {
	f.executionPayloadValidationOnce.Do(func() {
		f.executionPayloadValidation = make(chan struct{}, 1)
	})
	return f.executionPayloadValidation
}

func (f *ForkChoiceStore) queuePendingEnvelope(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, missingMode missingEnvelopeMode, receivedAt time.Time) {
	if missingMode != queueMissingEnvelope || f.parkEnvelope(signedEnvelope, receivedAt, false) {
		return
	}
	f.verifyAndParkEnvelope(signedEnvelope, receivedAt)
}

func (f *ForkChoiceStore) verifyAndParkEnvelope(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) {
	verified := f.verifyEnvelopeAgainstHeadState(signedEnvelope) == nil
	if f.parkEnvelope(signedEnvelope, receivedAt, verified) {
		f.emitters.WakePendingEnvelopeRetry()
	}
}

func (f *ForkChoiceStore) parkEnvelope(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time, replace bool) bool {
	settled := func() bool {
		f.mu.RLock()
		defer f.mu.RUnlock()
		return f.parkEnvelopeLocked(signedEnvelope, receivedAt, replace)
	}()
	f.recordStoredEnvelopeArrival(signedEnvelope, receivedAt)
	return settled
}

func (f *ForkChoiceStore) recordStoredEnvelopeArrival(signed *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) {
	if !receivedAt.IsZero() && f.forkGraph.HasEnvelope(signed.Message.BeaconBlockRoot) {
		stored := f.reconcileStoredEnvelopeArrival(signed, nil, f.rememberPendingEnvelopeArrival(signed, receivedAt, false))
		if stored != nil {
			f.reconcilePendingEnvelopeRead(signed.Message.BeaconBlockRoot, stored)
		}
	}
}

// Compare signed copies outside the fork-choice lock. Share the disk read with index repair in either order.
func (f *ForkChoiceStore) reconcileStoredEnvelopeArrival(signed, stored *cltypes.SignedExecutionPayloadEnvelope, receipt pendingEnvelopeReceipt) *cltypes.SignedExecutionPayloadEnvelope {
	root := signed.Message.BeaconBlockRoot
	if f.ExecutionPayloadReceivedBefore(root, receipt.receivedAt) {
		return stored
	}
	if !receipt.validated && stored == nil {
		stored = f.readEnvelopeForReceipt(root)
		if stored == nil {
			return nil
		}
	}
	if receipt.validated || stored.Equal(signed) {
		f.RecordKnownEnvelopeArrival(signed, receipt.receivedAt)
	}
	return stored
}

// ReadEnvelopeForAdmission also settles any queued lookup for the stored copy.
// A different POST for this root must not inherit that copy's receipt.
func (f *ForkChoiceStore) ReadEnvelopeForAdmission(root common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	stored, err := f.ReadEnvelopeFromDisk(root)
	if err == nil && stored != nil && stored.Message != nil && stored.Message.Payload != nil && stored.Message.BeaconBlockRoot == root {
		f.reconcilePendingEnvelopeRead(root, stored)
	}
	return stored, err
}

// Index repair can finish from cached values before we verify the signed copy.
func (f *ForkChoiceStore) retryEnvelopeReceipt(root common.Hash) {
	if f.forkGraph.HasEnvelope(root) {
		f.pendingEnvelopeReads.Add(root, struct{}{})
	}
}

// Only a disk copy can settle a pending receipt when the index tracker is full.
func (f *ForkChoiceStore) reconcilePendingEnvelopeRead(root common.Hash, stored *cltypes.SignedExecutionPayloadEnvelope) {
	f.initPendingEnvelopeArrival()
	if f.pendingEnvelopeReads.Remove(root) {
		f.recordPendingEnvelopeArrival(stored)
	}
}

func (f *ForkChoiceStore) readEnvelopeForReceipt(root common.Hash) *cltypes.SignedExecutionPayloadEnvelope {
	stored, err := f.forkGraph.ReadEnvelopeFromDisk(root)
	if err != nil || stored == nil || stored.Message == nil || stored.Message.Payload == nil {
		f.retryEnvelopeReceipt(root)
		return nil
	}
	return stored
}

// parkEnvelopeLocked reports false if another copy is parked and this one must be verified before it can replace it.
func (f *ForkChoiceStore) parkEnvelopeLocked(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time, replace bool) bool {
	root := signedEnvelope.Message.BeaconBlockRoot
	if f.IsEnvelopeRejected(root) || f.forkGraph.HasEnvelope(root) {
		return true
	}
	alreadyParked := false
	if !replace {
		if parked, ok := f.pendingEnvelopes.Peek(root); ok {
			if !parked.Equal(signedEnvelope) {
				return false
			}
			alreadyParked = true
		}
	}
	receipt := f.rememberPendingEnvelopeArrival(signedEnvelope, receivedAt, false)
	// An identical delivery may arrive while NewPayload is still running.
	// Only the signed copy that passed validation can move firstSeen.
	if receipt.validated && f.canImproveEnvelopeArrival(root, receipt.receivedAt) {
		f.recordValidatedEnvelopeArrivalLocked(signedEnvelope, receipt.receivedAt)
	}
	if alreadyParked {
		return true
	}
	if replace {
		f.pendingEnvelopes.Add(root, signedEnvelope)
		return true
	}
	_, occupied, _ := f.pendingEnvelopes.PeekOrAdd(root, signedEnvelope)
	return !occupied
}

func (f *ForkChoiceStore) queuePendingEnvelopeWhileYieldingForkChoiceLock(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, missingMode missingEnvelopeMode, receivedAt time.Time) {
	if missingMode != queueMissingEnvelope {
		return
	}
	settled := f.parkEnvelopeLocked(signedEnvelope, receivedAt, false)
	if settled && !f.forkGraph.HasEnvelope(signedEnvelope.Message.BeaconBlockRoot) {
		return
	}
	_ = f.withForkChoiceLockYielded(func() error {
		if settled {
			f.recordStoredEnvelopeArrival(signedEnvelope, receivedAt)
		} else {
			f.verifyAndParkEnvelope(signedEnvelope, receivedAt)
		}
		return nil
	})
}

func (f *ForkChoiceStore) verifyEnvelopeAgainstHeadState(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error {
	block, ok := f.forkGraph.GetBlock(signedEnvelope.Message.BeaconBlockRoot)
	if !ok {
		return errors.New("block not found")
	}
	if err := cltypes.ValidateExecutionPayloadEnvelopeBuilderIndex(block, signedEnvelope); err != nil {
		return err
	}
	var pk [48]byte
	var domain []byte
	if err := f.syncedDataManager.ViewHeadState(func(head *state.CachingBeaconState) (err error) {
		pk, domain, err = EnvelopeSignerAtHead(f.beaconCfg, head, signedEnvelope.Message.BuilderIndex, block.Block.ProposerIndex, block.Block.Slot)
		return err
	}); err != nil {
		return err
	}
	return VerifyEnvelopeSignature(signedEnvelope, domain, pk)
}

func (f *ForkChoiceStore) QueuePendingExecutionPayloadEnvelope(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) {
	f.queuePendingEnvelope(signedEnvelope, queueMissingEnvelope, receivedAt)
}

func (f *ForkChoiceStore) ClaimExecutionPayloadEnvelopeForGossip(
	ctx context.Context,
	beaconBlockRoot common.Hash,
	builderIndex uint64,
) (ExecutionPayloadEnvelopeAdmissionToken, error) {
	if err := ctx.Err(); err != nil {
		return ExecutionPayloadEnvelopeAdmissionToken{}, err
	}
	token, err := f.envelopeGossipAdmissions.Claim(ctx, beaconBlockRoot, builderIndex)
	if err != nil {
		return ExecutionPayloadEnvelopeAdmissionToken{}, err
	}
	if f.forkGraph.HasEnvelope(beaconBlockRoot) {
		f.envelopeGossipAdmissions.Finish(token, true)
		return ExecutionPayloadEnvelopeAdmissionToken{}, ErrExecutionPayloadEnvelopeLookupRequired
	}
	if err := ctx.Err(); err != nil {
		f.envelopeGossipAdmissions.Finish(token, false)
		return ExecutionPayloadEnvelopeAdmissionToken{}, err
	}
	return token, nil
}

func (f *ForkChoiceStore) TryClaimExecutionPayloadEnvelopeForGossip(
	beaconBlockRoot common.Hash,
	builderIndex uint64,
) (ExecutionPayloadEnvelopeAdmissionToken, error) {
	if f.forkGraph.HasEnvelope(beaconBlockRoot) {
		return ExecutionPayloadEnvelopeAdmissionToken{}, ErrExecutionPayloadEnvelopeLookupRequired
	}
	token, err := f.envelopeGossipAdmissions.TryClaim(beaconBlockRoot, builderIndex)
	if err != nil {
		return ExecutionPayloadEnvelopeAdmissionToken{}, err
	}
	if f.forkGraph.HasEnvelope(beaconBlockRoot) {
		f.envelopeGossipAdmissions.Finish(token, true)
		return ExecutionPayloadEnvelopeAdmissionToken{}, ErrExecutionPayloadEnvelopeLookupRequired
	}
	return token, nil
}

func (f *ForkChoiceStore) FinishExecutionPayloadEnvelopeForGossip(token ExecutionPayloadEnvelopeAdmissionToken, seen bool) {
	f.envelopeGossipAdmissions.Finish(token, seen)
}

func (f *ForkChoiceStore) ForgetExecutionPayloadEnvelopeForGossip(beaconBlockRoot common.Hash, builderIndex uint64) {
	f.envelopeGossipAdmissions.ForgetSeen(beaconBlockRoot, builderIndex)
}

func (f *ForkChoiceStore) ValidateExecutionPayloadEnvelopeForConsensus(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, checkBlobData bool) error {
	if err := f.validateExecutionPayloadEnvelopeInput(signedEnvelope); err != nil {
		return err
	}

	f.mu.RLock()
	root := signedEnvelope.Message.BeaconBlockRoot
	blockState, err := f.copyStateAtBlockRootLocked(root)
	if err != nil || blockState == nil {
		f.mu.RUnlock()
		return envelopeDependencyError{fmt.Errorf("beacon block state %v is unavailable", root), ErrExecutionPayloadEnvelopeStateUnavailable}
	}
	block, ok := f.forkGraph.GetBlock(root)
	finalizedSlot := f.computeStartSlotAtEpoch(f.FinalizedCheckpoint().Epoch)
	f.mu.RUnlock()
	if !ok || block == nil || block.Block == nil {
		return envelopeDependencyError{fmt.Errorf("beacon block %v is unavailable", root), ErrExecutionPayloadEnvelopeBlockUnavailable}
	}
	if signedEnvelope.Message.Payload.SlotNumber < finalizedSlot {
		return fmt.Errorf("envelope slot %d is before finalized slot %d", signedEnvelope.Message.Payload.SlotNumber, finalizedSlot)
	}
	if err := f.validateEnvelopeAgainstBlock(signedEnvelope, block, blockState); err != nil {
		return fmt.Errorf("execution payload envelope failed gossip validation: %w", err)
	}
	finishImport := f.BeginPayloadImport(block.Block.Slot)
	defer finishImport()
	blockState.SetPreviousStateRoot(block.Block.StateRoot)
	if err := transition.DefaultMachine.ProcessExecutionPayloadEnvelope(blockState, signedEnvelope); err != nil {
		return fmt.Errorf("%w: execution payload envelope consensus validation failed: %w", ErrInvalidExecutionPayloadEnvelope, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	block, _, err = f.validateEnvelopeHashesLocked(signedEnvelope, block, false)
	if err != nil {
		return err
	}
	if checkBlobData {
		if err := f.checkDataAvailability(block, root); err != nil {
			return err
		}
	}
	payloadStatus, err := f.validatePayloadWithEL(ctx, signedEnvelope.Message, block, root)
	if err != nil {
		return fmt.Errorf("execution payload envelope EL validation failed: %w", err)
	}
	if payloadStatus != execution_client.PayloadStatusValidated {
		return fmt.Errorf("execution payload envelope is not fully validated by EL: status %d", payloadStatus)
	}
	if f.payloadInvalidatedLocked(root, signedEnvelope.Message.Payload.BlockHash) {
		return fmt.Errorf("%w: execution payload was invalidated during consensus validation", ErrInvalidExecutionPayloadEnvelope)
	}
	finalizedSlot = f.computeStartSlotAtEpoch(f.FinalizedCheckpoint().Epoch)
	if signedEnvelope.Message.Payload.SlotNumber < finalizedSlot {
		return fmt.Errorf("envelope slot %d is before finalized slot %d", signedEnvelope.Message.Payload.SlotNumber, finalizedSlot)
	}
	_, err = f.refreshEnvelopeBlockLocked(root)
	return err
}

func (f *ForkChoiceStore) validateExecutionPayloadEnvelopeInput(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error {
	if signedEnvelope == nil {
		return errors.New("nil execution payload envelope")
	}
	if err := signedEnvelope.ValidateForConfig(f.beaconCfg); err != nil {
		return fmt.Errorf("invalid execution payload envelope: %w", err)
	}
	if err := signedEnvelope.ValidateForPersistence(f.beaconCfg); err != nil {
		return fmt.Errorf("unpersistable execution payload envelope: %w", err)
	}
	return nil
}

func (f *ForkChoiceStore) validateEnvelopePersistenceCommitments(block *cltypes.SignedBeaconBlock, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, validatePayload bool) error {
	if validatePayload && f.engine != nil {
		return cltypes.ValidateExecutionPayloadEnvelopeBidCommitments(f.beaconCfg, block, signedEnvelope)
	}
	return cltypes.ValidateExecutionPayloadEnvelopeCommitments(f.beaconCfg, block, signedEnvelope)
}

func (f *ForkChoiceStore) validateKnownEnvelopeCommitments(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, validatePayload bool) (bool, error) {
	root := signedEnvelope.Message.BeaconBlockRoot
	f.mu.RLock()
	block, ok := f.forkGraph.GetBlock(root)
	f.mu.RUnlock()
	if !ok || block == nil {
		return false, nil
	}
	if err := f.validateEnvelopePersistenceCommitments(block, signedEnvelope, validatePayload); err != nil {
		return false, err
	}
	return true, nil
}

func (f *ForkChoiceStore) validatePendingEnvelopeCommitments(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, validatePayload bool) (bool, error) {
	root := signedEnvelope.Message.BeaconBlockRoot
	f.mu.RLock()
	header, ok := f.forkGraph.GetHeader(root)
	if !ok || header == nil {
		f.mu.RUnlock()
		return false, nil
	}
	block, ok := f.forkGraph.GetBlock(root)
	f.mu.RUnlock()
	if !ok || block == nil {
		return false, nil
	}
	if err := f.validateEnvelopePersistenceCommitments(block, signedEnvelope, validatePayload); err != nil {
		return false, err
	}
	return true, nil
}

// applyEnvelopeCoordinated returns true only when this call stores the envelope. A duplicate
// found on entry returns (false, nil) unless the envelope was rejected. A new import
// returns an error if the block or its state is missing.
// Validation temporarily releases the caller's fork-choice lock. If another import stores
// the envelope during NewPayload, this call still handles its own terminal EL verdict.
func (f *ForkChoiceStore) applyEnvelopeCoordinated(
	ctx context.Context,
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	checkBlobData bool,
	validatePayload bool,
	commitmentsValidated bool,
	missingMode missingEnvelopeMode,
	receivedAt time.Time,
	replayedState *state.CachingBeaconState,
	verifiedOffLock bool,
) (bool, error) {
	if signedEnvelope.Message == nil {
		log.Warn("[applyEnvelopeCoordinated] received signed envelope with nil message")
		return false, fmt.Errorf("%w: signed envelope has nil message", ErrInvalidExecutionPayloadEnvelope)
	}
	envelope := signedEnvelope.Message
	beaconBlockRoot := envelope.BeaconBlockRoot

	if f.IsEnvelopeRejected(beaconBlockRoot) {
		return false, fmt.Errorf("%w: envelope previously rejected for root %x", ErrInvalidExecutionPayloadEnvelope, beaconBlockRoot)
	}
	if f.forkGraph.HasEnvelope(beaconBlockRoot) {
		return false, nil
	}

	var err error
	blockState := replayedState
	if blockState == nil {
		if validatePayload && commitmentsValidated && !verifiedOffLock {
			blockState = f.forkGraph.CurrentStateLocked(beaconBlockRoot)
		} else {
			// Envelope verification only reads the state (the consume-once
			// PreviousStateRoot it takes is restored), so the shared reference is safe
			// and avoids a full state copy per envelope under the write lock.
			blockState, err = f.getStateLocked(beaconBlockRoot)
			if err != nil {
				return false, fmt.Errorf("%w: OnExecutionPayload: failed to get block state: %w", errPendingEnvelopeAgeBounded, err)
			}
		}
	}
	if blockState == nil {
		f.queuePendingEnvelopeWhileYieldingForkChoiceLock(signedEnvelope, missingMode, receivedAt)
		log.Trace("OnExecutionPayload: block state not found", "beaconBlockRoot", common.Hash(beaconBlockRoot))
		return false, fmt.Errorf("%w: block state not found for beacon_block_root %v", ErrExecutionPayloadEnvelopeStateUnavailable, common.Hash(beaconBlockRoot))
	}

	// Get the block to verify it exists
	block, ok := f.forkGraph.GetBlock(beaconBlockRoot)
	if !ok || block == nil {
		f.queuePendingEnvelopeWhileYieldingForkChoiceLock(signedEnvelope, missingMode, receivedAt)
		log.Trace("OnExecutionPayload: block not found in fork graph", "beaconBlockRoot", common.Hash(beaconBlockRoot))
		return false, fmt.Errorf("%w: block not found in fork graph for beacon_block_root %v", ErrIgnore, common.Hash(beaconBlockRoot))
	}
	if !commitmentsValidated {
		if err := f.validateEnvelopePersistenceCommitmentsWhileYieldingForkChoiceLock(block, signedEnvelope, validatePayload); err != nil {
			return false, fmt.Errorf("%w: OnExecutionPayload: invalid execution payload envelope commitments: %w", ErrInvalidExecutionPayloadEnvelope, err)
		}
		block, err = f.refreshEnvelopeBlockLocked(beaconBlockRoot)
		if err != nil {
			f.queuePendingEnvelopeWhileYieldingForkChoiceLock(signedEnvelope, missingMode, receivedAt)
			return false, fmt.Errorf("OnExecutionPayload: failed to refresh block after commitment validation: %w", err)
		}
		blockState, err = f.getStateLocked(beaconBlockRoot)
		if err != nil {
			return false, fmt.Errorf("%w: OnExecutionPayload: failed to refresh block state: %w", errPendingEnvelopeAgeBounded, err)
		}
		if blockState == nil {
			f.queuePendingEnvelopeWhileYieldingForkChoiceLock(signedEnvelope, missingMode, receivedAt)
			return false, fmt.Errorf("%w: block state disappeared during commitment validation for beacon_block_root %v", ErrIgnore, beaconBlockRoot)
		}
	}

	// Validate envelope against block (bid matching + signature verification)
	if validatePayload {
		if !verifiedOffLock {
			if err := f.validateEnvelopeAgainstBlockAfterCommitments(signedEnvelope, block, blockState); err != nil {
				return false, fmt.Errorf("%w: OnExecutionPayload: envelope validation failed: %w", ErrInvalidExecutionPayloadEnvelope, err)
			}
		}
		f.beginEnvelopeApply(beaconBlockRoot)
		defer f.endEnvelopeApply(beaconBlockRoot)
	}
	finishImport := f.BeginPayloadImport(block.Block.Slot)
	defer finishImport()

	blockState.SetPreviousStateRoot(block.Block.StateRoot)
	// The validatePayload branch above already verified the builder signature.
	machine := transition.ValidatingMachine
	if validatePayload {
		machine = transition.DefaultMachine
	}
	if err := machine.ProcessExecutionPayloadEnvelope(blockState, signedEnvelope); err != nil {
		return false, fmt.Errorf("%w: OnExecutionPayload: failed to verify execution payload: %w", ErrInvalidExecutionPayloadEnvelope, err)
	}

	// Reject authenticated mismatches before waiting for columns that may never arrive.
	// Sync with payload validation supplies a receipt. Without it, only a
	// matching delivery can contribute a time, even while hashing is unlocked.
	if !validatePayload || !f.canImproveEnvelopeArrival(beaconBlockRoot, receivedAt) {
		receivedAt = time.Time{}
	}
	block, hashValid, err := f.validateEnvelopeHashesLocked(signedEnvelope, block, validatePayload && f.engine != nil)
	if err != nil {
		return false, err
	}
	if receivedAt.IsZero() {
		receivedAt = f.pendingEnvelopeReceivedAt(signedEnvelope, time.Time{})
	}
	eligible := hashValid && f.validateGossipTransactions(block.Block, envelope.Payload) == nil
	if eligible && !receivedAt.IsZero() {
		f.recordValidatedEnvelopeArrivalLocked(signedEnvelope, receivedAt)
	}
	if checkBlobData {
		if err := f.checkDataAvailability(block, common.Hash(beaconBlockRoot)); err != nil {
			// Keep proof even on an untimed retry or a storage error. A POST
			// may have arrived during the column lookup or may arrive later.
			if eligible {
				f.recordValidatedEnvelopeArrivalLocked(signedEnvelope, time.Time{})
			}
			if errors.Is(err, ErrEIP7594ColumnDataNotAvailable) && missingMode == queueMissingEnvelope {
				f.pendingEnvelopes.Add(beaconBlockRoot, signedEnvelope)
				f.emitters.WakePendingEnvelopeRetry()
			}
			return false, err
		}
	}

	// A matching POST can arrive while NewPayload runs without the fork-choice lock.
	if validatePayload && f.engine != nil {
		if eligible && receivedAt.IsZero() {
			f.recordValidatedEnvelopeArrivalLocked(signedEnvelope, time.Time{})
		}
		payloadStatus, validationErr := f.validatePayloadWithEL(ctx, envelope, block, common.Hash(beaconBlockRoot))
		validationApplied, err := f.applyTerminalPayloadValidationResultLocked(
			payloadStatus, validationErr, signedEnvelope, block,
			missingMode, f.pendingEnvelopes.Add, "OnExecutionPayload",
		)
		if err != nil {
			return false, err
		}
		persisted := f.forkGraph.HasEnvelope(beaconBlockRoot)
		if persisted && validationErr != nil && payloadStatus != execution_client.PayloadStatusInvalidated {
			return false, nil
		}
		if _, err := f.refreshEnvelopeBlockLocked(beaconBlockRoot); err != nil {
			return false, fmt.Errorf("OnExecutionPayload: failed to refresh block: %w", err)
		}
		if !validationApplied {
			if err := f.applyPayloadValidationResultLocked(payloadStatus, validationErr, envelope); err != nil {
				return false, err
			}
		}
		if persisted {
			return false, nil
		}
	} else if f.forkGraph.HasEnvelope(beaconBlockRoot) {
		return false, nil
	}

	// Persist envelope to disk — this marks the root as "has payload" in store.payloads
	if err := f.forkGraph.DumpEnvelopeOnDisk(beaconBlockRoot, signedEnvelope); err != nil {
		if missingMode == queueMissingEnvelope {
			f.pendingEnvelopes.Add(beaconBlockRoot, signedEnvelope)
		}
		return false, fmt.Errorf("%w: OnExecutionPayload: failed to dump envelope: %w", ErrExecutionPayloadEnvelopePersistenceFailed, err)
	}
	f.cacheParentBuilderExitRequests(beaconBlockRoot, signedEnvelope)
	if envelope.Payload != nil {
		f.eth2Roots.Add(beaconBlockRoot, envelope.Payload.BlockHash)
		f.cacheExecutionPayloadGasLimit(beaconBlockRoot, envelope.Payload)
	}
	if (f.engine == nil || !validatePayload) && envelope.Payload != nil {
		if _, retained := f.applyGloasPayloadStatusLocked(beaconBlockRoot, envelope.Payload, execution_client.PayloadStatusNotValidated, nil, payloadInEnvelope); !retained {
			return false, fmt.Errorf("%w: block disappeared while storing payload status for beacon_block_root %v", ErrIgnore, beaconBlockRoot)
		}
	}

	// Payload status participates in Gloas head selection, so a change invalidates the cached head.
	f.invalidateCachedHead()
	f.trackStoredEnvelope(beaconBlockRoot, signedEnvelope)

	return true, nil
}

func (f *ForkChoiceStore) canImproveEnvelopeArrival(root common.Hash, at time.Time) bool {
	if at.IsZero() {
		return false
	}
	f.executionPayloadFirstSeenMu.Lock()
	defer f.executionPayloadFirstSeenMu.Unlock()
	first, ok := f.executionPayloadFirstSeen[root]
	return !ok || at.Before(first.receivedAt)
}

func (f *ForkChoiceStore) ExecutionPayloadReceivedBefore(blockRoot common.Hash, deadline time.Time) bool {
	f.executionPayloadFirstSeenMu.Lock()
	defer f.executionPayloadFirstSeenMu.Unlock()
	arrival, ok := f.executionPayloadFirstSeen[blockRoot]
	return ok && arrival.receivedAt.Before(deadline)
}

// ExecutionPayloadApplyInFlight reports an envelope held for import or past its signature check
// with the apply still running.
func (f *ForkChoiceStore) ExecutionPayloadApplyInFlight(blockRoot common.Hash) bool {
	if f.payloadPreparation.HasPendingEnvelope(blockRoot) {
		return true
	}
	f.envelopeAppliesMu.Lock()
	defer f.envelopeAppliesMu.Unlock()
	return f.envelopeApplies[blockRoot] > 0
}

func (f *ForkChoiceStore) beginEnvelopeApply(blockRoot common.Hash) {
	f.envelopeAppliesMu.Lock()
	defer f.envelopeAppliesMu.Unlock()
	if f.envelopeApplies == nil {
		f.envelopeApplies = make(map[common.Hash]int)
	}
	f.envelopeApplies[blockRoot]++
}

func (f *ForkChoiceStore) endEnvelopeApply(blockRoot common.Hash) {
	f.envelopeAppliesMu.Lock()
	defer f.envelopeAppliesMu.Unlock()
	if f.envelopeApplies[blockRoot] <= 1 {
		delete(f.envelopeApplies, blockRoot)
		return
	}
	f.envelopeApplies[blockRoot]--
}

func (f *ForkChoiceStore) recordExecutionPayloadArrival(blockRoot common.Hash, slot uint64, receivedAt time.Time) {
	f.executionPayloadFirstSeenMu.Lock()
	defer f.executionPayloadFirstSeenMu.Unlock()
	if f.executionPayloadFirstSeen == nil {
		f.executionPayloadFirstSeen = make(map[common.Hash]executionPayloadArrival)
	}
	if first, ok := f.executionPayloadFirstSeen[blockRoot]; !ok || receivedAt.Before(first.receivedAt) {
		f.executionPayloadFirstSeen[blockRoot] = executionPayloadArrival{receivedAt: receivedAt, slot: slot}
	}
}

func (f *ForkChoiceStore) pruneExecutionPayloadFirstSeen(pruneSlot uint64) {
	f.executionPayloadFirstSeenMu.Lock()
	defer f.executionPayloadFirstSeenMu.Unlock()
	for root, arrival := range f.executionPayloadFirstSeen {
		if arrival.slot < pruneSlot {
			delete(f.executionPayloadFirstSeen, root)
		}
	}
}

func (f *ForkChoiceStore) RememberEnvelopeArrival(signed *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) {
	if receivedAt.IsZero() {
		return
	}
	key, ok := pendingEnvelopeArrivalIdentity(signed)
	if !ok || key.envelope != nil {
		return
	}
	f.initPendingEnvelopeArrival()
	f.pendingEnvelopeArrivalMu.Lock()
	// Unverified signatures must not evict parked receipts or validation markers.
	known, parked := f.pendingEnvelopeArrival.Peek(key)
	if !parked {
		if old, ok := f.pendingPostArrival.Peek(key); !ok || receivedAt.Before(old) {
			f.pendingPostArrival.Add(key, receivedAt)
		}
	} else if !known.validated && (known.receivedAt.IsZero() || receivedAt.Before(known.receivedAt)) {
		f.pendingEnvelopeArrival.Add(key, pendingEnvelopeReceipt{receivedAt: receivedAt})
	}
	f.pendingEnvelopeArrivalMu.Unlock()
	if known.validated {
		f.RecordKnownEnvelopeArrival(signed, receivedAt)
	} else if !f.ExecutionPayloadReceivedBefore(signed.Message.BeaconBlockRoot, receivedAt) {
		// Sync may have stored this envelope without leaving an index repair.
		f.retryEnvelopeReceipt(signed.Message.BeaconBlockRoot)
	}
}

func (f *ForkChoiceStore) RecordValidatedEnvelopeArrival(signed *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) {
	if receivedAt.IsZero() {
		return
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	f.recordValidatedEnvelopeArrivalLocked(signed, receivedAt)
}

func (f *ForkChoiceStore) recordValidatedEnvelopeArrivalLocked(signed *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) {
	root, payload := signed.Message.BeaconBlockRoot, signed.Message.Payload
	if f.payloadInvalidatedLocked(root, payload.BlockHash) || f.executionHashMarkedInvalid(payload.ParentHash) || f.IsEnvelopeRejected(root) || f.cutOffByInvalidation(root) {
		return
	}
	// An untimed retry supplies proof for a matching POST, never a timestamp.
	receipt := f.rememberPendingEnvelopeArrival(signed, receivedAt, true)
	if !receipt.receivedAt.IsZero() {
		f.recordExecutionPayloadArrival(root, payload.SlotNumber, receipt.receivedAt)
	}
}

// Merge by signed identity under one lock so validation and a delayed receipt can arrive in either order.
func (f *ForkChoiceStore) rememberPendingEnvelopeArrival(envelope *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time, validated bool) pendingEnvelopeReceipt {
	receipt := pendingEnvelopeReceipt{receivedAt: receivedAt, validated: validated}
	key, ok := pendingEnvelopeArrivalIdentity(envelope)
	if !ok {
		return receipt
	}
	f.initPendingEnvelopeArrival()
	f.pendingEnvelopeArrivalMu.Lock()
	defer f.pendingEnvelopeArrivalMu.Unlock()
	if early, ok := f.pendingPostArrival.Peek(key); ok {
		if receivedAt.IsZero() || early.Before(receivedAt) {
			receipt.receivedAt = early
		}
		f.pendingPostArrival.Remove(key)
	}
	if known, ok := f.pendingEnvelopeArrival.Peek(key); ok {
		if !known.receivedAt.IsZero() && (receipt.receivedAt.IsZero() || known.receivedAt.Before(receipt.receivedAt)) {
			receipt.receivedAt = known.receivedAt
		}
		receipt.validated = validated || known.validated
	}
	// Transfer the time to firstSeen but keep proof for a delayed admission result.
	if validated {
		f.pendingEnvelopeArrival.Add(key, pendingEnvelopeReceipt{validated: true})
	} else {
		f.pendingEnvelopeArrival.Add(key, receipt)
	}
	return receipt
}

func (f *ForkChoiceStore) pendingEnvelopeReceivedAt(envelope *cltypes.SignedExecutionPayloadEnvelope, fallback time.Time) time.Time {
	f.initPendingEnvelopeArrival()
	if f.pendingEnvelopeArrival.Len() == 0 && f.pendingPostArrival.Len() == 0 {
		return fallback
	}
	key, ok := pendingEnvelopeArrivalIdentity(envelope)
	if !ok {
		return fallback
	}
	f.pendingEnvelopeArrivalMu.Lock()
	defer f.pendingEnvelopeArrivalMu.Unlock()
	if receipt, ok := f.pendingEnvelopeArrival.Peek(key); ok && !receipt.receivedAt.IsZero() {
		return receipt.receivedAt
	}
	if early, ok := f.pendingPostArrival.Peek(key); ok {
		return early
	}
	return fallback
}

func (f *ForkChoiceStore) forgetPendingEnvelopeArrival(envelope *cltypes.SignedExecutionPayloadEnvelope) {
	key, ok := pendingEnvelopeArrivalIdentity(envelope)
	if !ok {
		return
	}
	f.initPendingEnvelopeArrival()
	f.pendingEnvelopeArrivalMu.Lock()
	defer f.pendingEnvelopeArrivalMu.Unlock()
	f.pendingEnvelopeArrival.Remove(key)
	f.pendingPostArrival.Remove(key)
}

func (f *ForkChoiceStore) initPendingEnvelopeArrival() {
	f.pendingEnvelopeArrivalOnce.Do(func() {
		var err error
		f.pendingPostArrival, err = lru.New[pendingEnvelopeArrivalKey, time.Time]("pending_execution_payload_post", queueCacheSize)
		if err != nil {
			panic(err)
		}
		f.pendingEnvelopeArrival, err = lru.New[pendingEnvelopeArrivalKey, pendingEnvelopeReceipt]("pending_execution_payload_arrival", queueCacheSize)
		if err != nil {
			panic(err)
		}
		f.pendingEnvelopeReads, err = lru.New[common.Hash, struct{}]("pending_execution_payload_reads", queueCacheSize)
		if err != nil {
			panic(err)
		}
	})
}

func pendingEnvelopeArrivalIdentity(envelope *cltypes.SignedExecutionPayloadEnvelope) (key pendingEnvelopeArrivalKey, ok bool) {
	if envelope == nil {
		return key, false
	}
	key.envelope = envelope
	defer func() {
		if recover() != nil {
			key.root = common.Hash{}
			key.envelope = envelope
		}
	}()
	root, err := envelope.HashSSZ()
	if err == nil {
		key.root = root
		key.envelope = nil
	}
	return key, true
}

// StoreAnchorEnvelope persists the checkpoint envelope without replaying the beacon state
// transition. Forward sync needs it when a child builds on the anchor's payload. The
// caller verifies the envelope against the anchor state's bid and handles EL validation separately.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) StoreAnchorEnvelope(blockRoot common.Hash, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error {
	if signedEnvelope == nil || signedEnvelope.Message == nil || signedEnvelope.Message.Payload == nil {
		return errors.New("StoreAnchorEnvelope: nil envelope")
	}
	envelope := signedEnvelope.Message
	if envelope.BeaconBlockRoot != blockRoot {
		return fmt.Errorf("StoreAnchorEnvelope: envelope root %v does not match block root %v", envelope.BeaconBlockRoot, blockRoot)
	}

	f.mu.Lock()
	if f.IsEnvelopeRejected(blockRoot) {
		f.mu.Unlock()
		return fmt.Errorf("%w: envelope previously rejected for root %x", ErrInvalidExecutionPayloadEnvelope, blockRoot)
	}
	applied := true
	if f.forkGraph.HasEnvelope(blockRoot) {
		persisted, readErr := f.forkGraph.ReadEnvelopeFromDisk(blockRoot)
		if readErr == nil && persisted != nil && persisted.Message != nil && persisted.Message.Payload != nil {
			signedEnvelope = persisted
			envelope = persisted.Message
			applied = false
		}
	}
	if applied {
		if err := f.forkGraph.DumpEnvelopeOnDisk(blockRoot, signedEnvelope); err != nil {
			f.mu.Unlock()
			return fmt.Errorf("%w: StoreAnchorEnvelope failed to dump envelope: %w", ErrExecutionPayloadEnvelopePersistenceFailed, err)
		}
	}
	// Start the anchor payload as optimistic unless a known verdict or an invalid parent decides its status.
	if _, retained := f.applyGloasPayloadStatusLocked(blockRoot, envelope.Payload, execution_client.PayloadStatusNotValidated, nil, payloadInEnvelope); !retained {
		f.mu.Unlock()
		return fmt.Errorf("%w: block disappeared while storing anchor payload status for beacon_block_root %v", ErrIgnore, blockRoot)
	}
	f.eth2Roots.Add(blockRoot, envelope.Payload.BlockHash)
	f.invalidateCachedHead()
	f.cacheParentBuilderExitRequests(blockRoot, signedEnvelope)
	f.mu.Unlock()

	token, tracked, err := f.claimAnchorEnvelopeIndexRepair(blockRoot, signedEnvelope, applied)
	if err != nil {
		if tracked {
			return fmt.Errorf("%w: StoreAnchorEnvelope failed to load persisted index values: %w", ErrExecutionPayloadEnvelopeIndicesPending, err)
		}
		return fmt.Errorf("StoreAnchorEnvelope: %w", err)
	}
	indexEnvelope, notify, err := f.ensureClaimedEnvelopeIndexRepair(context.Background(), blockRoot, token, tracked, signedEnvelope, applied)
	if err != nil {
		if !tracked && f.pendingEnvelopes != nil {
			f.pendingEnvelopes.Add(blockRoot, indexEnvelope)
		}
		return fmt.Errorf("%w: StoreAnchorEnvelope failed to write indices: %w", ErrExecutionPayloadEnvelopeIndicesPending, err)
	}
	if tracked {
		f.envelopeIndexRepairs.finishWrite(token, notify)
	}

	return nil
}

// OnExecutionPayload imports a received envelope or queues it if the beacon block is missing.
// New envelopes must pass local signature, commitment and blob-hash checks even when
// validatePayload is false. checkBlobData also requires PeerDAS availability.
//
// When validatePayload is set and an EL is available, fork choice calls NewPayload
// before storage. SYNCING and ACCEPTED allow optimistic import. If neither the EL nor
// the cache has a usable verdict, the new envelope waits for a retry. When the EL call
// is deferred, fork choice can store the envelope as optimistic.
func (f *ForkChoiceStore) OnExecutionPayload(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, checkBlobData, validatePayload bool) error {
	return f.OnExecutionPayloadAt(ctx, signedEnvelope, checkBlobData, validatePayload, time.Now())
}

func (*ForkChoiceStore) EmitsExecutionPayloadIntegrationEvents() bool {
	return true
}

func (f *ForkChoiceStore) OnExecutionPayloadAt(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, checkBlobData, validatePayload bool, receivedAt time.Time) (importErr error) {
	if signedEnvelope == nil || signedEnvelope.Message == nil {
		return errors.New("nil execution payload envelope")
	}
	defer func() { f.dropInvalidGossipEnvelope(signedEnvelope.Message.BeaconBlockRoot, signedEnvelope, importErr) }()
	if f.IsEnvelopeRejected(signedEnvelope.Message.BeaconBlockRoot) {
		return fmt.Errorf("%w: envelope previously rejected for root %x", ErrInvalidExecutionPayloadEnvelope, signedEnvelope.Message.BeaconBlockRoot)
	}
	if err := f.validateExecutionPayloadEnvelopeInput(signedEnvelope); err != nil {
		return err
	}

	envelope := signedEnvelope.Message
	beaconBlockRoot := envelope.BeaconBlockRoot
	commitmentsValidated, err := f.validateKnownEnvelopeCommitments(signedEnvelope, validatePayload)
	if err != nil {
		return fmt.Errorf("%w: OnExecutionPayload: invalid execution payload envelope commitments: %w", ErrInvalidExecutionPayloadEnvelope, err)
	}

	// A deferred sync download can be parked before the state is available.
	if !validatePayload {
		receivedAt = time.Time{}
	}
	// Process envelope under f.mu; DB index write happens after unlock to avoid
	// deadlock with postForkchoiceOperations (which holds MDBX tx then needs f.mu.RLock).
	applied, err := f.applyEnvelope(ctx, signedEnvelope, checkBlobData, validatePayload, commitmentsValidated, queueMissingEnvelope, receivedAt)
	if err != nil {
		return err
	}
	if applied {
		// The validation marker may have been evicted while NewPayload ran.
		// Reconcile only the signed copy that was actually stored.
		f.recordPendingEnvelopeArrival(signedEnvelope)
	}
	// A background repair can finish before the first disk read returns.
	var receipt pendingEnvelopeReceipt
	if validatePayload && !applied && !receivedAt.IsZero() {
		receipt = f.rememberPendingEnvelopeArrival(signedEnvelope, receivedAt, false)
	}
	token, tracked, err := f.claimEnvelopeIndexRepair(common.Hash(beaconBlockRoot), signedEnvelope, applied)
	if !receipt.receivedAt.IsZero() {
		if err == nil || receipt.validated {
			token.persisted = f.reconcileStoredEnvelopeArrival(signedEnvelope, token.persisted, receipt)
		} else if !f.pendingEnvelopeReceivedAt(signedEnvelope, time.Time{}).IsZero() {
			f.retryEnvelopeReceipt(beaconBlockRoot)
		}
	}
	// A sync delivery can finish the repair before the background retry runs.
	if token.persisted != nil {
		f.reconcilePendingEnvelopeRead(beaconBlockRoot, token.persisted)
	}
	if err != nil {
		if tracked {
			return fmt.Errorf("%w: OnExecutionPayload failed to load persisted index values: %w", ErrExecutionPayloadEnvelopeIndicesPending, err)
		}
		return err
	}
	indexEnvelope, notify, err := f.ensureClaimedEnvelopeIndexRepair(ctx, common.Hash(beaconBlockRoot), token, tracked, signedEnvelope, applied)
	if err != nil {
		if !tracked {
			f.pendingEnvelopes.Add(common.Hash(beaconBlockRoot), indexEnvelope)
		}
		return fmt.Errorf("%w: OnExecutionPayload: failed to write execution payload indices: %w", ErrExecutionPayloadEnvelopeIndicesPending, err)
	}
	if tracked {
		notify = f.envelopeIndexRepairs.finishWrite(token, notify)
	}
	if notify {
		f.emitExecutionPayloadIntegrationEvents(common.Hash(beaconBlockRoot), indexEnvelope)
	}
	if !applied {
		return fmt.Errorf("%w: execution payload envelope already processed", ErrIgnore)
	}

	return nil
}

func (f *ForkChoiceStore) dropInvalidGossipEnvelope(blockRoot common.Hash, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, importErr error) {
	if f.gossipEnvelopes == nil || !errors.Is(importErr, ErrInvalidExecutionPayloadEnvelope) {
		return
	}
	if held, ok := f.gossipEnvelopes.Peek(blockRoot); ok && held == signedEnvelope {
		f.gossipEnvelopes.Remove(blockRoot)
	}
}

func (f *ForkChoiceStore) ValidateExecutionPayloadEnvelope(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error {
	if signedEnvelope == nil || signedEnvelope.Message == nil {
		return errors.New("nil execution payload envelope")
	}
	releaseValidation, err := f.acquireExecutionPayloadValidationRead(ctx)
	if err != nil {
		return err
	}
	defer func() {
		f.mu.RUnlock()
		releaseValidation()
	}()
	blockRoot := common.Hash(signedEnvelope.Message.BeaconBlockRoot)
	block, ok := f.forkGraph.GetBlock(blockRoot)
	if !ok || block == nil {
		return envelopeDependencyError{fmt.Errorf("block not found for beacon_block_root %v", blockRoot), ErrExecutionPayloadEnvelopeBlockUnavailable}
	}
	blockState, err := f.getStateLocked(blockRoot)
	if err != nil {
		return envelopeDependencyError{fmt.Errorf("failed to get block state: %w", err), errors.Join(ErrExecutionPayloadEnvelopeStateReplayFailed, err)}
	}
	if blockState == nil {
		return envelopeDependencyError{fmt.Errorf("block state not found for beacon_block_root %v", blockRoot), ErrExecutionPayloadEnvelopeStateUnavailable}
	}
	return f.validateEnvelopeAgainstBlock(signedEnvelope, block, blockState)
}

// ApplyLocalSelfBuildEnvelope skips BLS verification for envelopes built by this node.
// The validator client holds the signing key, so a locally built envelope can carry
// InfiniteSignature when the validator client supplies no signature. A received envelope
// must go through OnExecutionPayloadAt even if its builder index says SELF_BUILD.
//
// Fork choice calls NewPayload when an EL is configured. Otherwise it verifies the
// claimed block hash locally.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) ApplyLocalSelfBuildEnvelope(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error {
	if signedEnvelope == nil || signedEnvelope.Message == nil || signedEnvelope.Message.Payload == nil {
		return errors.New("execution payload envelope has nil payload")
	}
	if err := f.validateExecutionPayloadEnvelopeInput(signedEnvelope); err != nil {
		return err
	}

	envelope := signedEnvelope.Message
	beaconBlockRoot := envelope.BeaconBlockRoot

	applied, err := f.applyLocalSelfBuildEnvelope(ctx, signedEnvelope, queueMissingEnvelope)
	if err != nil {
		return err
	}
	token, tracked, err := f.claimEnvelopeIndexRepair(common.Hash(beaconBlockRoot), signedEnvelope, applied)
	if err != nil {
		if tracked {
			return fmt.Errorf("%w: ApplyLocalSelfBuildEnvelope failed to load persisted index values: %w", ErrExecutionPayloadEnvelopeIndicesPending, err)
		}
		return err
	}
	indexEnvelope, notify, err := f.ensureClaimedEnvelopeIndexRepair(ctx, common.Hash(beaconBlockRoot), token, tracked, signedEnvelope, applied)
	if err != nil {
		if !tracked {
			f.pendingLocalSelfBuildEnvelopes.Add(common.Hash(beaconBlockRoot), indexEnvelope)
		}
		return fmt.Errorf("%w: ApplyLocalSelfBuildEnvelope failed to write execution payload indices: %w", ErrExecutionPayloadEnvelopeIndicesPending, err)
	}
	if tracked {
		notify = f.envelopeIndexRepairs.finishWrite(token, notify)
	}
	if notify {
		f.emitExecutionPayloadIntegrationEvents(common.Hash(beaconBlockRoot), indexEnvelope)
	}

	return nil
}

func (f *ForkChoiceStore) emitExecutionPayloadIntegrationEvents(blockRoot common.Hash, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) {
	if f.emitters == nil || signedEnvelope == nil || signedEnvelope.Message == nil || signedEnvelope.Message.Payload == nil {
		return
	}
	block, ok := f.GetBlock(blockRoot)
	if !ok || block == nil || block.Block == nil {
		return
	}
	bid := block.Block.Body.GetSignedExecutionPayloadBid()
	if bid == nil || bid.Message == nil {
		return
	}
	envelope := signedEnvelope.Message
	f.emitters.Operation().SendExecutionPayload(&beaconevents.ExecutionPayloadData{
		Slot: block.Block.Slot, BuilderIndex: bid.Message.BuilderIndex, BlockHash: envelope.Payload.BlockHash, BlockRoot: blockRoot,
		ExecutionOptimistic: f.IsNodeOptimistic(ForkChoiceNode{Root: blockRoot, PayloadStatus: cltypes.PayloadStatusFull}),
	})
	f.emitters.Operation().SendExecutionPayloadAvailable(&beaconevents.ExecutionPayloadAvailableData{
		Slot: block.Block.Slot, BlockRoot: blockRoot,
	})
	if f.beaconCfg == nil {
		return
	}
	// Selecting a head can take a state replay. Before the first head is published, an old block is catch-up, and the
	// fork choice stage announces the head at its end.
	if block.Block.Slot+f.beaconCfg.SlotsPerEpoch < f.Slot() && f.syncedDataManager.Syncing() {
		return
	}
	f.mu.RLock()
	headCached := f.headHash != (common.Hash{})
	f.mu.RUnlock()
	if !headCached && f.justifiedCheckpoint.Load() == nil {
		return
	}
	head, headSlot, headErr := f.GetHeadNode()
	if headErr != nil || head.Root != blockRoot || f.beaconCfg.SlotsPerEpoch == 0 {
		return
	}
	var headEvent *beaconevents.HeadV2Data
	if err := f.ViewStateAtBlockRoot(blockRoot, func(headState *state.CachingBeaconState) error {
		var err error
		headEvent, err = beaconevents.BuildHeadV2Data(
			f.beaconCfg,
			headState,
			headSlot,
			head.Root,
			block.Block.StateRoot,
			"full",
			f.IsNodeOptimistic(head),
		)
		return err
	}); err != nil || headEvent == nil {
		return
	}
	f.emitters.EmitHeadV2IfCurrent(headEvent, func() bool {
		currentHead, currentHeadSlot, err := f.GetHeadNode()
		if err != nil || currentHead.Root != head.Root || currentHeadSlot != headSlot ||
			beaconevents.PayloadStatusName(currentHead.PayloadStatus) != headEvent.Data.PayloadStatus ||
			f.IsNodeOptimistic(currentHead) != headEvent.Data.ExecutionOptimistic {
			return false
		}
		return true
	})
}

func (f *ForkChoiceStore) ensureExecutionPayloadEnvelopeIndices(ctx context.Context, blockRoot common.Hash, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, applied bool) (*cltypes.SignedExecutionPayloadEnvelope, bool, error) {
	return f.ensureExecutionPayloadEnvelopeIndicesWithTrust(ctx, blockRoot, signedEnvelope, applied, nil)
}

func (f *ForkChoiceStore) ensureKnownExecutionPayloadEnvelopeIndices(ctx context.Context, repair envelopeIndexRepairToken, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) (*cltypes.SignedExecutionPayloadEnvelope, bool, error) {
	return f.ensureExecutionPayloadEnvelopeIndicesWithTrust(ctx, repair.root, signedEnvelope, false, &repair)
}

func (f *ForkChoiceStore) ensureExecutionPayloadEnvelopeIndicesWithTrust(ctx context.Context, blockRoot common.Hash, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, applied bool, repair *envelopeIndexRepairToken) (*cltypes.SignedExecutionPayloadEnvelope, bool, error) {
	if f.db == nil || (!applied && repair == nil && !f.forkGraph.HasEnvelope(blockRoot)) {
		return signedEnvelope, applied, nil
	}
	retried := false
	for {
		write := &envelopeIndexWrite{done: make(chan struct{})}
		existing, loaded := f.envelopeIndexWrites.LoadOrStore(blockRoot, write)
		if loaded {
			current := existing.(*envelopeIndexWrite)
			select {
			case <-current.done:
				if !retried && ctx.Err() == nil && (errors.Is(current.err, context.Canceled) || errors.Is(current.err, context.DeadlineExceeded) || errors.Is(current.err, errExecutionPayloadIndexWritePanicked)) {
					retried = true
					continue
				}
				return current.envelope, false, current.err
			case <-ctx.Done():
				return signedEnvelope, false, ctx.Err()
			}
		}
		return f.runExecutionPayloadEnvelopeIndexWrite(ctx, blockRoot, signedEnvelope, applied, repair, write)
	}
}

var errExecutionPayloadIndexWritePanicked = errors.New("execution payload index write panicked")

type executionPayloadEnvelopeIndexState struct {
	blockNumber    []byte
	blockHash      []byte
	signature      common.Bytes96
	signatureFound bool
}

func (s executionPayloadEnvelopeIndexState) structurallyUsable(wantSignature common.Bytes96) bool {
	return len(s.blockNumber) == 4 && len(s.blockHash) == len(common.Hash{}) && common.BytesToHash(s.blockHash) != (common.Hash{}) &&
		s.signatureFound && s.signature == wantSignature
}

func (s executionPayloadEnvelopeIndexState) exactValues(blockNumber uint64, blockHash common.Hash, signature common.Bytes96) bool {
	return len(s.blockNumber) == 4 && base_encoding.Decode64FromBytes4(s.blockNumber) == blockNumber &&
		bytes.Equal(s.blockHash, blockHash[:]) &&
		s.signatureFound && s.signature == signature
}

func (f *ForkChoiceStore) readExecutionPayloadEnvelopeIndexState(ctx context.Context, blockRoot common.Hash, slot uint64) (executionPayloadEnvelopeIndexState, error) {
	var indexState executionPayloadEnvelopeIndexState
	err := f.db.View(ctx, func(tx kv.Tx) error {
		blockNumber, err := tx.GetOne(kv.BlockRootToBlockNumber, blockRoot[:])
		if err != nil {
			return err
		}
		blockHash, err := tx.GetOne(kv.BlockRootToBlockHash, blockRoot[:])
		if err != nil {
			return err
		}
		indexState.blockNumber = bytes.Clone(blockNumber)
		indexState.blockHash = bytes.Clone(blockHash)
		indexState.signature, indexState.signatureFound, err = beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, slot, blockRoot)
		return err
	})
	return indexState, err
}

func (f *ForkChoiceStore) runExecutionPayloadEnvelopeIndexWrite(ctx context.Context, blockRoot common.Hash, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, applied bool, repair *envelopeIndexRepairToken, write *envelopeIndexWrite) (envelope *cltypes.SignedExecutionPayloadEnvelope, indexed bool, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			write.envelope = signedEnvelope
			write.err = fmt.Errorf("%w: %v", errExecutionPayloadIndexWritePanicked, recovered)
			f.envelopeIndexWrites.CompareAndDelete(blockRoot, write)
			close(write.done)
			panic(recovered)
		}
		write.envelope, write.err = envelope, err
		f.envelopeIndexWrites.CompareAndDelete(blockRoot, write)
		close(write.done)
	}()
	envelope, indexed, err = f.writeExecutionPayloadEnvelopeIndices(ctx, blockRoot, signedEnvelope, applied, repair != nil)
	// Mark the pending notification before releasing waiters so a stale
	// waiter cannot retire the generation. The owner sends events later.
	if err == nil && indexed && repair != nil && repair.generation != 0 {
		f.envelopeIndexRepairs.markNotify(*repair)
	}
	// With a full tracker the actual index writer owns the notification.
	// A later importer can find the same values already durable.
	return envelope, indexed && err == nil, err
}

func (f *ForkChoiceStore) writeExecutionPayloadEnvelopeIndices(ctx context.Context, blockRoot common.Hash, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, applied, knownPersisted bool) (*cltypes.SignedExecutionPayloadEnvelope, bool, error) {
	if !applied && !knownPersisted {
		if signedEnvelope != nil && signedEnvelope.Message != nil && signedEnvelope.Message.Payload != nil {
			indexState, err := f.readExecutionPayloadEnvelopeIndexState(ctx, blockRoot, signedEnvelope.Message.Payload.SlotNumber)
			if err != nil {
				return nil, false, err
			}
			if indexState.structurallyUsable(signedEnvelope.Signature) {
				return signedEnvelope, false, nil
			}
		}
		var err error
		signedEnvelope, err = f.forkGraph.ReadEnvelopeFromDisk(blockRoot)
		if err != nil {
			return signedEnvelope, false, err
		}
	}
	if signedEnvelope == nil || signedEnvelope.Message == nil || signedEnvelope.Message.Payload == nil {
		return signedEnvelope, false, errors.New("persisted execution payload envelope is incomplete")
	}
	if !applied && !knownPersisted {
		f.reconcilePendingEnvelopeRead(blockRoot, signedEnvelope)
	}
	beaconSlot := signedEnvelope.Message.Payload.SlotNumber
	indexState, err := f.readExecutionPayloadEnvelopeIndexState(ctx, blockRoot, beaconSlot)
	if err != nil || indexState.exactValues(signedEnvelope.Message.Payload.BlockNumber, signedEnvelope.Message.Payload.BlockHash, signedEnvelope.Signature) {
		return signedEnvelope, false, err
	}
	err = f.db.Update(ctx, func(tx kv.RwTx) error {
		if err := beacon_indicies.WriteExecutionPayloadEnvelopeIndicies(tx, blockRoot, signedEnvelope.Message); err != nil {
			return err
		}
		return beacon_indicies.WriteExecutionPayloadEnvelopeSignature(tx, beaconSlot, blockRoot, signedEnvelope.Signature)
	})
	return signedEnvelope, err == nil, err
}

// applyLocalSelfBuildEnvelope coordinates fork-choice ownership around local envelope processing.
func (f *ForkChoiceStore) applyLocalSelfBuildEnvelope(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, missingMode missingEnvelopeMode) (bool, error) {
	if signedEnvelope.Message == nil {
		return false, fmt.Errorf("%w: signed envelope has nil message", ErrInvalidExecutionPayloadEnvelope)
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	return f.applyLocalSelfBuildEnvelopeCoordinated(ctx, signedEnvelope, missingMode)
}

// applyLocalSelfBuildEnvelopeCoordinated starts with f.mu held and releases it during payload validation.
func (f *ForkChoiceStore) applyLocalSelfBuildEnvelopeCoordinated(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, missingMode missingEnvelopeMode) (bool, error) {
	if signedEnvelope.Message == nil {
		return false, errors.New("signed envelope has nil message")
	}

	envelope := signedEnvelope.Message
	beaconBlockRoot := envelope.BeaconBlockRoot

	if f.IsEnvelopeRejected(beaconBlockRoot) {
		return false, fmt.Errorf("%w: envelope previously rejected for root %x", ErrInvalidExecutionPayloadEnvelope, beaconBlockRoot)
	}
	if f.forkGraph.HasEnvelope(beaconBlockRoot) {
		return false, nil
	}

	blockState, err := f.getStateLocked(beaconBlockRoot)
	if err != nil {
		return false, fmt.Errorf("%w: applyLocalSelfBuildEnvelopeCoordinated: failed to get block state: %w", errPendingEnvelopeAgeBounded, err)
	}
	if blockState == nil {
		if missingMode == queueMissingEnvelope {
			f.pendingLocalSelfBuildEnvelopes.Add(beaconBlockRoot, signedEnvelope)
		}
		log.Trace("applyLocalSelfBuildEnvelopeCoordinated: block state not found", "beaconBlockRoot", common.Hash(beaconBlockRoot))
		return false, fmt.Errorf("%w: block state not found for beacon_block_root %v", ErrIgnore, common.Hash(beaconBlockRoot))
	}

	block, ok := f.forkGraph.GetBlock(beaconBlockRoot)
	if !ok || block == nil {
		if missingMode == queueMissingEnvelope {
			f.pendingLocalSelfBuildEnvelopes.Add(beaconBlockRoot, signedEnvelope)
		}
		log.Trace("applyLocalSelfBuildEnvelopeCoordinated: block not found in fork graph", "beaconBlockRoot", common.Hash(beaconBlockRoot))
		return false, fmt.Errorf("%w: block not found in fork graph for beacon_block_root %v", ErrIgnore, common.Hash(beaconBlockRoot))
	}
	finishImport := f.BeginPayloadImport(block.Block.Slot)
	defer finishImport()

	// Skip validateEnvelopeAgainstBlock — we produced this envelope locally.
	blockState.SetPreviousStateRoot(block.Block.StateRoot)
	if err := transition.DefaultMachine.ProcessExecutionPayloadEnvelope(blockState, signedEnvelope); err != nil {
		return false, fmt.Errorf("%w: applyLocalSelfBuildEnvelopeCoordinated: failed to verify execution payload: %w", ErrInvalidExecutionPayloadEnvelope, err)
	}

	// Validate payload with EL (NewPayload).
	if f.engine != nil {
		block, _, err = f.validateEnvelopeHashesLocked(signedEnvelope, block, false)
		if err != nil {
			return false, err
		}
		payloadStatus, validationErr := f.validatePayloadWithEL(ctx, envelope, block, common.Hash(beaconBlockRoot))
		validationApplied, err := f.applyTerminalPayloadValidationResultLocked(
			payloadStatus, validationErr, signedEnvelope, block,
			missingMode, f.pendingLocalSelfBuildEnvelopes.Add, "applyLocalSelfBuildEnvelopeCoordinated",
		)
		if err != nil {
			return false, err
		}
		if f.forkGraph.HasEnvelope(beaconBlockRoot) {
			if !validationApplied {
				return false, f.applyPayloadValidationResultLocked(payloadStatus, validationErr, envelope)
			}
			return false, nil
		}
		if _, err := f.refreshEnvelopeBlockLocked(beaconBlockRoot); err != nil {
			return false, fmt.Errorf("applyLocalSelfBuildEnvelopeCoordinated: failed to refresh block: %w", err)
		}
		if !validationApplied {
			if err := f.applyPayloadValidationResultLocked(payloadStatus, validationErr, envelope); err != nil {
				return false, err
			}
		}
	} else {
		if err := f.validatePayloadHashFallbackLocked(beaconBlockRoot, envelope.Payload.BlockHash, func() error {
			return cltypes.ValidateExecutionPayloadEnvelopeCommitments(f.beaconCfg, block, signedEnvelope)
		}); err != nil {
			if errors.Is(err, ErrInvalidExecutionPayloadEnvelope) {
				return false, err
			}
			return false, fmt.Errorf("%w: applyLocalSelfBuildEnvelopeCoordinated: local payload hash validation failed: %w", ErrInvalidExecutionPayloadEnvelope, err)
		}
		if f.forkGraph.HasEnvelope(beaconBlockRoot) {
			return false, nil
		}
		if _, err := f.refreshEnvelopeBlockLocked(beaconBlockRoot); err != nil {
			if missingMode == queueMissingEnvelope {
				f.pendingLocalSelfBuildEnvelopes.Add(beaconBlockRoot, signedEnvelope)
			}
			return false, fmt.Errorf("applyLocalSelfBuildEnvelopeCoordinated: failed to refresh block after local payload hash validation: %w", err)
		}
	}

	if err := f.forkGraph.DumpEnvelopeOnDisk(beaconBlockRoot, signedEnvelope); err != nil {
		if missingMode == queueMissingEnvelope {
			f.pendingLocalSelfBuildEnvelopes.Add(beaconBlockRoot, signedEnvelope)
		}
		return false, fmt.Errorf("%w: applyLocalSelfBuildEnvelopeCoordinated: failed to dump envelope: %w", ErrExecutionPayloadEnvelopePersistenceFailed, err)
	}
	f.cacheParentBuilderExitRequests(beaconBlockRoot, signedEnvelope)
	if envelope.Payload != nil {
		f.eth2Roots.Add(beaconBlockRoot, envelope.Payload.BlockHash)
		f.cacheExecutionPayloadGasLimit(beaconBlockRoot, envelope.Payload)
	}

	f.invalidateCachedHead()
	f.trackStoredEnvelope(beaconBlockRoot, signedEnvelope)

	return true, nil
}
