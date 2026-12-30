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

package services

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	gossipmgr "github.com/erigontech/erigon/cl/phase1/network/gossip"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/libp2p/go-libp2p/core/peer"
	"golang.org/x/sync/semaphore"
)

// seenEnvelopeKey tracks validated envelopes per (beaconBlockRoot, builderIndex).
type seenEnvelopeKey struct {
	beaconBlockRoot common.Hash
	builderIndex    uint64
}

// pendingEnvelopeKey keeps distinct signed envelopes for a block separate until
// validation, so a forged envelope cannot suppress a valid one.
type pendingEnvelopeKey struct {
	blockRoot    common.Hash
	envelopeHash common.Hash
}

// envelopeSigner identifies who must have signed a pending envelope. Builder and validator
// indices are separate namespaces, so the kind is part of the key.
type envelopeSigner struct {
	selfBuild bool
	index     uint64
}

type pendingEnvelopeJob struct {
	signer                *envelopeSigner
	envelope              *cltypes.SignedExecutionPayloadEnvelope
	ownedBytes            uint64
	receivedAt            time.Time
	processing            atomic.Bool
	finishPendingEnvelope func()
}

type pendingEnvelopeLookupRetry struct {
	retryAt     int64
	stateReplay bool
}

const (
	seenEnvelopeCacheSize              = 1000
	duplicateReplayFailedCacheSize     = 16
	pendingEnvelopeExpiry              = 30 * time.Second
	pendingEnvelopeCheckInterval       = 100 * time.Millisecond
	pendingEnvelopeLookupRetryInterval = 5 * time.Second
	maxPendingEnvelopes                = 1024
	maxPendingEnvelopesPerSigner       = 4
	maxPendingEnvelopeBytesPerSigner   = clparams.MaxPayloadSize
	maxPendingEnvelopeBytes            = 4 * clparams.MaxChunkSize
	maxBackgroundImportBytes           = maxPendingEnvelopeBytes
	// Bounds the context-aware waits of one import, such as the payload-validation admission and the
	// EL call. It equals the remote Engine API client's NewPayload timeout, which the embedded EL lacks.
	executionPayloadImportTimeout = execution_client.DefaultRPCHTTPTimeout
)

var errDuplicateRead = fmt.Errorf("%w: stored envelope temporarily unavailable", ErrIgnore)

var errEnvelopeBlockUnavailable = errors.New("execution payload envelope block unavailable")

type executionPayloadService struct {
	ctx             context.Context
	syncedData      synced_data.SyncedData
	forkchoiceStore forkchoice.ForkChoiceStorage
	ethClock        eth_clock.EthereumClock
	beaconCfg       *clparams.BeaconChainConfig
	emitters        *beaconevents.EventEmitter
	gossipManager   gossipmgr.Gossip

	// Cache to track seen envelopes: (beaconBlockRoot, builderIndex) -> struct{}
	seenEnvelopesCache *lru.Cache[seenEnvelopeKey, struct{}]

	// Payload block hashes whose duplicate is being validated. A copy for a hash in it is dropped, never waited on.
	duplicateInFlight sync.Map
	// Beacon block roots whose state replay failed for a duplicate; copies are ignored for a slot.
	duplicateReplayFailed *lru.CacheWithTTL[common.Hash, struct{}]

	pending               *pendingJobQueue[pendingEnvelopeKey, *pendingEnvelopeJob]
	pendingBytes          atomic.Uint64
	pendingMu             sync.Mutex
	pendingLookupRetryAt  sync.Map
	backgroundImportBytes *semaphore.Weighted
	now                   func() time.Time
}

// NewExecutionPayloadService creates a new execution payload service
func NewExecutionPayloadService(
	ctx context.Context,
	syncedData synced_data.SyncedData,
	forkchoiceStore forkchoice.ForkChoiceStorage,
	ethClock eth_clock.EthereumClock,
	beaconCfg *clparams.BeaconChainConfig,
	emitters *beaconevents.EventEmitter,
	gossipManager gossipmgr.Gossip,
) ExecutionPayloadService {
	seenEnvelopesCache, err := lru.New[seenEnvelopeKey, struct{}]("seen_envelopes", seenEnvelopeCacheSize)
	if err != nil {
		panic(err)
	}
	s := &executionPayloadService{
		ctx:                   ctx,
		syncedData:            syncedData,
		forkchoiceStore:       forkchoiceStore,
		ethClock:              ethClock,
		beaconCfg:             beaconCfg,
		emitters:              emitters,
		gossipManager:         gossipManager,
		seenEnvelopesCache:    seenEnvelopesCache,
		duplicateReplayFailed: lru.NewWithTTL[common.Hash, struct{}]("duplicate_envelope_replay_failed", duplicateReplayFailedCacheSize, time.Duration(beaconCfg.SecondsPerSlot)*time.Second),
		backgroundImportBytes: semaphore.NewWeighted(int64(maxBackgroundImportBytes)),
		now:                   time.Now,
	}
	s.pending = s.newPendingQueue(ctx)
	return s
}

func (s *executionPayloadService) newPendingQueue(ctx context.Context) *pendingJobQueue[pendingEnvelopeKey, *pendingEnvelopeJob] {
	return newPendingJobQueue(ctx, pendingJobQueueOptions{
		name:          "execution_payload_envelope",
		capacity:      maxPendingEnvelopes,
		expiry:        pendingEnvelopeExpiry,
		checkInterval: pendingEnvelopeCheckInterval,
	},
		s.tryProcessPendingEnvelope,
		func(_ context.Context, key pendingEnvelopeKey, job *pendingEnvelopeJob) {
			s.releaseRemovedPendingEnvelope(key, job)
		},
		func(key pendingEnvelopeKey, job *pendingEnvelopeJob) {
			s.releaseRemovedPendingEnvelope(key, job)
			log.Trace("Pending envelope expired", "blockRoot", key.blockRoot)
		})
}

func (s *executionPayloadService) clearPendingLookupRetryIfUnused(seenKey seenEnvelopeKey) {
	retry, ok := s.pendingLookupRetryAt.Load(seenKey)
	if !ok {
		return
	}
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	identityPending := false
	s.pending.jobs.Range(func(_, value any) bool {
		job := value.(*pendingJob[*pendingEnvelopeJob]).msg
		if job.envelope != nil && job.envelope.Message != nil &&
			job.envelope.Message.BeaconBlockRoot == seenKey.beaconBlockRoot &&
			job.envelope.Message.BuilderIndex == seenKey.builderIndex {
			identityPending = true
			return false
		}
		return true
	})
	if !identityPending {
		s.pendingLookupRetryAt.CompareAndDelete(seenKey, retry)
	}
}

func (s *executionPayloadService) Names() []string {
	return []string{gossip.TopicNameExecutionPayload}
}

func (s *executionPayloadService) IsMyGossipMessage(name string) bool {
	return name == gossip.TopicNameExecutionPayload
}

func (s *executionPayloadService) DecodeGossipMessage(_ peer.ID, data []byte, version clparams.StateVersion) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	if err := cltypes.ValidateExecutionPayloadEnvelopeVersion(version); err != nil {
		return nil, err
	}
	obj := &cltypes.SignedExecutionPayloadEnvelope{
		Message: cltypes.NewExecutionPayloadEnvelopeWithVersion(s.beaconCfg, version),
	}
	if err := obj.DecodeSSZStrict(data, int(version)); err != nil {
		return nil, err
	}
	return obj, nil
}

// ProcessMessage processes an execution payload envelope according to the gossip spec.
// Reference: https://github.com/ethereum/consensus-specs/blob/dev/specs/_features/epbs/p2p-interface.md#execution_payload
// [New in Gloas:EIP7732]
func (s *executionPayloadService) ProcessMessage(ctx context.Context, _ *uint64, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error {
	receivedAt := time.Now()
	if s.now != nil {
		receivedAt = s.now()
	}
	err := s.processMessage(ctx, signedEnvelope, receivedAt, nil)
	if errors.Is(err, errEnvelopeBlockUnavailable) || errors.Is(err, forkchoice.ErrIgnore) ||
		errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %v", ErrIgnore, err) //nolint:errorlint // converting, not wrapping: the forkchoice sentinels must not stay matchable
	}
	return err
}

func (s *executionPayloadService) processMessage(
	ctx context.Context,
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	receivedAt time.Time,
	preclaimedAdmission *forkchoice.ExecutionPayloadEnvelopeAdmissionToken,
) error {
	var (
		admissionToken forkchoice.ExecutionPayloadEnvelopeAdmissionToken
		hasAdmission   bool
	)
	if preclaimedAdmission != nil {
		admissionToken = *preclaimedAdmission
		hasAdmission = true
	}
	defer func() {
		if hasAdmission {
			s.forkchoiceStore.FinishExecutionPayloadEnvelopeForGossip(admissionToken, false)
		}
	}()
	if signedEnvelope == nil || signedEnvelope.Message == nil {
		return errors.New("nil execution payload envelope")
	}
	envelope := signedEnvelope.Message
	beaconBlockRoot := envelope.BeaconBlockRoot
	builderIndex := envelope.BuilderIndex
	block, blockKnown := s.forkchoiceStore.GetBlock(beaconBlockRoot)
	if (!blockKnown || block == nil) && s.forkchoiceStore.IsBlockInvalid(beaconBlockRoot) {
		return fmt.Errorf("%w: beacon block %v failed validation", forkchoice.ErrInvalidExecutionPayloadEnvelope, beaconBlockRoot)
	}

	log.Trace("Received execution payload via gossip",
		"beaconBlockRoot", beaconBlockRoot,
		"builderIndex", builderIndex)
	if err := validateEnvelopeLimits(s.beaconCfg, envelope); err != nil {
		if !blockKnown || block == nil {
			return fmt.Errorf("%w: invalid execution payload envelope for unknown block: %w", ErrIgnore, err)
		}
		return err
	}
	if err := signedEnvelope.ValidateForConfig(s.beaconCfg); err != nil {
		if !blockKnown || block == nil {
			return fmt.Errorf("%w: invalid execution payload envelope for unknown block: %w", ErrIgnore, err)
		}
		return fmt.Errorf("invalid execution payload envelope: %w", err)
	}
	if envelope.Payload == nil {
		return errors.New("nil execution payload")
	}
	finalizedSlot := s.forkchoiceStore.FinalizedCheckpoint().Epoch * s.beaconCfg.SlotsPerEpoch
	if envelope.Payload.SlotNumber < finalizedSlot {
		return fmt.Errorf("%w: envelope slot %d < finalized slot %d", ErrIgnore, envelope.Payload.SlotNumber, finalizedSlot)
	}

	// [IGNORE] The envelope's block root has been seen (via gossip or non-gossip sources)
	// A client MAY queue payload for processing once the block is retrieved.
	if !blockKnown || block == nil {
		if currentSlot := s.ethClock.GetCurrentSlot(); currentSlot < envelope.Payload.SlotNumber &&
			!s.ethClock.IsSlotCurrentSlotWithMaximumClockDisparity(envelope.Payload.SlotNumber) {
			return fmt.Errorf("%w: envelope is from a future slot: %d > %d", ErrIgnore, envelope.Payload.SlotNumber, currentSlot)
		}
		queued, err := s.queueSignedEnvelope(beaconBlockRoot, nil, signedEnvelope, receivedAt)
		if err != nil {
			return err
		}
		if !queued {
			return fmt.Errorf("%w: execution payload envelope already queued", errEnvelopeBlockUnavailable)
		}
		log.Trace("Queued execution payload envelope for later processing",
			"beaconBlockRoot", beaconBlockRoot,
			"builderIndex", builderIndex)
		return errEnvelopeBlockUnavailable
	}
	if block.Block == nil {
		return fmt.Errorf("%w: beacon block %v is incomplete", ErrIgnore, beaconBlockRoot)
	}
	if err := cltypes.ValidateExecutionPayloadEnvelopeBuilderIndex(block, signedEnvelope); err != nil {
		return fmt.Errorf("%w: %w", forkchoice.ErrInvalidExecutionPayloadEnvelope, err)
	}

	// [IGNORE] The node has not seen another valid SignedExecutionPayloadEnvelope
	// for this block root from this builder.
	seenKey := seenEnvelopeKey{
		beaconBlockRoot: beaconBlockRoot,
		builderIndex:    builderIndex,
	}
	if s.seenEnvelopesCache.Contains(seenKey) {
		if err := s.handleDuplicate(block, signedEnvelope, nil, receivedAt, nil); err != nil {
			return err
		}
		return fmt.Errorf("%w: already seen envelope for block %v from builder %d", ErrIgnore, beaconBlockRoot, builderIndex)
	}

	var err error
	if !hasAdmission {
		admissionToken, err = s.forkchoiceStore.ClaimExecutionPayloadEnvelopeForGossip(ctx, beaconBlockRoot, builderIndex)
		if errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeLookupRequired) {
			persisted, readErr := s.forkchoiceStore.ReadEnvelopeFromDisk(beaconBlockRoot)
			if readErr == nil && persisted != nil && persisted.Message != nil {
				if validationErr := s.handleDuplicate(block, signedEnvelope, persisted, receivedAt, nil); validationErr != nil {
					return validationErr
				}
				return fmt.Errorf("%w: %w", ErrIgnore, err)
			}
			s.forkchoiceStore.ForgetExecutionPayloadEnvelopeForGossip(beaconBlockRoot, builderIndex)
			admissionToken, err = s.forkchoiceStore.ClaimExecutionPayloadEnvelopeForGossip(ctx, beaconBlockRoot, builderIndex)
		}
		if err != nil {
			if errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy) {
				bid := block.Block.Body.GetSignedExecutionPayloadBid().Message
				if envelope.Payload.SlotNumber != block.Block.Slot || envelope.ParentBeaconBlockRoot != block.Block.ParentRoot || envelope.Payload.BlockHash != bid.BlockHash ||
					envelope.Payload.PrevRandao != bid.PrevRandao || envelope.Payload.GasLimit != bid.GasLimit {
					return fmt.Errorf("%w: slot, parent root, block hash, randao or gas limit differs from the beacon block", err)
				}
				if _, queueErr := s.queueSignedEnvelope(beaconBlockRoot, block, signedEnvelope, receivedAt); queueErr != nil {
					return fmt.Errorf("%w: %w", err, queueErr)
				}
				return err
			}
			if errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeLookupRequired) {
				s.forkchoiceStore.ForgetExecutionPayloadEnvelopeForGossip(beaconBlockRoot, builderIndex)
			} else if errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen) {
				if validationErr := s.handleDuplicate(block, signedEnvelope, nil, receivedAt, nil); validationErr != nil {
					return validationErr
				}
			}
			return fmt.Errorf("%w: %w", ErrIgnore, err)
		}
		hasAdmission = true
	}

	if err := s.forkchoiceStore.ValidateExecutionPayloadEnvelopeForGossip(signedEnvelope); err != nil {
		if errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeStateUnavailable) {
			s.forkchoiceStore.QueuePendingExecutionPayloadEnvelope(signedEnvelope, receivedAt)
		}
		if errors.Is(err, forkchoice.ErrIgnore) {
			return err
		}
		return fmt.Errorf("%w: %w", forkchoice.ErrInvalidExecutionPayloadEnvelope, err)
	}
	s.forkchoiceStore.RecordGossipExecutionPayload(envelope.Payload.BlockHash, envelope.Payload.GasLimit)
	// The gossip checks do not compare the blob hashes with the bid. The import does, but only later.
	if forkchoice.ValidatePayloadBlobHashes(envelope.Payload, block.Block.Body.GetSignedExecutionPayloadBid().Message.VersionedHashes()) == nil {
		s.forkchoiceStore.RecordGossipEnvelope(signedEnvelope)
	}
	if s.pending.count.Load() > 0 {
		receivedAt = s.earliestQueuedArrival(beaconBlockRoot, signedEnvelope, receivedAt)
	}
	if !s.forkchoiceStore.ExecutionPayloadInvalidated(beaconBlockRoot, envelope.Payload.BlockHash) {
		s.forkchoiceStore.RecordExecutionPayloadArrival(beaconBlockRoot, envelope.Payload.SlotNumber, receivedAt)
	}
	s.emitters.NotifyEnvelopeArrived(beaconBlockRoot)
	var importBytes int64
	if preclaimedAdmission == nil {
		importBytes = int64(signedEnvelope.EncodingSizeSSZ())
		if !s.backgroundImportBytes.TryAcquire(importBytes) {
			queued, queueErr := s.queuePendingEnvelope(beaconBlockRoot, signedEnvelope, receivedAt)
			if queueErr != nil {
				return fmt.Errorf("%w: %w", ErrIgnore, queueErr)
			}
			if !queued {
				return fmt.Errorf("%w: execution payload envelope already queued", ErrIgnore)
			}
			return fmt.Errorf("%w: background import byte capacity reached", ErrIgnore)
		}
	}
	finishHold := s.forkchoiceStore.BeginPendingPayloadEnvelope(beaconBlockRoot)
	finishPendingEnvelope := func() {
		s.backgroundImportBytes.Release(importBytes)
		finishHold()
	}
	s.seenEnvelopesCache.Add(seenKey, struct{}{})
	handedOff := false
	defer func() {
		if !handedOff {
			s.seenEnvelopesCache.Remove(seenKey)
			finishPendingEnvelope()
		}
	}()
	// importEnvelope now owns the admission token, the seen entry and the hold.
	if preclaimedAdmission != nil {
		handedOff, hasAdmission = true, false
		if err := s.importEnvelope(signedEnvelope, receivedAt, seenKey, admissionToken, finishPendingEnvelope); err != nil {
			return err
		}
		s.emitExecutionPayloadGossip(block, envelope)
		return nil
	}
	s.emitExecutionPayloadGossip(block, envelope)
	handedOff, hasAdmission = true, false
	go func() {
		_ = s.importEnvelope(signedEnvelope, receivedAt, seenKey, admissionToken, finishPendingEnvelope)
	}()

	return nil
}

// Another import can store the envelope while gossip waits for admission.
// The seen key includes only the block root and builder, so check the signed contents.
func (s *executionPayloadService) handleDuplicate(block *cltypes.SignedBeaconBlock, incoming, stored *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time, queued *pendingEnvelopeKey) error {
	root, payload := incoming.Message.BeaconBlockRoot, incoming.Message.Payload
	if payload.BlockHash != block.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash {
		return nil
	}
	if err := s.validateDuplicate(incoming); err != nil {
		return err
	}
	if queued != nil {
		receivedAt = s.queuedArrival(*queued, receivedAt)
	}
	if s.forkchoiceStore.ExecutionPayloadReceivedBefore(root, receivedAt) {
		return nil
	}
	matched := stored.Equal(incoming)
	if stored == nil && !s.forkchoiceStore.ExecutionPayloadInvalidated(root, payload.BlockHash) {
		held, _ := s.forkchoiceStore.GetGossipEnvelope(root)
		matched = held.Equal(incoming)
		if !matched {
			// A suppressed or failed state replay must not turn every live duplicate into a disk read.
			// The queue is bounded, and a queued receipt has no later chance.
			_, validated := s.forkchoiceStore.GetGossipExecutionPayloadGasLimit(payload.BlockHash)
			if !validated && queued == nil || !s.forkchoiceStore.HasEnvelope(root) {
				return nil
			}
			persisted, err := s.forkchoiceStore.ReadEnvelopeFromDisk(root)
			if err != nil {
				return errDuplicateRead
			}
			matched = persisted.Equal(incoming)
		}
	}
	if matched {
		if queued != nil {
			receivedAt = s.queuedArrival(*queued, receivedAt)
		}
		s.forkchoiceStore.RecordKnownEnvelopeArrival(incoming, receivedAt)
	}
	return nil
}

// validateDuplicate warms the gossip gas-limit cache when possible. A concurrent
// validation or failed replay can skip this work, so a nil error does not mean that the envelope is valid.
func (s *executionPayloadService) validateDuplicate(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error {
	blockRoot, payload := signedEnvelope.Message.BeaconBlockRoot, signedEnvelope.Message.Payload
	if _, ok := s.forkchoiceStore.GetGossipExecutionPayloadGasLimit(payload.BlockHash); ok {
		return nil
	}
	if _, busy := s.duplicateInFlight.LoadOrStore(payload.BlockHash, struct{}{}); busy {
		return nil
	}
	defer s.duplicateInFlight.Delete(payload.BlockHash)
	if _, failed := s.duplicateReplayFailed.Get(blockRoot); failed {
		return nil
	}
	if _, ok := s.forkchoiceStore.GetGossipExecutionPayloadGasLimit(payload.BlockHash); ok {
		return nil
	}
	err := s.forkchoiceStore.ValidateExecutionPayloadEnvelopeForGossip(signedEnvelope)
	switch {
	case err == nil:
		s.forkchoiceStore.RecordGossipExecutionPayload(payload.BlockHash, payload.GasLimit)
	case errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeStateReplayFailed),
		errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeStateUnavailable):
		s.duplicateReplayFailed.Add(blockRoot, struct{}{})
	case !errors.Is(err, forkchoice.ErrIgnore):
		return fmt.Errorf("%w: %w", forkchoice.ErrInvalidExecutionPayloadEnvelope, err)
	}
	return nil
}

func (s *executionPayloadService) importEnvelope(
	signedEnvelope *cltypes.SignedExecutionPayloadEnvelope,
	receivedAt time.Time,
	seenKey seenEnvelopeKey,
	token forkchoice.ExecutionPayloadEnvelopeAdmissionToken,
	finishPendingEnvelope func(),
) (importErr error) {
	keepSeen := false
	defer func() {
		if r := recover(); r != nil {
			log.Warn("Recovered from panicking execution payload envelope import", "beaconBlockRoot", seenKey.beaconBlockRoot, "builderIndex", seenKey.builderIndex, "panic", r)
			importErr = fmt.Errorf("execution payload envelope import panicked: %v", r)
		}
		if !keepSeen {
			// Pubsub drops identical redeliveries, so transient failures must be unseen for a later copy to retry.
			s.seenEnvelopesCache.Remove(seenKey)
		}
		s.forkchoiceStore.FinishExecutionPayloadEnvelopeForGossip(token, keepSeen)
		finishPendingEnvelope()
	}()
	ctx, cancel := context.WithTimeout(s.ctx, executionPayloadImportTimeout)
	defer cancel()
	err := s.forkchoiceStore.OnExecutionPayloadAt(ctx, signedEnvelope, true, true, receivedAt)
	keepSeen = err == nil ||
		errors.Is(err, forkchoice.ErrInvalidExecutionPayloadEnvelope) ||
		errors.Is(err, forkchoice.ErrEIP7594ColumnDataNotAvailable) ||
		s.forkchoiceStore.HasEnvelope(seenKey.beaconBlockRoot)
	if err != nil {
		log.Debug("Failed to import execution payload envelope", "beaconBlockRoot", seenKey.beaconBlockRoot, "builderIndex", seenKey.builderIndex, "err", err)
	}
	if keepSeen || errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopePersistenceFailed) {
		return nil
	}
	return err
}

func validateEnvelopeLimits(cfg *clparams.BeaconChainConfig, envelope *cltypes.ExecutionPayloadEnvelope) error {
	if cfg == nil || envelope == nil || envelope.Payload == nil {
		return errors.New("missing execution payload envelope fields")
	}
	if err := validateExecutionRequestsLimits(cfg, envelope.ExecutionRequests); err != nil {
		return err
	}
	if envelope.Payload.Withdrawals == nil {
		return errors.New("missing payload withdrawals")
	}
	if uint64(envelope.Payload.Withdrawals.Len()) > cfg.MaxWithdrawalsPerPayload {
		return fmt.Errorf("payload withdrawals count %d exceeds limit %d", envelope.Payload.Withdrawals.Len(), cfg.MaxWithdrawalsPerPayload)
	}
	return nil
}

func (s *executionPayloadService) emitExecutionPayloadGossip(block *cltypes.SignedBeaconBlock, envelope *cltypes.ExecutionPayloadEnvelope) {
	s.emitters.Operation().SendExecutionPayloadGossip(&beaconevents.ExecutionPayloadGossipData{
		Slot:         block.Block.Slot,
		BuilderIndex: envelope.BuilderIndex,
		BlockHash:    envelope.Payload.BlockHash,
		BlockRoot:    envelope.BeaconBlockRoot,
	})
}

func newPendingEnvelopeKey(blockRoot common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope) (pendingEnvelopeKey, error) {
	envelopeHash, err := envelope.HashSSZ()
	if err != nil {
		return pendingEnvelopeKey{}, fmt.Errorf("failed to hash envelope for pending queue: %w", err)
	}
	return pendingEnvelopeKey{blockRoot: blockRoot, envelopeHash: envelopeHash}, nil
}

// A signature that does not match is only ignored: the head may be on another fork.
func (s *executionPayloadService) queueSignedEnvelope(blockRoot common.Hash, block *cltypes.SignedBeaconBlock, envelope *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) (bool, error) {
	key, err := newPendingEnvelopeKey(blockRoot, envelope)
	if err != nil {
		return false, fmt.Errorf("%w: %w", errEnvelopeBlockUnavailable, err)
	}
	if s.updateQueuedArrival(key, receivedAt) {
		return false, nil
	}
	signer, pk, domain, err := s.resolveEnvelopeSigner(block, envelope.Message)
	if err != nil {
		return false, fmt.Errorf("%w: cannot resolve envelope signer: %w", ErrIgnore, err)
	}
	s.pendingMu.Lock()
	// A later copy can fill the last signer slot while we resolve the key.
	if s.updateQueuedArrival(key, receivedAt) {
		s.pendingMu.Unlock()
		return false, nil
	}
	err = s.signerPendingAdmit(signer, uint64(envelope.EncodingSizeSSZ()))
	s.pendingMu.Unlock()
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrIgnore, err)
	}
	if err := forkchoice.VerifyEnvelopeSignature(envelope, domain, pk); err != nil {
		return false, fmt.Errorf("%w: envelope signature does not match the head state: %w", ErrIgnore, err)
	}
	queued, err := s.queuePendingEnvelopeWithKey(key, envelope, receivedAt, &signer)
	if err != nil {
		return false, fmt.Errorf("%w: %w", errEnvelopeBlockUnavailable, err)
	}
	return queued, nil
}

func (s *executionPayloadService) resolveEnvelopeSigner(block *cltypes.SignedBeaconBlock, envelope *cltypes.ExecutionPayloadEnvelope) (signer envelopeSigner, pk [48]byte, domain []byte, err error) {
	slot := envelope.Payload.SlotNumber
	selfBuild := envelope.BuilderIndex == clparams.BuilderIndexSelfBuild
	err = s.syncedData.ViewHeadState(func(head *state.CachingBeaconState) error {
		var proposer uint64
		switch {
		case block != nil:
			proposer, slot = block.Block.ProposerIndex, block.Block.Slot
		case selfBuild:
			var ok bool
			if proposer, ok = head.ProposerIndexFromLookahead(slot); !ok {
				return fmt.Errorf("slot %d is outside the proposer lookahead", slot)
			}
		case !state.IsActiveBuilder(head, envelope.BuilderIndex):
			return fmt.Errorf("builder index %d is not an active builder", envelope.BuilderIndex)
		}
		signer = envelopeSigner{index: envelope.BuilderIndex}
		if selfBuild {
			signer = envelopeSigner{selfBuild: true, index: proposer}
		}
		pk, domain, err = forkchoice.EnvelopeSignerAtHead(s.beaconCfg, head, envelope.BuilderIndex, proposer, slot)
		return err
	})
	return signer, pk, domain, err
}

var (
	errSignerEntryCap  = errors.New("pending envelope entry cap of the signer reached")
	errSignerByteLimit = errors.New("pending envelope byte limit of the signer reached")
)

// signerPendingAdmit checks the load the signer puts on the pending queue. The byte limit keeps
// the global byte budget from being filled by a few signers. The caller holds pendingMu, which
// every insertion of a signer's job holds, so the scan never counts a job inserted after it began.
func (s *executionPayloadService) signerPendingAdmit(signer envelopeSigner, addBytes uint64) error {
	entries, bytes := 0, uint64(0)
	s.pending.jobs.Range(func(_, value any) bool {
		if job := value.(*pendingJob[*pendingEnvelopeJob]).msg; job.signer != nil && *job.signer == signer {
			entries++
			bytes += job.ownedBytes
		}
		return true
	})
	if entries >= maxPendingEnvelopesPerSigner {
		return fmt.Errorf("%w: signer %+v", errSignerEntryCap, signer)
	}
	if addBytes > maxPendingEnvelopeBytesPerSigner || bytes > maxPendingEnvelopeBytesPerSigner-addBytes {
		return fmt.Errorf("%w: signer %+v", errSignerByteLimit, signer)
	}
	return nil
}

func (s *executionPayloadService) queuePendingEnvelope(blockRoot common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) (bool, error) {
	key, err := newPendingEnvelopeKey(blockRoot, envelope)
	if err != nil {
		return false, err
	}
	return s.queuePendingEnvelopeWithKey(key, envelope, receivedAt, nil)
}

// Replace the queue entry so an in-flight retry cannot remove an earlier
// receipt with CompareAndDelete. The single retry loop will revisit the same
// signed envelope with its original expiry, byte reservation and forkchoice hold.
func (s *executionPayloadService) updateQueuedArrival(key pendingEnvelopeKey, receivedAt time.Time) bool {
	for {
		value, ok := s.pending.jobs.Load(key)
		if !ok {
			return false
		}
		current := value.(*pendingJob[*pendingEnvelopeJob])
		job := current.msg
		if !receivedAt.Before(job.receivedAt) {
			return true
		}
		earlier := &pendingEnvelopeJob{
			signer:                job.signer,
			envelope:              job.envelope,
			ownedBytes:            job.ownedBytes,
			receivedAt:            receivedAt,
			finishPendingEnvelope: job.finishPendingEnvelope,
		}
		if s.pending.jobs.CompareAndSwap(key, current, &pendingJob[*pendingEnvelopeJob]{msg: earlier, creationTime: current.creationTime}) {
			return true
		}
	}
}

func (s *executionPayloadService) queuePendingEnvelopeWithKey(key pendingEnvelopeKey, envelope *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time, signer *envelopeSigner) (bool, error) {
	ownedBytes := envelope.EncodingSizeSSZ()
	if ownedBytes <= 0 {
		return false, errors.New("invalid pending execution payload envelope size")
	}
	ownedBytes64 := uint64(ownedBytes)

	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	if s.updateQueuedArrival(key, receivedAt) {
		return false, nil
	}
	if signer != nil {
		if err := s.signerPendingAdmit(*signer, ownedBytes64); err != nil {
			return false, err
		}
	}
	currentBytes := s.pendingBytes.Load()
	if ownedBytes64 > maxPendingEnvelopeBytes || currentBytes > maxPendingEnvelopeBytes-ownedBytes64 {
		return false, errors.New("pending execution payload envelope capacity reached")
	}
	if !s.pending.reserve() {
		return false, fmt.Errorf("pending execution payload envelope capacity reached: %w", errPendingJobQueueFull)
	}
	s.pendingBytes.Store(currentBytes + ownedBytes64)
	job := &pendingEnvelopeJob{
		signer:     signer,
		envelope:   envelope,
		ownedBytes: ownedBytes64,
		receivedAt: receivedAt,
	}
	job.finishPendingEnvelope = s.forkchoiceStore.BeginPendingPayloadEnvelope(key.blockRoot)
	s.pending.storeReserved(key, job)
	return true, nil
}

func (s *executionPayloadService) releasePendingEnvelope(job *pendingEnvelopeJob) {
	if job.finishPendingEnvelope != nil {
		job.finishPendingEnvelope()
	}
	s.releasePendingEnvelopeAccounting(job)
}

func (s *executionPayloadService) releaseRemovedPendingEnvelope(key pendingEnvelopeKey, job *pendingEnvelopeJob) {
	s.releasePendingEnvelope(job)
	if job.envelope != nil && job.envelope.Message != nil {
		seenKey := seenEnvelopeKey{key.blockRoot, job.envelope.Message.BuilderIndex}
		s.clearPendingLookupRetryIfUnused(seenKey)
	}
}

func (s *executionPayloadService) releasePendingEnvelopeAccounting(job *pendingEnvelopeJob) {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	currentBytes := s.pendingBytes.Load()
	if job.ownedBytes >= currentBytes {
		s.pendingBytes.Store(0)
	} else {
		s.pendingBytes.Store(currentBytes - job.ownedBytes)
	}
}

// An attestation can read the arrival before the next pending queue tick.
func (s *executionPayloadService) earliestQueuedArrival(root common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) time.Time {
	key, err := newPendingEnvelopeKey(root, envelope)
	if err != nil {
		return receivedAt
	}
	return s.queuedArrival(key, receivedAt)
}

func (s *executionPayloadService) queuedArrival(key pendingEnvelopeKey, receivedAt time.Time) time.Time {
	if queued, ok := s.pending.jobs.Load(key); ok {
		if at := queued.(*pendingJob[*pendingEnvelopeJob]).msg.receivedAt; at.Before(receivedAt) {
			return at
		}
	}
	return receivedAt
}

// tryProcessPendingEnvelope retains queue ownership until validation finishes or forkchoice takes over.
func (s *executionPayloadService) tryProcessPendingEnvelope(ctx context.Context, key pendingEnvelopeKey, job *pendingEnvelopeJob) pendingJobDecision {
	block, ok := s.forkchoiceStore.GetBlock(key.blockRoot)
	if (!ok || block == nil) && s.forkchoiceStore.IsBlockInvalid(key.blockRoot) {
		return pendingJobRemoveThenProcess
	}
	if !ok || block == nil || block.Block == nil || !job.processing.CompareAndSwap(false, true) {
		return pendingJobKeep
	}
	if job.envelope == nil || job.envelope.Message == nil || job.envelope.Message.BeaconBlockRoot != key.blockRoot {
		return pendingJobRemoveThenProcess
	}
	if err := cltypes.ValidateExecutionPayloadEnvelopeBuilderIndex(block, job.envelope); err != nil {
		return pendingJobRemoveThenProcess
	}
	seenKey := seenEnvelopeKey{key.blockRoot, job.envelope.Message.BuilderIndex}
	if retryAt, ok := s.pendingLookupRetryAt.Load(seenKey); ok {
		retry := retryAt.(pendingEnvelopeLookupRetry)
		if retry.retryAt > time.Now().UnixNano() && (retry.stateReplay || s.forkchoiceStore.HasEnvelope(key.blockRoot)) {
			job.processing.Store(false)
			return pendingJobKeep
		}
		s.pendingLookupRetryAt.Delete(seenKey)
	}
	duplicate := func() pendingJobDecision {
		if errors.Is(s.handleDuplicate(block, job.envelope, nil, job.receivedAt, &key), errDuplicateRead) {
			s.pendingLookupRetryAt.Store(seenKey, pendingEnvelopeLookupRetry{retryAt: time.Now().Add(pendingEnvelopeLookupRetryInterval).UnixNano()})
			job.processing.Store(false)
			return pendingJobKeep
		}
		return pendingJobRemoveThenProcess
	}
	if s.seenEnvelopesCache.Contains(seenKey) {
		return duplicate()
	}
	admissionToken, err := s.forkchoiceStore.TryClaimExecutionPayloadEnvelopeForGossip(
		key.blockRoot,
		job.envelope.Message.BuilderIndex,
	)
	if err != nil {
		if errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy) {
			job.processing.Store(false)
			return pendingJobKeep
		}
		if errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeLookupRequired) {
			persisted, readErr := s.forkchoiceStore.ReadEnvelopeFromDisk(key.blockRoot)
			if readErr == nil && persisted != nil && persisted.Message != nil {
				_ = s.handleDuplicate(block, job.envelope, persisted, job.receivedAt, &key)
				s.pendingLookupRetryAt.Delete(seenKey)
				s.seenEnvelopesCache.Add(seenKey, struct{}{})
				return pendingJobRemoveThenProcess
			}
			s.forkchoiceStore.ForgetExecutionPayloadEnvelopeForGossip(key.blockRoot, job.envelope.Message.BuilderIndex)
			s.pendingLookupRetryAt.Store(seenKey, pendingEnvelopeLookupRetry{
				retryAt: time.Now().Add(pendingEnvelopeLookupRetryInterval).UnixNano(),
			})
			job.processing.Store(false)
			return pendingJobKeep
		}
		return duplicate()
	}
	err = s.processMessage(ctx, job.envelope, job.receivedAt, &admissionToken)
	if err != nil {
		log.Trace("Failed to process pending envelope", "blockRoot", key.blockRoot, "err", err)
		if errors.Is(err, forkchoice.ErrExecutionPayloadEnvelopeStateReplayFailed) {
			s.pendingLookupRetryAt.Store(seenKey, pendingEnvelopeLookupRetry{
				retryAt:     time.Now().Add(pendingEnvelopeLookupRetryInterval).UnixNano(),
				stateReplay: true,
			})
			job.processing.Store(false)
			return pendingJobKeep
		}
		if !errors.Is(err, ErrIgnore) && !errors.Is(err, forkchoice.ErrIgnore) &&
			!errors.Is(err, forkchoice.ErrInvalidExecutionPayloadEnvelope) {
			job.processing.Store(false)
			return pendingJobKeep
		}
	}
	if err == nil {
		s.publishPendingEnvelope(job.envelope)
	}
	return pendingJobRemoveThenProcess
}

func (s *executionPayloadService) publishPendingEnvelope(envelope *cltypes.SignedExecutionPayloadEnvelope) {
	if s.gossipManager == nil {
		return
	}
	encoded, err := envelope.EncodeSSZ(nil)
	if err != nil {
		log.Debug("Failed to encode pending execution payload envelope", "beaconBlockRoot", envelope.Message.BeaconBlockRoot, "err", err)
		return
	}
	forkDigest, err := s.ethClock.ComputeForkDigest(envelope.Message.Payload.SlotNumber / s.beaconCfg.SlotsPerEpoch)
	if err != nil {
		log.Debug("Failed to compute fork digest for pending execution payload envelope", "beaconBlockRoot", envelope.Message.BeaconBlockRoot, "err", err)
		return
	}
	// RelayBackground logs its own admission failures.
	_ = s.gossipManager.RelayBackground(forkDigest, gossip.TopicNameExecutionPayload, encoded, time.Time{})
}
