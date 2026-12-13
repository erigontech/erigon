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
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	serviceinterface "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

type seenBidKey struct {
	slot            uint64
	parentBlockHash common.Hash
	parentBlockRoot common.Hash
	builderIndex    uint64
}

type seenBidStore struct {
	mu     sync.RWMutex
	bySlot map[uint64]map[seenBidKey]uint64
}

func newSeenBidStore() *seenBidStore {
	return &seenBidStore{bySlot: make(map[uint64]map[seenBidKey]uint64)}
}

func (s *seenBidStore) Count(key seenBidKey) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.bySlot[key.slot][key]
}

func (s *seenBidStore) Add(key seenBidKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.bySlot[key.slot] == nil {
		s.bySlot[key.slot] = make(map[seenBidKey]uint64)
	}
	s.bySlot[key.slot][key]++
}

func (s *seenBidStore) PruneExpired(clock eth_clock.EthereumClock, beaconCfg *clparams.BeaconChainConfig, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for slot := range s.bySlot {
		if isPastBidWindow(clock, beaconCfg, now, slot) {
			delete(s.bySlot, slot)
		}
	}
}

func newSeenBidKey(bid *cltypes.ExecutionPayloadBid) seenBidKey {
	return seenBidKey{
		slot:            bid.Slot,
		parentBlockHash: bid.ParentBlockHash,
		parentBlockRoot: bid.ParentBlockRoot,
		builderIndex:    bid.BuilderIndex,
	}
}

type bidValidationStateKey struct {
	parentBlockRoot common.Hash
	slot            uint64
}

type bidValidationStateEntry struct {
	mu            sync.Mutex
	view          *bidValidationView
	parentSlot    uint64
	parentVersion clparams.StateVersion
	parentRandao  common.Hash
}

// bidValidationView holds the values bid validation reads from the bid-slot state.
// It is immutable after construction.
type bidValidationView struct {
	builders           []bidBuilder
	latestBidBlockHash common.Hash
	hasLatestBid       bool
	domain             common.Hash
}

type bidBuilder struct {
	pubkey           common.Bytes48
	executionAddress common.Address
	version          uint8
	active           bool
	hasBidCapacity   bool
	maxBidValueGwei  uint64
	maxForwardedBids uint64
}

type bidRelay struct {
	check            *semaphore.Weighted
	invalidSignature bool
}

type parentBuilderExitsCall struct {
	done   chan struct{}
	result parentBuilderExitsResult
}

type parentBuilderExitsResult struct {
	requests []solid.BuilderExitRequest
	err      error
	retryAt  time.Time
}

type cachedParentBuilderExitReader interface {
	GetCachedParentBuilderExitRequests(common.Hash) ([]solid.BuilderExitRequest, bool)
}

var (
	errBidDependencyUnavailable = fmt.Errorf("%w: bid dependency unavailable", ErrIgnore)
	errInvalidBidSignature      = errors.New("invalid builder signature")
)

const (
	bidValidationStateCacheSize   = 4
	bidValidationStateTTLSlots    = 2
	parentBuilderExitsRetryDelay  = 100 * time.Millisecond
	parentBuilderExitsCacheSize   = 1024
	parentBuilderExitsMaxInFlight = 1
)

type executionPayloadBidService struct {
	syncedDataManager synced_data.SyncedData
	forkchoiceStore   forkchoice.ForkChoiceStorageReader
	ethClock          eth_clock.EthereumClock
	beaconCfg         *clparams.BeaconChainConfig
	epbsPool          *pool.EpbsPool
	emitters          *beaconevents.EventEmitter
	now               func() time.Time

	validators           *validator_params.ValidatorParams
	seenCache            *seenBidStore
	bidStoreMu           sync.Mutex
	bidRelaysBySlot      map[uint64]map[peer.ID]*bidRelay
	validationStateMu    sync.Mutex
	validationStateCache *lru.CacheWithTTL[bidValidationStateKey, *bidValidationStateEntry]
	parentExitsMu        sync.Mutex
	parentExitsCalls     map[common.Hash]*parentBuilderExitsCall
	parentExitsCache     *lru.Cache[common.Hash, parentBuilderExitsResult]
	parentExitsWork      chan struct{}
}

// NewExecutionPayloadBidService creates a new execution payload bid gossip service.
// [New in Gloas:EIP7732]
func NewExecutionPayloadBidService(
	_ context.Context,
	syncedDataManager synced_data.SyncedData,
	forkchoiceStore forkchoice.ForkChoiceStorageReader,
	ethClock eth_clock.EthereumClock,
	beaconCfg *clparams.BeaconChainConfig,
	epbsPool *pool.EpbsPool,
	emitters *beaconevents.EventEmitter,
	validators *validator_params.ValidatorParams,
) ExecutionPayloadBidService {
	validationStateCache := lru.NewWithTTL[bidValidationStateKey, *bidValidationStateEntry](
		"execution_payload_bid_validation_states",
		bidValidationStateCacheSize,
		bidValidationStateCacheTTL(beaconCfg),
	)
	parentExitsCache, err := lru.New[common.Hash, parentBuilderExitsResult](
		"parent_builder_exit_requests",
		parentBuilderExitsCacheSize,
	)
	if err != nil {
		panic(err)
	}
	s := &executionPayloadBidService{
		syncedDataManager:    syncedDataManager,
		forkchoiceStore:      forkchoiceStore,
		ethClock:             ethClock,
		beaconCfg:            beaconCfg,
		epbsPool:             epbsPool,
		emitters:             emitters,
		now:                  ethClock.Now,
		validators:           validators,
		seenCache:            newSeenBidStore(),
		bidRelaysBySlot:      make(map[uint64]map[peer.ID]*bidRelay),
		validationStateCache: validationStateCache,
		parentExitsCalls:     make(map[common.Hash]*parentBuilderExitsCall),
		parentExitsCache:     parentExitsCache,
		parentExitsWork:      make(chan struct{}, parentBuilderExitsMaxInFlight),
	}
	return s
}

func (s *executionPayloadBidService) Names() []string {
	return []string{gossip.TopicNameExecutionPayloadBid}
}

func (s *executionPayloadBidService) DecodeGossipMessage(_ peer.ID, data []byte, version clparams.StateVersion) (*cltypes.SignedExecutionPayloadBid, error) {
	msg := &cltypes.SignedExecutionPayloadBid{}
	if err := msg.DecodeSSZStrict(data, int(version)); err != nil {
		return nil, err
	}
	return msg, nil
}

// ProcessMessage processes a signed execution payload bid according to the gossip spec.
// Reference: consensus-specs/specs/gloas/p2p-interface.md#execution_payload_bid
// [New in Gloas:EIP7732]
func (s *executionPayloadBidService) ProcessMessage(ctx context.Context, _ *uint64, msg *cltypes.SignedExecutionPayloadBid) error {
	if msg == nil || msg.Message == nil {
		return errors.New("nil execution payload bid message")
	}

	bid := msg.Message
	slot := bid.Slot
	builderIndex := bid.BuilderIndex

	log.Trace("Received execution payload bid via gossip",
		"slot", slot,
		"builderIndex", builderIndex,
		"value", bid.Value,
		"parentBlockHash", bid.ParentBlockHash)

	now := s.now()
	// A bid must be for the current or next slot, allowing for gossip clock disparity.
	// Its window opens at the previous slot's payload attestation deadline. Slot zero
	// has no previous deadline.
	if slot == 0 || !isCurrentOrNextSlot(s.ethClock, s.beaconCfg, now, slot, maximumGossipClockDisparity) {
		return fmt.Errorf("%w: bid slot %d is not current or next slot", ErrIgnore, slot)
	}
	previousSlot := s.ethClock.GetSlotTime(slot - 1)
	if now.Before(previousSlot.Add(time.Duration(s.beaconCfg.PayloadAttestationDueMs()) * time.Millisecond)) {
		return fmt.Errorf("%w: before previous slot's payload attestation deadline", ErrIgnore)
	}
	s.epbsPool.PruneBids(func(entrySlot uint64) bool {
		return isPastBidWindow(s.ethClock, s.beaconCfg, now, entrySlot)
	})
	s.epbsPool.ProposerPreferences.PruneSlots(func(entrySlot uint64) bool {
		return isPastBidWindow(s.ethClock, s.beaconCfg, now, entrySlot)
	})

	if err := s.validateHighestBid(bid); err != nil {
		return err
	}
	parentHeader, ok := s.forkchoiceStore.GetHeader(bid.ParentBlockRoot)
	if ok && slot <= parentHeader.Slot {
		return fmt.Errorf("bid slot %d is not greater than parent block slot %d", slot, parentHeader.Slot)
	}
	if err := s.validateBidStateless(bid); err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: parent_block_root %v not known in fork choice", ErrIgnore, bid.ParentBlockRoot)
	}
	preferences, ok, err := s.matchingProposerPreferences(msg)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: proposer preferences not available", ErrIgnore)
	}

	prefs := preferences.Message
	if prefs == nil {
		return fmt.Errorf("%w: proposer preferences not available", ErrIgnore)
	}
	if bid.FeeRecipient != prefs.FeeRecipient {
		return fmt.Errorf("%w: bid fee_recipient %v does not match proposer preferences %v",
			ErrIgnore, bid.FeeRecipient, prefs.FeeRecipient)
	}
	if _, ok := s.forkchoiceStore.GetRecentExecutionPayloadStatus(bid.ParentBlockHash); !ok {
		return fmt.Errorf("%w: parent_block_hash %v not known in fork choice", ErrIgnore, bid.ParentBlockHash)
	}
	parentGasLimit, ok := s.forkchoiceStore.GetExecutionPayloadGasLimit(bid.ParentBlockHash)
	if !ok {
		return fmt.Errorf("%w: gas limit for parent_block_hash %v not available", ErrIgnore, bid.ParentBlockHash)
	}
	if !IsGasLimitTargetCompatible(parentGasLimit, bid.GasLimit, prefs.TargetGasLimit) {
		return fmt.Errorf("%w: bid gas_limit %d not compatible with target %d (parent %d)",
			ErrIgnore, bid.GasLimit, prefs.TargetGasLimit, parentGasLimit)
	}
	compatible, err := s.isBidCompatibleWithHead(bid)
	if err != nil {
		return err
	}
	if !compatible {
		return fmt.Errorf("%w: bid is not compatible with the current head branch", ErrIgnore)
	}
	validationStateEntry, err := s.bidValidationState(bid.ParentBlockRoot, bid.Slot)
	if err != nil {
		return err
	}
	localProposer := s.validators != nil && s.validators.HasAttachedValidator(prefs.ValidatorIndex)
	builder, err := validationStateEntry.builderForBid(bid, s.beaconCfg)
	if err != nil {
		return fmt.Errorf("bid validation failed: %w", err)
	}
	if s.seenCache.Count(newSeenBidKey(bid)) >= builder.maxForwardedBids {
		// A bid past the forwarding limit can still win the local proposal.
		if localProposer {
			s.considerOverLimitBid(ctx, msg, validationStateEntry, builder, now)
		}
		return fmt.Errorf("%w: builder bid limit reached", ErrIgnore)
	}
	if err := s.validateBidAuthentication(ctx, msg, validationStateEntry, builder, now); err != nil {
		return err
	}
	if err := s.storeValidBidAt(msg, now, builder.maxForwardedBids, localProposer); err != nil {
		return err
	}
	s.emitters.Operation().SendExecutionPayloadBid(msg)
	log.Trace("Processed execution payload bid via gossip", "slot", slot, "builderIndex", builderIndex,
		"value", bid.Value, "parentBlockHash", bid.ParentBlockHash)
	return nil
}

func (s *executionPayloadBidService) considerOverLimitBid(ctx context.Context, msg *cltypes.SignedExecutionPayloadBid, entry *bidValidationStateEntry, builder bidBuilder, now time.Time) {
	bid := msg.Message
	var forwarder *bidRelay
	if pid, ok := serviceinterface.GossipPeer(ctx); ok {
		forwarder = s.bidRelayForSlot(bid.Slot, pid, now)
		// Serialize this relay's optional checks so queued bids see the first bad signature.
		if err := forwarder.check.Acquire(ctx, 1); err != nil {
			return
		}
		defer forwarder.check.Release(1)
		if forwarder.invalidSignature {
			return
		}
		now = s.now()
		if isPastBidWindow(s.ethClock, s.beaconCfg, now, bid.Slot) {
			return
		}
	}

	key := highestBidKey(bid)
	if best, ok := s.epbsPool.GetHighestBid(key); ok && best.Message.Value >= bid.Value {
		return
	}
	err := s.validateBidAuthentication(ctx, msg, entry, builder, now)
	if err == nil {
		s.epbsPool.ConsiderProposerBid(key, msg)
	} else if forwarder != nil && errors.Is(err, errInvalidBidSignature) {
		forwarder.invalidSignature = true
	}
}

func (s *executionPayloadBidService) bidRelayForSlot(slot uint64, pid peer.ID, now time.Time) *bidRelay {
	s.bidStoreMu.Lock()
	defer s.bidStoreMu.Unlock()
	peers := s.bidRelaysBySlot[slot]
	if peers == nil {
		for previousSlot := range s.bidRelaysBySlot {
			if isPastBidWindow(s.ethClock, s.beaconCfg, now, previousSlot) {
				delete(s.bidRelaysBySlot, previousSlot)
			}
		}
		peers = make(map[peer.ID]*bidRelay)
		s.bidRelaysBySlot[slot] = peers
	}
	if peers[pid] == nil {
		peers[pid] = &bidRelay{check: semaphore.NewWeighted(1)}
	}
	return peers[pid]
}

func (s *executionPayloadBidService) ValidateBid(ctx context.Context, msg *cltypes.SignedExecutionPayloadBid) error {
	if msg == nil || msg.Message == nil {
		return errors.New("nil execution payload bid message")
	}
	bid := msg.Message
	now := s.now()
	if !isCurrentOrNextSlot(s.ethClock, s.beaconCfg, now, bid.Slot, maximumGossipClockDisparity) {
		return fmt.Errorf("%w: bid slot %d is not current or next slot", ErrIgnore, bid.Slot)
	}
	parentHeader, ok := s.forkchoiceStore.GetHeader(bid.ParentBlockRoot)
	if !ok {
		return fmt.Errorf("%w: parent_block_root %v not known in fork choice", ErrIgnore, bid.ParentBlockRoot)
	}
	if bid.Slot <= parentHeader.Slot {
		return fmt.Errorf("bid slot %d is not greater than parent block slot %d", bid.Slot, parentHeader.Slot)
	}
	if err := s.validateBidContents(bid); err != nil {
		return err
	}
	if _, ok := s.forkchoiceStore.GetRecentExecutionPayloadStatus(bid.ParentBlockHash); !ok {
		return fmt.Errorf("%w: parent_block_hash %v not known in fork choice", ErrIgnore, bid.ParentBlockHash)
	}
	validationStateEntry, err := s.bidValidationState(bid.ParentBlockRoot, bid.Slot)
	if err != nil {
		return err
	}
	builder, err := validationStateEntry.builderForBid(bid, s.beaconCfg)
	if err != nil {
		return fmt.Errorf("bid validation failed: %w", err)
	}
	return s.validateBidAuthentication(ctx, msg, validationStateEntry, builder, now)
}

func isCurrentOrNextSlot(clock eth_clock.EthereumClock, beaconCfg *clparams.BeaconChainConfig, now time.Time, slot uint64, disparity time.Duration) bool {
	if slot == ^uint64(0) {
		return false
	}
	lowerSlot := slot
	if slot > 0 {
		lowerSlot--
	}
	lowerSlotTime, ok := safeSlotTime(clock, beaconCfg, lowerSlot)
	if !ok {
		return false
	}
	upperSlotTime, ok := safeSlotTime(clock, beaconCfg, slot+1)
	if !ok {
		return false
	}
	lowerBound := lowerSlotTime.Add(-disparity)
	upperBound := upperSlotTime.Add(disparity)
	return !now.Before(lowerBound) && !now.After(upperBound)
}

func safeSlotTime(clock eth_clock.EthereumClock, beaconCfg *clparams.BeaconChainConfig, slot uint64) (time.Time, bool) {
	if beaconCfg == nil || beaconCfg.SecondsPerSlot == 0 {
		return time.Time{}, false
	}
	genesisTime := clock.GenesisTime()
	if slot > (math.MaxUint64-genesisTime)/beaconCfg.SecondsPerSlot {
		return time.Time{}, false
	}
	slotTime := genesisTime + slot*beaconCfg.SecondsPerSlot
	if slotTime > math.MaxInt64 {
		return time.Time{}, false
	}
	return time.Unix(int64(slotTime), 0), true
}

func safeMultiplyUint64(a, b uint64) (uint64, bool) {
	if a != 0 && b > math.MaxUint64/a {
		return 0, false
	}
	return a * b, true
}

func (s *executionPayloadBidService) matchingProposerPreferences(msg *cltypes.SignedExecutionPayloadBid) (*cltypes.SignedProposerPreferences, bool, error) {
	bid := msg.Message
	if _, ok := s.forkchoiceStore.GetHeader(bid.ParentBlockRoot); !ok {
		return nil, false, fmt.Errorf("%w: parent_block_root %v not available", errBidDependencyUnavailable, bid.ParentBlockRoot)
	}
	proposalEpoch := state.GetEpochAtSlot(s.beaconCfg, bid.Slot)
	dependentRoot, err := s.shufflingDependentRoot(bid.ParentBlockRoot, proposalEpoch)
	if err != nil {
		return nil, false, err
	}
	if dependentRoot == (common.Hash{}) {
		return nil, false, fmt.Errorf("%w: failed to compute proposer dependent root", ErrIgnore)
	}
	preferences, ok := s.epbsPool.GetPreference(bid.Slot, dependentRoot)
	return preferences, ok, nil
}

func (s *executionPayloadBidService) shufflingDependentRoot(root common.Hash, epoch uint64) (common.Hash, error) {
	dependentSlot := uint64(0)
	if epoch > s.beaconCfg.MinSeedLookahead {
		dependentSlot = (epoch-s.beaconCfg.MinSeedLookahead)*s.beaconCfg.SlotsPerEpoch - 1
	}
	return s.forkchoiceStore.Ancestor(root, dependentSlot).Root, nil
}

func (s *executionPayloadBidService) validateBidStateless(bid *cltypes.ExecutionPayloadBid) error {
	if bid.ExecutionPayment != 0 {
		return fmt.Errorf("bid execution_payment must be 0, got %d", bid.ExecutionPayment)
	}
	return s.validateBidContents(bid)
}

func (s *executionPayloadBidService) validateBidContents(bid *cltypes.ExecutionPayloadBid) error {
	if bid.BlockHash == bid.ParentBlockHash {
		return errors.New("bid block hash equals parent block hash")
	}
	epoch := state.GetEpochAtSlot(s.beaconCfg, bid.Slot)
	maxBlobsPerBlock := int(s.beaconCfg.GetBlobParameters(epoch).MaxBlobsPerBlock)
	if bid.BlobKzgCommitments.Len() > maxBlobsPerBlock {
		return fmt.Errorf("bid has too many blob_kzg_commitments: %d > %d",
			bid.BlobKzgCommitments.Len(), maxBlobsPerBlock)
	}
	return nil
}

func bidValidationStateCacheTTL(beaconCfg *clparams.BeaconChainConfig) time.Duration {
	secondsPerSlot := uint64(12)
	if beaconCfg != nil && beaconCfg.SecondsPerSlot != 0 {
		secondsPerSlot = beaconCfg.SecondsPerSlot
	}
	return time.Duration(secondsPerSlot*bidValidationStateTTLSlots) * time.Second
}

func (entry *bidValidationStateEntry) builderForBid(bid *cltypes.ExecutionPayloadBid, cfg *clparams.BeaconChainConfig) (bidBuilder, error) {
	if bid.Slot <= entry.parentSlot {
		return bidBuilder{}, fmt.Errorf("bid slot %d is not greater than parent block slot %d", bid.Slot, entry.parentSlot)
	}
	if bid.PrevRandao != entry.parentRandao {
		return bidBuilder{}, errors.New("bid prev_randao does not match parent state randao mix")
	}
	return entry.view.builderForBid(bid, cfg)
}

func (s *executionPayloadBidService) validateBidAuthentication(ctx context.Context, msg *cltypes.SignedExecutionPayloadBid, validationStateEntry *bidValidationStateEntry, builder bidBuilder, now time.Time) error {
	bid := msg.Message
	builderPubkey := builder.pubkey
	builderAddress := builder.executionAddress
	parentVersion := validationStateEntry.parentVersion
	var parentPayloadHash common.Hash
	if parentVersion >= clparams.GloasVersion {
		if !validationStateEntry.view.hasLatestBid {
			return fmt.Errorf("%w: bid validation failed: latest execution payload bid unavailable", ErrIgnore)
		}
		parentPayloadHash = validationStateEntry.view.latestBidBlockHash
	}
	if parentVersion >= clparams.GloasVersion && bid.ParentBlockHash == parentPayloadHash {
		exits, err := s.parentBuilderExitRequests(ctx, bid.ParentBlockRoot, now)
		if err != nil {
			return err
		}
		for _, request := range exits {
			if request.PubKey == builderPubkey && request.SourceAddress == builderAddress {
				return fmt.Errorf("%w: builder may exit in parent payload", ErrIgnore)
			}
		}
	}
	if err := validateBuilderBidSignature(msg, validationStateEntry.view.domain[:], builderPubkey); err != nil {
		return fmt.Errorf("bid validation failed: %w", err)
	}

	return nil
}

func (s *executionPayloadBidService) parentBuilderExitRequests(ctx context.Context, root common.Hash, now time.Time) ([]solid.BuilderExitRequest, error) {
	s.parentExitsMu.Lock()
	if requests, err, ok := s.cachedParentBuilderExitRequestsLocked(root, now); ok {
		s.parentExitsMu.Unlock()
		return requests, err
	}
	if err := ctx.Err(); err != nil {
		s.parentExitsMu.Unlock()
		return nil, fmt.Errorf("%w: bid validation canceled: %w", ErrIgnore, err)
	}
	if call := s.parentExitsCalls[root]; call != nil {
		s.parentExitsMu.Unlock()
		return waitForParentBuilderExits(ctx, call)
	}
	work := s.parentExitsWork
	s.parentExitsMu.Unlock()

	select {
	case work <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("%w: bid validation canceled: %w", ErrIgnore, ctx.Err())
	}

	s.parentExitsMu.Lock()
	if requests, err, ok := s.cachedParentBuilderExitRequestsLocked(root, s.now()); ok {
		s.parentExitsMu.Unlock()
		<-work
		return requests, err
	}
	if call := s.parentExitsCalls[root]; call != nil {
		s.parentExitsMu.Unlock()
		<-work
		return waitForParentBuilderExits(ctx, call)
	}
	call := &parentBuilderExitsCall{done: make(chan struct{})}
	s.parentExitsCalls[root] = call
	s.parentExitsMu.Unlock()
	go s.loadParentBuilderExitRequests(root, call, work)
	return waitForParentBuilderExits(ctx, call)
}

func (s *executionPayloadBidService) cachedParentBuilderExitRequestsLocked(root common.Hash, now time.Time) ([]solid.BuilderExitRequest, error, bool) {
	var cachedFailure parentBuilderExitsResult
	hasCachedFailure := false
	if result, ok := s.parentExitsCache.Get(root); ok {
		if result.err == nil {
			return result.requests, nil, true
		}
		if now.Before(result.retryAt) {
			cachedFailure = result
			hasCachedFailure = true
		} else {
			s.parentExitsCache.Remove(root)
		}
	}
	if reader, ok := s.forkchoiceStore.(cachedParentBuilderExitReader); ok {
		if requests, ok := reader.GetCachedParentBuilderExitRequests(root); ok {
			requests = slices.Clone(requests)
			if uint64(len(requests)) > s.beaconCfg.MaxBuilderExitRequestsPerPayload {
				err := fmt.Errorf("%w: parent payload has too many builder exits", errBidDependencyUnavailable)
				s.parentExitsCache.Add(root, parentBuilderExitsResult{err: err, retryAt: now.Add(parentBuilderExitsRetryDelay)})
				return nil, err, true
			}
			s.parentExitsCache.Add(root, parentBuilderExitsResult{requests: requests})
			return requests, nil, true
		}
	}
	if hasCachedFailure {
		return cachedFailure.requests, cachedFailure.err, true
	}
	return nil, nil, false
}

func waitForParentBuilderExits(ctx context.Context, call *parentBuilderExitsCall) ([]solid.BuilderExitRequest, error) {
	select {
	case <-ctx.Done():
		return nil, fmt.Errorf("%w: bid validation canceled: %w", ErrIgnore, ctx.Err())
	case <-call.done:
		return call.result.requests, call.result.err
	}
}

func (s *executionPayloadBidService) loadParentBuilderExitRequests(root common.Hash, call *parentBuilderExitsCall, work chan struct{}) {
	defer func() { <-work }()
	requests, err := s.readParentBuilderExitRequests(root)
	result := parentBuilderExitsResult{requests: requests, err: err}
	if err != nil {
		result.retryAt = s.now().Add(parentBuilderExitsRetryDelay)
	}
	s.parentExitsMu.Lock()
	call.result = result
	s.parentExitsCache.Add(root, result)
	if s.parentExitsCalls[root] == call {
		delete(s.parentExitsCalls, root)
	}
	close(call.done)
	s.parentExitsMu.Unlock()
}

func (s *executionPayloadBidService) readParentBuilderExitRequests(root common.Hash) ([]solid.BuilderExitRequest, error) {
	envelope, err := s.forkchoiceStore.ReadEnvelopeFromDisk(root)
	if err != nil {
		return nil, fmt.Errorf("%w: read parent payload execution requests: %w", errBidDependencyUnavailable, err)
	}
	if envelope == nil {
		// Full parents without a persisted envelope remain unavailable.
		return nil, fmt.Errorf("%w: parent payload execution requests unavailable", errBidDependencyUnavailable)
	}
	if envelope.Message == nil || envelope.Message.ExecutionRequests == nil {
		return nil, fmt.Errorf("%w: parent payload execution requests unavailable", errBidDependencyUnavailable)
	}
	exits := envelope.Message.ExecutionRequests.BuilderExits
	count := 0
	if exits != nil {
		count = exits.Len()
	}
	if uint64(count) > s.beaconCfg.MaxBuilderExitRequestsPerPayload {
		return nil, fmt.Errorf("%w: parent payload has too many builder exits", errBidDependencyUnavailable)
	}
	requests := make([]solid.BuilderExitRequest, count)
	for i := range count {
		request := exits.Get(i)
		if request == nil {
			return nil, fmt.Errorf("%w: parent payload has nil builder exit", errBidDependencyUnavailable)
		}
		requests[i] = *request
	}
	return requests, nil
}

func (s *executionPayloadBidService) storeValidBidAt(msg *cltypes.SignedExecutionPayloadBid, now time.Time, maxForwardedBids uint64, localProposer bool) error {
	bid := msg.Message
	seenKey := newSeenBidKey(bid)

	s.bidStoreMu.Lock()
	defer s.bidStoreMu.Unlock()
	if !now.IsZero() {
		s.seenCache.PruneExpired(s.ethClock, s.beaconCfg, now)
		s.epbsPool.PruneBids(func(entrySlot uint64) bool {
			return isPastBidWindow(s.ethClock, s.beaconCfg, now, entrySlot)
		})
	}

	if err := s.validateHighestBid(bid); err != nil {
		return err
	}
	bidKey := highestBidKey(bid)
	if s.seenCache.Count(seenKey) >= maxForwardedBids {
		if localProposer {
			s.epbsPool.ConsiderProposerBid(bidKey, msg)
		}
		return fmt.Errorf("%w: builder bid limit reached", ErrIgnore)
	}
	s.seenCache.Add(seenKey)
	s.epbsPool.StoreHighestBid(bidKey, msg)
	return nil
}

func (s *executionPayloadBidService) isBidCompatibleWithHead(bid *cltypes.ExecutionPayloadBid) (bool, error) {
	headNode, _, err := s.forkchoiceStore.GetHeadNode()
	if err != nil {
		return false, fmt.Errorf("%w: head unavailable: %w", errBidDependencyUnavailable, err)
	}
	headRoot := headNode.Root
	headHeader, ok := s.forkchoiceStore.GetHeader(headRoot)
	if !ok {
		return false, fmt.Errorf("%w: head block header unavailable", errBidDependencyUnavailable)
	}
	headBlock, hasBlock := s.forkchoiceStore.GetBlock(headRoot)
	if hasBlock && headBlock != nil && headBlock.Block != nil && headBlock.Block.Body != nil {
		signedHeadBid := headBlock.Block.Body.GetSignedExecutionPayloadBid()
		if signedHeadBid != nil && signedHeadBid.Message != nil {
			return s.bidCompatibleWithHead(bid, headRoot, headHeader, signedHeadBid.Message, s.forkchoiceStore.ShouldBuildOnFull(headNode, bid.Slot)), nil
		}
		if headPayload := headBlock.Block.Body.ExecutionPayload; headPayload != nil {
			return bid.ParentBlockRoot == headRoot && bid.ParentBlockHash == headPayload.BlockHash, nil
		}
	}
	var (
		gloas           bool
		headBid         *cltypes.ExecutionPayloadBid
		headPayloadHash *common.Hash
	)
	if err := s.forkchoiceStore.ViewStateAtBlockRoot(headRoot, func(headState *state.CachingBeaconState) error {
		if gloas = headState.Version() >= clparams.GloasVersion; gloas {
			if b := headState.GetLatestExecutionPayloadBid(); b != nil {
				headBid = b.Copy()
			}
		} else if h := headState.LatestExecutionPayloadHeader(); h != nil {
			hash := h.BlockHash
			headPayloadHash = &hash
		}
		return nil
	}); err != nil {
		return false, fmt.Errorf("%w: head state unavailable", errBidDependencyUnavailable)
	}
	if gloas {
		if headBid == nil {
			return false, fmt.Errorf("%w: head bid unavailable", errBidDependencyUnavailable)
		}
		return s.bidCompatibleWithHead(bid, headRoot, headHeader, headBid, s.forkchoiceStore.ShouldBuildOnFull(headNode, bid.Slot)), nil
	}
	if headPayloadHash == nil {
		return false, fmt.Errorf("%w: head execution payload unavailable", errBidDependencyUnavailable)
	}
	return bid.ParentBlockRoot == headRoot && bid.ParentBlockHash == *headPayloadHash, nil
}

func (s *executionPayloadBidService) bidCompatibleWithHead(bid *cltypes.ExecutionPayloadBid, headRoot common.Hash, headHeader *cltypes.BeaconBlockHeader, headBid *cltypes.ExecutionPayloadBid, buildOnFull bool) bool {
	buildsOnParentBlock := bid.ParentBlockRoot == headHeader.ParentRoot
	buildsOnParentPayload := bid.ParentBlockHash == headBid.ParentBlockHash
	if buildsOnParentBlock && buildsOnParentPayload {
		return bid.Slot != 0 && bid.Slot-1 == headHeader.Slot && (s.forkchoiceStore.IsHeadLate(headRoot) || s.forkchoiceStore.HasBlockEquivocation(headHeader.Slot, headHeader.ProposerIndex, headRoot))
	}
	if bid.ParentBlockRoot != headRoot {
		return false
	}
	if buildOnFull {
		return bid.ParentBlockHash == headBid.BlockHash
	}
	return buildsOnParentPayload
}

func highestBidKey(bid *cltypes.ExecutionPayloadBid) pool.HighestBidKey {
	return pool.HighestBidKey{Slot: bid.Slot, ParentBlockHash: bid.ParentBlockHash, ParentBlockRoot: bid.ParentBlockRoot}
}

func (s *executionPayloadBidService) validateHighestBid(bid *cltypes.ExecutionPayloadBid) error {
	existing, found := s.epbsPool.ForwardedBidValues.Get(highestBidKey(bid))
	if !found {
		return nil
	}
	if bid.Value <= existing {
		return fmt.Errorf("%w: bid value %d is not higher than existing %d for slot %d",
			ErrIgnore, bid.Value, existing, bid.Slot)
	}
	return nil
}

func (s *executionPayloadBidService) bidValidationState(parentBlockRoot common.Hash, bidSlot uint64) (*bidValidationStateEntry, error) {
	cacheKey := bidValidationStateKey{parentBlockRoot: parentBlockRoot, slot: bidSlot}
	s.validationStateMu.Lock()
	entry, ok := s.validationStateCache.Get(cacheKey)
	if !ok {
		entry = &bidValidationStateEntry{}
		s.validationStateCache.Add(cacheKey, entry)
	}
	s.validationStateMu.Unlock()

	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.view != nil {
		return entry, nil
	}
	loaded := false
	defer func() {
		if !loaded {
			s.removeBidValidationState(cacheKey, entry)
		}
	}()

	bidEpoch := state.GetEpochAtSlot(s.beaconCfg, bidSlot)
	var ownedState *state.CachingBeaconState
	var view *bidValidationView
	var parentSlot uint64
	var parentVersion clparams.StateVersion
	var parentRandao common.Hash
	var validationErr error
	viewErr := s.forkchoiceStore.ViewStateAtBlockRoot(parentBlockRoot, func(parentState *state.CachingBeaconState) error {
		parentSlot, parentVersion, parentRandao, validationErr = s.captureBidValidationParent(parentState, bidSlot)
		if validationErr != nil {
			return nil
		}
		if state.Epoch(parentState) != bidEpoch {
			var err error
			ownedState, err = parentState.Copy()
			if err != nil {
				validationErr = fmt.Errorf("%w: copy parent state: %w", errBidDependencyUnavailable, err)
			}
			return nil
		}
		var err error
		view, err = newBidValidationView(parentState, s.beaconCfg, bidEpoch)
		if err != nil {
			validationErr = fmt.Errorf("%w: build bid validation view: %w", errBidDependencyUnavailable, err)
		}
		return nil
	})
	if viewErr != nil {
		return nil, fmt.Errorf("%w: state for parent_block_root %v not available", errBidDependencyUnavailable, parentBlockRoot)
	}
	if validationErr != nil {
		return nil, validationErr
	}
	if ownedState != nil {
		if err := transition.DefaultMachine.ProcessSlots(ownedState, bidSlot); err != nil {
			return nil, fmt.Errorf("%w: advance bid validation state: %w", errBidDependencyUnavailable, err)
		}
		var err error
		view, err = newBidValidationView(ownedState, s.beaconCfg, bidEpoch)
		if err != nil {
			return nil, fmt.Errorf("%w: build bid validation view: %w", errBidDependencyUnavailable, err)
		}
	}
	if view == nil {
		return nil, fmt.Errorf("%w: state for parent_block_root %v not available", errBidDependencyUnavailable, parentBlockRoot)
	}
	entry.parentSlot = parentSlot
	entry.parentVersion = parentVersion
	entry.parentRandao = parentRandao
	entry.view = view
	loaded = true
	return entry, nil
}

func (s *executionPayloadBidService) captureBidValidationParent(parentState *state.CachingBeaconState, bidSlot uint64) (uint64, clparams.StateVersion, common.Hash, error) {
	if parentState.Slot() > bidSlot {
		return 0, 0, common.Hash{}, fmt.Errorf("parent state slot %d is after bid slot %d", parentState.Slot(), bidSlot)
	}
	parentSlot := parentState.Slot()
	parentVersion := parentState.Version()
	parentRandao := parentState.GetRandaoMixes(state.Epoch(parentState))
	proposalEpoch := state.GetEpochAtSlot(s.beaconCfg, bidSlot)
	if proposalEpoch > state.Epoch(parentState)+s.beaconCfg.MinSeedLookahead {
		return 0, 0, common.Hash{}, fmt.Errorf("%w: bid slot is past the parent's proposer lookahead", ErrIgnore)
	}
	return parentSlot, parentVersion, parentRandao, nil
}

func (s *executionPayloadBidService) removeBidValidationState(cacheKey bidValidationStateKey, entry *bidValidationStateEntry) {
	s.validationStateMu.Lock()
	defer s.validationStateMu.Unlock()
	current, ok := s.validationStateCache.Get(cacheKey)
	if ok && current == entry {
		s.validationStateCache.Remove(cacheKey)
	}
}

func validateBuilderBidSignature(msg *cltypes.SignedExecutionPayloadBid, domain []byte, builderPubkey common.Bytes48) error {
	signingRoot, err := computeSigningRoot(msg.Message, domain)
	if err != nil {
		return fmt.Errorf("failed to compute signing root: %w", err)
	}
	valid, err := blsVerify(msg.Signature[:], signingRoot[:], builderPubkey[:])
	if err != nil {
		if errors.Is(err, bls.ErrDeserializeSignature) || errors.Is(err, bls.ErrNotGroupSignature) {
			return fmt.Errorf("%w: %w", errInvalidBidSignature, err)
		}
		return fmt.Errorf("signature verification error: %w", err)
	}
	if !valid {
		return errInvalidBidSignature
	}
	return nil
}

func newBidValidationView(s *state.CachingBeaconState, cfg *clparams.BeaconChainConfig, bidEpoch uint64) (*bidValidationView, error) {
	domain, err := s.GetDomain(cfg.DomainBeaconBuilder, bidEpoch)
	if err != nil {
		return nil, err
	}
	view := &bidValidationView{}
	copy(view.domain[:], domain)
	if latestBid := s.GetLatestExecutionPayloadBid(); latestBid != nil {
		view.latestBidBlockHash = latestBid.BlockHash
		view.hasLatestBid = true
	}
	builders := s.GetBuilders()
	if builders == nil {
		return view, nil
	}
	view.builders = make([]bidBuilder, builders.Len())
	pending := make([]uint64, builders.Len())
	addPending := func(builderIndex, amount uint64) {
		if builderIndex >= uint64(len(pending)) {
			return
		}
		if amount > math.MaxUint64-pending[builderIndex] {
			pending[builderIndex] = math.MaxUint64
			return
		}
		pending[builderIndex] += amount
	}
	state.ForEachPendingBuilderWithdrawal(s, addPending)
	stateCfg := s.BeaconConfig()
	const gweiPerEther = common.Ether / common.GWei
	builders.Range(func(index int, builder *cltypes.Builder, _ int) bool {
		if builder == nil {
			return true
		}
		pendingWithdrawals := pending[index]
		maxBidValueGwei, hasBidCapacity := state.BuilderBidCapacity(builder.Balance, stateCfg.MinDepositAmount, pendingWithdrawals)
		view.builders[index] = bidBuilder{
			pubkey:           builder.Pubkey,
			executionAddress: builder.ExecutionAddress,
			version:          builder.Version,
			active:           state.IsActiveBuilder(s, uint64(index)),
			hasBidCapacity:   hasBidCapacity,
			maxBidValueGwei:  maxBidValueGwei,
			maxForwardedBids: (builder.Balance - min(builder.Balance, pendingWithdrawals)) / gweiPerEther,
		}
		return true
	})
	return view, nil
}

func (v *bidValidationView) builderForBid(bid *cltypes.ExecutionPayloadBid, cfg *clparams.BeaconChainConfig) (bidBuilder, error) {
	builderIndex := bid.BuilderIndex
	if v.builders == nil {
		return bidBuilder{}, errors.New("builders list not available")
	}
	if builderIndex >= uint64(len(v.builders)) {
		return bidBuilder{}, fmt.Errorf("builder index %d out of range (max: %d)", builderIndex, len(v.builders))
	}
	builder := v.builders[builderIndex]
	if builder.version != cfg.PayloadBuilderVersion {
		return bidBuilder{}, fmt.Errorf("builder %d has unsupported version %d", builderIndex, builder.version)
	}
	if !builder.active {
		return bidBuilder{}, fmt.Errorf("builder %d is not active", builderIndex)
	}
	if !builder.hasBidCapacity || bid.Value > builder.maxBidValueGwei {
		return bidBuilder{}, fmt.Errorf("%w: builder %d cannot cover bid value %d", ErrIgnore, builderIndex, bid.Value)
	}
	return builder, nil
}
