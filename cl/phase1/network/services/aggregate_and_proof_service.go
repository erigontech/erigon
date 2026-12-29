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
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/cl/monitor"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	serviceinterface "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

type SignedAggregateAndProofForGossip struct {
	SignedAggregateAndProof *cltypes.SignedAggregateAndProof
	Receiver                *sentinelproto.Peer
	ImmediateProcess        bool
	TopicForkDigest         *common.Bytes4
}

func (m *SignedAggregateAndProofForGossip) SetTopicForkDigest(digest common.Bytes4) {
	m.TopicForkDigest = &digest
}

type seenAggregateIndex struct {
	epoch uint64
	index uint64
}

// seenAggregators keeps roots indexed by target epoch and aggregator, and accepted aggregation bits indexed by target
// epoch, data root, and committee. It keeps the newest epochs that the gossip slot window can admit; an aggregate for
// an older epoch is never the first one. Keys are added only for aggregates whose signatures verified, so an epoch
// holds at most one key per validator.
type seenAggregators struct {
	mu       sync.RWMutex
	byEpoch  map[uint64]seenAggregatorEpoch
	maxEpoch uint64
	epochs   uint64
}

type seenAggregatorEpoch struct {
	roots map[uint64]common.Hash // aggregator index -> aggregate root
	bits  map[seenAggregateData][][]byte
}

type seenAggregateData struct {
	root      common.Hash
	committee uint64
}

func newSeenAggregators(epochs uint64) *seenAggregators {
	return &seenAggregators{byEpoch: make(map[uint64]seenAggregatorEpoch), epochs: epochs}
}

func (s *seenAggregators) expired(epoch uint64) bool {
	return s.maxEpoch >= s.epochs && epoch <= s.maxEpoch-s.epochs
}

func (s *seenAggregators) checkLocked(key seenAggregateIndex, data seenAggregateData, bits []byte, immediate bool, aggregateRoot common.Hash) error {
	if root, ok := s.byEpoch[key.epoch].roots[key.index]; ok {
		return seenAggregatorError(immediate, root, aggregateRoot)
	}
	if slices.ContainsFunc(s.byEpoch[key.epoch].bits[data], func(seen []byte) bool {
		return utils.IsNonStrictSupersetBitlist(seen, bits)
	}) {
		return fmt.Errorf("%w: %w", ErrIgnore, ErrAggregateAlreadyCovered)
	}
	return nil
}

func (s *seenAggregators) lookup(key seenAggregateIndex, data seenAggregateData, bits []byte, immediate bool, aggregateRoot common.Hash) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.checkLocked(key, data, bits, immediate, aggregateRoot)
}

// add records the root and bits unless the epoch expired, the aggregator already has one for it or recorded bits cover them.
func (s *seenAggregators) add(key seenAggregateIndex, root common.Hash, data seenAggregateData, bits []byte, immediate bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.expired(key.epoch) {
		return fmt.Errorf("%w: %w", ErrIgnore, ErrAggregatorAlreadyKnown)
	}
	if err := s.checkLocked(key, data, bits, immediate, root); err != nil {
		return err
	}
	if key.epoch > s.maxEpoch {
		s.maxEpoch = key.epoch
		for epoch := range s.byEpoch {
			if s.expired(epoch) {
				delete(s.byEpoch, epoch)
			}
		}
	}
	entry, ok := s.byEpoch[key.epoch]
	if !ok {
		entry = seenAggregatorEpoch{roots: make(map[uint64]common.Hash), bits: make(map[seenAggregateData][][]byte)}
		s.byEpoch[key.epoch] = entry
	}
	entry.roots[key.index] = root
	entry.bits[data] = append(entry.bits[data], bytes.Clone(bits))
	return nil
}

type aggregateAndProofServiceImpl struct {
	syncedDataManager      *synced_data.SyncedDataManager
	forkchoiceStore        forkchoice.ForkChoiceStorage
	ethClock               eth_clock.EthereumClock
	beaconCfg              *clparams.BeaconChainConfig
	netCfg                 *clparams.NetworkConfig
	opPool                 pool.OperationsPool
	test                   bool
	batchSignatureVerifier *BatchSignatureVerifier
	seenAggreatorIndexes   *seenAggregators
	targetStateBuildClaims *lru.Cache[targetStateBuildClaim, struct{}]
	enableFastConfirmation bool

	awaitingBlock *blockArrivalQueue
}

func NewAggregateAndProofService(
	ctx context.Context,
	syncedDataManager *synced_data.SyncedDataManager,
	forkchoiceStore forkchoice.ForkChoiceStorage,
	ethClock eth_clock.EthereumClock,
	beaconCfg *clparams.BeaconChainConfig,
	netCfg *clparams.NetworkConfig,
	opPool pool.OperationsPool,
	test bool,
	batchSignatureVerifier *BatchSignatureVerifier,
	enableFastConfirmation bool,
) AggregateAndProofService {
	a := &aggregateAndProofServiceImpl{
		syncedDataManager:      syncedDataManager,
		forkchoiceStore:        forkchoiceStore,
		ethClock:               ethClock,
		beaconCfg:              beaconCfg,
		netCfg:                 netCfg,
		opPool:                 opPool,
		test:                   test,
		batchSignatureVerifier: batchSignatureVerifier,
		seenAggreatorIndexes:   newSeenAggregators(validatorVoteEpochs(beaconCfg, netCfg)),
		targetStateBuildClaims: newTargetStateBuildClaims(),
		enableFastConfirmation: enableFastConfirmation,
		awaitingBlock: newBlockArrivalQueue(
			forkchoiceStore,
			int(beaconCfg.MaxCommitteesPerSlot*beaconCfg.TargetAggregatorsPerCommittee),
			time.Duration(beaconCfg.SecondsPerSlot)*time.Second,
		),
	}
	go a.awaitingBlock.run(ctx)
	return a
}

func (a *aggregateAndProofServiceImpl) Names() []string {
	return []string{gossip.TopicNameBeaconAggregateAndProof}
}

func (a *aggregateAndProofServiceImpl) IsMyGossipMessage(name string) bool {
	return name == gossip.TopicNameBeaconAggregateAndProof
}

func (a *aggregateAndProofServiceImpl) DecodeGossipMessage(pid peer.ID, data []byte, version clparams.StateVersion) (*SignedAggregateAndProofForGossip, error) {
	obj := &SignedAggregateAndProofForGossip{
		Receiver:                &sentinelproto.Peer{Pid: pid.String()},
		SignedAggregateAndProof: &cltypes.SignedAggregateAndProof{},
	}
	if err := decodeGossipSSZ(obj.SignedAggregateAndProof, data, version); err != nil {
		return nil, err
	}
	return obj, nil
}

func (a *aggregateAndProofServiceImpl) checkSeenAggregator(aggregateAndProof *SignedAggregateAndProofForGossip, data seenAggregateData, bits []byte) (seenAggregateIndex, common.Hash, error) {
	signedAggregate := aggregateAndProof.SignedAggregateAndProof
	seenIndex := seenAggregateIndex{
		epoch: signedAggregate.Message.Aggregate.Data.Target.Epoch,
		index: signedAggregate.Message.AggregatorIndex,
	}
	var aggregateRoot common.Hash
	if aggregateAndProof.ImmediateProcess {
		root, err := signedAggregate.HashSSZ()
		if err != nil {
			return seenIndex, aggregateRoot, err
		}
		aggregateRoot = root
	}
	err := a.seenAggreatorIndexes.lookup(seenIndex, data, bits, aggregateAndProof.ImmediateProcess, aggregateRoot)
	return seenIndex, aggregateRoot, err
}

func seenAggregatorError(immediate bool, seenRoot, root common.Hash) error {
	if immediate && seenRoot == root {
		// ErrAggregatorAlreadySeen means this exact signed aggregate was validated before.
		return fmt.Errorf("%w: %w", ErrIgnore, ErrAggregatorAlreadySeen)
	}
	return fmt.Errorf("%w: %w", ErrIgnore, ErrAggregatorAlreadyKnown)
}

func (a *aggregateAndProofServiceImpl) verifyAggregateBeforeBuild(aggregateAndProof *SignedAggregateAndProofForGossip) error {
	signedAggregate := aggregateAndProof.SignedAggregateAndProof
	var signature1, signingRoot1, pubKey1, signature2, signingRoot2, pubKey2 []byte
	if err := a.syncedDataManager.ViewHeadState(func(headState *state.CachingBeaconState) error {
		var err error
		signature1, signingRoot1, pubKey1, err = AggregateAndProofSignature(headState, signedAggregate.Message)
		if err != nil {
			return err
		}
		signature2, signingRoot2, pubKey2, err = AggregatorSignature(headState, signedAggregate)
		return err
	}); err != nil {
		return err
	}
	valid, _, err := blsVerifyMultipleSignatures(
		[][]byte{signature1, signature2},
		[][]byte{signingRoot1, signingRoot2},
		[][]byte{pubKey1, pubKey2},
		nil,
	)
	if err != nil {
		return err
	}
	if !valid {
		return ErrInvalidBlsSignature
	}
	return nil
}

func (a *aggregateAndProofServiceImpl) ProcessMessage(
	ctx context.Context,
	subnet *uint64,
	aggregateAndProof *SignedAggregateAndProofForGossip,
) error {
	if aggregateAndProof == nil || aggregateAndProof.SignedAggregateAndProof == nil ||
		aggregateAndProof.SignedAggregateAndProof.Message == nil ||
		aggregateAndProof.SignedAggregateAndProof.Message.Aggregate == nil ||
		aggregateAndProof.SignedAggregateAndProof.Message.Aggregate.Data == nil ||
		aggregateAndProof.SignedAggregateAndProof.Message.Aggregate.AggregationBits == nil {
		return errors.New("invalid aggregate and proof")
	}
	selectionProof := aggregateAndProof.SignedAggregateAndProof.Message.SelectionProof
	aggregateData := aggregateAndProof.SignedAggregateAndProof.Message.Aggregate.Data
	aggregate := aggregateAndProof.SignedAggregateAndProof.Message.Aggregate
	target := aggregateAndProof.SignedAggregateAndProof.Message.Aggregate.Data.Target
	slot := aggregateAndProof.SignedAggregateAndProof.Message.Aggregate.Data.Slot
	committeeIndex := aggregateAndProof.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex

	epoch := slot / a.beaconCfg.SlotsPerEpoch
	clversion := a.beaconCfg.GetCurrentStateVersion(epoch)
	if aggregateAndProof.TopicForkDigest != nil {
		messageForkDigest, err := a.ethClock.ComputeForkDigest(epoch)
		if err != nil {
			return fmt.Errorf("%w: compute aggregate fork digest: %w", ErrIgnore, err)
		}
		if messageForkDigest != *aggregateAndProof.TopicForkDigest {
			return fmt.Errorf("%w: aggregate fork digest does not match topic", ErrIgnore)
		}
	}
	aggregateAndProof.SignedAggregateAndProof.SetVersion(clversion)
	if err := aggregate.ValidateForConfig(a.beaconCfg, clversion); err != nil {
		return err
	}
	if clversion.AfterOrEqual(clparams.ElectraVersion) {
		if aggregate.CommitteeBits == nil {
			return errors.New("invalid aggregate and proof: missing committee bits")
		}
		// [REJECT] len(committee_indices) == 1, where committee_indices = get_committee_indices(aggregate).
		indices := aggregate.CommitteeBits.GetOnIndices()
		if len(indices) != 1 {
			return fmt.Errorf("invalid committee_bits length in aggregate and proof: %v", len(indices))
		}

		if clversion.AfterOrEqual(clparams.GloasVersion) {
			// [New in GLOAS] [REJECT] aggregate.data.index >= 2
			if aggregate.Data.CommitteeIndex >= 2 {
				return errors.New("invalid committee_index in aggregate and proof: must be < 2")
			}
		} else {
			// [Electra/Fulu] [REJECT] aggregate.data.index == 0
			if aggregate.Data.CommitteeIndex != 0 {
				return errors.New("invalid committee_index in aggregate and proof")
			}
		}
		committeeIndex = uint64(indices[0])
	}
	inSlotWindow := inGossipSlotWindow(a.beaconCfg, a.netCfg, a.ethClock, slot)
	// The API reports an already known aggregate as a success, so one that cannot be published must fail first.
	if aggregateAndProof.ImmediateProcess && !inSlotWindow {
		return errAggregateNotInPropagationRange
	}
	dataRoot, err := aggregate.Data.HashSSZ()
	if err != nil {
		return err
	}
	seenData := seenAggregateData{root: dataRoot, committee: committeeIndex}
	bits := aggregate.AggregationBits.Bytes()
	// [IGNORE] The aggregate is the first valid aggregate received for the aggregator with index aggregate_and_proof.aggregator_index for the epoch aggregate.data.target.epoch
	seenIndex, aggregateRoot, seenErr := a.checkSeenAggregator(aggregateAndProof, seenData, bits)
	if seenErr != nil && !errors.Is(seenErr, ErrAggregatorAlreadySeen) {
		return seenErr
	}

	blockHeader, blockHeaderOK := a.forkchoiceStore.GetHeader(aggregateData.BeaconBlockRoot)
	// [REJECT] The committee index is within the expected range. The spec checks it after the seen block and before the
	// slot window. The sender chooses the target epoch, so only the limit for every state is checked here; the exact
	// count is checked once the epoch is known to be in range.
	if blockHeaderOK && committeeIndex >= a.beaconCfg.MaxCommitteesPerSlot {
		return errCommitteeIndexOutOfRange
	}
	if !inSlotWindow {
		return errAggregateNotInPropagationRange
	}
	currentSlot := a.ethClock.GetCurrentSlot()
	if err := a.syncedDataManager.ViewHeadStateWithIdentity(func(headState *state.CachingBeaconState, headRoot common.Hash, _ uint64) error {
		// If our head state is too far from the aggregate's epoch, committee
		// computations will use a stale RANDAO mix and produce wrong results.
		// Note: uses epoch (from slot), not target.Epoch, so malformed messages
		// with wrong target.Epoch still reach the reject check below.
		// Use the wall-clock slot and highest seen slot to widen the accepted epoch
		// window when the head state lags.
		if maxEpoch := validationEpochBound(headState, headRoot, a.syncedDataManager, a.forkchoiceStore, currentSlot, slot); epoch > maxEpoch {
			return fmt.Errorf("%w: epoch outside validation range: %d (horizon=%d)", ErrIgnore, epoch, maxEpoch)
		}
		return nil
	}); err != nil {
		return err
	}

	// The block can be imported while this waits for the head state.
	if !blockHeaderOK {
		blockHeader, blockHeaderOK = a.forkchoiceStore.GetHeader(aggregateData.BeaconBlockRoot)
		if blockHeaderOK && committeeIndex >= a.beaconCfg.MaxCommitteesPerSlot {
			return errCommitteeIndexOutOfRange
		}
	}
	targetMatches := target.Epoch == epoch
	// [REJECT] The aggregate attestation's epoch matches its target -- i.e. aggregate.data.target.epoch == compute_epoch_at_slot(aggregate.data.slot)
	// The spec ignores an unseen block first: a REJECT here would ask for a ban of the peer for a block that this node has not seen.
	if !targetMatches && (blockHeaderOK || a.forkchoiceStore.IsBlockInvalid(aggregateData.BeaconBlockRoot)) {
		return errors.New("invalid target epoch in aggregate and proof")
	}
	// [IGNORE] The block being voted for (aggregate.data.beacon_block_root) has been seen (via both gossip and non-gossip sources) (a client MAY queue aggregates for processing once block is retrieved).
	// Checked before the finalized ancestor, which an unknown block always fails.
	if !blockHeaderOK {
		// [REJECT] The block being voted for passes validation.
		if a.forkchoiceStore.FailedStateTransition(aggregateData.BeaconBlockRoot) {
			return fmt.Errorf("block %v failed validation", aggregateData.BeaconBlockRoot)
		}
		// The queue is limited, so only an aggregate that may become valid when its block arrives takes an entry.
		if !aggregateAndProof.ImmediateProcess && targetMatches && !a.forkchoiceStore.IsBlockInvalid(aggregateData.BeaconBlockRoot) {
			a.awaitingBlock.add(aggregateData.BeaconBlockRoot, func(ctx context.Context) {
				err := a.ProcessMessage(ctx, nil, aggregateAndProof)
				if err == nil || serviceinterface.IsIgnore(err) {
					return
				}
				// Another aggregate can be claimed for the aggregator, or cover these bits, while the replay runs. The
				// spec then IGNOREs this aggregate at the seen checks, which come before every REJECT that can fail
				// only on replay.
				if a.seenAggreatorIndexes.lookup(seenIndex, seenData, bits, false, common.Hash{}) == nil {
					a.batchSignatureVerifier.banPeer(aggregateAndProof.Receiver)
				}
			})
		}
		return fmt.Errorf("%w: %w: %v", ErrIgnore, ErrBlockNotSeen, aggregateData.BeaconBlockRoot)
	}
	// [IGNORE] The current finalized_checkpoint is an ancestor of the block defined by aggregate.data.beacon_block_root -- i.e. get_checkpoint_block(store, aggregate.data.beacon_block_root, finalized_checkpoint.epoch) == store.finalized_checkpoint.root
	// [New in GLOAS] [REJECT] aggregate.data.index == 0 if block.slot == aggregate.data.slot
	// This means: when same slot, index MUST be 0 (reject if not 0)
	checkFinalizedAndPayload := func() error {
		finalizedCheckpoint := a.forkchoiceStore.FinalizedCheckpoint()
		finalizedSlot := finalizedCheckpoint.Epoch * a.beaconCfg.SlotsPerEpoch
		if a.forkchoiceStore.Ancestor(
			aggregateData.BeaconBlockRoot,
			finalizedSlot,
		).Root != finalizedCheckpoint.Root {
			return fmt.Errorf("%w: invalid finalized checkpoint: %v", ErrIgnore, finalizedCheckpoint.Root)
		}

		if clversion.AfterOrEqual(clparams.GloasVersion) {
			if blockHeader.Slot == slot && aggregate.Data.CommitteeIndex != 0 {
				return errors.New("invalid committee_index in aggregate and proof: must be 0 when block.slot == aggregate.data.slot")
			}

			if aggregate.Data.CommitteeIndex == 1 && !a.forkchoiceStore.IsPayloadVerified(aggregateData.BeaconBlockRoot) {
				return unverifiedGloasPayloadError(a.forkchoiceStore, aggregateData.BeaconBlockRoot)
			}
		}
		return nil
	}
	if seenErr != nil {
		if err := checkFinalizedAndPayload(); err != nil {
			return err
		}
		return seenErr
	}
	committee, committeesPerSlot, err := beaconCommittee(
		a.forkchoiceStore, a.syncedDataManager, target, aggregateData.BeaconBlockRoot, slot, committeeIndex,
		a.beaconCfg.SlotsPerEpoch, func() error { return a.verifyAggregateBeforeBuild(aggregateAndProof) },
		claimTargetStateBuild(a.targetStateBuildClaims, aggregateAndProof.SignedAggregateAndProof.Message.AggregatorIndex, target.Epoch),
	)
	// [IGNORE] Checked again before every later REJECT, including one from the lookup itself, since another aggregate can
	// be claimed for the aggregator, or cover these bits, during the committee lookup.
	if seenErr := a.seenAggreatorIndexes.lookup(seenIndex, seenData, bits, aggregateAndProof.ImmediateProcess, aggregateRoot); seenErr != nil {
		if errors.Is(seenErr, ErrAggregatorAlreadySeen) {
			if err := checkFinalizedAndPayload(); err != nil {
				return err
			}
		}
		return seenErr
	}
	if err != nil {
		return err
	}
	// [REJECT] The committee index is within the expected range -- i.e. index < get_committee_count_per_slot(state, aggregate.data.target.epoch).
	if committeeIndex >= committeesPerSlot {
		return errCommitteeIndexOutOfRange
	}

	if err := checkFinalizedAndPayload(); err != nil {
		return err
	}

	// [REJECT] The number of aggregation bits matches the committee size -- i.e. len(aggregation_bits) == len(get_beacon_committee(state, aggregate.data.slot, index)).
	if aggregate.AggregationBits.Bits() != len(committee) {
		return fmt.Errorf("aggregation bits length %d does not match committee size %d", aggregate.AggregationBits.Bits(), len(committee))
	}
	var attestingIndices []uint64
	for i, validatorIndex := range committee {
		if aggregate.AggregationBits.GetBitAt(i) {
			attestingIndices = append(attestingIndices, uint64(validatorIndex))
		}
	}
	if len(attestingIndices) == 0 {
		return errors.New("no attesting indicies")
	}
	// [REJECT] The aggregator's validator index is within the committee -- i.e. aggregate_and_proof.aggregator_index in get_beacon_committee(state, aggregate.data.slot, index).
	if contains(aggregateAndProof.SignedAggregateAndProof.Message.AggregatorIndex, committee) < 0 {
		return errors.New("committee index not in committee")
	}
	// [REJECT] The aggregate attestation's target block is an ancestor of the block named in the LMD vote -- i.e. get_checkpoint_block(store, aggregate.data.beacon_block_root, aggregate.data.target.epoch) == aggregate.data.target.root
	if a.forkchoiceStore.Ancestor(
		aggregateData.BeaconBlockRoot,
		target.Epoch*a.beaconCfg.SlotsPerEpoch,
	).Root != target.Root {
		return errors.New("invalid target block")
	}
	if a.test {
		return nil
	}

	// [REJECT] aggregate_and_proof.selection_proof selects the validator as an aggregator for the slot -- i.e. is_aggregator(state, aggregate.data.slot, index, aggregate_and_proof.selection_proof) returns True.
	if !state.IsAggregator(a.beaconCfg, uint64(len(committee)), selectionProof) {
		log.Warn("receveived aggregate and proof from invalid aggregator")
		return errors.New("invalid aggregate and proof")
	}

	monitor.ObserveNumberOfAggregateSignatures(len(attestingIndices))
	monitor.ObserveAggregateQuality(len(attestingIndices), len(committee))
	monitor.ObserveCommitteeSize(float64(len(committee)))

	// Set beacon config on the aggregate's attestation so HashSSZ uses the correct
	// AggregationBits limit for the active preset (e.g. minimal: 8192, mainnet: 131072).
	aggregateAndProof.SignedAggregateAndProof.Message.Aggregate.SetBeaconConfig(a.beaconCfg)
	// aggregate signatures for later verification
	var aggregateVerificationData *AggregateVerificationData
	if err := a.syncedDataManager.ViewHeadState(func(headState *state.CachingBeaconState) error {
		var err error
		aggregateVerificationData, err = GetSignaturesOnAggregate(headState, aggregateAndProof.SignedAggregateAndProof, attestingIndices)
		return err
	}); err != nil {
		return err
	}
	aggregateVerificationData.F = func() {
		a.opPool.AttestationsPool.Insert(
			aggregateAndProof.SignedAggregateAndProof.Message.Aggregate.Signature,
			aggregateAndProof.SignedAggregateAndProof.Message.Aggregate,
		)
		if !a.enableFastConfirmation || blockHeader.Slot <= slot {
			a.forkchoiceStore.ProcessAttestingIndicies(
				aggregateAndProof.SignedAggregateAndProof.Message.Aggregate,
				attestingIndices,
			)
		}
	}
	aggregateVerificationData.Claim = func() error {
		return a.seenAggreatorIndexes.add(seenIndex, aggregateRoot, seenData, bits, aggregateAndProof.ImmediateProcess)
	}
	// for this specific request, collect data for potential peer banning or gossip publishing
	aggregateVerificationData.SendingPeer = aggregateAndProof.Receiver

	if aggregateAndProof.ImmediateProcess {
		return a.batchSignatureVerifier.ImmediateVerification(aggregateVerificationData)
	}

	return a.batchSignatureVerifier.VerifyAggregateProof(ctx, aggregateVerificationData)
}

func GetSignaturesOnAggregate(
	s *state.CachingBeaconState,
	aggregateAndProof *cltypes.SignedAggregateAndProof,
	attestingIndicies []uint64,
) (*AggregateVerificationData, error) {
	// [REJECT] The aggregate_and_proof.selection_proof is a valid signature of the aggregate.data.slot by the validator with index aggregate_and_proof.aggregator_index.
	signature1, signatureRoot1, pubKey1, err := AggregateAndProofSignature(s, aggregateAndProof.Message)
	if err != nil {
		return nil, err
	}

	// [REJECT] The aggregator signature, signed_aggregate_and_proof.signature, is valid.
	signature2, signatureRoot2, pubKey2, err := AggregatorSignature(s, aggregateAndProof)
	if err != nil {
		return nil, err
	}

	// [REJECT] Verifying here the validator signatures for the aggregate
	signature3, signatureRoot3, aggregateKey, err := AggregateMessageSignature(s, aggregateAndProof, attestingIndicies)
	if err != nil {
		return nil, err
	}

	return &AggregateVerificationData{
		Signatures: [][]byte{signature1, signature2, signature3},
		SignRoots:  [][]byte{signatureRoot1, signatureRoot2, signatureRoot3},
		Pks:        [][]byte{pubKey1, pubKey2, nil},
		decodedPks: []bls.PublicKey{nil, nil, aggregateKey},
	}, nil
}

func AggregateAndProofSignature(
	state *state.CachingBeaconState,
	aggregate *cltypes.AggregateAndProof,
) ([]byte, []byte, []byte, error) {
	slot := aggregate.Aggregate.Data.Slot
	publicKey, err := state.ValidatorPublicKey(int(aggregate.AggregatorIndex))
	if err != nil {
		return nil, nil, nil, err
	}
	cfg := state.BeaconConfig()
	domain, err := fork.ComputeDomainAtEpoch(cfg, cfg.DomainSelectionProof, slot/cfg.SlotsPerEpoch, state.GenesisValidatorsRoot())
	if err != nil {
		return nil, nil, nil, err
	}
	slotRoot := merkle_tree.Uint64Root(slot)
	signingRoot := crypto.Sha256(slotRoot[:], domain)
	return aggregate.SelectionProof[:], signingRoot[:], publicKey, nil
}

func AggregatorSignature(
	state *state.CachingBeaconState,
	aggregate *cltypes.SignedAggregateAndProof,
) ([]byte, []byte, []byte, error) {
	publicKey, err := state.ValidatorPublicKey(int(aggregate.Message.AggregatorIndex))
	if err != nil {
		return nil, nil, nil, err
	}
	cfg := state.BeaconConfig()
	domain, err := fork.ComputeDomainAtEpoch(cfg, cfg.DomainAggregateAndProof, aggregate.Message.Aggregate.Data.Slot/cfg.SlotsPerEpoch, state.GenesisValidatorsRoot())
	if err != nil {
		return nil, nil, nil, err
	}
	signingRoot, err := fork.ComputeSigningRoot(aggregate.Message, domain)
	if err != nil {
		return nil, nil, nil, err
	}
	return aggregate.Signature[:], signingRoot[:], publicKey, nil
}

func AggregateMessageSignature(
	s *state.CachingBeaconState,
	aggregateAndProof *cltypes.SignedAggregateAndProof,
	attestingIndicies []uint64,
) ([]byte, []byte, bls.PublicKey, error) {
	indexedAttestation := state.GetIndexedAttestation(
		aggregateAndProof.Message.Aggregate,
		attestingIndicies,
	)

	inds := indexedAttestation.AttestingIndices
	if inds.Length() == 0 {
		return nil, nil, nil, errors.New("isValidIndexedAttestation: attesting indices are not sorted or are null")
	}

	pks := make([]bls.PublicKey, 0, inds.Length())
	if err := solid.RangeErr[uint64](inds, func(_ int, v uint64, _ int) error {
		val, err := s.ValidatorForValidatorIndex(int(v))
		if err != nil {
			return err
		}
		pk, err := bls.NewPublicKeyFromBytes(val.PublicKeyBytes())
		if err != nil {
			return err
		}
		pks = append(pks, pk)
		return nil
	}); err != nil {
		return nil, nil, nil, err
	}

	domain, err := fork.ComputeDomainAtEpoch(s.BeaconConfig(), s.BeaconConfig().DomainBeaconAttester, indexedAttestation.Data.Target.Epoch, s.GenesisValidatorsRoot())
	if err != nil {
		return nil, nil, nil, fmt.Errorf("unable to get the domain: %w", err)
	}

	signingRoot, err := fork.ComputeSigningRoot(indexedAttestation.Data, domain)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("unable to get signing root: %w", err)
	}

	aggregateKey, err := bls.AggregateValidatedPublicKeys(pks)
	if err != nil {
		return nil, nil, nil, err
	}
	return indexedAttestation.Signature[:], signingRoot[:], aggregateKey, nil
}
