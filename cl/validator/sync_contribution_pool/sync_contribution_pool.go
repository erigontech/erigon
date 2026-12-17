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

package sync_contribution_pool

import (
	"bytes"
	"errors"
	"sync"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

type syncContributionKey struct {
	slot              uint64
	subcommitteeIndex uint64
	beaconBlockRoot   common.Hash
}

// syncContributionAggregate is a contribution built from sync committee messages, with the running aggregate of
// the signatures behind contribution.Signature.
type syncContributionAggregate struct {
	contribution *cltypes.Contribution
	signatures   bls.SignatureAggregator
}

type syncContributionPoolImpl struct {
	// syncContributionPoolForBlocks is a map of sync contributions, indexed by slot, subcommittee index and block root.
	syncContributionPoolForBlocks     map[syncContributionKey]*cltypes.Contribution      // Used for block publishing.
	syncContributionPoolForAggregates map[syncContributionKey]*syncContributionAggregate // Used for sync committee messages aggregation.
	beaconCfg                         *clparams.BeaconChainConfig

	mu sync.Mutex
}

var errSyncCommitteeDisabled = errors.New("sync committee is disabled for this slot")

var ErrIsSuperset = errors.New("sync contribution is a superset of existing attestation")

func NewSyncContributionPool(beaconCfg *clparams.BeaconChainConfig) SyncContributionPool {
	return &syncContributionPoolImpl{
		syncContributionPoolForBlocks:     make(map[syncContributionKey]*cltypes.Contribution),
		syncContributionPoolForAggregates: make(map[syncContributionKey]*syncContributionAggregate),
		beaconCfg:                         beaconCfg,
	}
}

// syncAggregationBitsSize returns the number of bytes needed for the AggregationBits
// field of a SyncCommittee contribution (SyncCommitteeSize / SubnetCount / 8).
func (s *syncContributionPoolImpl) syncAggregationBitsSize() int {
	return int(s.beaconCfg.SyncCommitteeSize) / int(s.beaconCfg.SyncCommitteeSubnetCount) / 8
}

func (s *syncContributionPoolImpl) hasSyncCommittee(slot uint64) bool {
	return s.beaconCfg.GetCurrentStateVersion(slot / s.beaconCfg.SlotsPerEpoch).HasSyncCommittee()
}

func (s *syncContributionPoolImpl) AddSyncContribution(contribution *cltypes.Contribution) error {
	if !s.hasSyncCommittee(contribution.Slot) {
		return errSyncCommitteeDisabled
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	key := syncContributionKey{
		slot:              contribution.Slot,
		subcommitteeIndex: contribution.SubcommitteeIndex,
		beaconBlockRoot:   contribution.BeaconBlockRoot,
	}

	baseContribution, ok := s.syncContributionPoolForBlocks[key]
	if !ok {
		s.syncContributionPoolForBlocks[key] = contribution.Copy()
		return nil
	}
	if utils.BitsOnCount(baseContribution.AggregationBits) >= utils.BitsOnCount(contribution.AggregationBits) {
		return ErrIsSuperset
	}
	s.syncContributionPoolForBlocks[key] = contribution.Copy()
	return nil
}

func (s *syncContributionPoolImpl) GetSyncContribution(slot, subcommitteeIndex uint64, beaconBlockRoot common.Hash) (*cltypes.Contribution, error) {
	if !s.hasSyncCommittee(slot) {
		return nil, errSyncCommitteeDisabled
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	key := syncContributionKey{
		slot:              slot,
		subcommitteeIndex: subcommitteeIndex,
		beaconBlockRoot:   beaconBlockRoot,
	}

	aggregate, ok := s.syncContributionPoolForAggregates[key] // this should be exposed to the outside world. through Beacon API.
	// Return a copies.
	if !ok {
		// if we dont have it return an empty contribution (no aggregation bits).
		return &cltypes.Contribution{
			Slot:              slot,
			SubcommitteeIndex: subcommitteeIndex,
			BeaconBlockRoot:   beaconBlockRoot,
			AggregationBits:   make([]byte, s.syncAggregationBitsSize()),
			Signature:         bls.InfiniteSignature,
		}, nil
	}
	return aggregate.contribution.Copy(), nil
}

// cleanupOldContributions keeps the contributions from the head's slot to one epoch after it: after
// empty slots the next proposer and aggregators read slots past the head, and a stalled head must
// not let later slots pile up.
func (s *syncContributionPoolImpl) cleanupOldContributions(headState *state.CachingBeaconState) {
	first, last := headState.Slot(), headState.Slot()+s.beaconCfg.SlotsPerEpoch
	for key := range s.syncContributionPoolForAggregates {
		if key.slot < first || key.slot > last {
			delete(s.syncContributionPoolForAggregates, key)
		}
	}
	for key := range s.syncContributionPoolForBlocks {
		if key.slot < first || key.slot > last {
			delete(s.syncContributionPoolForBlocks, key)
		}
	}
}

// AddSyncCommitteeMessage aggregates a pre-verified sync committee message without group-checking its signature again.
func (s *syncContributionPoolImpl) AddSyncCommitteeMessage(headState *state.CachingBeaconState, subCommittee uint64, message *cltypes.SyncCommitteeMessage) error {
	if !s.hasSyncCommittee(message.Slot) {
		return errSyncCommitteeDisabled
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	cfg := headState.BeaconConfig()

	key := syncContributionKey{
		slot:              message.Slot,
		subcommitteeIndex: subCommittee,
		beaconBlockRoot:   message.BeaconBlockRoot,
	}

	// We retrieve a base contribution
	aggregate, ok := s.syncContributionPoolForAggregates[key]
	if !ok {
		aggregate = &syncContributionAggregate{contribution: &cltypes.Contribution{
			Slot:              message.Slot,
			SubcommitteeIndex: subCommittee,
			BeaconBlockRoot:   message.BeaconBlockRoot,
			AggregationBits:   make([]byte, s.syncAggregationBitsSize()),
		}}
	}
	// We use the a copy of this contribution
	contribution := aggregate.contribution.Copy() // make a copy
	// First we find the aggregation bits to which this validator needs to be turned on.
	publicKey, err := headState.ValidatorPublicKey(int(message.ValidatorIndex))
	if err != nil {
		return err
	}

	syncCommittee, err := state.SyncCommitteeForMessageSlot(headState, message.Slot)
	if err != nil {
		return err
	}
	positions := 0
	subCommitteeSize := cfg.SyncCommitteeSize / cfg.SyncCommitteeSubnetCount
	startSubCommittee := subCommittee * subCommitteeSize
	for i := startSubCommittee; i < startSubCommittee+subCommitteeSize; i++ {
		committeeKey := syncCommittee.PublicKeyAt(int(i))
		if bytes.Equal(committeeKey[:], publicKey) { // turn on this bit
			if utils.IsBitOn(contribution.AggregationBits, int(i-startSubCommittee)) {
				return nil
			}
			utils.FlipBitOn(contribution.AggregationBits, int(i-startSubCommittee))
			// Note: it's possible that one validator appears multiple times in the subcommittee.
			positions++
		}
	}
	if positions == 0 {
		log.Warn("Validator not found in sync committee", "validatorIndex", message.ValidatorIndex, "subCommittee", subCommittee, "slot", message.Slot, "beaconBlockRoot", message.BeaconBlockRoot)
		return errors.New("validator not found in sync committee")
	}
	for range positions {
		if err := aggregate.signatures.AddValidated(message.Signature[:]); err != nil {
			return err
		}
	}
	contribution.Signature = aggregate.signatures.Compressed()
	aggregate.contribution = contribution
	s.syncContributionPoolForAggregates[key] = aggregate
	s.cleanupOldContributions(headState)
	return nil
}

// GetSyncAggregate computes and returns the sync aggregate for the sync messages pointing to a given beacon block root.
/*
def process_sync_committee_contributions(block: BeaconBlock,
	contributions: Set[SyncCommitteeContribution]) -> None:
	sync_aggregate = SyncAggregate()
	signatures = []
	sync_subcommittee_size = SYNC_COMMITTEE_SIZE // SYNC_COMMITTEE_SUBNET_COUNT

	for contribution in contributions:
		subcommittee_index = contribution.subcommittee_index
		for index, participated in enumerate(contribution.aggregation_bits):
			if participated:
				participant_index = sync_subcommittee_size * subcommittee_index + index
				sync_aggregate.sync_committee_bits[participant_index] = True
		signatures.append(contribution.signature)

	sync_aggregate.sync_committee_signature = bls.Aggregate(signatures)
	block.body.sync_aggregate = sync_aggregate
*/
func (s *syncContributionPoolImpl) GetSyncAggregate(slot uint64, beaconBlockRoot common.Hash) (*cltypes.SyncAggregate, error) {
	if !s.hasSyncCommittee(slot + 1) {
		return nil, errSyncCommitteeDisabled
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// find all contributions for the given beacon block root.
	contributions := []*cltypes.Contribution{}
	for key, contribution := range s.syncContributionPoolForBlocks {
		if key.beaconBlockRoot == beaconBlockRoot && slot == key.slot {
			contributions = append(contributions, contribution)
		}
	}
	bitsSize := int(s.beaconCfg.SyncCommitteeSize) / 8
	if len(contributions) == 0 {
		agg := cltypes.NewSyncAggregateWithSize(bitsSize)
		agg.SyncCommiteeSignature = bls.InfiniteSignature
		return agg, nil
	}
	aggregate := cltypes.NewSyncAggregateWithSize(bitsSize)
	signatures := [][]byte{}
	syncSubCommitteeSize := s.beaconCfg.SyncCommitteeSize / s.beaconCfg.SyncCommitteeSubnetCount
	// triple for-loop for the win.
	for _, contribution := range contributions {
		if bytes.Equal(contribution.AggregationBits, make([]byte, s.syncAggregationBitsSize())) {
			continue
		}
		for i := range contribution.AggregationBits {
			for j := range 8 {
				bitIndex := i*8 + j
				participated := utils.IsBitOn(contribution.AggregationBits, bitIndex)
				if participated {
					participantIndex := syncSubCommitteeSize*contribution.SubcommitteeIndex + uint64(bitIndex)
					utils.FlipBitOn(aggregate.SyncCommiteeBits, int(participantIndex))
				}
			}
		}
		signatures = append(signatures, contribution.Signature[:])
	}
	if len(signatures) == 0 {
		agg := cltypes.NewSyncAggregateWithSize(bitsSize)
		agg.SyncCommiteeSignature = bls.InfiniteSignature
		return agg, nil
	}
	// Aggregate the signatures.
	aggregateSignature, err := bls.AggregateSignatures(signatures)
	if err != nil {
		agg := cltypes.NewSyncAggregateWithSize(bitsSize)
		agg.SyncCommiteeSignature = bls.InfiniteSignature
		return agg, err
	}
	copy(aggregate.SyncCommiteeSignature[:], aggregateSignature)
	return aggregate, nil
}
