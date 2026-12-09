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

package state

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/monitor/shuffling_metrics"
	"github.com/erigontech/erigon/cl/phase1/core/caches"
	"github.com/erigontech/erigon/cl/phase1/core/state/shuffling"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
)

// these are view functions for the beacon state cache

// GetActiveValidatorsIndices returns the list of validator indices active for the given epoch.
func (b *CachingBeaconState) GetActiveValidatorsIndices(epoch uint64) []uint32 {
	// Check per-state cache first
	if cachedIndicies, ok := b.activeValidatorsCache.Get(epoch); ok && len(cachedIndicies) > 0 {
		return cachedIndicies
	}

	decisionRoot, lookaheadRoot, ok := b.shufflingDecisionRoots(epoch)
	if ok {
		if cachedIndicies, hit := caches.ActiveValidatorsCacheGlobal.Get(epoch, decisionRoot); hit && len(cachedIndicies) > 0 {
			b.activeValidatorsCache.Add(epoch, cachedIndicies)
			return cachedIndicies
		}
		if lookaheadRoot != (common.Hash{}) {
			if cachedIndicies, hit := caches.LookaheadActiveValidatorsCacheGlobal.Get(epoch, lookaheadRoot); hit && len(cachedIndicies) > 0 {
				b.activeValidatorsCache.Add(epoch, cachedIndicies)
				return cachedIndicies
			}
		}
	}

	// Compute active validators
	CheckValidatorCountFitsUint32(b.ValidatorLength())
	scratch := make([]uint32, 0, b.ValidatorLength())
	for i, validator := range b.ValidatorSet().All(0, b.ValidatorLength()) {
		if validator.Active(epoch) {
			scratch = append(scratch, uint32(i))
		}
	}
	// Cached lists live long; copy to drop the registry-sized spare capacity.
	indicies := make([]uint32, len(scratch))
	copy(indicies, scratch)

	b.activeValidatorsCache.Add(epoch, indicies)
	if lookaheadRoot != (common.Hash{}) {
		caches.LookaheadActiveValidatorsCacheGlobal.Put(epoch, lookaheadRoot, indicies)
	}

	return indicies
}

func (b *CachingBeaconState) shufflingDecisionRoots(epoch uint64) (common.Hash, common.Hash, bool) {
	if epoch < 2 {
		return common.Hash{}, common.Hash{}, false
	}
	slotsPerEpoch := b.BeaconConfig().SlotsPerEpoch
	decisionSlot := (epoch-1)*slotsPerEpoch - 1
	if decisionSlot > b.Slot() {
		return common.Hash{}, common.Hash{}, false
	}
	if decisionSlot < b.Slot() {
		root, err := b.GetBlockRootAtSlot(decisionSlot)
		return root, common.Hash{}, err == nil
	}
	header := b.LatestBlockHeader()
	if header.Root == (common.Hash{}) {
		return common.Hash{}, common.Hash{}, false
	}
	root, err := header.HashSSZ()
	if err != nil {
		return common.Hash{}, common.Hash{}, false
	}
	blockRoot := common.Hash(root)
	index := int(decisionSlot % b.BeaconConfig().SlotsPerHistoricalRoot)
	if b.BlockRoots().Get(index) != blockRoot {
		return common.Hash{}, common.Hash{}, false
	}
	return blockRoot, b.StateRoots().Get(index), true
}

// GetTotalActiveBalance return the sum of all balances within active validators.
func (b *CachingBeaconState) GetTotalActiveBalance() uint64 {
	b._refreshActiveBalancesIfNeeded()

	return *b.totalActiveBalanceCache
}

// ComputeCommittee uses cache to compute compittee
func (b *CachingBeaconState) ComputeCommittee(
	indicies []uint32,
	slot uint64,
	index, count uint64,
) ([]uint32, error) {
	lenIndicies := uint64(len(indicies))
	start := (lenIndicies * index) / count
	end := (lenIndicies * (index + 1)) / count
	var shuffledIndicies []uint32
	epoch := GetEpochAtSlot(b.BeaconConfig(), slot)
	beaconConfig := b.BeaconConfig()

	mixPosition := (epoch + beaconConfig.EpochsPerHistoricalVector - beaconConfig.MinSeedLookahead - 1) %
		beaconConfig.EpochsPerHistoricalVector
	// Input for the seed hash.
	mix := b.GetRandaoMix(int(mixPosition))
	seed := shuffling.GetSeed(mix, epoch, b.BeaconConfig().DomainBeaconAttester)

	if shuffledIndicesInterface, ok := b.shuffledSetsCache.Get(seed); ok {
		shuffledIndicies = shuffledIndicesInterface
	} else {
		decisionRoot, lookaheadRoot, ok := b.shufflingDecisionRoots(epoch)
		if ok {
			if cachedIndicies, hit := caches.ShuffledIndiciesCacheGlobal.Get(epoch, decisionRoot); hit {
				shuffledIndicies = cachedIndicies
			} else if lookaheadRoot != (common.Hash{}) {
				if cachedIndicies, hit := caches.LookaheadShuffledIndiciesCacheGlobal.Get(epoch, lookaheadRoot); hit {
					shuffledIndicies = cachedIndicies
				}
			}
		}
		if shuffledIndicies == nil {
			shuffledIndicies = make([]uint32, lenIndicies)
			start := time.Now()
			shuffledIndicies = shuffling.ComputeShuffledIndicies(b.BeaconConfig(), mix, shuffledIndicies, indicies, slot)
			shuffling_metrics.ObserveComputeShuffledIndiciesTime(start)
			if lookaheadRoot != (common.Hash{}) {
				caches.LookaheadShuffledIndiciesCacheGlobal.Put(epoch, lookaheadRoot, shuffledIndicies)
			}
		}

		b.shuffledSetsCache.Add(seed, shuffledIndicies)
	}

	return shuffledIndicies[start:end:end], nil
}

// GetBeaconProposerIndex updates cache and gets the beacon proposer index
func (b *CachingBeaconState) GetBeaconProposerIndex() (uint64, error) {
	if b.Version() >= clparams.FuluVersion {
		p := b.GetProposerLookahead()
		index := int(b.Slot() % b.BeaconConfig().SlotsPerEpoch)
		return p.Get(index), nil
	}

	if b.proposerIndex == nil {
		if err := b._updateProposerIndex(); err != nil {
			return 0, err
		}
	}
	return *b.proposerIndex, nil
}

// GetBeaconProposerIndices returns the proposer indices for the given epoch
func (b *CachingBeaconState) GetBeaconProposerIndices(epoch uint64) ([]uint64, error) {
	indices := b.GetActiveValidatorsIndices(epoch)
	beaconConfig := b.BeaconConfig()
	mixPosition := (epoch + beaconConfig.EpochsPerHistoricalVector - beaconConfig.MinSeedLookahead - 1) %
		beaconConfig.EpochsPerHistoricalVector
	// Input for the seed hash.
	mix := b.GetRandaoMix(int(mixPosition))
	seed := shuffling.GetSeed(mix, epoch, b.BeaconConfig().DomainBeaconProposer)

	// Write the seed to an array.
	seedArray := [32]byte{}
	copy(seedArray[:], seed[:])

	return shuffling.ComputeProposerIndices(b.BeaconState, epoch, seedArray, indices)
}

// GetBeaconProposerIndexForSlot compute the proposer index for a specific slot
func (b *CachingBeaconState) GetBeaconProposerIndexForSlot(slot uint64) (uint64, error) {
	if proposer, ok := b.ProposerIndexFromLookahead(slot); ok {
		return proposer, nil
	}

	epoch := slot / b.BeaconConfig().SlotsPerEpoch
	hash := sha256.New()
	beaconConfig := b.BeaconConfig()
	mixPosition := (epoch + beaconConfig.EpochsPerHistoricalVector - beaconConfig.MinSeedLookahead - 1) %
		beaconConfig.EpochsPerHistoricalVector
	// Input for the seed hash.
	mix := b.GetRandaoMix(int(mixPosition))
	input := shuffling.GetSeed(mix, epoch, b.BeaconConfig().DomainBeaconProposer)
	slotByteArray := make([]byte, 8)
	binary.LittleEndian.PutUint64(slotByteArray, slot)

	// Add slot to the end of the input.
	inputWithSlot := make([]byte, 0, len(input)+len(slotByteArray))
	inputWithSlot = append(inputWithSlot, input[:]...)
	inputWithSlot = append(inputWithSlot, slotByteArray...)

	// Calculate the hash.
	hash.Write(inputWithSlot)
	seed := hash.Sum(nil)

	indices := b.GetActiveValidatorsIndices(epoch)
	// Write the seed to an array.
	seedArray := [32]byte{}
	copy(seedArray[:], seed)
	if b.Version() >= clparams.GloasVersion {
		return shuffling.ComputeUnslashedBalanceWeightedProposerIndex(b.BeaconState, indices, seedArray)
	}
	return shuffling.ComputeProposerIndex(b.BeaconState, indices, seedArray)
}

// ProposerIndexFromLookahead returns the proposer of slot from proposer_lookahead when its epoch is in the lookahead window.
func (b *CachingBeaconState) ProposerIndexFromLookahead(slot uint64) (uint64, bool) {
	if b.Version() < clparams.FuluVersion {
		return 0, false
	}
	epoch := slot / b.BeaconConfig().SlotsPerEpoch
	stateEpoch := b.Slot() / b.BeaconConfig().SlotsPerEpoch
	if epoch < stateEpoch || epoch-stateEpoch > b.BeaconConfig().MinSeedLookahead {
		return 0, false
	}
	index := int((epoch-stateEpoch)*b.BeaconConfig().SlotsPerEpoch + slot%b.BeaconConfig().SlotsPerEpoch)
	return b.GetProposerLookahead().Get(index), true
}

// BaseRewardPerIncrement return base rewards for processing sync committee and duties.
func (b *CachingBeaconState) BaseRewardPerIncrement() uint64 {
	b._refreshActiveBalancesIfNeeded()

	return b.BeaconConfig().EffectiveBalanceIncrement *
		b.BeaconConfig().BaseRewardFactor / b.totalActiveBalanceRootCache
}

// BaseReward return base rewards for processing sync committee and duties.
func (b *CachingBeaconState) BaseReward(index uint64) (uint64, error) {
	b._refreshActiveBalancesIfNeeded()

	effectiveBalance, err := b.ValidatorEffectiveBalance(int(index))
	if err != nil {
		return 0, err
	}
	if b.Version() != clparams.Phase0Version {
		return (effectiveBalance / b.BeaconConfig().EffectiveBalanceIncrement) * b.BaseRewardPerIncrement(), nil
	}
	return effectiveBalance * b.BeaconConfig().BaseRewardFactor / b.totalActiveBalanceRootCache / b.BeaconConfig().BaseRewardsPerEpoch, nil
}

// SyncRewards returns the proposer reward and the sync participant reward given the total active balance in state.
// It grabs values from cache as needed
func (b *CachingBeaconState) SyncRewards() (proposerReward, participantReward uint64, err error) {
	activeBalance := b.GetTotalActiveBalance()
	totalActiveIncrements := activeBalance / b.BeaconConfig().EffectiveBalanceIncrement
	baseRewardPerInc := b.BaseRewardPerIncrement()
	totalBaseRewards := baseRewardPerInc * totalActiveIncrements
	maxParticipantRewards := totalBaseRewards * b.BeaconConfig().SyncRewardWeight / b.BeaconConfig().WeightDenominator / b.BeaconConfig().SlotsPerEpoch
	participantReward = maxParticipantRewards / b.BeaconConfig().SyncCommitteeSize
	proposerReward = participantReward * b.BeaconConfig().ProposerWeight / (b.BeaconConfig().WeightDenominator - b.BeaconConfig().ProposerWeight)
	return
}

// CommitteeCount returns current number of committee for epoch.
func (b *CachingBeaconState) CommitteeCount(epoch uint64) uint64 {
	maxCommittees := b.BeaconConfig().MaxCommitteesPerSlot
	if b.Version() >= clparams.PQVersion {
		maxCommittees = b.BeaconConfig().XMaxCommitteeCountPerSlot
	}
	committeCount := max(min(maxCommittees, uint64(
		len(b.GetActiveValidatorsIndices(epoch)),
	)/b.BeaconConfig().SlotsPerEpoch/b.BeaconConfig().TargetCommitteeSize), 1)
	return committeCount
}

func (b *CachingBeaconState) GetAttestationParticipationFlagIndicies(
	data *solid.AttestationData,
	inclusionDelay uint64,
	parentSlot uint64,
	skipAssert bool,
) ([]uint8, error) {
	var justifiedCheckpoint solid.Checkpoint
	// get checkpoint from epoch
	if data.Target.Epoch == Epoch(b) {
		justifiedCheckpoint = b.CurrentJustifiedCheckpoint()
	} else {
		justifiedCheckpoint = b.PreviousJustifiedCheckpoint()
	}
	// Matching roots
	if !data.Source.Equal(justifiedCheckpoint) && !skipAssert {
		return nil, errors.New("GetAttestationParticipationFlagIndicies: source does not match")
	}
	targetRoot, err := GetBlockRoot(b, data.Target.Epoch)
	if err != nil {
		return nil, err
	}
	headRoot, err := b.GetBlockRootAtSlot(data.Slot)
	if err != nil {
		return nil, err
	}

	matchingTarget := data.Target.Root == targetRoot
	matchingHead := matchingTarget && data.BeaconBlockRoot == headRoot

	if b.Version() >= clparams.GloasVersion {
		var payloadMatch bool
		ok, err := IsAttestationSameSlot(b, data)
		if err != nil {
			return nil, fmt.Errorf("GetAttestationParticipationFlagIndicies: failed to check attestation same slot: %w", err)
		}
		if ok {
			// assert data.Index == 0
			if data.CommitteeIndex != 0 {
				return nil, fmt.Errorf("GetAttestationParticipationFlagIndicies: committee index is not zero for indexed payload attestation")
			}
			payloadMatch = true
		} else {
			blockSlot := parentSlot
			if b.Version() >= clparams.PQVersion {
				if blockSlot, err = GetLatestBlockSlot(b, data.Slot, parentSlot); err != nil {
					return nil, err
				}
			}
			slotIndex := blockSlot % b.BeaconConfig().SlotsPerHistoricalRoot
			aval := b.GetExecutionPayloadAvailability()
			payloadAvailable := aval.GetBitAt(int(slotIndex))
			payloadMatch = (data.CommitteeIndex == 1) == payloadAvailable
		}
		matchingHead = matchingHead && payloadMatch
	}

	participationFlagIndicies := []uint8{}
	if inclusionDelay <= utils.IntegerSquareRoot(b.BeaconConfig().SlotsPerEpoch) {
		participationFlagIndicies = append(
			participationFlagIndicies,
			b.BeaconConfig().TimelySourceFlagIndex,
		)
	}
	if b.Version() < clparams.DenebVersion && matchingTarget &&
		inclusionDelay <= b.BeaconConfig().SlotsPerEpoch {
		participationFlagIndicies = append(
			participationFlagIndicies,
			b.BeaconConfig().TimelyTargetFlagIndex,
		)
	}
	if b.Version() >= clparams.DenebVersion && matchingTarget {
		participationFlagIndicies = append(
			participationFlagIndicies,
			b.BeaconConfig().TimelyTargetFlagIndex,
		)
	}
	if matchingHead && inclusionDelay == MinAttestationInclusionDelay(b) {
		participationFlagIndicies = append(
			participationFlagIndicies,
			b.BeaconConfig().TimelyHeadFlagIndex,
		)
	}
	return participationFlagIndicies, nil
}

// GetBeaconCommitee grabs beacon committee using cache first
func (b *CachingBeaconState) GetBeaconCommitee(slot, committeeIndex uint64) ([]uint32, error) {
	epoch := GetEpochAtSlot(b.BeaconConfig(), slot)
	committeesPerSlot := b.CommitteeCount(epoch)
	indicies := b.GetActiveValidatorsIndices(epoch)
	committee, err := b.ComputeCommittee(
		indicies,
		slot,
		(slot%b.BeaconConfig().SlotsPerEpoch)*committeesPerSlot+committeeIndex,
		committeesPerSlot*b.BeaconConfig().SlotsPerEpoch,
	)
	if err != nil {
		return nil, err
	}
	return committee, nil
}

func (b *CachingBeaconState) ComputeNextSyncCommittee() (*solid.SyncCommittee, error) {
	if b.Version() >= clparams.GloasVersion {
		indicies, err := GetNextSyncCommitteeIndices(b)
		if err != nil {
			return nil, err
		}
		pubKeys := make([]common.Bytes48, 0, len(indicies))
		for _, index := range indicies {
			validator, err := b.ValidatorForValidatorIndex(int(index))
			if err != nil {
				return nil, err
			}
			pubKeys = append(pubKeys, validator.PublicKey())
		}
		// Compute aggregate pubkey
		formattedKeys := make([][]byte, len(pubKeys))
		for i := range formattedKeys {
			formattedKeys[i] = make([]byte, 48)
			copy(formattedKeys[i], pubKeys[i][:])
		}
		aggregatePublicKeyBytes, err := bls.AggregatePublickKeys(formattedKeys)
		if err != nil {
			return nil, err
		}
		var aggregate common.Bytes48
		copy(aggregate[:], aggregatePublicKeyBytes)

		return solid.NewSyncCommitteeFromParameters(pubKeys, aggregate), nil
	}

	// pre-gloas computation
	beaconConfig := b.BeaconConfig()
	epoch := Epoch(b) + 1
	// math.MaxUint8
	activeValidatorIndicies := b.GetActiveValidatorsIndices(epoch)
	activeValidatorCount := uint64(len(activeValidatorIndicies))
	if activeValidatorCount == 0 {
		return nil, fmt.Errorf("cannot compute next sync committee: no active validators at epoch %d", epoch)
	}
	mixPosition := (epoch + beaconConfig.EpochsPerHistoricalVector - beaconConfig.MinSeedLookahead - 1) %
		beaconConfig.EpochsPerHistoricalVector
	// Input for the seed hash.
	mix := b.GetRandaoMix(int(mixPosition))
	seed := shuffling.GetSeed(mix, epoch, beaconConfig.DomainSyncCommittee)
	i := uint64(0)
	syncCommitteeSize := int(beaconConfig.SyncCommitteeSize)
	syncCommitteePubKeys := make([]common.Bytes48, 0, syncCommitteeSize)
	preInputs := shuffling.ComputeShuffledIndexPreInputs(b.BeaconConfig(), seed)
	maxEffectiveBalance := beaconConfig.MaxEffectiveBalanceForVersion(b.Version())
	isElectra := b.Version() >= clparams.ElectraVersion
	// Electra hashes seed+i/16 (one hash per 16 indices), pre-Electra seed+i/32.
	groupSize := uint64(32)
	if isElectra {
		groupSize = 16
	}
	var buf [40]byte
	copy(buf[:32], seed[:])
	var cachedHash [32]byte
	cachedGroup := ^uint64(0)
	for len(syncCommitteePubKeys) < syncCommitteeSize {
		shuffledIndex, err := shuffling.ComputeShuffledIndex(
			b.BeaconConfig(),
			i%activeValidatorCount,
			activeValidatorCount,
			seed,
			preInputs,
			crypto.Sha256,
		)
		if err != nil {
			return nil, err
		}
		candidateIndex := activeValidatorIndicies[shuffledIndex]
		// retrieve validator.
		validator, err := b.ValidatorForValidatorIndex(int(candidateIndex))
		if err != nil {
			return nil, err
		}
		// random_bytes = hash(seed + uint_to_bytes(i // groupSize)); one hash covers a whole group.
		if group := i / groupSize; group != cachedGroup {
			binary.LittleEndian.PutUint64(buf[32:], group)
			cachedHash = crypto.Sha256(buf[:])
			cachedGroup = group
		}
		if isElectra {
			offset := (i % 16) * 2
			randomValue := binary.LittleEndian.Uint16(cachedHash[offset : offset+2])
			if validator.EffectiveBalance()*math.MaxUint16 >= maxEffectiveBalance*uint64(randomValue) {
				syncCommitteePubKeys = append(syncCommitteePubKeys, validator.PublicKey())
			}
		} else {
			randomByte := uint64(cachedHash[i%32])
			if validator.EffectiveBalance()*math.MaxUint8 >= maxEffectiveBalance*randomByte {
				syncCommitteePubKeys = append(syncCommitteePubKeys, validator.PublicKey())
			}
		}
		i++
	}

	// Format public keys.
	formattedKeys := make([][]byte, syncCommitteeSize)
	for i := range formattedKeys {
		formattedKeys[i] = make([]byte, 48)
		copy(formattedKeys[i], syncCommitteePubKeys[i][:])
	}
	aggregatePublicKeyBytes, err := bls.AggregatePublickKeys(formattedKeys)
	if err != nil {
		return nil, err
	}
	var aggregate common.Bytes48
	copy(aggregate[:], aggregatePublicKeyBytes)

	return solid.NewSyncCommitteeFromParameters(syncCommitteePubKeys, aggregate), nil
}

// GetAttestingIndicies retrieves attesting indicies for a specific attestation. however some tests will not expect the aggregation bits check.
// thus, it is a flag now.
func (b *CachingBeaconState) GetAttestingIndicies(
	attestation *solid.Attestation,
	checkBitsLength bool,
) ([]uint64, error) {
	// check version
	slot := attestation.Data.Slot
	epoch := GetEpochAtSlot(b.BeaconConfig(), slot)
	clversion := b.BeaconConfig().GetCurrentStateVersion(epoch)

	if clversion.BeforeOrEqual(clparams.DenebVersion) {
		// deneb and before version
		aggregationBits := attestation.AggregationBits.Bytes()
		data := attestation.Data
		committee, err := b.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
		if err != nil {
			return nil, err
		}
		aggregationBitsLen := utils.GetBitlistLength(aggregationBits)
		if checkBitsLength && utils.GetBitlistLength(aggregationBits) != len(committee) {
			return nil, fmt.Errorf(
				"GetAttestingIndicies: invalid aggregation bits. agg bits size: %d, expect: %d",
				aggregationBitsLen,
				len(committee),
			)
		}

		attestingIndices := make([]uint64, 0, len(committee))
		for i, member := range committee {
			bitIndex := i % 8
			sliceIndex := i / 8
			if sliceIndex >= len(aggregationBits) {
				return nil, errors.New("GetAttestingIndicies: committee is too big")
			}
			if (aggregationBits[sliceIndex] & (1 << bitIndex)) > 0 {
				attestingIndices = append(attestingIndices, uint64(member))
			}
		}
		return attestingIndices, nil
	}

	// electra and after version
	var (
		committeeBits   = attestation.CommitteeBits
		aggregationBits = attestation.AggregationBits
		aggrBitsLen     = aggregationBits.Bits()
		attesters       = []uint64{}
	)
	committeeOffset := 0
	for _, committeeIndex := range committeeBits.GetOnIndices() {
		committee, err := b.GetBeaconCommitee(slot, uint64(committeeIndex))
		if err != nil {
			return nil, err
		}
		for i, member := range committee {
			if i >= aggrBitsLen {
				return nil, fmt.Errorf("GetAttestingIndicies: aggregation bits is too small, slot: %d, committeeIndex: %d, aggrBitsLen: %d, committeeSize: %d",
					slot, committeeIndex, aggrBitsLen, len(committee))
			}
			if aggregationBits.GetBitAt(committeeOffset + i) {
				attesters = append(attesters, uint64(member))
			}
		}
		committeeOffset += len(committee)
	}
	return attesters, nil
}

// See: https://github.com/ethereum/consensus-specs/blob/dev/specs/phase0/beacon-chain.md#get_validator_churn_limit
func (b *CachingBeaconState) GetValidatorChurnLimit() uint64 {
	activeIndsCount := uint64(len(b.GetActiveValidatorsIndices(Epoch(b))))
	return max(
		activeIndsCount/b.BeaconConfig().ChurnLimitQuotient,
		b.BeaconConfig().MinPerEpochChurnLimit,
	)
}

// https://github.com/ethereum/consensus-specs/blob/dev/specs/deneb/beacon-chain.md#new-get_validator_activation_churn_limit
func (b *CachingBeaconState) GetValidatorActivationChurnLimit() uint64 {
	if b.Version() >= clparams.DenebVersion {
		return min(
			b.BeaconConfig().MaxPerEpochActivationChurnLimit,
			b.GetValidatorChurnLimit(),
		)
	}
	return b.GetValidatorChurnLimit()
}

// GetPTC returns the Payload Timeliness Committee for the given slot.
// For Gloas and later, it reads from the precomputed ptcWindow.
// Falls back to ComputePTC when the requested slot is outside the
// ptcWindow's 3-epoch range (e.g. state advanced far past the parent).
func (b *CachingBeaconState) GetPTC(slot uint64) ([]uint64, error) {
	epoch := GetEpochAtSlot(b.BeaconConfig(), slot)
	if epoch < b.BeaconConfig().GloasForkEpoch {
		return nil, fmt.Errorf("GetPTC: slot %d is pre-Gloas", slot)
	}
	if b.Version() >= clparams.GloasVersion {
		ptc, err := b.GetPTCFromWindow(slot)
		if err == nil {
			return ptc, nil
		}
		return b.ComputePTC(slot)
	}
	return b.ComputePTC(slot)
}

// GetPTCFromWindow reads the PTC for a given slot from the ptc_window state field.
// Index calculation follows the spec's get_ptc:
//   - previous epoch: index = slot % SLOTS_PER_EPOCH
//   - current/lookahead: index = (epoch - state_epoch + 1) * SLOTS_PER_EPOCH + slot % SLOTS_PER_EPOCH
//
// The ptc_window only covers [stateEpoch-1, stateEpoch, stateEpoch+1]. Slots
// outside this range return an error.
func (b *CachingBeaconState) GetPTCFromWindow(slot uint64) ([]uint64, error) {
	cfg := b.BeaconConfig()
	epoch := GetEpochAtSlot(cfg, slot)
	stateEpoch := b.Slot() / cfg.SlotsPerEpoch
	slotInEpoch := slot % cfg.SlotsPerEpoch

	// ptcWindow covers exactly 3 epochs: [stateEpoch-1, stateEpoch, stateEpoch+1].
	// Reject requests outside this range to avoid uint64 underflow in the index
	// arithmetic (e.g. epoch=68, stateEpoch=70 → epoch-stateEpoch+1 underflows).
	if epoch+1 < stateEpoch || epoch > stateEpoch+1 {
		return nil, fmt.Errorf("getPTCFromWindow: slot %d (epoch %d) outside ptcWindow range [%d, %d]",
			slot, epoch, stateEpoch-1, stateEpoch+1)
	}

	var index uint64
	if stateEpoch > 0 && epoch == stateEpoch-1 {
		// Previous epoch
		index = slotInEpoch
	} else {
		// Current epoch or lookahead
		index = (epoch-stateEpoch+1)*cfg.SlotsPerEpoch + slotInEpoch
	}

	ptcWindow := b.GetPtcWindow()
	if ptcWindow == nil {
		return nil, errors.New("GetPTCFromWindow: ptcWindow is nil")
	}
	if index >= uint64(ptcWindow.Length()) {
		return nil, fmt.Errorf("GetPTCFromWindow: index %d out of range (window size %d)", index, ptcWindow.Length())
	}

	vec := ptcWindow.Get(int(index))
	result := make([]uint64, vec.Length())
	for i := 0; i < vec.Length(); i++ {
		result[i] = vec.Get(i)
	}
	return result, nil
}

// ComputePTC computes the Payload Timeliness Committee for a given slot from scratch.
// This is used internally by ProcessPtcWindow and InitializePtcWindow to populate the window.
func (b *CachingBeaconState) ComputePTC(slot uint64) ([]uint64, error) {
	epoch := GetEpochAtSlot(b.BeaconConfig(), slot)
	beaconConfig := b.BeaconConfig()
	mixPosition := (epoch + beaconConfig.EpochsPerHistoricalVector - beaconConfig.MinSeedLookahead - 1) %
		beaconConfig.EpochsPerHistoricalVector
	mix := b.GetRandaoMix(int(mixPosition))
	baseSeed := shuffling.GetSeed(mix, epoch, b.BeaconConfig().DomainPtcAttester)

	// seed = hash(get_seed(state, epoch, DOMAIN_PTC_ATTESTER) + uint_to_bytes(slot))
	slotBytes := make([]byte, 8)
	binary.LittleEndian.PutUint64(slotBytes, slot)
	seedInput := make([]byte, 0, len(baseSeed)+len(slotBytes))
	seedInput = append(seedInput, baseSeed[:]...)
	seedInput = append(seedInput, slotBytes...)
	seed := crypto.Sha256(seedInput)

	// Concatenate all committees for this slot in order
	indices := []uint32{}
	committeesPerSlot := b.CommitteeCount(epoch)
	for i := range committeesPerSlot {
		committee, err := b.GetBeaconCommitee(slot, i)
		if err != nil {
			return nil, err
		}
		indices = append(indices, committee...)
	}

	// compute_balance_weighted_selection with shuffle_indices=false
	ptcIndices, err := shuffling.ComputeBalanceWeightedSelection(
		b.BeaconState,
		indices,
		seed,
		b.BeaconConfig().PtcSize,
		false,
	)
	if err != nil {
		return nil, err
	}

	return ptcIndices, nil
}

// ComputeAggregationCommittees returns the aggregators of each beacon committee at slot, in committee order.
func (b *CachingBeaconState) ComputeAggregationCommittees(slot uint64) (*solid.AggregationCommittees, error) {
	cfg := b.BeaconConfig()
	epoch := GetEpochAtSlot(cfg, slot)
	mixPosition := (epoch + cfg.EpochsPerHistoricalVector - cfg.MinSeedLookahead - 1) % cfg.EpochsPerHistoricalVector
	epochSeed := shuffling.GetSeed(b.GetRandaoMix(int(mixPosition)), epoch, cfg.DomainSelectionProof)
	committees := make([][]uint64, b.CommitteeCount(epoch))
	for index := range committees {
		var err error
		if committees[index], err = b.computeAggregationCommittee(epochSeed, slot, uint64(index)); err != nil {
			return nil, err
		}
	}
	return &solid.AggregationCommittees{Committees: committees}, nil
}

// computeAggregationCommittee samples AggregatorsPerCommittee distinct members of a beacon committee by
// effective balance.
func (b *CachingBeaconState) computeAggregationCommittee(epochSeed common.Hash, slot, index uint64) ([]uint64, error) {
	seedInput := binary.LittleEndian.AppendUint64(epochSeed[:], slot)
	seedInput = binary.LittleEndian.AppendUint64(seedInput, index)
	seed := crypto.Sha256(seedInput)

	committee, err := b.GetBeaconCommitee(slot, index)
	if err != nil {
		return nil, err
	}
	candidates := slices.Clone(committee)
	aggregators := make([]uint64, 0, clparams.AggregatorsPerCommittee)
	for len(aggregators) < clparams.AggregatorsPerCommittee && len(candidates) > 0 {
		roundSeed := crypto.Sha256(binary.LittleEndian.AppendUint64(seed[:], uint64(len(aggregators))))
		selected, err := shuffling.ComputeBalanceWeightedSelection(b.BeaconState, candidates, roundSeed, 1, false)
		if err != nil {
			return nil, err
		}
		aggregators = append(aggregators, selected[0])
		candidates = slices.DeleteFunc(candidates, func(c uint32) bool { return uint64(c) == selected[0] })
	}
	return aggregators, nil
}

// InitializePtcWindow populates the ptc_window for a fork upgrade to Gloas.
// The first SLOTS_PER_EPOCH entries (previous epoch) are zero vectors.
// The remaining (1 + MIN_SEED_LOOKAHEAD) epochs are filled via ComputePTC.
func (b *CachingBeaconState) InitializePtcWindow() error {
	cfg := b.BeaconConfig()
	slotsPerEpoch := cfg.SlotsPerEpoch
	totalSlots := (2 + cfg.MinSeedLookahead) * slotsPerEpoch

	ptcWindow := solid.NewUint64VectorOfVectors(int(totalSlots), int(cfg.PtcSize))

	// First SLOTS_PER_EPOCH entries (previous epoch) remain as zero vectors (already initialized).

	// Fill current epoch and lookahead epochs: (1 + MIN_SEED_LOOKAHEAD) epochs.
	currentEpoch := b.Slot() / slotsPerEpoch
	for epochOffset := uint64(0); epochOffset < 1+cfg.MinSeedLookahead; epochOffset++ {
		epoch := currentEpoch + epochOffset
		epochStartSlot := epoch * slotsPerEpoch
		for i := range slotsPerEpoch {
			slot := epochStartSlot + i
			ptc, err := b.ComputePTC(slot)
			if err != nil {
				return fmt.Errorf("InitializePtcWindow: failed to compute PTC for slot %d: %w", slot, err)
			}
			vec := solid.NewUint64VectorSSZ(int(cfg.PtcSize))
			for j, idx := range ptc {
				vec.Set(j, idx)
			}
			// Window index: previous epoch takes [0, slotsPerEpoch), so current epoch starts at slotsPerEpoch
			windowIndex := (epochOffset+1)*slotsPerEpoch + i
			ptcWindow.Set(int(windowIndex), vec)
		}
	}

	b.SetPtcWindow(ptcWindow)
	return nil
}

func (b *CachingBeaconState) GetIndexedPayloadAttestation(payloadAttestation *cltypes.PayloadAttestation) (*cltypes.IndexedPayloadAttestation, error) {
	slot := payloadAttestation.Data.Slot
	ptc, err := b.GetPTC(slot)
	if err != nil {
		return nil, err
	}
	bits := payloadAttestation.AggregationBits
	indices := []uint64{}
	for i, index := range ptc {
		if bits.GetBitAt(i) {
			indices = append(indices, index)
		}
	}
	slices.Sort(indices)

	return &cltypes.IndexedPayloadAttestation{
		AttestingIndices: solid.NewRawUint64List(int(b.BeaconConfig().PtcSize), indices),
		Data:             payloadAttestation.Data,
		Signature:        payloadAttestation.Signature,
	}, nil
}

// GetBuilderPaymentQuorumThreshold calculates the quorum threshold for builder payments.
func (b *CachingBeaconState) GetBuilderPaymentQuorumThreshold() uint64 {
	perSlotBalance := b.GetTotalActiveBalance() / b.BeaconConfig().SlotsPerEpoch
	quorum := perSlotBalance * clparams.BuilderPaymentThresholdNumerator
	return quorum / clparams.BuilderPaymentThresholdDenominator
}
