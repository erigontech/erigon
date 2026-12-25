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
	"errors"
	"fmt"
	"time"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/monitor"
	"github.com/erigontech/erigon/cl/monitor/shuffling_metrics"
	corestate "github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/shuffling"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/fork"
)

// We only keep in memory a fraction of the beacon state when it comes to checkpoint.
type checkpointState struct {
	beaconConfig *clparams.BeaconChainConfig
	shuffledSet  []uint32 // shuffled set of active validators
	// validator data
	balances []uint64
	// bitlists of active indexes and slashed indexes
	actives  []byte
	slasheds []byte
	// core validators for Izar fork choice; nil before Izar (uses actives).
	forkChoiceVoters []byte

	publicKeysRegistry public_keys_registry.PublicKeyRegistry

	validatorSetSize int
	// fork data
	genesisValidatorsRoot  common.Hash
	fork                   *cltypes.Fork
	unslashedActiveBalance uint64
	epoch                  uint64
	checkpoint             solid.Checkpoint
}

func writeToBitset(bitset []byte, i int, value bool) {
	bitIndex := i % 8
	sliceIndex := i / 8
	if value {
		bitset[sliceIndex] = ((1 << bitIndex) | bitset[sliceIndex])
	} else {
		bitset[sliceIndex] &= ^(1 << uint(bitIndex))
	}
}

func readFromBitset(bitset []byte, i int) bool {
	bitIndex := i % 8
	sliceIndex := i / 8
	return (bitset[sliceIndex] & (1 << uint(bitIndex))) > 0
}

func newCheckpointState(beaconConfig *clparams.BeaconChainConfig, publicKeysRegistry public_keys_registry.PublicKeyRegistry, validators *solid.ValidatorSet, randaoMixes solid.HashVectorSSZ,
	genesisValidatorsRoot common.Hash, fork *cltypes.Fork, unslashedActiveBalance, epoch uint64, checkpoint solid.Checkpoint, shuffledSet []uint32,
) *checkpointState {
	balances := make([]uint64, validators.Length())

	bitsetSize := (validators.Length() + 7) / 8
	actives := make([]byte, bitsetSize)
	slasheds := make([]byte, bitsetSize)
	for i, validator := range validators.All(0, validators.Length()) {
		balances[i] = validator.EffectiveBalance()
		writeToBitset(actives, i, validator.Active(epoch))
		writeToBitset(slasheds, i, validator.Slashed())
	}

	// bitsets size
	c := &checkpointState{
		beaconConfig:           beaconConfig,
		balances:               balances,
		genesisValidatorsRoot:  genesisValidatorsRoot,
		fork:                   fork,
		unslashedActiveBalance: unslashedActiveBalance,
		slasheds:               slasheds,
		actives:                actives,
		validatorSetSize:       validators.Length(),
		checkpoint:             checkpoint,
		epoch:                  epoch,
		publicKeysRegistry:     publicKeysRegistry,
	}
	if shuffledSet == nil || len(shuffledSet) != utils.BitsOnCount(actives) {
		mixPosition := (epoch + beaconConfig.EpochsPerHistoricalVector - beaconConfig.MinSeedLookahead - 1) %
			beaconConfig.EpochsPerHistoricalVector
		mix := randaoMixes.Get(int(mixPosition))
		activeIndicies := c.getActiveIndicies()
		start := time.Now()
		shuffledSet = shuffling.ComputeShuffledIndicies(c.beaconConfig, mix, activeIndicies, activeIndicies, epoch*beaconConfig.SlotsPerEpoch)
		shuffling_metrics.ObserveComputeShuffledIndiciesTime(start)
	}
	c.shuffledSet = shuffledSet
	monitor.ObserveActiveValidatorsCount(len(shuffledSet))
	return c
}

// getAttestingIndicies retrieves the beacon committee.
func (c *checkpointState) getAttestingIndicies(attestation *solid.Attestation, aggregationBits []byte) ([]uint64, error) {
	slot := attestation.Data.Slot
	epoch := c.epochAtSlot(slot)
	committeesPerSlot := c.committeeCount(uint64(len(c.shuffledSet)))
	committeeIndices := []uint64{attestation.Data.CommitteeIndex}
	if c.beaconConfig.GetCurrentStateVersion(epoch).AfterOrEqual(clparams.ElectraVersion) {
		electraCommitteeIndices := attestation.CommitteeBits.GetOnIndices()
		if len(electraCommitteeIndices) == 0 {
			return nil, errors.New("getAttestingIndicies: no committee bits set")
		}
		committeeIndices = committeeIndices[:0]
		for _, committeeIndex := range electraCommitteeIndices {
			committeeIndices = append(committeeIndices, uint64(committeeIndex))
		}
	}

	aggregationBitsLen := utils.GetBitlistLength(aggregationBits)
	committeeOffset := 0
	attestingIndices := []uint64{}
	for _, committeeIndex := range committeeIndices {
		if committeeIndex >= committeesPerSlot {
			return nil, fmt.Errorf("getAttestingIndicies: committee index %d is out of bounds for %d committees", committeeIndex, committeesPerSlot)
		}
		committee, _ := c.beaconCommittee(slot, committeeIndex)
		if committeeOffset+len(committee) > aggregationBitsLen {
			return nil, fmt.Errorf("getAttestingIndicies: aggregation bits are too short, committeeOffset: %d, aggrBitsLen: %d, committeeSize: %d",
				committeeOffset, aggregationBitsLen, len(committee))
		}
		for i, member := range committee {
			bitPosition := committeeOffset + i
			if aggregationBits[bitPosition/8]&(1<<uint(bitPosition%8)) > 0 {
				attestingIndices = append(attestingIndices, uint64(member))
			}
		}
		committeeOffset += len(committee)
	}
	return attestingIndices, nil
}

func (c *checkpointState) beaconCommittee(slot, committeeIndex uint64) ([]uint32, uint64) {
	validatorCount := uint64(len(c.shuffledSet))
	committeesPerSlot := c.committeeCount(validatorCount)
	if committeeIndex >= committeesPerSlot {
		return nil, committeesPerSlot
	}
	committeeCount := committeesPerSlot * c.beaconConfig.SlotsPerEpoch
	index := (slot%c.beaconConfig.SlotsPerEpoch)*committeesPerSlot + committeeIndex
	start := (validatorCount * index) / committeeCount
	end := (validatorCount * (index + 1)) / committeeCount
	return c.shuffledSet[start:end:end], committeesPerSlot
}

func (c *checkpointState) isForkChoiceVoter(index int) bool {
	if c.forkChoiceVoters != nil {
		return readFromBitset(c.forkChoiceVoters, index)
	}
	return readFromBitset(c.actives, index)
}

func newIzarCheckpointState(baseState *corestate.CachingBeaconState, epoch uint64, checkpoint solid.Checkpoint) (*checkpointState, error) {
	cfg := baseState.BeaconConfig()
	set, err := corestate.GetAttestingSet(baseState, epoch)
	if err != nil {
		return nil, err
	}
	validatorCount := baseState.ValidatorLength()
	corestate.CheckValidatorCountFitsUint32(validatorCount)
	bitsetSize := (validatorCount + 7) / 8
	actives := make([]byte, bitsetSize)
	forkChoiceVoters := make([]byte, bitsetSize)
	slasheds := make([]byte, bitsetSize)
	balances := make([]uint64, validatorCount)

	var unslashedCoreBalance uint64
	for i := range set.Core.Length() {
		idx := int(set.Core.Get(i))
		validator, err := baseState.ValidatorForValidatorIndex(idx)
		if err != nil {
			return nil, err
		}
		eb := validator.EffectiveBalance()
		slashed := validator.Slashed()
		balances[idx] = eb
		writeToBitset(actives, idx, true)
		writeToBitset(forkChoiceVoters, idx, true)
		writeToBitset(slasheds, idx, slashed)
		if !slashed {
			unslashedCoreBalance += eb
		}
	}
	for i := range set.Orbit.Length() {
		writeToBitset(actives, int(set.Orbit.Get(i)), true)
	}
	unslashedCoreBalance = max(cfg.EffectiveBalanceIncrement, unslashedCoreBalance)

	c := &checkpointState{
		beaconConfig:           cfg,
		balances:               balances,
		genesisValidatorsRoot:  baseState.GenesisValidatorsRoot(),
		fork:                   baseState.Fork(),
		unslashedActiveBalance: unslashedCoreBalance,
		slasheds:               slasheds,
		actives:                actives,
		forkChoiceVoters:       forkChoiceVoters,
		validatorSetSize:       validatorCount,
		checkpoint:             checkpoint,
		epoch:                  epoch,
	}
	activeIndices := baseState.GetActiveValidatorsIndices(epoch)
	mixPosition := (epoch + cfg.EpochsPerHistoricalVector - cfg.MinSeedLookahead - 1) %
		cfg.EpochsPerHistoricalVector
	mix := baseState.RandaoMixes().Get(int(mixPosition))
	start := time.Now()
	c.shuffledSet = shuffling.ComputeShuffledIndicies(cfg, mix, activeIndices, activeIndices, epoch*cfg.SlotsPerEpoch)
	shuffling_metrics.ObserveComputeShuffledIndiciesTime(start)
	monitor.ObserveActiveValidatorsCount(len(c.shuffledSet))
	return c, nil
}

func (c *checkpointState) getActiveIndicies() (activeIndicies []uint32) {
	corestate.CheckValidatorCountFitsUint32(c.validatorSetSize)
	activeIndicies = make([]uint32, 0, utils.BitsOnCount(c.actives))
	for i := 0; i < c.validatorSetSize; i++ {
		if !readFromBitset(c.actives, i) {
			continue
		}
		activeIndicies = append(activeIndicies, uint32(i))
	}
	return activeIndicies
}

// committeeCount retrieves the number of beacon committees per slot.
func (c *checkpointState) committeeCount(lenIndicies uint64) uint64 {
	return max(min(c.beaconConfig.MaxCommitteesPerSlot, lenIndicies/c.beaconConfig.SlotsPerEpoch/c.beaconConfig.TargetCommitteeSize), 1)
}

func (c *checkpointState) getDomain(domainType [4]byte, epoch uint64) ([]byte, error) {
	if epoch < c.fork.Epoch {
		return fork.ComputeDomain(domainType[:], c.fork.PreviousVersion, c.genesisValidatorsRoot)
	}
	return fork.ComputeDomain(domainType[:], c.fork.CurrentVersion, c.genesisValidatorsRoot)
}

// isValidIndexedAttestation verifies indexed attestation
func (c *checkpointState) isValidIndexedAttestation(att *cltypes.IndexedAttestation) (bool, error) {
	inds := att.AttestingIndices
	version := c.beaconConfig.GetCurrentStateVersion(att.Data.Target.Epoch)
	if err := corestate.ValidateIndexedAttestationIndices(c.beaconConfig, version, inds); err != nil {
		return false, err
	}

	domain, err := c.getDomain(c.beaconConfig.DomainBeaconAttester, att.Data.Target.Epoch)
	if err != nil {
		return false, fmt.Errorf("unable to get the domain: %w", err)
	}

	signingRoot, err := fork.ComputeSigningRoot(att.Data, domain)
	if err != nil {
		return false, fmt.Errorf("unable to get signing root: %w", err)
	}

	valid, err := c.publicKeysRegistry.VerifyAggregateSignature(c.checkpoint, inds, signingRoot[:], att.Signature)
	if err != nil {
		return false, fmt.Errorf("error while validating signature: %w", err)
	}
	if !valid {
		return false, errors.New("invalid aggregate signature")
	}
	return true, nil
}

func (c *checkpointState) epochAtSlot(slot uint64) uint64 {
	return slot / c.beaconConfig.SlotsPerEpoch
}
