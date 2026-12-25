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

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/phase1/core/state/shuffling"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

const (
	shuffledSetsCacheSize     = 5
	activeValidatorsCacheSize = 5
)

type HashFunc func([]byte) ([32]byte, error)

// CachingBeaconState is a cached wrapper around a raw CachingBeaconState provider
type shuffledSetCacheKey struct {
	seed       common.Hash
	indicesKey common.Hash
	izar       bool
}

type CachingBeaconState struct {
	// embedded BeaconState
	*raw.BeaconState

	// Internals
	publicKeyIndices pubkeyIndex
	// Caches
	activeValidatorsCache *lru.Cache[uint64, []uint32]
	shuffledSetsCache     *lru.Cache[shuffledSetCacheKey, []uint32]

	totalActiveBalanceCache     *uint64
	totalActiveBalanceRootCache uint64
	totalActiveStakeCache       *uint64
	totalActiveStakeRootCache   uint64
	proposerIndex               *uint64
	previousStateRoot           common.Hash
}

func New(cfg *clparams.BeaconChainConfig) *CachingBeaconState {
	state := &CachingBeaconState{
		BeaconState: raw.New(cfg),
	}
	// An empty, default-version state cannot fail to initialize: the caches have
	// constant positive sizes and there are no validators to walk.
	if err := state.InitBeaconState(); err != nil {
		panic(err)
	}
	return state
}

// BlockRoot overrides raw.BeaconState.BlockRoot to use previousStateRoot
// (set by TransitionState after VerifyTransition) when latestBlockHeader.Root
// is still zero. In GLOAS, the execution payload envelope has not yet been
// processed at the point AddChainSegment checks this, so the raw fallback to
// HashSSZ() can return a diverged value. previousStateRoot is the
// authoritative state root confirmed by TransitionState.
func (b *CachingBeaconState) BlockRoot() ([32]byte, error) {
	hdr := b.LatestBlockHeader()
	root := hdr.Root
	if root == (common.Hash{}) && b.previousStateRoot != (common.Hash{}) {
		root = b.previousStateRoot
	}
	if root == (common.Hash{}) {
		var err error
		root, err = b.HashSSZ()
		if err != nil {
			return [32]byte{}, err
		}
	}
	return (&cltypes.BeaconBlockHeader{
		Slot:          hdr.Slot,
		ProposerIndex: hdr.ProposerIndex,
		BodyRoot:      hdr.BodyRoot,
		ParentRoot:    hdr.ParentRoot,
		Root:          root,
	}).HashSSZ()
}

func (b *CachingBeaconState) SetPreviousStateRoot(root common.Hash) {
	b.previousStateRoot = root
}

func (b *CachingBeaconState) _updateProposerIndex() (err error) {
	epoch := Epoch(b)

	hash := sha256.New()
	beaconConfig := b.BeaconConfig()
	mixPosition := (epoch + beaconConfig.EpochsPerHistoricalVector - beaconConfig.MinSeedLookahead - 1) %
		beaconConfig.EpochsPerHistoricalVector
	// Input for the seed hash.
	mix := b.GetRandaoMix(int(mixPosition))
	input := shuffling.GetSeed(mix, epoch, b.BeaconConfig().DomainBeaconProposer)
	slotByteArray := make([]byte, 8)
	binary.LittleEndian.PutUint64(slotByteArray, b.Slot())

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
	b.proposerIndex = new(uint64)
	*b.proposerIndex, err = shuffling.ComputeProposerIndex(b.BeaconState, indices, seedArray)
	return
}

// _initializeValidatorsPhase0 initializes the validators matching flags based on previous/current attestations
func (b *CachingBeaconState) _initializeValidatorsPhase0() error {
	// Previous Pending attestations
	if b.Slot() == 0 {
		return nil
	}

	previousEpochRoot, err := GetBlockRoot(b, PreviousEpoch(b))
	if err != nil {
		return err
	}

	if err := solid.RangeErr[*solid.PendingAttestation](b.PreviousEpochAttestations(), func(i1 int, pa *solid.PendingAttestation, _ int) error {
		attestationData := pa.Data
		slotRoot, err := b.GetBlockRootAtSlot(attestationData.Slot)
		if err != nil {
			return err
		}
		attestation := &solid.Attestation{
			AggregationBits: pa.AggregationBits,
			Data:            attestationData,
		}
		indicies, err := b.GetAttestingIndicies(attestation, false)
		if err != nil {
			return err
		}
		for _, index := range indicies {
			previousMinAttestationDelay, err := b.ValidatorMinPreviousInclusionDelayAttestation(int(index))
			if err != nil {
				return err
			}
			if previousMinAttestationDelay == nil || previousMinAttestationDelay.InclusionDelay > pa.InclusionDelay {
				if err := b.SetValidatorMinPreviousInclusionDelayAttestation(int(index), pa); err != nil {
					return err
				}
			}
			if err := b.SetValidatorIsPreviousMatchingSourceAttester(int(index), true); err != nil {
				return err
			}
			if attestationData.Target.Root != previousEpochRoot {
				continue
			}
			if err := b.SetValidatorIsPreviousMatchingTargetAttester(int(index), true); err != nil {
				return err
			}
			if attestationData.BeaconBlockRoot == slotRoot {
				if err := b.SetValidatorIsPreviousMatchingHeadAttester(int(index), true); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		return err
	}
	// Current Pending attestations
	if b.CurrentEpochAttestationsLength() == 0 {
		return nil
	}
	currentEpochRoot, err := GetBlockRoot(b, Epoch(b))
	if err != nil {
		return err
	}
	return solid.RangeErr[*solid.PendingAttestation](b.CurrentEpochAttestations(), func(i1 int, pa *solid.PendingAttestation, _ int) error {
		attestationData := pa.Data
		slotRoot, err := b.GetBlockRootAtSlot(attestationData.Slot)
		if err != nil {
			return err
		}
		attestation := &solid.Attestation{
			AggregationBits: pa.AggregationBits,
			Data:            attestationData,
		}
		indicies, err := b.GetAttestingIndicies(attestation, false)
		if err != nil {
			return err
		}
		for _, index := range indicies {
			currentMinAttestationDelay, err := b.ValidatorMinCurrentInclusionDelayAttestation(int(index))
			if err != nil {
				return err
			}
			if currentMinAttestationDelay == nil || currentMinAttestationDelay.InclusionDelay > pa.InclusionDelay {
				if err := b.SetValidatorMinCurrentInclusionDelayAttestation(int(index), pa); err != nil {
					return err
				}
			}
			if err := b.SetValidatorIsCurrentMatchingSourceAttester(int(index), true); err != nil {
				return err
			}
			if attestationData.Target.Root == currentEpochRoot {
				if err := b.SetValidatorIsCurrentMatchingTargetAttester(int(index), true); err != nil {
					return err
				}
			}
			if attestationData.BeaconBlockRoot == slotRoot {
				if err := b.SetValidatorIsCurrentMatchingHeadAttester(int(index), true); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (b *CachingBeaconState) _refreshActiveBalancesIfNeeded() {
	if b.totalActiveBalanceCache != nil && *b.totalActiveBalanceCache != 0 {
		return
	}
	if b.Version() >= clparams.IzarVersion {
		total, err := GetTotalBalance(b, b.GetActiveValidatorsIndices(Epoch(b)))
		if err != nil {
			total = b.BeaconConfig().EffectiveBalanceIncrement
		}
		b.setTotalActiveBalance(total)
		return
	}
	epoch := Epoch(b)
	var total uint64
	for _, validator := range b.ValidatorSet().All(0, b.ValidatorSet().Length()) {
		if validator.Active(epoch) {
			total += validator.EffectiveBalance()
		}
	}
	b.setTotalActiveBalance(total)
}

func (b *CachingBeaconState) _refreshActiveStakeIfNeeded() {
	if b.Version() < clparams.IzarVersion {
		b._refreshActiveBalancesIfNeeded()
		return
	}
	if b.totalActiveStakeCache != nil && *b.totalActiveStakeCache != 0 {
		return
	}
	total := GetTotalActiveStake(b)
	b.totalActiveStakeCache = &total
	b.totalActiveStakeRootCache = utils.IntegerSquareRoot(total)
}

func (b *CachingBeaconState) activeStakeRoot() uint64 {
	if b.Version() >= clparams.IzarVersion {
		b._refreshActiveStakeIfNeeded()
		return b.totalActiveStakeRootCache
	}
	b._refreshActiveBalancesIfNeeded()
	return b.totalActiveBalanceRootCache
}

func (b *CachingBeaconState) setTotalActiveBalance(total uint64) {
	total = max(b.BeaconConfig().EffectiveBalanceIncrement, total)
	b.totalActiveBalanceCache = &total
	if b.Version() < clparams.IzarVersion {
		b.totalActiveBalanceRootCache = utils.IntegerSquareRoot(total)
	}
}

func (b *CachingBeaconState) initCaches() error {
	var err error
	if b.activeValidatorsCache, err = lru.New[uint64, []uint32]("beacon_active_validators_cache", activeValidatorsCacheSize); err != nil {
		return err
	}
	if b.shuffledSetsCache, err = lru.New[shuffledSetCacheKey, []uint32]("beacon_shuffled_sets_cache", shuffledSetsCacheSize); err != nil {
		return err
	}

	return nil
}

func (b *CachingBeaconState) InitBeaconState() error {
	b.rebuildPubkeyIndex()
	return b.reinitCaches(nil)
}

// InitBeaconStateSharing is InitBeaconState for a state that was decoded with the raw decode.
// view calls its callback with a reference state that stays unchanged while the callback runs,
// or does not call it. The state then shares the reference's registry chunks and pubkey index
// where they match, and returns the number of shared chunks.
func (b *CachingBeaconState) InitBeaconStateSharing(view func(func(ref *CachingBeaconState))) (int, error) {
	var (
		snapshot = solid.NewValidatorSet(0)
		refBase  *pubkeyIndexBase
		refLimit int
	)
	// The view may hold a lock the caller's writers wait on, so it only snapshots; snapshots are immutable.
	view(func(ref *CachingBeaconState) {
		snapshot = ref.ValidatorSet().SharingSnapshot()
		refBase, refLimit = ref.publicKeyIndices.base, ref.publicKeyIndices.limit
	})
	decodedStateSize.Observe(float64(b.EncodingSizeSSZ()))
	validators := b.ValidatorSet()
	shared := validators.ShareChunks(snapshot)
	limit := min(validators.Length(), refLimit)
	if validators.SamePubkeys(snapshot, limit) {
		b.publicKeyIndices = pubkeyIndexFromBase(pubkeyIndex{base: refBase, limit: limit}, validators)
	} else {
		b.rebuildPubkeyIndex()
	}
	return shared, b.reinitCaches(nil)
}

func (b *CachingBeaconState) rebuildPubkeyIndex() {
	b.publicKeyIndices = newPubkeyIndex(b.ValidatorSet())
}

func (b *CachingBeaconState) reinitCaches(totalActiveBalance *uint64) error {
	b.totalActiveStakeCache = nil
	b.totalActiveStakeRootCache = 0
	if totalActiveBalance == nil {
		b.totalActiveBalanceCache = nil
		b._refreshActiveBalancesIfNeeded()
	} else {
		b.setTotalActiveBalance(*totalActiveBalance)
	}
	b.previousStateRoot = common.Hash{}
	if err := b.initCaches(); err != nil {
		return err
	}
	if err := b._updateProposerIndex(); err != nil {
		return err
	}
	if b.Version() == clparams.Phase0Version {
		return b._initializeValidatorsPhase0()
	}

	return nil
}
