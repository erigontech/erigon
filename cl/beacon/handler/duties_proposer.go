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

package handler

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	shuffling2 "github.com/erigontech/erigon/cl/phase1/core/state/shuffling"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
	log "github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
)

const stallProposerDutiesCacheSize = 32

type stallDutiesKey struct {
	headRoot common.Hash
	epoch    uint64
}

type proposerDuties struct {
	Pubkey         common.Bytes48 `json:"pubkey"`
	ValidatorIndex uint64         `json:"validator_index,string"`
	Slot           uint64         `json:"slot,string"`
}

func (a *ApiHandler) getDutiesProposer(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	return a.getDutiesProposerForVersion(r, false)
}

func (a *ApiHandler) getDutiesProposerV2(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	return a.getDutiesProposerForVersion(r, true)
}

func (a *ApiHandler) getDutiesProposerForVersion(r *http.Request, v2 bool) (*beaconhttp.BeaconResponse, error) {
	if err := a.refuseLaggingHead(); err != nil {
		return nil, err
	}
	epoch, err := beaconhttp.EpochFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	if epochSlotOverflows(epoch, a.beaconChainCfg.SlotsPerEpoch) {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("epoch %d overflows slot computation", epoch))
	}
	if currentEpoch := a.ethClock.GetCurrentEpoch(); epoch > currentEpoch+1 {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("proposer duties: epoch %d is more than one epoch beyond clock epoch %d", epoch, currentEpoch))
	}

	expectedSlot := epoch * a.beaconChainCfg.SlotsPerEpoch
	isFinalized := expectedSlot <= a.forkchoiceStore.FinalizedSlot()
	lowestAvailableSlot := a.forkchoiceStore.LowestAvailableSlot()
	targetVersion := a.beaconChainCfg.GetCurrentStateVersion(epoch)
	var (
		dependentRoot  common.Hash
		recentRoot     common.Hash
		duties         []proposerDuties
		cacheKey       *stallDutiesKey
		optimistic     bool
		useHistory     bool
		stateToAdvance *state.CachingBeaconState
		advanceRoot    common.Hash
		advanceSlot    uint64
		headAdvance    bool
	)

	viewHead := func(copyState bool) error {
		return a.syncedData.ViewHeadStateWithIdentity(func(s *state.CachingBeaconState, headRoot common.Hash, headSlot uint64) error {
			stateEpoch := state.Epoch(s)
			beyondSeed := epoch > stateEpoch+a.beaconChainCfg.MinSeedLookahead+1
			if epoch > stateEpoch+maxEpochsLookaheadForDuties || (beyondSeed && !a.stallAdvanceAllowed(headRoot)) {
				return proposerDutiesUnavailable(epoch, stateEpoch)
			}
			useHistory = epoch < stateEpoch && (isFinalized || expectedSlot < lowestAvailableSlot)
			if useHistory {
				return nil
			}
			dependentRoot, err = a.getDependentRoot(s.GetBlockRootAtSlot, headRoot, headSlot, epoch, v2)
			if err != nil {
				return err
			}
			optimistic = !isFinalized && a.forkchoiceStore.IsRootOptimistic(headRoot)
			if beyondSeed && a.stallProposerDuties != nil {
				key := stallDutiesKey{headRoot: headRoot, epoch: epoch}
				if cached, ok := a.stallProposerDuties.Get(key); ok {
					duties = cached
					return nil
				}
				cacheKey = &key
			}
			duties = make([]proposerDuties, a.beaconChainCfg.SlotsPerEpoch)
			if epoch < stateEpoch {
				recentRoot, err = s.GetBlockRootAtSlot(expectedSlot + a.beaconChainCfg.SlotsPerEpoch - 1)
				if err != nil {
					return err
				}
				if recentRoot == (common.Hash{}) {
					return fmt.Errorf("canonical block root not found for epoch %d", epoch)
				}
				return nil
			}
			advanceEpoch := a.proposerAdvanceEpoch(stateEpoch, epoch)
			if !copyState && advanceEpoch == stateEpoch+1 && a.proposerAdvanceNeeded(s.Version(), targetVersion, stateEpoch, epoch) &&
				a.beaconChainCfg.GetCurrentStateVersion(advanceEpoch) >= clparams.FuluVersion {
				headAdvance, advanceRoot, advanceSlot = true, headRoot, advanceEpoch*a.beaconChainCfg.SlotsPerEpoch
				return nil
			}
			stateToAdvance, err = a.prepareProposerDutiesForTarget(duties, s, targetVersion, epoch, expectedSlot)
			return err
		})
	}

	if err := viewHead(false); err != nil {
		return nil, err
	}
	if headAdvance {
		precomputed, err := a.forkchoiceStore.ViewNextEpochState(advanceRoot, advanceSlot, func(s *state.CachingBeaconState) error {
			return fillProposerDutiesFromState(duties, s, epoch, expectedSlot)
		})
		if err != nil {
			return nil, err
		}
		if !precomputed {
			if err := viewHead(true); err != nil {
				return nil, err
			}
		}
	}

	if useHistory {
		tx, err := a.indiciesDB.BeginRo(r.Context())
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		var view *snapshotsync.CaplinStateView
		if a.caplinStateSnapshots != nil {
			view = a.caplinStateSnapshots.View()
			defer view.Close()
		}
		stateGetter := state_accessors.GetValFnTxAndSnapshot(tx, view)

		dependentRoot, err = a.getHistoricalDependentRoot(tx, stateGetter, epoch, v2)
		if err != nil {
			return nil, err
		}
		duties, err = a.getHistoricalProposerDuties(r.Context(), tx, stateGetter, epoch, expectedSlot)
		if err != nil {
			return nil, err
		}
		return newBeaconResponse(duties).WithFinalized(isFinalized).WithVersion(targetVersion).With("dependent_root", dependentRoot), nil
	}

	if recentRoot != (common.Hash{}) {
		if err := a.forkchoiceStore.ViewStateAtBlockRoot(recentRoot, func(s *state.CachingBeaconState) error {
			stateToAdvance, err = a.prepareProposerDutiesForTarget(duties, s, targetVersion, epoch, expectedSlot)
			return err
		}); err != nil {
			return nil, err
		}
	}

	if stateToAdvance != nil {
		stateEpoch := state.Epoch(stateToAdvance)
		stateVersion := stateToAdvance.Version()
		advanceEpoch := a.proposerAdvanceEpoch(stateEpoch, epoch)
		advanceSlot := advanceEpoch * a.beaconChainCfg.SlotsPerEpoch
		if err := transition.DefaultMachine.ProcessSlots(stateToAdvance, advanceSlot); err != nil {
			log.Warn("getDutiesProposer: failed to advance state", "epoch", epoch, "stateEpoch", stateEpoch, "stateVersion", stateVersion, "targetVersion", targetVersion, "err", err)
			if errors.Is(err, state.ErrNoActiveValidators) || errors.Is(err, shuffling2.ErrNoUnslashedProposers) {
				return nil, proposerDutiesUnavailable(epoch, stateEpoch)
			}
			return nil, err
		}
		if err := fillProposerDutiesFromState(duties, stateToAdvance, epoch, expectedSlot); err != nil {
			return nil, err
		}
		if cacheKey != nil {
			a.stallProposerDuties.Add(*cacheKey, duties)
		}
	}

	return newBeaconResponse(duties).
		WithFinalized(isFinalized).
		WithOptimistic(optimistic).
		WithVersion(targetVersion).
		With("dependent_root", dependentRoot), nil
}

func proposerDutiesUnavailable(epoch, stateEpoch uint64) error {
	return beaconhttp.NewEndpointError(http.StatusServiceUnavailable, fmt.Errorf("proposer duties for epoch %d are not available while the head is in epoch %d", epoch, stateEpoch))
}

// stallAdvanceAllowed reports whether duties may be served past the head epoch because the chain
// stalled at headRoot. The stall signal is read before the selected head, so a head selected meanwhile
// closes the gate.
func (a *ApiHandler) stallAdvanceAllowed(headRoot common.Hash) bool {
	if !a.forkchoiceStore.StallObserved(a.ethClock.GetCurrentSlot()) {
		return false
	}
	selectedRoot, _, ok := a.syncedData.SelectedHead()
	return ok && selectedRoot == headRoot
}

func (a *ApiHandler) prepareProposerDutiesForTarget(duties []proposerDuties, s *state.CachingBeaconState, targetVersion clparams.StateVersion, epoch, expectedSlot uint64) (*state.CachingBeaconState, error) {
	stateEpoch := state.Epoch(s)
	sVersion := s.Version()
	if targetVersion.Before(sVersion) {
		versionedState, err := a.copyHeadStateForDuties(s)
		if err != nil {
			return nil, err
		}
		versionedState.SetVersion(targetVersion)
		s = versionedState
	}

	if a.proposerAdvanceNeeded(sVersion, targetVersion, stateEpoch, epoch) {
		return a.copyHeadStateForDuties(s)
	}
	return nil, fillProposerDutiesFromState(duties, s, epoch, expectedSlot)
}

// proposerAdvanceNeeded reports whether a state of sVersion at stateEpoch must be advanced before the duties of epoch can be read.
func (a *ApiHandler) proposerAdvanceNeeded(sVersion, targetVersion clparams.StateVersion, stateEpoch, epoch uint64) bool {
	if targetVersion.After(sVersion) {
		return true
	}
	if targetVersion >= clparams.FuluVersion {
		return epoch > stateEpoch+a.beaconChainCfg.MinSeedLookahead
	}
	return stateEpoch < epoch
}

// proposerAdvanceEpoch returns the first epoch after stateEpoch whose Fulu proposer lookahead covers epoch, else epoch.
func (a *ApiHandler) proposerAdvanceEpoch(stateEpoch, epoch uint64) uint64 {
	lookaheadEpoch := max(stateEpoch+1, epoch-min(epoch, a.beaconChainCfg.MinSeedLookahead))
	if lookaheadEpoch < epoch && a.beaconChainCfg.GetCurrentStateVersion(lookaheadEpoch) >= clparams.FuluVersion {
		return lookaheadEpoch
	}
	return epoch
}

// copyHeadStateForDuties copies a state using the handler's config to pick up fork schedule changes.
func (a *ApiHandler) copyHeadStateForDuties(s *state.CachingBeaconState) (*state.CachingBeaconState, error) {
	copied := state.New(a.beaconChainCfg)
	if err := s.CopyInto(copied); err != nil {
		return nil, err
	}
	return copied, nil
}

func fillProposerDutiesFromState(duties []proposerDuties, s *state.CachingBeaconState, epoch, expectedSlot uint64) error {
	if len(s.GetActiveValidatorsIndices(epoch)) == 0 {
		return beaconhttp.NewEndpointError(http.StatusServiceUnavailable, fmt.Errorf("no active validators in epoch %d", epoch))
	}
	if s.Version() >= clparams.FuluVersion {
		if _, ok := s.ProposerIndexFromLookahead(expectedSlot); !ok {
			return fmt.Errorf("proposer lookahead does not cover epoch %d", epoch)
		}
		return fillProposerDuties(duties, s.BeaconState, expectedSlot, func(i int) uint64 {
			proposerIndex, _ := s.ProposerIndexFromLookahead(expectedSlot + uint64(i))
			return proposerIndex
		})
	}
	proposerIndices, err := s.GetBeaconProposerIndices(epoch)
	if err != nil {
		return err
	}
	return fillProposerDuties(duties, s.BeaconState, expectedSlot, func(i int) uint64 { return proposerIndices[i] })
}

func fillProposerDuties(duties []proposerDuties, s *raw.BeaconState, expectedSlot uint64, proposerIndexAt func(int) uint64) error {
	for i := range duties {
		proposerIndex := proposerIndexAt(i)
		pk, err := s.ValidatorPublicKey(int(proposerIndex))
		if err != nil {
			return err
		}
		duties[i] = proposerDuties{
			Pubkey:         pk,
			ValidatorIndex: proposerIndex,
			Slot:           expectedSlot + uint64(i),
		}
	}
	return nil
}

func (a *ApiHandler) getHistoricalProposerDuties(ctx context.Context, tx kv.Tx, stateGetter state_accessors.GetValFn, epoch, expectedSlot uint64) ([]proposerDuties, error) {
	stageStateProgress, err := state_accessors.GetStateProcessingProgress(tx)
	if err != nil {
		return nil, err
	}
	if a.caplinStateSnapshots != nil {
		stageStateProgress = max(stageStateProgress, a.caplinStateSnapshots.BlocksAvailable())
	}
	if expectedSlot > stageStateProgress {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("proposer duties: epoch %d is not yet reconstructed", epoch))
	}

	if expectedSlot == a.beaconChainCfg.GenesisSlot {
		genesisState, err := a.stateReader.ReadHistoricalState(ctx, tx, expectedSlot)
		if err != nil {
			return nil, err
		}
		if genesisState == nil {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("state not found for slot %d", expectedSlot))
		}
		duties := make([]proposerDuties, a.beaconChainCfg.SlotsPerEpoch)
		if err := fillProposerDutiesFromState(duties, genesisState, epoch, expectedSlot); err != nil {
			return nil, err
		}
		return duties, nil
	}

	if a.beaconChainCfg.GetCurrentStateVersion(epoch) >= clparams.FuluVersion && epoch > a.beaconChainCfg.FuluForkEpoch {
		epochData, err := state_accessors.ReadEpochData(stateGetter, expectedSlot, a.beaconChainCfg)
		if err != nil {
			return nil, err
		}
		if epochData == nil {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("epoch data not found for slot %d", expectedSlot))
		}
		duties := make([]proposerDuties, a.beaconChainCfg.SlotsPerEpoch)
		for i := range duties {
			index := epochData.ProposerLookahead.Get(i)
			pubkey, err := a.syncedData.ValidatorPublicKeyByIndex(int(index))
			if err != nil {
				return nil, err
			}
			duties[i] = proposerDuties{Pubkey: pubkey, ValidatorIndex: index, Slot: expectedSlot + uint64(i)}
		}
		return duties, nil
	}

	validatorSet, err := a.stateReader.ReadValidatorsForHistoricalState(tx, stateGetter, expectedSlot)
	if err != nil {
		return nil, err
	}
	if validatorSet == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("validators not found for slot %d", expectedSlot))
	}
	duties := make([]proposerDuties, a.beaconChainCfg.SlotsPerEpoch)

	activeIndices := make([]uint64, 0, validatorSet.Length())
	validatorSet.Range(func(validatorIndex int, validator solid.ValidatorView, _ int) bool {
		if validator.Active(epoch) {
			activeIndices = append(activeIndices, uint64(validatorIndex))
		}
		return true
	})
	if len(activeIndices) == 0 {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("active validators not found for slot %d", expectedSlot))
	}

	mixPosition := (epoch + a.beaconChainCfg.EpochsPerHistoricalVector - a.beaconChainCfg.MinSeedLookahead - 1) %
		a.beaconChainCfg.EpochsPerHistoricalVector
	mix, err := a.stateReader.ReadRandaoMixBySlotAndIndex(stateGetter, expectedSlot, mixPosition)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, fmt.Errorf("could not read randao mix: %w", err))
	}
	if mix == (common.Hash{}) {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("mix not found for slot %d and index %d. maybe block was not backfilled or range was pruned", expectedSlot, mixPosition))
	}

	historicalState := raw.New(a.beaconChainCfg)
	historicalState.SetVersion(a.beaconChainCfg.GetCurrentStateVersion(epoch))
	if epoch == a.beaconChainCfg.FuluForkEpoch && historicalState.Version() >= clparams.FuluVersion {
		historicalState.SetVersion(clparams.FuluVersion)
	}
	historicalState.SetValidators(validatorSet)

	epochSeed := shuffling2.GetSeed(mix, epoch, a.beaconChainCfg.DomainBeaconProposer)
	seedArray := [32]byte{}
	copy(seedArray[:], epochSeed[:])
	proposerIndices, err := shuffling2.ComputeProposerIndices(historicalState, epoch, seedArray, activeIndices)
	if err != nil {
		return nil, err
	}

	if err := fillProposerDuties(duties, historicalState, expectedSlot, func(i int) uint64 { return proposerIndices[i] }); err != nil {
		return nil, err
	}
	return duties, nil
}
