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
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
)

const maxEpochsLookaheadForDuties = 32

func epochSlotOverflows(epoch, slotsPerEpoch uint64) bool {
	return slotsPerEpoch > 0 && epoch >= math.MaxUint64/slotsPerEpoch
}

type attesterDutyResponse struct {
	Pubkey                  validatorPubkey `json:"pubkey"`
	ValidatorIndex          uint64          `json:"validator_index,string"`
	CommitteeIndex          uint64          `json:"committee_index,string"`
	CommitteeLength         uint64          `json:"committee_length,string"`
	ValidatorCommitteeIndex uint64          `json:"validator_committee_index,string"`
	CommitteesAtSlot        uint64          `json:"committees_at_slot,string"`
	Slot                    uint64          `json:"slot,string"`
}

func computeDependentRootSlot(epoch, slotsPerEpoch uint64, usePreviousEpochRule bool) uint64 {
	switch {
	case epoch == 0:
		return 0
	case usePreviousEpochRule && epoch <= 1:
		return 0
	case usePreviousEpochRule:
		return (epoch-1)*slotsPerEpoch - 1
	default:
		return epoch*slotsPerEpoch - 1
	}
}

func (a *ApiHandler) getDependentRoot(getBlockRootAtSlot func(uint64) (common.Hash, error), headRoot common.Hash, headSlot, epoch uint64, usePreviousEpochRule bool) (common.Hash, error) {
	dependentRootSlot := computeDependentRootSlot(epoch, a.beaconChainCfg.SlotsPerEpoch, usePreviousEpochRule)
	if dependentRootSlot >= headSlot {
		return headRoot, nil
	}
	root, err := getBlockRootAtSlot(dependentRootSlot)
	if err != nil {
		return common.Hash{}, beaconhttp.NewEndpointError(http.StatusInternalServerError, fmt.Errorf("dependent root not found for epoch %d", epoch))
	}
	return root, nil
}

// historicalDutiesMissingDataStatus picks the status for data a historical duty
// query cannot produce: a retained datadir is inconsistent, a non-retained one
// simply lacks reconstruction.
func (a *ApiHandler) historicalDutiesMissingDataStatus() int {
	if !a.stateReader.StateHistoryEnabled() {
		return http.StatusBadRequest
	}
	return http.StatusInternalServerError
}

func (a *ApiHandler) historicalDutyRandaoError(err error) error {
	err = fmt.Errorf("could not read randao mix: %w", err)
	if errors.Is(err, historical_states_reader.ErrRandaoMixUnavailable) {
		return beaconhttp.NewEndpointError(a.historicalDutiesMissingDataStatus(), err)
	}
	return err
}

func (a *ApiHandler) getHistoricalDependentRoot(tx kv.Tx, stateGetter state_accessors.GetValFn, epoch uint64, usePreviousEpochRule bool) (common.Hash, error) {
	dependentRootSlot := computeDependentRootSlot(epoch, a.beaconChainCfg.SlotsPerEpoch, usePreviousEpochRule)
	if dependentRootSlot == 0 {
		rootBytes, err := stateGetter(kv.BlockRoot, base_encoding.Encode64ToBytes4(0))
		if err != nil {
			return common.Hash{}, err
		}
		if len(rootBytes) == 32 {
			return common.BytesToHash(rootBytes), nil
		}
		root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, 0)
		if err != nil {
			return common.Hash{}, err
		}
		if root == (common.Hash{}) {
			return common.Hash{}, beaconhttp.NewEndpointError(a.historicalDutiesMissingDataStatus(), errors.New("genesis block not found"))
		}
		return root, nil
	}

	dependentRootBytes, err := stateGetter(kv.BlockRoot, base_encoding.Encode64ToBytes4(dependentRootSlot))
	if err != nil {
		return common.Hash{}, err
	}
	if len(dependentRootBytes) == 32 {
		return common.BytesToHash(dependentRootBytes), nil
	}

	maxIterations := int(maxEpochsLookaheadForDuties * 2 * a.beaconChainCfg.SlotsPerEpoch)
	for range maxIterations {
		dependentRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, dependentRootSlot)
		if err != nil {
			return common.Hash{}, err
		}
		if dependentRoot != (common.Hash{}) {
			return dependentRoot, nil
		}
		if dependentRootSlot == 0 {
			break
		}
		dependentRootSlot--
	}
	return common.Hash{}, beaconhttp.NewEndpointError(a.historicalDutiesMissingDataStatus(), fmt.Errorf("dependent root not found for epoch %d", epoch))
}

// appendEpochAttesterDuties adds a duty for every requested validator that the committees of the
// epoch hold. committee returns the committee at one committee index and the committees per slot,
// which bounds the walk.
func appendEpochAttesterDuties(resp []attesterDutyResponse, idxSet map[int]struct{}, expectedSlot, slotsPerEpoch uint64,
	committee func(slot, committeeIndex uint64) ([]uint32, uint64, error),
) ([]attesterDutyResponse, error) {
	for slot := expectedSlot; slot < expectedSlot+slotsPerEpoch; slot++ {
		for committeeIndex := uint64(0); ; committeeIndex++ {
			validatorIndices, committeesAtSlot, err := committee(slot, committeeIndex)
			if err != nil {
				return nil, err
			}
			for position, validatorIndex := range validatorIndices {
				if _, ok := idxSet[int(validatorIndex)]; !ok {
					continue
				}
				resp = append(resp, attesterDutyResponse{
					ValidatorIndex:          uint64(validatorIndex),
					CommitteeIndex:          committeeIndex,
					CommitteeLength:         uint64(len(validatorIndices)),
					ValidatorCommitteeIndex: uint64(position),
					CommitteesAtSlot:        committeesAtSlot,
					Slot:                    slot,
				})
			}
			if committeeIndex+1 >= committeesAtSlot {
				break
			}
		}
	}
	return resp, nil
}

func (a *ApiHandler) getAttesterDuties(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	if err := a.refuseLaggingHead(); err != nil {
		return nil, err
	}
	epoch, err := beaconhttp.EpochFromRequest(r)
	if err != nil {
		return nil, err
	}
	if epochSlotOverflows(epoch, a.beaconChainCfg.SlotsPerEpoch) {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("epoch %d overflows slot computation", epoch))
	}
	if currentEpoch := a.ethClock.GetCurrentEpoch(); epoch > currentEpoch+1 {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("attestation duties: epoch %d is more than one epoch beyond clock epoch %d", epoch, currentEpoch))
	}

	var idxsStr []string
	if err := readJSONBody(w, r, maxValidatorListRequestSize, &idxsStr); err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("could not decode request body: %w. request body is required", err))
	}
	if len(idxsStr) == 0 {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("validator index list is empty"))
	}
	idxSet := map[int]struct{}{}
	// convert the request to uint64
	for _, idxStr := range idxsStr {

		idx, err := strconv.ParseUint(idxStr, 10, 64)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("could not parse validator index: %w", err))
		}
		if _, ok := idxSet[int(idx)]; ok {
			continue
		}
		idxSet[int(idx)] = struct{}{}
	}

	resp := []attesterDutyResponse{}

	expectedSlot := epoch * a.beaconChainCfg.SlotsPerEpoch
	lowestAvailableSlot := a.forkchoiceStore.LowestAvailableSlot()
	var dependentRoot common.Hash
	var servedHeadRoot common.Hash
	var optimistic, useHistory, stallAdvance, crossesIzar bool

	if err := a.syncedData.ViewHeadStateWithIdentity(func(s *state.CachingBeaconState, headRoot common.Hash, headSlot uint64) error {
		headEpoch := state.Epoch(s)
		stallAdvance = epoch > headEpoch+s.BeaconConfig().MinSeedLookahead+1
		if stallAdvance && !a.stallAdvanceAllowed(headRoot) {
			return beaconhttp.NewEndpointError(http.StatusServiceUnavailable, fmt.Errorf("attestation duties for epoch %d are not available while the head is in epoch %d", epoch, headEpoch))
		}
		servedHeadRoot = headRoot
		optimistic = a.forkchoiceStore.IsRootOptimistic(headRoot)
		useHistory = epoch < headEpoch && expectedSlot < lowestAvailableSlot
		if useHistory {
			return nil
		}

		root, err := a.getDependentRoot(s.GetBlockRootAtSlot, headRoot, headSlot, epoch, true)
		if err != nil {
			return err
		}
		dependentRoot = root
		crossesIzar = headEpoch < a.beaconChainCfg.IzarForkEpoch && epoch >= a.beaconChainCfg.IzarForkEpoch
		if stallAdvance || crossesIzar {
			return nil
		}
		committeeCount := s.CommitteeCount(epoch)
		resp, err = appendEpochAttesterDuties(resp, idxSet, expectedSlot, a.beaconChainCfg.SlotsPerEpoch,
			func(slot, committeeIndex uint64) ([]uint32, uint64, error) {
				committee, err := s.GetBeaconCommitee(slot, committeeIndex)
				return committee, committeeCount, err
			})
		return err
	}); err != nil {
		return nil, err
	}
	if crossesIzar {
		resp, err := a.attesterDutiesAcrossIzarUpgrade(servedHeadRoot, idxSet, epoch)
		if err != nil {
			return nil, err
		}
		return newBeaconResponse(resp).WithOptimistic(optimistic).With("dependent_root", dependentRoot), nil
	}
	if stallAdvance {
		// The store may evict a checkpoint state mid-walk, so resolve the target committees once.
		view, err := a.forkchoiceStore.ResolveTargetCommittees(solid.Checkpoint{Epoch: epoch, Root: servedHeadRoot}, nil)
		if errors.Is(err, forkchoice.ErrTargetCheckpointUnavailable) {
			return nil, beaconhttp.NewEndpointError(http.StatusServiceUnavailable, err)
		}
		if err != nil {
			return nil, err
		}
		resp, err = appendEpochAttesterDuties(resp, idxSet, expectedSlot, a.beaconChainCfg.SlotsPerEpoch,
			func(slot, committeeIndex uint64) ([]uint32, uint64, error) {
				committee, committeesAtSlot := view(slot, committeeIndex)
				return committee, committeesAtSlot, nil
			})
		if err != nil {
			return nil, err
		}
	}
	if !useHistory {
		for i := range resp {
			publicKey, err := a.syncedData.ValidatorPublicKeyByIndex(int(resp[i].ValidatorIndex))
			if err != nil {
				return nil, err
			}
			resp[i].Pubkey = validatorPubkey(publicKey)
		}
		return newBeaconResponse(resp).WithOptimistic(optimistic).With("dependent_root", dependentRoot), nil
	}

	tx, err := a.indiciesDB.BeginRo(r.Context())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	view := a.caplinStateSnapshots.View()
	defer view.Close()
	readiness, err := newHistoricalReadiness(tx, view)
	if err != nil {
		return nil, err
	}
	stateGetter := state_accessors.GetValFnTxAndSnapshot(tx, view)
	if a.stateReader.StateHistoryEnabled() {
		stateGetter = historicalDutiesStateGetter(tx, readiness, a.beaconChainCfg)
	} else if expectedSlot > a.historicalDutyProgress(readiness) {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("attestation duties: epoch %d is not yet reconstructed", epoch))
	}

	dependentRoot, err = a.getHistoricalDependentRoot(tx, stateGetter, epoch, true)
	if err != nil {
		return nil, err
	}

	// finality case
	activeIdxs, err := state_accessors.ReadActiveIndicies(stateGetter, expectedSlot)
	if err != nil {
		return nil, err
	}
	if activeIdxs == nil {
		return nil, beaconhttp.NewEndpointError(a.historicalDutiesMissingDataStatus(), fmt.Errorf("active validator indices not found for slot %d", expectedSlot))
	}

	committeesPerSlot := max(min(a.beaconChainCfg.MaxCommitteesPerSlot, uint64(len(activeIdxs))/a.beaconChainCfg.SlotsPerEpoch/a.beaconChainCfg.TargetCommitteeSize), 1)

	mixPosition := (epoch + a.beaconChainCfg.EpochsPerHistoricalVector - a.beaconChainCfg.MinSeedLookahead - 1) % a.beaconChainCfg.EpochsPerHistoricalVector
	mix, err := a.stateReader.ReadRandaoMixBySlotAndIndex(stateGetter, expectedSlot, mixPosition)
	if err != nil {
		return nil, a.historicalDutyRandaoError(err)
	}

	for currSlot := expectedSlot; currSlot < (epoch+1)*a.beaconChainCfg.SlotsPerEpoch; currSlot++ {
		for committeeIndex := range committeesPerSlot {
			index := (currSlot%a.beaconChainCfg.SlotsPerEpoch)*committeesPerSlot + committeeIndex
			committeeCount := committeesPerSlot * a.beaconChainCfg.SlotsPerEpoch
			idxs, err := a.stateReader.ComputeCommittee(mix, activeIdxs, currSlot, committeeCount, index)
			if err != nil {
				return nil, err
			}
			for vIdx, idx := range idxs {
				if _, ok := idxSet[int(idx)]; !ok {
					continue
				}

				publicKey, err := a.syncedData.ValidatorPublicKeyByIndex(int(idx))
				if err != nil {
					return nil, err
				}
				duty := attesterDutyResponse{
					Pubkey:                  validatorPubkey(publicKey),
					ValidatorIndex:          idx,
					CommitteeIndex:          committeeIndex,
					CommitteeLength:         uint64(len(idxs)),
					ValidatorCommitteeIndex: uint64(vIdx),
					CommitteesAtSlot:        committeesPerSlot,
					Slot:                    currSlot,
				}
				resp = append(resp, duty)
			}
		}
	}
	return newBeaconResponse(resp).WithOptimistic(optimistic).With("dependent_root", dependentRoot), nil
}

// historicalReadiness tells whether a historical duty read is backed by a
// completed reconstruction (progress), still running replay (view), or neither.
type historicalReadiness struct {
	progress      uint64
	reconstructed bool
	view          *snapshotsync.CaplinStateView
}

// historicalDutyProgress reports how far completed reconstruction reaches. A
// snapshot-only node can also serve the frozen blocks it already has.
func (a *ApiHandler) historicalDutyProgress(readiness historicalReadiness) uint64 {
	if a.caplinStateSnapshots == nil {
		return readiness.progress
	}
	return max(readiness.progress, a.caplinStateSnapshots.BlocksAvailable())
}

func newHistoricalReadiness(tx kv.Tx, view *snapshotsync.CaplinStateView) (historicalReadiness, error) {
	progressBytes, err := tx.GetOne(kv.StatesProcessingProgress, kv.StatesProcessingKey)
	if err != nil {
		return historicalReadiness{}, err
	}
	r := historicalReadiness{reconstructed: len(progressBytes) != 0, view: view}
	if r.reconstructed {
		r.progress = base_encoding.Decode64FromBytes4(progressBytes)
	}
	return r, nil
}

// check reports a read as pending while the write slot it needs is neither
// reconstructed nor part of a frozen snapshot segment.
func (r historicalReadiness) check(rowSlot, writeSlot uint64, table string) error {
	if r.reconstructed && writeSlot <= r.progress {
		return nil
	}
	if r.view != nil {
		if _, ok := r.view.VisibleSegment(rowSlot, table); ok {
			return nil
		}
	}
	return beaconhttp.NewEndpointError(http.StatusServiceUnavailable, fmt.Errorf("historical state for slot %d is not yet reconstructed", writeSlot))
}

// historicalDutiesStateGetter maps a row slot onto the slot whose processing
// wrote it, then falls back to the canonical block root for roots a snapshot
// does not keep.
func historicalDutiesStateGetter(tx kv.Tx, readiness historicalReadiness, cfg *clparams.BeaconChainConfig) state_accessors.GetValFn {
	get := state_accessors.GetValFnTxAndSnapshot(tx, readiness.view)
	return func(table string, key []byte) ([]byte, error) {
		rowSlot := base_encoding.Decode64FromBytes4(key)
		writeSlot := rowSlot
		switch table {
		case kv.RandaoMixes:
			writeSlot += cfg.SlotsPerEpoch
		case kv.BlockRoot:
			if rowSlot != cfg.GenesisSlot {
				writeSlot++
			}
		}
		if err := readiness.check(rowSlot, writeSlot, table); err != nil {
			if table == kv.BlockRoot {
				root, rootErr := beacon_indicies.ReadCanonicalBlockRoot(tx, rowSlot)
				if rootErr != nil {
					return nil, rootErr
				}
				if root != (common.Hash{}) {
					return root[:], nil
				}
			}
			return nil, err
		}
		return get(table, key)
	}
}

// attesterDutiesAcrossIzarUpgrade reads the duties of an epoch at or after the Izar fork from the head state processed
// to that epoch, because the upgrade exits validators and replaces their keys.
func (a *ApiHandler) attesterDutiesAcrossIzarUpgrade(headRoot common.Hash, idxSet map[int]struct{}, epoch uint64) ([]attesterDutyResponse, error) {
	expectedSlot := epoch * a.beaconChainCfg.SlotsPerEpoch
	var resp []attesterDutyResponse
	fill := func(s *state.CachingBeaconState) error {
		committeeCount := s.CommitteeCount(epoch)
		var err error
		resp, err = appendEpochAttesterDuties([]attesterDutyResponse{}, idxSet, expectedSlot, a.beaconChainCfg.SlotsPerEpoch,
			func(slot, committeeIndex uint64) ([]uint32, uint64, error) {
				committee, err := s.GetBeaconCommitee(slot, committeeIndex)
				return committee, committeeCount, err
			})
		if err != nil {
			return err
		}
		for i := range resp {
			publicKey, err := s.ValidatorPublicKey(int(resp[i].ValidatorIndex))
			if err != nil {
				return err
			}
			resp[i].Pubkey = validatorPubkey(publicKey)
		}
		return nil
	}
	precomputed, err := a.forkchoiceStore.ViewNextEpochState(headRoot, expectedSlot, fill)
	if err != nil || precomputed {
		return resp, err
	}
	var advanced *state.CachingBeaconState
	if err := a.forkchoiceStore.ViewStateAtBlockRoot(headRoot, func(s *state.CachingBeaconState) error {
		advanced, err = a.copyHeadStateForDuties(s)
		return err
	}); err != nil {
		return nil, err
	}
	if err := transition.DefaultMachine.ProcessSlots(advanced, expectedSlot); err != nil {
		return nil, err
	}
	return resp, fill(advanced)
}
