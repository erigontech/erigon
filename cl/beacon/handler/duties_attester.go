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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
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
	// From PQ: whether the validator is in the aggregation committee, and its position there.
	IsAggregator       *bool  `json:"is_aggregator,omitempty"`
	AggregatorPosition string `json:"aggregator_position,omitempty"`
}

func computeDependentRootSlot(epoch, slotsPerEpoch uint64, attester bool) uint64 {
	switch {
	case epoch == 0:
		return 0
	case attester && epoch <= 1:
		return 0
	case attester:
		return (epoch-1)*slotsPerEpoch - 1
	default:
		return epoch*slotsPerEpoch - 1
	}
}

func (a *ApiHandler) getDependentRoot(getBlockRootAtSlot func(uint64) (common.Hash, error), headRoot common.Hash, headSlot, epoch uint64, attester bool) (common.Hash, error) {
	dependentRootSlot := computeDependentRootSlot(epoch, a.beaconChainCfg.SlotsPerEpoch, attester)
	if dependentRootSlot >= headSlot {
		return headRoot, nil
	}
	root, err := getBlockRootAtSlot(dependentRootSlot)
	if err != nil {
		return common.Hash{}, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("dependent root not found for epoch %d", epoch))
	}
	return root, nil
}

func (a *ApiHandler) getHistoricalDependentRoot(tx kv.Tx, stateGetter state_accessors.GetValFn, epoch uint64, attester bool) (common.Hash, error) {
	dependentRootSlot := computeDependentRootSlot(epoch, a.beaconChainCfg.SlotsPerEpoch, attester)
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
			return common.Hash{}, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("genesis block not found"))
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
	return common.Hash{}, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("dependent root not found for epoch %d", epoch))
}

func setAggregatorDuties(s *state.CachingBeaconState, duties []attesterDutyResponse) error {
	for i := range duties {
		committee, err := state.GetAggregationCommittee(s, duties[i].Slot, duties[i].CommitteeIndex)
		if err != nil {
			return err
		}
		position := slices.Index(committee, duties[i].ValidatorIndex)
		isAggregator := position >= 0
		duties[i].IsAggregator = &isAggregator
		if isAggregator {
			duties[i].AggregatorPosition = strconv.Itoa(position)
		}
	}
	return nil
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
	if err := json.NewDecoder(r.Body).Decode(&idxsStr); err != nil {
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
	var optimistic, useHistory bool
	var advanced *state.CachingBeaconState
	var advancedToSlot uint64

	if err := a.syncedData.ViewHeadStateWithIdentity(func(s *state.CachingBeaconState, headRoot common.Hash, headSlot uint64) error {
		headEpoch := state.Epoch(s)
		if epoch > headEpoch+s.BeaconConfig().MinSeedLookahead+1 {
			return beaconhttp.NewEndpointError(http.StatusServiceUnavailable, fmt.Errorf("attestation duties for epoch %d are not available while the head is in epoch %d", epoch, headEpoch))
		}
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
		// get active validator indicies
		committeeCount := s.CommitteeCount(epoch)
		// now start obtaining the committees from the head state
		for currSlot := expectedSlot; currSlot < (epoch+1)*a.beaconChainCfg.SlotsPerEpoch; currSlot++ {
			for committeeIndex := range committeeCount {
				idxs, err := s.GetBeaconCommitee(currSlot, committeeIndex)
				if err != nil {
					return err
				}
				for vIdx, idx := range idxs {
					if _, ok := idxSet[int(idx)]; !ok {
						continue
					}
					publicKey, err := s.ValidatorPublicKey(int(idx))
					if err != nil {
						return err
					}
					duty := attesterDutyResponse{
						Pubkey:                  validatorPubkey(publicKey),
						ValidatorIndex:          uint64(idx),
						CommitteeIndex:          committeeIndex,
						CommitteeLength:         uint64(len(idxs)),
						ValidatorCommitteeIndex: uint64(vIdx),
						CommitteesAtSlot:        committeeCount,
						Slot:                    currSlot,
					}
					resp = append(resp, duty)
				}
			}
		}
		if s.Version() < clparams.PQVersion {
			return nil
		}
		if epoch <= headEpoch+s.BeaconConfig().MinSeedLookahead {
			return setAggregatorDuties(s, resp)
		}
		// The aggregation committees of this epoch enter the window at the next epoch transition.
		advanced, err = a.copyHeadStateForDuties(s)
		advancedToSlot = (headEpoch + 1) * a.beaconChainCfg.SlotsPerEpoch
		return err
	}); err != nil {
		return nil, err
	}
	if advanced != nil {
		if err := transition.DefaultMachine.ProcessSlots(advanced, advancedToSlot); err != nil {
			return nil, err
		}
		if err := setAggregatorDuties(advanced, resp); err != nil {
			return nil, err
		}
	}
	if !useHistory {
		return newBeaconResponse(resp).WithOptimistic(optimistic).With("dependent_root", dependentRoot), nil
	}

	tx, err := a.indiciesDB.BeginRo(r.Context())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	stageStateProgress, err := state_accessors.GetStateProcessingProgress(tx)
	if err != nil {
		return nil, err
	}
	if epoch*a.beaconChainCfg.SlotsPerEpoch >= stageStateProgress {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("attestation duties: epoch %d is not yet reconstructed", epoch))
	}

	snRoTx := a.caplinStateSnapshots.View()
	defer snRoTx.Close()

	stateGetter := state_accessors.GetValFnTxAndSnapshot(tx, snRoTx)

	dependentRoot, err = a.getHistoricalDependentRoot(tx, stateGetter, epoch, true)
	if err != nil {
		return nil, err
	}

	// finality case
	activeIdxs, err := state_accessors.ReadActiveIndicies(
		stateGetter,
		epoch*a.beaconChainCfg.SlotsPerEpoch,
	)
	if err != nil {
		return nil, err
	}

	committeesPerSlot := a.beaconChainCfg.CommitteeCountPerSlot(a.beaconChainCfg.GetCurrentStateVersion(epoch), epoch, uint64(len(activeIdxs)))

	mixPosition := (epoch + a.beaconChainCfg.EpochsPerHistoricalVector - a.beaconChainCfg.MinSeedLookahead - 1) % a.beaconChainCfg.EpochsPerHistoricalVector
	mix, err := a.stateReader.ReadRandaoMixBySlotAndIndex(stateGetter, epoch*a.beaconChainCfg.SlotsPerEpoch, mixPosition)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, fmt.Errorf("could not read randao mix: %w", err))
	}

	for currSlot := epoch * a.beaconChainCfg.SlotsPerEpoch; currSlot < (epoch+1)*a.beaconChainCfg.SlotsPerEpoch; currSlot++ {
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
