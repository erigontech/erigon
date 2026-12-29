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
	"net/http"
	"strconv"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/common"
)

type committeeResponse struct {
	Index      uint64   `json:"index,string"`
	Slot       uint64   `json:"slot,string"`
	Validators []string `json:"validators"` // do string directly but it is still a base10 number
}

func (a *ApiHandler) getCommittees(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()

	epochReq, err := beaconhttp.Uint64FromQueryParams(r, "epoch")
	if err != nil {
		return nil, err
	}

	index, err := beaconhttp.Uint64FromQueryParams(r, "index")
	if err != nil {
		return nil, err
	}

	slotFilter, err := beaconhttp.Uint64FromQueryParams(r, "slot")
	if err != nil {
		return nil, err
	}

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	buildResponse := func(s *state.CachingBeaconState, epoch uint64) ([]*committeeResponse, error) {
		if !committeeSeedAvailable(s.BeaconConfig(), state.Epoch(s), epoch) {
			return nil, committeeSeedUnavailable(state.Epoch(s), epoch)
		}
		resp := make([]*committeeResponse, 0, a.beaconChainCfg.SlotsPerEpoch*a.beaconChainCfg.MaxCommitteesPerSlot)
		committeeCount := s.CommitteeCount(epoch)
		for currSlot := epoch * a.beaconChainCfg.SlotsPerEpoch; currSlot < (epoch+1)*a.beaconChainCfg.SlotsPerEpoch; currSlot++ {
			if slotFilter != nil && currSlot != *slotFilter {
				continue
			}
			for committeeIndex := range committeeCount {
				if index != nil && committeeIndex != *index {
					continue
				}
				data := &committeeResponse{Index: committeeIndex, Slot: currSlot}
				idxs, err := s.GetBeaconCommitee(currSlot, committeeIndex)
				if err != nil {
					return nil, err
				}
				for _, idx := range idxs {
					data.Validators = append(data.Validators, strconv.FormatUint(uint64(idx), 10))
				}
				resp = append(resp, data)
			}
		}
		return resp, nil
	}

	if blockId.Head() {
		var response *beaconhttp.BeaconResponse
		err = a.viewHeadStateWithIdentity(func(s *state.CachingBeaconState, root common.Hash, slot uint64) error {
			epoch := slot / a.beaconChainCfg.SlotsPerEpoch
			if epochReq != nil {
				epoch = *epochReq
			}
			if slotFilter != nil && !(epoch*a.beaconChainCfg.SlotsPerEpoch <= *slotFilter && *slotFilter < (epoch+1)*a.beaconChainCfg.SlotsPerEpoch) {
				return beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("slot %d is not in epoch %d", *slotFilter, epoch))
			}
			resp, err := buildResponse(s, epoch)
			if err != nil {
				return err
			}
			response = newBeaconResponse(resp).
				WithFinalized(slot <= a.forkchoiceStore.FinalizedSlot()).
				WithOptimistic(a.forkchoiceStore.IsRootOptimistic(root))
			return nil
		})
		if err != nil {
			return nil, err
		}
		return response, nil
	}

	if empty, err := emptySlotFromStateId(tx, blockId); err != nil {
		return nil, err
	} else if empty != nil {
		epoch := empty.slot / a.beaconChainCfg.SlotsPerEpoch
		if epochReq != nil {
			epoch = *epochReq
		}
		if slotFilter != nil && !(epoch*a.beaconChainCfg.SlotsPerEpoch <= *slotFilter && *slotFilter < (epoch+1)*a.beaconChainCfg.SlotsPerEpoch) {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("slot %d is not in epoch %d", *slotFilter, epoch))
		}
		if stateEpoch := empty.slot / a.beaconChainCfg.SlotsPerEpoch; !committeeSeedAvailable(a.beaconChainCfg, stateEpoch, epoch) {
			return nil, committeeSeedUnavailable(stateEpoch, epoch)
		}
		st, err := a.emptySlotState(ctx, tx, empty)
		if err != nil {
			return nil, err
		}
		resp, err := buildResponse(st, epoch)
		if err != nil {
			return nil, err
		}
		return a.emptySlotResponse(resp, empty), nil
	}
	blockRoot, httpStatus, err := a.blockRootFromStateId(tx, blockId)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(httpStatus, err)
	}
	slotPtr, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, blockRoot)
	if err != nil {
		return nil, err
	}
	if slotPtr == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read block slot: %x", blockRoot))
	}
	slot := *slotPtr
	isOptimistic := a.forkchoiceStore.IsRootOptimistic(blockRoot)
	epoch := slot / a.beaconChainCfg.SlotsPerEpoch
	if epochReq != nil {
		epoch = *epochReq
	}
	// check if the filter (if any) is in the epoch
	if slotFilter != nil && !(epoch*a.beaconChainCfg.SlotsPerEpoch <= *slotFilter && *slotFilter < (epoch+1)*a.beaconChainCfg.SlotsPerEpoch) {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("slot %d is not in epoch %d", *slotFilter, epoch))
	}
	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
	if err != nil {
		return nil, err
	}
	isFinalized := canonicalRoot == blockRoot && slot <= a.forkchoiceStore.FinalizedSlot()
	// s, cn := a.syncedData.HeadState()
	// defer cn()

	if a.forkchoiceStore.LowestAvailableSlot() <= slot {
		// non-finality case
		var resp []*committeeResponse
		var matched bool
		err = a.viewHeadStateWithIdentity(func(s *state.CachingBeaconState, root common.Hash, headSlot uint64) error {
			if root == blockRoot && ((blockId.GetSlot() == nil && blockId.GetRoot() == nil) || headSlot == slot) || headSharesAncestorCommittees(s, blockRoot, slot, epoch) {
				matched = true
				resp, err = buildResponse(s, epoch)
				return err
			}
			return nil
		})
		if err != nil && !errors.Is(err, synced_data.ErrNotSynced) {
			return nil, err
		}
		headErr := err
		if !matched {
			s, err := a.forkchoiceStateAtBlockSlot(blockId, blockRoot, slot)
			if err != nil && !errors.Is(err, fork_graph.ErrStateNotFound) {
				return nil, err
			}
			if s == nil && canonicalRoot == blockRoot {
				if s, err = a.readHistoricalState(ctx, tx, slot); err != nil {
					return nil, err
				}
			}
			if s == nil {
				if headErr != nil {
					return nil, headErr
				}
				return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("state not found: %x", blockRoot))
			}
			resp, err = buildResponse(s, epoch)
			if err != nil {
				return nil, err
			}
		}

		return newBeaconResponse(resp).WithFinalized(isFinalized).WithOptimistic(isOptimistic), nil
	}
	if canonicalRoot != blockRoot {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("state not found: %x", blockRoot))
	}
	if stateEpoch := slot / a.beaconChainCfg.SlotsPerEpoch; !committeeSeedAvailable(a.beaconChainCfg, stateEpoch, epoch) {
		return nil, committeeSeedUnavailable(stateEpoch, epoch)
	}
	snRoTx := a.caplinStateSnapshots.View()
	defer snRoTx.Close()
	stateGetter := state_accessors.GetValFnTxAndSnapshot(tx, snRoTx)
	// finality case
	activeIdxs, err := state_accessors.ReadActiveIndicies(
		stateGetter,
		epoch*a.beaconChainCfg.SlotsPerEpoch,
	)
	if err != nil {
		return nil, err
	}
	if len(activeIdxs) == 0 {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("active validator indices not found for epoch %d", epoch))
	}

	committeesPerSlot := max(min(a.beaconChainCfg.MaxCommitteesPerSlot, uint64(len(activeIdxs))/a.beaconChainCfg.SlotsPerEpoch/a.beaconChainCfg.TargetCommitteeSize), 1)

	mixPosition := (epoch + a.beaconChainCfg.EpochsPerHistoricalVector - a.beaconChainCfg.MinSeedLookahead - 1) % a.beaconChainCfg.EpochsPerHistoricalVector
	mix, err := a.stateReader.ReadRandaoMixBySlotAndIndex(stateGetter, epoch*a.beaconChainCfg.SlotsPerEpoch, mixPosition)
	if err != nil {
		return nil, missingHistoryError(fmt.Errorf("could not read randao mix: %w", err))
	}

	resp := make([]*committeeResponse, 0, a.beaconChainCfg.SlotsPerEpoch*a.beaconChainCfg.MaxCommitteesPerSlot)
	for currSlot := epoch * a.beaconChainCfg.SlotsPerEpoch; currSlot < (epoch+1)*a.beaconChainCfg.SlotsPerEpoch; currSlot++ {
		if slotFilter != nil && currSlot != *slotFilter {
			continue
		}
		for committeeIndex := range committeesPerSlot {
			if index != nil && committeeIndex != *index {
				continue
			}
			data := &committeeResponse{Index: committeeIndex, Slot: currSlot}
			index := (currSlot%a.beaconChainCfg.SlotsPerEpoch)*committeesPerSlot + committeeIndex
			committeeCount := committeesPerSlot * a.beaconChainCfg.SlotsPerEpoch
			idxs, err := a.stateReader.ComputeCommittee(mix, activeIdxs, currSlot, committeeCount, index)
			if err != nil {
				return nil, err
			}
			for _, idx := range idxs {
				data.Validators = append(data.Validators, strconv.FormatUint(idx, 10))
			}
			resp = append(resp, data)
		}
	}
	return newBeaconResponse(resp).WithFinalized(isFinalized).WithOptimistic(isOptimistic), nil
}

func headSharesAncestorCommittees(s *state.CachingBeaconState, blockRoot common.Hash, blockSlot, epoch uint64) bool {
	if epoch > blockSlot/s.BeaconConfig().SlotsPerEpoch+1 || !committeeSeedAvailable(s.BeaconConfig(), state.Epoch(s), epoch) {
		return false
	}
	root, err := s.GetBlockRootAtSlot(blockSlot)
	return err == nil && root == blockRoot
}

func committeeSeedAvailable(cfg *clparams.BeaconChainConfig, stateEpoch, epoch uint64) bool {
	return randaoMixAvailable(stateEpoch+cfg.MinSeedLookahead+1, epoch, cfg.EpochsPerHistoricalVector)
}

func committeeSeedUnavailable(stateEpoch, epoch uint64) error {
	return beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("committees for epoch %d require a RANDAO mix unavailable in state epoch %d", epoch, stateEpoch))
}
