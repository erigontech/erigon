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
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math"
	"net/http"
	"slices"
	"strconv"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

type validatorStatus int

const (
	validatorPendingInitialized validatorStatus = 1  //"pending_initialized"
	validatorPendingQueued      validatorStatus = 2  //"pending_queued"
	validatorActiveOngoing      validatorStatus = 3  //"active_ongoing"
	validatorActiveExiting      validatorStatus = 4  //"active_exiting"
	validatorActiveSlashed      validatorStatus = 5  //"active_slashed"
	validatorExitedUnslashed    validatorStatus = 6  //"exited_unslashed"
	validatorExitedSlashed      validatorStatus = 7  //"exited_slashed"
	validatorWithdrawalPossible validatorStatus = 8  //"withdrawal_possible"
	validatorWithdrawalDone     validatorStatus = 9  //"withdrawal_done"
	validatorActive             validatorStatus = 10 //"active"
	validatorPending            validatorStatus = 11 //"pending"
	validatorExited             validatorStatus = 12 //"exited"
	validatorWithdrawal         validatorStatus = 13 //"withdrawal"
)

func validatorStatusFromString(s string) (validatorStatus, error) {
	switch s {
	case "pending_initialized":
		return validatorPendingInitialized, nil
	case "pending_queued":
		return validatorPendingQueued, nil
	case "active_ongoing":
		return validatorActiveOngoing, nil
	case "active_exiting":
		return validatorActiveExiting, nil
	case "active_slashed":
		return validatorActiveSlashed, nil
	case "exited_unslashed":
		return validatorExitedUnslashed, nil
	case "exited_slashed":
		return validatorExitedSlashed, nil
	case "withdrawal_possible":
		return validatorWithdrawalPossible, nil
	case "withdrawal_done":
		return validatorWithdrawalDone, nil
	case "active":
		return validatorActive, nil
	case "pending":
		return validatorPending, nil
	case "exited":
		return validatorExited, nil
	case "withdrawal":
		return validatorWithdrawal, nil
	default:
		return 0, fmt.Errorf("invalid validator status %s", s)
	}
}

func validatorStatusFromValidator(v solid.ValidatorView, currentEpoch uint64, balance uint64) validatorStatus {
	activationEpoch := v.ActivationEpoch()
	// pending section
	if activationEpoch > currentEpoch {
		activationEligibilityEpoch := v.ActivationEligibilityEpoch()
		if activationEligibilityEpoch == math.MaxUint64 {
			return validatorPendingInitialized
		}
		return validatorPendingQueued
	}

	exitEpoch := v.ExitEpoch()
	// active section
	if activationEpoch <= currentEpoch && currentEpoch < exitEpoch {
		if exitEpoch == math.MaxUint64 {
			return validatorActiveOngoing
		}
		slashed := v.Slashed()
		if slashed {
			return validatorActiveSlashed
		}
		return validatorActiveExiting
	}

	withdrawableEpoch := v.WithdrawableEpoch()
	// exited section
	if exitEpoch <= currentEpoch && currentEpoch < withdrawableEpoch {
		if v.Slashed() {
			return validatorExitedSlashed
		}
		return validatorExitedUnslashed
	}

	if balance == 0 {
		return validatorWithdrawalDone
	}
	return validatorWithdrawalPossible
}

func (s validatorStatus) String() string {
	switch s {
	case validatorPendingInitialized:
		return "pending_initialized"
	case validatorPendingQueued:
		return "pending_queued"
	case validatorActiveOngoing:
		return "active_ongoing"
	case validatorActiveExiting:
		return "active_exiting"
	case validatorActiveSlashed:
		return "active_slashed"
	case validatorExitedUnslashed:
		return "exited_unslashed"
	case validatorExitedSlashed:
		return "exited_slashed"
	case validatorWithdrawalPossible:
		return "withdrawal_possible"
	case validatorWithdrawalDone:
		return "withdrawal_done"
	case validatorActive:
		return "active"
	case validatorPending:
		return "pending"
	case validatorExited:
		return "exited"
	case validatorWithdrawal:
		return "withdrawal"
	default:
		panic("invalid validator status")
	}
}

func parseStatuses(s []string) ([]validatorStatus, error) {
	seenAlready := make(map[validatorStatus]struct{})
	statuses := make([]validatorStatus, 0, len(s))

	for _, status := range s {
		s, err := validatorStatusFromString(status)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
		}
		if _, ok := seenAlready[s]; ok {
			continue
		}
		seenAlready[s] = struct{}{}
		statuses = append(statuses, s)
	}
	return statuses, nil
}

func checkValidValidatorId(s string) (bool, error) {
	// If it starts with 0x, then it must a 48bytes 0x prefixed string
	if len(s) == 98 && s[:2] == "0x" {
		// check if it is a valid hex string
		if _, err := hex.DecodeString(s[2:]); err != nil {
			return false, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
		}
		return true, nil
	}
	// If it is not 0x prefixed, then it must be a number, check if it is a base-10 number
	if _, err := strconv.ParseUint(s, 10, 64); err != nil {
		return false, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("invalid validator id"))
	}
	return false, nil
}

func (a *ApiHandler) GetEthV1BeaconStatesValidators(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
		return
	}
	defer tx.Rollback()

	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}

	blockRoot, empty, err := a.blockRootOrEmptySlot(tx, blockId)
	if err != nil {
		beaconhttp.WrapEndpointError(err).WriteTo(w)
		return
	}

	queryFilters, err := beaconhttp.StringListFromQueryParams(r, "status")
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}

	validatorIds, err := beaconhttp.StringListFromQueryParams(r, "id")
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}

	a.writeValidatorsResponse(ctx, w, tx, blockId, blockRoot, empty, validatorIds, queryFilters)
}

type validatorsRequest struct {
	Ids      []string `json:"ids"`
	Statuses []string `json:"statuses"`
}

func (a *ApiHandler) PostEthV1BeaconStatesValidators(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
		return
	}
	defer tx.Rollback()

	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}

	blockRoot, empty, err := a.blockRootOrEmptySlot(tx, blockId)
	if err != nil {
		beaconhttp.WrapEndpointError(err).WriteTo(w)
		return
	}

	var req validatorsRequest
	if err := readJSONBody(w, r, maxValidatorListRequestSize, &req); err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}

	a.writeValidatorsResponse(ctx, w, tx, blockId, blockRoot, empty, req.Ids, req.Statuses)
}

func (a *ApiHandler) writeValidatorsResponse(
	ctx context.Context,
	w http.ResponseWriter,
	tx kv.Tx,
	blockId *beaconhttp.SegmentID,
	blockRoot common.Hash,
	empty *emptySlot,
	validatorIds,
	queryFilters []string,
) {
	filter, err := parseStateValidatorIds(validatorIds)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	// Check the filters' validity
	statusFilters, err := parseStatuses(queryFilters)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}

	if blockId.Head() { // Lets see if we point to head, if yes then we need to look at the head state we always keep.
		// Resolved before the view: the client chooses the number of ids, and the view delays head publication.
		filterIndicies, err := filter.resolve(a.syncedData.ValidatorIndexByPublicKey)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
		var (
			epoch      uint64
			entries    iter.Seq[validatorEntry]
			optimistic bool
		)
		// Copy out under the head-state lock and encode after it is released, so a slow client cannot stall head-state publishing.
		if err := a.viewHeadStateWithIdentity(func(s *state.CachingBeaconState, root common.Hash, _ uint64) error {
			epoch = state.Epoch(s)
			optimistic = a.forkchoiceStore.IsRootOptimistic(root)
			var err error
			entries, err = copyValidatorEntries(s, filterIndicies)
			return err
		}); err != nil {
			beaconhttp.NewEndpointError(http.StatusServiceUnavailable, errors.New("node is not synced")).WriteTo(w)
			return
		}
		responseValidatorEntries(w, entries, statusFilters, epoch, false, optimistic)
		return
	}
	if empty != nil {
		st, err := a.emptySlotState(ctx, tx, empty)
		if err != nil {
			beaconhttp.WrapEndpointError(err).WriteTo(w)
			return
		}
		filterIndicies, err := filter.resolve(stateValidatorIndex(st))
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
		responseValidators(w, filterIndicies, statusFilters, state.Epoch(st), st.Balances(), st.Validators(), empty.slot <= a.forkchoiceStore.FinalizedSlot(), a.forkchoiceStore.IsRootOptimistic(empty.parentRoot))
		return
	}
	isOptimistic := a.forkchoiceStore.IsRootOptimistic(blockRoot)
	slot, err := a.orLiveBlockSlot(tx, blockRoot)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
		return
	}

	if slot == nil {
		beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("state not found")).WriteTo(w)
		return
	}
	stateEpoch := *slot / a.beaconChainCfg.SlotsPerEpoch

	snRoTx := a.caplinStateSnapshots.View()
	defer snRoTx.Close()

	getter := state_accessors.GetValFnTxAndSnapshot(tx, snRoTx)

	if *slot < a.forkchoiceStore.LowestAvailableSlot() {
		if err := requireCanonicalState(tx, *slot, blockRoot); err != nil {
			beaconhttp.WrapEndpointError(err).WriteTo(w)
			return
		}
		validatorSet, err := a.stateReader.ReadValidatorsForHistoricalState(tx, getter, *slot)
		if err != nil {
			beaconhttp.WrapEndpointError(historicalValidatorsError(err)).WriteTo(w)
			return
		} else if validatorSet == nil {
			beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("state not found for slot %v", *slot)).WriteTo(w)
			return
		}
		balances, err := a.stateReader.ReadValidatorsBalances(tx, getter, *slot)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
			return
		}
		// Finalized validators are only appended, so the head has their indices.
		filterIndicies, err := filter.resolve(a.syncedData.ValidatorIndexByPublicKey)
		if err != nil {
			beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
			return
		}
		responseValidators(w, filterIndicies, statusFilters, stateEpoch, balances, validatorSet, true, isOptimistic)
		return
	}
	st, err := a.liveState(blockRoot)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
		return
	}
	filterIndicies, err := filter.resolve(stateValidatorIndex(st))
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	responseValidators(w, filterIndicies, statusFilters, stateEpoch, st.Balances(), st.Validators(), *slot <= a.forkchoiceStore.FinalizedSlot(), isOptimistic)
}

func (a *ApiHandler) liveState(blockRoot common.Hash) (*state.CachingBeaconState, error) {
	st, err := a.forkchoiceStore.GetStateAtBlockRoot(blockRoot)
	if err != nil {
		return nil, err
	}
	if st == nil {
		return nil, fork_graph.ErrStateNotFound
	}
	return st, nil
}

func parseQueryValidatorIndex(syncedData synced_data.SyncedData, id string) (uint64, error) {
	isPublicKey, err := checkValidValidatorId(id)
	if err != nil {
		return 0, err
	}
	if isPublicKey {
		var b48 common.Bytes48
		if err := b48.UnmarshalText([]byte(id)); err != nil {
			return 0, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
		}
		idx, has, err := syncedData.ValidatorIndexByPublicKey(b48)
		if err != nil {
			return 0, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("validator not found: %w", err))
		}
		if !has {
			return math.MaxUint64, nil
		}
		return idx, nil
	}
	idx, err := strconv.ParseUint(id, 10, 64)
	if err != nil {
		return 0, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	return idx, nil
}

func parseQueryValidatorIndicies(syncedData synced_data.SyncedData, ids []string) ([]uint64, error) {
	filterIndicies := make([]uint64, 0, len(ids))

	for _, id := range ids {
		idx, err := parseQueryValidatorIndex(syncedData, id)
		if err != nil {
			return nil, err
		}
		filterIndicies = append(filterIndicies, idx)
	}
	return filterIndicies, nil
}

// parseStateValidatorIds only validates the ids. Their public keys are resolved later, once the state is known.
func parseStateValidatorIds(ids []string) (*validatorIdentityFilter, error) {
	for _, id := range ids {
		if _, err := checkValidValidatorId(id); err != nil {
			return nil, err
		}
	}
	return parseValidatorIdentityFilter(ids)
}

// resolve returns the sorted and distinct indices of the ids. Ids that match nothing give a filter that selects
// nothing, not an empty one, which selects all validators.
func (f *validatorIdentityFilter) resolve(indexByPubkey func(common.Bytes48) (uint64, bool, error)) ([]uint64, error) {
	if len(f.pubkeys) == 0 {
		return f.indices, nil
	}
	indices := slices.Clone(f.indices)
	for pubkey := range f.pubkeys {
		index, ok, err := indexByPubkey(pubkey)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("validator not found: %w", err))
		}
		if ok {
			indices = append(indices, index)
		}
	}
	if len(indices) == 0 {
		return []uint64{math.MaxUint64}, nil
	}
	slices.Sort(indices)
	return slices.Compact(indices), nil
}

// resolveOne is resolve for a filter of one id.
func (f *validatorIdentityFilter) resolveOne(indexByPubkey func(common.Bytes48) (uint64, bool, error)) (uint64, error) {
	indices, err := f.resolve(indexByPubkey)
	if err != nil {
		return 0, err
	}
	return indices[0], nil
}

func stateValidatorIndex(s *state.CachingBeaconState) func(common.Bytes48) (uint64, bool, error) {
	return func(pubkey common.Bytes48) (uint64, bool, error) {
		index, ok := s.ValidatorIndexByPubkey(pubkey[:])
		return index, ok, nil
	}
}

func (a *ApiHandler) GetEthV1BeaconStatesValidator(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	blockRoot, empty, err := a.blockRootOrEmptySlot(tx, blockId)
	if err != nil {
		return nil, err
	}

	validatorId, err := beaconhttp.StringFromRequest(r, "validator_id")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	filter, err := parseStateValidatorIds([]string{validatorId})
	if err != nil {
		return nil, err
	}

	snRoTx := a.caplinStateSnapshots.View()
	defer snRoTx.Close()

	getter := state_accessors.GetValFnTxAndSnapshot(tx, snRoTx)

	if blockId.Head() { // Lets see if we point to head, if yes then we need to look at the head state we always keep.
		index, err := filter.resolveOne(a.syncedData.ValidatorIndexByPublicKey)
		if err != nil {
			return nil, err
		}
		var resp *beaconhttp.BeaconResponse
		if err := a.viewHeadStateWithIdentity(func(s *state.CachingBeaconState, root common.Hash, _ uint64) error {
			resp, err = responseValidator(index, state.Epoch(s), s.Balances(), s.Validators(), false, a.forkchoiceStore.IsRootOptimistic(root))
			return nil // return err later
		}); err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusServiceUnavailable, errors.New("node is not synced"))
		}

		return resp, err
	}
	if empty != nil {
		st, err := a.emptySlotState(ctx, tx, empty)
		if err != nil {
			return nil, err
		}
		index, err := filter.resolveOne(stateValidatorIndex(st))
		if err != nil {
			return nil, err
		}
		return responseValidator(index, state.Epoch(st), st.Balances(), st.Validators(), empty.slot <= a.forkchoiceStore.FinalizedSlot(), a.forkchoiceStore.IsRootOptimistic(empty.parentRoot))
	}
	isOptimistic := a.forkchoiceStore.IsRootOptimistic(blockRoot)
	slot, err := a.orLiveBlockSlot(tx, blockRoot)
	if err != nil {
		return nil, err
	}

	if slot == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("state not found"))
	}
	stateEpoch := *slot / a.beaconChainCfg.SlotsPerEpoch

	if *slot < a.forkchoiceStore.LowestAvailableSlot() {
		if err := requireCanonicalState(tx, *slot, blockRoot); err != nil {
			return nil, err
		}
		validatorSet, err := a.stateReader.ReadValidatorsForHistoricalState(tx, getter, *slot)
		if err != nil {
			return nil, historicalValidatorsError(err)
		}
		if validatorSet == nil {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("validators not found"))
		}
		balances, err := a.stateReader.ReadValidatorsBalances(tx, getter, *slot)
		if err != nil {
			return nil, err
		}
		if balances == nil {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("balances not found"))
		}
		index, err := filter.resolveOne(a.syncedData.ValidatorIndexByPublicKey)
		if err != nil {
			return nil, err
		}
		return responseValidator(index, stateEpoch, balances, validatorSet, true, isOptimistic)
	}

	st, err := a.liveState(blockRoot)
	if err != nil {
		return nil, err
	}
	index, err := filter.resolveOne(stateValidatorIndex(st))
	if err != nil {
		return nil, err
	}
	return responseValidator(index, stateEpoch, st.Balances(), st.Validators(), *slot <= a.forkchoiceStore.FinalizedSlot(), isOptimistic)
}

// https://ethereum.github.io/beacon-APIs/#/Beacon/postStateValidatorBalances
func (a *ApiHandler) PostEthV1BeaconValidatorsBalances(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	validatorIds, err := readOptionalValidatorIDs(w, r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	return a.getValidatorBalances(r.Context(), blockId, validatorIds)
}

// https://ethereum.github.io/beacon-APIs/#/Beacon/getStateValidatorBalances
func (a *ApiHandler) GetEthV1BeaconValidatorsBalances(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	validatorIds, err := beaconhttp.StringListFromQueryParams(r, "id")
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	return a.getValidatorBalances(r.Context(), blockId, validatorIds)
}

func (a *ApiHandler) getValidatorBalances(ctx context.Context, blockId *beaconhttp.SegmentID, validatorIds []string) (*beaconhttp.BeaconResponse, error) {
	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
	}
	defer tx.Rollback()

	blockRoot, empty, err := a.blockRootOrEmptySlot(tx, blockId)
	if err != nil {
		return nil, err
	}

	filter, err := parseStateValidatorIds(validatorIds)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	if blockId.Head() { // Lets see if we point to head, if yes then we need to look at the head state we always keep.
		filterIndicies, err := filter.resolve(a.syncedData.ValidatorIndexByPublicKey)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
		}
		var response *beaconhttp.BeaconResponse
		if err := a.viewHeadStateWithIdentity(func(s *state.CachingBeaconState, root common.Hash, _ uint64) error {
			response = responseValidatorsBalances(filterIndicies, s.Balances(), false, a.forkchoiceStore.IsRootOptimistic(root))
			return nil
		}); err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusServiceUnavailable, errors.New("node is not synced"))
		}
		return response, nil
	}
	if empty != nil {
		st, err := a.emptySlotState(ctx, tx, empty)
		if err != nil {
			return nil, err
		}
		filterIndicies, err := filter.resolve(stateValidatorIndex(st))
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
		}
		return responseValidatorsBalances(filterIndicies, st.Balances(), empty.slot <= a.forkchoiceStore.FinalizedSlot(), a.forkchoiceStore.IsRootOptimistic(empty.parentRoot)), nil
	}
	isOptimistic := a.forkchoiceStore.IsRootOptimistic(blockRoot)
	slot, err := a.orLiveBlockSlot(tx, blockRoot)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
	}

	if slot == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("state not found"))
	}

	snRoTx := a.caplinStateSnapshots.View()
	defer snRoTx.Close()

	getter := state_accessors.GetValFnTxAndSnapshot(tx, snRoTx)

	if *slot < a.forkchoiceStore.LowestAvailableSlot() {
		if err := requireCanonicalState(tx, *slot, blockRoot); err != nil {
			return nil, err
		}
		balances, err := a.stateReader.ReadValidatorsBalances(tx, getter, *slot)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
		}
		if balances == nil {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("validators not found, node may node be running in archivial node"))
		}
		filterIndicies, err := filter.resolve(a.syncedData.ValidatorIndexByPublicKey)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
		}
		return responseValidatorsBalances(filterIndicies, balances, true, isOptimistic), nil
	}
	st, err := a.liveState(blockRoot)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
	}
	filterIndicies, err := filter.resolve(stateValidatorIndex(st))
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	return responseValidatorsBalances(filterIndicies, st.Balances(), *slot <= a.forkchoiceStore.FinalizedSlot(), isOptimistic), nil
}

type validatorEntry struct {
	index     int
	validator solid.ValidatorView
	balance   uint64
}

// validatorEntries yields the validators selected by filterIndicies, or all of them if it is empty, in ascending index order.
func validatorEntries(filterIndicies []uint64, balances solid.Uint64ListSSZ, validators *solid.ValidatorSet) iter.Seq[validatorEntry] {
	return func(yield func(validatorEntry) bool) {
		if len(filterIndicies) == 0 {
			validators.Range(func(i int, v solid.ValidatorView, _ int) bool {
				return yield(validatorEntry{i, v, balances.Get(i)})
			})
			return
		}
		for _, idx := range sortedIndicesBelow(filterIndicies, validators.Length()) {
			if !yield(validatorEntry{int(idx), validators.Get(int(idx)), balances.Get(int(idx))}) {
				return
			}
		}
	}
}

// copyValidatorEntries copies the selected validators and balances, so the result does not point into the head state.
// filterIndicies must be sorted and distinct.
func copyValidatorEntries(s *state.CachingBeaconState, filterIndicies []uint64) (iter.Seq[validatorEntry], error) {
	if len(filterIndicies) > 0 {
		end, _ := slices.BinarySearch(filterIndicies, uint64(s.ValidatorLength()))
		entries := make([]validatorEntry, end)
		records := make([]byte, 0, end*solid.ValidatorSize)
		for i, idx := range filterIndicies[:end] {
			start := len(records)
			records, _ = s.Validators().Get(int(idx)).EncodeSSZ(records)
			entries[i] = validatorEntry{int(idx), solid.Validator(records[start:len(records):len(records)]).View(), s.Balances().Get(int(idx))}
		}
		return slices.Values(entries), nil
	}
	balances := solid.NewUint64ListSSZ(s.Balances().Cap())
	s.Balances().CopyTo(balances)
	validators := solid.NewValidatorSet(s.Validators().Cap())
	s.Validators().CopyTo(validators)
	return validatorEntries(nil, balances, validators), nil
}

func responseValidators(w http.ResponseWriter, filterIndicies []uint64, filterStatuses []validatorStatus, stateEpoch uint64, balances solid.Uint64ListSSZ, validators *solid.ValidatorSet, finalized bool, optimistic bool) {
	responseValidatorEntries(w, validatorEntries(filterIndicies, balances, validators), filterStatuses, stateEpoch, finalized, optimistic)
}

func responseValidatorEntries(w http.ResponseWriter, entries iter.Seq[validatorEntry], filterStatuses []validatorStatus, stateEpoch uint64, finalized bool, optimistic bool) {
	w.Header().Set("Content-Type", "application/json")
	out := bufio.NewWriterSize(w, 64<<10)
	buf := make([]byte, 0, 1024)
	buf = append(buf, `{"execution_optimistic":`...)
	buf = strconv.AppendBool(buf, optimistic)
	buf = append(buf, `,"finalized":`...)
	buf = strconv.AppendBool(buf, finalized)
	buf = append(buf, `,"data":[`...)
	// bufio.Writer errors are sticky: Flush returns the error of any earlier failed write.
	_, _ = out.Write(buf)
	first := true
	for e := range entries {
		status := validatorStatusFromValidator(e.validator, stateEpoch, e.balance)
		if shouldStatusBeFiltered(status, filterStatuses) {
			continue
		}
		buf = appendValidatorJSON(buf[:0], e, status, !first)
		first = false
		if _, err := out.Write(buf); err != nil {
			break
		}
	}
	_, _ = out.WriteString("]}\n")
	if err := out.Flush(); err != nil {
		log.Error("failed to write response", "err", err)
	}
}

func appendValidatorJSON(dst []byte, e validatorEntry, status validatorStatus, comma bool) []byte {
	if comma {
		dst = append(dst, ',')
	}
	dst = append(dst, `{"index":"`...)
	dst = strconv.AppendUint(dst, uint64(e.index), 10)
	dst = append(dst, `","status":"`...)
	dst = append(dst, status.String()...)
	dst = append(dst, `","balance":"`...)
	dst = strconv.AppendUint(dst, e.balance, 10)
	dst = append(dst, `","validator":`...)
	dst = e.validator.AppendJSON(dst)
	return append(dst, '}')
}

func responseValidator(idx uint64, stateEpoch uint64, balances solid.Uint64ListSSZ, validators *solid.ValidatorSet, finalized bool, optimistic bool) (*beaconhttp.BeaconResponse, error) {
	if idx >= uint64(validators.Length()) {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("validator not found"))
	}

	v := validators.Get(int(idx))
	balance := balances.Get(int(idx))
	status := validatorStatusFromValidator(v, stateEpoch, balance)
	buf := appendValidatorJSON(make([]byte, 0, 576), validatorEntry{index: int(idx), validator: v, balance: balance}, status, false)
	return newBeaconResponse(json.RawMessage(buf)).WithFinalized(finalized).WithOptimistic(optimistic), nil
}

func responseValidatorsBalances(filterIndicies []uint64, balances solid.Uint64ListSSZ, finalized, optimistic bool) *beaconhttp.BeaconResponse {
	var data validatorBalances
	if len(filterIndicies) == 0 {
		data.dense = balances.Bytes()
	} else {
		indices := sortedIndicesBelow(filterIndicies, balances.Length())
		data.pairs = make([]validatorBalance, len(indices))
		for i, idx := range indices {
			data.pairs[i] = validatorBalance{index: idx, balance: balances.Get(int(idx))}
		}
	}

	return newBeaconResponse(&data).
		WithFinalized(finalized).
		WithOptimistic(optimistic)
}

// sortedIndicesBelow returns the distinct indices smaller than length in
// ascending order, so filtered responses keep registry order without
// scanning the whole registry.
func sortedIndicesBelow(indicies []uint64, length int) []uint64 {
	sorted := slices.Clone(indicies)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)
	end, _ := slices.BinarySearch(sorted, uint64(length))
	return sorted[:end]
}

func shouldStatusBeFiltered(status validatorStatus, statuses []validatorStatus) bool {
	if len(statuses) == 0 {
		return false
	}
	for _, s := range statuses {
		if (s == status) || (s == validatorActive && (status == validatorActiveOngoing || status == validatorActiveExiting || status == validatorActiveSlashed)) ||
			(s == validatorPending && (status == validatorPendingInitialized || status == validatorPendingQueued)) ||
			(s == validatorExited && (status == validatorExitedUnslashed || status == validatorExitedSlashed)) ||
			(s == validatorWithdrawal && (status == validatorWithdrawalPossible || status == validatorWithdrawalDone)) {
			return false
		}
	}
	return true // filter if no filter condition is met
}

func (a *ApiHandler) GetEthV1ValidatorAggregateAttestation(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	attDataRoot := r.URL.Query().Get("attestation_data_root")
	if attDataRoot == "" {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("attestation_data_root is required"))
	}
	slot := r.URL.Query().Get("slot")
	if slot == "" {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("slot is required"))
	}
	slotNum, err := strconv.ParseUint(slot, 10, 64)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("invalid slot: %w", err))
	}

	attDataRootHash := common.HexToHash(attDataRoot)
	att := a.aggregatePool.GetAggregatationByRoot(attDataRootHash)
	if att == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("attestation %s not found", attDataRoot))
	}
	if slotNum != att.Data.Slot {
		log.Debug("attestation slot does not match", "attestation_data_root", attDataRoot, "slot_inquire", slot)
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("attestation slot mismatch"))
	}

	return newBeaconResponse(att), nil
}

func (a *ApiHandler) GetEthV2ValidatorAggregateAttestation(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	attDataRoot := r.URL.Query().Get("attestation_data_root")
	if attDataRoot == "" {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("attestation_data_root is required"))
	}
	slot := r.URL.Query().Get("slot")
	if slot == "" {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("slot is required"))
	}
	slotNum, err := strconv.ParseUint(slot, 10, 64)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("invalid slot: %w", err))
	}
	committeeIndex := r.URL.Query().Get("committee_index")
	if committeeIndex == "" {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("committee_index is required"))
	}
	committeeIndexNum, err := strconv.ParseUint(committeeIndex, 10, 64)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("invalid committee_index: %w", err))
	}

	attDataRootHash := common.HexToHash(attDataRoot)
	version := a.ethClock.StateVersionByEpoch(slotNum / a.beaconChainCfg.SlotsPerEpoch)
	var att *solid.Attestation
	if version.Before(clparams.ElectraVersion) {
		att = a.aggregatePool.GetAggregatationByRoot(attDataRootHash)
	} else {
		att = a.aggregatePool.GetAggregatationByRootAndCommittee(attDataRootHash, slotNum, committeeIndexNum)
	}
	if att == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("attestation %s not found", attDataRoot))
	}
	if version.Before(clparams.ElectraVersion) && committeeIndexNum != att.Data.CommitteeIndex {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("attestation committee index mismatch"))
	}
	if slotNum != att.Data.Slot {
		log.Debug("attestation slot does not match", "attestation_data_root", attDataRoot, "slot_inquire", slot)
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("attestation slot mismatch"))
	}
	if err := a.refuseOptimisticBlock(att.Data.BeaconBlockRoot); err != nil {
		return nil, err
	}

	return newBeaconResponse(att).WithVersion(version), nil
}

func (a *ApiHandler) GetEthV1ValidatorIdentities(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	return a.validatorIdentities(r, nil)
}

func (a *ApiHandler) PostEthV1ValidatorIdentities(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ids, err := readOptionalValidatorIDs(w, r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	return a.validatorIdentities(r, ids)
}

func (a *ApiHandler) validatorIdentities(r *http.Request, ids []string) (*beaconhttp.BeaconResponse, error) {
	filter, err := parseValidatorIdentityFilter(ids)
	if err != nil {
		return nil, err
	}
	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	ctx := r.Context()
	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
	}
	defer tx.Rollback()
	if st, empty, err := a.stateAtEmptySlot(ctx, tx, blockId); err != nil {
		return nil, err
	} else if st != nil {
		return a.emptySlotResponse(newValidatorIdentities(st.Validators(), filter), empty), nil
	}
	blockRoot, httpStatus, err := a.blockRootFromStateId(tx, blockId)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(httpStatus, err)
	}
	var (
		validatorIdentities *solid.ListSSZ[*validatorIdentityResponse]
		isFinalized         bool
		isOptimistic        bool
	)
	if blockId.Head() {
		// If we are looking at the head, we can just read the validators from the head state
		if err := a.viewHeadStateWithIdentity(func(s *state.CachingBeaconState, root common.Hash, _ uint64) error {
			validatorIdentities = newValidatorIdentities(s.Validators(), filter)
			isOptimistic = a.forkchoiceStore.IsRootOptimistic(root)
			return nil
		}); err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
		}
		isFinalized = false
	} else {
		var validators *solid.ValidatorSet
		snRoTx := a.caplinStateSnapshots.View()
		defer snRoTx.Close()
		getter := state_accessors.GetValFnTxAndSnapshot(tx, snRoTx)
		slot, err := a.orLiveBlockSlot(tx, blockRoot)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
		} else if slot == nil {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("state not found"))
		}
		if *slot < a.forkchoiceStore.LowestAvailableSlot() {
			if err := requireCanonicalState(tx, *slot, blockRoot); err != nil {
				return nil, err
			}
			// If the slot is less than the lowest available slot, we need to read the validators from the historical state
			validators, err = a.stateReader.ReadValidatorsForHistoricalState(tx, getter, *slot)
			if err != nil {
				return nil, historicalValidatorsError(err)
			}
		} else {
			validators, err = a.forkchoiceStore.GetValidatorSet(blockRoot)
			if err != nil {
				return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
			}
		}
		isFinalized = *slot <= a.forkchoiceStore.FinalizedSlot()
		isOptimistic = a.forkchoiceStore.IsRootOptimistic(blockRoot)
		validatorIdentities = newValidatorIdentities(validators, filter)
	}
	if validatorIdentities == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("validators not found"))
	}

	return newBeaconResponse(validatorIdentities).
		WithOptimistic(isOptimistic).
		WithFinalized(isFinalized), nil
}

// validatorIdentityFilter holds the ids of a validator_identities request. Indices and
// public keys are kept apart so that public keys are matched against the validator
// set being served, not against the head state.
type validatorIdentityFilter struct {
	indices []uint64
	pubkeys map[common.Bytes48]struct{}
}

func parseValidatorIdentityFilter(ids []string) (*validatorIdentityFilter, error) {
	f := &validatorIdentityFilter{
		indices: make([]uint64, 0, len(ids)),
		pubkeys: make(map[common.Bytes48]struct{}),
	}
	for _, id := range ids {
		if idx, err := strconv.ParseUint(id, 10, 64); err == nil {
			f.indices = append(f.indices, idx)
			continue
		}
		var b48 common.Bytes48
		if err := b48.UnmarshalText([]byte(id)); err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("invalid validator id %q: %w", id, err))
		}
		f.pubkeys[b48] = struct{}{}
	}
	slices.Sort(f.indices)
	f.indices = slices.Compact(f.indices)
	return f, nil
}

func newValidatorIdentities(validators *solid.ValidatorSet, filter *validatorIdentityFilter) *solid.ListSSZ[*validatorIdentityResponse] {
	if validators == nil {
		return nil
	}
	validatorIdentities := solid.NewStaticListSSZ[*validatorIdentityResponse](validators.Length(), (&validatorIdentityResponse{}).EncodingSizeSSZ())
	appendIdentity := func(index uint64, v solid.ValidatorView) {
		validatorIdentities.Append(&validatorIdentityResponse{
			Index:           index,
			Pubkey:          v.PublicKey(),
			ActivationEpoch: v.ActivationEpoch(),
		})
	}
	indices := filter.indices
	if len(indices) > 0 && len(filter.pubkeys) == 0 {
		for _, idx := range indices {
			if idx >= uint64(validators.Length()) {
				break
			}
			appendIdentity(idx, validators.Get(int(idx)))
		}
		return validatorIdentities
	}
	validators.Range(func(i int, v solid.ValidatorView, _ int) bool {
		if len(filter.pubkeys) > 0 {
			if len(indices) > 0 && indices[0] == uint64(i) {
				indices = indices[1:]
			} else if _, ok := filter.pubkeys[v.PublicKey()]; !ok {
				return true
			}
		}
		appendIdentity(uint64(i), v)
		return true
	})
	return validatorIdentities
}

type validatorIdentityResponse struct {
	/* Example:
	{
		"index": "1",
		"pubkey": "0x93247f2209abcacf57b75a51dafae777f9dd38bc7053d1af526f220a7489a6d3a2753e5f3e8b1cfe39b56f43611df74a",
		"activation_epoch": "1"
	}
	*/
	Index           uint64         `json:"index,string"`
	Pubkey          common.Bytes48 `json:"pubkey"`
	ActivationEpoch uint64         `json:"activation_epoch,string"`
}

func (v *validatorIdentityResponse) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, v.Index, v.Pubkey[:], v.ActivationEpoch)
}

func (v *validatorIdentityResponse) DecodeSSZ(buf []byte, version int) error {
	// Don't care
	return errors.New("not implemented")
}

func (v *validatorIdentityResponse) EncodingSizeSSZ() int {
	return 48 + 8 + 8
}

func (v *validatorIdentityResponse) Clone() clonable.Clonable {
	// Don't care
	return &validatorIdentityResponse{}
}

func (v *validatorIdentityResponse) HashSSZ() ([32]byte, error) {
	// Don't care
	return [32]byte{}, errors.New("not implemented")
}

func historicalValidatorsError(err error) error {
	if errors.Is(err, state_accessors.ErrValidatorTableHistoryDisabled) {
		return beaconhttp.NewEndpointError(http.StatusNotFound, err)
	}
	return beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
}
