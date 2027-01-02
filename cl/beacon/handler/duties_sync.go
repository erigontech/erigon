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
	"cmp"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

type syncDutyResponse struct {
	Pubkey                         common.Bytes48 `json:"pubkey"`
	ValidatorIndex                 uint64         `json:"validator_index,string"`
	ValidatorSyncCommitteeIndicies []string       `json:"validator_sync_committee_indices"`
}

var errSyncCommitteeDisabled = errors.New("sync committees are disabled")

func (a *ApiHandler) requireSyncCommittee(epoch uint64) *beaconhttp.EndpointError {
	if !a.beaconChainCfg.GetCurrentStateVersion(epoch).HasSyncCommittee() {
		return beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("%w at epoch %d", errSyncCommitteeDisabled, epoch))
	}
	return nil
}

func (a *ApiHandler) getSyncDuties(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	epoch, err := beaconhttp.EpochFromRequest(r)
	if err != nil {
		return nil, cmp.Or(a.refuseLaggingHead(), err)
	}
	currentEpoch := a.ethClock.GetCurrentEpoch()
	forkErr := cmp.Or(a.requireSyncCommittee(currentEpoch), a.requireSyncCommittee(epoch))
	if forkErr == nil {
		if err := a.refuseLaggingHead(); err != nil {
			return nil, err
		}
	}

	// compute the sync committee period
	period := epoch / a.beaconChainCfg.EpochsPerSyncCommitteePeriod
	if period > currentEpoch/a.beaconChainCfg.EpochsPerSyncCommitteePeriod+1 {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("sync duties: epoch %d is too far in the future", epoch))
	}

	var idxsStr []string
	if err := readJSONBody(w, r, maxValidatorListRequestSize, &idxsStr); err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("could not decode request body: %w. request body is required", err))
	}
	if forkErr != nil {
		return nil, forkErr
	}
	if len(idxsStr) == 0 {
		return newBeaconResponse([]string{}).WithOptimistic(a.forkchoiceStore.IsHeadOptimistic()), nil
	}
	duplicates := map[int]struct{}{}
	// convert the request to uint64
	idxs := make([]uint64, 0, len(idxsStr))
	for _, idxStr := range idxsStr {

		idx, err := strconv.ParseUint(idxStr, 10, 64)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("could not parse validator index: %w", err))
		}
		if _, ok := duplicates[int(idx)]; ok {
			continue
		}
		idxs = append(idxs, idx)
		duplicates[int(idx)] = struct{}{}
	}

	tx, err := a.indiciesDB.BeginRo(r.Context())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	periodStartSlot := period * a.beaconChainCfg.SlotsPerEpoch * a.beaconChainCfg.EpochsPerSyncCommitteePeriod

	// Now try reading the sync committee
	syncCommittee, _, ok := a.forkchoiceStore.GetSyncCommittees(period)
	if !ok {
		_, syncCommittee, ok = a.forkchoiceStore.GetSyncCommittees(period - 1)
	}
	snRoTx := a.caplinStateSnapshots.View()
	defer snRoTx.Close()
	// Read them from the archive node if we do not have them in the fast-access storage
	if !ok {
		syncCommittee, err = state_accessors.ReadCurrentSyncCommittee(
			state_accessors.GetValFnTxAndSnapshot(tx, snRoTx),
			periodStartSlot,
		)
		if syncCommittee == nil {
			log.Warn("could not find sync committee for epoch", "epoch", epoch, "period", period)
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not find sync committee for epoch %d", epoch))
		}
		if err != nil {
			return nil, err
		}
	}

	if syncCommittee == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not find sync committee for epoch %d", epoch))
	}
	// Now we have the sync committee, we can initialize our response set
	dutiesSet := map[uint64]*syncDutyResponse{}
	for _, idx := range idxs {
		publicKey, err := a.syncedData.ValidatorPublicKeyByIndex(int(idx))
		if err != nil {
			return nil, err
		}
		if publicKey == (common.Bytes48{}) {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not find validator with index %d", idx))
		}
		dutiesSet[idx] = &syncDutyResponse{
			Pubkey:         publicKey,
			ValidatorIndex: idx,
		}
	}
	// Now we can iterate over the sync committee and fill the response
	for idx, committeeParticipantPublicKey := range syncCommittee.GetCommittee() {
		committeeParticipantIndex, found, err := a.syncedData.ValidatorIndexByPublicKey(committeeParticipantPublicKey)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not find validator with public key %x: %w", committeeParticipantPublicKey, err))
		}
		if _, ok := dutiesSet[committeeParticipantIndex]; !found || !ok {
			continue
		}
		dutiesSet[committeeParticipantIndex].ValidatorSyncCommitteeIndicies = append(
			dutiesSet[committeeParticipantIndex].ValidatorSyncCommitteeIndicies,
			strconv.FormatUint(uint64(idx), 10),
		)
	}
	// Now we can convert the map to a slice
	duties := make([]*syncDutyResponse, 0, len(dutiesSet))
	for _, duty := range dutiesSet {
		if len(duty.ValidatorSyncCommitteeIndicies) == 0 {
			continue
		}
		duties = append(duties, duty)
	}
	slices.SortFunc(duties, func(a, b *syncDutyResponse) int {
		return cmp.Compare(a.ValidatorIndex, b.ValidatorIndex)
	})

	return newBeaconResponse(duties).WithOptimistic(a.forkchoiceStore.IsHeadOptimistic()), nil
}
