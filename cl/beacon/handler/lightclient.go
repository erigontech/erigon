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
	"net/http"
	"strings"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
)

const maxRequestLightClientUpdates = 128

func (a *ApiHandler) requireLightClient() *beaconhttp.EndpointError {
	if !a.beaconChainCfg.GetCurrentStateVersion(a.ethClock.GetCurrentEpoch()).HasLightClient() {
		return beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("light client is disabled for the current fork"))
	}
	return nil
}

func (a *ApiHandler) GetEthV1BeaconLightClientBootstrap(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	blockId, err := beaconhttp.BlockIdFromRequest(r)
	if err != nil {
		return nil, err
	}
	if err := a.requireLightClient(); err != nil {
		return nil, err
	}
	ctx := r.Context()
	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	root, err := a.rootFromBlockId(tx, blockId)
	if err != nil {
		return nil, err
	}

	bootstrap, ok := a.forkchoiceStore.GetLightClientBootstrap(root)
	if !ok {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("bootstrap object evicted"))
	}
	return newBeaconResponse(bootstrap).WithVersion(bootstrap.Header.Version()), nil
}

func (a *ApiHandler) GetEthV1BeaconLightClientOptimisticUpdate(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	if err := a.requireLightClient(); err != nil {
		return nil, err
	}
	update := a.forkchoiceStore.NewestLightClientUpdate()
	if update == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("no optimistic update loaded yet, try again later. it may take a few minutes for it to load"))
	}
	version := update.AttestedHeader.Version()
	return newBeaconResponse(&cltypes.LightClientOptimisticUpdate{
		AttestedHeader: update.AttestedHeader,
		SyncAggregate:  update.SyncAggregate,
		SignatureSlot:  update.SignatureSlot,
	}).WithVersion(version), nil
}

func (a *ApiHandler) GetEthV1BeaconLightClientFinalityUpdate(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	if err := a.requireLightClient(); err != nil {
		return nil, err
	}
	update := a.forkchoiceStore.NewestLightClientFinalityUpdate()
	if update == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("no finality update loaded yet, try again later. it may take a few minutes for it to load"))
	}
	version := update.AttestedHeader.Version()
	return newBeaconResponse(&cltypes.LightClientFinalityUpdate{
		AttestedHeader:  update.AttestedHeader,
		FinalizedHeader: update.FinalizedHeader,
		FinalityBranch:  update.FinalityBranch,
		SyncAggregate:   update.SyncAggregate,
		SignatureSlot:   update.SignatureSlot,
	}).WithVersion(version), nil
}

func (a *ApiHandler) GetEthV1BeaconLightClientUpdates(w http.ResponseWriter, r *http.Request) {
	startPeriod, err := beaconhttp.Uint64FromQueryParams(r, "start_period")
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	if startPeriod == nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("start_period is required")).WriteTo(w)
		return
	}
	count, err := beaconhttp.Uint64FromQueryParams(r, "count")
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	if count == nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("count is required")).WriteTo(w)
		return
	}

	if !beaconhttp.AcceptsJSON(strings.Join(r.Header.Values("Accept"), ",")) {
		beaconhttp.NewEndpointError(http.StatusNotAcceptable, errors.New("this endpoint only serves application/json")).WriteTo(w)
		return
	}
	w.Header().Set("Content-Type", "application/json")

	resp := []any{}
	if err := a.requireLightClient(); err != nil {
		if err := json.NewEncoder(w).Encode(resp); err != nil {
			beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
		}
		return
	}
	endPeriod := a.beaconChainCfg.SyncCommitteePeriod(a.ethClock.GetCurrentSlot()) + 1
	if *startPeriod < endPeriod && *count < endPeriod-*startPeriod {
		endPeriod = *startPeriod + *count
	}

	// The response holds the earliest known update and the consecutive ones after it: skip leading gaps, stop at the
	// next one.
	for _, update := range a.forkchoiceStore.GetLightClientUpdates(*startPeriod, endPeriod) {
		if update == nil {
			if len(resp) > 0 {
				break
			}
			continue
		}
		resp = append(resp, map[string]any{
			"data":    update,
			"version": clparams.ClVersionToString(update.AttestedHeader.Version()),
		})
		if len(resp) >= maxRequestLightClientUpdates {
			break
		}
	}

	if err := json.NewEncoder(w).Encode(resp); err != nil {
		beaconhttp.NewEndpointError(http.StatusInternalServerError, err).WriteTo(w)
		return
	}
}
