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

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

type ValidatorPreparationPayload struct {
	ValidatorIndex uint64         `json:"validator_index,string"`
	FeeRecipient   common.Address `json:"fee_recipient"`
}

func (p *ValidatorPreparationPayload) UnmarshalJSON(data []byte) error {
	var value struct {
		ValidatorIndex *uint64         `json:"validator_index,string"`
		FeeRecipient   *common.Address `json:"fee_recipient"`
	}
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	switch {
	case value.ValidatorIndex == nil:
		return errors.New("missing validator_index")
	case value.FeeRecipient == nil:
		return errors.New("missing fee_recipient")
	}
	*p = ValidatorPreparationPayload{ValidatorIndex: *value.ValidatorIndex, FeeRecipient: *value.FeeRecipient}
	return nil
}

func (a *ApiHandler) PostEthV1ValidatorPrepareBeaconProposal(w http.ResponseWriter, r *http.Request) {
	req, err := decodeValidatorObjectList[ValidatorPreparationPayload](w, r)
	if err != nil {
		beaconhttp.NewEndpointError(http.StatusBadRequest, err).WriteTo(w)
		return
	}
	registryLength, err := a.validatorRegistryLength()
	if err != nil && len(req) > 0 {
		beaconhttp.WrapEndpointError(err).WriteTo(w)
		return
	}
	for _, v := range req {
		if v.ValidatorIndex >= registryLength {
			continue
		}
		a.logger.Trace("[Caplin] Registered new proposer", "index", v.ValidatorIndex, "fee_recipient", v.FeeRecipient.String())
		a.validatorParams.SetFeeRecipient(v.ValidatorIndex, v.FeeRecipient)
	}
	w.WriteHeader(http.StatusOK)
}

func (a *ApiHandler) validatorRegistryLength() (uint64, error) {
	var length uint64
	err := a.syncedData.ViewHeadState(func(headState *state.CachingBeaconState) error {
		length = uint64(headState.ValidatorLength())
		return nil
	})
	return length, err
}
