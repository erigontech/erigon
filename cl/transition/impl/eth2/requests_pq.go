// Copyright 2026 The Erigon Authors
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

package eth2

import (
	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

func processValidatorPreregistrationRequest(s abstract.BeaconState, request *solid.ValidatorPreregistrationRequest) {
	pubkey := request.PubKey
	if state.GetActiveValidatorPreregistration(s, pubkey) != nil {
		return
	}
	if _, ok := s.ValidatorIndexByPubkey(state.PadXMSSPubkey(pubkey)); ok {
		return
	}
	if state.IsPendingValidatorPQ(s.GetPendingDeposits(), pubkey) {
		return
	}
	preregistrations := s.GetValidatorPreregistrations()
	if !hasPreregistrationCapacity(s, preregistrations.Len(), func(i int) uint64 { return preregistrations.Get(i).ExpirySlot }) {
		return
	}
	preregistration := &solid.ValidatorPreregistration{
		PubKey:                pubkey,
		WithdrawalCredentials: request.WithdrawalCredentials,
		VrfRoot:               request.VrfRoot,
		ExpirySlot:            s.Slot() + clparams.PreregistrationExpirySlots,
	}
	if index, ok := state.GetValidatorPreregistrationIndex(s, pubkey); ok {
		preregistrations.Set(index, preregistration)
	} else {
		preregistrations.Append(preregistration)
	}
	s.SetValidatorPreregistrations(preregistrations)
}

func processBuilderPreregistrationRequest(s abstract.BeaconState, request *solid.BuilderPreregistrationRequest) {
	pubkey := request.PubKey
	if state.GetActiveBuilderPreregistration(s, pubkey) != nil {
		return
	}
	if state.IsBuilderPubkey(s, state.PadXMSSPubkey(pubkey)) {
		return
	}
	preregistrations := s.GetBuilderPreregistrations()
	if !hasPreregistrationCapacity(s, preregistrations.Len(), func(i int) uint64 { return preregistrations.Get(i).ExpirySlot }) {
		return
	}
	preregistration := &solid.BuilderPreregistration{
		PubKey:                pubkey,
		WithdrawalCredentials: request.WithdrawalCredentials,
		ExpirySlot:            s.Slot() + clparams.PreregistrationExpirySlots,
	}
	if index, ok := state.GetBuilderPreregistrationIndex(s, pubkey); ok {
		preregistrations.Set(index, preregistration)
	} else {
		preregistrations.Append(preregistration)
	}
	s.SetBuilderPreregistrations(preregistrations)
}

// hasPreregistrationCapacity counts only active records, so the timing of the expiry sweep does not affect admission.
func hasPreregistrationCapacity(s abstract.BeaconState, length int, expirySlot func(int) uint64) bool {
	active := 0
	for i := range length {
		if state.IsActivePreregistration(s, expirySlot(i)) {
			active++
		}
	}
	return active < clparams.PreregistrationsLimit
}

func processVoluntaryExitRequest(s abstract.BeaconState, request *solid.VoluntaryExitRequest) error {
	index, ok := s.ValidatorIndexByPubkey(state.PadXMSSPubkey(request.PubKey))
	if !ok {
		return nil
	}
	validator, err := s.ValidatorForValidatorIndex(int(index))
	if err != nil {
		return err
	}
	cfg := s.BeaconConfig()
	currentEpoch := state.Epoch(s)
	if !validator.Active(currentEpoch) ||
		validator.ExitEpoch() != cfg.FarFutureEpoch ||
		currentEpoch < validator.ActivationEpoch()+cfg.ShardCommitteePeriod ||
		GetPendingBalanceToWithdraw(s, index) != 0 {
		return nil
	}
	return s.InitiateValidatorExit(index)
}
