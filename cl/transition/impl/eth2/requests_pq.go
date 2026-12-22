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
	preregistrations := s.GetValidatorPreregistrations()
	if preregistrations.Len() >= clparams.PreregistrationsLimit || state.GetValidatorPreregistration(s, request.PubKey) != nil {
		return
	}
	if _, ok := s.ValidatorIndexByPubkey(state.PadXMSSPubkey(request.PubKey)); ok {
		return
	}
	if state.IsPendingValidatorPQ(s.GetPendingDeposits(), request.PubKey) {
		return
	}
	preregistrations.Append(&solid.ValidatorPreregistration{
		PubKey:                request.PubKey,
		WithdrawalCredentials: request.WithdrawalCredentials,
		VrfRoot:               request.VrfRoot,
		ExpiryEpoch:           state.Epoch(s) + s.BeaconConfig().PreregistrationExpiryEpochs,
	})
	s.SetValidatorPreregistrations(preregistrations)
}

func processBuilderPreregistrationRequest(s abstract.BeaconState, request *solid.BuilderPreregistrationRequest) {
	preregistrations := s.GetBuilderPreregistrations()
	if preregistrations.Len() >= clparams.PreregistrationsLimit ||
		state.GetBuilderPreregistration(s, request.PubKey) != nil ||
		state.IsBuilderPubkey(s, state.PadXMSSPubkey(request.PubKey)) {
		return
	}
	preregistrations.Append(&solid.BuilderPreregistration{
		PubKey:                request.PubKey,
		WithdrawalCredentials: request.WithdrawalCredentials,
		ExpiryEpoch:           state.Epoch(s) + s.BeaconConfig().PreregistrationExpiryEpochs,
	})
	s.SetBuilderPreregistrations(preregistrations)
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

func processSetSweepThresholdRequest(s abstract.BeaconState, request *solid.SetSweepThresholdRequest) error {
	index, ok := s.ValidatorIndexByPubkey(state.PadXMSSPubkey(request.PubKey))
	if !ok {
		return nil
	}
	validator, err := s.ValidatorForValidatorIndex(int(index))
	if err != nil {
		return err
	}
	balance, err := s.ValidatorBalance(int(index))
	if err != nil {
		return err
	}
	cfg := s.BeaconConfig()
	if validator.ExecutionAddress() != request.SourceAddress ||
		validator.ExitEpoch() != cfg.FarFutureEpoch ||
		validator.MaxEffectiveBalance() == request.Threshold ||
		request.Threshold < balance ||
		request.Threshold%cfg.EffectiveBalanceIncrement != 0 ||
		request.Threshold < cfg.MinActivationBalance ||
		request.Threshold > cfg.MaxEffectiveBalanceIzar {
		return nil
	}
	return s.SetMaxEffectiveBalanceForValidatorAtIndex(int(index), request.Threshold)
}
