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

package state

import (
	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

// RemoveValidatorPQRegistration drops the PQ registration of the validator, if any.
func RemoveValidatorPQRegistration(s abstract.BeaconState, validatorIndex uint64) {
	if s.Version() < clparams.HezeVersion {
		return
	}
	registrations := s.GetValidatorPQRegistrations()
	if registrations.DeleteFunc(func(r *solid.ValidatorPQRegistration) bool { return r.ValidatorIndex == validatorIndex }) {
		s.SetValidatorPQRegistrations(registrations)
	}
}

// RemoveBuilderPQRegistration drops the PQ registration of the builder, if any.
func RemoveBuilderPQRegistration(s abstract.BeaconState, builderPubkey common.Bytes48) {
	if s.Version() < clparams.HezeVersion {
		return
	}
	registrations := s.GetBuilderPQRegistrations()
	if registrations.DeleteFunc(func(r *solid.BuilderPQRegistration) bool { return r.BuilderPubkey == builderPubkey }) {
		s.SetBuilderPQRegistrations(registrations)
	}
}
