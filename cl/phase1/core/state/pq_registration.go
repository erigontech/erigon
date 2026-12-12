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
	"github.com/erigontech/erigon/common"
)

// RemoveBuilderPQRegistration drops the PQ registration of the builder, if any, by moving the
// last entry into its place.
func RemoveBuilderPQRegistration(s abstract.BeaconState, builderPubkey common.Bytes48) {
	if s.Version() < clparams.HezeVersion {
		return
	}
	registrations := s.GetBuilderPQRegistrations()
	for i := range registrations.Len() {
		if registrations.Get(i).BuilderPubkey == builderPubkey {
			last := registrations.Len() - 1
			registrations.Set(i, registrations.Get(last))
			registrations.Truncate(last)
			s.SetBuilderPQRegistrations(registrations)
			return
		}
	}
}
