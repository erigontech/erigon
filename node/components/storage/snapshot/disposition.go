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

package snapshot

import (
	"math"

	"github.com/erigontech/erigon/db/snaptype"
)

// Horizon is a depth from the tip, in transaction numbers.
type Horizon uint64

const (
	// NoHorizon reaches no coordinate. On Advertise it is the private case.
	NoHorizon Horizon = 0
	// FullHorizon reaches every coordinate.
	FullHorizon Horizon = math.MaxUint64
)

// spec:Lookup.Windows
// spec:Lookup.a_node_may_hold_past_what_it_offers
//
// RoleDisposition is what this node decides about one role. Produce, Hold and
// Advertise are separate depths: a node may keep what it does not offer, offer
// what it fetched rather than built, and build what it offers to nobody.
type RoleDisposition struct {
	Produce   Horizon
	Hold      Horizon
	Advertise Horizon

	// Accumulates is declared by the type: when set, producing any output
	// needs its inputs from the start, so a produce horizon cannot be
	// honoured by building only the window.
	Accumulates bool

	// RequireAttested refuses an offer that does not declare a vouching.
	RequireAttested bool
}

// spec:Lookup.one_window_is_a_legal_disposition
//
// DefaultRoleDisposition produces, holds and offers everything, which is what
// every role did before a disposition could be expressed.
func DefaultRoleDisposition() RoleDisposition {
	return RoleDisposition{Produce: FullHorizon, Hold: FullHorizon, Advertise: FullHorizon}
}

// RoleForName returns the role token a snapshot file's name carries, which is
// what a disposition is keyed by: domains, standalone indices and block types
// all name one.
func RoleForName(name string) string {
	info, _, _ := snaptype.ParseFileName("", name)
	return info.TypeString
}

// RoleDisposition returns the disposition for a role token, defaulting for one
// never set.
func (inv *Inventory) RoleDisposition(role string) RoleDisposition {
	inv.mu.RLock()
	defer inv.mu.RUnlock()
	if d, ok := inv.dispositions[role]; ok {
		return d
	}
	return DefaultRoleDisposition()
}

// SetRoleDisposition replaces the disposition for a role token.
func (inv *Inventory) SetRoleDisposition(role string, d RoleDisposition) {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	if inv.dispositions == nil {
		inv.dispositions = make(map[string]RoleDisposition, 1)
	}
	inv.dispositions[role] = d
}

// spec:Lookup.a_private_holding_is_an_advertise_horizon_of_zero
//
// AdvertisesRole reports whether a role is offered to peers at all.
// Publication consults it so that a held role with an advertise horizon of
// zero stays private.
func (inv *Inventory) AdvertisesRole(role string) bool {
	return inv.RoleDisposition(role).Advertise != NoHorizon
}

// Advertises answers AdvertisesRole for the role a file's name carries.
func (inv *Inventory) Advertises(name string) bool {
	return inv.AdvertisesRole(RoleForName(name))
}
