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
// TypeDisposition is what this node decides about one snapshot type. Produce, Hold and
// Advertise are separate depths: a node may keep what it does not offer, offer
// what it fetched rather than built, and build what it offers to nobody.
type TypeDisposition struct {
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
// DefaultTypeDisposition produces, holds and offers everything, which is what
// every type did before a disposition could be expressed.
func DefaultTypeDisposition() TypeDisposition {
	return TypeDisposition{Produce: FullHorizon, Hold: FullHorizon, Advertise: FullHorizon}
}

// TypeForName returns the type token a snapshot file's name carries, which is
// what a disposition is keyed by: domains, standalone indices and block types
// all name one.
func TypeForName(name string) string {
	info, _, _ := snaptype.ParseFileName("", name)
	return info.TypeString
}

// TypeDisposition returns the disposition for a type token, defaulting for one
// never set.
func (inv *Inventory) TypeDisposition(typ string) TypeDisposition {
	inv.mu.RLock()
	defer inv.mu.RUnlock()
	if d, ok := inv.dispositions[typ]; ok {
		return d
	}
	return DefaultTypeDisposition()
}

// SetTypeDisposition replaces the disposition for a type token.
func (inv *Inventory) SetTypeDisposition(typ string, d TypeDisposition) {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	if inv.dispositions == nil {
		inv.dispositions = make(map[string]TypeDisposition, 1)
	}
	inv.dispositions[typ] = d
}

// spec:Lookup.a_private_holding_is_an_advertise_horizon_of_zero
//
// AdvertisesType reports whether a type is offered to peers at all.
// Publication consults it so that a held type with an advertise horizon of
// zero stays private.
func (inv *Inventory) AdvertisesType(typ string) bool {
	return inv.TypeDisposition(typ).Advertise != NoHorizon
}

// Advertises answers AdvertisesType for the type a file's name carries.
func (inv *Inventory) Advertises(name string) bool {
	return inv.AdvertisesType(TypeForName(name))
}
