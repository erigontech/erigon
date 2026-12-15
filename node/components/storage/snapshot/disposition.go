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
// Disposition is what this node decides about one namespace. Produce, Hold
// and Advertise are separate depths: a node may keep what it does not offer, offer
// what it fetched rather than built, and build what it offers to nobody.
type Disposition struct {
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
// DefaultDisposition produces, holds and offers everything, which is what
// every namespace did before a disposition could be expressed.
func DefaultDisposition() Disposition {
	return Disposition{Produce: FullHorizon, Hold: FullHorizon, Advertise: FullHorizon}
}

// TypeForName returns the type token a snapshot file's name carries: domains,
// standalone indices and block types all name one. QualifyType reads it as the
// namespace a disposition is keyed by and the type within it.
func TypeForName(name string) string {
	info, _, _ := snaptype.ParseFileName("", name)
	return info.TypeString
}

// Disposition returns the disposition for a namespace, defaulting for one
// never set.
func (inv *Inventory) Disposition(ns string) Disposition {
	inv.mu.RLock()
	defer inv.mu.RUnlock()
	if d, ok := inv.dispositions[ns]; ok {
		return d
	}
	return DefaultDisposition()
}

// SetDisposition replaces the disposition for a namespace.
func (inv *Inventory) SetDisposition(ns string, d Disposition) {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	if inv.dispositions == nil {
		inv.dispositions = make(map[string]Disposition, 1)
	}
	inv.dispositions[ns] = d
}

// spec:Lookup.a_private_holding_is_an_advertise_horizon_of_zero
//
// AdvertisesNamespace reports whether a namespace is offered to peers at all.
// Publication consults it so that a held namespace with an advertise horizon of
// zero stays private.
func (inv *Inventory) AdvertisesNamespace(ns string) bool {
	return inv.Disposition(ns).Advertise != NoHorizon
}

// spec:Lookup.types_of_one_namespace_share_a_document
//
// Advertises answers AdvertisesNamespace for the namespace a file's name
// belongs to, so withholding a namespace withholds every type in it.
func (inv *Inventory) Advertises(name string) bool {
	return inv.AdvertisesNamespace(NamespaceForName(name))
}
