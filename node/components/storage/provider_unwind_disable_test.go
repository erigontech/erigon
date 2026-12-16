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

package storage

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// Turning a namespace off is two statements about it at once: stop offering it,
// and stop making it. Offering it would promise a range nothing can supply, and
// going on making it above the cut would rebuild the very shape the cut left -
// a gap below, contiguous above.
func TestDisablingANamespaceStopsOfferingItAndMakingIt(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	require.True(t, inv.AdvertisesNamespace("rcache"), "offered by default")

	p := &Provider{Inventory: inv}
	p.withdrawNamespaces([]string{"rcache"})

	require.False(t, inv.AdvertisesNamespace("rcache"), "the offer is withdrawn")
	require.Equal(t, snapshot.NoHorizon, inv.Disposition("rcache").Produce,
		"and nothing goes on making it")
	require.True(t, inv.AdvertisesNamespace("logs"),
		"a namespace the unwind said nothing about is untouched")
}

// An unwind with nothing to turn off must not touch any disposition.
func TestAnUnwindWithNothingToDisableChangesNoDisposition(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	p := &Provider{Inventory: inv}
	p.withdrawNamespaces(nil)
	require.True(t, inv.AdvertisesNamespace("rcache"))
}

type disableRecorder struct {
	StateAggregator
	disabled []kv.Domain
}

func (d *disableRecorder) DisableDomain(domain kv.Domain) {
	d.disabled = append(d.disabled, domain)
}

// Withdrawing the offer stops peers asking for it; it does not stop this node
// writing. A namespace that goes on being written above the cut rebuilds the
// shape the cut left, so the domains it carries are turned off at the store.
func TestDisablingANamespaceTurnsOffTheDomainsItCarries(t *testing.T) {
	t.Parallel()
	agg := &disableRecorder{}
	p := &Provider{Inventory: snapshot.NewInventory(), Aggregator: agg}

	p.stopProducing([]string{"rcache"})
	require.Equal(t, []kv.Domain{kv.RCacheDomain}, agg.disabled)

	agg.disabled = nil
	p.stopProducing(nil)
	require.Empty(t, agg.disabled)
}

// The decision is taken while the unwind is planning and acted on after its
// commit, so the two have to be connected: a disable the planner reached and
// the finalize step never read would delete the files and leave the namespace
// offered and still being written.
func TestFinalizeUnwindActsOnTheDisablesThePlannerReached(t *testing.T) {
	t.Parallel()
	inv := snapshot.NewInventory()
	agg := &disableRecorder{}
	p := &Provider{snapDir: t.TempDir(), Inventory: inv, Aggregator: agg}
	p.pendingRegen = &pendingRegenState{disables: []string{"rcache"}}

	require.NoError(t, p.FinalizeUnwind())

	require.False(t, inv.AdvertisesNamespace("rcache"), "the offer is withdrawn")
	require.Equal(t, []kv.Domain{kv.RCacheDomain}, agg.disabled, "and the store stops writing it")
}
