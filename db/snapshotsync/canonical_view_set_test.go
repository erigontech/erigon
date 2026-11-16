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

package snapshotsync

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snapcfg"
)

const (
	acctKV   = "domain/v1.0-accounts.0-1.kv"
	acctBT   = "accessor/v1.0-accounts.0-1.bt"
	acctKVEI = "accessor/v1.0-accounts.0-1.kvei"
)

// acctSet declares the three members of the accounts set above and
// leaves every other name a set of its own.
func acctSet(name string) ([]string, bool) {
	switch name {
	case acctKV, acctBT, acctKVEI:
		return []string{acctKV, acctBT, acctKVEI}, true
	}
	return nil, false
}

// A primary whose accessors nobody advertises must not become canonical
// on its own: a reader that follows it has nothing to read it with.
func TestCanonicalView_PromotesTheWholeSetOrNothing(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	v.SetMembership(acctSet)

	half := items(acctKV, "h-kv")
	v.Observe(issuer(1), half, viewT0)
	v.Observe(issuer(2), half, viewT0)

	require.False(t, canonicalHas(v, acctKV, "h-kv"),
		"a primary with no accessor beside it must not be canonical")
}

// The converse, so the rule cannot be satisfied by refusing to promote
// anything: a complete set over the floor promotes every member.
func TestCanonicalView_CompleteSetPromotesEveryMember(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	v.SetMembership(acctSet)

	whole := items(acctKV, "h-kv", acctBT, "h-bt", acctKVEI, "h-kvei")
	v.Observe(issuer(1), whole, viewT0)
	v.Observe(issuer(2), whole, viewT0)

	require.True(t, canonicalHas(v, acctKV, "h-kv"))
	require.True(t, canonicalHas(v, acctBT, "h-bt"))
	require.True(t, canonicalHas(v, acctKVEI, "h-kvei"))
}

// One member short of the floor holds back the members that reached it:
// quorum is a property of the set, not of each name separately.
func TestCanonicalView_OneLaggingMemberHoldsTheSet(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	v.SetMembership(acctSet)

	whole := items(acctKV, "h-kv", acctBT, "h-bt", acctKVEI, "h-kvei")
	v.Observe(issuer(1), whole, viewT0)
	v.Observe(issuer(2), items(acctKV, "h-kv", acctBT, "h-bt"), viewT0)

	require.False(t, canonicalHas(v, acctKV, "h-kv"),
		"the .kvei is one issuer short, so no member of the set is canonical")
	require.False(t, canonicalHas(v, acctBT, "h-bt"))
}
