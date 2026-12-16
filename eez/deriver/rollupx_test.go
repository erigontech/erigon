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

package deriver

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/protocol"
)

// TestSettlementEffectsRetunedDispatch takes the outbound hosts from the
// boundary the cross-chain transactions give, whatever immediate count the
// batch dispatches with, and places applied entries by their index.
func TestSettlementEffectsRetunedDispatch(t *testing.T) {
	const rollupID = 1
	update := func(current, next byte) []protocol.RollupUpdate {
		return []protocol.RollupUpdate{{RollupID: rollupID, EtherDelta: new(big.Int), CurrentRoot: common.Hash{current}, NewRoot: common.Hash{next}}}
	}
	proxy := common.Hash{0xaa}
	seed := protocol.L1EntrySeed(update(4, 4), proxy)
	lookup := protocol.ExecutionEntry{RollupUpdates: update(4, 4), ProxyEntryHash: proxy, DestinationRollupID: rollupID, RollingHash: seed.Sum()}
	require.True(t, protocol.IsLookupOnly(&lookup, rollupID))
	b := &protocol.ProofSystemBatch{
		Entries: []protocol.ExecutionEntry{
			{RollupUpdates: update(1, 2)},
			{RollupUpdates: update(2, 3)},
			{RollupUpdates: update(3, 4), ProxyEntryHash: common.Hash{1}},
			lookup,
			{RollupUpdates: update(4, 5), ProxyEntryHash: common.Hash{2}},
		},
		ImmediateEntryCount: big.NewInt(3),
	}
	hosts, inbound, effects := settlementEffects(b, rollupID, 2)
	require.Len(t, hosts, 1)
	require.Len(t, inbound, 2)
	require.Equal(t, []int{1, 2, 4}, effects)

	// Attribution ranks entry 2 among the outbound entries of the
	// immediate count; its position is still the first inbound effect.
	s := &protocol.Settlement{Applied: []protocol.AppliedEntry{
		{Index: 2, Role: protocol.RoleOutbound, Ordinal: 1},
		{Index: 4, Role: protocol.RoleInbound},
	}}
	skip, take, err := producing(s, effects)
	require.NoError(t, err)
	require.Equal(t, [2]int{1, 2}, [2]int{skip, take})
	s.Applied = append(s.Applied, protocol.AppliedEntry{Index: 3, Role: protocol.RoleInbound})
	_, _, err = producing(s, effects)
	require.Error(t, err, "a lookup is no effect")
}
