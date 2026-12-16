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

type stubHistory struct {
	coverageStart map[kv.Domain]uint64
	firstRecord   map[kv.Domain]uint64
}

func (s stubHistory) HistoryCoverageStart(d kv.Domain) uint64 { return s.coverageStart[d] }
func (s stubHistory) HistoryStartFrom(d kv.Domain) (uint64, error) {
	return s.firstRecord[d], nil
}

// A prune floor sits on a step boundary, and the txNum of the first record
// above it belongs to the step below, so no domain records a change on the
// floor itself. Asking where the first record sits therefore reports the
// target uncovered when the level covers it, and the file is removed instead
// of regenerated.
func TestOwnHistoryAsksWhatTheLevelCoversNotItsFirstRecord(t *testing.T) {
	t.Parallel()
	const target = 1_000
	probe := stubHistory{
		coverageStart: map[kv.Domain]uint64{kv.AccountsDomain: target - 1},
		firstRecord:   map[kv.Domain]uint64{kv.AccountsDomain: target + 50},
	}

	c := unwindConditions(probe, target-1)
	require.True(t, c.OwnHistory(kv.AccountsDomain.String()),
		"the level covers the target even though its first record is above it")
}

// A map that runs as-of reads the state history over the range, so the read is
// answered only when every state domain covers it: one short leaves the
// re-execution unable to read the state at some position in the range.
func TestTheStateHistoryReadNeedsEveryStateDomain(t *testing.T) {
	t.Parallel()
	const target = 1_000
	covered := map[kv.Domain]uint64{}
	for _, d := range kv.StateDomains {
		covered[d] = target - 1
	}
	c := unwindConditions(stubHistory{coverageStart: covered}, target-1)
	require.True(t, c.Held(snapshot.Read{Namespace: snapshot.NamespaceDomains, History: true}))
	require.True(t, c.Held(snapshot.Read{Namespace: snapshot.NamespaceBlocks}),
		"a state unwind does not take the blocks away")

	covered[kv.StorageDomain] = target + 1
	c = unwindConditions(stubHistory{coverageStart: covered}, target-1)
	require.False(t, c.Held(snapshot.Read{Namespace: snapshot.NamespaceDomains, History: true}))
}

// An unwind invalidates a range below the tip, which is the one place a
// producer that extends its own frontier cannot reach.
func TestAnUnwindIsNeverAtTheFrontier(t *testing.T) {
	t.Parallel()
	c := unwindConditions(stubHistory{}, 1_000)
	require.False(t, c.AtFrontier)
}
