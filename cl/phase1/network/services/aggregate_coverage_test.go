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

package services

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
)

func coverageEntries(s *seenAggregators, epoch uint64) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	entries := 0
	bucket, ok := s.byEpoch[epoch]
	if !ok {
		return 0
	}
	for _, bits := range bucket.coverage {
		entries += len(bits)
	}
	return entries
}

func newTestSeenAggregators() *seenAggregators {
	return newSeenAggregators(validatorVoteEpochs(&clparams.MainnetBeaconConfig, &clparams.NetworkConfig{AttestationPropagationSlotRange: 32}))
}

func singleBit(length, i int) []byte { return bitlistOf(length, i).Bytes() }

func (s *seenAggregators) admitRoot(key seenAggregateIndex, root common.Hash) error {
	return s.admit(key, root, aggregateCoverageKey{}, singleBit(8, 0), true)
}

func TestSeenAggregatorsKeepOnlyMaximalCoverage(t *testing.T) {
	s := newTestSeenAggregators()
	key := aggregateCoverageKey{dataRoot: common.Hash{1}}
	admit := func(aggregator uint64, bits ...int) error {
		return s.admit(seenAggregateIndex{epoch: 5, index: aggregator}, common.Hash{}, key, bitlistOf(8, bits...).Bytes(), false)
	}
	require.NoError(t, admit(1, 0))
	require.NoError(t, admit(2, 1))
	require.Equal(t, 2, coverageEntries(s, 5))
	require.NoError(t, admit(3, 0, 1))
	require.Equal(t, 1, coverageEntries(s, 5))
	require.NoError(t, admit(4, 2))
	require.Equal(t, 2, coverageEntries(s, 5))
	require.True(t, s.covered(5, key, bitlistOf(8, 0).Bytes()))
	require.False(t, s.covered(5, key, bitlistOf(8, 0, 2).Bytes()))
	require.False(t, s.covered(5, aggregateCoverageKey{dataRoot: common.Hash{2}}, bitlistOf(8, 0).Bytes()))
	require.False(t, s.covered(5, aggregateCoverageKey{dataRoot: common.Hash{1}, committeeIndex: 1}, bitlistOf(8, 0).Bytes()))
}

func TestSeenAggregatorsCoverageComparesLogicalLength(t *testing.T) {
	s := newTestSeenAggregators()
	key := aggregateCoverageKey{dataRoot: common.Hash{1}}
	stored, shorter := bitlistOf(9, 0, 8).Bytes(), bitlistOf(8, 0).Bytes()
	require.Len(t, shorter, len(stored))
	require.NoError(t, s.admit(seenAggregateIndex{epoch: 5, index: 1}, common.Hash{}, key, stored, false))
	require.False(t, s.covered(5, key, shorter))
}

func TestSeenAggregatorsImmediateCoveredAdmissionKeepsSingleEntry(t *testing.T) {
	s := newTestSeenAggregators()
	key := aggregateCoverageKey{dataRoot: common.Hash{1}}
	require.NoError(t, s.admit(seenAggregateIndex{epoch: 5, index: 1}, common.Hash{}, key, bitlistOf(8, 0, 1, 2).Bytes(), false))
	require.NoError(t, s.admit(seenAggregateIndex{epoch: 5, index: 2}, common.Hash{9}, key, bitlistOf(8, 0).Bytes(), true))
	require.Equal(t, 1, coverageEntries(s, 5))
	for _, bit := range []int{0, 1, 2} {
		require.True(t, s.covered(5, key, singleBit(8, bit)))
	}
	require.True(t, s.covered(5, key, bitlistOf(8, 0, 1, 2).Bytes()))
	_, seen := s.peek(seenAggregateIndex{epoch: 5, index: 2})
	require.True(t, seen)
}

func TestSeenAggregatorsCoverageCopiesBits(t *testing.T) {
	s := newTestSeenAggregators()
	key := aggregateCoverageKey{dataRoot: common.Hash{1}}
	bits := bitlistOf(8, 0, 1).Bytes()
	require.NoError(t, s.admit(seenAggregateIndex{epoch: 5, index: 1}, common.Hash{}, key, bits, false))
	bits[0] = 0
	require.True(t, s.covered(5, key, bitlistOf(8, 0, 1).Bytes()))
}

func TestSeenAggregatorsAdmitsOneAggregatePerAggregatorAndEpoch(t *testing.T) {
	s := newTestSeenAggregators()
	key := aggregateCoverageKey{dataRoot: common.Hash{1}}
	require.NoError(t, s.admit(seenAggregateIndex{epoch: 5, index: 1}, common.Hash{}, key, singleBit(8, 0), false))
	err := s.admit(seenAggregateIndex{epoch: 5, index: 1}, common.Hash{}, key, singleBit(8, 1), false)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
	require.False(t, s.covered(5, key, singleBit(8, 1)))

	err = s.admit(seenAggregateIndex{epoch: 5, index: 2}, common.Hash{}, key, singleBit(8, 0), false)
	require.ErrorIs(t, err, ErrAggregateAlreadyCovered)
	_, seen := s.peek(seenAggregateIndex{epoch: 5, index: 2})
	require.False(t, seen)
}

func TestSeenAggregatorsKeepEveryDistinctAggregatorsEntry(t *testing.T) {
	s := newTestSeenAggregators()
	key := aggregateCoverageKey{dataRoot: common.Hash{1}}
	const aggregators = 40
	for i := range aggregators {
		require.NoError(t, s.admit(seenAggregateIndex{epoch: 5, index: uint64(i)}, common.Hash{}, key, singleBit(aggregators, i), false))
		require.LessOrEqual(t, coverageEntries(s, 5), i+1)
	}
	require.Equal(t, aggregators, coverageEntries(s, 5))
	for i := range aggregators {
		require.True(t, s.covered(5, key, singleBit(aggregators, i)))
	}
}

func TestSeenAggregatorsCoverageExpiresWithItsEpoch(t *testing.T) {
	s := newTestSeenAggregators()
	key := aggregateCoverageKey{dataRoot: common.Hash{1}}
	require.NoError(t, s.admit(seenAggregateIndex{epoch: 5, index: 1}, common.Hash{}, key, singleBit(8, 0), false))
	require.NoError(t, s.admit(seenAggregateIndex{epoch: 6, index: 1}, common.Hash{}, key, singleBit(8, 0), false))
	require.True(t, s.covered(5, key, singleBit(8, 0)))
	require.NoError(t, s.admit(seenAggregateIndex{epoch: 8, index: 1}, common.Hash{}, key, singleBit(8, 0), false))
	require.Len(t, s.byEpoch, 2)
	require.False(t, s.covered(5, key, singleBit(8, 0)))
	require.True(t, s.covered(6, key, singleBit(8, 0)))

	err := s.admit(seenAggregateIndex{epoch: 5, index: 2}, common.Hash{}, key, singleBit(8, 1), false)
	require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
}

func TestSeenAggregatorsImmediateAdmissionIgnoresCoverageButRecords(t *testing.T) {
	s := newTestSeenAggregators()
	key := aggregateCoverageKey{dataRoot: common.Hash{1}}
	require.NoError(t, s.admit(seenAggregateIndex{epoch: 5, index: 1}, common.Hash{}, key, singleBit(8, 0), false))
	root := common.Hash{9}
	require.NoError(t, s.admit(seenAggregateIndex{epoch: 5, index: 2}, root, key, singleBit(8, 0), true))
	recorded, ok := s.peek(seenAggregateIndex{epoch: 5, index: 2})
	require.True(t, ok)
	require.Equal(t, root, recorded)

	err := s.admit(seenAggregateIndex{epoch: 5, index: 2}, root, key, singleBit(8, 0), true)
	require.ErrorIs(t, err, ErrAggregatorAlreadySeen)
}
