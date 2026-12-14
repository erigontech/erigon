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
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

func syncCommitteeTestState(t *testing.T) *CachingBeaconState {
	t.Helper()
	indices := make([]uint64, 64)
	for i := range indices {
		indices[i] = uint64(i)
	}
	return stateWithValidators(t, indices...)
}

func syncCommitteeOf(aggregate common.Bytes48, members ...uint64) *solid.SyncCommittee {
	keys := make([]common.Bytes48, len(members))
	for i, member := range members {
		keys[i] = activeValidatorWithIndex(member).PublicKey()
	}
	return solid.NewSyncCommitteeFromParameters(keys, aggregate)
}

func reversedCommittee(c *solid.SyncCommittee) *solid.SyncCommittee {
	keys := c.GetCommittee()
	slices.Reverse(keys)
	return solid.NewSyncCommitteeFromParameters(keys, c.AggregatePublicKey())
}

func wantSyncCommitteeIndices(t *testing.T, s *CachingBeaconState, c *solid.SyncCommittee) []uint64 {
	t.Helper()
	want := make([]uint64, c.CommitteeSize())
	for i := range want {
		index, ok := s.ValidatorIndexByPubkey(c.PublicKeyAt(i))
		require.True(t, ok)
		want[i] = index
	}
	return want
}

func requireCommitteeIndices(t *testing.T, s *CachingBeaconState, want []uint64) {
	t.Helper()
	got, err := s.CurrentSyncCommitteeIndices()
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestCurrentSyncCommitteeIndicesReusedUntilCommitteeChanges(t *testing.T) {
	s := syncCommitteeTestState(t)
	aggregate := common.Bytes48{0xee}
	c1 := syncCommitteeOf(aggregate, 5, 3, 3, 60, 0, 17, 42, 9)
	c1r := reversedCommittee(c1)
	require.NoError(t, s.SetCurrentSyncCommittee(c1))
	requireCommitteeIndices(t, s, wantSyncCommitteeIndices(t, s, c1))

	c, err := s.Copy()
	require.NoError(t, err)
	idx := c.publicKeyIndices
	c.publicKeyIndices.base, c.publicKeyIndices.delta = nil, nil
	got, err := c.CurrentSyncCommitteeIndices()
	require.NoError(t, err)
	require.Equal(t, wantSyncCommitteeIndices(t, s, c1), got)

	got[0] = 999
	requireCommitteeIndices(t, c, wantSyncCommitteeIndices(t, s, c1))

	c.publicKeyIndices.base, c.publicKeyIndices.delta = idx.base, idx.delta
	require.NoError(t, c.SetCurrentSyncCommittee(c1r))
	requireCommitteeIndices(t, c, wantSyncCommitteeIndices(t, c, c1r))

	requireCommitteeIndices(t, s, wantSyncCommitteeIndices(t, s, c1))
}

func TestCurrentSyncCommitteeIndicesFollowRegistryReplacement(t *testing.T) {
	s := syncCommitteeTestState(t)
	c1 := syncCommitteeOf(common.Bytes48{0xee}, 5, 3, 3, 60, 0, 17, 42, 9)
	require.NoError(t, s.SetCurrentSyncCommittee(c1))
	requireCommitteeIndices(t, s, wantSyncCommitteeIndices(t, s, c1))

	reversed := make([]uint64, 64)
	for i := range reversed {
		reversed[i] = uint64(63 - i)
	}
	s.SetValidators(validatorSet(reversed...))
	got := wantSyncCommitteeIndices(t, s, c1)
	require.Equal(t, uint64(58), got[0])
	requireCommitteeIndices(t, s, got)

	s.SetValidatorAtIndex(60, activeValidatorWithIndex(99))
	_, err := s.CurrentSyncCommitteeIndices()
	require.EqualError(t, err, fmt.Sprintf("validator public key does not exist in state: %x", c1.PublicKeyAt(1)))
}

func TestCurrentSyncCommitteeIndicesUnknownKey(t *testing.T) {
	s := syncCommitteeTestState(t)
	c1 := syncCommitteeOf(common.Bytes48{0xee}, 5, 3, 3, 60, 0, 17, 42, 9)
	unknown := activeValidatorWithIndex(99).PublicKey()
	members := c1.GetCommittee()
	members[3] = unknown
	require.NoError(t, s.SetCurrentSyncCommittee(solid.NewSyncCommitteeFromParameters(members, common.Bytes48{0xee})))
	want := fmt.Sprintf("validator public key does not exist in state: %x", unknown)
	for range 2 {
		_, err := s.CurrentSyncCommitteeIndices()
		require.EqualError(t, err, want)
	}
	require.NoError(t, s.SetCurrentSyncCommittee(c1))
	requireCommitteeIndices(t, s, wantSyncCommitteeIndices(t, s, c1))
}

func TestCurrentSyncCommitteeIndicesConcurrentCopies(t *testing.T) {
	s := syncCommitteeTestState(t)
	aggregate := common.Bytes48{0xee}
	c1 := syncCommitteeOf(aggregate, 5, 3, 3, 60, 0, 17, 42, 9)
	c1r := reversedCommittee(c1)
	require.NoError(t, s.SetCurrentSyncCommittee(c1))
	wantC1 := wantSyncCommitteeIndices(t, s, c1)
	wantC1r := wantSyncCommitteeIndices(t, s, c1r)
	requireCommitteeIndices(t, s, wantC1)
	copies := make([]*CachingBeaconState, 8)
	for i := range copies {
		var err error
		copies[i], err = s.Copy()
		require.NoError(t, err)
	}

	var wg sync.WaitGroup
	failures := make(chan string, 9)
	run := func(target *CachingBeaconState, want []uint64) {
		defer wg.Done()
		for range 100 {
			got, err := target.CurrentSyncCommitteeIndices()
			if err != nil || !slices.Equal(got, want) {
				failures <- fmt.Sprintf("got %v, err %v, want %v", got, err, want)
				return
			}
		}
	}
	for i, c := range copies {
		want := wantC1
		if i >= 4 {
			require.NoError(t, c.SetCurrentSyncCommittee(c1r.Copy()))
			want = wantC1r
		}
		wg.Add(1)
		go run(c, want)
	}
	wg.Add(1)
	go run(s, wantC1)
	wg.Wait()
	close(failures)
	for failure := range failures {
		t.Error(failure)
	}
}

func TestCurrentSyncCommitteeIndicesDuplicateAppend(t *testing.T) {
	s := syncCommitteeTestState(t)
	c1 := syncCommitteeOf(common.Bytes48{0xee}, 5, 3, 3, 60, 0, 17, 42, 9)
	require.NoError(t, s.SetCurrentSyncCommittee(c1))
	requireCommitteeIndices(t, s, wantSyncCommitteeIndices(t, s, c1))

	require.NoError(t, s.AddValidator(activeValidatorWithIndex(3), 32_000_000_000))
	want := wantSyncCommitteeIndices(t, s, c1)
	require.Equal(t, []uint64{5, 64, 64, 60, 0, 17, 42, 9}, want)
	requireCommitteeIndices(t, s, want)
}

func TestCurrentSyncCommitteeIndicesSamePrefixMember(t *testing.T) {
	s := syncCommitteeTestState(t)
	require.NoError(t, s.AddValidator(collidingValidator(5, 1), 32_000_000_000))
	aggregate := common.Bytes48{0xee}
	c1 := syncCommitteeOf(aggregate, 5, 3, 3, 60, 0, 17, 42, 9)
	require.NoError(t, s.SetCurrentSyncCommittee(c1))
	requireCommitteeIndices(t, s, wantSyncCommitteeIndices(t, s, c1))

	members := c1.GetCommittee()
	members[0] = collidingValidator(5, 1).PublicKey()
	c2 := solid.NewSyncCommitteeFromParameters(members, aggregate)
	require.NoError(t, s.SetCurrentSyncCommittee(c2))
	want := wantSyncCommitteeIndices(t, s, c2)
	require.Equal(t, uint64(64), want[0])
	requireCommitteeIndices(t, s, want)
}

func TestCurrentSyncCommitteeIndicesInPlaceCommitteeMutation(t *testing.T) {
	s := syncCommitteeTestState(t)
	c1 := syncCommitteeOf(common.Bytes48{0xee}, 5, 3, 3, 60, 0, 17, 42, 9)
	c1r := reversedCommittee(c1)
	require.NoError(t, s.SetCurrentSyncCommittee(c1))
	requireCommitteeIndices(t, s, wantSyncCommitteeIndices(t, s, c1))

	s.CurrentSyncCommittee().SetCommittee(c1r.GetCommittee())
	requireCommitteeIndices(t, s, wantSyncCommitteeIndices(t, s, c1r))
}

func TestCurrentSyncCommitteeIndicesMissResultIsCallerOwned(t *testing.T) {
	s := syncCommitteeTestState(t)
	c1 := syncCommitteeOf(common.Bytes48{0xee}, 5, 3, 3, 60, 0, 17, 42, 9)
	require.NoError(t, s.SetCurrentSyncCommittee(c1))
	first, err := s.CurrentSyncCommitteeIndices()
	require.NoError(t, err)
	first[0] = 999
	requireCommitteeIndices(t, s, wantSyncCommitteeIndices(t, s, c1))
}
