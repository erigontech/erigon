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

	"github.com/erigontech/erigon/cl/clparams"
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

var syncCommitteeMembers = []uint64{5, 3, 3, 60, 0, 17, 42, 9}

func reversedMembers() []uint64 {
	reversed := slices.Clone(syncCommitteeMembers)
	slices.Reverse(reversed)
	return reversed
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

func requireCommitteeIndices(t *testing.T, s *CachingBeaconState, want []uint64) {
	t.Helper()
	got, err := s.CurrentSyncCommitteeIndices()
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestCurrentSyncCommitteeIndicesDisabled(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.IzarVersion} {
		t.Run(version.String(), func(t *testing.T) {
			s := syncCommitteeTestState(t)
			s.SetVersion(clparams.HezeVersion)
			require.NoError(t, s.SetCurrentSyncCommittee(syncCommitteeOf(common.Bytes48{1}, syncCommitteeMembers...)))
			requireCommitteeIndices(t, s, syncCommitteeMembers)

			s.SetVersion(version)
			indices, err := s.CurrentSyncCommitteeIndices()
			require.ErrorIs(t, err, ErrSyncCommitteeNotInState, "got indices %v", indices)
			require.Nil(t, indices)
		})
	}
}

func TestCurrentSyncCommitteeIndicesReusedUntilCommitteeChanges(t *testing.T) {
	s := syncCommitteeTestState(t)
	aggregate := common.Bytes48{0xee}
	c1 := syncCommitteeOf(aggregate, syncCommitteeMembers...)
	c1r := reversedCommittee(c1)
	require.NoError(t, s.SetCurrentSyncCommittee(c1))
	requireCommitteeIndices(t, s, syncCommitteeMembers)

	c, err := s.Copy()
	require.NoError(t, err)
	idx := c.publicKeyIndices
	c.publicKeyIndices.base, c.publicKeyIndices.delta = nil, nil
	got, err := c.CurrentSyncCommitteeIndices()
	require.NoError(t, err)
	require.Equal(t, syncCommitteeMembers, got)

	c.publicKeyIndices.base, c.publicKeyIndices.delta = idx.base, idx.delta
	require.NoError(t, c.SetCurrentSyncCommittee(c1r))
	requireCommitteeIndices(t, c, reversedMembers())

	requireCommitteeIndices(t, s, syncCommitteeMembers)
}

func TestCurrentSyncCommitteeIndicesFollowRegistryReplacement(t *testing.T) {
	s := syncCommitteeTestState(t)
	c1 := syncCommitteeOf(common.Bytes48{0xee}, syncCommitteeMembers...)
	require.NoError(t, s.SetCurrentSyncCommittee(c1))
	requireCommitteeIndices(t, s, syncCommitteeMembers)

	reversed := make([]uint64, 64)
	for i := range reversed {
		reversed[i] = uint64(63 - i)
	}
	s.SetValidators(validatorSet(reversed...))
	want := make([]uint64, len(syncCommitteeMembers))
	for i, member := range syncCommitteeMembers {
		want[i] = 63 - member
	}
	requireCommitteeIndices(t, s, want)

	s.SetValidatorAtIndex(60, activeValidatorWithIndex(99))
	_, err := s.CurrentSyncCommitteeIndices()
	require.EqualError(t, err, fmt.Sprintf("validator public key does not exist in state: %x", c1.PublicKeyAt(1)))
}

func TestCurrentSyncCommitteeIndicesUnknownKey(t *testing.T) {
	s := syncCommitteeTestState(t)
	c1 := syncCommitteeOf(common.Bytes48{0xee}, syncCommitteeMembers...)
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
	requireCommitteeIndices(t, s, syncCommitteeMembers)
}

func TestCurrentSyncCommitteeIndicesConcurrentCopies(t *testing.T) {
	s := syncCommitteeTestState(t)
	aggregate := common.Bytes48{0xee}
	c1 := syncCommitteeOf(aggregate, syncCommitteeMembers...)
	c1r := reversedCommittee(c1)
	require.NoError(t, s.SetCurrentSyncCommittee(c1))
	wantC1 := syncCommitteeMembers
	wantC1r := reversedMembers()
	requireCommitteeIndices(t, s, wantC1)
	copies := make([]*CachingBeaconState, 8)
	for i := range copies {
		var err error
		copies[i], err = s.Copy()
		require.NoError(t, err)
	}

	var wg sync.WaitGroup
	run := func(target *CachingBeaconState, want []uint64) {
		wg.Go(func() {
			for range 100 {
				got, err := target.CurrentSyncCommitteeIndices()
				if err != nil || !slices.Equal(got, want) {
					t.Errorf("got %v, err %v, want %v", got, err, want)
					return
				}
			}
		})
	}
	for i, c := range copies {
		want := wantC1
		if i >= 4 {
			require.NoError(t, c.SetCurrentSyncCommittee(c1r.Copy()))
			want = wantC1r
		}
		run(c, want)
	}
	run(s, wantC1)
	wg.Wait()
}

func TestCurrentSyncCommitteeIndicesDuplicateAppend(t *testing.T) {
	s := syncCommitteeTestState(t)
	c1 := syncCommitteeOf(common.Bytes48{0xee}, syncCommitteeMembers...)
	require.NoError(t, s.SetCurrentSyncCommittee(c1))
	requireCommitteeIndices(t, s, syncCommitteeMembers)

	require.NoError(t, s.AddValidator(activeValidatorWithIndex(3), 32_000_000_000))
	requireCommitteeIndices(t, s, []uint64{5, 64, 64, 60, 0, 17, 42, 9})
}

func TestCurrentSyncCommitteeIndicesSamePrefixMember(t *testing.T) {
	s := syncCommitteeTestState(t)
	require.NoError(t, s.AddValidator(collidingValidator(5, 1), 32_000_000_000))
	aggregate := common.Bytes48{0xee}
	c1 := syncCommitteeOf(aggregate, syncCommitteeMembers...)
	require.NoError(t, s.SetCurrentSyncCommittee(c1))
	requireCommitteeIndices(t, s, syncCommitteeMembers)

	members := c1.GetCommittee()
	members[0] = collidingValidator(5, 1).PublicKey()
	c2 := solid.NewSyncCommitteeFromParameters(members, aggregate)
	require.NoError(t, s.SetCurrentSyncCommittee(c2))
	requireCommitteeIndices(t, s, []uint64{64, 3, 3, 60, 0, 17, 42, 9})
}

func TestCurrentSyncCommitteeIndicesInPlaceCommitteeMutation(t *testing.T) {
	s := syncCommitteeTestState(t)
	c1 := syncCommitteeOf(common.Bytes48{0xee}, syncCommitteeMembers...)
	c1r := reversedCommittee(c1)
	require.NoError(t, s.SetCurrentSyncCommittee(c1))
	requireCommitteeIndices(t, s, syncCommitteeMembers)

	s.CurrentSyncCommittee().SetCommittee(c1r.GetCommittee())
	requireCommitteeIndices(t, s, reversedMembers())
}
