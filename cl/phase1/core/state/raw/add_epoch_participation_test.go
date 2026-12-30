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

package raw

import (
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
)

// addParticipationPerValidator is the reference: it adds one flag at a time through the per-validator getter and setter.
func addParticipationPerValidator(b *BeaconState, isCurrentEpoch bool, indices []uint64, flags cltypes.ParticipationFlags) (increments [3]uint64, newBalance uint64) {
	for _, index := range indices {
		i := int(index)
		balance, _ := b.ValidatorEffectiveBalance(i)
		before := b.EpochParticipationForValidatorIndex(isCurrentEpoch, i)
		for f := range increments {
			old := b.EpochParticipationForValidatorIndex(isCurrentEpoch, i)
			if flags.HasFlag(f) && !old.HasFlag(f) {
				b.SetEpochParticipationForValidatorIndex(isCurrentEpoch, i, old.Add(f))
				increments[f] += balance / b.BeaconConfig().EffectiveBalanceIncrement
			}
		}
		if before == 0 && b.EpochParticipationForValidatorIndex(isCurrentEpoch, i) != 0 {
			newBalance += balance
		}
	}
	return increments, newBalance
}

func TestAddEpochParticipationMatchesPerValidatorSetters(t *testing.T) {
	for _, size := range []int{100, 9000} {
		for _, epoch := range []uint64{0, targetCacheTestEpoch} {
			for _, live := range []bool{true, false} {
				newState := func() *BeaconState {
					b := newTargetCacheState(t, clparams.ElectraVersion, size, rand.New(rand.NewSource(int64(size))))
					require.NoError(t, b.SetSlot(epoch*b.BeaconConfig().SlotsPerEpoch+3))
					if live {
						warmTargetCache(b)
					}
					_, err := b.HashSSZ()
					require.NoError(t, err)
					return b
				}
				got, want := newState(), newState()
				r := rand.New(rand.NewSource(int64(epoch) + 7))
				for step := range 6 {
					isCurrent := step%2 == 0
					flags := cltypes.ParticipationFlags(r.Intn(8))
					var indices []uint64
					for _, i := range r.Perm(size)[:size/2+r.Intn(size/2)] {
						indices = append(indices, uint64(i))
					}

					increments, newBalance, err := got.AddEpochParticipation(isCurrent, indices, flags)
					require.NoError(t, err)
					wantIncrements, wantNewBalance := addParticipationPerValidator(want, isCurrent, indices, flags)
					require.Equal(t, wantIncrements, increments)
					require.Equal(t, wantNewBalance, newBalance)

					require.Equal(t, want.CurrentEpochParticipation().Bytes(), got.CurrentEpochParticipation().Bytes())
					require.Equal(t, want.PreviousEpochParticipation().Bytes(), got.PreviousEpochParticipation().Bytes())
					wantPrevious, wantCurrent, wantOK := want.CachedTargetBalances()
					previous, current, ok := got.CachedTargetBalances()
					require.Equal(t, []any{wantPrevious, wantCurrent, wantOK}, []any{previous, current, ok}, "size=%d epoch=%d live=%v step=%d", size, epoch, live, step)
					require.Equal(t, live, ok)
					wantRoot, err := want.HashSSZ()
					require.NoError(t, err)
					root, err := got.HashSSZ()
					require.NoError(t, err)
					require.Equal(t, wantRoot, root)
				}
			}
		}
	}
}

// allValidatorsState returns a state with 5000 validators and the indices of all of them.
func allValidatorsState(t *testing.T, seed int64) (*BeaconState, []uint64) {
	t.Helper()
	b := newTargetCacheState(t, clparams.ElectraVersion, 5000, rand.New(rand.NewSource(seed)))
	indices := make([]uint64, b.ValidatorLength())
	for i := range indices {
		indices[i] = uint64(i)
	}
	return b, indices
}

func TestAddEpochParticipationRejectsOutOfRangeIndex(t *testing.T) {
	b, indices := allValidatorsState(t, 1)
	warmTargetCache(b)
	before := append([]byte{}, b.CurrentEpochParticipation().Bytes()...)
	for _, bad := range []uint64{5000, 1<<64 - 1} {
		indices[4000] = bad
		_, _, err := b.AddEpochParticipation(true, indices, 7)
		require.ErrorIs(t, err, ErrInvalidValidatorIndex)
		require.Equal(t, before, b.CurrentEpochParticipation().Bytes())
		requireTargetCache(t, b, "rejected call")
	}
}

func TestAddEpochParticipationRejectsZeroBalanceIncrement(t *testing.T) {
	b, indices := allValidatorsState(t, 4)
	cfg := *b.BeaconConfig()
	cfg.EffectiveBalanceIncrement = 0
	b.beaconConfig = &cfg
	warmTargetCache(b)
	before := append([]byte{}, b.CurrentEpochParticipation().Bytes()...)

	_, _, err := b.AddEpochParticipation(true, indices, 7)
	require.ErrorContains(t, err, "effective balance increment is zero")
	require.Equal(t, before, b.CurrentEpochParticipation().Bytes())
	requireTargetCache(t, b, "rejected call")
}

func TestAddEpochParticipationKeepsLeafCleanWhenNothingChanges(t *testing.T) {
	b, indices := allValidatorsState(t, 2)
	_, _, err := b.AddEpochParticipation(true, indices, 7)
	require.NoError(t, err)
	_, err = b.HashSSZ()
	require.NoError(t, err)

	increments, newBalance, err := b.AddEpochParticipation(true, indices, 7)
	require.NoError(t, err)
	require.Zero(t, increments)
	require.Zero(t, newBalance)
	require.NotEqual(t, uint32(LeafDirtyValue), b.touchedLeaves[CurrentEpochParticipationLeafIndex].Load())
}

func TestAddEpochParticipationMarksLeafWhenOneChunkChanges(t *testing.T) {
	b, indices := allValidatorsState(t, 3)
	_, _, err := b.AddEpochParticipation(true, indices, 7)
	require.NoError(t, err)
	for i := 0; i < len(indices); i += 50 { // which chunk finishes last is random
		b.SetEpochParticipationForValidatorIndex(true, i, 0)
		_, err = b.HashSSZ()
		require.NoError(t, err)
		_, _, err = b.AddEpochParticipation(true, indices, 7)
		require.NoError(t, err)
		require.Equal(t, uint32(LeafDirtyValue), b.touchedLeaves[CurrentEpochParticipationLeafIndex].Load())
	}
}
