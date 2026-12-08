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
	"bytes"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
)

const targetCacheTestEpoch = 10

func scanTargetBalances(b *BeaconState) (previous, current uint64) {
	cfg := b.BeaconConfig()
	currentEpoch := b.Slot() / cfg.SlotsPerEpoch
	previousEpoch := currentEpoch - 1
	for i := 0; i < b.ValidatorLength(); i++ {
		v, _ := b.ValidatorForValidatorIndex(i)
		if v.Slashed() {
			continue
		}
		if v.Active(previousEpoch) && cltypes.ParticipationFlags(b.PreviousEpochParticipation().Get(i)).HasFlag(int(cfg.TimelyTargetFlagIndex)) {
			previous += v.EffectiveBalance()
		}
		if v.Active(currentEpoch) && cltypes.ParticipationFlags(b.CurrentEpochParticipation().Get(i)).HasFlag(int(cfg.TimelyTargetFlagIndex)) {
			current += v.EffectiveBalance()
		}
	}
	return
}

func randomTestValidator(r *rand.Rand) solid.Validator {
	activation := uint64(r.Intn(targetCacheTestEpoch + 2))
	exit := activation + uint64(r.Intn(targetCacheTestEpoch+2))
	if r.Intn(4) == 0 {
		exit = clparams.MainnetBeaconConfig.FarFutureEpoch
	}
	return solid.NewValidatorFromParameters([48]byte{}, [32]byte{}, uint64(r.Intn(4))*1_000_000_000, r.Intn(5) == 0, 0, activation, exit, exit)
}

func newTargetCacheState(t *testing.T, version clparams.StateVersion, n int, r *rand.Rand) *BeaconState {
	b := New(&clparams.MainnetBeaconConfig)
	b.SetVersion(version)
	require.NoError(t, b.SetSlot(targetCacheTestEpoch*b.BeaconConfig().SlotsPerEpoch+3))
	for range n {
		require.NoError(t, b.AddValidator(randomTestValidator(r), 0))
		b.AddCurrentEpochParticipationFlags(cltypes.ParticipationFlags(r.Intn(8)))
		b.AddPreviousEpochParticipationFlags(cltypes.ParticipationFlags(r.Intn(8)))
	}
	return b
}

func warmTargetCache(b *BeaconState) {
	p, c := scanTargetBalances(b)
	b.SetCachedTargetBalances(p, c)
}

func requireTargetCache(t *testing.T, b *BeaconState, step string) {
	t.Helper()
	p, c, ok := b.CachedTargetBalances()
	require.True(t, ok, step)
	wantP, wantC := scanTargetBalances(b)
	require.Equal(t, wantP, p, "previous after %s", step)
	require.Equal(t, wantC, c, "current after %s", step)
}

func TestTargetBalanceCache_DifferentialPerValidatorSetters(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.AltairVersion, clparams.ElectraVersion, clparams.GloasVersion} {
		t.Run(version.String(), func(t *testing.T) {
			r := rand.New(rand.NewSource(int64(version)))
			b := newTargetCacheState(t, version, 64, r)
			_, _, ok := b.CachedTargetBalances()
			require.False(t, ok, "fresh state must start without a cache")
			warmTargetCache(b)
			requireTargetCache(t, b, "warm")

			for range 3000 {
				i := r.Intn(b.ValidatorLength())
				op := r.Intn(9)
				switch op {
				case 0:
					b.SetEpochParticipationForValidatorIndex(r.Intn(2) == 0, i, cltypes.ParticipationFlags(r.Intn(8)))
				case 1:
					require.NoError(t, b.SetValidatorSlashed(i, r.Intn(2) == 0))
				case 2:
					require.NoError(t, b.SetEffectiveBalanceForValidatorAtIndex(i, uint64(r.Intn(4))*1_000_000_000))
				case 3:
					require.NoError(t, b.SetActivationEpochForValidatorAtIndex(i, uint64(r.Intn(targetCacheTestEpoch+2))))
				case 4:
					exit := uint64(r.Intn(targetCacheTestEpoch + 2))
					if r.Intn(3) == 0 {
						exit = b.BeaconConfig().FarFutureEpoch
					}
					require.NoError(t, b.SetExitEpochForValidatorAtIndex(i, exit))
				case 5:
					b.SetValidatorAtIndex(i, randomTestValidator(r))
				case 6:
					require.NoError(t, b.AddValidator(randomTestValidator(r), 0))
					b.AddCurrentEpochParticipationFlags(0)
					b.AddPreviousEpochParticipationFlags(0)
				case 7:
					require.NoError(t, b.SetValidatorBalance(i, uint64(r.Intn(100))))
				case 8:
					require.NoError(t, b.SetSlot(targetCacheTestEpoch*b.BeaconConfig().SlotsPerEpoch+uint64(r.Intn(32))))
				}
				requireTargetCache(t, b, "step")
			}
		})
	}
}

func TestTargetBalanceCache_AppendedValidatorKeepsCache(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	b := newTargetCacheState(t, clparams.ElectraVersion, 8, r)
	warmTargetCache(b)
	require.NoError(t, b.AddValidator(solid.NewValidatorFromParameters([48]byte{}, [32]byte{}, 32_000_000_000, false, 0, 0, b.BeaconConfig().FarFutureEpoch, 0), 0))
	b.AddCurrentEpochParticipationFlags(0)
	b.AddPreviousEpochParticipationFlags(0)
	requireTargetCache(t, b, "append")
}

func TestTargetBalanceCache_BulkChangesInvalidate(t *testing.T) {
	bulk := map[string]func(t *testing.T, b *BeaconState){
		"SetValidators": func(t *testing.T, b *BeaconState) {
			vs := solid.NewValidatorSet(int(b.BeaconConfig().ValidatorRegistryLimit))
			b.SetValidators(vs)
		},
		"SetValidatorSet": func(t *testing.T, b *BeaconState) {
			b.SetValidatorSet(solid.NewValidatorSet(int(b.BeaconConfig().ValidatorRegistryLimit)))
		},
		"ResetEpochParticipation": func(t *testing.T, b *BeaconState) { require.NoError(t, b.ResetEpochParticipation()) },
		"SetCurrentEpochParticipationFlags": func(t *testing.T, b *BeaconState) {
			b.SetCurrentEpochParticipationFlags([]cltypes.ParticipationFlags{7})
		},
		"SetPreviousEpochParticipationFlags": func(t *testing.T, b *BeaconState) {
			b.SetPreviousEpochParticipationFlags([]cltypes.ParticipationFlags{7})
		},
		"SetCurrentEpochParticipation": func(t *testing.T, b *BeaconState) {
			b.SetCurrentEpochParticipation(solid.NewParticipationBitList(0, 100))
		},
		"SetPreviousEpochParticipation": func(t *testing.T, b *BeaconState) {
			b.SetPreviousEpochParticipation(solid.NewParticipationBitList(0, 100))
		},
		"AddPreviousEpochParticipationAt": func(t *testing.T, b *BeaconState) { b.AddPreviousEpochParticipationAt(0, 1) },
		"SetVersion":                      func(t *testing.T, b *BeaconState) { b.SetVersion(clparams.FuluVersion) },
		"DecodeSSZ": func(t *testing.T, b *BeaconState) {
			src := GetTestState()
			buf, err := src.EncodeSSZ(nil)
			require.NoError(t, err)
			require.NoError(t, b.SetSlot(src.Slot()))
			warmTargetCache(b)
			require.NoError(t, b.DecodeSSZ(buf, int(clparams.DenebVersion)))
		},
		"DecodeCanonicalSSZFrom": func(t *testing.T, b *BeaconState) {
			src := GetTestState()
			buf, err := src.EncodeSSZ(nil)
			require.NoError(t, err)
			require.NoError(t, b.SetSlot(src.Slot()))
			warmTargetCache(b)
			require.NoError(t, b.DecodeCanonicalSSZFrom(bytes.NewReader(buf), len(buf), int(clparams.DenebVersion)))
		},
	}
	for name, change := range bulk {
		t.Run(name, func(t *testing.T) {
			b := newTargetCacheState(t, clparams.ElectraVersion, 8, rand.New(rand.NewSource(2)))
			warmTargetCache(b)
			change(t, b)
			_, _, ok := b.CachedTargetBalances()
			require.False(t, ok)
		})
	}
}

func TestTargetBalanceCache_UnavailableInOtherEpochOrBeforeAltair(t *testing.T) {
	b := newTargetCacheState(t, clparams.ElectraVersion, 8, rand.New(rand.NewSource(3)))
	warmTargetCache(b)
	require.NoError(t, b.SetSlot((targetCacheTestEpoch+1)*b.BeaconConfig().SlotsPerEpoch))
	_, _, ok := b.CachedTargetBalances()
	require.False(t, ok)

	p := New(&clparams.MainnetBeaconConfig)
	p.SetVersion(clparams.Phase0Version)
	p.SetCachedTargetBalances(1, 2)
	_, _, ok = p.CachedTargetBalances()
	require.False(t, ok)
}

func TestTargetBalanceCache_CopyIsIndependent(t *testing.T) {
	r := rand.New(rand.NewSource(4))
	src := newTargetCacheState(t, clparams.GloasVersion, 32, r)
	warmTargetCache(src)
	srcP, srcC, _ := src.CachedTargetBalances()

	dst, err := src.Copy()
	require.NoError(t, err)
	requireTargetCache(t, dst, "copy")

	for range 200 {
		j := r.Intn(32)
		dst.SetEpochParticipationForValidatorIndex(r.Intn(2) == 0, j, cltypes.ParticipationFlags(r.Intn(8)))
		require.NoError(t, dst.SetEffectiveBalanceForValidatorAtIndex(j, uint64(r.Intn(4))*1_000_000_000))
		requireTargetCache(t, dst, "copy change")
	}
	p, c, ok := src.CachedTargetBalances()
	require.True(t, ok)
	require.Equal(t, [2]uint64{srcP, srcC}, [2]uint64{p, c})
	requireTargetCache(t, src, "source after copy changes")

	for range 200 {
		j := r.Intn(32)
		src.SetEpochParticipationForValidatorIndex(r.Intn(2) == 0, j, cltypes.ParticipationFlags(r.Intn(8)))
		requireTargetCache(t, src, "source change")
		requireTargetCache(t, dst, "copy after source change")
	}
}

func requireTargetCacheUnavailableOrExact(t *testing.T, b *BeaconState, step string) {
	t.Helper()
	p, c, ok := b.CachedTargetBalances()
	if !ok {
		return
	}
	wantP, wantC := scanTargetBalances(b)
	require.Equal(t, wantP, p, "previous after %s", step)
	require.Equal(t, wantC, c, "current after %s", step)
}

func TestTargetBalanceCache_NonZeroAppendNeverLeavesStaleCache(t *testing.T) {
	active := func(b *BeaconState) solid.Validator {
		return solid.NewValidatorFromParameters([48]byte{}, [32]byte{}, 32_000_000_000, false, 0, 0, b.BeaconConfig().FarFutureEpoch, 0)
	}
	t.Run("validator then flags", func(t *testing.T) {
		b := newTargetCacheState(t, clparams.ElectraVersion, 8, rand.New(rand.NewSource(1)))
		warmTargetCache(b)
		require.NoError(t, b.AddValidator(active(b), 0))
		b.AddCurrentEpochParticipationFlags(7)
		b.AddPreviousEpochParticipationFlags(7)
		requireTargetCacheUnavailableOrExact(t, b, "flags after validator")
	})
	t.Run("flags then validator", func(t *testing.T) {
		b := newTargetCacheState(t, clparams.ElectraVersion, 8, rand.New(rand.NewSource(1)))
		warmTargetCache(b)
		b.AddCurrentEpochParticipationFlags(7)
		b.AddPreviousEpochParticipationFlags(7)
		require.NoError(t, b.AddValidator(active(b), 0))
		requireTargetCacheUnavailableOrExact(t, b, "validator after flags")
	})
}
