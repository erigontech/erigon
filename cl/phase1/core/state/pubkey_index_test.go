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
	"encoding/binary"
	"math"
	"math/rand"
	randv2 "math/rand/v2"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/stretchr/testify/require"
)

func TestNewStateSetValidatorsBuildsPubkeyIndex(t *testing.T) {
	beaconState := New(&clparams.MainnetBeaconConfig)
	validators := validatorSet(40, 41, 42)

	beaconState.SetValidators(validators)

	for index := range validators.Length() {
		got, ok := beaconState.ValidatorIndexByPubkey(validators.Get(index).PublicKey())
		require.True(t, ok)
		require.Equal(t, uint64(index), got)
	}
	_, ok := beaconState.ValidatorIndexByPubkey(activeValidatorWithIndex(100).PublicKey())
	require.False(t, ok)
}

func TestPubkeyIndexFromBaseWithShorterRegistryHasNoDelta(t *testing.T) {
	src := newPubkeyIndex(validatorSet(1, 2, 3))

	validators := validatorSet(1, 2)
	copied := pubkeyIndexFromBase(src, validators)

	require.Empty(t, copied.delta)
	got, ok := copied.get(activeValidatorWithIndex(2).PublicKey(), validators)
	require.True(t, ok)
	require.Equal(t, uint64(1), got)
}

func TestPubkeyIndexFromBaseHidesBaseEntriesPastTheValidators(t *testing.T) {
	src := newPubkeyIndex(validatorSet(1, 2, 3, 4, 5))

	validators := validatorSet(1, 2, 3)
	copied := pubkeyIndexFromBase(src, validators)

	for _, index := range []uint64{4, 5} {
		_, ok := copied.get(activeValidatorWithIndex(index).PublicKey(), validators)
		require.False(t, ok, "validator %d is past the copied registry", index)
	}
	got, ok := copied.get(activeValidatorWithIndex(3).PublicKey(), validators)
	require.True(t, ok)
	require.Equal(t, uint64(2), got)

	validators.Append(activeValidatorWithIndex(5))
	validators.Append(activeValidatorWithIndex(9))
	copied.add(activeValidatorWithIndex(5).PublicKey(), 3)
	copied.add(activeValidatorWithIndex(9).PublicKey(), 4)
	got, ok = copied.get(activeValidatorWithIndex(5).PublicKey(), validators)
	require.True(t, ok)
	require.Equal(t, uint64(3), got)
	got, ok = copied.get(activeValidatorWithIndex(9).PublicKey(), validators)
	require.True(t, ok)
	require.Equal(t, uint64(4), got)
}

func TestPubkeyIndexFromBaseLongerRegistryUsesDelta(t *testing.T) {
	src := newPubkeyIndex(validatorSet(1, 2, 3))

	validators := validatorSet(1, 2, 3, 4, 5)
	copied := pubkeyIndexFromBase(src, validators)

	for index := uint64(1); index <= 5; index++ {
		got, ok := copied.get(activeValidatorWithIndex(index).PublicKey(), validators)
		require.True(t, ok)
		require.Equal(t, index-1, got)
	}
	require.Len(t, copied.delta, 2)
	require.Empty(t, src.delta)
}

func TestPubkeyIndexLimitSurvivesCopy(t *testing.T) {
	full := newPubkeyIndex(validatorSet(1, 2, 3, 4, 5))
	hidden := []uint64{4, 5}
	newLimited := func() *CachingBeaconState {
		limited := stateWithValidators(t, 1, 2, 3)
		limited.publicKeyIndices = pubkeyIndexFromBase(full, limited.ValidatorSet())
		require.NoError(t, limited.AddValidator(activeValidatorWithIndex(9), 32_000_000_000))
		return limited
	}
	assertHidden := func(t *testing.T, copied *CachingBeaconState) {
		t.Helper()
		assertPubkeyIndexMatchesValidators(t, copied)
		for _, index := range hidden {
			got, ok := copied.ValidatorIndexByPubkey(activeValidatorWithIndex(index).PublicKey())
			require.False(t, ok, "validator %d is past the limit", index)
			require.Zero(t, got)
		}
		got, ok := copied.ValidatorIndexByPubkey(activeValidatorWithIndex(9).PublicKey())
		require.True(t, ok)
		require.Equal(t, uint64(3), got)
		require.NoError(t, copied.AddValidator(activeValidatorWithIndex(5), 32_000_000_000))
		got, ok = copied.ValidatorIndexByPubkey(activeValidatorWithIndex(5).PublicKey())
		require.True(t, ok)
		require.Equal(t, uint64(4), got)
	}

	t.Run("Copy", func(t *testing.T) {
		copied, err := newLimited().Copy()
		require.NoError(t, err)
		assertHidden(t, copied)
	})
	t.Run("CopyInto fresh destination", func(t *testing.T) {
		copied := New(&clparams.MainnetBeaconConfig)
		require.NoError(t, newLimited().CopyInto(copied))
		assertHidden(t, copied)
	})
	t.Run("CopyInto reused destination", func(t *testing.T) {
		copied := stateWithValidators(t, 20, 21, 22, 23, 24, 25, 26, 4, 5)
		require.NoError(t, newLimited().CopyInto(copied))
		assertHidden(t, copied)
	})
	t.Run("copy of a copy", func(t *testing.T) {
		first, err := newLimited().Copy()
		require.NoError(t, err)
		second, err := first.Copy()
		require.NoError(t, err)
		assertHidden(t, second)
	})
}

func TestPubkeyIndexSurvivesFuluToGloasUpgrade(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	beaconState := New(&cfg)
	beaconState.SetVersion(clparams.FuluVersion)
	for i := uint64(1); i <= cfg.SlotsPerEpoch; i++ {
		require.NoError(t, beaconState.AddValidator(activeValidatorWithIndex(i), 32_000_000_000))
	}
	require.NoError(t, beaconState.InitBeaconState())

	require.NoError(t, beaconState.UpgradeToGloas())

	assertPubkeyIndexMatchesValidators(t, beaconState)
}

func TestGloasBuilderOnboardingUsesBaseAndDeltaPubkeyIndex(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	beaconState := New(&cfg)
	beaconState.SetVersion(clparams.GloasVersion)
	require.NoError(t, beaconState.AddValidator(activeValidatorWithIndex(1), 32_000_000_000))
	require.NoError(t, beaconState.InitBeaconState())
	require.NoError(t, beaconState.AddValidator(activeValidatorWithIndex(2), 32_000_000_000))

	credentials := common.Hash{byte(cfg.BuilderWithdrawalPrefix)}
	pendingDeposits := solid.NewPendingDepositList(&cfg)
	for _, index := range []uint64{1, 2, 3} {
		pendingDeposits.Append(&solid.PendingDeposit{
			PubKey:                activeValidatorWithIndex(index).PublicKey(),
			WithdrawalCredentials: credentials,
			Amount:                1,
		})
	}
	beaconState.SetPendingDeposits(pendingDeposits)

	require.NoError(t, beaconState.onboardBuildersFromPendingDeposits())

	require.Equal(t, 2, beaconState.GetPendingDeposits().Len())
	require.Equal(t, common.Bytes48(activeValidatorWithIndex(1).PublicKey()), beaconState.GetPendingDeposits().Get(0).PubKey)
	require.Equal(t, common.Bytes48(activeValidatorWithIndex(2).PublicKey()), beaconState.GetPendingDeposits().Get(1).PubKey)
}

func TestPubkeyIndexRandomOperations(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	random := rand.New(rand.NewSource(1))
	universe := make(map[[48]byte]struct{})
	nextValidator := uint64(1)
	newValidator := func() solid.Validator {
		validator := collidingValidator(nextValidator/2, byte(nextValidator%2))
		universe[validator.PublicKey()] = struct{}{}
		nextValidator++
		return validator
	}
	newValidatorSet := func(count int) *solid.ValidatorSet {
		validators := solid.NewValidatorSet(int(cfg.ValidatorRegistryLimit))
		for range count {
			validators.Append(newValidator())
		}
		return validators
	}
	newState := func(count int) *CachingBeaconState {
		beaconState := New(&cfg)
		beaconState.SetVersion(clparams.AltairVersion)
		for range count {
			require.NoError(t, beaconState.AddValidator(newValidator(), 32_000_000_000))
		}
		require.NoError(t, beaconState.InitBeaconState())
		return beaconState
	}
	states := []*CachingBeaconState{newState(2), newState(2), newState(0)}

	for range 500 {
		target := random.Intn(len(states))
		switch random.Intn(10) {
		case 0:
			require.NoError(t, states[target].AddValidator(newValidator(), 32_000_000_000))
		case 1:
			states[target].AppendValidator(newValidator())
		case 2:
			source := random.Intn(len(states))
			if source == target {
				source = (source + 1) % len(states)
			}
			require.NoError(t, states[source].CopyInto(states[target]))
		case 3:
			states[target].SetValidators(newValidatorSet(2))
		case 4:
			states[target].SetValidatorSet(newValidatorSet(3))
		case 5:
			if states[target].ValidatorLength() > 0 {
				states[target].SetValidatorAtIndex(random.Intn(states[target].ValidatorLength()), newValidator())
			}
		case 6:
			require.NoError(t, states[target].InitBeaconState())
		case 7:
			source := (target + 1) % len(states)
			encoded, err := states[source].EncodeSSZ(nil)
			require.NoError(t, err)
			require.NoError(t, states[target].DecodeSSZ(encoded, int(states[source].Version())))
		case 8:
			require.Error(t, states[target].DecodeSSZ([]byte{1}, int(states[target].Version())))
			assertNoPubkeyIndexLookups(t, states[target], universe)
			source := (target + 1) % len(states)
			require.NoError(t, states[source].CopyInto(states[target]))
		case 9:
			source := (target + 1) % len(states)
			middle := (target + 2) % len(states)
			require.NoError(t, states[source].CopyInto(states[middle]))
			require.NoError(t, states[middle].CopyInto(states[target]))
		}
		for _, beaconState := range states {
			assertPubkeyIndexMatchesUniverse(t, beaconState, universe)
		}
	}
}

func TestPubkeyIndexSharedBaseConcurrentMutation(t *testing.T) {
	registry := []solid.Validator{
		activeValidatorWithIndex(1), collidingValidator(1, 1), activeValidatorWithIndex(2), collidingValidator(2, 1),
	}
	source := stateOf(t, registry...)
	encoded, err := source.EncodeSSZ(nil)
	require.NoError(t, err)
	readers := make([]*CachingBeaconState, 8)
	for i := range readers {
		readers[i] = New(source.BeaconConfig())
		require.NoError(t, source.CopyInto(readers[i]))
	}

	var waitGroup sync.WaitGroup
	for _, reader := range readers {
		waitGroup.Go(func() {
			for range 1_000 {
				for index, validator := range registry {
					got, ok := reader.ValidatorIndexByPubkey(validator.PublicKey())
					if !ok || got != uint64(index) {
						t.Errorf("lookup %d returned (%d, %v)", index, got, ok)
						return
					}
				}
			}
		})
	}
	for offset := range uint64(90) {
		require.NoError(t, source.AddValidator(collidingValidator(offset/2+10, byte(offset%2)), 32_000_000_000))
	}
	require.NoError(t, source.InitBeaconState())
	require.NoError(t, source.DecodeSSZ(encoded, int(source.Version())))
	waitGroup.Wait()
}

func validatorWithIndex(index uint64) solid.Validator {
	validator := solid.NewValidator()
	var publicKey [48]byte
	binary.LittleEndian.PutUint64(publicKey[:8], index+1)
	validator.SetPublicKey(publicKey)
	return validator
}

func activeValidatorWithIndex(index uint64) solid.Validator {
	validator := validatorWithIndex(index)
	validator.SetEffectiveBalance(32_000_000_000)
	validator.SetActivationEpoch(0)
	validator.SetExitEpoch(math.MaxUint64)
	validator.SetWithdrawableEpoch(math.MaxUint64)
	return validator
}

func validatorSet(indices ...uint64) *solid.ValidatorSet {
	validators := solid.NewValidatorSet(int(clparams.MainnetBeaconConfig.ValidatorRegistryLimit))
	for _, index := range indices {
		validators.Append(activeValidatorWithIndex(index))
	}
	return validators
}

func stateWithValidators(t *testing.T, indices ...uint64) *CachingBeaconState {
	t.Helper()
	beaconState := New(&clparams.MainnetBeaconConfig)
	beaconState.SetVersion(clparams.AltairVersion)
	for _, index := range indices {
		require.NoError(t, beaconState.AddValidator(activeValidatorWithIndex(index), 32_000_000_000))
	}
	require.NoError(t, beaconState.InitBeaconState())
	return beaconState
}

func assertPubkeyIndexMatchesValidators(t *testing.T, beaconState *CachingBeaconState) {
	t.Helper()
	want := pubkeyIndexFromValidators(beaconState)
	for key, index := range want {
		got, ok := beaconState.ValidatorIndexByPubkey(key)
		require.True(t, ok)
		require.Equal(t, index, got)
	}
	_, ok := beaconState.ValidatorIndexByPubkey(activeValidatorWithIndex(math.MaxUint64).PublicKey())
	require.False(t, ok)
}

func assertPubkeyIndexMatchesUniverse(t *testing.T, beaconState *CachingBeaconState, universe map[[48]byte]struct{}) {
	t.Helper()
	want := pubkeyIndexFromValidators(beaconState)
	for key := range universe {
		got, ok := beaconState.ValidatorIndexByPubkey(key)
		wantIndex, wantOK := want[key]
		require.Equal(t, wantOK, ok)
		if wantOK {
			require.Equal(t, wantIndex, got)
		}
	}
}

func pubkeyIndexFromValidators(beaconState *CachingBeaconState) map[[48]byte]uint64 {
	want := make(map[[48]byte]uint64, beaconState.ValidatorLength())
	beaconState.ForEachValidator(func(validator solid.ValidatorView, index, _ int) bool {
		want[validator.PublicKey()] = uint64(index)
		return true
	})
	return want
}

func assertNoPubkeyIndexLookups(t *testing.T, beaconState *CachingBeaconState, universe map[[48]byte]struct{}) {
	t.Helper()
	for key := range universe {
		_, ok := beaconState.ValidatorIndexByPubkey(key)
		require.False(t, ok)
	}
}

func TestPubkeyIndexFromBaseWithDuplicateKeysMatchesFreshIndex(t *testing.T) {
	for _, tc := range []struct {
		name             string
		base, validators []uint64
	}{
		{"duplicate beyond the limit", []uint64{1, 2, 3, 2}, []uint64{1, 2, 3}},
		{"duplicate inside the limit", []uint64{1, 2, 3, 2, 4}, []uint64{1, 2, 3, 2}},
		{"duplicates inside and beyond the limit", []uint64{1, 2, 1, 3, 2}, []uint64{1, 2, 1}},
		{"both copies beyond the limit", []uint64{1, 2, 3, 3}, []uint64{1, 2}},
		{"duplicate in the delta", []uint64{1, 2}, []uint64{1, 2, 1}},
		{"duplicate base at full length", []uint64{1, 2, 1}, []uint64{1, 2, 1, 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			validators := validatorSet(tc.validators...)
			want := newPubkeyIndex(validators)

			got := pubkeyIndexFromBase(newPubkeyIndex(validatorSet(tc.base...)), validators)

			for index := range uint64(6) {
				key := activeValidatorWithIndex(index).PublicKey()
				wantIndex, wantOK := want.get(key, validators)
				gotIndex, gotOK := got.get(key, validators)
				require.Equal(t, wantOK, gotOK, "validator %d", index)
				require.Equal(t, wantIndex, gotIndex, "validator %d", index)
			}
		})
	}
}

func TestInitBeaconStateSharingWithDuplicateKeyBeyondTheLimitMatchesDecodeSSZ(t *testing.T) {
	decoded := stateWithValidators(t, 1, 2, 3)
	ref := stateWithValidators(t, 1, 2, 3, 2)
	encoded, err := decoded.EncodeSSZ(nil)
	require.NoError(t, err)
	plain := decodePlain(t, decoded.BeaconConfig(), encoded, decoded.Version())
	shared := decodeRaw(t, decoded.BeaconConfig(), encoded, decoded.Version())

	_, err = shared.InitBeaconStateSharing(viewOf(ref))

	require.NoError(t, err)
	requireSameLookups(t, plain, shared, ref)
}

func collidingValidator(index uint64, variant byte) solid.Validator {
	validator := activeValidatorWithIndex(index)
	key := validator.PublicKey()
	key[8] = variant
	validator.SetPublicKey(key)
	return validator
}

func validatorSetOf(validators ...solid.Validator) *solid.ValidatorSet {
	set := solid.NewValidatorSet(int(clparams.MainnetBeaconConfig.ValidatorRegistryLimit))
	for _, validator := range validators {
		set.Append(validator)
	}
	return set
}

func stateOf(t *testing.T, validators ...solid.Validator) *CachingBeaconState {
	t.Helper()
	beaconState := New(&clparams.MainnetBeaconConfig)
	beaconState.SetVersion(clparams.AltairVersion)
	for _, validator := range validators {
		require.NoError(t, beaconState.AddValidator(validator, 32_000_000_000))
	}
	require.NoError(t, beaconState.InitBeaconState())
	return beaconState
}

func requireIndex(t *testing.T, beaconState *CachingBeaconState, validator solid.Validator, want uint64) {
	t.Helper()
	got, ok := beaconState.ValidatorIndexByPubkey(validator.PublicKey())
	require.True(t, ok)
	require.Equal(t, want, got)
}

func requireMiss(t *testing.T, beaconState *CachingBeaconState, key [48]byte) {
	t.Helper()
	got, ok := beaconState.ValidatorIndexByPubkey(key)
	require.False(t, ok)
	require.Zero(t, got)
}

func TestPubkeyIndexPrefixCollisionInBase(t *testing.T) {
	a, b, c, d := activeValidatorWithIndex(0), collidingValidator(0, 1), activeValidatorWithIndex(1), collidingValidator(0, 2)
	beaconState := stateOf(t, a, b, c, d)

	for index, validator := range []solid.Validator{a, b, c, d} {
		requireIndex(t, beaconState, validator, uint64(index))
	}
	requireMiss(t, beaconState, collidingValidator(0, 3).PublicKey())
	requireMiss(t, beaconState, collidingValidator(1, 1).PublicKey())
	requireMiss(t, beaconState, activeValidatorWithIndex(50).PublicKey())
}

func TestPubkeyIndexCollidedKeyPastLimitIsHidden(t *testing.T) {
	a, b := activeValidatorWithIndex(0), collidingValidator(0, 1)
	src := newPubkeyIndex(validatorSetOf(a, b))
	beaconState := stateOf(t, a)
	beaconState.publicKeyIndices = pubkeyIndexFromBase(src, beaconState.ValidatorSet())

	requireIndex(t, beaconState, a, 0)
	requireMiss(t, beaconState, b.PublicKey())

	require.NoError(t, beaconState.AddValidator(b, 32_000_000_000))
	requireIndex(t, beaconState, b, 1)
}

func TestPubkeyIndexDeltaKeyCollidingWithBase(t *testing.T) {
	a, b := activeValidatorWithIndex(0), collidingValidator(0, 1)
	beaconState := stateOf(t, a)
	require.NoError(t, beaconState.AddValidator(b, 32_000_000_000))
	requireIndex(t, beaconState, a, 0)
	requireIndex(t, beaconState, b, 1)

	copied, err := beaconState.Copy()
	require.NoError(t, err)
	requireIndex(t, copied, a, 0)
	requireIndex(t, copied, b, 1)

	into := New(beaconState.BeaconConfig())
	require.NoError(t, beaconState.CopyInto(into))
	requireIndex(t, into, a, 0)
	requireIndex(t, into, b, 1)

	hidden := stateOf(t, a)
	hidden.publicKeyIndices = pubkeyIndexFromBase(beaconState.publicKeyIndices, hidden.ValidatorSet())
	requireIndex(t, hidden, a, 0)
	requireMiss(t, hidden, b.PublicKey())
}

func TestPubkeyIndexPrefixCollisionKeepsSharedBase(t *testing.T) {
	a, b, c, d := activeValidatorWithIndex(0), collidingValidator(0, 1), activeValidatorWithIndex(1), activeValidatorWithIndex(2)
	ref := stateOf(t, a, b, c)
	base := ref.publicKeyIndices.base

	for _, registry := range [][]solid.Validator{{a, b}, {a, b, c, d}} {
		require.Same(t, base, pubkeyIndexFromBase(ref.publicKeyIndices, validatorSetOf(registry...)).base)
	}

	short := stateOf(t, a, b)
	encoded, err := short.EncodeSSZ(nil)
	require.NoError(t, err)
	shared := decodeRaw(t, short.BeaconConfig(), encoded, short.Version())
	_, err = shared.InitBeaconStateSharing(viewOf(ref))
	require.NoError(t, err)
	require.Same(t, base, shared.publicKeyIndices.base)

	copied, err := shared.Copy()
	require.NoError(t, err)
	require.Same(t, base, copied.publicKeyIndices.base)
}

func randomPubkey(rng *randv2.Rand) (key [48]byte) {
	for i := 0; i < len(key); i += 8 {
		binary.LittleEndian.PutUint64(key[i:], rng.Uint64())
	}
	return key
}

func validatorSetOfKeys(keys [][48]byte) *solid.ValidatorSet {
	set := solid.NewValidatorSet(int(clparams.MainnetBeaconConfig.ValidatorRegistryLimit))
	for _, key := range keys {
		validator := activeValidatorWithIndex(0)
		validator.SetPublicKey(key)
		set.Append(validator)
	}
	return set
}

func TestPubkeyIndexMatchesMapOnRandomKeys(t *testing.T) {
	const count = 50_000
	rng := randv2.New(randv2.NewPCG(1, 2))
	keys := make([][48]byte, 0, count)
	for i := range count {
		key := randomPubkey(rng)
		switch {
		case i > 0 && i%1009 == 0:
			key = keys[rng.IntN(i)]
		case i > 0 && i%97 == 0:
			copy(key[:8], keys[rng.IntN(i)][:8])
		}
		keys = append(keys, key)
	}
	extra := make([][48]byte, 1_000)
	for i := range extra {
		extra[i] = randomPubkey(rng)
		if i%3 == 0 {
			copy(extra[i][:8], keys[rng.IntN(count)][:8])
		}
	}
	probes := slices.Concat(keys, extra)
	for range 10_000 {
		probes = append(probes, randomPubkey(rng))
	}
	for range 10_000 {
		key := randomPubkey(rng)
		copy(key[:8], keys[rng.IntN(count)][:8])
		probes = append(probes, key)
	}
	check := func(t *testing.T, beaconState *CachingBeaconState) {
		t.Helper()
		want := pubkeyIndexFromValidators(beaconState)
		for _, key := range probes {
			wantIndex, wantOK := want[key]
			gotIndex, gotOK := beaconState.ValidatorIndexByPubkey(key)
			if wantOK != gotOK || wantIndex != gotIndex {
				t.Fatalf("key %x: got (%d, %v), want (%d, %v)", key[:12], gotIndex, gotOK, wantIndex, wantOK)
			}
		}
	}
	newState := func(registry [][48]byte) *CachingBeaconState {
		beaconState := New(&clparams.MainnetBeaconConfig)
		beaconState.SetValidators(validatorSetOfKeys(registry))
		return beaconState
	}
	full := newState(keys)

	t.Run("fresh", func(t *testing.T) { check(t, full) })
	t.Run("shorter registry on a shared base", func(t *testing.T) {
		beaconState := newState(keys[:count/2])
		beaconState.publicKeyIndices = pubkeyIndexFromBase(full.publicKeyIndices, beaconState.ValidatorSet())
		check(t, beaconState)
	})
	t.Run("longer registry on a shared base", func(t *testing.T) {
		beaconState := newState(slices.Concat(keys, extra))
		beaconState.publicKeyIndices = pubkeyIndexFromBase(full.publicKeyIndices, beaconState.ValidatorSet())
		check(t, beaconState)
	})
}

func FuzzPubkeyIndexMatchesRegistry(f *testing.F) {
	for _, seed := range [][]byte{
		{},
		{2, 2, 0, 1},
		{3, 3, 0, 1, 0},
		{3, 2, 0, 1, 0},
		{1, 1, 0, 1},
		{4, 6, 0, 1, 4, 5, 2, 3, 8},
		{5, 3, 0, 4, 0, 1, 1, 5, 9, 0},
	} {
		f.Add(seed)
	}
	fuzzKey := func(prefix, suffix byte) (key [48]byte) {
		key[0], key[8] = prefix+1, suffix
		return key
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		position := 0
		next := func() byte {
			var value byte
			if position < len(data) {
				value = data[position]
			}
			position++
			return value
		}
		baseLength, stateLength := int(next()%33), int(next()%41)
		selected := func() [48]byte {
			selector := next() % 16
			return fuzzKey(selector/4, selector%4)
		}
		baseKeys := make([][48]byte, baseLength)
		for i := range baseKeys {
			baseKeys[i] = selected()
		}
		registry := slices.Clone(baseKeys[:min(baseLength, stateLength)])
		for len(registry) < stateLength {
			registry = append(registry, selected())
		}
		beaconState := New(&clparams.MainnetBeaconConfig)
		beaconState.SetValidators(validatorSetOfKeys(registry))
		beaconState.publicKeyIndices = pubkeyIndexFromBase(newPubkeyIndex(validatorSetOfKeys(baseKeys)), beaconState.ValidatorSet())
		for range min(8, max(0, len(data)-position)) {
			validator := activeValidatorWithIndex(0)
			validator.SetPublicKey(selected())
			beaconState.AppendValidator(validator)
		}

		want := pubkeyIndexFromValidators(beaconState)
		var probes [][48]byte
		for selector := range byte(16) {
			probes = append(probes, fuzzKey(selector/4, selector%4))
		}
		for prefix := range byte(4) {
			probes = append(probes, fuzzKey(prefix, 200))
		}
		for _, key := range probes {
			wantIndex, wantOK := want[key]
			gotIndex, gotOK := beaconState.ValidatorIndexByPubkey(key)
			if wantOK != gotOK || wantIndex != gotIndex {
				t.Fatalf("key %x: got (%d, %v), want (%d, %v)", key[:12], gotIndex, gotOK, wantIndex, wantOK)
			}
		}
	})
}

func TestPubkeyIndexAliasMutationFailsClosed(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	a, b, c := activeValidatorWithIndex(0), activeValidatorWithIndex(1), activeValidatorWithIndex(9)

	t.Run("base", func(t *testing.T) {
		beaconState := stateOf(t, a, b)
		beaconState.ValidatorSet().Set(0, c)
		requireMiss(t, beaconState, a.PublicKey())
		requireIndex(t, beaconState, b, 1)
		requireMiss(t, beaconState, c.PublicKey())
	})
	t.Run("delta", func(t *testing.T) {
		beaconState := stateOf(t, a)
		require.NoError(t, beaconState.AddValidator(b, 32_000_000_000))
		beaconState.ValidatorSet().Set(1, c)
		requireMiss(t, beaconState, b.PublicKey())
		requireIndex(t, beaconState, a, 0)
		requireMiss(t, beaconState, c.PublicKey())
	})
	t.Run("caller-owned", func(t *testing.T) {
		registry := validatorSetOf(a, b)
		beaconState := New(cfg)
		beaconState.SetValidators(registry)
		registry.Set(0, c)
		requireMiss(t, beaconState, a.PublicKey())
		requireIndex(t, beaconState, b, 1)
		requireMiss(t, beaconState, c.PublicKey())
	})
	t.Run("clear", func(t *testing.T) {
		beaconState := stateOf(t, a)
		require.NoError(t, beaconState.AddValidator(b, 32_000_000_000))
		beaconState.ValidatorSet().Clear()
		requireMiss(t, beaconState, a.PublicKey())
		requireMiss(t, beaconState, b.PublicKey())
	})
	t.Run("collided-base", func(t *testing.T) {
		collided := collidingValidator(0, 1)
		beaconState := stateOf(t, a, collided)
		beaconState.ValidatorSet().Set(0, c)
		requireMiss(t, beaconState, a.PublicKey())
		requireIndex(t, beaconState, collided, 1)
		requireMiss(t, beaconState, c.PublicKey())
	})
	t.Run("same-prefix-at-slot", func(t *testing.T) {
		samePrefix := collidingValidator(0, 1)
		beaconState := stateOf(t, a, b)
		beaconState.ValidatorSet().Set(0, samePrefix)
		requireMiss(t, beaconState, a.PublicKey())
		requireIndex(t, beaconState, samePrefix, 0)
		requireIndex(t, beaconState, b, 1)
	})
}

func TestValidatorIndexByPubkeyOnZeroState(t *testing.T) {
	requireMiss(t, &CachingBeaconState{}, activeValidatorWithIndex(1).PublicKey())
}

func TestPubkeyIndexBaseKeepsFullKeysOnlyForSharedPrefixes(t *testing.T) {
	a, b, c, d, e := activeValidatorWithIndex(0), collidingValidator(0, 1), activeValidatorWithIndex(1), collidingValidator(0, 2), activeValidatorWithIndex(2)

	shared := newPubkeyIndex(validatorSetOf(a, b, c, d, e)).base
	require.Len(t, shared.prefixes, 3)
	require.Len(t, shared.collided, 3)
	require.False(t, shared.duplicates)

	duplicated := newPubkeyIndex(validatorSetOf(a, c, c)).base
	require.Len(t, duplicated.collided, 1)
	require.True(t, duplicated.duplicates)

	distinct := make([]solid.Validator, 0, 8)
	for index := uint64(1); index <= 8; index++ {
		distinct = append(distinct, activeValidatorWithIndex(index))
	}
	require.Nil(t, newPubkeyIndex(validatorSetOf(distinct...)).base.collided)

	byteSeven := activeValidatorWithIndex(1)
	key := byteSeven.PublicKey()
	key[7] = 1
	byteSeven.SetPublicKey(key)
	beaconState := stateOf(t, activeValidatorWithIndex(1), byteSeven)
	require.Len(t, beaconState.publicKeyIndices.base.prefixes, 2)
	require.Nil(t, beaconState.publicKeyIndices.base.collided)
	requireIndex(t, beaconState, activeValidatorWithIndex(1), 0)
	requireIndex(t, beaconState, byteSeven, 1)

	index := newPubkeyIndex(validatorSetOf(a, b))
	index.add(c.PublicKey(), 2)
	require.Equal(t, reflect.Uint64, reflect.TypeOf(index.base.prefixes).Key().Kind())
	require.Equal(t, reflect.Uint64, reflect.TypeOf(index.base.prefixes).Elem().Kind())
	require.Equal(t, reflect.Uint64, reflect.TypeOf(index.base.collided).Elem().Kind())
	require.Equal(t, reflect.Uint64, reflect.TypeOf(index.delta).Elem().Kind())
	require.GreaterOrEqual(t, uint64(collidedPrefix), clparams.MainnetBeaconConfig.ValidatorRegistryLimit)
}
