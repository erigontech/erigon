// Copyright 2024 The Erigon Authors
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

package solid

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/erigontech/erigon/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidator(t *testing.T) {
	// Initializing some dummy data
	var pubKey [48]byte
	var withdrawalCred common.Hash
	for i := range 48 {
		pubKey[i] = byte(i)
	}
	for i := range 32 {
		withdrawalCred[i] = byte(i + 50)
	}
	effectiveBalance := uint64(123456789)
	slashed := true
	activationEligibilityEpoch := uint64(987654321)
	activationEpoch := uint64(234567890)
	exitEpoch := uint64(345678901)
	withdrawableEpoch := uint64(456789012)

	// Creating a validator from the dummy data
	validator := NewValidatorFromParameters(pubKey, withdrawalCred, effectiveBalance, slashed, activationEligibilityEpoch, activationEpoch, exitEpoch, withdrawableEpoch)

	// Testing the Get methods
	assert.Equal(t, pubKey[:], validator.PublicKeyBytes())
	assert.Equal(t, withdrawalCred, validator.WithdrawalCredentials())
	assert.Equal(t, effectiveBalance, validator.EffectiveBalance())
	assert.Equal(t, slashed, validator.Slashed())
	assert.Equal(t, activationEligibilityEpoch, validator.ActivationEligibilityEpoch())
	assert.Equal(t, activationEpoch, validator.ActivationEpoch())
	assert.Equal(t, exitEpoch, validator.ExitEpoch())
	assert.Equal(t, withdrawableEpoch, validator.WithdrawableEpoch())

	// Testing the SSZ encoding/decoding
	encoded, _ := validator.EncodeSSZ(nil)
	newValidator := NewValidator()
	err := newValidator.DecodeSSZ(encoded, 0)
	require.NoError(t, err)
	assert.Equal(t, validator, newValidator)

	// Testing CopyTo
	copiedValidator := NewValidator()
	validator.CopyTo(copiedValidator)
	assert.Equal(t, validator, copiedValidator)
}

func TestValidatorSetTest(t *testing.T) {
	num := 1000
	vset := NewValidatorSet(1000000)
	vset2 := NewValidatorSet(1000000)
	for i := range num {
		var pk [48]byte
		var wk [32]byte
		binary.BigEndian.PutUint32(pk[:], uint32(i))
		binary.BigEndian.PutUint32(wk[:], uint32(i))
		vset.Append(NewValidatorFromParameters(
			pk, wk, uint64(1), true, uint64(1), uint64(1), uint64(1), uint64(1),
		))
		_, err := vset.HashSSZ()
		require.NoError(t, err)
	}
	firstHash, err := vset.HashSSZ()
	require.NoError(t, err)

	vset.CopyTo(vset2)
	secondHash, err := vset2.HashSSZ()
	require.NoError(t, err)

	require.Equal(t, firstHash, secondHash)
}

func TestMarshalUnmarshalJson(t *testing.T) {
	validator := NewValidatorFromParameters(
		[48]byte{1, 2, 3}, [32]byte{4, 5, 6}, 7, true, 8, 9, 10, 11,
	)
	encoded, err := validator.MarshalJSON()
	require.NoError(t, err)
	decoded := NewValidator()
	err = decoded.UnmarshalJSON(encoded)
	require.NoError(t, err)
	assert.Equal(t, validator, decoded)
}

func TestValidatorSetRejectsNegativeIndex(t *testing.T) {
	set := NewValidatorSet(4)
	for range 3 {
		set.Append(NewValidator())
	}
	wrapping := math.MinInt64 / ValidatorSize * 2
	require.Positive(t, wrapping*ValidatorSize)
	for _, idx := range []int{-1, wrapping} {
		require.PanicsWithValue(t, "ValidatorSet -- Get: out of bounds", func() { set.Get(idx) })
		require.PanicsWithValue(t, "ValidatorSet -- Set: out of bounds", func() { set.Set(idx, NewValidator()) })
	}
}
