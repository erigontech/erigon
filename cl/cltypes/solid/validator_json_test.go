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

package solid

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
)

func referenceValidatorJSON(t *testing.T, v Validator) []byte {
	t.Helper()
	out, err := json.Marshal(struct {
		PublicKey                  common.Bytes48 `json:"pubkey"`
		WithdrawalCredentials      common.Hash    `json:"withdrawal_credentials"`
		EffectiveBalance           uint64         `json:"effective_balance,string"`
		Slashed                    bool           `json:"slashed"`
		ActivationEligibilityEpoch uint64         `json:"activation_eligibility_epoch,string"`
		ActivationEpoch            uint64         `json:"activation_epoch,string"`
		ExitEpoch                  uint64         `json:"exit_epoch,string"`
		WithdrawableEpoch          uint64         `json:"withdrawable_epoch,string"`
	}{
		PublicKey:                  v.PublicKey(),
		WithdrawalCredentials:      v.WithdrawalCredentials(),
		EffectiveBalance:           v.EffectiveBalance(),
		Slashed:                    v.Slashed(),
		ActivationEligibilityEpoch: v.ActivationEligibilityEpoch(),
		ActivationEpoch:            v.ActivationEpoch(),
		ExitEpoch:                  v.ExitEpoch(),
		WithdrawableEpoch:          v.WithdrawableEpoch(),
	})
	require.NoError(t, err)
	return out
}

func referenceValidatorSetJSON(t *testing.T, set *ValidatorSet) []byte {
	t.Helper()
	items := make([]json.RawMessage, 0, set.Length())
	for _, val := range set.All(0, set.Length()) {
		items = append(items, json.RawMessage(referenceValidatorJSON(t, val.Clone())))
	}
	out, err := json.Marshal(items)
	require.NoError(t, err)
	return out
}

func TestValidatorMarshalJSONMatchesReference(t *testing.T) {
	var allNibblesPK [48]byte
	var allNibblesWC [32]byte
	for i := range allNibblesPK {
		allNibblesPK[i] = byte((i%16)<<4 | ((15 - i%16) & 0x0f))
	}
	for i := range allNibblesWC {
		allNibblesWC[i] = byte(i*8 + 7)
	}

	cases := []struct {
		name string
		val  Validator
	}{
		{name: "zero", val: NewValidator()},
		{name: "active", val: NewValidatorFromParameters(allNibblesPK, allNibblesWC, 32_000_000_000, false, 0, 0, math.MaxUint64, math.MaxUint64)},
		{name: "slashed", val: NewValidatorFromParameters(allNibblesPK, allNibblesWC, 31_000_000_000, true, 1, 9, 10, 99)},
		{name: "max_unslashed", val: NewValidatorFromParameters(allNibblesPK, allNibblesWC, math.MaxUint64, false, math.MaxUint64, math.MaxUint64, math.MaxUint64, math.MaxUint64)},
		{name: "max_slashed", val: NewValidatorFromParameters(allNibblesPK, allNibblesWC, math.MaxUint64, true, math.MaxUint64, math.MaxUint64, math.MaxUint64, math.MaxUint64)},
		{name: "all_nibbles_boundaries", val: NewValidatorFromParameters(allNibblesPK, allNibblesWC, 10, false, 0, 1, 9, math.MaxInt64)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := referenceValidatorJSON(t, tc.val)

			gotVal, err := tc.val.MarshalJSON()
			require.NoError(t, err)
			require.Equal(t, string(want), string(gotVal))

			gotView, err := tc.val.View().MarshalJSON()
			require.NoError(t, err)
			require.Equal(t, string(want), string(gotView))

			gotStdVal, err := json.Marshal(tc.val)
			require.NoError(t, err)
			require.Equal(t, string(want), string(gotStdVal))

			gotStdView, err := json.Marshal(tc.val.View())
			require.NoError(t, err)
			require.Equal(t, string(want), string(gotStdView))

			var decoded Validator
			require.NoError(t, json.Unmarshal(gotVal, &decoded))
			require.Equal(t, tc.val, decoded)
		})
	}
}

func TestValidatorSetMarshalJSONMatchesReference(t *testing.T) {
	t.Run("nil_pointer", func(t *testing.T) {
		var nilSet *ValidatorSet
		got, err := json.Marshal(nilSet)
		require.NoError(t, err)
		require.Equal(t, "null", string(got))
	})

	t.Run("zero_struct", func(t *testing.T) {
		var empty ValidatorSet
		got, err := empty.MarshalJSON()
		require.NoError(t, err)
		require.Equal(t, "[]", string(got))

		gotStd, err := json.Marshal(&empty)
		require.NoError(t, err)
		require.Equal(t, "[]", string(gotStd))
	})

	lengths := []int{0, 1, 2, 84, 85, 86, 128, 255, 256, 257, 512, 513}
	for _, progressive := range []bool{false, true} {
		for _, n := range lengths {
			name := fmt.Sprintf("progressive=%t/n=%d", progressive, n)
			t.Run(name, func(t *testing.T) {
				set := NewValidatorSet(1024)
				set.SetProgressiveHashing(progressive)
				rng := rand.New(rand.NewSource(1))
				for i := range n {
					v := randomValidatorBytes(rng)
					v.SetSlashed(i%2 == 1)
					set.Append(v)
				}

				want := referenceValidatorSetJSON(t, set)

				gotDirect, err := set.MarshalJSON()
				require.NoError(t, err)
				require.Equal(t, string(want), string(gotDirect))

				gotStd, err := json.Marshal(set)
				require.NoError(t, err)
				require.Equal(t, string(want), string(gotStd))

				if n <= 2 || n == 257 {
					decoded := NewValidatorSet(1024)
					require.NoError(t, decoded.UnmarshalJSON(gotDirect))
					require.Equal(t, n, decoded.Length())
					for i := range n {
						require.Equal(t, set.Get(i).Clone(), decoded.Get(i).Clone())
					}
				}
			})
		}
	}
}

func TestValidatorMarshalJSONDoesNotAlias(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	v := randomValidatorBytes(rng)
	got, err := v.MarshalJSON()
	require.NoError(t, err)
	snap := append([]byte(nil), got...)

	v.SetEffectiveBalance(999)
	v.SetSlashed(true)
	require.Equal(t, snap, got)

	set := NewValidatorSet(16)
	set.Append(randomValidatorBytes(rng))
	set.Append(randomValidatorBytes(rng))
	gotSet, err := set.MarshalJSON()
	require.NoError(t, err)
	snapSet := append([]byte(nil), gotSet...)

	set.SetEffectiveBalanceForValidatorAtIndex(0, 12345)
	set.SetValidatorSlashed(0, true)
	require.Equal(t, snapSet, gotSet)
}

func TestValidatorAppendJSONReusesBuffer(t *testing.T) {
	view := randomValidatorBytes(rand.New(rand.NewSource(1))).View()
	buf := make([]byte, 0, validatorJSONMaxSize)
	appendAllocs := testing.AllocsPerRun(10, func() {
		buf = view.AppendJSON(buf[:0])
	})
	require.Zero(t, appendAllocs)

	prefixed := view.AppendJSON([]byte("prefix:"))
	require.Equal(t, "prefix:"+string(buf), string(prefixed))
}
