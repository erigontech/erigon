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
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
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

func diverseValidator(seed int) Validator {
	var pk [48]byte
	var wc [32]byte
	for i := range pk {
		pk[i] = byte(seed*17 + i)
	}
	for i := range wc {
		wc[i] = byte(seed*31 + i + 0x80)
	}
	binary.LittleEndian.PutUint32(pk[:4], uint32(seed))
	switch seed % 6 {
	case 0:
		return NewValidator()
	case 1:
		return NewValidatorFromParameters(
			pk, wc, 32_000_000_000, false,
			0, 0, math.MaxUint64, math.MaxUint64,
		)
	case 2:
		return NewValidatorFromParameters(
			pk, wc, 31_000_000_000, true,
			1, 9, 10, 99,
		)
	case 3:
		var maxPK [48]byte
		var maxWC [32]byte
		for i := range maxPK {
			maxPK[i] = 0xff
		}
		for i := range maxWC {
			maxWC[i] = 0xff
		}
		return NewValidatorFromParameters(
			maxPK, maxWC, math.MaxUint64, false,
			math.MaxUint64, math.MaxUint64, math.MaxUint64, math.MaxUint64,
		)
	case 4:
		return NewValidatorFromParameters(
			pk, wc, math.MaxInt64, true,
			math.MaxUint64, 100, math.MaxInt64, math.MaxUint64,
		)
	default:
		return NewValidatorFromParameters(
			pk, wc, uint64(seed)*1_000_000_000, seed%2 == 1,
			uint64(seed), uint64(seed+5), uint64(seed+100), uint64(seed+356),
		)
	}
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
		{name: "active", val: diverseValidator(1)},
		{name: "slashed", val: diverseValidator(2)},
		{name: "max_unslashed", val: diverseValidator(3)},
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
				for i := range n {
					set.Append(diverseValidator(i))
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
	v := diverseValidator(1)
	got, err := v.MarshalJSON()
	require.NoError(t, err)
	snap := append([]byte(nil), got...)

	v.SetEffectiveBalance(999)
	v.SetSlashed(true)
	require.Equal(t, snap, got)

	set := NewValidatorSet(16)
	set.Append(diverseValidator(1))
	set.Append(diverseValidator(2))
	gotSet, err := set.MarshalJSON()
	require.NoError(t, err)
	snapSet := append([]byte(nil), gotSet...)

	set.SetEffectiveBalanceForValidatorAtIndex(0, 12345)
	set.SetValidatorSlashed(0, true)
	require.Equal(t, snapSet, gotSet)
}

func TestValidatorSetMarshalJSONSingleAllocation(t *testing.T) {
	set := NewValidatorSet(512)
	for i := range 300 {
		set.Append(diverseValidator(i))
	}

	allocs := testing.AllocsPerRun(5, func() {
		out, err := set.MarshalJSON()
		if err != nil || len(out) == 0 {
			t.Fatal(err)
		}
	})
	require.Equal(t, float64(1), allocs)

	val := diverseValidator(3)
	valAllocs := testing.AllocsPerRun(10, func() {
		out, err := val.MarshalJSON()
		if err != nil || len(out) == 0 {
			t.Fatal(err)
		}
	})
	require.Equal(t, float64(1), valAllocs)

	view := val.View()
	buf := make([]byte, 0, validatorJSONMaxSize)
	appendAllocs := testing.AllocsPerRun(10, func() {
		buf = view.AppendJSON(buf[:0])
	})
	require.Zero(t, appendAllocs)
	require.Len(t, buf, validatorJSONMaxSize)
	require.Equal(t, validatorJSONMaxSize, cap(buf))

	prefixed := view.AppendJSON([]byte("prefix:"))
	require.Equal(t, "prefix:"+string(buf), string(prefixed))
}
