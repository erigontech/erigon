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

package state_accessors

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes/solid"
)

func BenchmarkApplyPQRegistrationsDiffs(b *testing.B) {
	const entries, diffCount = 1_000_000, 1000
	cur := solid.NewPQRegistrations(2*entries, 1024)
	for i := range entries {
		cur.Validators.Append(pqValidator(uint64(i), 1))
	}
	full, err := cur.EncodeSSZ(nil)
	require.NoError(b, err)
	diffs := make([][]byte, diffCount)
	for i := range diffs {
		var e *solid.ValidatorPQRegistration
		if i%2 == 0 {
			e = pqValidator(uint64(i*7), 2)
			cur.Validators.Set(i*7, e)
		} else {
			e = pqValidator(uint64(entries+i), 1)
			cur.Validators.Append(e)
		}
		raw, err := e.EncodeSSZ(nil)
		require.NoError(b, err)
		diff := appendPQEntries(appendPQEntries(nil, nil), [][]byte{raw})
		diff = appendPQEntries(appendPQEntries(diff, nil), nil)
		diffs[i] = diff
	}
	want, err := cur.EncodeSSZ(nil)
	require.NoError(b, err)

	out := solid.NewPQRegistrations(2*entries, 1024)
	for b.Loop() {
		require.NoError(b, ApplyPQRegistrationsDiffs(full, diffs, out))
	}
	got, err := out.EncodeSSZ(nil)
	require.NoError(b, err)
	require.Equal(b, want, got)
}

func BenchmarkEncodePQRegistrationsDiff(b *testing.B) {
	const entries = 1_000_000
	pre := solid.NewPQRegistrations(2*entries, 1024)
	for i := range entries {
		pre.Validators.Append(pqValidator(uint64(i), 1))
	}
	preSSZ, err := pre.EncodeSSZ(nil)
	require.NoError(b, err)
	pre.Validators.Set(entries/2, pqValidator(entries/2, 2))
	postSSZ, err := pre.EncodeSSZ(nil)
	require.NoError(b, err)

	for b.Loop() {
		_, ok, err := EncodePQRegistrationsDiff(preSSZ, postSSZ)
		require.NoError(b, err)
		require.True(b, ok)
	}
}
