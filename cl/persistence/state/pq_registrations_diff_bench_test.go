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

func BenchmarkApplyPQRegistrationsRows(b *testing.B) {
	const entries, diffCount = 1_000_000, 1000
	cur := solid.NewPQRegistrations(2*entries, 1024)
	for i := range entries {
		cur.Validators.Append(pqValidator(uint64(i), 1))
	}
	full, err := cur.EncodeSSZ(nil)
	require.NoError(b, err)
	diffs := make([]PQRegistrationsDiff, diffCount)
	noBuilders := pqListPart(0, nil, nil)
	for i := range diffs {
		var v *solid.ValidatorPQRegistration
		var pos int
		if i%2 == 0 {
			pos, v = i*7, pqValidator(uint64(i*7), 2)
			cur.Validators.Set(pos, v)
		} else {
			pos, v = cur.Validators.Len(), pqValidator(uint64(entries+i), 1)
			cur.Validators.Append(v)
		}
		entry, err := v.EncodeSSZ(nil)
		require.NoError(b, err)
		diffs[i].Payload = pqStoredRow(append(pqListPart(uint32(cur.Validators.Len()), []uint32{uint32(pos)}, entry), noBuilders...))
	}
	want, err := cur.EncodeSSZ(nil)
	require.NoError(b, err)

	out := solid.NewPQRegistrations(2*entries, 1024)
	for b.Loop() {
		require.NoError(b, ApplyPQRegistrationsRows(full, diffs, out))
	}
	got, err := out.EncodeSSZ(nil)
	require.NoError(b, err)
	require.Equal(b, want, got)
}

func BenchmarkEncodePQRegistrationsDiff(b *testing.B) {
	const entries = 1_000_000
	cur := solid.NewPQRegistrations(2*entries, 1024)
	for i := range entries {
		cur.Validators.Append(pqValidator(uint64(i), 1))
	}
	pre := &solid.PQRegistrations{Validators: cur.Validators.ShallowCopy(), Builders: cur.Builders.ShallowCopy()}
	cur.Validators.Set(entries/2, pqValidator(entries/2, 2))

	for b.Loop() {
		_, err := EncodePQRegistrationsDiff(pre, cur)
		require.NoError(b, err)
	}
}
