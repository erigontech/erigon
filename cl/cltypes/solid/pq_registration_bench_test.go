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
	"testing"

	"github.com/stretchr/testify/require"
)

const pqBenchElements = 1_000_000

func newPQBenchRegistration(i uint64) *ValidatorPQRegistration {
	r := &ValidatorPQRegistration{ValidatorIndex: i}
	binary.LittleEndian.PutUint64(r.PQData[:], i)
	return r
}

func newWarmPQBenchList(b *testing.B) *ListSSZ[*ValidatorPQRegistration] {
	list := NewValidatorPQRegistrationList(pqBenchElements * 2)
	for i := range uint64(pqBenchElements) {
		list.Append(newPQBenchRegistration(i))
	}
	_, err := list.HashSSZProgressive(nil)
	require.NoError(b, err)
	return list
}

type pqBenchMutation struct {
	name  string
	apply func(l *ListSSZ[*ValidatorPQRegistration], i uint64)
}

var pqBenchMutations = []pqBenchMutation{
	{"append", func(l *ListSSZ[*ValidatorPQRegistration], i uint64) {
		l.Append(newPQBenchRegistration(pqBenchElements + i))
	}},
	{"set", func(l *ListSSZ[*ValidatorPQRegistration], i uint64) {
		l.Set(int(i%pqBenchElements), newPQBenchRegistration(pqBenchElements+i))
	}},
	{"delete-middle", func(l *ListSSZ[*ValidatorPQRegistration], i uint64) {
		target := l.Get(l.Len() / 2)
		l.DeleteFunc(func(e *ValidatorPQRegistration) bool { return e == target })
	}},
}

func BenchmarkValidatorPQRegistrationsRehash(b *testing.B) {
	for _, m := range pqBenchMutations {
		b.Run(m.name, func(b *testing.B) {
			list := newWarmPQBenchList(b)
			b.ReportAllocs()
			b.ResetTimer()
			var i uint64
			for b.Loop() {
				m.apply(list, i)
				i++
				_, err := list.HashSSZProgressive(nil)
				require.NoError(b, err)
			}
		})
	}
}

func BenchmarkValidatorPQRegistrationsCopyMutateHash(b *testing.B) {
	for _, m := range pqBenchMutations {
		b.Run(m.name, func(b *testing.B) {
			list := newWarmPQBenchList(b)
			b.ReportAllocs()
			b.ResetTimer()
			var i uint64
			for b.Loop() {
				cpy := list.ShallowCopy()
				m.apply(cpy, i)
				i++
				_, err := cpy.HashSSZProgressive(nil)
				require.NoError(b, err)
			}
		})
	}
}

func BenchmarkValidatorPQRegistrationsSiblings(b *testing.B) {
	list := newWarmPQBenchList(b)
	b.ReportAllocs()
	b.ResetTimer()
	var i uint64
	for b.Loop() {
		for range 4 {
			cpy := list.ShallowCopy()
			cpy.Append(newPQBenchRegistration(pqBenchElements + i))
			i++
			_, err := cpy.HashSSZProgressive(nil)
			require.NoError(b, err)
		}
	}
}
