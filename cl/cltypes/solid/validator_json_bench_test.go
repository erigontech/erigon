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
	"fmt"
	"math"
	"testing"
)

var validatorJSONBenchSink []byte

func benchRealisticValidator(i int) Validator {
	var pk [48]byte
	var wc [32]byte
	for j := range pk {
		pk[j] = byte(i*17 + j)
	}
	for j := range wc {
		wc[j] = byte(i*31 + j + 0x01)
	}
	binary.LittleEndian.PutUint32(pk[:4], uint32(i))
	wc[0] = 0x01
	slashed := i%97 == 0
	exitEpoch := uint64(math.MaxUint64)
	withdrawableEpoch := uint64(math.MaxUint64)
	if slashed {
		exitEpoch = uint64(200_000 + i%10_000)
		withdrawableEpoch = exitEpoch + 256
	}
	return NewValidatorFromParameters(
		pk,
		wc,
		32_000_000_000,
		slashed,
		uint64(i/4),
		uint64(i/4+4),
		exitEpoch,
		withdrawableEpoch,
	)
}

func benchRealisticValidatorSet(n int) *ValidatorSet {
	set := NewValidatorSet(n)
	for i := range n {
		set.Append(benchRealisticValidator(i))
	}
	return set
}

func BenchmarkValidatorMarshalJSON(b *testing.B) {
	val := benchRealisticValidator(42)
	view := val.View()
	sample, err := val.MarshalJSON()
	if err != nil {
		b.Fatal(err)
	}

	b.Run("validator", func(b *testing.B) {
		b.SetBytes(int64(len(sample)))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out, err := val.MarshalJSON()
			if err != nil {
				b.Fatal(err)
			}
			validatorJSONBenchSink = out
		}
	})

	b.Run("view", func(b *testing.B) {
		b.SetBytes(int64(len(sample)))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out, err := view.MarshalJSON()
			if err != nil {
				b.Fatal(err)
			}
			validatorJSONBenchSink = out
		}
	})
}

func BenchmarkValidatorSetMarshalJSON(b *testing.B) {
	for _, n := range []int{128, 65_536} {
		b.Run(fmt.Sprintf("%d", n), func(b *testing.B) {
			set := benchRealisticValidatorSet(n)
			sample, err := set.MarshalJSON()
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(sample)))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				out, err := set.MarshalJSON()
				if err != nil {
					b.Fatal(err)
				}
				validatorJSONBenchSink = out
			}
		})
	}
}
