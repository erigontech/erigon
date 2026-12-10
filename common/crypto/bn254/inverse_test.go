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

package bn254

import (
	"math/big"
	"testing"

	"github.com/consensys/gnark-crypto/ecc/bn254/fp"
	"github.com/stretchr/testify/require"
)

func TestInverseMatchesGnark(t *testing.T) {
	var pMinus1, half, top fp.Element
	pMinus1.SetBigInt(new(big.Int).Sub(fp.Modulus(), big.NewInt(1)))
	half.SetBigInt(new(big.Int).Rsh(fp.Modulus(), 1))
	top.SetBigInt(new(big.Int).Lsh(big.NewInt(1), 253))
	edge := []fp.Element{{}, fp.One(), pMinus1, half, top, {1, 0, 0, 0}, {0, 0, 0, 1}}
	check := func(x fp.Element) {
		var got, want, one fp.Element
		inverse(&got, &x)
		want.Inverse(&x)
		require.Equal(t, want, got, "x=%s", x.String())
		if !x.IsZero() {
			require.True(t, one.Mul(&x, &got).IsOne(), "x=%s", x.String())
		}
		aliased := x
		inverse(&aliased, &aliased)
		require.Equal(t, want, aliased, "aliased x=%s", x.String())
	}
	for _, x := range edge {
		check(x)
	}
	// Raw Montgomery words around the 62-bit limb edges and powers of two.
	p := fp.Modulus()
	for _, bit := range []uint{1, 61, 62, 63, 64, 123, 124, 125, 185, 186, 187, 247, 248, 249, 253} {
		pow := new(big.Int).Lsh(big.NewInt(1), bit)
		for _, v := range []*big.Int{pow, new(big.Int).Sub(pow, big.NewInt(1)), new(big.Int).Sub(p, pow)} {
			if v.Sign() > 0 && v.Cmp(p) < 0 {
				check(wordsOf(v))
			}
		}
	}
	for range 100_000 {
		var x fp.Element
		_, err := x.SetRandom()
		require.NoError(t, err)
		check(x)
	}
}

func BenchmarkInverse(b *testing.B) {
	xs := make([]fp.Element, 1024)
	for i := range xs {
		_, _ = xs[i].SetRandom()
	}
	var z fp.Element
	b.Run("gnark", func(b *testing.B) {
		i := 0
		for b.Loop() {
			z.Inverse(&xs[i%len(xs)])
			i++
		}
	})
	b.Run("safegcd", func(b *testing.B) {
		i := 0
		for b.Loop() {
			inverse(&z, &xs[i%len(xs)])
			i++
		}
	})
}
