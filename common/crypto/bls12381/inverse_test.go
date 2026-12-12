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

package bls12381

import (
	"math/big"
	"testing"

	"github.com/consensys/gnark-crypto/ecc/bls12-381/fp"
	"github.com/stretchr/testify/require"
)

func TestInverseMatchesGnark(t *testing.T) {
	p := fp.Modulus()
	var xs []fp.Element
	for _, v := range []*big.Int{
		big.NewInt(0), big.NewInt(1), big.NewInt(2), new(big.Int).Sub(p, big.NewInt(1)),
		new(big.Int).Rsh(p, 1), new(big.Int).Lsh(big.NewInt(1), 380), new(big.Int).Lsh(big.NewInt(1), 62),
	} {
		var x fp.Element
		x.SetBigInt(v)
		xs = append(xs, x)
	}
	for range 20000 {
		var x fp.Element
		x.MustSetRandom()
		xs = append(xs, x)
	}
	for _, x := range xs {
		var got, want fp.Element
		inverse(&got, &x)
		want.Inverse(&x)
		require.Equal(t, want, got, "x %s", x.String())
	}
}
