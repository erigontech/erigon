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

	bls12381 "github.com/consensys/gnark-crypto/ecc/bls12-381"
	"github.com/consensys/gnark-crypto/ecc/bls12-381/fp"
	"github.com/consensys/gnark-crypto/ecc/bls12-381/fr"
	"github.com/stretchr/testify/require"
)

func TestAddMatchesGnark(t *testing.T) {
	_, _, g1, g2 := bls12381.Generators()
	var g1s []bls12381.G1Affine
	var g2s []bls12381.G2Affine
	for _, k := range []int64{0, 1, 2, 3, 5, 1 << 40} {
		var p1 bls12381.G1Affine
		var p2 bls12381.G2Affine
		p1.ScalarMultiplication(&g1, big.NewInt(k))
		p2.ScalarMultiplication(&g2, big.NewInt(k))
		g1s = append(g1s, p1)
		g2s = append(g2s, p2)
	}
	for range 20 {
		var k fr.Element
		k.MustSetRandom()
		var p1 bls12381.G1Affine
		var p2 bls12381.G2Affine
		p1.ScalarMultiplication(&g1, k.BigInt(new(big.Int)))
		p2.ScalarMultiplication(&g2, k.BigInt(new(big.Int)))
		g1s, g2s = append(g1s, p1), append(g2s, p2)
	}
	for k := range uint64(3) { // EIP-2537 ADD accepts points on the curve outside the subgroup
		var f fp.Element
		var e bls12381.E2
		f.SetUint64(k + 2)
		e.A0.SetUint64(k + 3)
		e.A1.SetUint64(k + 9)
		j1, j2 := bls12381.GeneratePointNotInG1(f), bls12381.GeneratePointNotInG2(e)
		var p1 bls12381.G1Affine
		var p2 bls12381.G2Affine
		p1.FromJacobian(&j1)
		p2.FromJacobian(&j2)
		g1s, g2s = append(g1s, p1), append(g2s, p2)
	}
	n1, n2 := g1s[1], g2s[1]
	n1.Neg(&n1)
	n2.Neg(&n2)
	g1s, g2s = append(g1s, n1), append(g2s, n2)
	for _, a := range g1s {
		for _, b := range g1s {
			var want bls12381.G1Affine
			want.Add(&a, &b)
			require.Equal(t, want, AddG1(&a, &b))
		}
	}
	for _, a := range g2s {
		for _, b := range g2s {
			var want bls12381.G2Affine
			want.Add(&a, &b)
			require.Equal(t, want, AddG2(&a, &b))
		}
	}
}
