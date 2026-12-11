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
	bls12381 "github.com/consensys/gnark-crypto/ecc/bls12-381"
	"github.com/consensys/gnark-crypto/ecc/bls12-381/fp"
)

// AddG1 returns a + b. G1Affine.Add goes through Jacobian coordinates, which costs more
// multiplications than the affine formula for the same single inversion.
func AddG1(a, b *bls12381.G1Affine) (sum bls12381.G1Affine) {
	if a.X.Equal(&b.X) || a.IsInfinity() || b.IsInfinity() {
		sum.Add(a, b)
		return sum
	}
	var slope, dx fp.Element
	dx.Sub(&b.X, &a.X)
	slope.Sub(&b.Y, &a.Y)
	inverse(&dx, &dx)
	slope.Mul(&slope, &dx)
	sum.X.Square(&slope).Sub(&sum.X, &a.X).Sub(&sum.X, &b.X)
	sum.Y.Sub(&a.X, &sum.X).Mul(&sum.Y, &slope).Sub(&sum.Y, &a.Y)
	return sum
}

// AddG2 is AddG1 for G2: 1/(x0 + x1*u) = (x0 - x1*u)/(x0^2 + x1^2), as u^2 = -1.
func AddG2(a, b *bls12381.G2Affine) (sum bls12381.G2Affine) {
	if a.X.Equal(&b.X) || a.IsInfinity() || b.IsInfinity() {
		sum.Add(a, b)
		return sum
	}
	var slope, dx bls12381.E2
	dx.Sub(&b.X, &a.X)
	slope.Sub(&b.Y, &a.Y)
	var norm, t fp.Element
	norm.Square(&dx.A0)
	t.Square(&dx.A1)
	norm.Add(&norm, &t)
	inverse(&norm, &norm)
	dx.A0.Mul(&dx.A0, &norm)
	dx.A1.Mul(&dx.A1, &norm).Neg(&dx.A1)
	slope.Mul(&slope, &dx)
	sum.X.Square(&slope).Sub(&sum.X, &a.X).Sub(&sum.X, &b.X)
	sum.Y.Sub(&a.X, &sum.X).Mul(&sum.Y, &slope).Sub(&sum.Y, &a.Y)
	return sum
}
