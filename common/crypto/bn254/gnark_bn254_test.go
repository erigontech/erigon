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

	"github.com/consensys/gnark-crypto/ecc/bn254"
	"github.com/stretchr/testify/require"
)

func TestAddG1MatchesGnark(t *testing.T) {
	_, _, g, _ := bn254.Generators()
	points := make([]bn254.G1Affine, 1, 40) // points[0] is infinity
	for i := range int64(16) {
		var p, neg bn254.G1Affine
		p.ScalarMultiplication(&g, new(big.Int).Exp(big.NewInt(i+2), big.NewInt(i*7), nil))
		neg.Neg(&p)
		points = append(points, p, neg)
	}
	for i := range points {
		for j := range points {
			var want bn254.G1Affine
			want.Add(&points[i], &points[j])
			require.Equal(t, want, AddG1(&points[i], &points[j]), "%d + %d", i, j)
		}
	}
}
