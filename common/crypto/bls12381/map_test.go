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
	"testing"

	bls12381 "github.com/consensys/gnark-crypto/ecc/bls12-381"
	"github.com/consensys/gnark-crypto/ecc/bls12-381/fp"
)

func TestMapToG2MatchesGnark(t *testing.T) {
	var one, minusOne fp.Element
	one.SetOne()
	minusOne.Neg(&one)
	edges := []fp.Element{{}, one, minusOne}
	var inputs []bls12381.E2
	for _, a := range edges {
		for _, b := range edges {
			inputs = append(inputs, bls12381.E2{A0: a, A1: b})
		}
	}
	for range 1000 {
		var u bls12381.E2
		u.A0.MustSetRandom()
		u.A1.MustSetRandom()
		inputs = append(inputs, u)
	}
	for _, u := range inputs {
		want := bls12381.MapToG2(u)
		if got := MapToG2(u); !got.Equal(&want) {
			t.Fatalf("MapToG2(%v) = %v, want %v", u, got, want)
		}
	}
}
