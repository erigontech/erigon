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

package kzg

import (
	"testing"

	"github.com/consensys/gnark-crypto/ecc/bls12-381/fr"
	goethkzg "github.com/crate-crypto/go-eth-kzg"
	"github.com/stretchr/testify/require"
)

func TestVerifyKZGProofMatchesGoEthKZG(t *testing.T) {
	ctx := Ctx()
	type opening struct {
		commitment goethkzg.KZGCommitment
		z, y       goethkzg.Scalar
		proof      goethkzg.KZGProof
	}
	open := func(blob goethkzg.Blob, z goethkzg.Scalar) opening {
		commitment, err := ctx.BlobToKZGCommitment(&blob, 0)
		require.NoError(t, err)
		proof, y, err := ctx.ComputeKZGProof(&blob, z, 0)
		require.NoError(t, err)
		return opening{commitment, z, y, proof}
	}
	var constant goethkzg.Blob
	for i := 31; i < len(constant); i += goethkzg.SerializedScalarSize {
		constant[i] = 7
	}
	one := goethkzg.SerializeScalar(fr.One())
	openings := []opening{open(randBlob(), randFieldElement()), open(randBlob(), randFieldElement()),
		open(randBlob(), goethkzg.Scalar{}), open(randBlob(), one), open(constant, randFieldElement()),
		open(goethkzg.Blob{}, randFieldElement())}

	var cases []opening
	for i, o := range openings {
		other := openings[(i+1)%len(openings)]
		wrongY := o
		wrongY.y[31] ^= 1
		wrongZ := o
		wrongZ.z = randFieldElement()
		nonCanonical := o
		nonCanonical.y = goethkzg.Scalar(goethkzg.BlsModulus)
		badPoint := o
		badPoint.proof[47] ^= 1
		cases = append(cases, o, wrongY, wrongZ, nonCanonical, badPoint,
			opening{other.commitment, o.z, o.y, o.proof}, opening{o.commitment, o.z, o.y, other.proof})
	}
	valid := 0
	for i, c := range cases {
		want := ctx.VerifyKZGProof(c.commitment, c.z, c.y, c.proof)
		got := verifyKZGProof(c.commitment, c.z, c.y, c.proof)
		require.Equal(t, want == nil, got == nil, "case %d: go-eth-kzg %v, fixed G2 %v", i, want, got)
		if got == nil {
			valid++
		}
	}
	require.GreaterOrEqual(t, valid, len(openings))
}
