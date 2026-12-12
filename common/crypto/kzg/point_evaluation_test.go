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
	"encoding/hex"
	"encoding/json"
	"math/big"
	"os"
	"path/filepath"
	"sync"
	"testing"

	bls12381 "github.com/consensys/gnark-crypto/ecc/bls12-381"
	"github.com/consensys/gnark-crypto/ecc/bls12-381/fp"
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
	valid := []opening{
		open(randBlob(), randFieldElement()), open(randBlob(), randFieldElement()),
		open(randBlob(), goethkzg.Scalar{}), open(randBlob(), one), open(constant, randFieldElement()),
		open(goethkzg.Blob{}, randFieldElement()),
	}

	var cases []opening
	for i, o := range valid {
		other := valid[(i+1)%len(valid)]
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
	// C = [y]G1 - [z]proof with proof != O makes the fixed-G2 left point the identity; both must reject it.
	var y, z, k fr.Element
	y.MustSetRandom()
	z.MustSetRandom()
	k.MustSetRandom()
	var proof, yG, zProof, c bls12381.G1Affine
	proof.ScalarMultiplication(&setupG1, k.BigInt(new(big.Int)))
	yG.ScalarMultiplication(&setupG1, y.BigInt(new(big.Int)))
	zProof.ScalarMultiplication(&proof, z.BigInt(new(big.Int)))
	c.Sub(&yG, &zProof)
	cases = append(cases, opening{c.Bytes(), goethkzg.SerializeScalar(z), goethkzg.SerializeScalar(y), proof.Bytes()})

	accepted := 0
	for i, c := range cases {
		want := ctx.VerifyKZGProof(c.commitment, c.z, c.y, c.proof)
		got := verifyKZGProof(c.commitment, c.z, c.y, c.proof)
		require.Equal(t, want == nil, got == nil, "case %d: go-eth-kzg %v, fixed G2 %v", i, want, got)
		if got == nil {
			accepted++
		}
	}
	require.GreaterOrEqual(t, accepted, len(valid))
}

func useCustomSetup(t *testing.T, change func(*goethkzg.JSONTrustedSetup)) {
	t.Helper()
	var setup goethkzg.JSONTrustedSetup
	require.NoError(t, json.Unmarshal(mainnetTrustedSetup, &setup))
	change(&setup)
	_, err := goethkzg.NewContext4096(&setup)
	require.NoError(t, err)
	data, err := json.Marshal(&setup)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "setup.json")
	require.NoError(t, os.WriteFile(path, data, 0o600))
	previous := trustedSetupFile
	SetTrustedSetupFilePath(path)
	initCryptoCtx = sync.Once{}
	t.Cleanup(func() {
		SetTrustedSetupFilePath(previous)
		initCryptoCtx = sync.Once{}
	})
}

// go-eth-kzg verifies with the canonical G1 generator and parses the setup without subgroup checks.
func TestVerifyKZGProofCustomSetup(t *testing.T) {
	_, _, g1, _ := bls12381.Generators()
	commitment := goethkzg.KZGCommitment(g1.Bytes())
	var zero, one goethkzg.Scalar
	one[31] = 1
	infinity := goethkzg.KZGProof{0xc0}
	var notInG1 bls12381.G1Affine
	notInG1.Y.SetUint64(2)
	require.True(t, notInG1.IsOnCurve())
	require.False(t, notInG1.IsInSubGroup())
	notInG2Jac := bls12381.GeneratePointNotInG2(bls12381.E2{A0: fp.NewElement(5)})
	var notInG2 bls12381.G2Affine
	notInG2.FromJacobian(&notInG2Jac)
	require.False(t, notInG2.IsInSubGroup())

	for name, change := range map[string]func(*goethkzg.JSONTrustedSetup){
		"g1 monomial 0 at infinity": func(s *goethkzg.JSONTrustedSetup) {
			s.SetupG1Monomial[0] = "0x" + hex.EncodeToString(infinity[:])
		},
		"g1 monomial 0 outside the subgroup": func(s *goethkzg.JSONTrustedSetup) {
			b := notInG1.Bytes()
			s.SetupG1Monomial[0] = "0x" + hex.EncodeToString(b[:])
		},
		"tau g2 outside the subgroup": func(s *goethkzg.JSONTrustedSetup) {
			b := notInG2.Bytes()
			s.SetupG2[1] = "0x" + hex.EncodeToString(b[:])
		},
	} {
		t.Run(name, func(t *testing.T) {
			useCustomSetup(t, change)
			require.NoError(t, Ctx().VerifyKZGProof(commitment, zero, one, infinity))
			require.NoError(t, verifyKZGProof(commitment, zero, one, infinity))
			require.Error(t, verifyKZGProof(commitment, zero, zero, infinity))
		})
	}
}
