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
	"strings"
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
	_, _, g1, _ := bls12381.Generators()
	var proof, yG, zProof, c bls12381.G1Affine
	proof.ScalarMultiplication(&g1, k.BigInt(new(big.Int)))
	yG.ScalarMultiplication(&g1, y.BigInt(new(big.Int)))
	zProof.ScalarMultiplication(&proof, z.BigInt(new(big.Int)))
	c.Sub(&yG, &zProof)
	cases = append(cases, opening{c.Bytes(), goethkzg.SerializeScalar(z), goethkzg.SerializeScalar(y), proof.Bytes()})

	accepted := 0
	for _, c := range cases {
		if requireSameVerdict(t, c.commitment, c.z, c.y, c.proof) == nil {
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

// An opening of p(X) = a + bX is valid only under the [tau]G2 it was made for, so both verifiers
// must read that point from the configured setup.
func TestVerifyKZGProofUsesTheSetupTauG2(t *testing.T) {
	var tau, a, b, z, y, cScalar fr.Element
	tau.MustSetRandom()
	a.MustSetRandom()
	b.MustSetRandom()
	z.MustSetRandom()
	y.Mul(&b, &z).Add(&y, &a)
	cScalar.Mul(&b, &tau).Add(&cScalar, &a)
	_, _, g1, g2 := bls12381.Generators()
	var c, proof bls12381.G1Affine
	c.ScalarMultiplication(&g1, cScalar.BigInt(new(big.Int)))
	proof.ScalarMultiplication(&g1, b.BigInt(new(big.Int))) // (p(tau) - p(z)) / (tau - z) = b
	commitment, zS, yS, proofS := goethkzg.KZGCommitment(c.Bytes()), goethkzg.SerializeScalar(z), goethkzg.SerializeScalar(y), goethkzg.KZGProof(proof.Bytes())

	require.Error(t, requireSameVerdict(t, commitment, zS, yS, proofS), "valid under the mainnet setup")
	useCustomSetup(t, func(s *goethkzg.JSONTrustedSetup) {
		var tauG2 bls12381.G2Affine
		tauG2.ScalarMultiplication(&g2, tau.BigInt(new(big.Int)))
		enc := tauG2.Bytes()
		s.SetupG2[1] = "0x" + hex.EncodeToString(enc[:])
	})
	require.NoError(t, requireSameVerdict(t, commitment, zS, yS, proofS))
}

// requireSameVerdict checks verifyKZGProof against go-eth-kzg's VerifyKZGProof, including the error text.
func requireSameVerdict(t testing.TB, commitment goethkzg.KZGCommitment, z, y goethkzg.Scalar, proof goethkzg.KZGProof) error {
	want := Ctx().VerifyKZGProof(commitment, z, y, proof)
	got := verifyKZGProof(commitment, z, y, proof)
	if want == nil || got == nil {
		require.Equal(t, want, got)
	} else {
		require.EqualError(t, got, want.Error())
	}
	return got
}

// The verify_kzg_proof vectors of the consensus specs, from go-eth-kzg v1.5.0.
func TestVerifyKZGProofVectors(t *testing.T) {
	data, err := os.ReadFile("testdata/verify_kzg_proof.json")
	require.NoError(t, err)
	var cases []struct {
		Name, Commitment, Z, Y, Proof string
		Output                        *bool
	}
	require.NoError(t, json.Unmarshal(data, &cases))
	require.Len(t, cases, 122)
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			var commitment goethkzg.KZGCommitment
			var proof goethkzg.KZGProof
			var z, y goethkzg.Scalar
			for _, f := range []struct {
				dst []byte
				hex string
			}{{commitment[:], tc.Commitment}, {z[:], tc.Z}, {y[:], tc.Y}, {proof[:], tc.Proof}} {
				b, err := hex.DecodeString(strings.TrimPrefix(f.hex, "0x"))
				if err != nil || len(b) != len(f.dst) {
					require.Nil(t, tc.Output, "a malformed input must not verify")
					return
				}
				copy(f.dst, b)
			}
			err := requireSameVerdict(t, commitment, z, y, proof)
			switch {
			case tc.Output == nil:
				require.Error(t, err)
			case *tc.Output:
				require.NoError(t, err)
			default:
				require.EqualError(t, err, "can't verify opening proof")
			}
		})
	}
}

func FuzzVerifyKZGProof(f *testing.F) {
	ctx := Ctx()
	blob := randBlob()
	commitment, err := ctx.BlobToKZGCommitment(&blob, 0)
	require.NoError(f, err)
	z := goethkzg.Scalar(randFieldElement())
	proof, y, err := ctx.ComputeKZGProof(&blob, z, 0)
	require.NoError(f, err)
	var notInG1 bls12381.G1Affine
	notInG1.Y.SetUint64(2)
	outside := notInG1.Bytes()
	infinity := [48]byte{0xc0}
	f.Add(commitment[:], z[:], y[:], proof[:])
	f.Add(outside[:], z[:], y[:], proof[:])
	f.Add(commitment[:], z[:], y[:], outside[:])
	f.Add(infinity[:], z[:], y[:], infinity[:])
	f.Fuzz(func(t *testing.T, c, zb, yb, p []byte) {
		var commitment goethkzg.KZGCommitment
		var proof goethkzg.KZGProof
		var z, y goethkzg.Scalar
		copy(commitment[:], c)
		copy(z[:], zb)
		copy(y[:], yb)
		copy(proof[:], p)
		_ = requireSameVerdict(t, commitment, z, y, proof)
	})
}
