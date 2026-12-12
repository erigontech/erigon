// Copyright 2024 The Erigon Authors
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
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"strings"
	"sync"

	bls12381 "github.com/consensys/gnark-crypto/ecc/bls12-381"
	"github.com/consensys/gnark-crypto/ecc/bls12-381/fr"
	goethkzg "github.com/crate-crypto/go-eth-kzg"
)

const (
	BlobCommitmentVersionKZG uint8 = 0x01
	PrecompileInputLength    int   = 192
	// DataPerBlob is the minimum number of cells (out of goethkzg.CellsPerExtBlob)
	// needed to recover a blob via Reed-Solomon decoding.
	DataPerBlob = goethkzg.CellsPerExtBlob / 2 //64
)

type VersionedHash [32]byte

// mainnetTrustedSetup is the mainnet setup, identical to the one go-eth-kzg embeds but does not export.
//
//go:embed trusted_setup.json
var mainnetTrustedSetup []byte

var (
	errInvalidInputLength = errors.New("invalid input length")

	// The value that gets returned when the `verify_kzg_proof“ precompile is called
	precompileReturnValue [64]byte

	trustedSetupFile string
	trustedSetup     *goethkzg.JSONTrustedSetup

	gokzgCtx      *goethkzg.Context
	initCryptoCtx sync.Once

	// setupG1 is the G1 generator; setupG2Lines are the Miller loop lines of the setup's -G2 and [tau]G2.
	setupG1      bls12381.G1Affine
	setupG2Lines [2][2][len(bls12381.LoopCounter) - 1]bls12381.LineEvaluationAff
)

func init() {
	new(big.Int).SetUint64(goethkzg.ScalarsPerBlob).FillBytes(precompileReturnValue[:32])
	copy(precompileReturnValue[32:], goethkzg.BlsModulus[:])
}

func SetTrustedSetupFilePath(path string) {
	trustedSetupFile = path
}

// TrustedSetup returns the setup that the go-eth-kzg context was built from.
func TrustedSetup() *goethkzg.JSONTrustedSetup {
	InitKZGCtx()
	return trustedSetup
}

// InitKZGCtx initializes the global context object returned via CryptoCtx
func InitKZGCtx() {
	initCryptoCtx.Do(func() {
		var err error
		setupJSON := mainnetTrustedSetup
		if trustedSetupFile != "" {
			if setupJSON, err = os.ReadFile(trustedSetupFile); err != nil {
				panic(fmt.Sprintf("could not read file, err: %v", err))
			}
		}

		trustedSetup = new(goethkzg.JSONTrustedSetup)
		if err = json.Unmarshal(setupJSON, trustedSetup); err != nil {
			panic(fmt.Sprintf("could not unmarshal, err: %v", err))
		}

		gokzgCtx, err = goethkzg.NewContext4096(trustedSetup)
		if err != nil {
			panic(fmt.Sprintf("could not create KZG context, err: %v", err))
		}
		if err = initSetupPoints(trustedSetup); err != nil {
			panic(fmt.Sprintf("could not parse trusted setup points, err: %v", err))
		}
	})
}

// initSetupPoints reads the setup like goethkzg.NewContext4096: the canonical G1 generator, G2 points without subgroup checks.
func initSetupPoints(setup *goethkzg.JSONTrustedSetup) error {
	_, _, setupG1, _ = bls12381.Generators()
	var g2 [2]bls12381.G2Affine
	for i := range g2 {
		b, err := hex.DecodeString(strings.TrimPrefix(setup.SetupG2[i], "0x"))
		if err != nil {
			return err
		}
		if err := bls12381.NewDecoder(bytes.NewReader(b), bls12381.NoSubgroupChecks()).Decode(&g2[i]); err != nil {
			return err
		}
	}
	g2[0].Neg(&g2[0])
	setupG2Lines = [2][2][len(bls12381.LoopCounter) - 1]bls12381.LineEvaluationAff{bls12381.PrecomputeLines(g2[0]), bls12381.PrecomputeLines(g2[1])}
	return nil
}

// verifyKZGProof is goethkzg.Context.VerifyKZGProof with both G2 points fixed: it checks
// e(C - [y]G1 + [z]proof, G2) == e(proof, [tau]G2), which equals the spec's e(C - [y]G1, G2) == e(proof, [tau - z]G2),
// so it multiplies in G1 instead of G2 and uses the precomputed Miller loop lines.
func verifyKZGProof(commitment goethkzg.KZGCommitment, z, y goethkzg.Scalar, proof goethkzg.KZGProof) error {
	InitKZGCtx()
	yFr, err := goethkzg.DeserializeScalar(y)
	if err != nil {
		return err
	}
	zFr, err := goethkzg.DeserializeScalar(z)
	if err != nil {
		return err
	}
	c, err := goethkzg.DeserializeKZGCommitment(commitment)
	if err != nil {
		return err
	}
	pi, err := goethkzg.DeserializeKZGProof(proof)
	if err != nil {
		return err
	}
	var negY fr.Element
	negY.Neg(&yFr)
	var lhs bls12381.G1Jac
	lhs.JointScalarMultiplication(&setupG1, &pi, negY.BigInt(new(big.Int)), zFr.BigInt(new(big.Int)))
	lhs.AddMixed(&c)
	var lhsAff bls12381.G1Affine
	lhsAff.FromJacobian(&lhs)
	lines := setupG2Lines // PairingCheckFixedQ scales the lines by the G1 points in place
	ok, err := bls12381.PairingCheckFixedQ([]bls12381.G1Affine{lhsAff, pi}, lines[:])
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("can't verify opening proof")
	}
	return nil
}

// Ctx returns a context object that stores all of the necessary configurations to allow one to
// create and verify blob proofs.  This function is expensive to run if the crypto context isn't
// initialized, so production services should pre-initialize by calling InitKZGCtx.
func Ctx() *goethkzg.Context {
	InitKZGCtx()
	return gokzgCtx
}

// KZGToVersionedHash implements kzg_to_versioned_hash from EIP-4844
func KZGToVersionedHash(kzg goethkzg.KZGCommitment) VersionedHash {
	h := sha256.Sum256(kzg[:])
	h[0] = BlobCommitmentVersionKZG

	return VersionedHash(h)
}

// PointEvaluationPrecompile implements point_evaluation_precompile from EIP-4844
func PointEvaluationPrecompile(input []byte) ([]byte, error) {
	if len(input) != PrecompileInputLength {
		return nil, errInvalidInputLength
	}
	// versioned hash: first 32 bytes
	var versionedHash [32]byte
	copy(versionedHash[:], input[:32])

	var x, y [32]byte
	// Evaluation point: next 32 bytes
	copy(x[:], input[32:64])
	// Expected output: next 32 bytes
	copy(y[:], input[64:96])

	// input kzg point: next 48 bytes
	var dataKZG [48]byte
	copy(dataKZG[:], input[96:144])
	if KZGToVersionedHash(dataKZG) != versionedHash {
		return nil, errors.New("mismatched versioned hash")
	}

	// Quotient kzg: next 48 bytes
	var quotientKZG [48]byte
	copy(quotientKZG[:], input[144:PrecompileInputLength])

	if err := verifyKZGProof(dataKZG, x, y, quotientKZG); err != nil {
		return nil, fmt.Errorf("verify_kzg_proof error: %w", err)
	}

	result := precompileReturnValue // copy the value

	return result[:], nil
}
