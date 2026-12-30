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

package vm

import (
	"github.com/cloudflare/circl/sign/mldsa/mldsa65"
	"github.com/cloudflare/circl/sign/slhdsa"

	"github.com/erigontech/erigon/execution/protocol/params"
)

// Post-quantum signature verification precompiles (BEP-736). Input is
// pubkey || 32-byte message || signature. Any malformed input or invalid
// signature returns 32 zero bytes, not an error, so the full gas is charged.
const (
	pqMessageSize       = 32
	mlDSA65MessageEnd   = mldsa65.PublicKeySize + pqMessageSize
	slhDSAPublicKeySize = 32
	slhDSASignatureSize = 7856
	slhDSAMessageEnd    = slhDSAPublicKeySize + pqMessageSize
)

type mlDSA65Verify struct{}

func (c *mlDSA65Verify) RequiredGas(input []byte) uint64 { return params.MLDSA65VerifyGas }

func (c *mlDSA65Verify) Name() string { return "MLDSA65Verify" }

func (c *mlDSA65Verify) Run(input []byte) ([]byte, error) {
	if len(input) != mlDSA65MessageEnd+mldsa65.SignatureSize {
		return false32Byte, nil
	}
	var publicKey mldsa65.PublicKey
	if err := publicKey.UnmarshalBinary(input[:mldsa65.PublicKeySize]); err != nil {
		return false32Byte, nil
	}
	if !mldsa65.Verify(&publicKey, input[mldsa65.PublicKeySize:mlDSA65MessageEnd], nil, input[mlDSA65MessageEnd:]) {
		return false32Byte, nil
	}
	return true32Byte, nil
}

type slhDSASHA2128sVerify struct{}

func (c *slhDSASHA2128sVerify) RequiredGas(input []byte) uint64 {
	return params.SLHDSASHA2128sVerifyGas
}

func (c *slhDSASHA2128sVerify) Name() string { return "SLHDSASHA2128sVerify" }

func (c *slhDSASHA2128sVerify) Run(input []byte) ([]byte, error) {
	if len(input) != slhDSAMessageEnd+slhDSASignatureSize {
		return false32Byte, nil
	}
	publicKey := slhdsa.PublicKey{ID: slhdsa.SHA2_128s}
	if err := publicKey.UnmarshalBinary(input[:slhDSAPublicKeySize]); err != nil {
		return false32Byte, nil
	}
	message := slhdsa.NewMessage(input[slhDSAPublicKeySize:slhDSAMessageEnd])
	if !slhdsa.Verify(&publicKey, message, input[slhDSAMessageEnd:], nil) {
		return false32Byte, nil
	}
	return true32Byte, nil
}
