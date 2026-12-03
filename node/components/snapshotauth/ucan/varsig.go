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

package ucan

import (
	"context"
	"crypto/sha256"
	"fmt"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// varsigHeader is varsig v1: ECDSA on secp256k1 over SHA2-256, DAG-CBOR
// payload. Under it a signature is r || s in low-S form, with no recovery byte.
var varsigHeader = []byte{0x34, 0x01, 0xec, 0x01, 0xe7, 0x01, 0x12, 0x71}

const signatureLen = 64

func signBody(ctx context.Context, signer scid.Signer, body []byte) ([]byte, error) {
	digest := sha256.Sum256(body)
	sig, err := signer.Sign(ctx, digest[:])
	if err != nil {
		return nil, err
	}
	if len(sig) < signatureLen {
		return nil, fmt.Errorf("ucan: signer returned %d bytes", len(sig))
	}
	return sig[:signatureLen], nil
}

func signedByOneOf(body, sig []byte, authorities [][]byte) (bool, error) {
	if len(sig) != signatureLen {
		return false, fmt.Errorf("ucan: signature is %d bytes, want %d", len(sig), signatureLen)
	}
	digest := sha256.Sum256(body)
	for _, k := range authorities {
		if crypto.VerifySignature(k, digest[:], sig) {
			return true, nil
		}
	}
	return false, nil
}
