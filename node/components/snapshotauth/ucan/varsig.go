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

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// signerSuite is the algorithm a signer's key belongs to, which is what
// decides the varsig header its envelopes declare.
func signerSuite(signer scid.Signer) (*scid.Suite, error) {
	suite, err := scid.SuiteForKey(signer.PublicKey())
	if err != nil {
		return nil, fmt.Errorf("ucan: %w", err)
	}
	return suite, nil
}

func signBody(ctx context.Context, signer scid.Signer, body []byte) ([]byte, error) {
	suite, err := signerSuite(signer)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(body)
	sig, err := signer.Sign(ctx, digest[:])
	if err != nil {
		return nil, err
	}
	// The signer returns what it produces; secp256k1 appends a recovery byte
	// the envelope must not carry, or one grant would have two CIDs.
	canonical, ok := suite.SignatureDroppingRecoveryByte(sig)
	if !ok {
		return nil, fmt.Errorf("ucan: %s signer returned %d bytes, want %d",
			suite.Name(), len(sig), suite.SignatureSize())
	}
	return canonical, nil
}

// verifyBody checks a signature against the authorities of the suite the body
// declares.
//
// Only keys of that suite are tried. A header naming one algorithm over a
// signature made by another is the swap the header exists to prevent, and it
// has to be refused here rather than left to the chance that the lengths
// disagree.
func verifyBody(header, body, sig []byte, authorities [][]byte) (bool, error) {
	suite, err := scid.SuiteForHeader(header)
	if err != nil {
		return false, fmt.Errorf("ucan: %w", err)
	}
	declared := make([][]byte, 0, len(authorities))
	for _, k := range authorities {
		if s, err := scid.SuiteForKey(k); err == nil && s == suite {
			declared = append(declared, k)
		}
	}
	if len(declared) == 0 {
		return false, fmt.Errorf("ucan: envelope declares %s but no authority holds a %s key",
			suite.Name(), suite.Name())
	}
	digest := sha256.Sum256(body)
	return scid.VerifyDigestByOneOf(declared, digest[:], sig), nil
}
