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

package scid

import (
	"context"
	"fmt"
)

// Hybrid signs with secp256k1 and ML-DSA-44 together and requires both.
//
// A key is the two public keys joined, a signature the two signatures joined,
// and verification checks both. The classical half costs 64 bytes against
// ML-DSA's 2420, which buys the property that neither a break in one
// algorithm nor a flaw in one implementation is enough on its own.
//
// It is a suite like any other rather than a second envelope shape, so the
// header, the key length and the registry carry the whole difference.
//
// Its header tag is ours and describes nothing: a varsig header names one
// algorithm and one key, which cannot express two of each. It only has to be
// distinct from the other two.
var Hybrid = registerSuite(&Suite{
	name:          "secp256k1+ml-dsa-44",
	varsigHeader:  []byte{0x34, 0x01, 0xec, 0x01, 0x90, 0x24, 0x12, 0x71},
	publicKeySize: 33 + 1312,
	signatureSize: 64 + 2420,
	verify: func(pub, digest, sig []byte) bool {
		ecPub, mlPub := pub[:Secp256k1.publicKeySize], pub[Secp256k1.publicKeySize:]
		ecSig, mlSig := sig[:Secp256k1.signatureSize], sig[Secp256k1.signatureSize:]
		return Secp256k1.Verify(ecPub, digest, ecSig) && MLDSA44.Verify(mlPub, digest, mlSig)
	},
	derive: deriveHybrid,
})

// deriveHybrid uses each half's own KDF label, so a hybrid identity's
// classical half is the key that identity already had.
func deriveHybrid(seed []byte, generation uint32) (Signer, error) {
	ec, err := Secp256k1.derive(seed, generation)
	if err != nil {
		return nil, err
	}
	ml, err := MLDSA44.derive(seed, generation)
	if err != nil {
		return nil, err
	}
	return hybridSigner{classical: ec, postQuantum: ml}, nil
}

type hybridSigner struct {
	classical   Signer
	postQuantum Signer
}

func (h hybridSigner) PublicKey() []byte {
	return append(append([]byte(nil), h.classical.PublicKey()...), h.postQuantum.PublicKey()...)
}

func (h hybridSigner) Sign(ctx context.Context, digest []byte) ([]byte, error) {
	ecSig, err := h.classical.Sign(ctx, digest)
	if err != nil {
		return nil, err
	}
	// Trimmed before joining: a recovery byte in the middle of the
	// concatenation would shift the post-quantum half out of place.
	ecCanonical, ok := Secp256k1.SignatureDroppingRecoveryByte(ecSig)
	if !ok {
		return nil, fmt.Errorf("hybrid: classical half is %d bytes", len(ecSig))
	}
	mlSig, err := h.postQuantum.Sign(ctx, digest)
	if err != nil {
		return nil, err
	}
	return append(append([]byte(nil), ecCanonical...), mlSig...), nil
}
