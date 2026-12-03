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
	"crypto/mldsa"
	"crypto/sha256"
	"fmt"
	"io"

	"golang.org/x/crypto/hkdf"
)

// MLDSA44 is ML-DSA-44 (FIPS 204) over SHA2-256 with a DAG-CBOR payload.
//
// The varsig header spells ml-dsa-44-pub (multicodec 0x1210) in both the
// algorithm and key positions, because the registry has no separate signature
// algorithm code for ML-DSA the way it has es256k for ECDSA. That code is
// still draft, so these bytes are provisional: they are wire, and a test pins
// them so reconciling with the registry is a deliberate break.
var MLDSA44 = registerSuite(&Suite{
	name:          "ml-dsa-44",
	varsigHeader:  []byte{0x34, 0x01, 0x90, 0x24, 0x90, 0x24, 0x12, 0x71},
	publicKeySize: mldsa.MLDSA44PublicKeySize,
	signatureSize: mldsa.MLDSA44SignatureSize,
	verify: func(pub, digest, sig []byte) bool {
		key, err := mldsa.NewPublicKey(mldsa.MLDSA44(), pub)
		if err != nil {
			return false
		}
		return mldsa.Verify(key, digest, sig, &mldsa.Options{}) == nil
	},
	derive: deriveMLDSA44,
})

const mldsa44KeyInfo = "erigon-scid-authority-mldsa44-v1"

// deriveMLDSA44 takes the generation's 32-byte seed straight from the KDF:
// every 32-byte string is a valid ML-DSA seed, so unlike secp256k1 there is no
// scalar to reject and draw again.
func deriveMLDSA44(seed []byte, generation uint32) (Signer, error) {
	kdf := hkdf.New(sha256.New, seed, nil, []byte(fmt.Sprintf("%s/%d", mldsa44KeyInfo, generation)))
	raw := make([]byte, mldsa.PrivateKeySize)
	if _, err := io.ReadFull(kdf, raw); err != nil {
		return nil, fmt.Errorf("deriving ml-dsa-44 key: %w", err)
	}
	key, err := mldsa.NewPrivateKey(mldsa.MLDSA44(), raw)
	if err != nil {
		return nil, fmt.Errorf("deriving ml-dsa-44 key: %w", err)
	}
	return mldsaSigner{key: key}, nil
}

// MLDSASigner wraps an ML-DSA key this process holds.
func MLDSASigner(key *mldsa.PrivateKey) Signer { return mldsaSigner{key: key} }

type mldsaSigner struct{ key *mldsa.PrivateKey }

func (m mldsaSigner) PublicKey() []byte { return m.key.PublicKey().Bytes() }

// Sign treats the digest as the message. ML-DSA hashes internally, so there is
// no pre-hash variant to select and nothing is lost by signing 32 bytes.
func (m mldsaSigner) Sign(_ context.Context, digest []byte) ([]byte, error) {
	return m.key.Sign(nil, digest, &mldsa.Options{})
}
