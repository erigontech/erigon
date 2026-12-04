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
	"crypto/sha256"
	"fmt"
	"io"

	"github.com/cloudflare/circl/sign/mldsa/mldsa44"
	"golang.org/x/crypto/hkdf"
)

// MLDSA44 is ML-DSA-44 (FIPS 204) over SHA2-256 with a DAG-CBOR payload.
//
// The header tag spells ml-dsa-44-pub (multicodec 0x1210) in both the
// algorithm and key positions. There is no registered varsig signature
// algorithm code for ML-DSA, and 0x1210 itself is still draft, so this tag is
// ours: it only has to be distinct. A test pins the bytes so adopting a real
// code is a deliberate break.
//
// The implementation is circl rather than crypto/mldsa because that package
// needs a go1.27 language version, and Erigon targets the previous stable Go.
// Both are FIPS 204 final over the same 32-byte seed, so the keys and
// signatures are the same bytes either way.
var MLDSA44 = registerSuite(&Suite{
	name:          "ml-dsa-44",
	varsigHeader:  []byte{0x34, 0x01, 0x90, 0x24, 0x12, 0x71},
	publicKeySize: mldsa44.PublicKeySize,
	signatureSize: mldsa44.SignatureSize,
	verify: func(pub, digest, sig []byte) bool {
		if len(pub) != mldsa44.PublicKeySize {
			return false
		}
		var key mldsa44.PublicKey
		key.Unpack((*[mldsa44.PublicKeySize]byte)(pub))
		return mldsa44.Verify(&key, digest, nil, sig)
	},
	derive: deriveMLDSA44,
})

const mldsa44KeyInfo = "erigon-scid-authority-mldsa44-v1"

// deriveMLDSA44 takes the generation's 32-byte seed straight from the KDF:
// every 32-byte string is a valid ML-DSA seed, so unlike secp256k1 there is no
// scalar to reject and draw again.
func deriveMLDSA44(seed []byte, generation uint32) (Signer, error) {
	kdf := hkdf.New(sha256.New, seed, nil, []byte(fmt.Sprintf("%s/%d", mldsa44KeyInfo, generation)))
	var raw [mldsa44.SeedSize]byte
	if _, err := io.ReadFull(kdf, raw[:]); err != nil {
		return nil, fmt.Errorf("deriving ml-dsa-44 key: %w", err)
	}
	_, key := mldsa44.NewKeyFromSeed(&raw)
	return mldsaSigner{key: key}, nil
}

// MLDSASigner wraps an ML-DSA key this process holds.
func MLDSASigner(key *mldsa44.PrivateKey) Signer { return mldsaSigner{key: key} }

type mldsaSigner struct{ key *mldsa44.PrivateKey }

func (m mldsaSigner) PublicKey() []byte {
	return m.key.Public().(*mldsa44.PublicKey).Bytes()
}

// Sign treats the digest as the message. ML-DSA hashes internally, so there is
// no pre-hash variant to select and nothing is lost by signing 32 bytes. The
// signature is deterministic: nothing here needs hedging, and a reproducible
// one is easier to compare across nodes.
func (m mldsaSigner) Sign(_ context.Context, digest []byte) ([]byte, error) {
	sig := make([]byte, mldsa44.SignatureSize)
	if err := mldsa44.SignTo(m.key, digest, nil, false, sig); err != nil {
		return nil, fmt.Errorf("signing with ml-dsa-44: %w", err)
	}
	return sig, nil
}
