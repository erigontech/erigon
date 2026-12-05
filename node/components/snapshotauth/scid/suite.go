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
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/erigontech/erigon/common/crypto"
)

// Suite is one signature algorithm an identity's keys may belong to.
//
// A suite is identified by its public key length, because a key travels
// through the log as bare hex with no algorithm beside it. The lengths of the
// registered suites must therefore stay distinct, which registerSuite
// enforces.
type Suite struct {
	name          string
	varsigHeader  []byte
	publicKeySize int
	signatureSize int
	// recoveryByte is set where signing appends a public-key recovery id the
	// verifier does not need, as secp256k1 does: r || s || v.
	recoveryByte bool
	verify       func(pub, digest, sig []byte) bool
	// derive makes one generation of an authority chain from a seed. Each
	// suite keeps its own KDF label, so adding a suite cannot change the keys
	// an existing identity derives.
	derive func(seed []byte, generation uint32) (Signer, error)
}

func (s *Suite) Name() string { return s.name }

// VarsigHeader is the suite tag that goes in the envelope's h field, inside
// the signed body, so a suite cannot be swapped without invalidating the
// signature.
//
// Varsig v1 for the single-algorithm suites: the algorithm field carries
// varsig's own discriminant, which is a separate registry from multicodec and
// not interchangeable with it. The hybrid suite's header is ours, because
// varsig registers no composite construction.
func (s *Suite) VarsigHeader() []byte { return s.varsigHeader }

func (s *Suite) PublicKeySize() int { return s.publicKeySize }
func (s *Suite) SignatureSize() int { return s.signatureSize }

// Secp256k1 is ECDSA on secp256k1 over SHA2-256 with a DAG-CBOR payload:
// signatures as r || s in low-S form with no recovery byte.
//
// These header bytes predate the suite registry and are kept as they are
// because they are deployed. They do not decode cleanly: the slot that should
// hold the key code holds multicodec 0xec (x25519-pub) and secp256k1-pub
// (0xe7) follows it. See VarsigHeader.
var Secp256k1 = registerSuite(&Suite{
	name:          "secp256k1",
	varsigHeader:  []byte{0x34, 0x01, 0xec, 0x01, 0xe7, 0x01, 0x12, 0x71},
	publicKeySize: 33,
	signatureSize: 64,
	recoveryByte:  true,
	verify:        crypto.VerifySignature,
	derive: func(seed []byte, generation uint32) (Signer, error) {
		key, err := AuthorityKeyAt(seed, generation)
		if err != nil {
			return nil, err
		}
		return LocalSigner(key), nil
	},
})

var (
	suitesByKeySize = map[int]*Suite{}
	suitesByHeader  = map[string]*Suite{}
)

func registerSuite(s *Suite) *Suite {
	if prev, dup := suitesByKeySize[s.publicKeySize]; dup {
		panic(fmt.Sprintf("scid: %s and %s both have %d-byte keys, so a key could not say which it is",
			prev.name, s.name, s.publicKeySize))
	}
	suitesByKeySize[s.publicKeySize] = s
	suitesByHeader[string(s.varsigHeader)] = s
	return s
}

// SuiteForKey says which algorithm a public key belongs to, if this chain
// accepts that algorithm.
func SuiteForKey(pub []byte) (*Suite, error) {
	if s, ok := suitesByKeySize[len(pub)]; ok {
		return s.acceptedOrError()
	}
	return nil, fmt.Errorf("scid: no signature suite has %d-byte public keys; suites take keys of %s bytes",
		len(pub), registeredKeySizes())
}

func registeredKeySizes() string {
	sizes := slices.Sorted(maps.Keys(suitesByKeySize))
	spelled := make([]string, len(sizes))
	for i, n := range sizes {
		spelled[i] = strconv.Itoa(n)
	}
	if len(spelled) < 2 {
		return strings.Join(spelled, "")
	}
	return strings.Join(spelled[:len(spelled)-1], ", ") + " or " + spelled[len(spelled)-1]
}

// SuiteForHeader says which algorithm a varsig header declares, if this chain
// accepts that algorithm.
func SuiteForHeader(header []byte) (*Suite, error) {
	if s, ok := suitesByHeader[string(header)]; ok {
		return s.acceptedOrError()
	}
	return nil, fmt.Errorf("scid: unrecognised varsig header %x", header)
}

// CanonicalSignature accepts only a signature of exactly this suite's length.
//
// Strict because a signature is addressed by the hash of the envelope holding
// it: a tolerated trailing byte would give one grant two CIDs.
func (s *Suite) CanonicalSignature(sig []byte) ([]byte, bool) {
	if len(sig) != s.signatureSize {
		return nil, false
	}
	return sig, true
}

// SignatureDroppingRecoveryByte additionally accepts the recovery id that
// signing appends, for a format that stores a signature exactly as the signer
// produced it.
func (s *Suite) SignatureDroppingRecoveryByte(sig []byte) ([]byte, bool) {
	if s.recoveryByte && len(sig) == s.signatureSize+1 {
		return sig[:s.signatureSize], true
	}
	return s.CanonicalSignature(sig)
}

// Verify checks a signature of exactly this suite's length against one key.
func (s *Suite) Verify(pub, digest, sig []byte) bool {
	return len(pub) == s.publicKeySize && len(sig) == s.signatureSize && s.verify(pub, digest, sig)
}

// VerifyDigest checks a signature against one public key, dispatching on the
// key's suite.
func VerifyDigest(pub, digest, sig []byte) bool {
	suite, err := SuiteForKey(pub)
	if err != nil {
		return false
	}
	canonical, ok := suite.CanonicalSignature(sig)
	if !ok {
		return false
	}
	return suite.verify(pub, digest, canonical)
}

// VerifyDigestByOneOf checks a signature against every key in turn.
func VerifyDigestByOneOf(keys [][]byte, digest, sig []byte) bool {
	for _, k := range keys {
		if VerifyDigest(k, digest, sig) {
			return true
		}
	}
	return false
}

// AuthoritySignerAt derives one generation of an identity's authority chain in
// the given suite.
func AuthoritySignerAt(seed []byte, generation uint32, suite *Suite) (Signer, error) {
	if len(seed) < MinSeedLen {
		return nil, fmt.Errorf("authority seed is %d bytes, needs at least %d", len(seed), MinSeedLen)
	}
	return suite.derive(seed, generation)
}

// SignDigest signs a digest and returns the signature at its suite's
// canonical length. secp256k1 signs r || s || v, and the recovery byte is the
// signer's business: a verifier that is handed the public key never needs it.
func SignDigest(ctx context.Context, signer Signer, digest []byte) ([]byte, error) {
	suite, err := SuiteForKey(signer.PublicKey())
	if err != nil {
		return nil, err
	}
	sig, err := signer.Sign(ctx, digest)
	if err != nil {
		return nil, err
	}
	canonical, ok := suite.SignatureDroppingRecoveryByte(sig)
	if !ok {
		return nil, fmt.Errorf("%s signer returned %d bytes, want %d",
			suite.name, len(sig), suite.signatureSize)
	}
	return canonical, nil
}
