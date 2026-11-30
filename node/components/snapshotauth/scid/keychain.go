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
	"crypto/ecdsa"
	"crypto/sha256"
	"fmt"
	"io"

	"golang.org/x/crypto/hkdf"

	"github.com/erigontech/erigon/common/crypto"
)

// MinSeedLen is the smallest authority seed accepted. Every key derived from
// it may extend the log, so a guessable seed is a rewritable identity.
const MinSeedLen = 32

const authorityKeyInfo = "erigon-scid-authority-v1"

// AuthorityKeyAt derives one generation of an identity's authority key.
//
// Pre-rotation commits to the next key before it is used, so that key must
// still exist whenever the rotation happens — possibly on a rebuilt host.
// Deriving the chain from one seed makes every generation reproducible from
// the secret alone, and nothing about the chain is recoverable without it.
//
// The seed is the identity's own secret, never the devp2p key: a key that may
// extend the log can rewrite the identity, and a stolen node key has to stay
// disownable.
func AuthorityKeyAt(seed []byte, generation uint32) (*ecdsa.PrivateKey, error) {
	if len(seed) < MinSeedLen {
		return nil, fmt.Errorf("authority seed is %d bytes, needs at least %d", len(seed), MinSeedLen)
	}
	info := fmt.Sprintf("%s/%d", authorityKeyInfo, generation)
	kdf := hkdf.New(sha256.New, seed, nil, []byte(info))

	// A uniformly random 32 bytes is overwhelmingly a valid secp256k1 scalar,
	// but not certainly: reject and draw again rather than fold a rejected
	// value into range, which would skew the key.
	for range 16 {
		var raw [32]byte
		if _, err := io.ReadFull(kdf, raw[:]); err != nil {
			return nil, fmt.Errorf("deriving authority key: %w", err)
		}
		if key, err := crypto.ToECDSA(raw[:]); err == nil {
			return key, nil
		}
	}
	return nil, fmt.Errorf("deriving authority key: no valid scalar for generation %d", generation)
}
