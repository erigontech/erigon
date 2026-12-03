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
	"crypto/ecdsa"
	"fmt"

	"github.com/erigontech/erigon/common/crypto"
)

// Signer speaks for one generation of an identity's authority chain.
//
// A key that may extend the log can rewrite the identity, so the contract is
// to produce signatures and never to hand over the key. That admits a key
// held outside this process, which is the only way the host can stop being
// somewhere a private key has to live. Sign takes a context because such a
// signer is reached over a network.
type Signer interface {
	PublicKey() []byte
	Sign(ctx context.Context, digest []byte) ([]byte, error)
}

// Keyring hands out the generations of an identity's authority chain.
type Keyring interface {
	At(ctx context.Context, generation uint32) (Signer, error)
}

// LocalSigner wraps a key this process holds.
func LocalSigner(key *ecdsa.PrivateKey) Signer { return localSigner{key: key} }

type localSigner struct{ key *ecdsa.PrivateKey }

func (l localSigner) PublicKey() []byte { return crypto.CompressPubkey(&l.key.PublicKey) }

func (l localSigner) Sign(_ context.Context, digest []byte) ([]byte, error) {
	return crypto.Sign(digest, l.key)
}

// SeedKeyring derives the chain from one secret this process holds. It is the
// backend that needs no attachment to anything, and the one whose seed has to
// be looked after as carefully as the log.
type SeedKeyring struct {
	Seed []byte
	// Suite is the algorithm this identity's keys belong to. Nil means
	// secp256k1, because an identity that predates the choice has to keep
	// deriving the keys it always did.
	Suite *Suite
}

func (k SeedKeyring) At(_ context.Context, generation uint32) (Signer, error) {
	suite := k.Suite
	if suite == nil {
		suite = Secp256k1
	}
	signer, err := AuthoritySignerAt(k.Seed, generation, suite)
	if err != nil {
		return nil, fmt.Errorf("authority generation %d: %w", generation, err)
	}
	return signer, nil
}
