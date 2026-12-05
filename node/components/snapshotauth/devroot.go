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

package snapshotauth

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"sync"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// DevRootSpec is what an operator writes to root a swarm at the shared
// development identity.
//
// It replaces the old "any", which turned credential checking off and left
// the quorum counting sybils. This keeps every check running against a real
// identity; what makes it unfit for production is that its key is published
// below, so anyone can be granted authority under it.
const DevRootSpec = "dev"

// DevSecretPhrase is the whole secret: the development key is sha256 over it,
// published here on purpose. The development root exists so a test swarm
// needs no per-node wiring, which only works if every node can mint under it.
const DevSecretPhrase = "DEVCHAINROOT"

var devOnce = sync.OnceValues(func() (scid.Signer, error) {
	secret := sha256.Sum256([]byte(DevSecretPhrase))
	_, signer, err := frozenRootFromSeed(secret[:])
	return signer, err
})

// DevRoot is the identity a swarm rooted at DevRootSpec trusts. It is frozen,
// so it is exactly the key below and can never rotate — which is all a test
// root needs to be.
func DevRoot() (TrustRoot, error) {
	signer, err := devOnce()
	if err != nil {
		return TrustRoot{}, err
	}
	return frozenRoot(signer.PublicKey(), DevRootSpec)
}

// DevGrantor issues grants under the development root, so a node configured
// with it can publish without anyone wiring its identity anywhere.
func DevGrantor() *Grantor {
	signer, err := devOnce()
	if err != nil {
		return nil
	}
	g, err := scid.FrozenKey(signer.PublicKey())
	if err != nil {
		return nil
	}
	return &Grantor{DID: g.DID, Signer: signer, Log: []map[string]any{g.Doc}}
}

// DevGrantorFor returns the development grantor when spec names the
// development root, so a node configured with it can publish under it.
// Anything else returns nil: a real root's key is not this process's to hold.
func DevGrantorFor(spec string) *Grantor {
	for elem := range strings.SplitSeq(spec, ",") {
		if strings.TrimSpace(elem) == DevRootSpec {
			return DevGrantor()
		}
	}
	return nil
}

// frozenRootFromSeed returns the log and signer of a frozen identity: one
// that holds the key the seed derives and can never rotate.
func frozenRootFromSeed(seed []byte) ([]map[string]any, scid.Signer, error) {
	signer, err := scid.SeedKeyring{Seed: seed}.At(context.Background(), 0)
	if err != nil {
		return nil, nil, fmt.Errorf("frozen root: %w", err)
	}
	g, err := scid.FrozenKey(signer.PublicKey())
	if err != nil {
		return nil, nil, err
	}
	return []map[string]any{g.Doc}, signer, nil
}
