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
	"fmt"
	"time"

	"github.com/erigontech/erigon/common/crypto"
)

// frozenEpoch dates every frozen identity alike. A bare key carries no
// moment of its own, and a derived one would make the same key mint a
// different identity on each reading.
var frozenEpoch = time.Unix(0, 0).UTC()

// FrozenKey mints the identity a bare public key amounts to: a log of one
// entry naming that key and committing to no successor, so nothing can ever
// extend it. Losing or rotating the key ends the identity.
//
// It exists so that a key configured where an identity is wanted becomes a
// real identity rather than a second kind of authority. The cost of writing a
// key instead of a log is then visible — the identity is frozen — instead of
// being hidden behind an identifier that silently cannot rotate.
func FrozenKey(pub []byte) (*Genesis, error) {
	suite, err := SuiteForKey(pub)
	if err != nil {
		return nil, fmt.Errorf("frozen identity: %w", err)
	}
	if suite == Secp256k1 {
		if _, decompressPubkeyErr := crypto.DecompressPubkey(pub); decompressPubkeyErr != nil {
			return nil, fmt.Errorf("frozen identity: not a compressed secp256k1 key: %w", decompressPubkeyErr)
		}
	}
	doc := frozenDoc(pub, placeholder)
	id, err := deriveSCID(doc)
	if err != nil {
		return nil, err
	}
	return &Genesis{SCID: id, DID: DIDPrefix + id, Doc: frozenDoc(pub, id)}, nil
}

func frozenDoc(pub []byte, id string) map[string]any {
	return map[string]any{
		"versionId":   id,
		"versionTime": frozenEpoch.Format(time.RFC3339),
		"parameters": map[string]any{
			"method":        method,
			"scid":          id,
			"updateKeys":    hexAll([][]byte{pub}),
			"nextKeyHashes": []any{},
			"portable":      true,
		},
		"state": map[string]any{
			"id":     DIDPrefix + id,
			"frozen": true,
		},
	}
}
