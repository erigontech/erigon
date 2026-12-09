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
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// KeyFragment is how one key of an identity is named in a DID URL:
// did:scid:vh:1:<id>#<fragment>. The fragment is the key's KeyHash in hex
// rather than the key itself or a position in a list - a raw key is unbounded
// in length once a suite is post-quantum, and a position changes when the
// identity rotates.
//
// spec:Admission.KeyRef
func KeyFragment(pub []byte) string {
	return hex.EncodeToString(KeyHash(pub))
}

// ParseDIDURL splits a DID URL into the identity it names and the fragment
// naming one of that identity's keys. A bare DID is well-formed with an empty
// fragment; callers that require a key say so by rejecting the empty one.
//
// Fragments are what let an authority be a key *within* a rotating identity.
// Without them the only spelling that pins a key is did:key, whose identity
// can never rotate.
func ParseDIDURL(didURL string) (id, fragment string, ok bool) {
	did, frag, hasFragment := strings.Cut(didURL, "#")
	id, ok = ParseDID(did)
	if !ok {
		return "", "", false
	}
	if !hasFragment {
		return id, "", true
	}
	if len(frag) != 2*sha256.Size {
		return "", "", false
	}
	if _, err := hex.DecodeString(frag); err != nil {
		return "", "", false
	}
	return id, frag, true
}

// AuthorityByFragment returns the authority key a DID URL fragment names.
// Matching is on the key's own hash, so it survives the identity reordering
// its authorities.
func (s *State) AuthorityByFragment(fragment string) ([]byte, bool) {
	for _, k := range s.Authorities {
		if KeyFragment(k) == fragment {
			return k, true
		}
	}
	return nil, false
}
