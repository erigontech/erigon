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
	"strings"
)

// A DID URL fragment names a key of the identity: did:scid:vh:1:<id>#<keyid>.
//
// The fragment is a **key id**, not a digest of the key material. The
// indirection is the point: the material behind an id is rolled by updating
// the identity's DID document, and a grant naming the id survives the roll
// without being re-issued. A content-addressed fragment would pin the material
// instead, so every roll would silently invalidate every grant naming it.
//
// Resolving an id to the key currently behind it is therefore the DID
// document's job. The log's state block does not yet name its keys, so there
// is nothing here that resolves one.
const keyIDCharset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-_"

// ValidKeyID reports whether s is usable as a DID URL fragment. Deliberately
// narrower than RFC 3986's fragment rule: percent-encoding and sub-delims
// would make two spellings of one id, and an id is compared as a string.
func ValidKeyID(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if !strings.ContainsRune(keyIDCharset, r) {
			return false
		}
	}
	return true
}

// ParseDIDURL splits a DID URL into the identity it names and the key id
// naming one of that identity's keys. A bare DID is well-formed with an empty
// key id; callers that require a key say so by rejecting the empty one.
//
// Fragments are what let an authority be a key *within* a rotating identity.
// Without them the only spelling that pins a key is did:key, whose identity
// can never rotate.
//
// spec:Admission.KeyRef
func ParseDIDURL(didURL string) (id, keyID string, ok bool) {
	did, frag, hasFragment := strings.Cut(didURL, "#")
	id, ok = ParseDID(did)
	if !ok {
		return "", "", false
	}
	if !hasFragment {
		return id, "", true
	}
	if !ValidKeyID(frag) {
		return "", "", false
	}
	return id, frag, true
}

// DIDURL spells the reference to one key of an identity.
func DIDURL(did, keyID string) (string, error) {
	if _, ok := ParseDID(did); !ok {
		return "", fmt.Errorf("did url: %q is not an identity", did)
	}
	if !ValidKeyID(keyID) {
		return "", fmt.Errorf("did url: %q is not a key id", keyID)
	}
	return did + "#" + keyID, nil
}
