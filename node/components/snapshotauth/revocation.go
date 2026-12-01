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
	"fmt"
	"sync"
	"time"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

// RevocationStore remembers which delegations have been withdrawn, by CID and
// by the identity that withdrew each one.
//
// Rotation is the broad instrument: it ends every delegation a key ever
// signed, at HEAD, and needs no store because the log already travels. This is
// the narrow one — a single grant withdrawn while the key behind it stays the
// identity — and it is also the only thing that reaches a question asked at
// issuance, which a rotation deliberately does not.
//
// Entries are kept, not expired: a revocation is permanent, and a delegation
// that never expires can never have its revocation dropped.
type RevocationStore struct {
	mu sync.RWMutex
	by map[string]map[string]bool
}

func NewRevocationStore() *RevocationStore {
	return &RevocationStore{by: map[string]map[string]bool{}}
}

// Accept verifies a revocation and records it. The revoker must hold
// authority over its own identity now, at HEAD — see ucan.VerifyRevocation.
//
// Whether that identity may withdraw the delegation is decided when the
// delegation is checked, because only then is the delegation's issuer known.
func (s *RevocationStore) Accept(raw []byte, now time.Time, resolve LogResolver) error {
	r, err := ucan.DecodeRevocation(raw)
	if err != nil {
		return err
	}
	state, err := resolveIdentity(r.Issuer, resolve)
	if err != nil {
		return fmt.Errorf("revocation from %s: %w", r.Issuer, err)
	}
	if _, err := ucan.VerifyRevocation(raw, state.AuthoritiesAt(now)); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.by[r.Revoke] == nil {
		s.by[r.Revoke] = map[string]bool{}
	}
	s.by[r.Revoke][r.Issuer] = true
	return nil
}

// revokedBy reports whether one of these identities has withdrawn this CID.
func (s *RevocationStore) revokedBy(target string, issuers ...string) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, issuer := range issuers {
		if s.by[target][issuer] {
			return true
		}
	}
	return false
}

// VerifyDelegationUnrevoked is VerifyDelegation plus the store: the delegation
// must verify, and no identity entitled to withdraw it may have done so.
//
// Only an issuer of the delegation can withdraw it. With one hop that is its
// own issuer; once proof chains carry more, it is every issuer along the chain,
// which is why the check takes a list.
func VerifyDelegationUnrevoked(raw []byte, at time.Time, resolve LogResolver, revoked *RevocationStore) (*ucan.Delegation, error) {
	d, err := VerifyDelegation(raw, at, resolve)
	if err != nil {
		return nil, err
	}
	target, err := ucan.CID(raw)
	if err != nil {
		return nil, err
	}
	if revoked.revokedBy(target, d.Issuer) {
		return nil, fmt.Errorf("delegation %s from %s: revoked", target, d.Issuer)
	}
	return d, nil
}

// resolveIdentity reads an identity's log and binds it back to the identifier
// that was asked for, so a resolver cannot answer for one identity with
// another's keys.
func resolveIdentity(did string, resolve LogResolver) (*scid.State, error) {
	id, ok := scid.ParseDID(did)
	if !ok {
		return nil, fmt.Errorf("%s is not an identity this node can resolve", did)
	}
	if resolve == nil {
		return nil, fmt.Errorf("no log resolver supplied")
	}
	entries, err := resolve(id)
	if err != nil {
		return nil, fmt.Errorf("resolve log: %w", err)
	}
	state, err := scid.VerifyLog(entries)
	if err != nil {
		return nil, err
	}
	if state.SCID != id {
		return nil, fmt.Errorf("resolved log does not identify it (got %s)", state.SCID)
	}
	return state, nil
}
