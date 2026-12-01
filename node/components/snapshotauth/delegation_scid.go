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
	"time"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

// VerifyDelegation settles whether a delegation was signed by the identity it
// names, at the moment the caller is asking about.
//
// at is that moment, and it belongs to the caller. Asking at HEAD is "may this
// identity grant this now", so a rotation revokes; asking at the moment
// something was issued is "was this identity behind it then", so a rotation
// does not void what came before it.
//
// The log is untrusted input — it certifies itself — but it must certify the
// issuer, so a resolver cannot answer for one identity with another's keys.
func VerifyDelegation(raw []byte, at time.Time, resolve LogResolver) (*ucan.Delegation, error) {
	d, _, err := ucan.Decode(raw)
	if err != nil {
		return nil, err
	}
	issuer, ok := scid.ParseDID(d.Issuer)
	if !ok {
		return nil, fmt.Errorf("delegation: issuer %s is not an identity this node can resolve", d.Issuer)
	}
	if resolve == nil {
		return nil, fmt.Errorf("delegation from %s: no log resolver supplied", d.Issuer)
	}
	entries, err := resolve(issuer)
	if err != nil {
		return nil, fmt.Errorf("delegation from %s: resolve log: %w", d.Issuer, err)
	}
	state, err := scid.VerifyLog(entries)
	if err != nil {
		return nil, fmt.Errorf("delegation from %s: %w", d.Issuer, err)
	}
	if state.SCID != issuer {
		return nil, fmt.Errorf("delegation from %s: resolved log does not identify it (got %s)", d.Issuer, state.SCID)
	}
	return ucan.Verify(raw, state.AuthoritiesAt(at), at)
}
