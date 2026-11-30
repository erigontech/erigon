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
	"bytes"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// VerifyPeerClaim settles whether a peer is the identity it claims.
//
// The claim is two-sided and both sides are needed: the record says
// "my identity is this", signed by the peer's key, and the log says
// "my peers are these", committed to by the identity. Either alone is
// self-assertion.
//
// The log is untrusted input — it certifies itself, so where it came
// from does not matter, including from the peer making the claim.
//
// at is the moment the question is about. Ask at HEAD for "may this
// peer advertise now"; ask at issuance for "was it this identity when
// it published that", so removing a host does not retroactively void
// what it served while it was bound.
func VerifyPeerClaim(log []map[string]any, claimedSCID string, peerKey []byte, at time.Time) (*scid.State, error) {
	if len(peerKey) == 0 {
		return nil, fmt.Errorf("peer claim: no key to check")
	}
	state, err := scid.VerifyLog(log)
	if err != nil {
		return nil, fmt.Errorf("peer claim %s: %w", claimedSCID, err)
	}
	if state.SCID != claimedSCID {
		return nil, fmt.Errorf("peer claim: log does not identify %s (got %s)", claimedSCID, state.SCID)
	}
	for _, bound := range state.BindingAt(at) {
		if bytes.Equal(bound, peerKey) {
			return state, nil
		}
	}
	return nil, fmt.Errorf("peer claim: %s does not bind %s at %s",
		claimedSCID, hex.EncodeToString(peerKey), at.UTC().Format(time.RFC3339))
}
