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

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// PeerLog asks one peer what it holds for an identity.
type PeerLog func(scidID string) ([]map[string]any, error)

// SwarmLogResolver resolves an identity by asking peers and keeping the
// longest chain that proves itself to be that identity.
//
// Freshness is a maximum rather than a majority, which is what makes this
// safe among strangers: a peer can claim a longer log but cannot produce the
// entries, since each is authorised by its predecessor's pre-rotation
// commitment, and withholding is repaired by anyone who answers in full. One
// honest peer therefore defeats any number of liars — the opposite of asking
// which identity is the root, which no swarm can settle.
//
// The ratchet is consulted last, so a swarm that has collectively gone
// backwards produces a refusal rather than a regression.
func SwarmLogResolver(peers func() []PeerLog, ratchet *LogRatchet) LogResolver {
	return func(scidID string) ([]map[string]any, error) {
		var best []map[string]any
		for _, ask := range peers() {
			entries, err := ask(scidID)
			if err != nil || len(entries) <= len(best) {
				continue
			}
			// An answer counts only once it has proved to be this
			// identity. An unverified longer answer must not shadow a
			// verified shorter one.
			state, err := scid.VerifyLog(entries)
			if err != nil || state.SCID != scidID {
				continue
			}
			best = entries
		}
		if len(best) == 0 {
			return nil, fmt.Errorf("resolve %s: no peer holds a log for it", scidID)
		}
		if err := ratchet.Accept(scidID, best); err != nil {
			return nil, err
		}
		return best, nil
	}
}
