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

// CarriedLogs resolves identities from logs travelling with a bundle.
//
// A chain is unverifiable without every issuer's log, so a bundle carrying
// the delegations and not the logs is still only partly available — the
// failure a list of fetch handles would have had, and the reason the bundle
// was chosen over one. Carrying them is also what lets a trust root stay
// cold: it is never a peer, and its log arrives from everyone advertising
// under it.
//
// Each log certifies itself, so where it travelled is irrelevant; what
// matters is that it is indexed under the identity it proves itself to be,
// never under the one its carrier claimed for it.
func CarriedLogs(logs [][]byte) (LogResolver, error) {
	byID := make(map[string][]map[string]any, len(logs))
	for i, raw := range logs {
		entries, err := scid.ParseLog(raw)
		if err != nil {
			return nil, fmt.Errorf("carried log %d: %w", i, err)
		}
		// A bundle is one artefact from one peer. Taking the rest on trust
		// would be deciding which half of a bad bundle to believe.
		state, err := scid.VerifyLog(entries)
		if err != nil {
			return nil, fmt.Errorf("carried log %d: %w", i, err)
		}
		byID[state.SCID] = entries
	}
	return func(scidID string) ([]map[string]any, error) {
		entries, ok := byID[scidID]
		if !ok {
			return nil, fmt.Errorf("resolve %s: no log for it travelled with the bundle", scidID)
		}
		return entries, nil
	}, nil
}

// Ratcheted guards a resolver with a ratchet, so a log that goes backwards is
// refused whatever it came from — a bundle, a directory, or the swarm.
func Ratcheted(resolve LogResolver, ratchet *LogRatchet) LogResolver {
	return func(scidID string) ([]map[string]any, error) {
		entries, err := resolve(scidID)
		if err != nil {
			return nil, err
		}
		if err := ratchet.Accept(scidID, entries); err != nil {
			return nil, err
		}
		return entries, nil
	}
}
