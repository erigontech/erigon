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

// RootLogs resolves the logs of the roots this verifier was configured with,
// and nothing else.
//
// A root is resolved once at startup from a source the operator chose, so
// asking the network again for what is already settled would be both wasteful
// and a way back in for whoever is being judged.
func (v *Verifier) RootLogs() LogResolver {
	return func(scidID string) ([]map[string]any, error) {
		for _, r := range v.roots {
			if r.SCID != scidID {
				continue
			}
			if r.Entries == nil {
				// Configured but never proven: say nothing, so the caller falls
				// through to whatever carried a copy rather than being handed
				// an empty log.
				break
			}
			return r.Entries, nil
		}
		return nil, fmt.Errorf("resolve %s: no log held for it", scidID)
	}
}

// RootDIDs names the identities this verifier accepts a chain to reach.
//
// A chain names its root by the identity's own identifier, so that is what is
// returned — not the spelling in the config file, which for a bare key is the
// key itself and names no identity a delegation could ever issue from.
func (v *Verifier) RootDIDs() []string {
	dids := make([]string, len(v.roots))
	for i, r := range v.roots {
		dids[i] = scid.DIDPrefix + r.SCID
	}
	return dids
}

// FirstOf tries each resolver in turn. The gate resolves roots from what it
// already holds and every other issuer from what the bundle carried, which is
// the order they are given in.
func FirstOf(resolvers ...LogResolver) LogResolver {
	return func(scidID string) ([]map[string]any, error) {
		var last error
		for _, resolve := range resolvers {
			if resolve == nil {
				continue
			}
			entries, err := resolve(scidID)
			if err == nil {
				return entries, nil
			}
			last = err
		}
		if last == nil {
			last = fmt.Errorf("no resolver supplied")
		}
		return nil, last
	}
}
