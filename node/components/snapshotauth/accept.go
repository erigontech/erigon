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

	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

// AcceptedBundle is what a verified bundle yields: which root vouched, and
// the principal a vote counts under.
type AcceptedBundle struct {
	Root  string
	Voter string
	Chain []*ucan.Delegation
}

// AcceptBundle walks a bundle against every configured trust root and returns
// the first chain that reaches one.
//
// Voter is the principal the root delegated to, not the peer presenting the
// bundle. A fleet of hosts under one operator therefore speaks once: the
// operator is what the root named, and the hosts are its own business. That
// only works because the chain addresses identities — with keys as the
// audience, every host was a separate principal and a separate voice.
func AcceptBundle(bundle [][]byte, roots []string, audience, command string, at time.Time, resolve LogResolver, revoked *RevocationStore) (*AcceptedBundle, error) {
	if len(roots) == 0 {
		return nil, fmt.Errorf("accept bundle: no trust root configured to check it against")
	}
	var last error
	for _, root := range roots {
		chain, err := VerifyChain(bundle, ChainClaim{
			Root:     root,
			Audience: audience,
			Command:  command,
			At:       at,
		}, resolve, revoked)
		if err != nil {
			last = err
			continue
		}
		return &AcceptedBundle{Root: root, Voter: chain[0].Audience, Chain: chain}, nil
	}
	return nil, fmt.Errorf("accept bundle: %s reaches no configured trust root: %w", audience, last)
}
