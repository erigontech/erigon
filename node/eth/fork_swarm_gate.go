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

package eth

import (
	"errors"
	"fmt"

	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// forkSwarmRoots names the roots a closed swarm admits members through: the
// configured roots on a root chain, and the fork's own root alone on a fork.
func forkSwarmRoots(cfg *chain.Config, configured []string) ([]string, error) {
	if cfg == nil || cfg.Parent == "" {
		return configured, nil
	}
	if cfg.ForkRoot == "" {
		return nil, errors.New("a fork's closed swarm needs a root of its own: set forkRoot in the fork's chain spec")
	}
	roots, err := snapshotauth.ParseTrustRoots(cfg.ForkRoot)
	if err != nil {
		return nil, fmt.Errorf("forkRoot: %w", err)
	}
	if len(roots) != 1 {
		return nil, fmt.Errorf("forkRoot names %d identities, want one", len(roots))
	}
	dev, err := snapshotauth.DevRoot()
	if err != nil {
		return nil, err
	}
	if roots[0].SCID == dev.SCID {
		return nil, errors.New("forkRoot is the development identity, whose signing key is published, " +
			"so anyone could grant themselves membership")
	}
	return []string{scid.DIDPrefix + roots[0].SCID}, nil
}
