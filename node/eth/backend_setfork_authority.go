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
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/node/components/snapshotauth"
)

// verifyForkTransitionAuthority gates debug_setFork on a caller-
// presented UCAN. Method wrapper that resolves the operator trust
// roots from config, then delegates to the pure package-level
// verifyForkTransition (unit-tested directly).
func (s *Ethereum) verifyForkTransitionAuthority(targetChainName, authorityUCAN string) error {
	roots, err := s.resolveOperatorTrustRoots()
	if err != nil {
		return fmt.Errorf("authority_rejected: resolve trust roots: %w", err)
	}
	var logs snapshotauth.LogResolver
	if s.config != nil && s.config.Snapshot.IdentityLogDir != "" {
		logs = snapshotauth.DirLogResolver(s.config.Snapshot.IdentityLogDir)
	}
	return verifyForkTransition(targetChainName, authorityUCAN, roots, logs, time.Now())
}

// verifyForkTransition is the pure verification: the presented bundle must
// reach one of the node's configured trust roots and confer the authority to
// move onto this chain. An empty root set is refused — there is deliberately
// no opt-out, because an operator who left the snapshot side open should not
// thereby get an unauthenticated fork-transition surface.
func verifyForkTransition(targetChainName, authorityUCAN string, roots []snapshotauth.TrustRoot, logs snapshotauth.LogResolver, now time.Time) error {
	if strings.TrimSpace(authorityUCAN) == "" {
		return errors.New("authority_rejected: authority UCAN is required")
	}
	if strings.TrimSpace(targetChainName) == "" {
		return errors.New("authority_rejected: target chain name is required")
	}
	if len(roots) == 0 {
		return errors.New("authority_rejected: node has no snapshot trust roots configured; fork transitions require an operator-attested trust set")
	}

	bundle, err := base64.StdEncoding.DecodeString(authorityUCAN)
	if err != nil {
		return fmt.Errorf("authority_rejected: authority UCAN is not valid base64: %w", err)
	}
	resolved, err := snapshotauth.ResolveTrustRoots(roots, logs)
	if err != nil {
		return fmt.Errorf("authority_rejected: %w", err)
	}
	if err := snapshotauth.VerifyForkTransition(bundle, targetChainName, resolved, now); err != nil {
		return fmt.Errorf("authority_rejected: %w", err)
	}
	return nil
}

// resolveOperatorTrustRoots mirrors the parse block in Ethereum.New —
// compiled-in per-chain default, overridden by --snapshot.trust-roots.
// Called each SetFork invocation (rare) so no need to cache.
func (s *Ethereum) resolveOperatorTrustRoots() ([]snapshotauth.TrustRoot, error) {
	var chainName string
	if s.chainConfig != nil {
		chainName = s.chainConfig.ChainName
	}
	spec := snapcfg.GetEmbeddedTrustRoots(chainName)
	if s.config != nil {
		if override := strings.TrimSpace(s.config.Snapshot.TrustRoots); override != "" {
			spec = override
		}
	}
	if spec == "" {
		return nil, nil
	}
	return snapshotauth.ParseTrustRoots(spec)
}
