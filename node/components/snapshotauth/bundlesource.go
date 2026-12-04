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
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// DefaultAuthorityValidity is how long a self-minted grant runs for. Short
// grants reissued are what this model prefers to revocation, and the source
// renews at half-life so a grant never has to be relied on near its end.
const DefaultAuthorityValidity = 7 * 24 * time.Hour

// Grantor is an authority whose signing key this node holds, so the node can
// issue itself a grant under it. Only the development root works this way;
// a real root's key lives somewhere this process cannot reach.
type Grantor struct {
	DID    string
	Signer scid.Signer
	Log    []map[string]any
}

// GrantSpec is one grant a source issues: a command and how long it runs for,
// DefaultAuthorityValidity when zero.
type GrantSpec struct {
	Command  string
	Validity time.Duration
}

// BundleSource is the producer side of the proof bundle: what this node
// publishes alongside every generation to say who vouches for it.
//
// Path names an operator-issued bundle, which is used as it stands — a node
// cannot mint the authority someone else granted it. Grantor is the one
// exception, an authority this process holds the key to. With neither, the
// node vouches for itself, which reaches no trust root but its own.
type BundleSource struct {
	Path     string
	Identity *NodeIdentity
	Signer   scid.Signer
	Grantor  *Grantor
	Grants   []GrantSpec

	mu     sync.Mutex
	cached []byte
	renew  time.Time
}

// Bundle returns the bytes to publish. They are stable for as long as the
// grant they carry is, because the sidecar is named by their hash: re-minting
// on every publish would announce a new generation that says nothing new.
func (s *BundleSource) Bundle(ctx context.Context, now time.Time) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cached != nil && (s.renew.IsZero() || now.Before(s.renew)) {
		return s.cached, nil
	}
	raw, renew, err := s.build(ctx, now)
	if err != nil {
		return nil, err
	}
	s.cached, s.renew = raw, renew
	return raw, nil
}

func (s *BundleSource) build(ctx context.Context, now time.Time) ([]byte, time.Time, error) {
	if s.Path != "" {
		raw, err := os.ReadFile(s.Path)
		if err != nil {
			return nil, time.Time{}, fmt.Errorf("reading snapshot delegation %s: %w", s.Path, err)
		}
		if _, err := ParseBundle(raw); err != nil {
			return nil, time.Time{}, fmt.Errorf("snapshot delegation %s: %w", s.Path, err)
		}
		return raw, time.Time{}, nil
	}
	if s.Identity == nil {
		return nil, time.Time{}, fmt.Errorf("bundle source: no granted bundle and no identity to carry one")
	}
	if len(s.Grants) == 0 {
		return nil, time.Time{}, fmt.Errorf("bundle source: no grant to issue")
	}
	logBytes, err := scid.MarshalLog(s.Identity.Log)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("bundle source: %w", err)
	}
	bundle := &ProofBundle{Logs: [][]byte{logBytes}}

	var mint func(command string, expires time.Time) ([]byte, error)
	switch {
	case s.Grantor != nil:
		mint = func(command string, expires time.Time) ([]byte, error) {
			return MintGrant(ctx, s.Grantor.DID, s.Identity.DID, command, s.Grantor.Signer, expires)
		}
		grantorLog, gerr := scid.MarshalLog(s.Grantor.Log)
		if gerr != nil {
			return nil, time.Time{}, fmt.Errorf("bundle source: %w", gerr)
		}
		bundle.Logs = append(bundle.Logs, grantorLog)
	case s.Signer != nil:
		mint = func(command string, expires time.Time) ([]byte, error) {
			return MintSelfAuthority(ctx, s.Identity.DID, s.Signer, command, expires)
		}
	default:
		return nil, time.Time{}, fmt.Errorf("bundle source: nothing here can issue this node a grant")
	}

	// The bundle is renewed whole, so at half the life of its shortest grant.
	var shortest time.Duration
	for _, g := range s.Grants {
		validity := g.Validity
		if validity <= 0 {
			validity = DefaultAuthorityValidity
		}
		delegation, mintErr := mint(g.Command, now.Add(validity))
		if mintErr != nil {
			return nil, time.Time{}, mintErr
		}
		bundle.Delegations = append(bundle.Delegations, delegation)
		if shortest == 0 || validity < shortest {
			shortest = validity
		}
	}

	raw, err := MarshalBundle(bundle)
	if err != nil {
		return nil, time.Time{}, err
	}
	return raw, now.Add(shortest / 2), nil
}
