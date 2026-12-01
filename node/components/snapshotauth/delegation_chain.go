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
	"errors"
	"fmt"
	"time"

	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

// MaxChainDepth bounds how far a bundle may be walked. A bundle arrives from
// whoever is making the claim, so the search it drives has to be finite
// whatever it contains.
const MaxChainDepth = 8

// ChainClaim is what the presenter of a bundle says it proves.
type ChainClaim struct {
	// Root is the identity trust already rests on. A chain that does not
	// start here proves only that its author can sign.
	Root     string
	Audience string
	Command  string
	At       time.Time
}

// VerifyChain walks a bundle of delegations from the claim's root to its
// audience and returns the chain it found, root first.
//
// The bundle carries the delegations themselves rather than references to
// them, so nothing has to be fetched to check a chain and a chain is never
// half-available. It is untrusted input: every link is signed by its own
// issuer, and the only thing joining two links is that one's audience is the
// other's issuer, so a bundle cannot invent a hop it does not hold.
func VerifyChain(bundle [][]byte, claim ChainClaim, resolve LogResolver, revoked *RevocationStore) ([]*ucan.Delegation, error) {
	if claim.Root == "" || claim.Audience == "" {
		return nil, fmt.Errorf("chain: a claim names a root and an audience")
	}
	w := &chainWalk{claim: claim, resolve: resolve, revoked: revoked, bundle: bundle, used: make([]bool, len(bundle))}
	chain, err := w.from(claim.Root, "", 0)
	if err != nil {
		return nil, err
	}
	return chain, nil
}

type chainWalk struct {
	claim   ChainClaim
	resolve LogResolver
	revoked *RevocationStore
	bundle  [][]byte
	used    []bool
	last    error
	tooDeep bool
}

// from searches for a chain whose first link is issued by issuer. More than
// one delegation may be issued by the same identity, so the search tries each
// and keeps the first that reaches the audience.
func (w *chainWalk) from(issuer, subject string, depth int) ([]*ucan.Delegation, error) {
	if depth >= MaxChainDepth {
		w.tooDeep = true
		return nil, errTooDeep
	}
	for i, raw := range w.bundle {
		if w.used[i] {
			continue
		}
		d, err := w.link(raw, issuer, subject)
		if err != nil {
			if !errors.Is(err, errNotThisLink) {
				w.last = err
			}
			continue
		}
		if d.Audience == w.claim.Audience {
			return []*ucan.Delegation{d}, nil
		}
		w.used[i] = true
		rest, err := w.from(d.Audience, d.Subject, depth+1)
		w.used[i] = false
		if err == nil {
			return append([]*ucan.Delegation{d}, rest...), nil
		}
	}
	if w.last != nil {
		return nil, w.last
	}
	// A bundle too deep to walk is not a bundle with a gap in it, and an
	// operator told the wrong one looks for a delegation that is already there.
	if w.tooDeep {
		return nil, fmt.Errorf("chain: %w (more than %d hops)", errTooDeep, MaxChainDepth)
	}
	return nil, fmt.Errorf("chain: %s to %s is not in the bundle", w.claim.Root, w.claim.Audience)
}

var (
	errNotThisLink = fmt.Errorf("not this link")
	errTooDeep     = fmt.Errorf("too many hops")
)

// link verifies one delegation and reports whether it can follow issuer under
// subject, which is empty at the root because the first link names it.
func (w *chainWalk) link(raw []byte, issuer, subject string) (*ucan.Delegation, error) {
	d, _, err := ucan.Decode(raw)
	if err != nil {
		return nil, err
	}
	if d.Issuer != issuer {
		return nil, errNotThisLink
	}
	// sub names what the authority is over. A hop that changes it delegates
	// something it was never given, however well the identities line up.
	if subject != "" && d.Subject != subject {
		return nil, fmt.Errorf("chain: %s delegates over %s, not %s", d.Issuer, d.Subject, subject)
	}
	if !ucan.CommandCovers(d.Command, w.claim.Command) {
		return nil, fmt.Errorf("chain: %s holds %s, which does not cover %s", d.Issuer, d.Command, w.claim.Command)
	}
	return VerifyDelegationUnrevoked(raw, w.claim.At, w.resolve, w.revoked)
}
