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
	"strings"
	"time"

	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

// InvocationClaim is what a server asks of an invocation it received.
type InvocationClaim struct {
	Audience    string // the server's own DID
	Command     string // the command the server's route performs
	At          time.Time
	MaxLifetime time.Duration // zero for no maximum
}

// ErrInvalidInvocation marks an invocation that cannot be accepted whatever
// authority stands behind it; ErrInsufficientAuthority one whose authority
// does not reach what it asks.
var (
	ErrInvalidInvocation     = errors.New("invalid invocation")
	ErrInsufficientAuthority = errors.New("insufficient authority")
)

// MissingProofsError names the proofs an invocation cites that the server
// does not hold, so that the caller can send them.
type MissingProofsError struct{ CIDs []string }

func (e *MissingProofsError) Error() string {
	return "invocation: proofs not held: " + strings.Join(e.CIDs, ", ")
}

// VerifyInvocation checks an invocation and the chain its proofs name. proof
// returns the delegation held under a CID the server computed itself. The
// chain comes back empty for an invocation on the issuer's own authority;
// whether that authority is enough is the caller's decision.
func VerifyInvocation(raw []byte, proof func(cid string) ([]byte, bool), claim InvocationClaim,
	resolve LogResolver, revoked *RevocationStore,
) (*ucan.Invocation, []*ucan.Delegation, error) {
	decoded, err := ucan.DecodeInvocation(raw)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrInvalidInvocation, err)
	}
	issuer, err := resolveIdentity(decoded.Issuer, resolve)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: from %s: %w", ErrInvalidInvocation, decoded.Issuer, err)
	}
	inv, err := ucan.VerifyInvocation(raw, issuer.AuthoritiesAt(claim.At), claim.At)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrInvalidInvocation, err)
	}
	if inv.Audience == "" || inv.Audience != claim.Audience {
		return nil, nil, fmt.Errorf("%w: addressed to %q, not to %s", ErrInvalidInvocation, inv.Audience, claim.Audience)
	}
	if claim.MaxLifetime > 0 {
		if inv.Expires == nil || time.Unix(*inv.Expires, 0).Sub(claim.At) > claim.MaxLifetime {
			return nil, nil, fmt.Errorf("%w: lifetime exceeds %s", ErrInvalidInvocation, claim.MaxLifetime)
		}
	}
	if inv.Command != claim.Command {
		return nil, nil, fmt.Errorf("%w: invokes %s, not %s", ErrInsufficientAuthority, inv.Command, claim.Command)
	}
	if inv.Issuer == inv.Subject && len(inv.Proofs) == 0 {
		return inv, nil, nil
	}

	bundle := make([][]byte, 0, len(inv.Proofs))
	var missing []string
	for _, c := range inv.Proofs {
		raw, ok := proof(c)
		if !ok {
			missing = append(missing, c)
			continue
		}
		bundle = append(bundle, raw)
	}
	if len(missing) > 0 {
		return nil, nil, &MissingProofsError{CIDs: missing}
	}
	chain, err := VerifyChain(bundle, ChainClaim{
		Root: inv.Subject, Audience: inv.Issuer, Command: inv.Command, At: claim.At,
	}, resolve, revoked)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrInsufficientAuthority, err)
	}
	if len(chain) != len(inv.Proofs) {
		return nil, nil, fmt.Errorf("%w: names %d proofs and its chain uses %d", ErrInsufficientAuthority, len(inv.Proofs), len(chain))
	}
	for _, d := range chain {
		if d.Subject != inv.Subject {
			return nil, nil, fmt.Errorf("%w: %s delegates over %s, not %s", ErrInsufficientAuthority, d.Issuer, d.Subject, inv.Subject)
		}
	}
	return inv, chain, nil
}
