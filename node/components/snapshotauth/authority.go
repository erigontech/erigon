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
	"crypto/rand"
	"fmt"
	"time"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

// Commands name what a delegation confers. They are paths, so authority
// narrows along them: holding /snapshot confers /snapshot/advertise and
// never /snapshotting.
const (
	CommandSnapshot  = "/snapshot"
	CommandAdvertise = "/snapshot/advertise"

	// Supplying content is not under /snapshot, so that a grant of /snapshot
	// confers speaking for canonicity without conferring this, and the reverse.
	CommandActivateSnapshot = "/activate/snapshot"

	// Joining the swarm is its own path for the same reason: being admitted
	// to the transport and being believed about canonicity are separate
	// questions, and a private fork grants the first far more widely.
	CommandSwarmJoin = "/swarm/join"

	// Running a tracker for the swarm is a capability, not something a node
	// can claim for itself: announcing to one names every info-hash the
	// announcer holds, so a self-asserted tracker is a disclosure channel
	// anybody can open.
	CommandActivateTrack = "/activate/track"
)

// spec:Lookup.the_unnarrowed_grant_confers_every_extension
// spec:Lookup.an_extension_grant_does_not_confer_the_core
// spec:Lookup.a_grant_cannot_name_one_type_of_a_namespace
//
// CommandAdvertiseNamespace narrows the advertise grant to one namespace. An
// extension is a narrowing of the one grant and not a second vocabulary beside
// it, so the unnarrowed grant confers every extension while a grant over one
// namespace confers nothing wider — which is what keeps authority over an app's
// dataset from speaking for chain data. A type within the namespace is
// deliberately not a segment, so no grant can serve part of one.
func CommandAdvertiseNamespace(ns string) string {
	return CommandAdvertise + "/" + ns
}

// CommandAttestNamespace narrows the attest grant the same way: offering an
// extension's bytes and vouching for them stay separate rights at every depth
// of the path.
func CommandAttestNamespace(ns string) string {
	return CommandAttest + "/" + ns
}

// MintSelfAuthority mints the credential a node with no operator behind it
// publishes under: it vouches for itself.
//
// That is enough to publish and, by construction, never enough for anyone
// else to trust — the chain begins and ends at the same identity, so it
// reaches no trust root but its own.
//
// An expiry is required. A grant that never expires can never have its
// revocation dropped, and short grants reissued are what this model prefers
// to revocation.
func MintSelfAuthority(ctx context.Context, identityDID string, signer scid.Signer, command string, expires time.Time) ([]byte, error) {
	return MintGrant(ctx, identityDID, identityDID, command, signer, expires)
}

// MintGrant seals one hop: issuer confers command on audience, over the
// issuer's own subject. An expiry is required for the same reason.
func MintGrant(ctx context.Context, issuerDID, audienceDID, command string, signer scid.Signer, expires time.Time) ([]byte, error) {
	for _, did := range []string{issuerDID, audienceDID} {
		if _, ok := scid.ParseDID(did); !ok {
			return nil, fmt.Errorf("mint authority: %s is not an identity", did)
		}
	}
	if expires.IsZero() {
		return nil, fmt.Errorf("mint authority: a grant without an expiry can never be retired")
	}
	nonce := make([]byte, 12)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("mint authority: %w", err)
	}
	exp := expires.Unix()
	return ucan.Seal(ctx, &ucan.Delegation{
		Issuer:   issuerDID,
		Audience: audienceDID,
		Subject:  issuerDID,
		Command:  command,
		Nonce:    nonce,
		Expires:  &exp,
	}, signer)
}
