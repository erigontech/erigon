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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

// CommandAttest is the root of what a publisher says about its own bytes.
// The digest follows it as a path segment, so what is attested is named by
// the command itself and needs no field a verifier could forget to read.
const CommandAttest = "/snapshot/attest"

// MintAttestation seals a publisher's claim that these are the manifest bytes
// it published.
//
// The transport already binds the bytes to a key — an info-hash inside a
// signed record — but that binding is only as good as the transport that
// carried it. This one travels with the content, so changing or adding a
// transport cannot weaken it.
//
// It is deterministic for the same bytes and expiry, because it is published
// as a content-addressed sidecar: an envelope that moved would rename the
// sidecar on every republish while its torrent still described the old one.
func MintAttestation(ctx context.Context, identityDID string, signer scid.Signer,
	manifestBytes []byte, expires time.Time,
) ([]byte, error) {
	if _, ok := scid.ParseDID(identityDID); !ok {
		return nil, fmt.Errorf("mint attestation: %s is not an identity", identityDID)
	}
	if expires.IsZero() {
		return nil, fmt.Errorf("mint attestation: an attestation without an expiry never lapses")
	}
	digest := sha256.Sum256(manifestBytes)
	exp := expires.Unix()
	return ucan.Seal(ctx, &ucan.Delegation{
		Issuer:   identityDID,
		Audience: identityDID,
		Subject:  identityDID,
		Command:  attestCommand(digest),
		Nonce:    digest[:12],
		Expires:  &exp,
	}, signer)
}

// VerifyAttestation checks that this identity said these exact bytes are its
// own, and was entitled to say so at this moment.
func VerifyAttestation(raw, manifestBytes []byte, identityDID string, at time.Time,
	resolve LogResolver,
) error {
	d, err := VerifyDelegation(raw, at, resolve)
	if err != nil {
		return fmt.Errorf("attestation: %w", err)
	}
	if d.Issuer != identityDID {
		return fmt.Errorf("attestation: issued by %s, and %s published this manifest",
			d.Issuer, identityDID)
	}
	digest := sha256.Sum256(manifestBytes)
	if d.Command != attestCommand(digest) {
		return fmt.Errorf("attestation: attests %s, and these bytes are %s",
			d.Command, attestCommand(digest))
	}
	return nil
}

func attestCommand(digest [32]byte) string {
	return CommandAttest + "/" + hex.EncodeToString(digest[:])
}

// AttestationValidity is how long a minted attestation stays good. It is a
// statement about bytes that do not change, so it lapses only to keep a
// retired identity's word from standing forever.
const AttestationValidity = 30 * 24 * time.Hour
