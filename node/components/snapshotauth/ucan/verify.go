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

package ucan

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// Seal signs a delegation and renders the envelope.
func Seal(ctx context.Context, d *Delegation, signer scid.Signer) ([]byte, error) {
	digest, err := signingDigest(d)
	if err != nil {
		return nil, err
	}
	sig, err := signer.Sign(ctx, digest)
	if err != nil {
		return nil, fmt.Errorf("ucan: sign: %w", err)
	}
	return Encode(d, sig)
}

// Verify checks an envelope against a set of authority keys and the moment the
// question is about.
//
// It takes keys rather than resolving them, because which keys are an issuer
// depends on when you ask, and only the caller knows which moment it means.
// The delegation's own nbf and exp bound its validity but never choose that
// moment: a holder of a key that has since been rotated out could otherwise
// backdate a delegation into the window where its key still counted.
func Verify(raw []byte, authorities [][]byte, at time.Time) (*Delegation, error) {
	if len(authorities) == 0 {
		return nil, fmt.Errorf("ucan: no authority to check the signature against")
	}
	d, sig, body, err := decodeEnvelope(raw)
	if err != nil {
		return nil, err
	}
	canonical, err := signingBytes(d)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(canonical, body) {
		return nil, fmt.Errorf("ucan: envelope is not canonical, so its signature covers bytes no verifier reconstructs")
	}
	if err := d.validAt(at); err != nil {
		return nil, err
	}
	// Check against the keys the caller named rather than recovering the
	// signer: a signer holding its key elsewhere returns a plain signature
	// with no recovery id.
	if len(sig) < 64 {
		return nil, fmt.Errorf("ucan: signature is %d bytes", len(sig))
	}
	digest := sha256.Sum256(canonical)
	for _, k := range authorities {
		if crypto.VerifySignature(k, digest[:], sig[:64]) {
			return d, nil
		}
	}
	return nil, fmt.Errorf("ucan: %s signed by a key its authorities do not name", d.Issuer)
}

func (d *Delegation) validAt(t time.Time) error {
	if d.NotBefore != nil && t.Before(time.Unix(*d.NotBefore, 0)) {
		return fmt.Errorf("ucan: not valid until %s", time.Unix(*d.NotBefore, 0).UTC().Format(time.RFC3339))
	}
	if d.Expires != nil && t.After(time.Unix(*d.Expires, 0)) {
		return fmt.Errorf("ucan: expired at %s", time.Unix(*d.Expires, 0).UTC().Format(time.RFC3339))
	}
	return nil
}

func signingDigest(d *Delegation) ([]byte, error) {
	canonical, err := signingBytes(d)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(canonical)
	return sum[:], nil
}
