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
	"fmt"
	"strings"

	"github.com/fxamacker/cbor/v2"
	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// RevokeCommand is the act a revocation performs.
//
// The published revocation spec is still a release candidate and predates
// UCAN 1.0's own syntax — it spells this "ucan/revoke" under a `do` field,
// where 1.0 uses `cmd` and a leading slash. We follow 1.0, so converging on
// the spec once it lands is a rename rather than a redesign.
const RevokeCommand = "/ucan/revoke"

// Revocation withdraws one delegation, named by the CID of its envelope.
//
// It carries no validity window: a revocation is idempotent and, once made,
// permanent. Undoing one is not a thing that exists — the remedy for a
// mistaken revocation is a fresh delegation.
type Revocation struct {
	Issuer  string `cbor:"iss"`
	Subject string `cbor:"sub"`
	Command string `cbor:"cmd"`
	Revoke  string `cbor:"revoke"`
	Nonce   []byte `cbor:"nonce"`
}

// CID identifies a sealed envelope: CIDv1, DAG-CBOR, SHA2-256. It is what a
// revocation names, and what the two sides have to agree on.
func CID(envelope []byte) (string, error) {
	if _, _, _, _, err := splitEnvelope(envelope, DelegationTag); err != nil {
		if _, _, _, _, err := splitEnvelope(envelope, InvocationTag); err != nil {
			return "", err
		}
	}
	sum, err := mh.Sum(envelope, mh.SHA2_256, -1)
	if err != nil {
		return "", fmt.Errorf("ucan cid: %w", err)
	}
	return cid.NewCidV1(cid.DagCBOR, sum).String(), nil
}

// SealRevocation signs a revocation and renders the envelope.
func SealRevocation(ctx context.Context, r *Revocation, signer scid.Signer) ([]byte, error) {
	suite, err := signerSuite(signer)
	if err != nil {
		return nil, err
	}
	sealed := *r
	sealed.Command = RevokeCommand
	body, err := revocationBody(&sealed, suite)
	if err != nil {
		return nil, err
	}
	sig, err := signBody(ctx, signer, body)
	if err != nil {
		return nil, fmt.Errorf("ucan: sign revocation: %w", err)
	}
	return encodeEnvelope(body, sig)
}

// VerifyRevocation checks a revocation against a set of authority keys.
//
// Unlike a delegation this is always asked at HEAD. A revocation is accepted
// once and then stands for ever, so the key behind it has to be the identity
// now — otherwise a rotated-out key could still withdraw a live delegation,
// which turns a stolen key into a denial of service.
func VerifyRevocation(raw []byte, authorities [][]byte) (*Revocation, error) {
	if len(authorities) == 0 {
		return nil, fmt.Errorf("ucan revocation: no authority to check the signature against")
	}
	payload, sig, body, header, err := splitEnvelope(raw, InvocationTag)
	if err != nil {
		return nil, err
	}
	suite, err := scid.SuiteForHeader(header)
	if err != nil {
		return nil, fmt.Errorf("ucan revocation: %w", err)
	}
	var r Revocation
	if unmarshalErr := cbor.Unmarshal(payload, &r); unmarshalErr != nil {
		return nil, fmt.Errorf("ucan revocation: %w", unmarshalErr)
	}
	if validateErr := r.validate(); validateErr != nil {
		return nil, validateErr
	}
	canonical, err := revocationBody(&r, suite)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(canonical, body) {
		return nil, fmt.Errorf("ucan revocation: envelope is not canonical")
	}
	ok, err := verifyBody(header, canonical, sig, authorities)
	if err != nil {
		return nil, fmt.Errorf("ucan revocation: %w", err)
	}
	if ok {
		return &r, nil
	}
	return nil, fmt.Errorf("ucan revocation: %s signed by a key its authorities do not name", r.Issuer)
}

func revocationBody(r *Revocation, suite *scid.Suite) ([]byte, error) {
	if err := r.validate(); err != nil {
		return nil, err
	}
	return bodyBytes(InvocationTag, r, suite)
}

func (r *Revocation) validate() error {
	if !strings.HasPrefix(r.Issuer, DIDPrefix) {
		return fmt.Errorf("ucan revocation: iss %q is not a %s identity", r.Issuer, DIDPrefix)
	}
	if r.Command != RevokeCommand {
		return fmt.Errorf("ucan revocation: cmd is %q, not %s", r.Command, RevokeCommand)
	}
	if r.Revoke == "" {
		return fmt.Errorf("ucan revocation: names no delegation to revoke")
	}
	return nil
}

// DecodeRevocation reads a revocation without checking its signature, which
// needs the issuer's authorities and so only a resolver can answer.
func DecodeRevocation(raw []byte) (*Revocation, error) {
	payload, _, _, _, err := splitEnvelope(raw, InvocationTag)
	if err != nil {
		return nil, err
	}
	var r Revocation
	if err := cbor.Unmarshal(payload, &r); err != nil {
		return nil, fmt.Errorf("ucan revocation: %w", err)
	}
	if err := r.validate(); err != nil {
		return nil, err
	}
	return &r, nil
}
