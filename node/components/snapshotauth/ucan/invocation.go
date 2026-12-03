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
	"reflect"
	"strings"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/ipfs/go-cid"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// Invocation is a UCAN 1.0 invocation: Issuer asks Audience to run Command
// on Subject's authority, proven by the delegations Proofs names.
type Invocation struct {
	Issuer   string
	Subject  string
	Audience string // empty when the executor is the subject
	Command  string
	Args     map[string]any
	Proofs   []string // CIDs, from the subject's delegation to the issuer's
	Nonce    []byte   // empty for an idempotent command
	Expires  *int64
	IssuedAt *int64
	Meta     map[string]any
}

type invocationPayload struct {
	Issuer   string         `cbor:"iss"`
	Subject  string         `cbor:"sub"`
	Audience string         `cbor:"aud,omitempty"`
	Command  string         `cbor:"cmd"`
	Args     map[string]any `cbor:"args"`
	Proofs   []cbor.Tag     `cbor:"prf"`
	Nonce    []byte         `cbor:"nonce"`
	Expires  *int64         `cbor:"exp"`
	IssuedAt *int64         `cbor:"iat,omitempty"`
	Meta     map[string]any `cbor:"meta,omitempty"`
}

const dagCBORLinkTag = 42

func SealInvocation(ctx context.Context, inv *Invocation, signer scid.Signer) ([]byte, error) {
	suite, err := signerSuite(signer)
	if err != nil {
		return nil, err
	}
	body, err := invocationBody(inv, suite)
	if err != nil {
		return nil, err
	}
	sig, err := signBody(ctx, signer, body)
	if err != nil {
		return nil, fmt.Errorf("ucan: sign invocation: %w", err)
	}
	return encodeEnvelope(body, sig)
}

// VerifyInvocation checks the invocation's signature against the issuer's
// authorities and its expiry at the given moment. It does not check its proofs.
func VerifyInvocation(raw []byte, authorities [][]byte, at time.Time) (*Invocation, error) {
	if len(authorities) == 0 {
		return nil, fmt.Errorf("ucan invocation: no authority to check the signature against")
	}
	payload, sig, body, header, err := splitEnvelope(raw, InvocationTag)
	if err != nil {
		return nil, err
	}
	inv, err := decodeInvocation(payload)
	if err != nil {
		return nil, err
	}
	suite, err := scid.SuiteForHeader(header)
	if err != nil {
		return nil, fmt.Errorf("ucan invocation: %w", err)
	}
	canonical, err := invocationBody(inv, suite)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(canonical, body) {
		return nil, fmt.Errorf("ucan invocation: envelope is not canonical")
	}
	if inv.Expires != nil && at.After(time.Unix(*inv.Expires, 0)) {
		return nil, fmt.Errorf("ucan invocation: expired at %s", time.Unix(*inv.Expires, 0).UTC().Format(time.RFC3339))
	}
	ok, err := verifyBody(header, canonical, sig, authorities)
	if err != nil {
		return nil, fmt.Errorf("ucan invocation: %w", err)
	}
	if !ok {
		return nil, fmt.Errorf("ucan invocation: %s signed by a key its authorities do not name", inv.Issuer)
	}
	return inv, nil
}

// DecodeInvocation reads an invocation without checking its signature, for a
// caller that must first learn the issuer to resolve its keys.
func DecodeInvocation(raw []byte) (*Invocation, error) {
	payload, _, _, _, err := splitEnvelope(raw, InvocationTag)
	if err != nil {
		return nil, err
	}
	return decodeInvocation(payload)
}

func decodeInvocation(payload []byte) (*Invocation, error) {
	dec, err := cbor.DecOptions{DefaultMapType: reflect.TypeFor[map[string]any]()}.DecMode()
	if err != nil {
		return nil, err
	}
	var p invocationPayload
	if err := dec.Unmarshal(payload, &p); err != nil {
		return nil, fmt.Errorf("ucan invocation: %w", err)
	}
	inv := &Invocation{
		Issuer: p.Issuer, Subject: p.Subject, Audience: p.Audience, Command: p.Command,
		Args: p.Args, Nonce: p.Nonce, Expires: p.Expires, IssuedAt: p.IssuedAt, Meta: p.Meta,
	}
	for _, link := range p.Proofs {
		c, err := cidOfLink(link)
		if err != nil {
			return nil, fmt.Errorf("ucan invocation: prf: %w", err)
		}
		inv.Proofs = append(inv.Proofs, c.String())
	}
	if err := inv.validate(); err != nil {
		return nil, err
	}
	return inv, nil
}

func invocationBody(inv *Invocation, suite *scid.Suite) ([]byte, error) {
	if err := inv.validate(); err != nil {
		return nil, err
	}
	p := invocationPayload{
		Issuer: inv.Issuer, Subject: inv.Subject, Audience: inv.Audience, Command: inv.Command,
		Args: inv.Args, Proofs: []cbor.Tag{}, Nonce: inv.Nonce, Expires: inv.Expires,
		IssuedAt: inv.IssuedAt, Meta: inv.Meta,
	}
	if p.Args == nil {
		p.Args = map[string]any{}
	}
	if p.Nonce == nil {
		p.Nonce = []byte{}
	}
	for _, s := range inv.Proofs {
		l, err := link(s)
		if err != nil {
			return nil, fmt.Errorf("ucan invocation: prf: %w", err)
		}
		p.Proofs = append(p.Proofs, l)
	}
	return bodyBytes(InvocationTag, p, suite)
}

// link renders a CID as DAG-CBOR writes a link: tag 42 over a zero byte and
// the binary CID.
func link(s string) (cbor.Tag, error) {
	c, err := cid.Decode(s)
	if err != nil {
		return cbor.Tag{}, fmt.Errorf("%q: %w", s, err)
	}
	return cbor.Tag{Number: dagCBORLinkTag, Content: append([]byte{0}, c.Bytes()...)}, nil
}

func cidOfLink(link cbor.Tag) (cid.Cid, error) {
	b, ok := link.Content.([]byte)
	if link.Number != dagCBORLinkTag || !ok || len(b) == 0 || b[0] != 0 {
		return cid.Undef, fmt.Errorf("not a DAG-CBOR link")
	}
	return cid.Cast(b[1:])
}

func (inv *Invocation) validate() error {
	for name, value := range map[string]string{"iss": inv.Issuer, "sub": inv.Subject} {
		if !strings.HasPrefix(value, DIDPrefix) {
			return fmt.Errorf("ucan invocation: %s %q is not a %s identity", name, value, DIDPrefix)
		}
	}
	if inv.Audience != "" && !strings.HasPrefix(inv.Audience, DIDPrefix) {
		return fmt.Errorf("ucan invocation: aud %q is not a %s identity", inv.Audience, DIDPrefix)
	}
	if inv.Audience == inv.Subject {
		return fmt.Errorf("ucan invocation: aud is the subject, which the spec says to leave implicit")
	}
	if inv.Command == "" {
		return fmt.Errorf("ucan invocation: cmd names no command")
	}
	return nil
}
