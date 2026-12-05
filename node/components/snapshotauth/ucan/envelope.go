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

// Package ucan carries the UCAN 1.0 envelope.
//
// It exists beside the v2 delegation in the parent package only until
// verification and the proof bundle are done, at which point the two become
// one and this is the only envelope. Two envelopes is scaffolding for a
// single cutover, never a second mechanism to maintain.
package ucan

import (
	"fmt"
	"strings"

	"github.com/fxamacker/cbor/v2"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// DelegationTag names what the envelope holds. A reader has to know that
// before it interprets anything inside.
const DelegationTag = "ucan/dlg@1.0.0-rc.1"

// InvocationTag names an envelope that carries an act rather than a grant.
// A revocation is one, which is why it has no validity window: it names a
// CID and is idempotent.
const InvocationTag = "ucan/inv@1.0.0-rc.1"

// DIDPrefix is what an issuer or audience must start with. UCAN 1.0 addresses
// identities, and a bare key is not one — accepting a key here would
// reintroduce exactly what the identity model removes, that rotating a key
// makes a stranger of the holder.
const DIDPrefix = "did:"

// Delegation is a UCAN 1.0 delegation payload.
//
// Issuer and Audience are DIDs. Subject names what the authority is over;
// our capabilities name no chain, so one identity pins across every chain
// and a single delegation is valid on all of them.
type Delegation struct {
	Issuer    string         `cbor:"iss"`
	Audience  string         `cbor:"aud"`
	Subject   string         `cbor:"sub"`
	Command   string         `cbor:"cmd"`
	Policy    []any          `cbor:"pol"`
	Nonce     []byte         `cbor:"nonce"`
	NotBefore *int64         `cbor:"nbf,omitempty"`
	Expires   *int64         `cbor:"exp"`
	Meta      map[string]any `cbor:"meta,omitempty"`
}

// Encode renders the signed envelope: [signature, {h, <tag>: payload}].
func Encode(d *Delegation, suite *scid.Suite, signature []byte) ([]byte, error) {
	body, err := signingBytes(d, suite)
	if err != nil {
		return nil, err
	}
	return encodeEnvelope(body, signature)
}

// signingBytes renders what the signature is taken over: the body alone, with
// the varsig header inside it, so the algorithm cannot be swapped without
// invalidating the signature.
func signingBytes(d *Delegation, suite *scid.Suite) ([]byte, error) {
	if err := d.validate(); err != nil {
		return nil, err
	}
	spec := *d
	if spec.Policy == nil {
		spec.Policy = []any{}
	}
	if spec.Nonce == nil {
		spec.Nonce = []byte{}
	}
	return bodyBytes(DelegationTag, &spec, suite)
}

func bodyBytes(tag string, payload any, suite *scid.Suite) ([]byte, error) {
	enc, err := deterministic()
	if err != nil {
		return nil, err
	}
	return enc.Marshal(map[string]any{
		"h": suite.VarsigHeader(),
		tag: payload,
	})
}

func encodeEnvelope(body []byte, signature []byte) ([]byte, error) {
	enc, err := deterministic()
	if err != nil {
		return nil, err
	}
	return enc.Marshal([]any{signature, cbor.RawMessage(body)})
}

// Decode reads an envelope back. It does not check the signature: that needs
// the issuer's authorities at the moment of issuance, which only a resolver
// can answer.
func Decode(raw []byte) (*Delegation, []byte, error) {
	d, signature, _, _, err := decodeEnvelope(raw)
	return d, signature, err
}

func decodeEnvelope(raw []byte) (d *Delegation, signature, body, header []byte, err error) {
	payload, signature, body, header, err := splitEnvelope(raw, DelegationTag)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	var payloadDelegation Delegation
	if err := cbor.Unmarshal(payload, &payloadDelegation); err != nil {
		return nil, nil, nil, nil, fmt.Errorf("ucan delegation: %w", err)
	}
	if err := payloadDelegation.validate(); err != nil {
		return nil, nil, nil, nil, err
	}
	return &payloadDelegation, signature, body, header, nil
}

// splitEnvelope takes an envelope apart without interpreting its payload, and
// refuses one carrying a different tag: a reader has to know what it is
// holding before it reads it.
func splitEnvelope(raw []byte, tag string) (payload cbor.RawMessage, signature []byte, body []byte, header []byte, err error) {
	var outer []cbor.RawMessage
	if err := cbor.Unmarshal(raw, &outer); err != nil {
		return nil, nil, nil, nil, fmt.Errorf("ucan envelope: %w", err)
	}
	if len(outer) != 2 {
		return nil, nil, nil, nil, fmt.Errorf("ucan envelope: %d elements, want 2", len(outer))
	}
	if err := cbor.Unmarshal(outer[0], &signature); err != nil {
		return nil, nil, nil, nil, fmt.Errorf("ucan envelope signature: %w", err)
	}
	var fields map[string]cbor.RawMessage
	if err := cbor.Unmarshal(outer[1], &fields); err != nil {
		return nil, nil, nil, nil, fmt.Errorf("ucan envelope body: %w", err)
	}
	payload, ok := fields[tag]
	if !ok {
		return nil, nil, nil, nil, fmt.Errorf("ucan envelope: not a %s", tag)
	}
	if err := cbor.Unmarshal(fields["h"], &header); err != nil {
		return nil, nil, nil, nil, fmt.Errorf("ucan envelope: h: %w", err)
	}
	return payload, signature, outer[1], header, nil
}

func (d *Delegation) validate() error {
	for name, value := range map[string]string{"iss": d.Issuer, "aud": d.Audience} {
		if !strings.HasPrefix(value, DIDPrefix) {
			return fmt.Errorf("ucan delegation: %s %q is not a %s identity", name, value, DIDPrefix)
		}
	}
	if d.Command == "" {
		return fmt.Errorf("ucan delegation: cmd names no command")
	}
	return nil
}

// deterministic is the encoding the signature is taken over, so two renderings
// of one delegation have to be the same bytes. Canonical ordering sorts map
// keys by length then bytewise, which is what DAG-CBOR asks for.
func deterministic() (cbor.EncMode, error) {
	return cbor.CanonicalEncOptions().EncMode()
}
