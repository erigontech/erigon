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
	"fmt"

	"github.com/fxamacker/cbor/v2"
)

// ProofBundle is what a peer presents instead of a reference to fetch: the
// delegations joining a trust root to it, and the issuer logs those
// delegations are checked against.
//
// Everything needed to decide travels together, so a chain is never half
// available and a trust root never has to be online to vouch for anyone.
type ProofBundle struct {
	Delegations [][]byte `cbor:"dlg"`
	Logs        [][]byte `cbor:"log"`
}

// MarshalBundle renders a bundle. The sidecar is named by the hash of its
// bytes, so the rendering has to be canonical or an unchanged bundle would
// publish itself again under a new name.
func MarshalBundle(b *ProofBundle) ([]byte, error) {
	if b == nil || len(b.Delegations) == 0 {
		return nil, fmt.Errorf("bundle: a bundle with no delegation proves nothing")
	}
	enc, err := cbor.CanonicalEncOptions().EncMode()
	if err != nil {
		return nil, err
	}
	return enc.Marshal(b)
}

// ParseBundle reads a bundle back. Nothing in it is trusted here: the
// delegations are checked by the chain walk and each log certifies itself.
func ParseBundle(raw []byte) (*ProofBundle, error) {
	var b ProofBundle
	if err := cbor.Unmarshal(raw, &b); err != nil {
		return nil, fmt.Errorf("bundle: %w", err)
	}
	if len(b.Delegations) == 0 {
		return nil, fmt.Errorf("bundle: a bundle with no delegation proves nothing")
	}
	return &b, nil
}

// Resolver answers for every issuer a bundle's chain may name: the roots this
// node already settled, and then the logs the bundle carried.
//
// The order matters. A root is resolved once, at startup, from a source the
// operator chose; letting a bundle restate it would hand whoever is being
// judged the standard they are judged by.
func (b *ProofBundle) Resolver(roots LogResolver) (LogResolver, error) {
	carried, err := CarriedLogs(b.Logs)
	if err != nil {
		return nil, err
	}
	return FirstOf(roots, carried), nil
}
