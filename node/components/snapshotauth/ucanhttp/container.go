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
// Package ucanhttp carries UCAN invocations over HTTP, following the UCAN
// bearer-token spec with 1.0 tokens: the invocation is the bearer, its proofs
// travel once in a container and are then named by CID.
package ucanhttp

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"fmt"
	"io"
	"sort"

	"github.com/fxamacker/cbor/v2"
)

const containerKey = "ctn-v1"

// maxContainer bounds what a gzipped container may expand to.
const maxContainer = 1 << 20

// EncodeContainer renders tokens as a UCAN container, base64url without
// padding and uncompressed (header byte 'C').
func EncodeContainer(tokens [][]byte) (string, error) {
	sorted := append([][]byte(nil), tokens...)
	sort.Slice(sorted, func(i, j int) bool { return bytes.Compare(sorted[i], sorted[j]) < 0 })
	enc, err := cbor.CanonicalEncOptions().EncMode()
	if err != nil {
		return "", err
	}
	body, err := enc.Marshal(map[string][][]byte{containerKey: sorted})
	if err != nil {
		return "", err
	}
	return "C" + base64.RawURLEncoding.EncodeToString(body), nil
}

// DecodeContainer reads a UCAN container in any of its text forms.
func DecodeContainer(s string) ([][]byte, error) {
	if s == "" {
		return nil, fmt.Errorf("ucan container: empty")
	}
	var enc *base64.Encoding
	var gzipped bool
	switch s[0] {
	case 'B':
		enc = base64.StdEncoding
	case 'C':
		enc = base64.RawURLEncoding
	case 'O':
		enc, gzipped = base64.StdEncoding, true
	case 'P':
		enc, gzipped = base64.RawURLEncoding, true
	default:
		return nil, fmt.Errorf("ucan container: header %q is not a text form", s[0])
	}
	body, err := enc.DecodeString(s[1:])
	if err != nil {
		return nil, fmt.Errorf("ucan container: %w", err)
	}
	if gzipped {
		zr, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			return nil, fmt.Errorf("ucan container: %w", err)
		}
		body, err = io.ReadAll(io.LimitReader(zr, maxContainer+1))
		if err != nil {
			return nil, fmt.Errorf("ucan container: %w", err)
		}
		if len(body) > maxContainer {
			return nil, fmt.Errorf("ucan container: expands past %d bytes", maxContainer)
		}
	}
	var fields map[string]cbor.RawMessage
	if err := cbor.Unmarshal(body, &fields); err != nil {
		return nil, fmt.Errorf("ucan container: %w", err)
	}
	raw, ok := fields[containerKey]
	if !ok || len(fields) != 1 {
		return nil, fmt.Errorf("ucan container: want exactly the %s key", containerKey)
	}
	var tokens [][]byte
	if err := cbor.Unmarshal(raw, &tokens); err != nil {
		return nil, fmt.Errorf("ucan container: %w", err)
	}
	return tokens, nil
}
