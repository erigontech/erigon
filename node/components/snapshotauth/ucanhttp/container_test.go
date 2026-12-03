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

package ucanhttp

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"testing"

	"github.com/fxamacker/cbor/v2"
	"github.com/stretchr/testify/require"
)

func TestContainer_RoundTrips(t *testing.T) {
	tokens := [][]byte{[]byte("second"), []byte("first")}
	s, err := EncodeContainer(tokens)
	require.NoError(t, err)
	require.Equal(t, byte('C'), s[0], "base64url without padding, uncompressed")

	back, err := DecodeContainer(s)
	require.NoError(t, err)
	require.ElementsMatch(t, tokens, back)
}

// The spec orders tokens bytewise so that one set has one encoding.
func TestContainer_OrdersTokensBytewise(t *testing.T) {
	a, err := EncodeContainer([][]byte{[]byte("b"), []byte("a")})
	require.NoError(t, err)
	b, err := EncodeContainer([][]byte{[]byte("a"), []byte("b")})
	require.NoError(t, err)
	require.Equal(t, a, b)
}

func TestContainer_ReadsTheGzippedForm(t *testing.T) {
	body, err := cbor.Marshal(map[string]any{"ctn-v1": [][]byte{[]byte("t")}})
	require.NoError(t, err)
	var z bytes.Buffer
	w := gzip.NewWriter(&z)
	_, err = w.Write(body)
	require.NoError(t, err)
	require.NoError(t, w.Close())

	back, err := DecodeContainer("P" + base64.RawURLEncoding.EncodeToString(z.Bytes()))
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("t")}, back)
}

func TestContainer_RefusesOtherKeysAndUnknownHeaders(t *testing.T) {
	body, err := cbor.Marshal(map[string]any{"ctn-v1": [][]byte{[]byte("t")}, "logs": 1})
	require.NoError(t, err)
	_, err = DecodeContainer("C" + base64.RawURLEncoding.EncodeToString(body))
	require.Error(t, err)

	_, err = DecodeContainer("Z" + base64.RawURLEncoding.EncodeToString(body))
	require.Error(t, err)
}
