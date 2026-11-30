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

package scid

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCanonical_SortsObjectKeys(t *testing.T) {
	got, err := Canonical(map[string]any{"b": "2", "a": "1", "C": "3"})
	require.NoError(t, err)
	require.Equal(t, `{"C":"3","a":"1","b":"2"}`, string(got))
}

func TestCanonical_NoInsignificantWhitespace(t *testing.T) {
	got, err := Canonical(map[string]any{"k": []any{"x", "y"}})
	require.NoError(t, err)
	require.Equal(t, `{"k":["x","y"]}`, string(got))
}

// Go's encoder escapes <, > and & so JSON can be embedded in HTML. A hash over
// that output would not match any other implementation's.
func TestCanonical_DoesNotEscapeForHTML(t *testing.T) {
	got, err := Canonical(map[string]any{"k": "a<b>c&d"})
	require.NoError(t, err)
	require.Equal(t, `{"k":"a<b>c&d"}`, string(got))
}

func TestCanonical_EscapesWhatJSONRequires(t *testing.T) {
	got, err := Canonical(map[string]any{"k": "a\"b\\c\nd\te"})
	require.NoError(t, err)
	require.Equal(t, `{"k":"a\"b\\c\nd\te"}`, string(got))
}

// A value this canonicaliser cannot reproduce byte-for-byte must be refused,
// never approximated: a digest taken over a near-miss is silently wrong.
func TestCanonical_RefusesWhatItCannotCanonicalise(t *testing.T) {
	for name, v := range map[string]any{
		"float":         map[string]any{"k": 1.5},
		"integer":       map[string]any{"k": 1000},
		"non-ascii key": map[string]any{"é": "1"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Canonical(v)
			require.Error(t, err)
		})
	}
}

func TestCanonical_AcceptsBoolsAndNull(t *testing.T) {
	got, err := Canonical(map[string]any{"t": true, "z": nil})
	require.NoError(t, err)
	require.Equal(t, `{"t":true,"z":null}`, string(got))
}
