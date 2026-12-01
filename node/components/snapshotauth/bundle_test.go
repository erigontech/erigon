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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBundle_RoundTrips(t *testing.T) {
	want := &ProofBundle{
		Delegations: [][]byte{[]byte("one"), []byte("two")},
		Logs:        [][]byte{[]byte("log")},
	}
	raw, err := MarshalBundle(want)
	require.NoError(t, err)

	got, err := ParseBundle(raw)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// The same bundle has to render to the same bytes: the sidecar is named by
// the hash of what it holds, so a re-render that moved a byte would publish a
// new generation that says nothing new.
func TestBundle_RendersTheSameBytesTwice(t *testing.T) {
	b := &ProofBundle{Delegations: [][]byte{[]byte("one")}, Logs: [][]byte{[]byte("log")}}
	first, err := MarshalBundle(b)
	require.NoError(t, err)
	second, err := MarshalBundle(b)
	require.NoError(t, err)
	require.Equal(t, first, second)
}

// A bundle proves a chain, so one with no delegations proves nothing and is
// refused where it is written rather than where it is walked.
func TestBundle_RefusesNoDelegations(t *testing.T) {
	_, err := MarshalBundle(&ProofBundle{Logs: [][]byte{[]byte("log")}})
	require.Error(t, err)

	raw, err := MarshalBundle(&ProofBundle{Delegations: [][]byte{[]byte("one")}})
	require.NoError(t, err)
	require.NotEmpty(t, raw)
}

func TestBundle_RefusesGarbage(t *testing.T) {
	_, err := ParseBundle([]byte("not cbor"))
	require.Error(t, err)
}
