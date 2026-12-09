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

// Serving derived data is a different right from serving chain bytes, and
// unrecognised capabilities are rejected at parse time - so the name has to be
// registered before it can ever be delegated, even though nothing grants it
// yet.
func TestAuxServeIsRecognisedAndDistinct(t *testing.T) {
	t.Parallel()

	got, err := ParseCapabilities(string(CapAuxServe))
	require.NoError(t, err)
	require.Equal(t, []string{string(CapAuxServe)}, got)

	require.Contains(t, AllCapabilities, CapAuxServe)
	require.NotEqual(t, CapServe, CapAuxServe, "serving chain bytes must not imply serving derived data")

	t.Run("a typo is still rejected", func(t *testing.T) {
		_, err := ParseCapabilities("aux:srve")
		require.Error(t, err)
	})

	t.Run("granting snapshot:serve does not grant aux:serve", func(t *testing.T) {
		caps, err := ParseCapabilities(string(CapServe))
		require.NoError(t, err)
		require.NotContains(t, caps, string(CapAuxServe))
	})
}

// A residency document changes far more often than a catalogue, so it is
// attested by its own Content UCAN. The binding must be to that document's
// bytes and must not be confusable with a catalogue's.
func TestResidencyHashCapability(t *testing.T) {
	t.Parallel()

	const h = "abc123"
	hash, ok := ParseResidencyHashCapability(CapResidencyHashPrefix + h)
	require.True(t, ok)
	require.Equal(t, h, hash)

	_, ok = ParseResidencyHashCapability(CapContentHashPrefix + h)
	require.False(t, ok, "a catalogue binding must not read as a residency binding")

	_, ok = ParseContentHashCapability(CapResidencyHashPrefix + h)
	require.False(t, ok, "and the reverse")

	_, ok = ParseResidencyHashCapability("snapshot:serve")
	require.False(t, ok)
}
