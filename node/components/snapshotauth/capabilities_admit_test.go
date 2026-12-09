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

// Admission is a granted role (spec/lean/Archival/Admission.lean): a quorum
// denominator is the identities the trust anchor granted, not the issuers a node
// happens to have met. Advertising is the offer and must not carry admission,
// which is the same separation as offer_does_not_confer_quorum one step out -
// there, the offer is refused; here, it cannot even enter the population.
func TestAdmitIsRecognisedAndDistinctFromAdvertise(t *testing.T) {
	t.Parallel()

	got, err := ParseCapabilities(string(CapAdmit))
	require.NoError(t, err)
	require.Equal(t, []string{string(CapAdmit)}, got)

	require.Contains(t, AllCapabilities, CapAdmit)
	require.NoError(t, validateCapability(string(CapAdmit)))

	require.NotEqual(t, CapAdvertise, CapAdmit, "advertising a manifest must not confer admission")

	t.Run("granting snapshot:advertise does not grant snapshot:admit", func(t *testing.T) {
		caps, err := ParseCapabilities(string(CapAdvertise))
		require.NoError(t, err)
		require.NotContains(t, caps, string(CapAdmit))
	})

	t.Run("a typo is still rejected", func(t *testing.T) {
		_, err := ParseCapabilities("snapshot:admi")
		require.Error(t, err)
	})
}
