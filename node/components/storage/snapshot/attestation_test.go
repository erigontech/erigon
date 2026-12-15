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

package snapshot

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// An offer silent about the content check must be refused exactly as an
// explicit refusal to vouch is: reading silence as assent would let an
// unchecked file pass as a checked one.
func TestAccepts_AnUndeclaredAttestationIsRefusedLikeAnUnvouchedOne(t *testing.T) {
	t.Parallel()

	requiring := TypeDisposition{RequireAttested: true}

	silent := ContentOffer{Integrity: true, Attestation: AttestationUndeclared}
	explicit := ContentOffer{Integrity: true, Attestation: AttestationUnvouched}

	require.False(t, requiring.Accepts(silent), "an undeclared attestation is not a vouching")
	require.Equal(t, requiring.Accepts(explicit), requiring.Accepts(silent),
		"silence and an explicit refusal to vouch are answered the same")

	require.True(t, requiring.Accepts(ContentOffer{Integrity: true, Attestation: AttestationVouched}))
}

// A holder that cannot interpret a type still offers sound bytes, which is what
// makes storage nobody vouches for worth having.
func TestAccepts_AnUnvouchedOfferServesAConsumerThatDidNotAsk(t *testing.T) {
	t.Parallel()

	asking := TypeDisposition{RequireAttested: false}

	require.True(t, asking.Accepts(ContentOffer{Integrity: true, Attestation: AttestationUnvouched}))
	require.True(t, asking.Accepts(ContentOffer{Integrity: true, Attestation: AttestationUndeclared}))
}

// No policy accepts bytes that are not the ones the name binds, whatever the
// type says validating means.
func TestAccepts_NoPolicyAcceptsBrokenIntegrity(t *testing.T) {
	t.Parallel()

	for _, requireAttested := range []bool{false, true} {
		d := TypeDisposition{RequireAttested: requireAttested}
		for _, a := range []Attestation{AttestationUndeclared, AttestationUnvouched, AttestationVouched} {
			require.False(t, d.Accepts(ContentOffer{Integrity: false, Attestation: a}),
				"require_attested=%v attestation=%s", requireAttested, a)
		}
	}
}

// A manifest that says nothing declares nothing, so the zero value and the
// empty string both have to read back as undeclared rather than as a vouching.
func TestParseAttestation_SilenceIsUndeclared(t *testing.T) {
	t.Parallel()

	var zero Attestation
	require.Equal(t, AttestationUndeclared, zero)

	parsed, err := ParseAttestation("")
	require.NoError(t, err)
	require.Equal(t, AttestationUndeclared, parsed)

	for _, want := range []string{"vouched", "unvouched", "undeclared"} {
		a, perr := ParseAttestation(want)
		require.NoError(t, perr)
		require.Equal(t, want, a.String())
	}

	_, err = ParseAttestation("checked")
	require.Error(t, err, "an unknown word must not silently read as a vouching")
}
