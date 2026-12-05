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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// acceptOnlyForTest narrows the accepted suites for one test and restores the
// binary's full set afterwards, so one test's policy is never another's.
func acceptOnlyForTest(t *testing.T, suites ...*Suite) {
	t.Helper()
	AcceptOnly(suites...)
	t.Cleanup(func() { AcceptOnly() })
}

// The registry says what this binary can verify; the policy says what this
// chain accepts. A suite the binary knows and the chain has not adopted must
// not verify anything, or introducing a suite would need no agreement.
func TestAcceptOnly_RefusesAKeyOfAnUnadoptedSuite(t *testing.T) {
	acceptOnlyForTest(t, Secp256k1)

	_, err := SuiteForKey(make([]byte, MLDSA44.PublicKeySize()))
	require.ErrorContains(t, err, "ml-dsa-44")

	s, err := SuiteForKey(make([]byte, Secp256k1.PublicKeySize()))
	require.NoError(t, err)
	assert.Equal(t, Secp256k1, s)
}

// A header is the other way in, so it has to be narrowed too: a delegation
// declaring an unadopted suite must not verify either.
func TestAcceptOnly_RefusesAHeaderOfAnUnadoptedSuite(t *testing.T) {
	acceptOnlyForTest(t, Secp256k1)

	_, err := SuiteForHeader(MLDSA44.VarsigHeader())
	require.ErrorContains(t, err, "ml-dsa-44")

	_, err = SuiteForHeader(Secp256k1.VarsigHeader())
	require.NoError(t, err)
}

// No policy means the binary's own set, which is what every caller that never
// configures one gets.
func TestAcceptOnly_EmptyRestoresEveryRegisteredSuite(t *testing.T) {
	acceptOnlyForTest(t, Secp256k1)
	AcceptOnly()

	for _, s := range []*Suite{Secp256k1, MLDSA44, Hybrid} {
		got, err := SuiteForKey(make([]byte, s.PublicKeySize()))
		require.NoError(t, err, s.Name())
		assert.Equal(t, s, got)
	}
}

func TestSuiteByName_FindsEachRegisteredSuite(t *testing.T) {
	for _, s := range []*Suite{Secp256k1, MLDSA44, Hybrid} {
		got, err := SuiteByName(s.Name())
		require.NoError(t, err)
		assert.Equal(t, s, got)
	}
	_, err := SuiteByName("rot13")
	require.ErrorContains(t, err, "rot13")
}
