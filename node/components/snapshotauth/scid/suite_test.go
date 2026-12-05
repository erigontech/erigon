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
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// A key travels as bare hex, so a wrong length is the only thing the caller
// can be told about, and the lengths that would have worked are what makes
// that actionable.
func TestSuiteForKeyNamesEveryRegisteredSize(t *testing.T) {
	_, err := SuiteForKey(make([]byte, 7))
	require.ErrorContains(t, err, "7-byte")
	for size := range suitesByKeySize {
		require.ErrorContains(t, err, strconv.Itoa(size))
	}
}
