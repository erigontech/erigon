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

package ucan

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCommandCovers(t *testing.T) {
	for _, tc := range []struct {
		held, wanted string
		covers       bool
	}{
		{"/snapshot", "/snapshot/advertise", true},
		{"/snapshot/advertise", "/snapshot/advertise", true},
		{"/", "/snapshot/advertise", true},
		{"/snapshot/advertise", "/snapshot", false},
		{"/snapshot/advertise", "/snapshot/publish", false},
		// a segment boundary, not a string prefix: holding /snapshot must
		// not confer /snapshotting
		{"/snapshot", "/snapshotting", false},
		{"/snapshot", "/", false},
	} {
		require.Equal(t, tc.covers, CommandCovers(tc.held, tc.wanted),
			"%q covers %q", tc.held, tc.wanted)
	}
}
