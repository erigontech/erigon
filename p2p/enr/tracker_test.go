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

package enr

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetSetTracker(t *testing.T) {
	var r Record
	r.Set(Tracker(31415))

	var back Tracker
	require.NoError(t, r.Load(&back))
	assert.Equal(t, Tracker(31415), back)
}

func TestTrackerENRKey(t *testing.T) {
	assert.Equal(t, "tr", Tracker(0).ENRKey())
}

// A node that runs no tracker carries no entry, so absence is the common case
// and must not read as an error a caller has to special-case beyond IsNotFound.
func TestTrackerNotFound(t *testing.T) {
	var r Record
	var tr Tracker
	err := r.Load(&tr)
	require.Error(t, err)
	assert.True(t, IsNotFound(err))
}
