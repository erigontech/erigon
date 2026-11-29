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

package snapshotsync

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestQuorumShortfall_SpeaksOnTheFirstRefusal(t *testing.T) {
	now := time.Unix(0, 0)
	r := NewQuorumShortfall(time.Hour)
	r.now = func() time.Time { return now }

	require.True(t, r.Reportable(1, 3), "a node that can adopt nothing must say so")
}

func TestQuorumShortfall_DoesNotRepeatWithinTheInterval(t *testing.T) {
	now := time.Unix(0, 0)
	r := NewQuorumShortfall(time.Hour)
	r.now = func() time.Time { return now }

	require.True(t, r.Reportable(1, 3))
	now = now.Add(59 * time.Minute)
	require.False(t, r.Reportable(1, 3), "one line per interval, not one per advertisement")
	now = now.Add(2 * time.Minute)
	require.True(t, r.Reportable(1, 3), "the node is still stuck; say so again")
}

func TestQuorumShortfall_SilentOnceQuorumIsReachable(t *testing.T) {
	now := time.Unix(0, 0)
	r := NewQuorumShortfall(time.Hour)
	r.now = func() time.Time { return now }

	require.False(t, r.Reportable(3, 3), "enough authorities; nothing to report")
	require.False(t, r.Reportable(4, 3))
}

func TestQuorumShortfall_SpeaksAgainAfterRecoveringThenFalling(t *testing.T) {
	now := time.Unix(0, 0)
	r := NewQuorumShortfall(time.Hour)
	r.now = func() time.Time { return now }

	require.True(t, r.Reportable(1, 3))
	now = now.Add(time.Minute)
	require.False(t, r.Reportable(3, 3), "recovered")
	now = now.Add(time.Minute)
	require.True(t, r.Reportable(1, 3),
		"falling back below quorum is new news, not a repeat")
}
