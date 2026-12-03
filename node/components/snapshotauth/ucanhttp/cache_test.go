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

package ucanhttp

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCache_BoundsWhatOneCallerHolds(t *testing.T) {
	c := NewCache(time.Hour, 2)
	c.keep("a", map[string][]byte{"1": {1}}, nil, now)
	c.keep("a", map[string][]byte{"2": {2}}, nil, now.Add(time.Second))
	c.keep("b", map[string][]byte{"x": {9}}, nil, now)
	c.keep("a", map[string][]byte{"3": {3}}, nil, now.Add(2*time.Second))

	_, ok := c.proof("1", now.Add(3*time.Second))
	require.False(t, ok, "the oldest of a's proofs gives way")
	for _, cid := range []string{"2", "3", "x"} {
		_, ok := c.proof(cid, now.Add(3*time.Second))
		require.True(t, ok, cid)
	}
}

func TestCache_ForgetsAfterItsLifetime(t *testing.T) {
	c := NewCache(time.Minute, 4)
	c.keep("a", map[string][]byte{"1": {1}}, map[string][]map[string]any{"id": {{}}}, now)

	_, ok := c.proof("1", now.Add(2*time.Minute))
	require.False(t, ok)
	require.Nil(t, c.log("id", now.Add(2*time.Minute)))
}

// A log is append-only, so a shorter one is an older version: keeping it
// would bring back keys a rotation retired.
func TestCache_NeverStepsBackToAnOlderLog(t *testing.T) {
	c := NewCache(time.Hour, 4)
	longer := []map[string]any{{"v": 1}, {"v": 2}}
	c.keep("a", nil, map[string][]map[string]any{"id": longer}, now)
	c.keep("a", nil, map[string][]map[string]any{"id": longer[:1]}, now)

	require.Equal(t, longer, c.log("id", now))
}
