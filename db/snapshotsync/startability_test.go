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

	"github.com/stretchr/testify/require"
)

// Storage.Startability: execution resumes inside the block the values
// frontier lands in, and replays that block's prefix from the history of
// the step below. A set missing that history cannot be started from,
// however much other history it holds.
func TestStartabilityGapNamesTheStepAResumeReplaysFrom(t *testing.T) {
	t.Parallel()
	values := []string{"domain/v2.0-commitment.406-407.kv", "domain/v2.1-accounts.406-407.kv"}
	resumeHistory := []string{
		"history/v2.1-accounts.406-407.v",
		"history/v2.0-storage.406-407.v",
		"history/v2.1-code.406-407.v",
	}

	t.Run("startable with the resume step held", func(t *testing.T) {
		_, gap := StartabilityGap(append(append([]string{}, values...), resumeHistory...))
		require.False(t, gap)
	})

	t.Run("a missing domain is a gap", func(t *testing.T) {
		step, gap := StartabilityGap(append(append([]string{}, values...), resumeHistory[:2]...))
		require.True(t, gap, "all three state-history domains answer a replay, not any one")
		require.Equal(t, uint64(406), step)
	})

	t.Run("a deeper window that stops short is a gap", func(t *testing.T) {
		deep := []string{
			"history/v2.1-accounts.390-406.v",
			"history/v2.0-storage.390-406.v",
			"history/v2.1-code.390-406.v",
		}
		step, gap := StartabilityGap(append(append([]string{}, values...), deep...))
		require.True(t, gap)
		require.Equal(t, uint64(406), step)
	})

	t.Run("no values is no frontier to resume into", func(t *testing.T) {
		_, gap := StartabilityGap(resumeHistory)
		require.False(t, gap)
		_, gap = StartabilityGap(nil)
		require.False(t, gap)
	})
}
