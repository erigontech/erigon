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

// Withholding is a steady state, not an event: it repeats on every publish, a
// few seconds apart. Reporting it each time is how a real signal gets trained
// into background noise, so only a change is worth telling anyone about.
func TestWithheldMemoReportsOnlyChanges(t *testing.T) {
	t.Parallel()

	var memo WithheldMemo

	require.True(t, memo.Changed([]string{"a", "b"}), "the first set is news")
	require.False(t, memo.Changed([]string{"a", "b"}), "the same set is not")
	require.False(t, memo.Changed([]string{"b", "a"}), "order is not a change")

	require.True(t, memo.Changed([]string{"a", "b", "c"}), "a new name is a change")
	require.True(t, memo.Changed([]string{"a", "b"}), "losing a name is a change")
	require.True(t, memo.Changed(nil), "clearing is a change worth hearing")
	require.False(t, memo.Changed(nil), "and staying clear is not")
}
