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

package integrity

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A lookup that falls back below the step and one that returns the wider file
// the step was merged into are opposite situations: the first says the step's
// own data is absent, the second that the step is obsolete. Only the second
// may be skipped, so they must not share a verdict.
func TestCommitmentRangeRefusal_DataAbsentIsNotMergedAway(t *testing.T) {
	t.Parallel()
	const stepStart, stepEnd = uint64(158984375), uint64(159375000)

	absent := commitmentRangeRefusal(158640408, stepStart, stepStart, stepEnd)
	require.Error(t, absent, "a record ending where the step begins does not cover it")
	require.NotErrorIs(t, absent, ErrCommitmentRangeMismatch,
		"a lookup that stopped below the step has not been merged away")

	merged := commitmentRangeRefusal(158593750, stepEnd+390625, stepStart, stepEnd)
	require.ErrorIs(t, merged, ErrCommitmentRangeMismatch,
		"a record spanning the whole step is the wider file it was merged into")

	require.NoError(t, commitmentRangeRefusal(stepStart, stepEnd, stepStart, stepEnd))
}
