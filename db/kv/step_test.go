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

package kv

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Coordinates.firstTxNum, Coordinates.lastTxNum: the two edges of a step are a
// whole step apart, and a caller that reaches for one when it means the other
// is off by stepSize-1 rather than by one.
func TestAStepsTwoEdgesAreAWholeStepApart(t *testing.T) {
	t.Parallel()

	const stepSize = 1000

	require.Equal(t, uint64(0), Step(0).ToTxNum(stepSize))
	require.Equal(t, uint64(999), Step(0).LastTxNum(stepSize))
	require.Equal(t, uint64(402_000), Step(402).ToTxNum(stepSize))
	require.Equal(t, uint64(402_999), Step(402).LastTxNum(stepSize))
}

// Coordinates.lastTxNum_is_before_next_first: a step's last txNum is the one
// below the next step's first, so the two spellings of a boundary never name
// the same txNum and never leave one unaccounted for.
func TestAStepEndsOneBelowTheNextStepsStart(t *testing.T) {
	t.Parallel()

	const stepSize = 1000

	for _, s := range []Step{0, 1, 402, 4096} {
		require.Equal(t, s.LastTxNum(stepSize)+1, (s + 1).ToTxNum(stepSize),
			"step %d must end immediately below step %d", s, s+1)
	}
}

// Coordinates.step_contains_its_txNums: every txNum of a step lies within the
// step's own window, which is what makes a step a partition rather than an
// approximation.
func TestAStepsWindowHoldsEveryTxNumOfThatStep(t *testing.T) {
	t.Parallel()

	const stepSize = 8

	for tx := range 4 * stepSize {
		txNum := uint64(tx)
		s := Step(txNum / stepSize)
		require.LessOrEqual(t, s.ToTxNum(stepSize), txNum)
		require.LessOrEqual(t, txNum, s.LastTxNum(stepSize))
	}
}
