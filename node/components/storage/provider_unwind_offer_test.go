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

package storage

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
)

// A file named for steps [from, to) carries txNums [from*stepSize, to*stepSize),
// so the upper step boundary is the first txNum the file does not carry. Reading
// it as inclusive claims a fetch would supply a txNum no offered file holds.
func TestOfferCoversHistoryOnTheStepBoundary(t *testing.T) {
	t.Parallel()
	const stepSize = 390_625
	offered := []string{
		"v2.1-accounts.409-410.v",
		"v2.0-accounts.409-410.kv",
		"v3.1-accounts.409-410.ef",
	}

	require.True(t, offerCoversHistory(offered, kv.AccountsDomain, 409*stepSize, stepSize),
		"the first txNum of the range is covered")
	require.True(t, offerCoversHistory(offered, kv.AccountsDomain, 410*stepSize-1, stepSize),
		"the last txNum of the range is covered")
	require.False(t, offerCoversHistory(offered, kv.AccountsDomain, 410*stepSize, stepSize),
		"the upper boundary belongs to the next file")
	require.False(t, offerCoversHistory(offered, kv.AccountsDomain, 409*stepSize-1, stepSize),
		"below the range is not covered")

	require.False(t, offerCoversHistory(offered, kv.StorageDomain, 409*stepSize, stepSize),
		"a history offer for one domain says nothing about another")
	require.False(t, offerCoversHistory(
		[]string{"v2.0-accounts.409-410.kv"}, kv.AccountsDomain, 409*stepSize, stepSize),
		"a values file is not a history file")
}
