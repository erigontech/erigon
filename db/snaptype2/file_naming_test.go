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

package snaptype2

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
)

// A sub-1000 range is also non-aligned, so From and To alone cannot
// say whether a file was named under the literal %09d scheme or the
// raw-block v4 %07d one. These pin both directions, because the
// transactions index builder finds bodies.seg through As(Bodies)
// while retire wrote that file through Bodies.FileInfo.
func TestFileInfoAsMatchesSiblingOnDisk(t *testing.T) {
	for _, tc := range []struct{ from, to uint64 }{
		{0, 10},
		{0, 500},
		{1_000, 1_010},
		{0, 1_000},
		{2_000, 3_000},
	} {
		t.Run(fmt.Sprintf("%d-%d", tc.from, tc.to), func(t *testing.T) {
			txs := Transactions.FileInfo("snapshots", false, tc.from, tc.to)
			bodies := Bodies.FileInfo("snapshots", false, tc.from, tc.to)
			require.Equal(t, bodies.Path, txs.As(Bodies).Path)
		})
	}
}

func TestFileInfoAsPreservesV4Naming(t *testing.T) {
	name := snaptype.SegmentFileNameV4(version.V1_1, false, 3_491_000, 3_491_691, Enums.Transactions)
	info, _, ok := snaptype.ParseFileName("snapshots", name)
	require.True(t, ok)
	require.Equal(t, "v1.1-3491000-3491691-bodies.seg", info.As(Bodies).Name())
}
