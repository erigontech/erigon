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

package ethstats

import (
	"encoding/json"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/types"
)

func TestStatsURLUsesPlaintextOnlyWhenAskedTo(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		host string
		want string
	}{
		{"stats.example:3000", "wss://stats.example:3000/api"},
		{"wss://stats.example:3000", "wss://stats.example:3000/api"},
		{"ws://stats.example:3000", "ws://stats.example:3000/api"},
	} {
		require.Equal(t, tc.want, statsURL(tc.host), tc.host)
	}
}

func TestBlockStatsNumberIsJSONNumber(t *testing.T) {
	t.Parallel()
	block := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(21_000_000)}, nil)
	enc, err := json.Marshal((&Service{}).assembleBlockStats(block, nil))
	require.NoError(t, err)

	var got map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(enc, &got))
	require.Equal(t, "21000000", string(got["number"]))
}
