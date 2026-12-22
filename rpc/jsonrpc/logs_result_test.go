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

package jsonrpc

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

func TestHeadBlockLogsFilterMatchesFullScan(t *testing.T) {
	a, b, c, absent := common.Address{1}, common.Address{2}, common.Address{3}, common.Address{9}
	t1, t2 := common.Hash{0x11}, common.Hash{0x22}
	var logs types.Logs
	for i, addr := range []common.Address{a, b, a, c, b, a, c, a} {
		topic := t1
		if i%2 == 1 {
			topic = t2
		}
		logs = append(logs, &types.Log{Address: addr, Topics: []common.Hash{topic}, Index: hexutil.Uint(i)})
	}
	head, err := newHeadBlockLogs(common.Hash{0xaa}, 1, logs)
	require.NoError(t, err)

	cases := map[string]struct {
		addrs  []common.Address
		topics [][]common.Hash
	}{
		"no filter":              {},
		"topic only":             {topics: [][]common.Hash{{t2}}},
		"one address":            {addrs: []common.Address{a}},
		"one address and topic":  {addrs: []common.Address{a}, topics: [][]common.Hash{{t2}}},
		"addresses out of order": {addrs: []common.Address{c, a}},
		"duplicate addresses":    {addrs: []common.Address{b, a, b}},
		"absent address":         {addrs: []common.Address{absent}},
		"absent and present":     {addrs: []common.Address{absent, c}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := types.NewLogFilter(tc.addrs, tc.topics)
			want := logs.FilterWith(f, 0)
			got := head.filter(tc.addrs, f)
			require.Equal(t, want, got.Logs)
			require.Len(t, got.encoded, len(want))
			for i, l := range want {
				e, err := jsonstream.Marshal(types.Logs{l})
				require.NoError(t, err)
				require.Equal(t, e[1:len(e)-1], got.encoded[i])
			}
		})
	}
}

// TestHeadBlockLogsFilterNoAddressAllocs pins that a query without addresses allocates only its
// result, not block-size copies of the logs.
func TestHeadBlockLogsFilterNoAddressAllocs(t *testing.T) {
	logs := make(types.Logs, 1000)
	for i := range logs {
		logs[i] = &types.Log{Address: common.Address{byte(i)}, Topics: []common.Hash{{byte(i % 2)}}, Index: hexutil.Uint(i)}
	}
	head, err := newHeadBlockLogs(common.Hash{0xaa}, 1, logs)
	require.NoError(t, err)
	f := types.NewLogFilter(nil, [][]common.Hash{{{1}}})

	allocs := testing.AllocsPerRun(10, func() { head.filter(nil, f) })
	require.LessOrEqual(t, allocs, 2.0)
}

// TestHeadBlockLogsFilterDuplicateAddressesAllocs pins that a repeated address is looked up once:
// its positions are not appended and sorted once per copy.
func TestHeadBlockLogsFilterDuplicateAddressesAllocs(t *testing.T) {
	a, b := common.Address{1}, common.Address{2}
	logs := make(types.Logs, 1000)
	for i := range logs {
		addr := a
		if i%2 == 1 {
			addr = b
		}
		logs[i] = &types.Log{Address: addr, Index: hexutil.Uint(i)}
	}
	head, err := newHeadBlockLogs(common.Hash{0xaa}, 1, logs)
	require.NoError(t, err)
	addrs := make([]common.Address, 1000)
	for i := range addrs {
		addrs[i] = a
	}
	addrs[len(addrs)-1] = b
	f := types.NewLogFilter(addrs, nil)

	require.Len(t, head.filter(addrs, f).Logs, len(logs))
	allocs := testing.AllocsPerRun(10, func() { head.filter(addrs, f) })
	require.LessOrEqual(t, allocs, 7.0)
}
