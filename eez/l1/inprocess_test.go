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

package l1_test

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/l1test"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
)

// TestInProcess is T-L1-1 for the node of a chain in this process: it reads
// the blocks and their state in place, where its eth service, which serves no
// block here, would fail them, and has that service answer for the latest
// state and the pool as a node's JSON-RPC does.
func TestInProcess(t *testing.T) {
	m, model := l1test.ErigonL1(t)
	p := &posting{baseFee: (*hexutil.Big)(big.NewInt(1_000_000_007))}
	server := rpc.NewServer(50, false, false, true, log.New(), 100)
	t.Cleanup(server.Stop)
	require.NoError(t, server.RegisterName("eth", p))
	local := l1.NewLocal(m.DB, m.BlockReader, m.ReceiptsReader, m.Engine, m.ChainConfig, m.Notifications.Events)
	n := l1.NewInProcess(t.Context(), local, server, log.New())
	l1test.Conformance(t, n, model, l1test.SampleFilters)
	head, err := n.Head(t.Context())
	require.NoError(t, err)
	require.NoError(t, n.ViewState(t.Context(), head.Hash, func(h *types.Header, _ state.StateReader) error {
		require.Equal(t, head.Hash, h.Hash())
		return nil
	}))
	postsThrough(t, n, p)
	n.Close()
	_, err = n.BaseFee(t.Context())
	require.Error(t, err)
	_, err = n.Head(t.Context())
	require.NoError(t, err, "the chain runs on")
}
