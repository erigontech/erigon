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

package execmoduletester

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/shards"
)

type recordedStateChanges struct {
	shards.StateChangeConsumer
	subscribed atomic.Bool
	mu         sync.Mutex
	last       *remoteproto.StateChangeBatch
}

func (r *recordedStateChanges) HasStateChangeSubscribers() bool { return r.subscribed.Load() }

func (r *recordedStateChanges) SendStateChanges(ctx context.Context, sc *remoteproto.StateChangeBatch) {
	r.mu.Lock()
	r.last = proto.Clone(sc).(*remoteproto.StateChangeBatch)
	r.mu.Unlock()
	r.StateChangeConsumer.SendStateChanges(ctx, sc)
}

func TestStateChangesRecordedOnlyWhileSubscribed(t *testing.T) {
	rec := &recordedStateChanges{}
	m := New(t, WithChainConfig(chain.AllProtocolChanges), WithStateChangeConsumerWrap(func(c shards.StateChangeConsumer) shards.StateChangeConsumer {
		rec.StateChangeConsumer = c
		return rec
	}))
	signer := *types.LatestSignerForChainID(m.ChainConfig.ChainID)
	blocks, err := m.GenerateChain(4, func(i int, b *blockgen.BlockGen) {
		txn, err := types.SignTx(types.NewTransaction(b.TxNonce(m.Address), common.Address{0x01}, uint256.NewInt(1), 21_000, uint256.NewInt(m.Genesis.BaseFee().Uint64()*2), nil), signer, m.Key)
		require.NoError(t, err)
		b.AddTx(txn)
	})
	require.NoError(t, err)

	ctx := t.Context()
	for i, block := range blocks.Blocks {
		subscribed, viaNewPayload := i%2 == 1, i >= 2
		rec.subscribed.Store(subscribed)
		status, err := m.InsertBlocks(ctx, []*types.Block{block})
		require.NoError(t, err)
		require.Equal(t, execmodule.ExecutionStatusSuccess, status)
		if viaNewPayload {
			res, err := m.ValidateChain(ctx, block)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, res.ValidationStatus)
		}
		fcu, err := m.UpdateForkChoice(ctx, block.Header())
		require.NoError(t, err)
		require.Equal(t, execmodule.ExecutionStatusSuccess, fcu.Status)
		m.ExecModule.WaitIdle(ctx)

		rec.mu.Lock()
		batch := rec.last
		rec.mu.Unlock()
		require.NotNil(t, batch, "block %d", block.NumberU64())
		head := batch.ChangeBatch[len(batch.ChangeBatch)-1]
		require.Equal(t, block.NumberU64(), head.BlockHeight)
		if !subscribed {
			require.True(t, batch.StateChangesIncomplete, "block %d", block.NumberU64())
			require.Empty(t, head.Changes, "block %d", block.NumberU64())
			require.Empty(t, head.Txs, "block %d", block.NumberU64())
			continue
		}
		require.False(t, batch.StateChangesIncomplete, "block %d", block.NumberU64())
		var sender bool
		for _, change := range head.Changes {
			sender = sender || gointerfaces.ConvertH160toAddress(change.Address) == m.Address
		}
		require.True(t, sender, "block %d", block.NumberU64())
		require.Len(t, head.Txs, 1, "block %d", block.NumberU64())
	}
}
