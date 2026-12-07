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
	"math/big"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

func TestStateChangesLateSubscriberGetsHeadThenChanges(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	m := New(t, WithKey(key), WithGenesisSpec(&types.Genesis{
		Config: chain.AllProtocolChanges,
		Alloc:  types.GenesisAlloc{crypto.PubkeyToAddress(key.PublicKey): {Balance: big.NewInt(1e18)}},
	}))
	signer := *types.LatestSignerForChainID(m.ChainConfig.ChainID)
	blocks, err := m.GenerateChain(2, func(i int, b *blockgen.BlockGen) {
		txn, err := types.SignTx(types.NewTransaction(b.TxNonce(m.Address), common.Address{0x01}, uint256.NewInt(1), 21_000, uint256.NewInt(m.Genesis.BaseFee().Uint64()*2), nil), signer, m.Key)
		require.NoError(t, err)
		b.AddTx(txn)
	})
	require.NoError(t, err)

	// The first block executes while nobody subscribes to state changes.
	wr := chainreader.NewChainReaderEth1(m.ChainConfig, m.ExecModule, time.Hour)
	require.NoError(t, wr.InsertBlocks(m.Ctx, blocks.Blocks[:1]))
	status, _, _, err := wr.UpdateForkChoice(m.Ctx, blocks.Blocks[0].Hash(), m.Genesis.Hash(), m.Genesis.Hash())
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, status)
	m.ExecModule.Drain()

	stream, err := m.stateChangesClient.StateChanges(t.Context(), &remoteproto.StateChangeRequest{WithStorage: true, WithTransactions: true})
	require.NoError(t, err)
	reset, err := stream.Recv()
	require.NoError(t, err)
	require.True(t, reset.StateChangesIncomplete, "a late subscriber must not trust its earlier state")
	require.Equal(t, uint64(1), reset.ChangeBatch[len(reset.ChangeBatch)-1].BlockHeight)

	require.NoError(t, m.InsertChain(blocks.Slice(1, 2)))
	for {
		batch, err := stream.Recv()
		require.NoError(t, err)
		head := batch.ChangeBatch[len(batch.ChangeBatch)-1]
		if head.BlockHeight < 2 {
			continue
		}
		require.False(t, batch.StateChangesIncomplete, "a subscribed block must carry its changes")
		var sender bool
		for _, change := range head.Changes {
			sender = sender || gointerfaces.ConvertH160toAddress(change.Address) == m.Address
		}
		require.True(t, sender, "the sender's account change must be announced")
		require.Len(t, head.Txs, 1)
		return
	}
}
