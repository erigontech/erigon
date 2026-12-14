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

package sequencer_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/deriver/derivertest"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/execution/types"
)

// TestProposer: a composer process's block takes the pool's transactions
// EEZ lets in, none the composer holds, at the ticket's timestamp and to its
// fee recipient, the chain's fee collector by default, and leaves the head
// where it was.
func TestProposer(t *testing.T) {
	h := newHarness(t)
	ctx := t.Context()
	cc := derivertest.Config()
	kept, held := signedTransfer(t, derivertest.UserKey, 0, 0), signedTransfer(t, otherKey, 0, 0)
	pool := &queue{txs: []types.Transaction{kept, held}}
	recipient := common.HexToAddress("0xfee")
	propose := func(r common.Address) *types.Block {
		t.Helper()
		p, err := sequencer.NewProposer(cc, sequencer.ProposerConfig{
			FeeRecipient: r, DABudget: sequencer.DABudget(devnet().K(), sequencer.MaxBatchGas),
			Held: func(hash common.Hash) bool { return hash == held.Hash() },
		}, h.follower, pool, log.New())
		require.NoError(t, err)
		b, err := p.Propose(ctx, h.genesis, h.genesis.Time+7)
		require.NoError(t, err)
		return b
	}
	b := propose(recipient)
	require.Equal(t, []common.Hash{kept.Hash()}, hashes(b.Transactions()))
	require.Equal(t, h.genesis.Hash(), b.ParentHash())
	require.Equal(t, uint64(1), b.NumberU64())
	require.Equal(t, h.genesis.Time+7, b.Time())
	require.Equal(t, recipient, b.Coinbase())
	require.Equal(t, cc.L2.(*config.L2Config).BlockGasLimit, b.GasLimit())
	require.Empty(t, b.Extra())
	head, err := h.chain.Head(ctx)
	require.NoError(t, err)
	require.Equal(t, h.genesis.Hash(), head.Hash(), "not committed")

	require.Equal(t, *cc.FeeCollector, propose(common.Address{}).Coinbase())

	p, err := sequencer.NewProposer(cc, sequencer.ProposerConfig{FeeRecipient: recipient}, h.follower, pool, log.New())
	require.NoError(t, err)
	l2 := cc.L2.(*config.L2Config)
	require.Equal(t, deriver.HeaderInputs{Number: 1, ParentHash: h.genesis.Hash(), Time: h.genesis.Time + l2.BlockInterval, Coinbase: recipient, Extra: []byte{}, GasLimit: l2.BlockGasLimit},
		p.Inputs(h.genesis), "the chain's next block")
}
