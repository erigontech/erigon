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
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
)

// The pool handles a block's notification before the block's state commits, so its
// state reads must already see the announced head.
func TestTxPoolSeesAnnouncedHeadBeforeCommit(t *testing.T) {
	var (
		m       *ExecModuleTester
		armed   atomic.Bool
		checked = make(chan error, 1)
	)
	observer := func(ctx context.Context, point execmodule.StateTransitionPoint) {
		if point != execmodule.StateTransitionCommitReady || !armed.CompareAndSwap(true, false) {
			return
		}
		checked <- func() error {
			deadline := time.Now().Add(10 * time.Second)
			for {
				if pending, _, queued := m.TxPool.CountContent(); pending == 1 && queued == 0 {
					break
				}
				if time.Now().After(deadline) {
					return errors.New("the pool did not see the announced sender nonce")
				}
				time.Sleep(time.Millisecond)
			}
			return m.DB.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
				enc, _, err := tx.GetLatest(kv.AccountsDomain, m.Address[:], kv.GetLatestOptions{})
				if err != nil {
					return err
				}
				var account accounts.Account
				if err := accounts.DeserialiseV3(&account, enc); err != nil {
					return err
				}
				if account.Nonce != 0 {
					return errors.New("the block committed before the pool read its state")
				}
				return nil
			})
		}()
	}
	m = New(t, WithChainConfig(chain.TestChainOsakaConfig), WithTxPool(), WithStateTransitionObserver(observer))
	signer := *types.LatestSignerForChainID(m.ChainConfig.ChainID)
	gasPrice := uint256.NewInt(m.Genesis.BaseFee().Uint64() * 2)
	transfer := func(nonce uint64) types.Transaction {
		return types.MustSignNewTx(m.Key, signer, types.NewTransaction(nonce, common.Address{0xaa}, uint256.NewInt(1), 21_000, gasPrice, nil))
	}
	blocks, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) { b.AddTx(transfer(0)) })
	require.NoError(t, err)

	var encoded bytes.Buffer
	require.NoError(t, transfer(1).MarshalBinary(&encoded))
	added, err := m.TxPoolGrpcServer.Add(t.Context(), &txpoolproto.AddRequest{RlpTxs: [][]byte{encoded.Bytes()}})
	require.NoError(t, err)
	require.Equal(t, []string{"success"}, added.Errors)
	_, _, queued := m.TxPool.CountContent()
	require.Equal(t, 1, queued, "nonce 1 waits for the block that uses nonce 0")

	armed.Store(true)
	require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), blocks.Blocks))
	select {
	case err := <-checked:
		require.NoError(t, err)
	default:
		t.Fatal("the forkchoice update did not reach its commit")
	}
}
