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

package stagedsync

import (
	"context"
	"fmt"
	"math/rand"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type intraBlockFold struct {
	root   []byte
	undo   map[string][]byte
	latest map[string][]byte
}

// foldWindowBlock folds one block that owns its changeset, with mid-block folds at each power of two >= checkpointTxs txs (0 = none).
func foldWindowBlock(t *testing.T, checkpointTxs int) intraBlockFold {
	t.Helper()
	defer func(n int) { commitmentIntraBlockTxs = n }(commitmentIntraBlockTxs)
	commitmentIntraBlockTxs = checkpointTxs

	ctx := context.Background()
	db, tx, doms := setupStepTest(t)
	out := make(chan commitmentResult, 64)
	cc, err := newCommitmentCalculator(ctx, ctx, doms, db, &chain.Config{}, "test", log.New(), false, 1, make(chan applyResult, 64), nil, out, state.NewLayeredDomainReader(doms, nil, nil), nil)
	require.NoError(t, err)
	defer cc.Stop()

	rnd := rand.New(rand.NewSource(11))
	addrs := make([]accounts.Address, 10)
	for i := range addrs {
		var a common.Address
		rnd.Read(a[:])
		addrs[i] = accounts.InternAddress(a)
	}
	slots := make([]accounts.StorageKey, 6)
	for i := range slots {
		var k common.Hash
		rnd.Read(k[:])
		slots[i] = accounts.InternKey(k)
	}

	var res intraBlockFold
	txNum := uint64(0)
	for block := uint64(1); block <= 2; block++ {
		hash := common.Hash{byte(block)}
		cs := &changeset.StateChangeSet{}
		doms.SavePastChangesetAccumulator(hash, block, cs)
		doms.SetChangesetAccumulator(cs)
		vm := newRawViewVM(txNum + 1)
		for i := range 6 {
			txNum++
			ver := state.Version{TxIndex: i}
			ws := newWS()
			for range 3 {
				addr, balance := addrs[rnd.Intn(len(addrs))], uint64(rnd.Intn(1000)+1)
				acc := accounts.Account{Nonce: txNum, Balance: *uint256.NewInt(balance), CodeHash: accounts.EmptyCodeHash}
				av := addr.Value()
				require.NoError(t, doms.DomainPut(kv.AccountsDomain, tx, av[:], accounts.SerialiseV3(&acc), txNum, nil))
				ws.nonce(addr, ver, txNum).bal(addr, ver, *uint256.NewInt(balance)).codeHash(addr, ver, accounts.EmptyCodeHash)
				slot, value := slots[rnd.Intn(len(slots))], uint256.NewInt(uint64(rnd.Intn(3)))
				sv := slot.Value()
				require.NoError(t, doms.DomainPut(kv.StorageDomain, tx, append(av[:], sv[:]...), value.Bytes(), txNum, nil))
				ws.stor(addr, slot, ver, *value)
			}
			cc.handleMessage(ctx, recordTx(vm, block, hash, txNum, &chain.Rules{}, ws.build()))
		}
		cc.handleMessage(ctx, newTestBlockResult(block, hash, txNum, false))
		r := <-out // the test block's state root is zero, so the fold publishes its root as a mismatch
		require.ErrorIs(t, r.err, ErrWrongTrieRoot)
		res.root = r.rootHash
		require.NoError(t, doms.FlushPendingUpdates(tx))
		if block == 1 {
			continue
		}
		res.undo, res.latest = map[string][]byte{}, map[string][]byte{}
		for _, d := range cs.Diffs[kv.CommitmentDomain].GetDiffSet() {
			res.undo[d.Key] = d.Value
			v, _, err := doms.GetLatest(kv.CommitmentDomain, tx, []byte(d.Key))
			require.NoError(t, err)
			res.latest[d.Key] = v
		}
	}
	return res
}

func TestIntraBlockFoldMatchesBlockEndFold(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(true))
	want := foldWindowBlock(t, 0)
	require.NotEmpty(t, want.undo)
	for _, n := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("from%dtxs", n), func(t *testing.T) {
			got := foldWindowBlock(t, n)
			require.Equal(t, want.root, got.root)
			for key, prev := range want.undo {
				require.Contains(t, got.undo, key)
				require.Equal(t, prev, got.undo[key], "previous value of %x", key)
				require.Equal(t, want.latest[key], got.latest[key], "latest value of %x", key)
			}
			for key, prev := range got.undo {
				if _, ok := want.undo[key]; !ok {
					require.Empty(t, prev, "a node only a mid-block fold wrote must be absent before the block: %x", key)
					require.Empty(t, got.latest[key], "and absent after it: %x", key)
				}
			}
		})
	}
}
