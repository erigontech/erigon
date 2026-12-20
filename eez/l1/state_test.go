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
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/l1test"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

// view is what a state reader reports of a few accounts at one block.
type view struct {
	header   *types.Header
	accounts map[common.Address]*accounts.Account
	code     map[common.Address][]byte
	size     map[common.Address]int
	slot0    uint256.Int
	stored   bool
	slot1    uint256.Int
	stored1  bool
	has      map[common.Address]bool
}

func read(t *testing.T, s l1.States, hash common.Hash, addrs []common.Address) view {
	t.Helper()
	v := view{accounts: map[common.Address]*accounts.Account{}, code: map[common.Address][]byte{}, size: map[common.Address]int{}, has: map[common.Address]bool{}}
	require.NoError(t, s.ViewState(t.Context(), hash, func(h *types.Header, st state.StateReader) error {
		v.header = h
		for _, a := range addrs {
			acc, err := st.ReadAccountData(accounts.InternAddress(a))
			require.NoError(t, err)
			if acc != nil {
				// The roots of storage tries are no state a simulation reads.
				acc.Root = common.Hash{}
			}
			v.accounts[a] = acc
			code, err := st.ReadAccountCode(accounts.InternAddress(a))
			require.NoError(t, err)
			v.code[a] = code
			size, err := st.ReadAccountCodeSize(accounts.InternAddress(a))
			require.NoError(t, err)
			v.size[a] = size
			has, err := st.HasAccount(a)
			require.NoError(t, err)
			v.has[a] = has
		}
		var err error
		v.slot0, v.stored, err = st.ReadAccountStorage(accounts.InternAddress(l1test.Registry), accounts.InternKey(common.Hash{}))
		if err != nil {
			return err
		}
		v.slot1, v.stored1, err = st.ReadAccountStorage(accounts.InternAddress(l1test.Registry), accounts.InternKey(common.Hash{31: 1}))
		return err
	}))
	return v
}

// TestStatesAgree: a node's JSON-RPC serves the state its database holds.
func TestStatesAgree(t *testing.T) {
	m, model := l1test.ErigonL1(t)
	ctx := t.Context()
	head, err := model.Head(ctx)
	require.NoError(t, err)
	key, err := crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	addrs := []common.Address{sender, l1test.Registry, l1test.EmitterA, common.HexToAddress("0xdead")}
	native := l1.NewNative(m.DB, m.BlockReader, m.ReceiptsReader, m.Engine, m.ChainConfig)
	rpc := erigonRPC(t, m)
	for _, number := range []uint64{head.Number, 2} {
		h, err := model.HeaderByNumber(ctx, number)
		require.NoError(t, err)
		want := read(t, native, h.Hash, addrs)
		got := read(t, rpc, h.Hash, addrs)
		require.Equal(t, h.Hash, want.header.Hash())
		require.Equal(t, want.header.Hash(), got.header.Hash())
		for _, a := range addrs {
			require.Equal(t, describe(want.accounts[a]), describe(got.accounts[a]), "block %d account %x", number, a)
			require.Equal(t, want.code[a], got.code[a], "block %d code of %x", number, a)
			require.Equal(t, want.size[a], got.size[a], "block %d code size of %x", number, a)
			require.Equal(t, want.has[a], got.has[a], "block %d existence of %x", number, a)
		}
		require.Equal(t, want.slot0, got.slot0, "block %d", number)
		require.Equal(t, want.stored, got.stored, "block %d", number)
		require.Equal(t, want.slot1, got.slot1, "block %d", number)
		require.Equal(t, want.stored1, got.stored1, "block %d", number)
		require.False(t, got.stored1, "slot 1 is unset")
		require.NotNil(t, got.accounts[sender])
		require.NotZero(t, got.accounts[sender].Nonce)
		require.NotEmpty(t, got.code[l1test.Registry])
		require.True(t, got.stored, "the registry's root is stored")
		require.Nil(t, got.accounts[common.HexToAddress("0xdead")])
	}
	err = rpc.ViewState(ctx, common.Hash{0xbe, 0xef}, func(*types.Header, state.StateReader) error { return nil })
	require.ErrorIs(t, err, l1.ErrNotFound)
}

// TestNoncesAgree: both nodes read the nonces of more accounts than one batch
// takes, those of absent accounts as zero, and none at a block they lack.
func TestNoncesAgree(t *testing.T) {
	m, model := l1test.ErigonL1(t)
	head, err := model.Head(t.Context())
	require.NoError(t, err)
	key, err := crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	require.NoError(t, err)
	addrs := make([]common.Address, 100, 101)
	for i := range addrs {
		addrs[i] = common.Address{0xde, byte(i)}
	}
	sender := crypto.PubkeyToAddress(key.PublicKey)
	addrs = append(addrs, sender)
	for name, s := range map[string]l1.States{"native": l1.NewNative(m.DB, m.BlockReader, m.ReceiptsReader, m.Engine, m.ChainConfig), "rpc": erigonRPC(t, m)} {
		nonces, err := s.Nonces(t.Context(), head.Hash, addrs)
		require.NoError(t, err, name)
		require.Len(t, nonces, len(addrs), name)
		require.NotZero(t, nonces[sender], name)
		require.Equal(t, read(t, s, head.Hash, addrs[100:]).accounts[sender].Nonce, nonces[sender], name)
		nonces, err = s.Nonces(t.Context(), common.Hash{0xbe, 0xef}, addrs)
		require.ErrorIs(t, err, l1.ErrNotFound, name)
		require.Nil(t, nonces, name)
	}
}

// counts serves the nonce 7 of every account but unread.
type counts struct{ unread common.Address }

func (c counts) GetTransactionCount(_ context.Context, addr common.Address, _ rpc.BlockNumberOrHash) (*hexutil.Uint64, error) {
	if addr == c.unread {
		return nil, errors.New("over the rate limit")
	}
	n := hexutil.Uint64(7)
	return &n, nil
}

// TestRPCNoncesWithoutTheUnread: one nonce a node does not read leaves the
// others, and an error.
func TestRPCNoncesWithoutTheUnread(t *testing.T) {
	a, b := common.Address{1}, common.Address{2}
	r := serveRPC(t, counts{unread: b})
	nonces, err := r.Nonces(t.Context(), common.Hash{1}, []common.Address{a, b})
	require.ErrorContains(t, err, "over the rate limit")
	require.Equal(t, map[common.Address]uint64{a: 7}, nonces)
	nonces, err = r.Nonces(t.Context(), common.Hash{1}, []common.Address{b})
	require.Error(t, err)
	require.Nil(t, nonces)
}

// TestRPCNoncesInBatches: more nonces than a node takes in one batch.
func TestRPCNoncesInBatches(t *testing.T) {
	addrs := make([]common.Address, 201)
	for i := range addrs {
		addrs[i] = common.Address{1, byte(i)}
	}
	nonces, err := serveRPC(t, counts{}).Nonces(t.Context(), common.Hash{1}, addrs)
	require.NoError(t, err)
	require.Len(t, nonces, len(addrs))
}

// TestRPCNoncesOfTheBatchesRead: a batch that fails as a whole leaves the
// nonces of those before it, and an error counting the rest.
func TestRPCNoncesOfTheBatchesRead(t *testing.T) {
	server := rpc.NewServer(50, false, false, true, log.New(), 100)
	server.SetBatchLimit(100)
	require.NoError(t, server.RegisterName("eth", counts{}))
	t.Cleanup(server.Stop)
	var posts atomic.Int32
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if posts.Add(1) > 1 {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		server.ServeHTTP(w, r)
	}))
	t.Cleanup(httpServer.Close)
	r, err := l1.DialRPC(t.Context(), httpServer.URL, log.New())
	require.NoError(t, err)
	t.Cleanup(r.Close)
	addrs := make([]common.Address, 250)
	for i := range addrs {
		addrs[i] = common.Address{1, byte(i)}
	}
	nonces, err := r.Nonces(t.Context(), common.Hash{1}, addrs)
	require.ErrorContains(t, err, "150 nonces")
	require.Len(t, nonces, 100)
	for _, addr := range addrs[:100] {
		require.Equal(t, uint64(7), nonces[addr])
	}
	require.Equal(t, int32(2), posts.Load())
	nonces, err = r.Nonces(t.Context(), common.Hash{1}, addrs)
	require.ErrorContains(t, err, "250 nonces")
	require.Nil(t, nonces)
}

func describe(a *accounts.Account) string {
	if a == nil {
		return "none"
	}
	return fmt.Sprintf("nonce %d balance %s code %x incarnation %d", a.Nonce, &a.Balance, a.CodeHash.Value(), a.Incarnation)
}

// forger serves a header that is not the one of the block asked for.
type forger struct{}

func (forger) GetBlockByHash(_ context.Context, hash common.Hash, full bool) (*types.Header, error) {
	return &types.Header{Number: *uint256.NewInt(7), Extra: []byte{}}, nil
}

func TestRPCStateRefusesAForgedHeader(t *testing.T) {
	err := serveRPC(t, forger{}).ViewState(t.Context(), common.Hash{1}, func(*types.Header, state.StateReader) error {
		t.Fatal("read a forged header")
		return nil
	})
	require.ErrorIs(t, err, l1.ErrInconsistent)
}
