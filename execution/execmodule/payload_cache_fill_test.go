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

package execmodule_test

import (
	"math/big"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/cache"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
	"github.com/erigontech/erigon/node/ethconfig"
)

func TestValidateChainCachesSlotsThatTheBlockOnlyReads(t *testing.T) {
	testValidateChainSlotCache(t, 100_000, false)
}

func TestValidateChainRunsHeavyTransactionsAhead(t *testing.T) {
	testValidateChainSlotCache(t, 4_000_000, true)
}

func testValidateChainSlotCache(t *testing.T, gas uint64, wantWarm bool) {
	t.Helper()
	oldWait := dbg.ReadAheadWait
	dbg.ReadAheadWait = true
	defer func() { dbg.ReadAheadWait = oldWait }()

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender, reader := crypto.PubkeyToAddress(key.PublicKey), common.HexToAddress("0x1234")
	slot := common.Hash{31: 7} // absent: the genesis commit puts its own slots into the cache
	genesis := &types.Genesis{
		Config:   chain.TestChainOsakaConfig,
		GasLimit: 10_000_000,
		Alloc: types.GenesisAlloc{
			sender: {Balance: big.NewInt(common.Ether)},
			reader: {Code: program.New().Push(7).Op(vm.SLOAD, vm.POP).Bytes()},
		},
	}
	opts := []execmoduletester.Option{execmoduletester.WithKey(key), execmoduletester.WithGenesisSpec(genesis)}
	generator := execmoduletester.New(t, opts...) // block building reads the slot too, so it needs a cache of its own
	pack, err := generator.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		signer := types.LatestSignerForChainID(generator.ChainConfig.ChainID)
		price := uint256.NewInt(common.GWei * 10)
		transfer, err := types.SignTx(types.NewTransaction(0, common.HexToAddress("0x5678"), uint256.NewInt(7), gas, price, nil), *signer, key)
		require.NoError(t, err)
		b.AddTx(transfer)
		tx, err := types.SignTx(types.NewTransaction(1, reader, uint256.NewInt(0), gas, price, nil), *signer, key)
		require.NoError(t, err)
		b.AddTx(tx)
	})
	require.NoError(t, err)

	storageKey := slices.Concat(reader[:], slot[:])
	var stateCache *cache.StateCache
	var warm atomic.Bool
	opts = append(opts, execmoduletester.WithExecutionPathReporter(func(ethconfig.BlockExecutionPath) {
		_, ok := stateCache.View(nil).Get(kv.StorageDomain, storageKey)
		warm.Store(ok)
	}))
	m := execmoduletester.New(t, opts...)
	stateCache = m.StateCache.CodeByHash().(*cache.StateCache)
	_, ok := stateCache.View(nil).Get(kv.StorageDomain, storageKey)
	require.False(t, ok)

	_, err = m.InsertBlocks(t.Context(), pack.Blocks)
	require.NoError(t, err)
	requireValid(t, m, pack.TopBlock)
	require.Equal(t, wantWarm, warm.Load(), "slot 7 before the block executes")

	got, ok := stateCache.View(nil).Get(kv.StorageDomain, storageKey)
	require.True(t, ok, "the next block that reads the slot must not go to the files")
	require.Empty(t, got)
}
