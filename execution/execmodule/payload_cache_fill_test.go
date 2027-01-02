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
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/cache"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

func TestValidateChainCachesSlotsThatTheBlockOnlyReads(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender, reader := crypto.PubkeyToAddress(key.PublicKey), common.HexToAddress("0x1234")
	slot := common.Hash{31: 7} // absent: the genesis commit puts its own slots into the cache
	genesis := &types.Genesis{
		Config: chain.TestChainOsakaConfig,
		Alloc: types.GenesisAlloc{
			sender: {Balance: big.NewInt(common.Ether)},
			reader: {Code: program.New().Push(7).Op(vm.SLOAD, vm.POP).Bytes()},
		},
	}
	newModule := func() *execmoduletester.ExecModuleTester {
		return execmoduletester.New(t, execmoduletester.WithKey(key), execmoduletester.WithGenesisSpec(genesis))
	}
	generator := newModule() // block building reads the slot too, so it needs a cache of its own
	pack, err := generator.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		tx, err := types.SignTx(types.NewTransaction(0, reader, uint256.NewInt(0), 100_000, uint256.NewInt(common.GWei*10), nil),
			*types.LatestSignerForChainID(generator.ChainConfig.ChainID), key)
		require.NoError(t, err)
		b.AddTx(tx)
	})
	require.NoError(t, err)

	m := newModule()
	stateCache := m.StateCache.CodeByHash().(*cache.StateCache)
	storageKey := slices.Concat(reader[:], slot[:])
	_, ok := stateCache.View(nil).Get(kv.StorageDomain, storageKey)
	require.False(t, ok)

	_, err = m.InsertBlocks(t.Context(), pack.Blocks)
	require.NoError(t, err)
	requireValid(t, m, pack.TopBlock)

	got, ok := stateCache.View(nil).Get(kv.StorageDomain, storageKey)
	require.True(t, ok, "the next block that reads the slot must not go to the files")
	require.Empty(t, got)
}
