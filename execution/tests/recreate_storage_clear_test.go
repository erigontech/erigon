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

package executiontests

import (
	"context"
	"crypto/ecdsa"
	"fmt"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/jinzhu/copier"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

// TestRecreateStorageClearedAcrossBlocks reproduces eest
// test_recreate[recreate_on_separate_block_True] (valid_until Shanghai): a
// contract is created and given storage in block 1, self-destructed in block 2,
// then re-created at the same CREATE2 address in block 3. Pre-Cancun (no
// EIP-6780) the self-destruct fully removes the account, so the re-created
// contract must observe EMPTY storage — the block-1 slot must not survive the
// cross-block destruct+recreate.
func TestRecreateStorageClearedAcrossBlocks(t *testing.T) {
	// creator: CALLDATACOPY(0,0,CALLDATASIZE); CREATE2(0,0,CALLDATASIZE,0)
	creatorCode := common.FromHex("0x36600060003760003660006000f5")
	// deploy_code: if CALLVALUE==0 selfdestruct(0), else SSTORE(0, CALLVALUE)
	deployCode := common.FromHex("0x34600014600c5734600055005b6000ff")
	// initcode returning deploy_code
	initcode := common.FromHex("0x6010600c60003960106000f334600014600c5734600055005b6000ff")

	shanghaiConfig := new(chain.Config)
	require.NoError(t, copier.CopyWithOption(shanghaiConfig, chain.TestChainOsakaConfig, copier.Option{DeepCopy: true}))
	shanghaiConfig.CancunTime = nil
	shanghaiConfig.PragueTime = nil
	shanghaiConfig.OsakaTime = nil

	senderKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(senderKey.PublicKey)
	creatorAddr := common.HexToAddress("0x00000000000000000000000000000000c0dec0de")

	gspec := &types.Genesis{
		Config: shanghaiConfig,
		Alloc: types.GenesisAlloc{
			sender:      {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(19), nil)},
			creatorAddr: {Code: creatorCode, Balance: big.NewInt(0)},
		},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(senderKey))

	var salt [32]byte
	created := types.CreateAddress2(creatorAddr, salt, accounts.InternCodeHash(crypto.Keccak256Hash(initcode)))

	signer := types.LatestSignerForChainID(shanghaiConfig.ChainID)
	gasPrice := uint256.NewInt(10_000_000_000)
	mkTx := func(nonce uint64, to common.Address, value uint64, data []byte) types.Transaction {
		txn, err := types.SignTx(types.NewTransaction(nonce, to, uint256.NewInt(value), 200_000, gasPrice, data), *signer, senderKey)
		require.NoError(t, err)
		return txn
	}

	chainPack, err := blockgen.GenerateChain(m.ChainConfig, m.Genesis, m.Engine, m.DB, 3, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		switch i {
		case 0: // create + set storage[0]=1
			b.AddTx(mkTx(b.TxNonce(sender), creatorAddr, 0, initcode))
			b.AddTx(mkTx(b.TxNonce(sender), created, 1, nil))
		case 1: // self-destruct + send funds (revive balance-only)
			b.AddTx(mkTx(b.TxNonce(sender), created, 0, nil))
			b.AddTx(mkTx(b.TxNonce(sender), created, 1, nil))
		case 2: // recreate at the same address
			b.AddTx(mkTx(b.TxNonce(sender), creatorAddr, 0, initcode))
		}
	})
	require.NoError(t, err)

	for blk := range 3 {
		require.NoErrorf(t, m.InsertChain(chainPack.Slice(blk, blk+1)), "insert block %d", blk+1)
	}

	require.NoError(t, m.DB.ViewTemporal(context.Background(), func(tx kv.TemporalTx) error {
		st := state.New(m.NewStateReader(tx))
		defer st.Close()
		addr := accounts.InternAddress(created)

		code, err := st.GetCode(addr)
		require.NoError(t, err)
		require.Equal(t, deployCode, code, "recreated contract must carry deploy_code")

		nonce, err := st.GetNonce(addr)
		require.NoError(t, err)
		require.Equal(t, uint64(1), nonce, "recreated contract nonce")

		bal, err := st.GetBalance(addr)
		require.NoError(t, err)
		require.Equal(t, uint64(1), bal.Uint64(), "recreated contract balance")

		slot0, err := st.GetState(addr, accounts.InternKey(common.Hash{}))
		require.NoError(t, err)
		require.True(t, slot0.IsZero(), "storage slot 0 must be cleared on recreate, got %s", slot0.String())
		return nil
	}))
}

// The victim self-destructs to the caller on empty calldata, returns
// SLOAD(word0) on 32 bytes of calldata and stores word1 at word0 otherwise.
const storageVictimCode = "3615601d57366020146013576020355f3555005b5f35545f5260205ff35b33ff"

func buildStorageRewriteChain(t *testing.T, alloc types.GenesisAlloc, blocks [][]revivalCall) (*types.Genesis, *ecdsa.PrivateKey, *blockgen.ChainPack) {
	t.Helper()
	config := chain.TestChainOsakaConfig.Copy()
	config.CancunTime, config.PragueTime, config.OsakaTime = nil, nil, nil
	keys := revivalKeys(t, alloc, 6)
	gspec := &types.Genesis{Config: config, GasLimit: 30_000_000, Alloc: alloc}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(keys[0]))
	signer := types.LatestSignerForChainID(config.ChainID)
	chainPack, err := m.GenerateChain(len(blocks), func(i int, b *blockgen.BlockGen) {
		for j, call := range blocks[i] {
			sender := crypto.PubkeyToAddress(keys[j].PublicKey)
			txn := types.NewTransaction(b.TxNonce(sender), call.to, uint256.NewInt(call.value), 1_000_000, uint256.NewInt(100_000_000_000), call.data)
			signed, err := types.SignTx(txn, *signer, keys[j])
			require.NoError(t, err)
			b.AddTx(signed)
		}
	})
	require.NoError(t, err)
	return gspec, keys[0], chainPack
}

// A contract destroyed and re-created at its CREATE2 address may get a slot
// rewritten with its pre-destruct value. The destruct wiped the slot, so the
// rewrite is a real change. The parallel import is repeated, because how the
// executor handles the rewrite depends on the order of the transaction runs.
func TestParallelStorageRewriteAfterDestroyAndRecreate(t *testing.T) {
	victimCode := common.FromHex(storageVictimCode)
	initCode := program.New().Sstore(0, 7).ReturnViaCodeCopy(victimCode).Bytes()
	factory := common.HexToAddress("0xfac1")
	factoryCode := program.New().Create2(initCode, 0).Op(vm.STOP).Bytes()
	victim := types.CreateAddress2(factory, [32]byte{}, accounts.InternCodeHash(crypto.Keccak256Hash(initCode)))
	reader := common.HexToAddress("0xbbbb")
	readerCode := program.New().
		Push(0x32).Push(0x200).Op(vm.MSTORE).
		StaticCall(nil, victim, 0x200, 32, 0x300, 32).Op(vm.POP).
		Push(0x300).Op(vm.MLOAD).Push(0).Op(vm.SSTORE).
		Op(vm.STOP).Bytes()

	create := revivalCall{to: factory}
	write := revivalCall{to: victim, data: common.FromHex(fmt.Sprintf("%064x%064x", 0x32, 0x593d))}
	destroy := revivalCall{to: victim}
	read := revivalCall{to: reader}

	for _, tc := range []struct {
		name      string
		committed bool
		readAfter bool
		blocks    [][]revivalCall
	}{
		{"committed", true, false, [][]revivalCall{{destroy, create, write}}},
		{"committed, read after", true, true, [][]revivalCall{{write, destroy, create, write, read}}},
		{"created in block", false, false, [][]revivalCall{{create, write, destroy, create, write}}},
		{"created in block, read after", false, true, [][]revivalCall{{create, write, destroy, create, write, read}}},
		{"created in previous block", false, false, [][]revivalCall{{create, write}, {destroy, create, write}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			alloc := types.GenesisAlloc{
				factory: {Nonce: 1, Code: factoryCode},
				reader:  {Nonce: 1, Code: readerCode},
			}
			if tc.committed {
				alloc[victim] = types.GenesisAccount{Nonce: 1, Code: victimCode, Storage: map[common.Hash]common.Hash{
					common.BigToHash(big.NewInt(0)):    common.BigToHash(big.NewInt(7)),
					common.BigToHash(big.NewInt(0x32)): common.BigToHash(big.NewInt(0x593d)),
				}}
			}
			gspec, key, chainPack := buildStorageRewriteChain(t, alloc, tc.blocks)

			check := func(t *testing.T, st *state.TransactionState) {
				require.Equal(t, *uint256.NewInt(7), storageAt(t, st, victim, 0))
				require.Equal(t, *uint256.NewInt(0x593d), storageAt(t, st, victim, 0x32))
				if tc.readAfter {
					require.Equal(t, *uint256.NewInt(0x593d), storageAt(t, st, reader, 0))
				}
			}
			for range 25 {
				importInParallel(t, gspec, key, chainPack, check)
			}
		})
	}
}

// Recreating identical storage must replace its pending branch tombstone. The
// next block must still be able to read and update the persisted branch.
func TestRecreatedStorageBranchSurvivesNextBlock(t *testing.T) {
	initCode := program.New().Sstore(0, 7).Push(0).Push(0).Op(vm.LOG0).ReturnViaCodeCopy(common.FromHex(storageVictimCode)).Bytes()
	factory := common.HexToAddress("0xfac1")
	factoryCode := program.New().Create2(initCode, 0).Op(vm.STOP).Bytes()
	victim := types.CreateAddress2(factory, [32]byte{}, accounts.InternCodeHash(crypto.Keccak256Hash(initCode)))

	create := revivalCall{to: factory}
	write := revivalCall{to: victim, data: common.FromHex(fmt.Sprintf("%064x%064x", 0x32, 0x593d))}
	destroy := revivalCall{to: victim}
	touch := revivalCall{to: victim, data: common.FromHex(fmt.Sprintf("%064x%064x", 0x32, 0x1234))}
	blocks := [][]revivalCall{{create, write}, {destroy, create, write}, {touch}}
	alloc := types.GenesisAlloc{factory: {Nonce: 1, Code: factoryCode}}
	gspec, key, chainPack := buildStorageRewriteChain(t, alloc, blocks)

	// The factory transaction can succeed even when CREATE2 returns zero.
	for _, receipt := range []*types.Receipt{chainPack.Receipts[0][0], chainPack.Receipts[1][1]} {
		require.Len(t, receipt.Logs, 1, "the child constructor must run on both deployments")
		require.Equal(t, victim, receipt.Logs[0].Address)
	}

	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))
	for blk := range len(blocks) {
		require.NoErrorf(t, m.InsertChain(chainPack.Slice(blk, blk+1)), "insert block %d", blk+1)
	}
	require.NoError(t, m.DB.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
		st := state.New(m.NewStateReader(tx))
		defer st.Close()
		require.Equal(t, *uint256.NewInt(7), storageAt(t, st, victim, 0))
		require.Equal(t, *uint256.NewInt(0x1234), storageAt(t, st, victim, 0x32))
		return nil
	}))
}
