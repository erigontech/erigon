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
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonrpc"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

func newAccountDeletionTester(t *testing.T) (*ExecModuleTester, func(types.Transaction) types.Transaction, *uint256.Int) {
	t.Helper()
	cfg := *chain.AllProtocolChanges
	// Before Cancun, SELFDESTRUCT removes a contract even if an earlier transaction created it.
	cfg.CancunTime, cfg.PragueTime, cfg.OsakaTime, cfg.AmsterdamTime = nil, nil, nil, nil
	m := New(t, WithChainConfig(&cfg))
	signer := *types.LatestSignerForChainID(m.ChainConfig.ChainID)
	sign := func(tx types.Transaction) types.Transaction {
		return types.MustSignNewTx(m.Key, signer, tx)
	}
	return m, sign, uint256.NewInt(m.Genesis.BaseFee().Uint64() * 2)
}

func requireAccountChanges(t *testing.T, batch *remoteproto.StateChangeBatch, address common.Address, actions ...remoteproto.Action) []*remoteproto.AccountChange {
	t.Helper()
	require.Len(t, batch.ChangeBatch, 1)
	var changes []*remoteproto.AccountChange
	for _, change := range batch.ChangeBatch[0].Changes {
		if gointerfaces.ConvertH160toAddress(change.Address) == address {
			changes = append(changes, change)
		}
	}
	require.Len(t, changes, len(actions), "changes for %s", address)
	for i, action := range actions {
		require.Equal(t, action, changes[i].Action, "change %d for %s is %s, want %s", i, address, changes[i].Action, action)
	}
	return changes
}

func TestForkchoiceReportsContractCreation(t *testing.T) {
	m := New(t, WithChainConfig(chain.TestChainOsakaConfig))
	const slot, value = 1, 7
	runtimeCode := []byte{byte(vm.CALLER), byte(vm.STOP)}
	constructor := program.New().Sstore(slot, value).ReturnData(runtimeCode).Bytes()
	gasPrice := uint256.NewInt(m.Genesis.BaseFee().Uint64() * 2)
	deploy := types.NewContractCreation(0, uint256.NewInt(0), 100_000, gasPrice, constructor)
	signer := *types.LatestSignerForChainID(m.ChainConfig.ChainID)
	blocks, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		b.AddTx(types.MustSignNewTx(m.Key, signer, deploy))
	})
	require.NoError(t, err)

	waitForHead := subscribeStateChangeHeads(t, m)
	require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), blocks.Blocks))
	m.ExecModule.WaitIdle(t.Context())
	change := requireAccountChanges(t, waitForHead(blocks.TopBlock.Hash()), types.CreateAddress(m.Address, 0), remoteproto.Action_UPSERT_CODE)[0]
	require.Equal(t, runtimeCode, change.Code)
	require.Len(t, change.StorageChanges, 1)
	storage := change.StorageChanges[0]
	require.Equal(t, [32]byte{31: slot}, gointerfaces.ConvertH256ToHash(storage.Location))
	require.Equal(t, []byte{value}, storage.Data)
}

func TestForkchoiceReportsAccountDeletion(t *testing.T) {
	m, sign, gasPrice := newAccountDeletionTester(t)
	address := types.CreateAddress(m.Address, 0)
	blocks, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		runtimeCode := program.New().Op(vm.CALLER, vm.SELFDESTRUCT).Bytes()
		constructor := program.New().Sstore(0, 1).ReturnData(runtimeCode).Bytes()
		b.AddTx(sign(types.NewContractCreation(0, uint256.NewInt(0), 300_000, gasPrice, constructor)))
		b.AddTx(sign(types.NewTransaction(1, address, uint256.NewInt(0), 100_000, gasPrice, nil)))
	})
	require.NoError(t, err)
	waitForHead := subscribeStateChangeHeads(t, m)
	insertAndSwitchTo(t, m, blocks.Blocks)
	change := requireAccountChanges(t, waitForHead(blocks.TopBlock.Hash()), address, remoteproto.Action_REMOVE)[0]
	require.Empty(t, change.Data)
	require.Empty(t, change.Code)
	require.Empty(t, change.StorageChanges)
}

func TestForkchoiceReportsSameBlockContractRecreation(t *testing.T) {
	m := New(t, WithChainConfig(chain.TestChainOsakaConfig))
	const slot, value = 1, 7
	runtimeCode := []byte{byte(vm.CALLER), byte(vm.STOP)}
	// CREATE2 hashes the init code into the address. Varying the endowment lets
	// the same constructor self-destruct on the first call and install code on the second.
	destroyOnZeroValue := func(deployAt uint64) *program.Program {
		return program.New().Op(vm.CALLVALUE).Push(deployAt).Op(vm.JUMPI).
			Sstore(3, 99).Op(vm.CALLER, vm.SELFDESTRUCT)
	}
	_, deployAt := destroyOnZeroValue(0).Jumpdest()
	constructor, _ := destroyOnZeroValue(deployAt).Jumpdest()
	initCode := constructor.Sstore(slot, value).ReturnData(runtimeCode).Bytes()
	factory := types.CreateAddress(m.Address, 0)
	address := types.CreateAddress2(factory, [32]byte{}, accounts.NewCode(initCode).Hash)
	factoryCode := program.New().Mstore(initCode, 0).Push(0).Push(len(initCode)).Push(0).
		Op(vm.CALLVALUE, vm.CREATE2, vm.ISZERO).AssertEq(0).Bytes()

	gasPrice := uint256.NewInt(m.Genesis.BaseFee().Uint64() * 2)
	signer := *types.LatestSignerForChainID(m.ChainConfig.ChainID)
	blocks, err := m.GenerateChain(2, func(i int, b *blockgen.BlockGen) {
		if i == 0 {
			deploy := types.NewContractCreation(0, uint256.NewInt(0), 500_000, gasPrice, program.New().ReturnViaCodeCopy(factoryCode).Bytes())
			b.AddTx(types.MustSignNewTx(m.Key, signer, deploy))
			prefund := types.NewTransaction(1, address, uint256.NewInt(1), 21_000, gasPrice, nil)
			b.AddTx(types.MustSignNewTx(m.Key, signer, prefund))
			return
		}
		for _, endowment := range []uint64{0, 1} {
			tx := types.NewTransaction(b.TxNonce(m.Address), factory, uint256.NewInt(endowment), 500_000, gasPrice, nil)
			b.AddTx(types.MustSignNewTx(m.Key, signer, tx))
		}
	})
	require.NoError(t, err)
	for _, receipts := range blocks.Receipts {
		for _, receipt := range receipts {
			require.Equal(t, types.ReceiptStatusSuccessful, receipt.Status)
		}
	}

	waitForHead := subscribeStateChangeHeads(t, m)
	require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), blocks.Blocks))
	m.ExecModule.WaitIdle(t.Context())
	changes := requireAccountChanges(t, waitForHead(blocks.TopBlock.Hash()), address, remoteproto.Action_REMOVE, remoteproto.Action_UPSERT_CODE)
	removed, recreated := changes[0], changes[1]
	require.Empty(t, removed.Data)
	require.Empty(t, removed.Code)
	require.Empty(t, removed.StorageChanges)
	require.NotEmpty(t, recreated.Data)
	require.Equal(t, runtimeCode, recreated.Code)
	require.Len(t, recreated.StorageChanges, 1)
	storage := recreated.StorageChanges[0]
	require.Equal(t, [32]byte{31: slot}, gointerfaces.ConvertH256ToHash(storage.Location))
	require.Equal(t, []byte{value}, storage.Data)
}

func TestEthExistAfterConstructorSelfDestruct(t *testing.T) {
	for name, cache := range map[string]kvcache.Cache{
		"latest_batch":   kvcache.NewLatestBatchCache(),
		"snapshot_batch": kvcache.NewSnapshotBatchCache(),
		"coherent":       kvcache.New(kvcache.DefaultCoherentConfig),
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			m := New(t, WithChainConfig(chain.TestChainOsakaConfig))
			address := types.CreateAddress(m.Address, 1)
			gasPrice := uint256.NewInt(m.Genesis.BaseFee().Uint64() * 2)
			signer := *types.LatestSignerForChainID(m.ChainConfig.ChainID)
			// EIP-6780 still deletes a contract that self-destructs in its constructor,
			// even when the address already held funds before deployment.
			constructor := program.New().Op(vm.CALLER, vm.SELFDESTRUCT).Bytes()
			txs := []types.Transaction{
				types.NewTransaction(0, address, uint256.NewInt(1), 21_000, gasPrice, nil),
				types.NewContractCreation(1, uint256.NewInt(0), 100_000, gasPrice, constructor),
			}
			blocks, err := m.GenerateChain(len(txs), func(i int, b *blockgen.BlockGen) {
				b.AddTx(types.MustSignNewTx(m.Key, signer, txs[i]))
			})
			require.NoError(t, err)

			base := jsonrpc.NewBaseApi(nil, cache, m.BlockReader, m.Engine, nil)
			api := jsonrpc.NewEthAPI(base, m.DB, nil, nil, nil, &rpccfg.EthApiConfig{}, m.Log)
			server := rpc.NewServer(1, false, false, false, m.Log, 0)
			t.Cleanup(server.Stop)
			require.NoError(t, server.RegisterName("eth", api))
			client := rpc.DialInProc(server, m.Log)
			t.Cleanup(client.Close)

			waitForHead := subscribeStateChangeHeads(t, m)
			for i, block := range blocks.Blocks {
				require.NoError(t, m.InsertValidateAndUfc1By1(ctx, []*types.Block{block}))
				m.ExecModule.WaitIdle(ctx)
				cache.OnNewBlock(waitForHead(block.Hash()))

				var dbExists bool
				require.NoError(t, m.DB.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
					account, _, err := tx.GetLatest(kv.AccountsDomain, address[:], kv.GetLatestOptions{})
					dbExists = len(account) != 0
					return err
				}))
				require.Equal(t, i == 0, dbExists, "committed account existence at block %d", block.NumberU64())
				var exists bool
				require.NoError(t, client.CallContext(ctx, &exists, "eth_exist", address, "latest"))
				require.Equal(t, dbExists, exists, "eth_exist at block %d", block.NumberU64())
			}
		})
	}
}

func TestForkchoiceInvalidatesDeletedStorageAndCode(t *testing.T) {
	for _, sameBlockRefund := range []bool{false, true} {
		name := "later_refund"
		if sameBlockRefund {
			name = "same_block_refund"
		}
		t.Run(name, func(t *testing.T) {
			m, sign, gasPrice := newAccountDeletionTester(t)
			address := types.CreateAddress(m.Address, 0)
			refund := sign(types.NewTransaction(2, address, uint256.NewInt(1), 21_000, gasPrice, nil))
			blocks, err := m.GenerateChain(4, func(i int, b *blockgen.BlockGen) {
				switch i {
				case 0:
					// Account removal must also evict slots the deleting transaction leaves untouched.
					runtimeCode := program.New().Sstore(0, 3).Op(vm.CALLER, vm.SELFDESTRUCT).Bytes()
					constructor := program.New().Sstore(0, 1).Sstore(1, 2).ReturnData(runtimeCode).Bytes()
					b.AddTx(sign(types.NewContractCreation(0, uint256.NewInt(0), 300_000, gasPrice, constructor)))
				case 2:
					b.AddTx(sign(types.NewTransaction(1, address, uint256.NewInt(0), 100_000, gasPrice, nil)))
					if sameBlockRefund {
						b.AddTx(refund)
					}
				case 3:
					if !sameBlockRefund {
						b.AddTx(refund)
					}
				}
			})
			require.NoError(t, err)
			for _, receipts := range blocks.Receipts {
				for _, receipt := range receipts {
					require.Equal(t, types.ReceiptStatusSuccessful, receipt.Status)
				}
			}

			type headState struct {
				block          *types.Block
				accountExists  bool
				contractExists bool
			}
			cache := kvcache.New(kvcache.DefaultCoherentConfig)
			assertCachedState := func(want headState) {
				t.Helper()
				headNum := want.block.NumberU64()
				require.NoError(t, m.DB.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
					view, err := cache.View(t.Context(), tx)
					require.NoError(t, err)
					account, _, err := tx.GetLatest(kv.AccountsDomain, address[:], kv.GetLatestOptions{})
					require.NoError(t, err)
					require.Equal(t, want.accountExists, len(account) != 0, "account existence at head %d", headNum)
					cachedAccount, err := view.Get(address[:])
					require.NoError(t, err)
					require.True(t, bytes.Equal(account, cachedAccount), "head %d account: stored %x cached %x", headNum, account, cachedAccount)

					code, _, err := tx.GetLatest(kv.CodeDomain, address[:], kv.GetLatestOptions{})
					require.NoError(t, err)
					require.Equal(t, want.contractExists, len(code) != 0, "contract code at head %d", headNum)
					cachedCode, err := view.GetCode(address[:])
					require.NoError(t, err)
					require.True(t, bytes.Equal(code, cachedCode), "head %d code: stored %x cached %x", headNum, code, cachedCode)

					for slot := range 2 {
						location := common.Hash{31: byte(slot)}
						storageKey := dbutils.GenerateStoragePlainKey(address, location)
						stored, _, err := tx.GetLatest(kv.StorageDomain, storageKey, kv.GetLatestOptions{})
						require.NoError(t, err)
						if want.contractExists {
							require.Equal(t, []byte{byte(slot + 1)}, stored)
						} else {
							require.Empty(t, stored)
						}
						cached, err := view.Get(storageKey)
						require.NoError(t, err)
						require.True(t, bytes.Equal(stored, cached), "head %d slot %d: stored %x cached %x", headNum, slot, stored, cached)
					}
					return nil
				}))
			}

			waitForHead := subscribeStateChangeHeads(t, m)
			var previousVersion uint64
			selectHead := func(head headState) *remoteproto.StateChangeBatch {
				t.Helper()
				result, err := m.UpdateForkChoice(t.Context(), head.block.Header())
				require.NoError(t, err)
				require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
				m.ExecModule.WaitIdle(t.Context())
				batch := waitForHead(head.block.Hash())
				if previousVersion != 0 {
					require.Equal(t, previousVersion+1, batch.StateVersionId, "cache generations must stay connected")
				}
				previousVersion = batch.StateVersionId
				cache.OnNewBlock(batch)
				assertCachedState(head)
				return batch
			}

			deployment := headState{block: blocks.Blocks[0], accountExists: true, contractExists: true}
			beforeDeletion := headState{block: blocks.Blocks[1], accountExists: true, contractExists: true}
			deletion := headState{block: blocks.Blocks[2], accountExists: sameBlockRefund}
			tip := headState{block: blocks.TopBlock, accountExists: true}
			for _, head := range []headState{deployment, beforeDeletion, deletion, tip} {
				status, err := m.InsertBlocks(t.Context(), []*types.Block{head.block})
				require.NoError(t, err)
				require.Equal(t, execmodule.ExecutionStatusSuccess, status)
				batch := selectHead(head)
				if sameBlockRefund && head.block == deletion.block {
					changes := requireAccountChanges(t, batch, address, remoteproto.Action_REMOVE, remoteproto.Action_UPSERT)
					require.Empty(t, changes[1].StorageChanges, "the refunded account must not inherit writes made before deletion")
				}
			}
			// Returning to the intervening block restores the code without replaying deployment.
			selectHead(beforeDeletion)
			selectHead(tip)
		})
	}
}
