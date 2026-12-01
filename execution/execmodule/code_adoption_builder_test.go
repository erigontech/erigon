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
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

func TestBuiltBlockWithCodeAdoptionsIsValid(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	from := crypto.PubkeyToAddress(key.PublicKey)
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(0)

	template := common.HexToAddress("0xa000")
	tmplCode := program.New().Sstore(1, 0x2a).Bytes()
	freshCode := program.New().Sstore(1, 0x2b).Bytes()
	adopt := func(src common.Address) []byte {
		return program.New().Push(src).Op(vm.SETCODEFROM).Push0().Op(vm.SSTORE, vm.STOP).Bytes()
	}
	createdByAdoption := types.CreateAddress(from, 1)
	createdByDeposit := types.CreateAddress(from, 3)
	adopter1, adopter2, adopter3 := common.HexToAddress("0x1001"), common.HexToAddress("0x1002"), common.HexToAddress("0x1003")
	genesis := &types.Genesis{
		Config: cfg, GasLimit: 30_000_000, BaseFee: uint256.NewInt(1),
		Alloc: types.GenesisAlloc{
			from:     {Balance: big.NewInt(common.Ether)},
			template: {Code: tmplCode, Nonce: 1},
			adopter1: {Code: adopt(template), Nonce: 1},
			adopter2: {Code: adopt(createdByAdoption), Nonce: 1},
			adopter3: {Code: adopt(createdByDeposit), Nonce: 1},
		},
	}
	m := execmoduletester.New(t, execmoduletester.WithKey(key), execmoduletester.WithGenesisSpec(genesis))
	parentChain, err := m.GenerateChain(1, nil)
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(parentChain))
	parent := parentChain.TopBlock

	signer := *types.LatestSignerForChainID(cfg.ChainID)
	gasPrice := uint256.NewInt(1_000_000_000)
	sign := func(tx types.Transaction) types.Transaction {
		signed, err := types.SignTx(tx, signer, key)
		require.NoError(t, err)
		signed.SetSender(accounts.InternAddress(from))
		return signed
	}
	call := func(nonce uint64, to common.Address) types.Transaction {
		return sign(types.NewTransaction(nonce, to, uint256.NewInt(0), 300_000, gasPrice, nil))
	}
	create := func(nonce uint64, initcode []byte) types.Transaction {
		return sign(types.NewContractCreation(nonce, uint256.NewInt(0), 500_000, gasPrice, initcode))
	}
	adoptingInitcode := program.New().Push(template).Op(vm.SETCODEFROM, vm.POP, vm.STOP).Bytes()
	depositingInitcode := program.New().ReturnData(freshCode).Bytes()
	txns := []types.Transaction{
		call(0, adopter1),           // source in the pre-block state
		create(1, adoptingInitcode), // creation that ends with adopted code
		call(2, adopter2),           // source adopted its code earlier in the block
		create(3, depositingInitcode),
		call(4, adopter3), // source deposited its code earlier in the block
		call(5, adopter1),
		call(6, adopter3),
	}
	beaconRoot := common.Hash{1}
	built, err := m.BlockBuilder.Build(t.Context(), &builder.Parameters{
		ParentHash: parent.Hash(), Timestamp: parent.Time() + 1,
		Withdrawals: []*types.Withdrawal{}, ParentBeaconBlockRoot: &beaconRoot,
		SlotNumber: syntheticSlotNumber(parent), CustomTxnProvider: &orderedTxnProvider{ordered: txns},
	}, nil)
	require.NoError(t, err)
	require.Len(t, built.Block.Transactions(), len(txns))
	for i, receipt := range built.Receipts {
		require.Equal(t, types.ReceiptStatusSuccessful, receipt.Status, "transaction %d", i)
	}

	tmplHash, freshHash := accounts.NewCode(tmplCode).Hash, accounts.NewCode(freshCode).Hash
	form := func(addr common.Address) *types.CodeChange {
		for i := range built.BlockAccessList {
			if built.BlockAccessList[i].Address == addr {
				require.Len(t, built.BlockAccessList[i].CodeChanges, 1, "%x", addr)
				return built.BlockAccessList[i].CodeChanges[0]
			}
		}
		t.Fatalf("%x is not in the access list", addr)
		return nil
	}
	for addr, want := range map[common.Address]accounts.CodeHash{
		adopter1: tmplHash, createdByAdoption: tmplHash, adopter2: tmplHash, adopter3: freshHash,
	} {
		change := form(addr)
		require.Equal(t, want, change.CodeHash, "%x must be recorded by hash", addr)
		require.Empty(t, change.Bytecode, "%x", addr)
	}
	deposit := form(createdByDeposit)
	require.True(t, deposit.CodeHash.IsNil())
	require.Equal(t, freshCode, deposit.Bytecode)

	require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), []*types.Block{built.Block}))
	require.NoError(t, m.DB.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
		for addr, want := range map[common.Address][]byte{
			adopter1: tmplCode, createdByAdoption: tmplCode, adopter2: tmplCode, createdByDeposit: freshCode, adopter3: freshCode,
		} {
			code, _, err := tx.GetLatest(kv.CodeDomain, addr[:], kv.GetLatestOptions{})
			require.NoError(t, err)
			require.Equal(t, want, code, "%x", addr)
		}
		for _, addr := range []common.Address{adopter1, adopter2, adopter3} {
			result, _, err := tx.GetLatest(kv.StorageDomain, append(addr[:], make([]byte, 32)...), kv.GetLatestOptions{})
			require.NoError(t, err)
			require.Equal(t, []byte{1}, result, "SETCODEFROM result of %x", addr)
		}
		for addr, want := range map[common.Address]byte{adopter1: 0x2a, adopter3: 0x2b} {
			slot := common.Hash{31: 1}
			value, _, err := tx.GetLatest(kv.StorageDomain, append(addr[:], slot[:]...), kv.GetLatestOptions{})
			require.NoError(t, err)
			require.Equal(t, []byte{want}, value, "later call of %x must run its adopted code", addr)
		}
		return nil
	}))
}
