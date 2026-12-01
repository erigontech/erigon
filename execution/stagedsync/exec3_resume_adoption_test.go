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
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

// Both the source and the adopter replace their code in the second transaction.
// Resolving the first adoption after that point requires the pre-block state.
func newAdoptionResumeFixture(t *testing.T) *resumeBALFixture {
	t.Helper()
	config := chain.TestChainOsakaConfig.Copy()
	config.AmsterdamTime = common.NewUint64(10)
	config.BogotaTime = common.NewUint64(10)

	sender := senderIsCoinbaseKey.rawAddress
	adopter := common.HexToAddress("0xa11")
	source := common.HexToAddress("0xb22")
	other := common.HexToAddress("0xc33")
	driver := common.HexToAddress("0xd44")

	adopterCode := program.New().Push0().Op(vm.CALLDATALOAD, vm.SETCODEFROM, vm.STOP).Bytes()
	sourceCode := append([]byte{byte(vm.JUMPDEST)}, adopterCode...)
	otherCode := []byte{byte(vm.JUMPDEST), byte(vm.STOP)}
	driverCode := program.New().Push(other).Push0().Op(vm.MSTORE).
		Call(nil, adopter, 0, 0, 32, 0, 0).Op(vm.POP).
		Call(nil, source, 0, 0, 32, 0, 0).Op(vm.POP, vm.STOP).Bytes()

	alloc := types.GenesisAlloc{
		sender:                            {Balance: big.NewInt(1_000_000_000_000_000_000)},
		adopter:                           {Balance: new(big.Int), Nonce: 1, Code: adopterCode},
		source:                            {Balance: new(big.Int), Nonce: 1, Code: sourceCode},
		other:                             {Balance: new(big.Int), Nonce: 1, Code: otherCode},
		driver:                            {Balance: new(big.Int), Nonce: 1, Code: driverCode},
		params.BeaconRootsAddress.Value(): {Balance: new(big.Int), Nonce: 1, Code: []byte{byte(vm.PUSH1), 1, byte(vm.PUSH1), 0, byte(vm.SSTORE), byte(vm.STOP)}},
	}
	for _, contract := range []accounts.Address{
		params.HistoryStorageAddress,
		config.GetWithdrawalRequestContract(), config.GetConsolidationRequestContract(),
		config.GetBuilderDepositContract(), config.GetBuilderExitContract(),
	} {
		alloc[contract.Value()] = types.GenesisAccount{Balance: new(big.Int), Nonce: 1, Code: []byte{byte(vm.STOP)}}
	}
	genesis, genesisState, err := genesiswrite.GenesisToBlock(&types.Genesis{Config: config, GasLimit: 30_000_000, Alloc: alloc})
	require.NoError(t, err)
	genesisState.Close()

	engine := merge.New(ethash.NewFaker())
	t.Cleanup(func() { engine.Close() })
	fx := &resumeBALFixture{config: config, engine: engine, alloc: alloc, genesis: genesis, senders: []common.Address{sender, sender, sender}}

	signer := types.LatestSignerForChainID(config.ChainID)
	gasPrice := uint256.NewInt(1_000_000_000)
	var sourceWord [32]byte
	copy(sourceWord[12:], source[:])
	var txs types.Transactions
	for _, txn := range []*types.LegacyTx{
		{CommonTx: types.CommonTx{Nonce: 0, To: &adopter, GasLimit: 1_000_000, Data: sourceWord[:]}, GasPrice: *gasPrice},
		{CommonTx: types.CommonTx{Nonce: 1, To: &driver, GasLimit: 1_000_000}, GasPrice: *gasPrice},
		{CommonTx: types.CommonTx{Nonce: 2, To: &adopter, GasLimit: 1_000_000, Data: sourceWord[:]}, GasPrice: *gasPrice},
	} {
		signed, err := types.SignTx(txn, *signer, senderIsCoinbaseKey.key)
		require.NoError(t, err)
		txs = append(txs, signed)
	}
	fx.block = fx.assembleBlock(t, txs, common.HexToAddress("0xc01b"))

	sourceHash := accounts.NewCode(sourceCode).Hash
	otherHash := accounts.NewCode(otherCode).Hash
	wantCode := map[common.Address][]*types.CodeChange{
		adopter: {{Index: 1, CodeHash: sourceHash}, {Index: 2, CodeHash: otherHash}},
		source:  {{Index: 2, CodeHash: otherHash}},
	}
	list := fx.block.BlockAccessList()
	for i := range list {
		account := &list[i]
		require.Equal(t, wantCode[account.Address], account.CodeChanges, "code changes of %x", account.Address)
		delete(wantCode, account.Address)
	}
	require.Empty(t, wantCode)
	return fx
}

func TestResumedBlockWithAdoptionsIsValid(t *testing.T) {
	fx := newAdoptionResumeFixture(t)
	for _, point := range []resumePoint{fromBlockStart, afterBlockInit, afterTx0, afterTx1, beforeBlockEnd} {
		verdict, err := fx.exec(t, fx.block, point)
		require.NoError(t, err, "resume point %d", point)
		require.Nil(t, verdict, "resume point %d", point)
	}
}

func TestResumedAdoptionBlockWithoutPrefixHistoryIsOperational(t *testing.T) {
	fx := newAdoptionResumeFixture(t)
	fx.wipeHistory = true
	for _, point := range []resumePoint{afterBlockInit, afterTx0, afterTx1, beforeBlockEnd} {
		verdict, err := fx.exec(t, fx.block, point)
		require.Nil(t, verdict, "resume point %d", point)
		require.ErrorIs(t, err, state.ErrPruned, "resume point %d", point)
		require.NotErrorIs(t, err, rules.ErrInvalidBlock, "resume point %d", point)
	}
}
