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
	"github.com/erigontech/erigon/execution/state"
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
		sender:                               {Balance: big.NewInt(1_000_000_000_000_000_000)},
		adopter:                              {Balance: new(big.Int), Nonce: 1, Code: adopterCode},
		source:                               {Balance: new(big.Int), Nonce: 1, Code: sourceCode},
		other:                                {Balance: new(big.Int), Nonce: 1, Code: otherCode},
		driver:                               {Balance: new(big.Int), Nonce: 1, Code: driverCode},
		params.HistoryStorageAddress.Value(): {Balance: new(big.Int), Nonce: 1, Code: []byte{byte(vm.STOP)}},
	}
	gasPrice := uint256.NewInt(1_000_000_000)
	var sourceWord [32]byte
	copy(sourceWord[12:], source[:])
	fx := buildResumeFixture(t, config, alloc, []*types.LegacyTx{
		{CommonTx: types.CommonTx{Nonce: 0, To: &adopter, GasLimit: 1_000_000, Data: sourceWord[:]}, GasPrice: *gasPrice},
		{CommonTx: types.CommonTx{Nonce: 1, To: &driver, GasLimit: 1_000_000}, GasPrice: *gasPrice},
		{CommonTx: types.CommonTx{Nonce: 2, To: &adopter, GasLimit: 1_000_000, Data: sourceWord[:]}, GasPrice: *gasPrice},
	})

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

func TestResumedBlockWithAdoptedCodeIsValid(t *testing.T) {
	fx := newAdoptionResumeFixture(t)
	for _, point := range []resumePoint{fromBlockStart, afterBlockInit, afterTx0, afterTx1, beforeBlockEnd} {
		verdict, err := fx.exec(t, fx.block, point)
		require.NoError(t, err, "resume point %d", point)
		require.Nil(t, verdict, "resume point %d", point)
	}
}

func TestUnresolvableAdoptionProducesBlockVerdict(t *testing.T) {
	fx := newAdoptionResumeFixture(t)
	list := fx.block.BlockAccessList().Copy()
	for i := range list {
		if changes := list[i].CodeChanges; len(changes) != 0 {
			changes[0].CodeHash = accounts.InternCodeHash(common.Hash{1})
			break
		}
	}
	block := fx.withAccessList(t, list)
	for _, point := range []resumePoint{fromBlockStart, afterTx0} {
		verdict, err := fx.exec(t, block, point)
		require.NoError(t, err, "resume point %d", point)
		require.NotNil(t, verdict)
		require.Equal(t, block.NumberU64(), verdict.blockNum)
		require.Equal(t, block.Hash(), verdict.blockHash)
		require.ErrorIs(t, verdict.err, rules.ErrInvalidBlock)
		require.ErrorIs(t, verdict.err, types.ErrInvalidBlockAccessList)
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
