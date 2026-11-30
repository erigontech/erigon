// Copyright 2019 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package state_test

import (
	"context"
	"testing"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReproduceCrash(t *testing.T) {
	t.Parallel()
	// This example was taken from Ropsten contract that used to cause a crash
	// it is created in the block 598915 and then there are 3 transactions modifying
	// its storage in the same block:
	// 1. Setting storageKey 1 to a non-zero value
	// 2. Setting storageKey 2 to a non-zero value
	// 3. Setting both storageKey1 and storageKey2 to zero values
	value0 := uint256.NewInt(0)
	contract := accounts.InternAddress(common.HexToAddress("0x71dd1027069078091B3ca48093B00E4735B20624"))
	storageKey1 := accounts.InternKey(common.HexToHash("0x0e4c0e7175f9d22279a4f63ff74f7fa28b7a954a6454debaa62ce43dd9132541"))
	value1 := uint256.NewInt(0x016345785d8a0000)
	storageKey2 := accounts.InternKey(common.HexToHash("0x0e4c0e7175f9d22279a4f63ff74f7fa28b7a954a6454debaa62ce43dd9132542"))
	value2 := uint256.NewInt(0x58c00a51)

	_, tx, sd := state.NewTestRwTx(t)

	rules := &chain.Rules{}
	blockNum := uint64(1)
	tsr := state.NewReaderV3(sd.AsStateGetter(tx, execctxapi.StateGetterOptions{}))

	finalize := func(txNum uint64, ts *state.TransactionState, msg string) {
		writes, err := ts.FinalizedWrites(rules)
		require.NoError(t, err, msg)
		require.NoError(t, state.ApplyWrites(writes, sd, tx, blockNum, txNum, false), msg)
		ts.Reset()
		ts.ResetReads()
	}

	intraBlockState := state.New(tsr)
	defer intraBlockState.Close()
	// Start the 1st transaction
	require.NoError(t, intraBlockState.CreateAccount(contract, true))
	finalize(1, intraBlockState, "finalising 1st tx")
	// Start the 2nd transaction
	require.NoError(t, intraBlockState.SetState(contract, storageKey1, *value1))
	finalize(2, intraBlockState, "finalising 2nd tx")
	// Start the 3rd transaction
	require.NoError(t, intraBlockState.AddBalance(contract, *uint256.NewInt(1000000000), tracing.BalanceChangeUnspecified))
	require.NoError(t, intraBlockState.SetState(contract, storageKey2, *value2))
	finalize(3, intraBlockState, "finalising 3rd tx")
	// Start the 4th transaction - clearing both storage cells
	require.NoError(t, intraBlockState.SubBalance(contract, *uint256.NewInt(1000000000), tracing.BalanceChangeUnspecified))
	require.NoError(t, intraBlockState.SetState(contract, storageKey1, *value0))
	require.NoError(t, intraBlockState.SetState(contract, storageKey2, *value0))
	finalize(4, intraBlockState, "finalising 4th tx")
	for _, key := range []accounts.StorageKey{storageKey1, storageKey2} {
		v, _, err := tsr.ReadAccountStorage(contract, key)
		require.NoError(t, err)
		require.True(t, v.IsZero(), "the 4th tx must clear the slot")
	}
}

func TestChangeAccountCodeBetweenBlocks(t *testing.T) {
	t.Parallel()
	contract := accounts.InternAddress(common.HexToAddress("0x71dd1027069078091B3ca48093B00E4735B20624"))

	_, tx, sd := state.NewTestRwTx(t)
	blockNum, txNum := uint64(1), uint64(3)

	rules := &chain.Rules{}
	r := state.NewReaderV3(sd.AsStateGetter(tx, execctxapi.StateGetterOptions{}))

	tx0 := state.New(state.NewReaderV3(sd.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
	// Start the 1st transaction
	require.NoError(t, tx0.CreateAccount(contract, true))

	oldCode := []byte{0x01, 0x02, 0x03, 0x04}

	require.NoError(t, tx0.SetCode(contract, oldCode, tracing.CodeChangeUnspecified))
	require.NoError(t, tx0.AddBalance(contract, *uint256.NewInt(1000000000), tracing.BalanceChangeUnspecified))
	writes, err := tx0.FinalizedWrites(rules)
	require.NoError(t, err)
	require.NoError(t, state.ApplyWrites(writes, sd, tx, blockNum, txNum, false))
	tx0.Close()
	rh1, err := sd.ComputeCommitment(context.Background(), tx, true, blockNum, txNum, "", nil)
	require.NoError(t, err)
	//t.Logf("stateRoot %x", rh1)

	trieCode, tcErr := r.ReadAccountCode(contract)
	require.NoError(t, tcErr, "you can receive the new code")
	assert.Equal(t, oldCode, trieCode, "new code should be received")

	newCode := []byte{0x04, 0x04, 0x04, 0x04}
	tx1 := state.New(state.NewReaderV3(sd.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
	defer tx1.Close()
	require.NoError(t, tx1.SetCode(contract, newCode, tracing.CodeChangeUnspecified))
	writes, err = tx1.FinalizedWrites(rules)
	require.NoError(t, err)
	require.NoError(t, state.ApplyWrites(writes, sd, tx, blockNum, txNum, false))

	trieCode, tcErr = r.ReadAccountCode(contract)
	require.NoError(t, tcErr, "you can receive the new code")
	assert.Equal(t, newCode, trieCode, "new code should be received")

	rh2, err := sd.ComputeCommitment(context.Background(), tx, true, blockNum, txNum, "", nil)
	require.NoError(t, err)
	require.NotEqual(t, rh1, rh2)
}

// TestCacheCodeSizeSeparately makes sure that we don't store CodeNodes for code sizes
func TestCacheCodeSizeSeparately(t *testing.T) {
	t.Parallel()
	contract := accounts.InternAddress(common.HexToAddress("0x71dd1027069078091B3ca48093B00E4735B20624"))
	//root := common.HexToHash("0xb939e5bcf5809adfb87ab07f0795b05b95a1d64a90f0eddd0c3123ac5b433854")

	_, tx, sd := state.NewTestRwTx(t)
	blockNum, txNum := uint64(1), uint64(3)

	r := state.NewReaderV3(sd.AsStateGetter(tx, execctxapi.StateGetterOptions{}))

	intraBlockState := state.New(r)
	defer intraBlockState.Close()
	// Start the 1st transaction
	require.NoError(t, intraBlockState.CreateAccount(contract, true))

	code := []byte{0x01, 0x02, 0x03, 0x04}

	require.NoError(t, intraBlockState.SetCode(contract, code, tracing.CodeChangeUnspecified))
	require.NoError(t, intraBlockState.AddBalance(contract, *uint256.NewInt(1000000000), tracing.BalanceChangeUnspecified))
	writes, err := intraBlockState.FinalizedWrites(&chain.Rules{})
	require.NoError(t, err)
	require.NoError(t, state.ApplyWrites(writes, sd, tx, blockNum, txNum, false))

	codeSize, err := r.ReadAccountCodeSize(contract)
	require.NoError(t, err, "you can receive the new code")
	assert.Equal(t, len(code), codeSize, "new code should be received")

	code2, err := r.ReadAccountCode(contract)
	require.NoError(t, err, "you can receive the new code")
	assert.Equal(t, code, code2, "new code should be received")
}

// TestCacheCodeSizeInTrie makes sure that we don't just read from the DB all the time
func TestCacheCodeSizeInTrie(t *testing.T) {
	t.Parallel()
	//t.Skip("switch to TG state readers/writers")
	contract := accounts.InternAddress(common.HexToAddress("0x71dd1027069078091B3ca48093B00E4735B20624"))
	root := common.HexToHash("0xb939e5bcf5809adfb87ab07f0795b05b95a1d64a90f0eddd0c3123ac5b433854")

	_, tx, sd := state.NewTestRwTx(t)
	blockNum := uint64(1)
	txNum := uint64(3)

	rules := &chain.Rules{}
	r := state.NewReaderV3(sd.AsStateGetter(tx, execctxapi.StateGetterOptions{}))

	seed := state.New(state.NewReaderV3(sd.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
	// Start the 1st transaction
	require.NoError(t, seed.CreateAccount(contract, true))

	code := []byte{0x01, 0x02, 0x03, 0x04}

	require.NoError(t, seed.SetCode(contract, code, tracing.CodeChangeUnspecified))
	require.NoError(t, seed.AddBalance(contract, *uint256.NewInt(1000000000), tracing.BalanceChangeUnspecified))

	writes, err := seed.FinalizedWrites(rules)
	require.NoError(t, err)
	require.NoError(t, state.ApplyWrites(writes, sd, tx, 0, txNum, false))
	seed.Close()

	r2, err := sd.ComputeCommitment(context.Background(), tx, true, blockNum, txNum, "", nil)
	require.NoError(t, err)
	require.Equal(t, root, common.CastToHash(r2))

	codeSize, err := r.ReadAccountCodeSize(contract)
	require.NoError(t, err, "you can receive the code size ")
	assert.Equal(t, len(code), codeSize, "you can receive the code size")

	codeSize2, err := r.ReadAccountCodeSize(contract)
	require.NoError(t, err, "you can still receive code size even with empty DB")
	assert.Equal(t, len(code), codeSize2, "code size should be received even with empty DB")

	r2, err = sd.ComputeCommitment(context.Background(), tx, true, 1, 2, "", nil)
	require.NoError(t, err)
	require.Equal(t, root, common.CastToHash(r2))
}
