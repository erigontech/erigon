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

package receipts

import (
	"context"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// DeriveFields must fill Bloom: finalize-produced and cache-read receipts
// arrive without one, and the notification path publishes the set as-is.
func TestDeriveFieldsSetsBloom(t *testing.T) {
	withLogs := &types.Receipt{
		Logs: []*types.Log{{
			Address: common.HexToAddress("0x01"),
			Topics:  []common.Hash{common.HexToHash("0x02")},
		}},
	}
	noLogs := &types.Receipt{}
	blockHash := common.HexToHash("0xabc")

	DeriveFields(types.Receipts{withLogs, noLogs}, blockHash)

	assert.NotEqual(t, types.Bloom{}, withLogs.Bloom)
	assert.Equal(t, types.CreateBloom(types.Receipts{withLogs}), withLogs.Bloom)
	assert.Equal(t, types.Bloom{}, noLogs.Bloom)
	assert.Equal(t, blockHash, withLogs.BlockHash)
	assert.Equal(t, blockHash, noLogs.BlockHash)
}

// Replay-produced receipts arrive with Bloom already computed; DeriveFields
// must reuse it instead of hashing the same logs again.
func TestDeriveFieldsPreservesExistingBloom(t *testing.T) {
	var preset types.Bloom
	preset[0] = 0x80
	preset[types.BloomByteLength-1] = 0x01
	withPresetBloom := &types.Receipt{
		Bloom: preset,
		Logs: []*types.Log{{
			Address: common.HexToAddress("0x01"),
			Topics:  []common.Hash{common.HexToHash("0x02")},
		}},
	}

	DeriveFields(types.Receipts{withPresetBloom}, common.HexToHash("0xabc"))

	assert.Equal(t, preset, withPresetBloom.Bloom)
}

// counterCode increments storage slot 0 and logs the new value as the topic.
var counterCode = []byte{
	byte(vm.PUSH1), 0, byte(vm.SLOAD), byte(vm.PUSH1), 1, byte(vm.ADD), byte(vm.DUP1),
	byte(vm.PUSH1), 0, byte(vm.SSTORE), byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.LOG1), byte(vm.STOP),
}

type fundedReader struct {
	*state.NoopReader
	funded, counter accounts.Address
}

func (r fundedReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	acc := accounts.NewAccount()
	switch addr {
	case r.funded:
		acc.Balance = *uint256.NewInt(1_000_000_000_000_000_000)
	case r.counter:
		acc.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(counterCode))
	default:
		return nil, nil
	}
	return &acc, nil
}

func (r fundedReader) ReadAccountCode(addr accounts.Address) ([]byte, error) {
	if addr == r.counter {
		return counterCode, nil
	}
	return nil, nil
}

func (r fundedReader) ReadAccountCodeSize(addr accounts.Address) (int, error) {
	code, _ := r.ReadAccountCode(addr)
	return len(code), nil
}

// counterCalls returns two calls of one sender to the counter that fundedReader serves, in block 1.
func counterCalls(t *testing.T) (*chain.Config, types.Transactions, *types.Header, fundedReader) {
	t.Helper()
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	sender := accounts.InternAddress(crypto.PubkeyToAddress(key.PublicKey))
	cfg := chain.TestChainBerlinConfig
	signer := types.LatestSignerForChainID(cfg.ChainID)
	counter := common.HexToAddress("0x00000000000000000000000000000000c0ffee01")
	var txns types.Transactions
	for nonce := range uint64(2) {
		txn, err := types.SignTx(types.NewTransaction(nonce, counter, uint256.NewInt(7), 100_000, uint256.NewInt(1), nil), *signer, key)
		require.NoError(t, err)
		txns = append(txns, txn)
	}
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 1_000_000}
	reader := fundedReader{NoopReader: state.NewNoopReader(), funded: sender, counter: accounts.InternAddress(counter)}
	return cfg, txns, header, reader
}

// A later tx must see the earlier ones on a versioned state, whether they produce receipts or
// only warm the state up: the second call needs the first one's nonce and storage write.
func TestDeriveForRangeVersionedSeesEarlierTxs(t *testing.T) {
	t.Parallel()
	cfg, txns, header, reader := counterCalls(t)
	derive := func(ibs *state.TransactionState, fromIdx int) types.Receipts {
		defer ibs.Close()
		gp := new(protocol.GasPool).AddGas(header.GasLimit)
		receipts, err := DeriveForRange(context.Background(), cfg, ethash.NewFaker(), header, txns, fromIdx, len(txns), ibs, gp, nil)
		require.NoError(t, err)
		return receipts
	}
	for _, fromIdx := range []int{0, 1} {
		got := derive(state.NewWithVersionMap(reader, state.NewVersionMap(nil)), fromIdx)
		require.Len(t, got, len(txns)-fromIdx)
		for i, receipt := range got {
			require.Equal(t, types.ReceiptStatusSuccessful, receipt.Status)
			require.Len(t, receipt.Logs, 1)
			require.Equal(t, common.Hash{31: byte(fromIdx + i + 1)}, receipt.Logs[0].Topics[0], "fromIdx=%d tx=%d", fromIdx, i)
		}
	}
}

// Cached prior receipts are used when their index is their position, or their txNum (then the position is
// served); a receipt with any other index is re-executed instead.
func TestDerivePriorReceiptsChecksCachedIndex(t *testing.T) {
	t.Parallel()
	cfg, txns, header, reader := counterCalls(t)
	const blockStartTxNum = 1
	for _, tc := range []struct {
		name        string
		secondIndex uint
		cached      bool
	}{
		{"matching index", 1, true},
		{"txNum as index", blockStartTxNum + 1, true},
		{"another index", 5, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
			db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator).EnableDomain(kv.RCacheDomain)
			tx, sd := temporaltest.NewTestTxSD(t, db)
			cachedReceipts := []*types.Receipt{
				{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: 111, TransactionIndex: 0},
				{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: 222, TransactionIndex: tc.secondIndex},
			}
			for i, r := range cachedReceipts {
				require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), r, blockStartTxNum+uint64(i)))
			}
			require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), nil, blockStartTxNum+2))
			require.NoError(t, sd.Flush(t.Context(), tx))

			ibs := state.NewWithVersionMap(reader, state.NewVersionMap(nil))
			defer ibs.Close()
			gp := new(protocol.GasPool).AddGas(header.GasLimit)
			got, err := DerivePriorReceipts(t.Context(), cfg, ethash.NewFaker(), header, txns, 2, blockStartTxNum, tx, ibs, gp, nil)
			require.NoError(t, err)
			require.Len(t, got, 2)
			for i, r := range got {
				require.Equal(t, uint(i), r.TransactionIndex)
				if tc.cached {
					require.Equal(t, cachedReceipts[i].CumulativeGasUsed, r.CumulativeGasUsed, "receipt %d is read from the cache", i)
				} else {
					require.Len(t, r.Logs, 1, "receipt %d is re-executed", i)
				}
			}
		})
	}
}

// A cached prior receipt that cannot be read is an error, not a reason to re-execute.
func TestDerivePriorReceiptsReturnsCacheReadError(t *testing.T) {
	t.Parallel()
	cfg, txns, header, reader := counterCalls(t)
	const blockStartTxNum = 1
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator).EnableDomain(kv.RCacheDomain)
	tx, sd := temporaltest.NewTestTxSD(t, db)
	require.NoError(t, sd.AsPutDel(tx).DomainPut(kv.RCacheDomain, rawtemporaldb.ReceiptCacheKey, []byte{0xff}, blockStartTxNum, nil))
	require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), nil, blockStartTxNum+1))
	require.NoError(t, sd.Flush(t.Context(), tx))

	ibs := state.NewWithVersionMap(reader, state.NewVersionMap(nil))
	defer ibs.Close()
	gp := new(protocol.GasPool).AddGas(header.GasLimit)
	_, err := DerivePriorReceipts(t.Context(), cfg, ethash.NewFaker(), header, txns, 1, blockStartTxNum, tx, ibs, gp, nil)
	require.ErrorIs(t, err, rlp.ErrValueTooLarge)
}

// Four calls that each emit one log, on one reused state: the logs must be
// numbered 0, 1, 2, 3 across the block.
func TestDeriveForRangeLogIndexIsBlockWide(t *testing.T) {
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	sender := accounts.InternAddress(crypto.PubkeyToAddress(key.PublicKey))
	cfg := chain.TestChainBerlinConfig
	signer := types.LatestSignerForChainID(cfg.ChainID)
	counter := common.HexToAddress("0x00000000000000000000000000000000c0ffee01")
	var txns types.Transactions
	for nonce := range uint64(4) {
		txn, err := types.SignTx(types.NewTransaction(nonce, counter, uint256.NewInt(7), 100_000, uint256.NewInt(1), nil), *signer, key)
		require.NoError(t, err)
		txns = append(txns, txn)
	}
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 1_000_000}
	reader := fundedReader{NoopReader: state.NewNoopReader(), funded: sender, counter: accounts.InternAddress(counter)}

	ibs := state.NewWithVersionMap(reader, state.NewVersionMap(nil))
	defer ibs.Close()
	gp := new(protocol.GasPool).AddGas(header.GasLimit)
	got, err := DeriveForRange(context.Background(), cfg, ethash.NewFaker(), header, txns, 0, len(txns), ibs, gp, nil)
	require.NoError(t, err)
	for i, r := range got {
		require.Len(t, r.Logs, 1)
		require.Equal(t, hexutil.Uint(i), r.Logs[0].Index, "tx %d log Index", i)
	}
}
