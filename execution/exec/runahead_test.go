package exec

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestRunaheadPrefetchesStorageItComputes(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	previousCache := dbg.UseStateCache
	dbg.SetUseStateCache(true)
	t.Cleanup(func() { dbg.SetUseStateCache(previousCache) })
	previousMinGas := archRunaheadMinGas
	archRunaheadMinGas = 0
	t.Cleanup(func() { archRunaheadMinGas = previousMinGas })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	stateCache := newTestStateCache()
	t.Cleanup(stateCache.Close)
	parent := &types.Header{Number: *uint256.NewInt(1), GasLimit: 1_000_000, Coinbase: common.Address{19: 1}, BaseFee: uint256.NewInt(1000)}
	header := mempoolWarmupChild(parent)
	header.BaseFee = uint256.NewInt(875)
	header.ExcessBlobGas = new(uint64)
	to := common.Address{19: 2, 18: 1}
	from := common.Address{19: 3}
	// SLOAD(calldata[0]) then SLOAD(calldata[0]+1): the keys come from the input, not from storage.
	bytecode := []byte{0x60, 0, 0x35, 0x80, 0x54, 0x50, 0x60, 1, 0x01, 0x54, 0x50, 0x00}
	sender := accounts.SerialiseV3(&accounts.Account{Balance: *uint256.NewInt(1_000_000_000_000)})
	contract := accounts.SerialiseV3(&accounts.Account{CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash(bytecode))})
	slotKey := func(n byte) []byte {
		k := make([]byte, 52)
		copy(k, to[:])
		k[51] = n
		return k
	}
	rwTx, domains := temporaltest.NewTestTxSD(t, db)
	domains.BindStateCache(stateCache)
	domains.SetTxNum(10)
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, from[:], sender, 10, nil))
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, to[:], contract, 10, nil))
	require.NoError(t, domains.DomainPut(kv.CodeDomain, rwTx, to[:], bytecode, 10, nil))
	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, slotKey(7), []byte{1}, 10, nil))
	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, slotKey(8), []byte{2}, 10, nil))
	_, err := domains.ComputeCommitment(ctx, rwTx, true, parent.Number.Uint64(), 10, "", nil)
	require.NoError(t, err)
	rawdb.WriteHeadBlockHash(rwTx, parent.Hash())
	require.NoError(t, stages.SaveStageProgress(rwTx, stages.Execution, parent.Number.Uint64()))
	require.NoError(t, domains.Commit(ctx, rwTx))
	stateCache.Applier().Clear()

	input := make([]byte, 32)
	input[31] = 7
	txn := types.NewTransaction(0, to, new(uint256.Int), 60_000, uint256.NewInt(900), input)
	txn.SetSender(accounts.InternAddress(from))
	defer func(d time.Duration) { archRunaheadIdle = d }(archRunaheadIdle)
	archRunaheadIdle = time.Minute
	bra := NewBlockReadAheader()
	bra.SetStateCache(stateCache)
	bra.SetRunaheadConfig(chain.TestChainOsakaConfig)
	require.NoError(t, bra.runahead(ctx, db, header, types.Transactions{txn}))

	for n, want := range map[byte][]byte{7: {1}, 8: {2}} {
		cached, ok := stateCache.View(nil).Get(kv.StorageDomain, slotKey(n))
		require.True(t, ok, "slot %d must be prefetched", n)
		require.True(t, bytes.Equal(want, cached))
	}
}
