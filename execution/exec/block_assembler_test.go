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

package exec

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// TestBlockAssemblerMinTxGasEarlyExit pins the early-exit threshold in
// AddTransactions either side of Amsterdam, and pins it to the execution
// dimension alone. Every case uses a zero-value self-transfer so its intrinsic
// gas is exactly the fork minimum.
func TestBlockAssemblerMinTxGasEarlyExit(t *testing.T) {
	t.Parallel()

	privateKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(privateKey.PublicKey)
	senderAcc := accounts.InternAddress(sender)
	engine := merge.NewFaker(ethash.NewFaker())

	makeConfig := func(amsterdam bool) *chain.Config {
		cfg := chain.AllProtocolChanges.Copy()
		if amsterdam {
			cfg.AmsterdamTime = common.NewUint64(0)
		} else {
			cfg.AmsterdamTime = nil
		}
		return cfg
	}

	const blockGasLimit = 100_000

	tests := []struct {
		name          string
		amsterdam     bool
		gasUsed       uint64 // execution gas already consumed; remaining = blockGasLimit - gasUsed
		stateGasUsed  uint64 // state gas already consumed
		wantEarlyExit bool
		wantPacked    int
	}{
		// Pre-Amsterdam: threshold is params.TxGas (21,000).
		{"pre-Amsterdam/exec=20999/exits", false, 79_001, 0, true, 0},
		{"pre-Amsterdam/exec=21000/continues", false, 79_000, 0, false, 1},
		// Paired with post-Amsterdam/exec=15000: same gas, different fork,
		// different outcome.
		{"pre-Amsterdam/exec=15000/exits", false, 85_000, 0, true, 0},
		// The state dimension is never consumed pre-Amsterdam.
		{"pre-Amsterdam/stateExhausted/continues", false, 79_000, 88_001, false, 1},

		// Post-Amsterdam: threshold is params.TxBaseEIP2780 (12,000).
		{"post-Amsterdam/exec=11999/exits", true, 88_001, 0, true, 0},
		{"post-Amsterdam/exec=12000/continues", true, 88_000, 0, false, 1},
		{"post-Amsterdam/exec=15000/continues", true, 85_000, 0, false, 1},
		// Exec plentiful, state exhausted: the scan continues and this
		// transaction is rejected on its own state-gas contribution.
		{"post-Amsterdam/stateExhausted/noEarlyExit", true, 50_000, 88_001, false, 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			chainCfg := makeConfig(tc.amsterdam)

			var txGasLimit uint64
			if tc.amsterdam {
				txGasLimit = params.TxBaseEIP2780
			} else {
				txGasLimit = params.TxGas
			}

			header := &types.Header{
				Number:   *uint256.NewInt(1),
				Time:     1000,
				GasLimit: blockGasLimit,
			}
			block := &AssembledBlock{Header: header}
			ba := NewBlockAssembler(AssemblerCfg{ChainConfig: chainCfg, Engine: engine}, block)
			ba.gasUsed.BlockExecution = tc.gasUsed
			ba.gasUsed.BlockState = tc.stateGasUsed

			ts := state.New(state.NewNoopReader())
			require.NoError(t, ts.AddBalance(senderAcc, *uint256.NewInt(1_000_000_000_000_000_000), tracing.BalanceChangeUnspecified))

			signer := types.MakeSigner(chainCfg, 1, 1000)
			to := sender
			tx, err := types.SignNewTx(privateKey, *signer, &types.LegacyTx{
				CommonTx: types.CommonTx{
					Nonce:    0,
					To:       &to,
					GasLimit: txGasLimit,
				},
			})
			require.NoError(t, err)

			logs, done, err := ba.AddTransactions(
				context.Background(),
				nil,
				types.Transactions{tx},
				accounts.NilAddress,
				&vm.Config{NoBaseFee: true},
				ts,
				nil,
				"test",
				log.Root(),
			)
			require.NoError(t, err)

			if tc.wantEarlyExit {
				require.True(t, done, "expected early exit (done=true)")
				require.Empty(t, logs, "no logs on early exit")
			} else {
				require.False(t, done, "expected loop to continue past gas check")
			}
			require.Len(t, ba.Txns, tc.wantPacked)
		})
	}
}

func leaveBALItems(ba *BlockAssembler, items uint64) {
	reserve := types.BalMaxItems(ba.Header.GasLimit, ba.cfg.ChainConfig.IsBogota(ba.Header.Time)) - items
	ba.balBuilder.Reserve(ba.cfg.ChainConfig.GetWithdrawalRequestContract(), uint256.Int{}, reserve-1)
}

func TestBlockAssemblerBALLimitFromBogota(t *testing.T) {
	const gasLimit = 1_000_000
	// One address and reservedSlots slots exceed gasLimit/BalItemCost but fit the Bogota allowance.
	const reservedSlots = gasLimit/types.BalItemCost + 100
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	senderAcc := accounts.InternAddress(sender)
	engine := merge.NewFaker(ethash.NewFaker())
	defer engine.Close()
	for _, tc := range []struct {
		name     string
		bogota   bool
		wantTxns int
	}{
		{"pre-Bogota", false, 0},
		{"Bogota", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := chain.AllProtocolChanges.Copy()
			cfg.BogotaTime = nil
			if tc.bogota {
				cfg.BogotaTime = common.NewUint64(0)
			}
			signer := types.LatestSignerForChainID(cfg.ChainID)
			tx, err := types.SignNewTx(key, *signer, &types.LegacyTx{
				CommonTx: types.CommonTx{To: &sender, GasLimit: params.TxBaseEIP2780},
			})
			require.NoError(t, err)
			header := &types.Header{Number: *uint256.NewInt(1), Coinbase: sender, GasLimit: gasLimit}
			ba := NewBlockAssembler(AssemblerCfg{ChainConfig: cfg, Engine: engine}, &AssembledBlock{Header: header})
			ts := state.New(state.NewNoopReader()).WithTxContext(1, -1)
			defer ts.Close()
			require.NoError(t, ts.AddBalance(senderAcc, *uint256.NewInt(common.Ether), tracing.BalanceChangeUnspecified))
			writes, err := ts.FinalizedWrites(ba.blockRules)
			require.NoError(t, err)
			ba.balBuilder = state.NewBlockAccessListBuilder()
			ba.recordPhase(ts, writes)
			ba.balBuilder.Reserve(accounts.InternAddress(common.Address{1}), uint256.Int{}, reservedSlots)

			_, stopped, err := ba.AddTransactions(t.Context(), nil, types.Transactions{tx},
				senderAcc, &vm.Config{NoBaseFee: true}, ts, nil, "test", log.Root())
			require.NoError(t, err)
			require.Equal(t, !tc.bogota, stopped)
			require.Len(t, ba.Txns, tc.wantTxns)
		})
	}
}

func TestBlockAssemblerRestoresGasAfterBALRejection(t *testing.T) {
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(0)
	cfg.BlobSchedule = map[string]*params.BlobConfig{
		"gloas": {Target: 1, Max: 1, BaseFeeUpdateFraction: params.DefaultPragueBlobConfig.BaseFeeUpdateFraction},
	}
	engine := merge.NewFaker(ethash.NewFaker())
	defer engine.Close()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	senderAcc := accounts.InternAddress(sender)
	signer := types.LatestSignerForChainID(cfg.ChainID)

	// Both transfers reserve the full execution and state gas budgets and the only blob.
	// A transfer to a new account consumes all three kinds of gas and needs one extra BAL item.
	const gasLimit = 1_000_000
	transfer := func(to common.Address) types.Transaction {
		tx, err := types.SignNewTx(key, *signer, &types.BlobTx{
			DynamicFeeTransaction: types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{To: &to, Value: *uint256.NewInt(1), GasLimit: gasLimit},
				ChainID:  *cfg.ChainID,
				TipCap:   *uint256.NewInt(1),
				FeeCap:   *uint256.NewInt(2),
			},
			MaxFeePerBlobGas:    *uint256.NewInt(1),
			BlobVersionedHashes: []common.Hash{{1}},
		})
		require.NoError(t, err)
		return tx
	}
	toNewAccount, toSelf := transfer(common.Address{1}), transfer(sender)
	for _, tc := range []struct {
		name          string
		items         uint64
		reserveSender bool
		want          types.Transaction
	}{
		{"both addresses fit", 2, false, toNewAccount},
		{"only sender fits", 1, false, toSelf},
		{"reservation at limit includes sender", 1, true, toSelf},
		{"reservation exceeds limit", 0, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := &types.Header{
				Number: *uint256.NewInt(1), Coinbase: sender, GasLimit: gasLimit,
				BaseFee: uint256.NewInt(1), ExcessBlobGas: new(uint64), BlobGasUsed: new(uint64),
			}
			ba := NewBlockAssembler(AssemblerCfg{ChainConfig: cfg, Engine: engine}, &AssembledBlock{Header: header})
			ts := state.New(state.NewNoopReader()).WithTxContext(1, -1)
			defer ts.Close()
			require.NoError(t, ts.AddBalance(senderAcc, *uint256.NewInt(common.Ether), tracing.BalanceChangeUnspecified))
			writes, err := ts.FinalizedWrites(ba.blockRules)
			require.NoError(t, err)
			ba.balBuilder = state.NewBlockAccessListBuilder()
			ba.recordPhase(ts, writes)
			leaveBALItems(ba, tc.items)
			if tc.reserveSender {
				ba.balBuilder.Reserve(senderAcc, uint256.Int{}, 0)
			}

			_, stopped, err := ba.AddTransactions(t.Context(), nil, types.Transactions{toNewAccount, toSelf},
				senderAcc, &vm.Config{}, ts, nil, "test", log.Root())
			require.NoError(t, err)
			if tc.want == nil {
				require.True(t, stopped)
				require.Zero(t, ba.BALRejectedGas())
				require.Empty(t, ba.Txns)
				return
			}
			require.Len(t, ba.Txns, 1)
			require.Equal(t, tc.want.Hash(), ba.Txns[0].Hash())
		})
	}
}

func TestBlockAssemblerExplicitListLimits(t *testing.T) {
	for _, tc := range []struct {
		name     string
		gasLimit uint64
		dataSize int
		wantErr  string
	}{
		{name: "gas", gasLimit: params.TxGas, wantErr: protocol.ErrGasLimitReached.Error()},
		{name: "RLP size", gasLimit: 2 * params.TxGas, dataSize: params.MaxRlpBlockSize, wantErr: "exceeds block RLP size limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := chain.TestChainOsakaConfig.Copy()
			header := &types.Header{Number: *uint256.NewInt(1), Time: 1000, GasLimit: tc.gasLimit}
			engine := merge.NewFaker(ethash.NewFaker())
			defer engine.Close()
			ba := NewBlockAssembler(AssemblerCfg{
				ChainConfig: config, Engine: engine, RequireAllTransactions: true,
			}, &AssembledBlock{Header: header})
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			sender := crypto.PubkeyToAddress(key.PublicKey)
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			require.NoError(t, ts.AddBalance(accounts.InternAddress(sender), *uint256.NewInt(1_000_000_000_000_000_000), tracing.BalanceChangeUnspecified))
			signer := types.MakeSigner(config, header.Number.Uint64(), header.Time)
			txns := make(types.Transactions, 2)
			for i := range txns {
				var data []byte
				if i == 1 {
					data = make([]byte, tc.dataSize)
				}
				txns[i], err = types.SignTx(types.NewTransaction(uint64(i), sender, uint256.NewInt(0), params.TxGas, uint256.NewInt(0), data), *signer, key)
				require.NoError(t, err)
			}

			_, done, err := ba.AddTransactions(t.Context(), nil, txns, accounts.NilAddress,
				&vm.Config{NoBaseFee: true}, ts, nil, "test", log.Root())
			require.EqualError(t, err, fmt.Sprintf("transaction 1 (%s): %s", txns[1].Hash(), tc.wantErr))
			require.True(t, done)
			require.Equal(t, txns[:1], ba.Txns)
		})
	}
}

func TestBlockAssemblerStopsOnReadError(t *testing.T) {
	config := chain.TestChainOsakaConfig
	engine := merge.NewFaker(ethash.NewFaker())
	defer engine.Close()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	header := &types.Header{Number: *uint256.NewInt(3), Time: 1000, GasLimit: 1_000_000}
	code := []byte{byte(vm.PUSH1), 1, byte(vm.BLOCKHASH), byte(vm.STOP)}
	txn, err := types.SignTx(types.NewContractCreation(0, uint256.NewInt(0), 100_000, uint256.NewInt(0), code), *types.MakeSigner(config, 3, 1000), key)
	require.NoError(t, err)
	readErr := errors.New("header read failed")
	for _, requireAll := range []bool{false, true} {
		t.Run(fmt.Sprintf("RequireAllTransactions=%t", requireAll), func(t *testing.T) {
			ba := NewBlockAssembler(AssemblerCfg{ChainConfig: config, Engine: engine, RequireAllTransactions: requireAll}, &AssembledBlock{Header: header})
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			getHeader := func(common.Hash, uint64) (*types.Header, error) { return nil, readErr }
			_, done, err := ba.AddTransactions(t.Context(), getHeader, types.Transactions{txn}, accounts.NilAddress,
				&vm.Config{NoBaseFee: true}, ts, nil, "test", log.Root())
			require.ErrorIs(t, err, readErr)
			require.NotContains(t, err.Error(), txn.Hash().String())
			require.True(t, done)
			require.Empty(t, ba.Txns)
		})
	}
}

func TestBlockAssemblerInterrupt(t *testing.T) {
	for _, tc := range []struct {
		name        string
		batchSize   int
		requireAll  bool
		cancel      bool
		wantPacked  int
		wantStopped bool
	}{
		{name: "explicit list finishes", batchSize: 3, requireAll: true, wantPacked: 3},
		{name: "explicit list honors cancellation", batchSize: 3, requireAll: true, cancel: true, wantPacked: 1, wantStopped: true},
		{name: "pool selection honors stop", batchSize: 3, wantPacked: 2, wantStopped: true},
		{name: "pool selection honors stop across batches", batchSize: 1, wantPacked: 2, wantStopped: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				config := chain.TestChainOsakaConfig.Copy()
				header := &types.Header{Number: *uint256.NewInt(1), Time: 1000, GasLimit: 100_000}
				engine := merge.NewFaker(ethash.NewFaker())
				defer engine.Close()
				ba := NewBlockAssembler(AssemblerCfg{
					ChainConfig: config, Engine: engine, RequireAllTransactions: tc.requireAll,
				}, &AssembledBlock{Header: header})
				key, err := crypto.GenerateKey()
				require.NoError(t, err)
				sender := crypto.PubkeyToAddress(key.PublicKey)
				ts := state.New(state.NewNoopReader())
				defer ts.Close()
				require.NoError(t, ts.AddBalance(accounts.InternAddress(sender), *uint256.NewInt(1_000_000_000_000_000_000), tracing.BalanceChangeUnspecified))
				signer := types.MakeSigner(config, header.Number.Uint64(), header.Time)
				txns := make(types.Transactions, 3)
				for i := range txns {
					txns[i], err = types.SignTx(types.NewTransaction(uint64(i), sender, uint256.NewInt(0), params.TxGas, uint256.NewInt(0), nil), *signer, key)
					require.NoError(t, err)
				}
				vmConfig := &vm.Config{NoBaseFee: true, Tracer: &tracing.Hooks{
					OnTxEnd: func(_ *types.Receipt, err error) {
						require.NoError(t, err)
						time.Sleep(250 * time.Millisecond)
						if tc.cancel {
							cancel()
						}
					},
				}}
				var interrupt atomic.Bool
				interrupt.Store(true)
				var stopped bool
				for batch := range slices.Chunk(txns, tc.batchSize) {
					_, stopped, err = ba.AddTransactions(ctx, nil, batch, accounts.NilAddress, vmConfig, ts, &interrupt, "test", log.New())
					if err != nil || stopped {
						break
					}
				}
				if tc.cancel {
					require.ErrorIs(t, err, common.ErrStopped)
				} else {
					require.NoError(t, ctx.Err())
					require.NoError(t, err)
				}
				require.Equal(t, tc.wantStopped, stopped)
				require.Equal(t, txns[:tc.wantPacked], ba.Txns)
			})
		})
	}
}

// A versioned (Amsterdam) block assembler must remove a touched empty account
// before the next tx: a later EIP-7702 authorization by that account must cost
// the same as for an absent one.
func TestBlockAssemblerRemovesTouchedEmptyAccountBeforeNextTx(t *testing.T) {
	touchKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	setCodeKey, err := crypto.HexToECDSA("9a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	require.NoError(t, err)
	senders := []common.Address{crypto.PubkeyToAddress(touchKey.PublicKey), crypto.PubkeyToAddress(setCodeKey.PublicKey)}
	authorityKey, err := crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	require.NoError(t, err)
	authority := crypto.PubkeyToAddress(authorityKey.PublicKey)

	config := chain.TestChainOsakaConfig.Copy()
	config.AmsterdamTime = common.NewUint64(0)
	signer := types.LatestSignerForChainID(config.ChainID)
	gasPrice := uint256.NewInt(10_000_000_000)
	auth, err := types.SignAuthorization(authorityKey, *config.ChainID, common.HexToAddress("0xcafe"), 0)
	require.NoError(t, err)
	to := common.HexToAddress("0xbeef")

	setCodeGasUsed := func(withEmptyAuthority bool) uint64 {
		ctx := context.Background()
		logger := log.New()
		db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
		require.NoError(t, db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
			domains, err := execctx.NewSharedDomains(ctx, tx, logger)
			if err != nil {
				return err
			}
			defer domains.Close()
			domains.SetTxNum(1)
			put := func(addr common.Address, acc accounts.Account) error {
				return domains.DomainPut(kv.AccountsDomain, tx, addr[:], accounts.SerialiseV3(&acc), 1, nil)
			}
			for _, sender := range senders {
				acc := accounts.NewAccount()
				acc.Balance = *uint256.NewInt(1_000_000_000_000_000_000)
				if err := put(sender, acc); err != nil {
					return err
				}
			}
			if withEmptyAuthority {
				if err := put(authority, accounts.NewAccount()); err != nil {
					return err
				}
			}
			if err := rawdbv3.TxNums.Append(tx, 0, 1); err != nil {
				return err
			}
			return domains.Flush(ctx, tx)
		}))

		tx, err := db.BeginTemporalRo(ctx)
		require.NoError(t, err)
		defer tx.Rollback()
		domains, err := execctx.NewSharedDomains(ctx, tx, logger)
		require.NoError(t, err)
		defer domains.Close()
		domains.SetTxNum(2)
		ts := state.New(state.NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
		defer ts.Close()
		ts.WithTxContext(1, -1)

		header := types.NewEmptyHeaderForAssembling()
		header.Coinbase = common.Address{1}
		header.Number = *uint256.NewInt(1)
		header.GasLimit = 30_000_000
		header.Time = 12
		header.BaseFee = uint256.NewInt(1_000_000_000)
		excessBlobGas := uint64(0)
		header.ExcessBlobGas = &excessBlobGas
		header.BlobGasUsed = new(uint64)
		header.ParentBeaconBlockRoot = &common.Hash{}
		slot := uint64(1)
		header.SlotNumber = &slot

		engine := merge.New(ethash.NewFaker())
		defer engine.Close()
		ba := NewBlockAssembler(AssemblerCfg{ChainConfig: config, Engine: engine}, &AssembledBlock{
			Header: header, Uncles: []*types.Header{}, Txns: types.Transactions{}, Receipts: types.Receipts{}, Withdrawals: []*types.Withdrawal{},
		})
		require.True(t, ba.HasBAL())
		require.NoError(t, ba.Initialize(ts, tx, logger))

		touch, err := types.SignTx(types.NewTransaction(0, authority, uint256.NewInt(0), 100_000, gasPrice, nil), *signer, touchKey)
		require.NoError(t, err)
		setCode, err := types.SignTx(&types.SetCodeTransaction{
			DynamicFeeTransaction: types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{Nonce: 0, GasLimit: 500_000, To: &to},
				ChainID:  *config.ChainID,
				TipCap:   *gasPrice,
				FeeCap:   *gasPrice,
			},
			Authorizations: []types.Authorization{auth},
		}, *signer, setCodeKey)
		require.NoError(t, err)
		_, _, err = ba.AddTransactions(ctx, nil, types.Transactions{touch, setCode}, accounts.InternAddress(header.Coinbase), &vm.Config{}, ts, nil, "test", logger)
		require.NoError(t, err)
		require.Len(t, ba.Receipts, 2)
		return ba.Receipts[1].GasUsed
	}
	require.Equal(t, setCodeGasUsed(false), setCodeGasUsed(true))
}

func TestBlockAssemblerLimitsBALRejectionsAcrossBatches(t *testing.T) {
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(0)
	engine := merge.NewFaker(ethash.NewFaker())
	defer engine.Close()
	ts := state.New(state.NewNoopReader())
	defer ts.Close()

	// Each self-transfer uses half its gas limit and touches a different sender.
	signer := types.LatestSignerForChainID(cfg.ChainID)
	txns := make(types.Transactions, 4)
	for i := range txns {
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		sender := crypto.PubkeyToAddress(key.PublicKey)
		txns[i], err = types.SignNewTx(key, *signer, &types.LegacyTx{
			CommonTx: types.CommonTx{To: &sender, GasLimit: 2 * params.TxBaseEIP2780},
		})
		require.NoError(t, err)
	}
	header := &types.Header{Number: *uint256.NewInt(1), Coinbase: *txns[0].GetTo(), GasLimit: 3 * params.TxBaseEIP2780}
	ba := NewBlockAssembler(AssemblerCfg{ChainConfig: cfg, Engine: engine}, &AssembledBlock{Header: header})
	ba.balBuilder = state.NewBlockAccessListBuilder()
	ba.balBuilder.Add(-1, state.ReadSet{}, nil)
	leaveBALItems(ba, 1)

	// Only the first sender fits. Three rejections consume one block of execution gas.
	add := func(batch types.Transactions) bool {
		t.Helper()
		_, done, err := ba.AddTransactions(t.Context(), nil, batch, accounts.InternAddress(header.Coinbase),
			&vm.Config{NoBaseFee: true}, ts, nil, "test", log.Root())
		require.NoError(t, err)
		require.Equal(t, txns[:1], ba.Txns)
		require.Equal(t, params.TxBaseEIP2780, ba.CumulativeGasUsed().BlockExecution)
		return done
	}
	require.False(t, add(txns[:3]))
	require.True(t, add(txns[3:]))
}

func TestBlockAssemblerFinalizationBALReserve(t *testing.T) {
	t.Run("default addresses", func(t *testing.T) {
		checkFinalizationBALReserve(t, chainspec.DeveloperGenesisBlock())
	})
	t.Run("PQ address overrides", func(t *testing.T) {
		genesis := chainspec.DeveloperGenesisBlock()
		genesis.Config.ValidatorPQRegistrationContract = &common.Address{0xa1}
		genesis.Config.BuilderPQRegistrationContract = &common.Address{0xb1}
		checkFinalizationBALReserve(t, genesis)
	})
}

func checkFinalizationBALReserve(t *testing.T, genesis *types.Genesis) {
	t.Helper()
	genesis.GasLimit = 20_000_000
	cfg := genesis.Config
	cfg.AmsterdamTime = common.NewUint64(0)
	cfg.BogotaTime = common.NewUint64(1)
	genesis.Alloc[cfg.GetValidatorPQRegistrationContract().Value()] = types.GenesisAccount{Nonce: 1, Code: misc.ValidatorPQRegistrationRequestCode}
	genesis.Alloc[cfg.GetBuilderPQRegistrationContract().Value()] = types.GenesisAccount{Nonce: 1, Code: misc.BuilderPQRegistrationRequestCode}
	for _, addr := range []accounts.Address{
		cfg.GetWithdrawalRequestContract(), cfg.GetConsolidationRequestContract(),
		cfg.GetBuilderDepositContract(), cfg.GetBuilderExitContract(),
		cfg.GetValidatorPQRegistrationContract(), cfg.GetBuilderPQRegistrationContract(),
	} {
		queue := genesis.Alloc[addr.Value()]
		// Start at request 5 with enough queued requests to reach every dequeue limit.
		queue.Storage = map[common.Hash]common.Hash{{31: 2}: {31: 5}, {31: 3}: common.HexToHash("0x800")}
		genesis.Alloc[addr.Value()] = queue
	}
	parent, parentState, err := genesiswrite.GenesisToBlock(genesis)
	require.NoError(t, err)
	defer parentState.Close()
	_, tx := temporaltest.NewTestTx(t)
	require.NoError(t, genesiswrite.WriteGenesisBesideState(parent, tx, genesis))
	ts := state.New(parentState.VersionMap().View(1, parentState.StateReader()))
	defer ts.Close()

	withdrawals := make([]*types.Withdrawal, 16)
	for i := range withdrawals {
		withdrawals[i] = &types.Withdrawal{Index: hexutil.Uint64(i), Address: common.Address{1, byte(i)}, Amount: 1}
	}
	header := types.NewEmptyHeaderForAssembling()
	header.ParentHash = parent.Hash()
	header.Number.SetUint64(1)
	header.Time = *cfg.BogotaTime
	header.GasLimit = genesis.GasLimit
	header.BaseFee = parent.BaseFee()
	header.ParentBeaconBlockRoot = &common.Hash{}
	header.BlobGasUsed, header.ExcessBlobGas = new(uint64), new(uint64)
	header.SlotNumber = common.NewUint64(1)
	engine := merge.NewFaker(ethash.NewFaker())
	defer engine.Close()
	ba := NewBlockAssembler(AssemblerCfg{ChainConfig: cfg, Engine: engine}, &AssembledBlock{Header: header, Withdrawals: withdrawals})
	require.NoError(t, ba.Initialize(ts, tx, log.Root()))
	before := ba.balBuilder.ItemCount()
	reserved := ba.balBuilder.ReservedItems()

	// Validator request 5 starts at slot 4 + 5*5. Slot 28 was already dequeued.
	validator := cfg.GetValidatorPQRegistrationContract()
	var reads state.ReadSet
	reads.SetStorage(validator, accounts.InternKey(common.Hash{31: 29}), state.VersionedRead[uint256.Int]{})
	require.True(t, ba.balBuilder.CanAdd(reads, nil, before+reserved))
	reads.SetStorage(validator, accounts.InternKey(common.Hash{31: 28}), state.VersionedRead[uint256.Int]{})
	require.False(t, ba.balBuilder.CanAdd(reads, nil, before+reserved))

	_, err = ba.AssembleBlock(ts, tx, log.Root())
	require.NoError(t, err)
	require.Len(t, ba.Requests, 6)
	items := uint64(len(ba.BlockAccessList))
	for i := range ba.BlockAccessList {
		account := &ba.BlockAccessList[i]
		items += uint64(len(account.StorageReads) + len(account.StorageChanges))
	}
	require.Equal(t, items-before, reserved)
}

func TestAvailableRlpSpaceCoversFinalizedHeader(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		amsterdam bool
	}{
		{name: "osaka", amsterdam: false},
		{name: "amsterdam", amsterdam: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := chain.AllProtocolChanges.Copy()
			if !tc.amsterdam {
				cfg.AmsterdamTime = nil
			}
			beaconRoot := common.Hash{1}
			header := &types.Header{
				Number:                *uint256.NewInt(1),
				Time:                  1,
				GasLimit:              60_000_000,
				BaseFee:               uint256.NewInt(params.InitialBaseFee),
				BlobGasUsed:           new(uint64),
				ExcessBlobGas:         new(uint64),
				ParentBeaconBlockRoot: &beaconRoot,
			}
			if tc.amsterdam {
				header.SlotNumber = new(uint64)
			}
			mb := &AssembledBlock{Header: header, Withdrawals: []*types.Withdrawal{}}

			space := mb.AvailableRlpSpace(cfg)
			var txn types.Transaction
			for dataLen := space - 200; dataLen < space; dataLen++ {
				candidate := types.NewTransaction(0, common.Address{2}, uint256.NewInt(0), 50_000_000, uint256.NewInt(params.InitialBaseFee), make([]byte, dataLen))
				if post := mb.AvailableRlpSpace(cfg, candidate); post >= 0 && post < 8 {
					txn = candidate
					break
				}
			}
			require.NotNil(t, txn)
			require.GreaterOrEqual(t, mb.AvailableRlpSpace(cfg, txn), 0)
			mb.AddTxn(txn)

			header.GasUsed = 59_999_999
			*header.BlobGasUsed = cfg.GetMaxBlobGasPerBlock(header.Time)
			requestsHash := common.Hash{3}
			header.RequestsHash = &requestsHash
			if tc.amsterdam {
				balHash := common.Hash{4}
				header.BlockAccessListHash = &balHash
			}
			block := types.NewBlock(header, mb.Txns, nil, nil, mb.Withdrawals, nil)
			rawBlock := types.RawBlock{Header: block.Header(), Body: block.RawBody()}
			require.NoError(t, rawBlock.ValidateMaxRlpSize(cfg))
		})
	}
}
