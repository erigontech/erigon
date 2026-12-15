package stagedsync

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

// feePolicyResult is the result of tx txIndex of block 1, ready for calcFees.
func feePolicyResult(txIndex int, res evmtypes.ExecutionResult, coinbase accounts.Address, policy evmtypes.FeePolicy) *execResult {
	task := &exec.TxTask{
		BlockContext: &exec.BlockContext{
			Header:          &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000},
			Config:          chain.TestChainBerlinConfig,
			EvmBlockContext: evmtypes.BlockContext{BlockNumber: 1},
		},
		TxNum:   uint64(txIndex) + 1,
		TxIndex: txIndex,
	}
	return &execResult{TxResult: &exec.TxResult{
		TxTask:          task,
		ExecutionResult: res,
		Coinbase:        coinbase,
		FeePolicy:       policy,
		TxOut:           &state.WriteSet{},
	}}
}

// applyBlobTx runs one blob transaction on a Cancun chain, crediting the fees directly
// (serial) or leaving them to calcFees (deferred).
func applyBlobTx(t *testing.T, policy evmtypes.FeePolicy, coinbase, recipient accounts.Address, recipientBal uint64, deferred bool) (*evmtypes.ExecutionResult, *state.TransactionState, *chain.Rules) {
	t.Helper()
	cfg := chain.AllProtocolChanges.Copy()
	cfg.PragueTime, cfg.OsakaTime, cfg.AmsterdamTime, cfg.BogotaTime = nil, nil, nil, nil
	sender := accounts.InternAddress(common.HexToAddress("0x1000"))
	target := accounts.InternAddress(common.HexToAddress("0x2000"))

	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
	require.NoError(t, ts.SetBalance(recipient, *uint256.NewInt(recipientBal), tracing.BalanceChangeUnspecified))
	evm := vm.NewEVM(evmtypes.BlockContext{
		CanTransfer: protocol.CanTransfer,
		Transfer:    misc.Transfer,
		GasLimit:    30_000_000,
		Coinbase:    coinbase,
		FeePolicy:   policy,
	}, evmtypes.TxContext{}, ts, cfg, vm.Config{NoBaseFee: true})
	evm.Context.BaseFee.SetUint64(2)
	evm.Context.BlobBaseFee.SetUint64(7)

	msg := types.NewMessage(sender, target, 0, new(uint256.Int), 100_000,
		uint256.NewInt(5), uint256.NewInt(11), uint256.NewInt(3),
		nil, nil, true, true, true, false, uint256.NewInt(13))
	msg.SetBlobVersionedHashes([]common.Hash{{1}})
	apply := protocol.ApplyMessage
	if deferred {
		apply = protocol.ApplyMessageNoFeeBurnOrTip
	}
	res, err := apply(evm, msg, protocol.NewGasPool(30_000_000, params.GasPerBlob), true, false, nil)
	require.NoError(t, err)
	require.NoError(t, res.Err)
	return res, ts, evm.ChainRules()
}

func TestCalcFees_FeePolicyMatchesSerialCredit(t *testing.T) {
	t.Parallel()
	const recipientBal = 1_000
	for _, tc := range []struct {
		name    string
		blobFee bool
	}{
		{name: "tip to policy recipient"},
		{name: "tip and blob fee to policy recipient", blobFee: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			coinbase := fAddr("coinbase")
			recipient := fAddr("system")
			policy := evmtypes.FeePolicy{TipRecipient: recipient}
			if tc.blobFee {
				policy.BlobFeeRecipient = recipient
			}

			serial, serialState, _ := applyBlobTx(t, policy, coinbase, recipient, recipientBal, false)
			serialBal, err := serialState.GetBalance(recipient)
			require.NoError(t, err)
			coinbaseBal, err := serialState.GetBalance(coinbase)
			require.NoError(t, err)
			require.True(t, coinbaseBal.IsZero())

			deferred, _, rules := applyBlobTx(t, policy, coinbase, recipient, recipientBal, true)
			require.False(t, deferred.FeeTipped.IsZero())
			require.False(t, deferred.FeeBlob.IsZero())
			require.Equal(t, serial.FeeTipped, deferred.FeeTipped)

			want := *uint256.NewInt(recipientBal)
			want.Add(&want, &deferred.FeeTipped)
			if tc.blobFee {
				want.Add(&want, &deferred.FeeBlob)
			}
			require.Equal(t, want, serialBal)

			reader := newMapStateReader()
			reader.accounts[recipient] = fMakeAccount(recipientBal, 0)
			result := feePolicyResult(0, *deferred, coinbase, policy)
			writes, err := result.calcFees(result.TxTask, state.NewVersionMap(nil), reader, rules)
			require.NoError(t, err)
			credit := findBalance(writes, recipient)
			require.NotNil(t, credit)
			require.Equal(t, serialBal, credit.Val)
			require.Nil(t, findBalance(writes, coinbase))
		})
	}
}

func TestCalcFees_FeePolicyCreditVisibleToLaterTx(t *testing.T) {
	t.Parallel()
	rules := &chain.Rules{IsSpuriousDragon: true, IsLondon: true, IsCancun: true}
	coinbase := fAddr("coinbase")
	recipient := fAddr("system")
	policy := evmtypes.FeePolicy{TipRecipient: recipient, BlobFeeRecipient: recipient}
	fees := evmtypes.ExecutionResult{FeeTipped: *uint256.NewInt(300), FeeBlob: *uint256.NewInt(70)}
	reader := newMapStateReader()
	reader.accounts[recipient] = fMakeAccount(1_000, 0)
	versionMap := state.NewVersionMap(nil)

	balanceAt := func(txIndex int) uint256.Int {
		ts := state.NewWithVersionMap(reader, versionMap)
		t.Cleanup(ts.Close)
		ts.WithTxContext(1, txIndex)
		bal, err := ts.GetBalance(recipient)
		require.NoError(t, err)
		return bal
	}

	first := feePolicyResult(0, fees, coinbase, policy)
	writes, err := first.calcFees(first.TxTask, versionMap, reader, rules)
	require.NoError(t, err)
	versionMap.FlushWrites(writes, true)
	require.Equal(t, *uint256.NewInt(1_370), balanceAt(1))

	second := feePolicyResult(1, fees, coinbase, policy)
	second.TxOut.SetBalance(recipient, &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: recipient, Path: state.BalancePath, Version: second.TxTask.Version()},
		Val:         *uint256.NewInt(1_270),
	})
	versionMap.FlushWrites(second.TxOut, true)
	writes, err = second.calcFees(second.TxTask, versionMap, reader, rules)
	require.NoError(t, err)
	versionMap.FlushWrites(writes, true)
	require.Equal(t, *uint256.NewInt(1_640), balanceAt(2))
}

func TestCalcFees_FeePolicyBlobRecipient(t *testing.T) {
	t.Parallel()
	rules := &chain.Rules{IsSpuriousDragon: true, IsLondon: true, IsCancun: true}
	coinbase := fAddr("coinbase")
	recipient := fAddr("system")
	for _, tc := range []struct {
		name    string
		policy  evmtypes.FeePolicy
		wantErr bool
	}{
		{name: "blob recipient differs from tip recipient", policy: evmtypes.FeePolicy{TipRecipient: recipient, BlobFeeRecipient: fAddr("other")}, wantErr: true},
		{name: "blob recipient differs from coinbase tip", policy: evmtypes.FeePolicy{BlobFeeRecipient: recipient}, wantErr: true},
		{name: "blob recipient is the coinbase tip recipient", policy: evmtypes.FeePolicy{BlobFeeRecipient: coinbase}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fees := evmtypes.ExecutionResult{FeeTipped: *uint256.NewInt(300), FeeBlob: *uint256.NewInt(70)}
			result := feePolicyResult(0, fees, coinbase, tc.policy)
			writes, err := result.calcFees(result.TxTask, state.NewVersionMap(nil), newMapStateReader(), rules)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, *uint256.NewInt(370), findBalance(writes, coinbase).Val)
		})
	}
}

func TestIsFeeRecipient_FeePolicyTipRecipient(t *testing.T) {
	t.Parallel()
	coinbase := fAddr("coinbase")
	recipient := fAddr("system")
	burnt := fAddr("burntcontract")
	for _, tc := range []struct {
		name   string
		policy evmtypes.FeePolicy
		addr   accounts.Address
		want   bool
	}{
		{name: "policy tip recipient", policy: evmtypes.FeePolicy{TipRecipient: recipient}, addr: recipient, want: true},
		{name: "burnt contract", policy: evmtypes.FeePolicy{TipRecipient: recipient}, addr: burnt, want: true},
		{name: "unrelated address", policy: evmtypes.FeePolicy{TipRecipient: recipient}, addr: fAddr("other")},
		{name: "no policy", addr: recipient},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			result := feePolicyResult(0, evmtypes.ExecutionResult{BurntContractAddress: burnt}, coinbase, tc.policy)
			be := &blockExecutor{coinbase: coinbase}
			require.Equal(t, tc.want, be.isFeeRecipient(result)(tc.addr))
		})
	}
}
