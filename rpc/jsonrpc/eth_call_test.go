// Copyright 2024 The Erigon Authors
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

package jsonrpc

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"math/rand"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/nibbles"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/commitment/v2/branch"
	"github.com/erigontech/erigon/execution/commitment/v2/branchcache"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

func TestEstimateGas(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newTestEthAPIWithFilters(t, m)
	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	_, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From: &from,
		To:   &to,
	}, nil, nil, nil)
	require.NoError(t, err)
}

// TestEstimateGasBlockOverridesGasLimit verifies that blockOverrides.gasLimit is
// used as the binary-search ceiling rather than the on-chain header gas limit.
// A contract call is used to bypass the plain-transfer short-circuit path.
func TestEstimateGasBlockOverridesGasLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, bankAddr, contractAddr, _ := chainWithDeployedContract(t)
	api := newTestEthAPIWithFilters(t, m)

	callData := hexutil.Bytes(contractInvocationData(1))

	// Sanity check: without overrides the estimation succeeds.
	_, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From: &bankAddr,
		To:   &contractAddr,
		Data: &callData,
	}, nil, nil, nil)
	require.NoError(t, err)

	// Override gasLimit to below intrinsic gas (21000). The binary search ceiling
	// becomes 20999, so execution must fail regardless of the actual gas needed.
	lowGasLimit := hexutil.Uint64(params.TxGas - 1)
	_, err = api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From: &bankAddr,
		To:   &contractAddr,
		Data: &callData,
	}, nil, nil, &ethapi.BlockOverrides{GasLimit: &lowGasLimit})
	require.EqualError(t, err, fmt.Sprintf("gas required exceeds allowance (%d)", params.TxGas-1))
}

func TestEstimateGasBlockOverridesBlobBaseFee(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, bankAddr, contractAddr, _ := chainWithDeployedContractAndConfig(t, chain.AllProtocolChanges)
	api := newTestEthAPIWithFilters(t, m)

	callData := hexutil.Bytes(contractInvocationData(1))
	blobFeeCap := (*hexutil.U256)(uint256.NewInt(10))
	blobBaseFee := (*hexutil.U256)(uint256.NewInt(11))
	args := &ethapi.CallArgs{
		From:                &bankAddr,
		To:                  &contractAddr,
		Data:                &callData,
		MaxFeePerBlobGas:    blobFeeCap,
		BlobVersionedHashes: []common.Hash{{1}},
	}

	_, err := api.EstimateGas(context.Background(), args, nil, nil, nil)
	require.NoError(t, err)

	_, err = api.EstimateGas(context.Background(), args, nil, nil, &ethapi.BlockOverrides{BlobBaseFee: blobBaseFee})
	require.ErrorIs(t, err, protocol.ErrMaxFeePerBlobGas)
}

func TestEstimateGasBlockOverridesBlobBaseFeeSkipsZeroBlobFeeCap(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}

	m, bankAddr, contractAddr, _ := chainWithDeployedContractAndConfig(t, chain.AllProtocolChanges)
	api := newTestEthAPIWithFilters(t, m)

	callData := hexutil.Bytes(contractInvocationData(1))
	_, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From:                &bankAddr,
		To:                  &contractAddr,
		Data:                &callData,
		BlobVersionedHashes: []common.Hash{{1}},
	}, nil, nil, &ethapi.BlockOverrides{
		BlobBaseFee: (*hexutil.U256)(uint256.NewInt(11)),
	})
	require.NoError(t, err)
}

func TestEstimateGasBlobFeeOverflowIsInsufficientFunds(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, bankAddr, contractAddr, _ := chainWithDeployedContractAndConfig(t, chain.AllProtocolChanges)
	api := newTestEthAPIWithFilters(t, m)

	callData := hexutil.Bytes(contractInvocationData(1))
	// One blob takes 2^17 blob gas, so a fee cap of 2^239 makes the blob fee exactly 2^256.
	blobFeeCap := new(uint256.Int).Lsh(uint256.NewInt(1), 239)
	_, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From:                &bankAddr,
		To:                  &contractAddr,
		Data:                &callData,
		MaxFeePerGas:        (*hexutil.U256)(uint256.NewInt(1)),
		MaxFeePerBlobGas:    (*hexutil.U256)(blobFeeCap),
		BlobVersionedHashes: []common.Hash{{1}},
	}, nil, nil, nil)
	require.ErrorIs(t, err, protocol.ErrInsufficientFunds)
}

// TestEstimateGasEIP2780SubTxGasTransfers verifies that eth_estimateGas returns
// the true EIP-2780 cost for transfers that are cheaper than the legacy 21000,
// rather than clamping up to it: a self-transfer costs only TX_BASE (12000), and
// a zero-value no-data call to a distinct existing account costs TX_BASE +
// COLD_ACCOUNT_ACCESS (15000).
func TestEstimateGasEIP2780SubTxGasTransfers(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}

	m, bankAddr, _, receiverAddr := chainWithDeployedContractAndConfig(t, chain.AllProtocolChanges)
	api := newTestEthAPIWithFilters(t, m)

	// Self-transfer: TX_BASE only (12000), not clamped up to the legacy 21000.
	selfGas, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From: &bankAddr,
		To:   &bankAddr,
	}, nil, nil, nil)
	require.NoError(t, err)
	require.Equal(t, hexutil.Uint64(12_000), selfGas)

	// Zero-value no-data call to a distinct existing account: TX_BASE +
	// COLD_ACCOUNT_ACCESS (15000).
	distinctGas, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From: &bankAddr,
		To:   &receiverAddr,
	}, nil, nil, nil)
	require.NoError(t, err)
	require.Equal(t, hexutil.Uint64(15_000), distinctGas)
}

// A caller's gas cap is honoured once some transaction could fit under it,
// which after EIP-2780 starts at TX_BASE (12000) rather than 21000. A cap of
// 14000 must therefore bound a 15000-gas transfer instead of being dropped.
func TestEstimateGasEIP2780HonoursSubTxGasCap(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}

	m, bankAddr, _, receiverAddr := chainWithDeployedContractAndConfig(t, chain.AllProtocolChanges)
	api := newTestEthAPIWithFilters(t, m)

	gasCap := hexutil.Uint64(14_000)
	_, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From: &bankAddr,
		To:   &receiverAddr,
		Gas:  &gasCap,
	}, nil, nil, nil)
	require.ErrorContains(t, err, "gas required exceeds allowance (14000)")
}

// gasGuardCode succeeds only while more than 10000 gas remains, so its minimum
// viable gas limit is far above the gas a single unconstrained trial reports.
//
//	GAS; PUSH2 10000; LT; PUSH1 9; JUMPI; INVALID; JUMPDEST; STOP
var gasGuardCode = hexutil.Bytes(hexutil.MustDecode("0x5a61271010600957fe5b00"))

// TestEstimateGasStateOverrideFundsSender verifies the balance recap reads the
// overridden balance: a sender funded only by an override must not be rejected
// nor capped to an unusable allowance.
func TestEstimateGasStateOverrideFundsSender(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, _, _, receiverAddr := chainWithDeployedContract(t)
	api := newTestEthAPIWithFilters(t, m)

	poor := common.HexToAddress("0x00000000000000000000000000000000000000aa")
	balance := (*hexutil.U256)(uint256.NewInt(1e18))
	args := &ethapi.CallArgs{
		From:     &poor,
		To:       &receiverAddr,
		Value:    (*hexutil.U256)(uint256.NewInt(1)),
		GasPrice: (*hexutil.U256)(uint256.NewInt(1e9)),
	}
	overrides := &ethapi.StateOverrides{
		accounts.InternAddress(poor): {Balance: &balance},
	}

	historical := rpc.BlockNumberOrHashWithNumber(4)
	for _, at := range []*rpc.BlockNumberOrHash{nil, &historical} {
		gas, err := api.EstimateGas(context.Background(), args, at, overrides, nil)
		require.NoError(t, err)
		require.Equal(t, hexutil.Uint64(params.TxGas), gas)
	}
}

// TestEstimateGasStateOverrideCodeSkipsTransferShortcut verifies recipient code
// supplied by an override keeps the estimate out of the codeless-transfer
// shortcut, whose single trial at the ceiling would under-report the minimum.
func TestEstimateGasStateOverrideCodeSkipsTransferShortcut(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, bankAddr, _, _ := chainWithDeployedContract(t)
	api := newTestEthAPIWithFilters(t, m)

	target := common.HexToAddress("0x00000000000000000000000000000000000000cc")
	overrides := &ethapi.StateOverrides{
		accounts.InternAddress(target): {Code: &gasGuardCode},
	}

	args := &ethapi.CallArgs{From: &bankAddr, To: &target}
	historical := rpc.BlockNumberOrHashWithNumber(4)
	for _, at := range []*rpc.BlockNumberOrHash{nil, &historical} {
		gas, err := api.EstimateGas(context.Background(), args, at, overrides, nil)
		require.NoError(t, err)
		require.Greater(t, uint64(gas), params.TxGas+10_000)

		// The estimate has to be usable: below the guard's threshold the code hits
		// INVALID.
		_, err = ethCall(api, context.Background(), ethapi.CallArgs{
			From: &bankAddr,
			To:   &target,
			Gas:  &gas,
		}, at, overrides, nil)
		require.NoError(t, err)
	}
}

func TestEstimateGasStateOverrideClearedCodeKeepsTransferShortcut(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, bankAddr, contractAddr, _ := chainWithDeployedContract(t)
	api := newTestEthAPIWithFilters(t, m)

	noCode := hexutil.Bytes{}
	gas, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From: &bankAddr,
		To:   &contractAddr,
	}, nil, &ethapi.StateOverrides{
		accounts.InternAddress(contractAddr): {Code: &noCode},
	}, nil)
	require.NoError(t, err)
	require.Equal(t, hexutil.Uint64(params.TxGas), gas)
}

func TestEstimateGasTransferWithRefundedAuthorization(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	cfg := chain.AllProtocolChanges.Copy()
	cfg.AmsterdamTime = nil
	m, bankAddress, _, receiverAddress := chainWithDeployedContractAndConfig(t, cfg)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

	receiverKey, err := crypto.HexToECDSA("a71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f292")
	require.NoError(t, err)
	require.Equal(t, receiverAddress, crypto.PubkeyToAddress(receiverKey.PublicKey))
	auth, err := types.SignAuthorization(receiverKey, *uint256.MustFromBig(cfg.ChainID.ToBig()), common.HexToAddress("0x1234"), 0)
	require.NoError(t, err)

	recipient := common.HexToAddress("0x5678")
	args := ethapi.CallArgs{
		From:              &bankAddress,
		To:                &recipient,
		AuthorizationList: []types.JsonAuthorization{types.JsonAuthorization{}.FromAuthorization(auth)},
	}
	estimate, err := api.EstimateGas(context.Background(), &args, nil, nil, nil)
	require.NoError(t, err)
	require.GreaterOrEqual(t, uint64(estimate), params.TxGas+params.PerEmptyAccountCost)

	args.Gas = &estimate
	_, err = ethCall(api, context.Background(), args, nil, nil, nil)
	require.NoError(t, err, "a call with the estimated gas must pass the intrinsic gas check")
}

// TestEstimateGasStateOverrideAppliedToEveryTrial verifies every binary-search
// trial starts from the same overridden state: writing a fresh slot costs 20000
// only on clean state, so a write leaking from an earlier trial would let the
// search settle below the true minimum.
func TestEstimateGasStateOverrideAppliedToEveryTrial(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, bankAddr, _, _ := chainWithDeployedContract(t)
	api := newTestEthAPIWithFilters(t, m)

	// PUSH1 1; PUSH1 0; SSTORE; STOP
	sstoreCode := hexutil.Bytes(hexutil.MustDecode("0x600160005500"))
	target := common.HexToAddress("0x00000000000000000000000000000000000000dd")

	gas, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From: &bankAddr,
		To:   &target,
	}, nil, &ethapi.StateOverrides{
		accounts.InternAddress(target): {Code: &sstoreCode},
	}, nil)
	require.NoError(t, err)
	require.Greater(t, uint64(gas), params.TxGas+20_000)
}

// TestEstimateGasStateOverrideLowersSenderBalance verifies the balance recap
// also honours an override that takes funds away: the fundable allowance has to
// cap the ceiling even when the committed balance would cover the call.
func TestEstimateGasStateOverrideLowersSenderBalance(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, bankAddr, contractAddr, _ := chainWithDeployedContract(t)
	api := newTestEthAPIWithFilters(t, m)

	const feePerGas = 1e9
	const allowance = 25_000 // below what the contract call needs
	callData := hexutil.Bytes(contractInvocationData(1))
	args := &ethapi.CallArgs{
		From:     &bankAddr,
		To:       &contractAddr,
		Data:     &callData,
		GasPrice: (*hexutil.U256)(uint256.NewInt(feePerGas)),
	}

	// Sanity check: the committed balance funds the call.
	_, err := api.EstimateGas(context.Background(), args, nil, nil, nil)
	require.NoError(t, err)

	poorBalance := (*hexutil.U256)(uint256.NewInt(feePerGas * allowance))
	_, err = api.EstimateGas(context.Background(), args, nil, &ethapi.StateOverrides{
		accounts.InternAddress(bankAddr): {Balance: &poorBalance},
	}, nil)
	require.EqualError(t, err, fmt.Sprintf("gas required exceeds allowance (%d)", allowance))
}

// TestEstimateGasStateOverrideErrorPrecedesFundsCheck verifies a rejected
// override is reported as such instead of surfacing as a funds error from a
// precheck that ran on the unmodified state.
func TestEstimateGasStateOverrideErrorPrecedesFundsCheck(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, _, _, receiverAddr := chainWithDeployedContract(t)
	api := newTestEthAPIWithFilters(t, m)

	poor := common.HexToAddress("0x00000000000000000000000000000000000000aa")
	notAPrecompile := common.HexToAddress("0x00000000000000000000000000000000000000bb")
	moveTo := common.HexToAddress("0x00000000000000000000000000000000000000ee")

	_, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From:     &poor,
		To:       &receiverAddr,
		Value:    (*hexutil.U256)(uint256.NewInt(1)),
		GasPrice: (*hexutil.U256)(uint256.NewInt(1e9)),
	}, nil, &ethapi.StateOverrides{
		accounts.InternAddress(notAPrecompile): {MovePrecompileTo: &moveTo},
	}, nil)
	require.ErrorContains(t, err, "is not a precompile")
}

// TestEstimateGasStateOverrideMovedPrecompile verifies the prechecks read a
// state built with the precompile moves applied, without disturbing the
// precompiles the trials execute against.
func TestEstimateGasStateOverrideMovedPrecompile(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, bankAddr, _, _ := chainWithDeployedContract(t)
	api := newTestEthAPIWithFilters(t, m)

	ecrecover := common.HexToAddress("0x0000000000000000000000000000000000000001")
	moveTo := common.HexToAddress("0x00000000000000000000000000000000000000ee")
	input := hexutil.Bytes(make([]byte, 128))

	gas, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From: &bankAddr,
		To:   &moveTo,
		Data: &input,
	}, nil, &ethapi.StateOverrides{
		accounts.InternAddress(ecrecover): {MovePrecompileTo: &moveTo},
	}, nil)
	require.NoError(t, err)
	require.Greater(t, uint64(gas), params.TxGas+params.EcrecoverGas)
}

// A precompile keeps running when its override sets neither code nor a move.
func TestCallStateOverrideKeepsPrecompile(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, bankAddr, _, _ := chainWithDeployedContract(t)
	api := newTestEthAPIWithFilters(t, m)

	identity := common.HexToAddress("0x0000000000000000000000000000000000000004")
	echo := hexutil.Bytes{0xde, 0xad, 0xbe, 0xef}
	balance := (*hexutil.U256)(uint256.NewInt(1))
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	out, err := api.Call(context.Background(), ethapi.CallArgs{From: &bankAddr, To: &identity, Data: &echo}, &latest, &ethapi.StateOverrides{
		accounts.InternAddress(identity): {Balance: &balance},
	}, nil)
	require.NoError(t, err)
	require.Equal(t, echo, out)
}

// TestEstimateGasCallDataFieldDoesNotChangeEstimate verifies that the same
// calldata estimates the same whether it arrives as "input" or as "data".
// Input wins in ToMessage, so keying the plain-transfer shortcut on args.Data
// alone lets the field the caller picked decide which estimation path runs.
func TestEstimateGasCallDataFieldDoesNotChangeEstimate(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, bankAddr, _, _ := chainWithDeployedContract(t)
	api := newTestEthAPIWithFilters(t, m)

	codeless := common.HexToAddress("0x00000000000000000000000000000000000000f1")
	payload := hexutil.Bytes{0xde, 0xad, 0xbe, 0xef, 0x00, 0x00}

	viaInput, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From: &bankAddr, To: &codeless, Input: &payload,
	}, nil, nil, nil)
	require.NoError(t, err)

	viaData, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From: &bankAddr, To: &codeless, Data: &payload,
	}, nil, nil, nil)
	require.NoError(t, err)

	require.Equal(t, viaData, viaInput)
}

// TestEstimateGasZeroFundableAllowance verifies that a sender whose funds cover
// the transfer but not a single unit of gas is told so, instead of being
// estimated at the gas cap: the balance recap caps the ceiling to zero, and the
// trial has to honour it.
func TestEstimateGasZeroFundableAllowance(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, _, _, receiverAddr := chainWithDeployedContract(t)
	api := newTestEthAPIWithFilters(t, m)

	poor := common.HexToAddress("0x00000000000000000000000000000000000000ab")
	dust := (*hexutil.U256)(uint256.NewInt(1000))
	_, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From:     &poor,
		To:       &receiverAddr,
		GasPrice: (*hexutil.U256)(uint256.NewInt(1e9)),
	}, nil, &ethapi.StateOverrides{
		accounts.InternAddress(poor): {Balance: &dust},
	}, nil)
	require.EqualError(t, err, "gas required exceeds allowance (0)")
}

// TestEstimateGasMissingValueCountsAsZero verifies that a request without a
// "value" field is checked against the sender's funds all the same: ToMessage
// resolves a missing value to zero, and the recap has to see the resolved one.
func TestEstimateGasMissingValueCountsAsZero(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, _, _, receiverAddr := chainWithDeployedContract(t)
	api := newTestEthAPIWithFilters(t, m)

	broke := common.HexToAddress("0x00000000000000000000000000000000000000ac")
	_, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
		From:         &broke,
		To:           &receiverAddr,
		MaxFeePerGas: (*hexutil.U256)(uint256.NewInt(1e9)),
	}, nil, nil, nil)
	require.EqualError(t, err, "insufficient funds for transfer")
}

// TestEstimateGasBlobFeeChargedBeforeAllowance verifies the balance recap pays
// for the blobs before dividing what is left by the gas fee cap.
func TestEstimateGasBlobFeeChargedBeforeAllowance(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, bankAddr, contractAddr, _ := chainWithDeployedContractAndConfig(t, chain.TestChainOsakaConfig)
	api := newTestEthAPIWithFilters(t, m)

	const feePerGas = 1e9
	const allowance = 25_000 // below what the contract call needs
	blobFee := new(uint256.Int).Mul(uint256.NewInt(feePerGas), uint256.NewInt(params.GasPerBlob))

	for _, tc := range []struct {
		name    string
		balance *uint256.Int
		wantErr string
	}{
		{
			name:    "funds left over cap the allowance",
			balance: new(uint256.Int).Add(blobFee, uint256.NewInt(feePerGas*allowance)),
			wantErr: fmt.Sprintf("gas required exceeds allowance (%d)", allowance),
		},
		{
			name:    "funds swallowed by the blobs leave nothing",
			balance: blobFee,
			wantErr: protocol.ErrInsufficientFunds.Error(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			callData := hexutil.Bytes(contractInvocationData(1))
			balance := (*hexutil.U256)(tc.balance)
			_, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
				From:                &bankAddr,
				To:                  &contractAddr,
				Data:                &callData,
				MaxFeePerGas:        (*hexutil.U256)(uint256.NewInt(feePerGas)),
				MaxFeePerBlobGas:    (*hexutil.U256)(uint256.NewInt(feePerGas)),
				BlobVersionedHashes: []common.Hash{{1}},
			}, nil, &ethapi.StateOverrides{
				accounts.InternAddress(bankAddr): {Balance: &balance},
			}, nil)
			require.EqualError(t, err, tc.wantErr)
		})
	}
}

// TestCallBlobBaseFee verifies BLOBBASEFEE is zeroed exactly when the caller
// named blob fields without pricing them, the way BASEFEE is zeroed for a call
// with no gas price. The test chain sits at the 1 wei minimum blob gas price.
func TestCallBlobBaseFee(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, bankAddr, contractAddr, _ := chainWithDeployedContractAndConfig(t, chain.TestChainOsakaConfig)
	api := newTestEthAPIWithFilters(t, m)

	const zeroWord = "0x0000000000000000000000000000000000000000000000000000000000000000"
	const oneWord = "0x0000000000000000000000000000000000000000000000000000000000000001"

	for _, tc := range []struct {
		name   string
		feeCap *hexutil.U256
		hashes []common.Hash
		want   string
	}{
		{"blob hashes, no fee cap", nil, []common.Hash{{1}}, zeroWord},
		{"blob hashes, priced", (*hexutil.U256)(uint256.NewInt(1e9)), []common.Hash{{1}}, oneWord},
		{"no blob fields", nil, nil, oneWord},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code := hexutil.Bytes(runtimeReturningOpcode(opBlobbasefee))
			result, err := ethCall(api, context.Background(), ethapi.CallArgs{
				From:                &bankAddr,
				To:                  &contractAddr,
				MaxFeePerBlobGas:    tc.feeCap,
				BlobVersionedHashes: tc.hashes,
			}, nil, &ethapi.StateOverrides{
				accounts.InternAddress(contractAddr): {Code: &code},
			}, nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, result.String())
		})
	}
}

func TestEthCallFullStateOverrideHidesStoredSlots(t *testing.T) {
	contract := common.HexToAddress("0x2000")
	// PUSH1 0; CALLDATALOAD; SLOAD; PUSH1 0; MSTORE; PUSH1 32; PUSH1 0; RETURN
	sload := hexutil.MustDecode("0x6000355460005260206000f3")
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: chain.AllProtocolChanges.Copy(),
		Alloc: types.GenesisAlloc{
			contract: {Nonce: 1, Code: sload, Storage: map[common.Hash]common.Hash{{31: 1}: {31: 5}, {31: 2}: {31: 7}}},
		},
	}))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	storage := map[common.Hash]common.Hash{{31: 1}: {31: 0x2a}}
	overrides := &ethapi.StateOverrides{accounts.InternAddress(contract): {State: &storage}}
	for slot, want := range map[byte]byte{1: 0x2a, 2: 0} {
		key := common.Hash{31: slot}
		data := hexutil.Bytes(key[:])
		result, err := ethCall(api, context.Background(), ethapi.CallArgs{To: &contract, Data: &data}, nil, overrides, nil)
		require.NoError(t, err)
		require.Equal(t, common.Hash{31: want}, common.BytesToHash(result), "slot %d", slot)
	}
}

func TestEthCallStateAndStateDiffOverrideIsInvalidParams(t *testing.T) {
	m := execmoduletester.New(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	to := common.HexToAddress("0x2000")
	empty := map[common.Hash]common.Hash{}
	overrides := &ethapi.StateOverrides{accounts.InternAddress(to): {State: &empty, StateDiff: &empty}}

	_, err := ethCall(api, context.Background(), ethapi.CallArgs{To: &to}, nil, overrides, nil)
	var rpcErr rpc.Error
	require.ErrorAs(t, err, &rpcErr)
	require.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.ErrorCode())

	_, err = api.EstimateGas(context.Background(), &ethapi.CallArgs{To: &to}, nil, overrides, nil)
	require.ErrorAs(t, err, &rpcErr)
	require.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.ErrorCode())
}

func TestEthCallBlockOverridesBaseFeeAffectsGasPrice(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}

	m, bankAddr, contractAddr, _ := chainWithDeployedContractAndConfig(t, chain.AllProtocolChanges)
	api := newTestEthAPIWithFilters(t, m)

	callData := hexutil.Bytes{0x3a, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3}
	result, err := ethCall(api, context.Background(), ethapi.CallArgs{
		From:                 &bankAddr,
		To:                   &contractAddr,
		Data:                 &callData,
		MaxFeePerGas:         (*hexutil.U256)(uint256.NewInt(100)),
		MaxPriorityFeePerGas: (*hexutil.U256)(uint256.NewInt(2)),
	}, nil, &ethapi.StateOverrides{
		accounts.InternAddress(contractAddr): {
			Code: &callData,
		},
	}, &ethapi.BlockOverrides{
		BaseFeePerGas: (*hexutil.U256)(uint256.NewInt(10)),
	})
	require.NoError(t, err)
	require.Equal(t, "0x000000000000000000000000000000000000000000000000000000000000000c", result.String())
}

// TestEthCallReadsItsOwnWrite pins that eth_call reads a slot back from its own write.
// The override code writes a slot and reads it back in the same call, so the read must
// come from this call's own write and not from committed state.
func TestEthCallReadsItsOwnWrite(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, bankAddr, contractAddr, _ := chainWithDeployedContract(t)
	api := newTestEthAPIWithFilters(t, m)

	// PUSH1 0x2a PUSH1 0 SSTORE PUSH1 0 SLOAD PUSH1 0 MSTORE PUSH1 0x20 PUSH1 0 RETURN
	writeThenRead := hexutil.Bytes(hexutil.MustDecode("0x602a60005560005460005260206000f3"))
	storeCall := hexutil.Bytes(contractInvocationData(7))

	result, err := ethCall(api, context.Background(), ethapi.CallArgs{
		From: &bankAddr,
		To:   &contractAddr,
		Data: &writeThenRead,
	}, nil, &ethapi.StateOverrides{
		accounts.InternAddress(contractAddr): {Code: &writeThenRead},
	}, nil)
	require.NoError(t, err)
	require.Equal(t, "0x000000000000000000000000000000000000000000000000000000000000002a", result.String())

	result, err = ethCall(api, context.Background(), ethapi.CallArgs{
		From: &bankAddr,
		To:   &contractAddr,
		Data: &storeCall,
	}, nil, nil, nil)
	require.NoError(t, err)
	require.Equal(t, "0x", result.String())
}

func newTestEthAPIWithFilters(t *testing.T, m *execmoduletester.ExecModuleTester) *APIImpl {
	t.Helper()

	stateCache := kvcache.New(kvcache.DefaultCoherentConfig)
	ctx, conn := rpcdaemontest.CreateTestGrpcConn(t, execmoduletester.New(t))
	mining := txpoolproto.NewMiningClient(conn)
	filters := rpchelper.New(ctx, rpchelper.DefaultFiltersConfig, nil, nil, mining, func() {}, m.Log, nil)
	return newEthApiForTest(newBaseApiWithFiltersForTest(filters, stateCache, m), m.DB, nil, nil)
}

type stubTxPoolClient struct{ txpoolproto.TxpoolClient }

func (stubTxPoolClient) Nonce(context.Context, *txpoolproto.NonceRequest, ...grpc.CallOption) (*txpoolproto.NonceReply, error) {
	return &txpoolproto.NonceReply{}, nil
}

func TestCreateAccessListContractCreationWithoutFromDoesNotPanic(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

	var (
		res *accessListResult
		err error
	)
	require.NotPanics(t, func() {
		res, err = api.CreateAccessList(context.Background(), ethapi.CallArgs{}, nil, nil, nil)
	})
	require.NoError(t, err)
	require.NotNil(t, res)
}

func TestStateCallMethodsRejectPendingTag(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	base := newBaseApiForTest(m)
	api := newEthApiForTest(base, m.DB, stubTxPoolClient{}, nil)
	graphqlAPI := NewGraphQLAPI(base, m.DB, api, stubTxPoolClient{}, &rpccfg.GraphQLApiConfig{})
	ctx := context.Background()
	pending := rpc.BlockNumberOrHashWithNumber(rpc.PendingBlockNumber)

	t.Run("eth_call", func(t *testing.T) {
		_, err := ethCall(api, ctx, ethapi.CallArgs{}, &pending, nil, nil)
		require.ErrorIs(t, err, errPendingStateNotSupported)
	})

	t.Run("eth_createAccessList", func(t *testing.T) {
		_, err := api.CreateAccessList(ctx, ethapi.CallArgs{}, &pending, nil, nil)
		require.ErrorIs(t, err, errPendingStateNotSupported)
	})

	t.Run("eth_callMany", func(t *testing.T) {
		_, err := api.CallMany(ctx, nil, StateContext{BlockNumber: pending}, nil, nil)
		require.ErrorIs(t, err, errPendingStateNotSupported)
	})

	t.Run("graphql_call", func(t *testing.T) {
		_, err := graphqlAPI.Call(ctx, rpc.BlockNumberOrHashWithNumber(rpc.PendingBlockNumber), ethapi.CallArgs{})
		require.ErrorIs(t, err, errPendingStateNotSupported)
	})
}

// TestCreateAccessListTracesStorage covers a target that touches storage, which is
// the path where the tracer writes its contract sets. A plain value transfer never
// reaches it.
func TestCreateAccessListTracesStorage(t *testing.T) {
	m, bankAddress, contractAddress, _ := chainWithDeployedContractAndConfig(t, chain.AllProtocolChanges)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)
	data := hexutil.Bytes(contractInvocationData(42))

	for _, from := range []*common.Address{&bankAddress, nil} {
		res, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
			From: from,
			To:   &contractAddress,
			Data: &data,
		}, nil, nil, nil)
		require.NoError(t, err)
		require.Empty(t, res.Error)
		require.Len(t, *res.Accesslist, 1)
		require.Equal(t, contractAddress, (*res.Accesslist)[0].Address)
		// store() writes slots 0x00..0x10.
		require.Len(t, (*res.Accesslist)[0].StorageKeys, 17)
	}
}

func TestCallRejectsFeeCapBelowOverriddenBaseFeeNearMax(t *testing.T) {
	m, _, bankAddr := fundedBankGenesis(t, chain.AllProtocolChanges)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	to := common.HexToAddress("0x00000000000000000000000000000000000000ee")
	args := ethapi.CallArgs{
		From:                 &bankAddr,
		To:                   &to,
		MaxFeePerGas:         (*hexutil.U256)(uint256.NewInt(1_000_000_000)),
		MaxPriorityFeePerGas: (*hexutil.U256)(uint256.NewInt(1)),
	}
	blockOverrides := &ethapi.BlockOverrides{BaseFeePerGas: (*hexutil.U256)(new(uint256.Int).SetAllOne())}

	_, err := ethCall(api, context.Background(), args, nil, nil, blockOverrides)
	require.ErrorIs(t, err, protocol.ErrFeeCapTooLow)

	_, err = api.EstimateGas(context.Background(), &args, nil, nil, blockOverrides)
	require.ErrorIs(t, err, protocol.ErrFeeCapTooLow)
}

func TestCreateAccessList(t *testing.T) {
	m, bankAddress, contractAddress, receiverAddress := chainWithDeployedContractAndConfig(t, chain.AllProtocolChanges)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	bankNonce, err := api.GetTransactionCount(context.Background(), bankAddress, &latest)
	require.NoError(t, err)

	storeData := hexutil.Bytes(contractInvocationData(42))
	// Init code that writes slot 0x81 and then reverts, so the tracer has to report
	// a slot the transaction did not keep.
	revertingInit := hexutil.Bytes(hexutil.MustDecode("0x608060806080608155fd"))

	t.Run("plain transfer touches nothing", func(t *testing.T) {
		res, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
			From: &bankAddress,
			To:   &receiverAddress,
		}, nil, nil, nil)
		require.NoError(t, err)
		require.Empty(t, res.Error)
		require.Empty(t, *res.Accesslist)
	})

	t.Run("call reports the touched contract and its slots", func(t *testing.T) {
		res, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
			From: &bankAddress,
			To:   &contractAddress,
			Data: &storeData,
		}, nil, nil, nil)
		require.NoError(t, err)
		require.Empty(t, res.Error)
		require.Len(t, *res.Accesslist, 1)
		require.Equal(t, contractAddress, (*res.Accesslist)[0].Address)
		// store() writes slots 0x00..0x10.
		require.Len(t, (*res.Accesslist)[0].StorageKeys, 17)
	})

	t.Run("reverting creation still reports its slot", func(t *testing.T) {
		res, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
			From:  &bankAddress,
			Nonce: bankNonce,
			Data:  &revertingInit,
		}, nil, nil, nil)
		require.NoError(t, err)
		require.Equal(t, vm.ErrExecutionReverted.Error(), res.Error)
		require.Len(t, *res.Accesslist, 1)
		require.Equal(t, types.CreateAddress(bankAddress, uint64(*bankNonce)), (*res.Accesslist)[0].Address)
		require.Equal(t, []common.Hash{common.HexToHash("0x81")}, (*res.Accesslist)[0].StorageKeys)
	})

	t.Run("fee below the block base fee is rejected", func(t *testing.T) {
		gasPrice := (*hexutil.U256)(uint256.NewInt(1))
		_, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
			From:     &bankAddress,
			To:       &receiverAddress,
			GasPrice: gasPrice,
		}, nil, nil, nil)
		require.ErrorContains(t, err, "fee cap less than block base fee")
	})

	t.Run("sender and precompiles are excluded", func(t *testing.T) {
		identity := common.BytesToAddress([]byte{4})
		// CALL(gas, addr, value=0, argsOffset=0, argsLen=0, retOffset=0, retLen=0); POP
		callTo := func(addr common.Address) []byte {
			code := []byte{
				byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0,
				byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH20),
			}
			code = append(code, addr[:]...)
			return append(code, byte(vm.PUSH3), 0x01, 0x86, 0xa0, byte(vm.CALL), byte(vm.POP))
		}
		data := hexutil.Bytes(append(callTo(identity), callTo(contractAddress)...))

		res, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
			From:  &bankAddress,
			Nonce: bankNonce,
			Data:  &data,
		}, nil, nil, nil)
		require.NoError(t, err)
		require.Empty(t, res.Error)

		got := make([]common.Address, 0, len(*res.Accesslist))
		for _, tuple := range *res.Accesslist {
			got = append(got, tuple.Address)
		}
		require.Contains(t, got, contractAddress, "a plain call target belongs in the list")
		require.NotContains(t, got, bankAddress, "the sender is pre-warmed by EIP-2929")
		require.NotContains(t, got, identity, "precompiles are pre-warmed by EIP-2929")
	})

	t.Run("berlin plain transfer costs the intrinsic gas", func(t *testing.T) {
		mBerlin, bank, _, recv := chainWithDeployedContract(t)
		apiBerlin := newEthApiForTest(newBaseApiForTest(mBerlin), mBerlin.DB, nil, nil)
		res, err := apiBerlin.CreateAccessList(context.Background(), ethapi.CallArgs{
			From: &bank,
			To:   &recv,
		}, nil, nil, nil)
		require.NoError(t, err)
		require.Empty(t, *res.Accesslist)
		require.Equal(t, hexutil.Uint64(params.TxGas), res.GasUsed)
	})
}

// A state override on a precompile applies to the access list run as it does
// to eth_call: a code override replaces the precompile, and a move is accepted
// on every pass of the convergence loop.
func TestCreateAccessListStateOverridePrecompile(t *testing.T) {
	m, _, bankAddr := fundedBankGenesis(t, chain.AllProtocolChanges)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	identity := common.HexToAddress("0x0000000000000000000000000000000000000004")
	moveTo := common.HexToAddress("0x00000000000000000000000000000000000000ee")
	revert := hexutil.Bytes(hexutil.MustDecode("0x60006000fd"))
	input := hexutil.Bytes{0xde, 0xad, 0xbe, 0xef}

	t.Run("code replaces the precompile", func(t *testing.T) {
		res, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
			From: &bankAddr,
			To:   &identity,
			Data: &input,
		}, nil, &ethapi.StateOverrides{
			accounts.InternAddress(identity): {Code: &revert},
		}, nil)
		require.NoError(t, err)
		require.Equal(t, "execution reverted", res.Error)
	})

	t.Run("move is accepted on every pass", func(t *testing.T) {
		// The storage read adds a slot to the list, so the call runs twice and
		// the move is applied twice.
		reader := common.HexToAddress("0x00000000000000000000000000000000000000cc")
		sload := hexutil.Bytes(hexutil.MustDecode("0x60005450"))
		res, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
			From: &bankAddr,
			To:   &reader,
		}, nil, &ethapi.StateOverrides{
			accounts.InternAddress(reader):   {Code: &sload},
			accounts.InternAddress(identity): {MovePrecompileTo: &moveTo},
		}, nil)
		require.NoError(t, err)
		require.Empty(t, res.Error)
		require.Len(t, *res.Accesslist, 1)
		require.Equal(t, reader, (*res.Accesslist)[0].Address)
	})
}

// The recipient is left out of the list, and gasUsed must be the gas of the transaction with that
// list. When the EIP-7623 calldata floor binds, the floor does not depend on the access list, so
// leaving the recipient out does not lower the gas.
func TestCreateAccessListGasUsedAtCalldataFloor(t *testing.T) {
	pragueOsaka := chain.AllProtocolChanges.Copy()
	pragueOsaka.AmsterdamTime = nil
	m, _, bank := fundedBankGenesis(t, pragueOsaka)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	// BALANCE(ADDRESS) puts the recipient in the traced list without a storage key.
	recipient := common.HexToAddress("0x00000000000000000000000000000000000000ee")
	code := hexutil.Bytes{byte(vm.ADDRESS), byte(vm.BALANCE), byte(vm.POP), byte(vm.STOP)}
	overrides := &ethapi.StateOverrides{accounts.InternAddress(recipient): {Code: &code}}
	const nonZeroBytes = 1000
	data := hexutil.Bytes(bytes.Repeat([]byte{0xff}, nonZeroBytes))
	// 21000 + 10*4*1000 = 61000 is above the standard cost 21000 + 16*1000 + 104 = 37104.
	floor := params.TxGas + params.TxTotalCostFloorPerToken*4*nonZeroBytes

	res, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
		From: &bank,
		To:   &recipient,
		Data: &data,
	}, nil, overrides, nil)
	require.NoError(t, err)
	require.Empty(t, res.Error)
	require.Empty(t, *res.Accesslist)
	require.Equal(t, hexutil.Uint64(floor), res.GasUsed)
}

// A caller-supplied entry for the recipient keeps only the storage keys the transaction accesses.
// A plain transfer accesses none, so the entry is dropped and the gas is that of an empty list.
func TestCreateAccessListDropsUnusedRecipientKeys(t *testing.T) {
	pragueOsaka := chain.AllProtocolChanges.Copy()
	pragueOsaka.AmsterdamTime = nil
	m, _, bank := fundedBankGenesis(t, pragueOsaka)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	recipient := common.HexToAddress("0x00000000000000000000000000000000000000ee")
	accessList := types.AccessList{{Address: recipient, StorageKeys: []common.Hash{common.HexToHash("0x01")}}}

	res, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
		From:       &bank,
		To:         &recipient,
		AccessList: &accessList,
	}, nil, nil, nil)
	require.NoError(t, err)
	require.Empty(t, res.Error)
	require.Empty(t, *res.Accesslist)
	require.Equal(t, hexutil.Uint64(params.TxGas), res.GasUsed)
}

func TestCreateAccessListEcrecoverWarmGas(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = new(uint64)
	m, _, bank := fundedBankGenesis(t, config)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	owner := crypto.PubkeyToAddress(key.PublicKey)
	hash := crypto.Keccak256Hash([]byte("access list"))
	signature, err := crypto.Sign(hash[:], key)
	require.NoError(t, err)
	input := make([]byte, 128)
	copy(input, hash[:])
	input[63] = signature[64] + 27
	copy(input[64:], signature[:64])
	contract := common.HexToAddress("0x1000")
	precompile := common.HexToAddress("0x01")
	for _, forwardedGas := range []uint64{3_200, 6_099} {
		t.Run(fmt.Sprint(forwardedGas), func(t *testing.T) {
			code := hexutil.Bytes(program.New().Mstore(input, 0).
				StaticCall(uint256.NewInt(forwardedGas), precompile, 0, 128, 32, 32).
				Push0().Op(vm.MSTORE).Return(0, 64).Bytes())
			overrides := &ethapi.StateOverrides{accounts.InternAddress(contract): {Code: &code}}
			gas := hexutil.Uint64(100_000)
			args := ethapi.CallArgs{From: &bank, To: &contract, Gas: &gas}
			output, err := ethCall(api, context.Background(), args, nil, overrides, nil)
			require.NoError(t, err)
			require.Len(t, output, 64)
			require.Equal(t, make([]byte, 32), []byte(output[:32]))

			result, err := api.CreateAccessList(context.Background(), args, nil, overrides, nil)
			require.NoError(t, err)
			require.Empty(t, result.Error)
			require.Len(t, *result.Accesslist, 1)
			require.Equal(t, owner, (*result.Accesslist)[0].Address)
			require.Empty(t, (*result.Accesslist)[0].StorageKeys)
			args.AccessList = result.Accesslist
			output, err = ethCall(api, context.Background(), args, nil, overrides, nil)
			require.NoError(t, err)
			expected := append(common.LeftPadBytes([]byte{1}, 32), common.LeftPadBytes(owner[:], 32)...)
			require.Equal(t, expected, []byte(output))
		})
	}
}

func TestCreateAccessListTimeoutCoversEveryRun(t *testing.T) {
	cfg := chain.AllProtocolChanges.Copy()
	cfg.AmsterdamTime = nil // Amsterdam caps execution gas, and each new slot must stay affordable
	m, _, bankAddr := fundedBankGenesis(t, cfg)
	base := newBaseApiForTest(m)
	base.evmCallTimeout = 200 * time.Millisecond
	api := newEthApiForTest(base, m.DB, nil, nil)
	api.GasCap = 10_000_000_000
	gas := hexutil.Uint64(api.GasCap)
	reader := common.HexToAddress("0x00000000000000000000000000000000000000cc")
	sloadGas := hexutil.Bytes(hexutil.MustDecode("0x5a5450")) // SLOAD(GAS): every run reads a new slot
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	start := time.Now()
	_, err := api.CreateAccessList(ctx, ethapi.CallArgs{From: &bankAddr, To: &reader, Gas: &gas}, nil, &ethapi.StateOverrides{
		accounts.InternAddress(reader): {Code: &sloadGas},
	}, nil)
	require.ErrorContains(t, err, "execution aborted")
	require.Less(t, time.Since(start), 10*time.Second, "the timeout must cover all runs of the request")
}

func TestCreateAccessListHonoursTheEVMTimeout(t *testing.T) {
	cfg := chain.AllProtocolChanges.Copy()
	cfg.AmsterdamTime = nil // Amsterdam caps execution gas, and the loop must outlast the timeout
	m, _, bankAddr := fundedBankGenesis(t, cfg)
	base := newBaseApiForTest(m)
	base.evmCallTimeout = time.Second
	api := newEthApiForTest(base, m.DB, nil, nil)
	api.GasCap = 10_000_000_000
	gas := hexutil.Uint64(api.GasCap)
	loop := common.HexToAddress("0x00000000000000000000000000000000000000cd")
	jumpToStart := hexutil.Bytes(hexutil.MustDecode("0x5b600056"))

	_, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{From: &bankAddr, To: &loop, Gas: &gas}, nil, &ethapi.StateOverrides{
		accounts.InternAddress(loop): {Code: &jumpToStart},
	}, nil)
	require.ErrorContains(t, err, "execution aborted")
}

// Init code that reads slot 0 of the contract being created and returns that contract's
// address, so the access list and eth_call both reveal the nonce the creation used.
const createdAddressProbe = "0x600054503060005260206000f3"

type nonceTxPool struct {
	txpoolproto.TxpoolClient
	reply *txpoolproto.NonceReply
	err   error
}

func (p nonceTxPool) Nonce(context.Context, *txpoolproto.NonceRequest, ...grpc.CallOption) (*txpoolproto.NonceReply, error) {
	return p.reply, p.err
}

// A contract creation without a nonce runs on the state the call executes on: overrides
// included, a sender missing from it at nonce 0, and the txpool not consulted.
func TestCreateAccessListContractCreationNonce(t *testing.T) {
	m, bank, _, receiver := chainWithDeployedContractAndConfig(t, chain.AllProtocolChanges)
	base := newBaseApiForTest(m)
	dial := func(t *testing.T, txPool txpoolproto.TxpoolClient) *rpc.Client {
		server := rpc.NewServer(50, false, false, true, log.New(), 100)
		require.NoError(t, server.RegisterName("eth", EthAPI(newEthApiForTest(base, m.DB, txPool, nil))))
		client := rpc.DialInProc(server, log.New())
		t.Cleanup(func() { client.Close(); server.Stop() })
		return client
	}
	client := dial(t, stubTxPoolClient{})

	var bankNonce hexutil.Uint64
	require.NoError(t, client.CallContext(t.Context(), &bankNonce, "eth_getTransactionCount", bank, "latest"))
	require.NotZero(t, bankNonce)

	absent := common.HexToAddress("0x000000000000000000000000000000000000f00d")
	const funds = "0x1bc16d674ec80000"
	params := func(call map[string]any, overrides map[common.Address]map[string]any) []any {
		if overrides == nil {
			return []any{call, "latest"}
		}
		return []any{call, "latest", overrides}
	}
	createdAt := func(t *testing.T, client *rpc.Client, call map[string]any, overrides map[common.Address]map[string]any, want common.Address) {
		t.Helper()
		var res accessListResult
		require.NoError(t, client.CallContext(t.Context(), &res, "eth_createAccessList", params(call, overrides)...))
		require.Empty(t, res.Error)
		require.Equal(t, types.AccessList{{Address: want, StorageKeys: []common.Hash{{}}}}, *res.Accesslist)

		var ret hexutil.Bytes
		require.NoError(t, client.CallContext(t.Context(), &ret, "eth_call", params(call, overrides)...))
		require.Equal(t, want, common.BytesToAddress(ret))
	}

	for _, tc := range []struct {
		name      string
		from      common.Address
		nonce     string
		overrides map[common.Address]map[string]any
		wantNonce uint64
	}{
		{"absent sender, balance and nonce override", absent, "", map[common.Address]map[string]any{absent: {"balance": funds, "nonce": "0x10"}}, 0x10},
		{"absent sender, nonce-only override", absent, "", map[common.Address]map[string]any{absent: {"nonce": "0x10"}}, 0x10},
		{"absent sender, balance-only override", absent, "", map[common.Address]map[string]any{absent: {"balance": funds}}, 0},
		{"absent sender, no override", absent, "", nil, 0},
		{"request nonce does not move the address", absent, "0x5", map[common.Address]map[string]any{absent: {"balance": funds, "nonce": "0x10"}}, 0x10},
		{"existing sender at nonce zero", receiver, "", nil, 0},
		{"existing sender", bank, "", nil, uint64(bankNonce)},
		{"existing sender, nonce override", bank, "", map[common.Address]map[string]any{bank: {"nonce": "0x10"}}, 0x10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			call := map[string]any{"from": tc.from, "data": createdAddressProbe}
			if tc.nonce != "" {
				call["nonce"] = tc.nonce
			}
			createdAt(t, client, call, tc.overrides, types.CreateAddress(tc.from, tc.wantNonce))

			// Init code BALANCE(ADDRESS) touches the created contract without a storage key,
			// so the contract is pre-warmed and stays out of the list.
			call["data"] = "0x30315000"
			var res accessListResult
			require.NoError(t, client.CallContext(t.Context(), &res, "eth_createAccessList", params(call, tc.overrides)...))
			require.Empty(t, res.Error)
			require.Empty(t, *res.Accesslist)
		})
	}

	t.Run("txpool is not consulted", func(t *testing.T) {
		call := map[string]any{"from": bank, "data": createdAddressProbe}
		want := types.CreateAddress(bank, uint64(bankNonce))
		for name, txPool := range map[string]txpoolproto.TxpoolClient{
			"unavailable":   nonceTxPool{err: errors.New("txpool unavailable")},
			"pending nonce": nonceTxPool{reply: &txpoolproto.NonceReply{Found: true, Nonce: uint64(bankNonce) + 5}},
		} {
			t.Run(name, func(t *testing.T) {
				createdAt(t, dial(t, txPool), call, nil, want)
			})
		}
	})

	// Init code that returns if it runs at CREATE(sender, 0x10) and reverts otherwise.
	// A revert is an execution result, not an RPC error.
	t.Run("init code checking its own address", func(t *testing.T) {
		call := map[string]any{"from": absent, "data": "0x30806000527345e8238be639099d2590ab39d9457959cc789631146100245760206000fd5b60206000f3"}
		require.Equal(t, common.HexToAddress("0x45e8238be639099d2590ab39d9457959cc789631"), types.CreateAddress(absent, 0x10))
		for _, tc := range []struct {
			name      string
			overrides map[common.Address]map[string]any
			wantError string
		}{
			{"runs at the override nonce", map[common.Address]map[string]any{absent: {"balance": funds, "nonce": "0x10"}}, ""},
			{"reverts at nonce zero", map[common.Address]map[string]any{absent: {"balance": funds}}, "execution reverted"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var res accessListResult
				require.NoError(t, client.CallContext(t.Context(), &res, "eth_createAccessList", call, "latest", tc.overrides))
				require.Equal(t, tc.wantError, res.Error)
				require.Empty(t, *res.Accesslist)
			})
		}
	})
}

// TestCreateAccessListConvergesOnCleanState pins that every convergence iteration
// starts from the pre-state. Seeding the converged list makes the run execute
// exactly once, which is the oracle for the multi-iteration run beside it.
func TestCreateAccessListConvergesOnCleanState(t *testing.T) {
	m, bankAddress, contractAddress, _ := chainWithDeployedContract(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	data := hexutil.Bytes(contractInvocationData(42))
	args := ethapi.CallArgs{From: &bankAddress, To: &contractAddress, Data: &data}

	converged, err := api.CreateAccessList(context.Background(), args, nil, nil, nil)
	require.NoError(t, err)
	require.Empty(t, converged.Error)
	require.NotEmpty(t, *converged.Accesslist, "store() must touch storage, else this converges in one pass and proves nothing")

	seeded := args
	seeded.AccessList = converged.Accesslist
	single, err := api.CreateAccessList(context.Background(), seeded, nil, nil, nil)
	require.NoError(t, err)
	require.Empty(t, single.Error)
	require.Equal(t, *single.Accesslist, *converged.Accesslist)
	require.Equal(t, single.GasUsed, converged.GasUsed)
}

// TestCreateAccessListConvergesOnExcludedAddressSlot pins that the slot of an
// excluded address seeds the next run. The sender delegates to code that reads
// its own slot only with enough gas left, and the slot's intrinsic cost takes
// that gas away, so a run seeded without the slot never matches the one before.
func TestCreateAccessListConvergesOnExcludedAddressSlot(t *testing.T) {
	cfg := chain.AllProtocolChanges.Copy()
	cfg.AmsterdamTime = nil // the gas threshold below assumes pre-Amsterdam access list costs
	m, _, bankAddr := fundedBankGenesis(t, cfg)
	base := newBaseApiForTest(m)
	base.evmCallTimeout = 10 * time.Second
	api := newEthApiForTest(base, m.DB, nil, nil)

	target := common.HexToAddress("0x000000000000000000000000000000000000c0de")
	readSlotIfGasAbove76800 := hexutil.Bytes(hexutil.MustDecode("0x5a62012c0010600a57005b6000545000"))
	delegation := hexutil.Bytes(types.AddressToDelegation(accounts.InternAddress(target)))
	gas := hexutil.Uint64(100_000)

	res, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{From: &bankAddr, To: &bankAddr, Gas: &gas}, nil, &ethapi.StateOverrides{
		accounts.InternAddress(target):   {Code: &readSlotIfGasAbove76800},
		accounts.InternAddress(bankAddr): {Code: &delegation},
	}, nil)
	require.NoError(t, err)
	require.Empty(t, res.Error)
	require.Equal(t, types.AccessList{{Address: bankAddr, StorageKeys: []common.Hash{{}}}}, *res.Accesslist)
	require.Equal(t, hexutil.Uint64(0x62e9), res.GasUsed)
}

func TestEthCallNonCanonical(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	stateCache := kvcache.New(kvcache.DefaultCoherentConfig)
	api := newEthApiForTest(newBaseApiWithFiltersForTest(nil, stateCache, m), m.DB, nil, nil)
	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")
	blockNumberOrHash := rpc.BlockNumberOrHashWithHash(common.HexToHash("0x3fcb7c0d4569fddc89cbea54b42f163e0c789351d98810a513895ab44b47020b"), true)
	blockNumberOrHashRef := &blockNumberOrHash

	_, err := ethCall(api, context.Background(), ethapi.CallArgs{
		From: &from,
		To:   &to,
	}, blockNumberOrHashRef, nil, nil)
	require.EqualError(t, err, "hash 3fcb7c0d4569fddc89cbea54b42f163e0c789351d98810a513895ab44b47020b is not currently canonical")
}

func TestEthCallToOldBlock(t *testing.T) {
	ethCallBlockNumber := rpc.BlockNumber(2)

	m, bankAddress, contractAddress, _ := chainWithDeployedContract(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	callData := hexutil.MustDecode("0x2e64cec1")
	callDataBytes := hexutil.Bytes(callData)

	blockNumberOrHash := rpc.BlockNumberOrHashWithNumber(ethCallBlockNumber)
	blockNumberOrHashRef := &blockNumberOrHash

	_, err := ethCall(api, context.Background(), ethapi.CallArgs{
		From: &bankAddress,
		To:   &contractAddress,
		Data: &callDataBytes,
	}, blockNumberOrHashRef, nil, nil)
	require.NoError(t, err)
}

func runCommitmentV3Tests(t *testing.T, test func(*testing.T, bool)) {
	t.Helper()
	for _, tc := range []struct {
		name string
		v3   bool
	}{
		{name: "v3-off", v3: false},
		{name: "v3-on", v3: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			test(t, tc.v3)
		})
	}
}

func requireCommitmentVariant(t *testing.T, m *execmoduletester.ExecModuleTester, wantV3 bool) {
	t.Helper()
	tx, err := m.DB.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer domains.Close()

	wantVariant := commitment.VariantHexPatriciaTrie
	wantKey := commitment.KeyCommitmentState
	otherKey := commitment.KeyCommitmentV3State
	if wantV3 {
		wantVariant = commitment.VariantCommitmentV3
		wantKey, otherKey = otherKey, wantKey
	}
	require.Equal(t, wantVariant, domains.GetCommitmentCtx().Trie().Variant())
	state, _, err := tx.GetLatest(kv.CommitmentDomain, wantKey, kv.GetLatestOptions{})
	require.NoError(t, err)
	require.NotEmpty(t, state)
	otherState, _, err := tx.GetLatest(kv.CommitmentDomain, otherKey, kv.GetLatestOptions{})
	require.NoError(t, err)
	require.Empty(t, otherState)
	if wantV3 {
		_, _, _, err = commitment.DecodeCommitmentV3State(state)
		require.NoError(t, err)
	}
}

func TestGetProof(t *testing.T) {
	runCommitmentV3Tests(t, testGetProof)
}

// TestGetAccount checks eth_getAccount against eth_getProof, the account's existence and the hash of its code, for
// accounts that are created, changed and never exist, at every block.
func TestGetAccount(t *testing.T) {
	runCommitmentV3Tests(t, testGetAccount)
}

func testGetAccount(t *testing.T, v3 bool) {
	statecfg.EnableHistoricalCommitment()
	m, bankAddr, contractAddr, receiverAddr := chainWithDeployedContract(t)
	require.NoError(t, m.DB.Update(m.Ctx, func(tx kv.RwTx) error { return rawdb.WriteDBCommitmentHistoryEnabled(tx, true) }))
	requireCommitmentVariant(t, m, v3)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	missing := common.HexToAddress("0xdeaddeaddeaddeaddeaddeaddeaddeaddeaddead0")

	roots := map[common.Hash]bool{}
	for n := range uint64(7) {
		selector := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(n))
		for _, addr := range []common.Address{bankAddr, contractAddr, receiverAddr, missing} {
			account, err := api.GetAccount(m.Ctx, addr, &selector)
			require.NoError(t, err)
			exists, err := api.Exist(m.Ctx, addr, selector)
			require.NoError(t, err)
			if !exists {
				require.Nil(t, account, "%s at %d", addr, n)
				continue
			}
			proof, err := api.GetProof(m.Ctx, addr, nil, &selector)
			require.NoError(t, err)
			code, err := CodeBytes(api, m.Ctx, addr, &selector)
			require.NoError(t, err)
			require.Equal(t, Account{Balance: *proof.Balance, Nonce: proof.Nonce, CodeHash: crypto.Keccak256Hash(code), StorageRoot: proof.StorageHash}, *account, "%s at %d", addr, n)
			if addr == contractAddr {
				roots[account.StorageRoot] = true
			} else {
				require.Equal(t, empty.RootHash, account.StorageRoot)
			}
		}
	}
	// The contract's storage changes after its deployment, so the blocks give it more than one root.
	require.Greater(t, len(roots), 1)

	account, err := api.GetAccount(m.Ctx, missing, nil)
	require.NoError(t, err)
	encoded, err := json.Marshal(account)
	require.NoError(t, err)
	require.Equal(t, "null", string(encoded))

	// An earlier block needs the commitment history, as for eth_getProof. The API reads the setting once.
	require.NoError(t, m.DB.Update(m.Ctx, func(tx kv.RwTx) error { return rawdb.WriteDBCommitmentHistoryEnabled(tx, false) }))
	earlier := rpc.BlockNumberOrHashWithNumber(1)
	noHistory := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	_, err = noHistory.GetAccount(m.Ctx, bankAddr, &earlier)
	requirePrunedHistoryCode(t, err)
	const wantMsg = "Pruned history unavailable: old data not available due to pruning: an earlier block requires commitment history, which this node does not keep: sync the node with --prune.include-commitment-history"
	require.EqualError(t, err, wantMsg)
	_, err = noHistory.GetProof(m.Ctx, bankAddr, nil, &earlier)
	require.EqualError(t, err, wantMsg)
}

// TestAccountMethodsOverJSONRPC checks eth_getAccount and eth_getAccountInfo as a client sees them, against the sibling
// methods: the field names and values, null for a missing account, an omitted block as latest, and pending.
func TestAccountMethodsOverJSONRPC(t *testing.T) {
	m, bankAddr, contractAddr, _ := chainWithDeployedContract(t)
	server := rpc.NewServer(50, false, false, true, log.New(), 100)
	require.NoError(t, server.RegisterName("eth", EthAPI(newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil))))
	client := rpc.DialInProc(server, log.New())
	t.Cleanup(func() {
		client.Close()
		server.Stop()
	})
	call := func(method string, params ...any) (string, error) {
		var res json.RawMessage
		err := client.CallContext(m.Ctx, &res, method, params...)
		return string(res), err
	}
	value := func(method string, params ...any) string {
		res, err := call(method, params...)
		require.NoError(t, err, method)
		return res
	}
	missing := common.HexToAddress("0xdeaddeaddeaddeaddeaddeaddeaddeaddeaddead0")

	for _, addr := range []common.Address{bankAddr, contractAddr, missing} {
		account, info := value("eth_getAccount", addr, "latest"), value("eth_getAccountInfo", addr, "latest")
		require.Equal(t, account, value("eth_getAccount", addr), "omitted block is latest")
		require.Equal(t, info, value("eth_getAccountInfo", addr), "omitted block is latest")

		balance, nonce, code := value("eth_getBalance", addr, "latest"), value("eth_getTransactionCount", addr, "latest"), value("eth_getCode", addr, "latest")
		require.JSONEq(t, fmt.Sprintf(`{"balance":%s,"nonce":%s,"code":%s}`, balance, nonce, code), info, "%s", addr)
		if addr == missing {
			require.Equal(t, "null", account)
			require.JSONEq(t, `{"balance":"0x0","nonce":"0x0","code":"0x"}`, info)
			continue
		}
		var proof accounts.AccProofResult
		require.NoError(t, json.Unmarshal([]byte(value("eth_getProof", addr, []string{}, "latest")), &proof))
		var codeBytes hexutil.Bytes
		require.NoError(t, json.Unmarshal([]byte(code), &codeBytes))
		require.JSONEq(t, fmt.Sprintf(`{"balance":%s,"nonce":%s,"codeHash":%q,"storageRoot":%q}`, balance, nonce, crypto.Keccak256Hash(codeBytes).Hex(), proof.StorageHash.Hex()), account, "%s", addr)
	}

	// pending: eth_getAccount rejects it as eth_getProof does, eth_getAccountInfo answers as eth_getBalance does.
	_, wantErr := call("eth_getProof", bankAddr, []string{}, "pending")
	_, err := call("eth_getAccount", bankAddr, "pending")
	require.Error(t, wantErr)
	require.Equal(t, wantErr, err)
	var info AccountInfo
	require.NoError(t, json.Unmarshal([]byte(value("eth_getAccountInfo", bankAddr, "pending")), &info))
	require.JSONEq(t, value("eth_getBalance", bankAddr, "pending"), fmt.Sprintf("%q", info.Balance.String()))
}

func testGetProof(t *testing.T, v3 bool) {
	maxGetProofRewindBlockCount := 1      // Note, this is unsafe for parallel tests, but, this test is the only consumer for now
	statecfg.EnableHistoricalCommitment() // enable commitment history to test historical proofs
	m, bankAddr, contractAddr, receiverAddress := chainWithDeployedContract(t)
	require.NoError(t, m.DB.Update(context.Background(), func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	requireCommitmentVariant(t, m, v3)
	cfg := &rpccfg.EthApiConfig{
		GasCap:                      5000000,
		FeeCap:                      ethconfig.Defaults.RPCTxFeeCap,
		ReturnDataLimit:             100_000,
		AllowUnprotectedTxs:         false,
		MaxGetProofRewindBlockCount: maxGetProofRewindBlockCount,
		SubscribeLogsChannelSize:    128,
		RpcTxSyncDefaultTimeout:     20 * time.Second,
		RpcTxSyncMaxTimeout:         1 * time.Minute,
	}
	api := NewEthAPI(newBaseApiForTest(m), m.DB, nil, nil, nil, cfg, log.New())

	key := func(b byte) hexutil.Bytes {
		result := common.Hash{}
		result[31] = b
		return result[:]
	}
	_ = bankAddr

	tests := []struct {
		name        string
		blockNum    uint64
		addr        common.Address
		storageKeys []hexutil.Bytes
		stateVal    uint64
		expectedErr string
	}{
		{
			name:     "genesisBlockEOA",
			addr:     bankAddr,
			blockNum: 0,
		},
		{
			name:     "genesisBlockNoAccount",
			addr:     common.HexToAddress("0xdeaddeaddeaddeaddeaddeaddeaddeaddeaddead0"),
			blockNum: 0,
		},
		{
			name:     "currentBlockNoState",
			addr:     contractAddr,
			blockNum: 6,
		},
		{
			name:     "currentBlockEOA",
			addr:     bankAddr,
			blockNum: 6,
		},
		{
			name:     "currentBlockNoAccount",
			addr:     common.HexToAddress("0xdeaddeaddeaddeaddeaddeaddeaddeaddeaddead0"),
			blockNum: 6,
		},
		{
			name:        "currentBlockWithState",
			addr:        contractAddr,
			blockNum:    6,
			storageKeys: []hexutil.Bytes{key(0), key(4), key(8), key(10)},
			stateVal:    2,
		},
		{
			name:        "currentBlockWithStateAndShortKeys",
			addr:        contractAddr,
			blockNum:    6,
			storageKeys: []hexutil.Bytes{{0x0}, {0x4}, {0x8}, {0x0a}},
			stateVal:    2,
		},
		{
			name:        "currentBlockWithMissingState",
			addr:        contractAddr,
			storageKeys: []hexutil.Bytes{hexutil.FromHex("0xdeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddead")},
			blockNum:    6,
			stateVal:    0,
		},
		{
			name:        "currentBlockEOAMissingState",
			addr:        bankAddr,
			storageKeys: []hexutil.Bytes{hexutil.FromHex("0xdeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddead")},
			blockNum:    6,
			stateVal:    0,
		},
		{
			name:        "currentBlockNoAccountMissingState",
			addr:        common.HexToAddress("0xdeaddeaddeaddeaddeaddeaddeaddeaddeaddead0"),
			storageKeys: []hexutil.Bytes{hexutil.FromHex("0xdeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddeaddead")},
			blockNum:    6,
			stateVal:    0,
		},
		{
			name:        "olderBlockWithState",
			addr:        contractAddr,
			blockNum:    2,
			storageKeys: []hexutil.Bytes{key(1), key(5), key(9), key(13)},
			stateVal:    1,
		},
		{
			name:     "notCreatedYetAccount",
			addr:     receiverAddress, // receiver address only starts existing at block 4
			blockNum: 3,
		},
		{
			name:     "createdAccountAtBlock", // account created at block 4, proof requested at block 4, latest=6
			addr:     receiverAddress,         // receiver address only starts existing at block 4
			blockNum: 4,
		},
		{
			name:     "createdAccountBlockAfter", // account created at block 4, proof requested at block 5, latest=6
			addr:     receiverAddress,            // receiver address only starts existing at block 4
			blockNum: 5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proof, err := api.GetProof(
				context.Background(),
				tt.addr,
				tt.storageKeys,
				bnhPtr(rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(tt.blockNum))),
			)
			if tt.expectedErr != "" {
				require.EqualError(t, err, tt.expectedErr)
				require.Nil(t, proof)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, proof)

			tx, err := m.DB.BeginTemporalRo(context.Background())
			require.NoError(t, err)
			defer tx.Rollback()
			header, err := api.headerByNumber(context.Background(), rpc.BlockNumber(tt.blockNum), tx)
			require.NoError(t, err)

			require.Equal(t, tt.addr, proof.Address)
			err = trie.VerifyAccountProof(header.Root, proof)
			require.NoError(t, err)

			require.Len(t, proof.StorageProof, len(tt.storageKeys))
			for _, storageKey := range tt.storageKeys {
				found := false
				for _, storageProof := range proof.StorageProof {
					var proofKeyHashBytes, storageKeyBytes []byte
					proofKeyHashBytes = hexutil.FromHex(storageProof.Key)
					storageKeyBytes = storageKey
					if !bytes.Equal(proofKeyHashBytes, storageKeyBytes) {
						continue
					}
					found = true
					require.Equal(t, tt.stateVal, (*uint256.Int)(storageProof.Value).Uint64())
					err = trie.VerifyStorageProof(proof.StorageHash, storageProof)
					require.NoError(t, err)
				}
				require.True(t, found, "did not find storage proof for key=%x", storageKey)
			}
		})
	}
}

func TestGetProofHistoricalCommitmentV3(t *testing.T) {
	m, testChain := newV3HistoryTestExecModule(t)
	require.NoError(t, m.InsertChain(testChain))
	requireCommitmentVariant(t, m, true)

	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	const blockNum = 2
	proof, err := api.GetProof(context.Background(), m.Address, nil, bnhPtr(rpc.BlockNumberOrHashWithNumber(blockNum)))
	require.NoError(t, err)
	require.NotNil(t, proof)
	require.NotEmpty(t, proof.AccountProof)
	require.NotZero(t, (*uint256.Int)(proof.Balance).Uint64())

	require.NoError(t, trie.VerifyAccountProof(testChain.Blocks[blockNum-1].Root(), proof))
}

type missingHeaderBlockReader struct {
	dbservices.FullBlockReader
}

func (missingHeaderBlockReader) HeaderByNumber(context.Context, kv.Getter, uint64) (*types.Header, error) {
	return nil, nil
}

func TestGetProofMissingHeader(t *testing.T) {
	runCommitmentV3Tests(t, testGetProofMissingHeader)
}

func testGetProofMissingHeader(t *testing.T, v3 bool) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() {
		statecfg.Schema = previousSchema
	})

	m, bankAddr, _, _ := chainWithDeployedContract(t)
	requireCommitmentVariant(t, m, v3)
	base := newBaseApiForTest(m)
	base._blockReader = missingHeaderBlockReader{FullBlockReader: base._blockReader}
	api := newEthApiForTest(base, m.DB, nil, nil)

	proof, err := api.GetProof(
		context.Background(),
		bankAddr,
		nil,
		bnhPtr(rpc.BlockNumberOrHashWithNumber(6)),
	)
	require.EqualError(t, err, "header not found for block 6")
	require.Nil(t, proof)
}

func TestGetProofPinsReadSnapshot(t *testing.T) {
	runCommitmentV3Tests(t, testGetProofPinsReadSnapshot)
}

func testGetProofPinsReadSnapshot(t *testing.T, v3 bool) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() {
		statecfg.Schema = previousSchema
	})

	m, _, contractAddress, _ := chainWithDeployedContract(t)
	requireCommitmentVariant(t, m, v3)

	roTx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer roTx.Rollback()

	publishedDomains, err := execctx.NewSharedDomains(m.Ctx, roTx, m.Log)
	require.NoError(t, err)
	defer publishedDomains.Close()

	storageKey := common.Hash{}
	compositeKey := make([]byte, 0, len(contractAddress)+len(storageKey))
	compositeKey = append(compositeKey, contractAddress[:]...)
	compositeKey = append(compositeKey, storageKey[:]...)
	require.NoError(t, publishedDomains.DomainPut(kv.StorageDomain, roTx, compositeKey, []byte{3}, 1, nil))

	stateCache := &execmodule.Cache{}
	stateCache.SetPublishedSD(func() *execctx.SharedDomains { return publishedDomains })
	base := newBaseApiForTest(m)
	base.stateCache = stateCache
	api := newEthApiForTest(base, m.DB, nil, nil)

	proof, _, err := api.getProof(
		m.Ctx,
		roTx,
		contractAddress,
		[]StorageKeysInfo{{Hash: storageKey, KeyLength: len(storageKey)}},
		6,
		true,
		log.New(),
	)
	require.NoError(t, err)
	require.NotNil(t, proof)
	require.Equal(t, uint64(2), (*uint256.Int)(proof.StorageProof[0].Value).Uint64())
}

func TestGetProofIgnoresNewerSharedBranchCache(t *testing.T) {
	runCommitmentV3Tests(t, testGetProofIgnoresNewerSharedBranchCache)
}

func testGetProofIgnoresNewerSharedBranchCache(t *testing.T, v3 bool) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() {
		statecfg.Schema = previousSchema
	})

	m, _, contractAddress, _ := chainWithDeployedContract(t)
	requireCommitmentVariant(t, m, v3)
	roTx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer roTx.Rollback()

	provider, ok := roTx.AggTx().(branchcache.BranchCacheProvider)
	require.True(t, ok)
	branchCache := provider.BranchCache()
	require.NotNil(t, branchCache)
	branchCache.Clear()
	t.Cleanup(branchCache.Clear)

	rootKey := nibbles.HexToCompact(nil)
	_, snapshotTxNum, err := rawdbv3.TxNums.Last(roTx)
	require.NoError(t, err)
	newerRootBranch := make(branch.BranchData, 4)
	branchCache.Put(rootKey, newerRootBranch, 0, snapshotTxNum+1)
	cachedRootBranch, _, ok := branchCache.Get(rootKey)
	require.True(t, ok)
	require.Equal(t, []byte(newerRootBranch), cachedRootBranch)

	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	storageKey := common.Hash{}
	proof, _, err := api.getProof(
		m.Ctx,
		roTx,
		contractAddress,
		[]StorageKeysInfo{{Hash: storageKey, KeyLength: len(storageKey)}},
		6,
		true,
		log.New(),
	)
	require.NoError(t, err)
	require.NotNil(t, proof)
	require.Equal(t, uint64(2), (*uint256.Int)(proof.StorageProof[0].Value).Uint64())
}

func TestGetProofGenesisPrunedCommitmentHistory(t *testing.T) {
	runCommitmentV3Tests(t, testGetProofGenesisPrunedCommitmentHistory)
}

func testGetProofGenesisPrunedCommitmentHistory(t *testing.T, v3 bool) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	m, bankAddr, _, _ := chainWithDeployedContract(t)
	requireCommitmentVariant(t, m, v3)
	pruneCommitmentHistoryBelow(t, m, 3)

	ctx := context.Background()
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	proof, err := api.GetProof(ctx, bankAddr, nil, bnhPtr(rpc.BlockNumberOrHashWithNumber(0)))
	requirePrunedProofError(t, err)
	require.Nil(t, proof)

	caps, err := api.Capabilities(ctx)
	require.NoError(t, err)
	require.Zero(t, uint64(*caps.State.OldestBlock), "ordinary state history is still retained")
	require.False(t, caps.StateProofs.Disabled)
	oldest := uint64(*caps.StateProofs.OldestBlock)
	require.Positive(t, oldest, "proofs must not advertise pruned commitment history")
	proof, err = api.GetProof(ctx, bankAddr, nil, bnhPtr(rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(oldest))))
	require.NoError(t, err, "the advertised proof boundary must be readable")
	require.NotNil(t, proof)
	_, err = api.GetProof(ctx, bankAddr, nil, bnhPtr(rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(oldest-1))))
	requirePrunedProofError(t, err)
}

// pruneCommitmentHistoryBelow enables commitment history and drops it before block, as on a node
// that keeps it only for recent blocks.
func pruneCommitmentHistoryBelow(t *testing.T, m *execmoduletester.ExecModuleTester, block uint64) {
	t.Helper()
	ctx := t.Context()
	tx, err := m.DB.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, rawdb.WriteDBCommitmentHistoryEnabled(tx, true))
	pruneTo, err := m.BlockReader.TxnumReader().Min(ctx, tx, block)
	require.NoError(t, err)
	c, err := tx.RwCursorDupSort(kv.TblCommitmentHistoryKeys)
	require.NoError(t, err)
	defer c.Close()
	for {
		k, _, err := c.First()
		require.NoError(t, err)
		if k == nil || binary.BigEndian.Uint64(k) >= pruneTo {
			break
		}
		require.NoError(t, c.DeleteCurrentDuplicates())
	}
	c.Close()
	require.NoError(t, tx.Commit())
}

// chainWithoutStoredCommitmentHistory builds a chain that stores no commitment history while its
// DB flag says commitment history is kept.
func chainWithoutStoredCommitmentHistory(t *testing.T, v3 bool) (*execmoduletester.ExecModuleTester, common.Address) {
	t.Helper()
	previousSchema := statecfg.Schema
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	cfg := statecfg.Schema.CommitmentDomain
	cfg.Hist.HistoryDisabled = true
	cfg.Hist.SnapshotsDisabled = true
	statecfg.Schema.CommitmentDomain = cfg

	m, bankAddr, _, _ := chainWithDeployedContract(t)
	requireCommitmentVariant(t, m, v3)
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	return m, bankAddr
}

func requirePrunedProofError(t *testing.T, err error) {
	t.Helper()
	require.ErrorIs(t, err, state.ErrPruned)
	var coded rpc.Error
	require.ErrorAs(t, err, &coded)
	require.Equal(t, 4444, coded.ErrorCode())

	encoded, err := json.Marshal(rpc.NewJsonErrorFromErr(err))
	require.NoError(t, err)
	var wire map[string]any
	require.NoError(t, json.Unmarshal(encoded, &wire))
	require.InDelta(t, 4444, wire["code"], 0)
	require.NotContains(t, wire, "data")
}

func TestGetProofWithoutCommitmentHistory(t *testing.T) {
	runCommitmentV3Tests(t, testGetProofWithoutCommitmentHistory)
}

func testGetProofWithoutCommitmentHistory(t *testing.T, v3 bool) {
	m, bankAddr, _, _ := chainWithDeployedContract(t)
	requireCommitmentVariant(t, m, v3)
	ctx := context.Background()
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, false)
	}))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	proof, err := api.GetProof(ctx, bankAddr, nil, bnhPtr(rpc.BlockNumberOrHashWithNumber(1)))
	requirePrunedProofError(t, err)
	require.Nil(t, proof)

	proof, err = api.GetProof(ctx, bankAddr, nil, bnhPtr(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
	require.NoError(t, err)
	require.NotNil(t, proof)
}

func TestGetProofCommitmentNotAtRequestedBlock(t *testing.T) {
	runCommitmentV3Tests(t, testGetProofCommitmentNotAtRequestedBlock)
}

func testGetProofCommitmentNotAtRequestedBlock(t *testing.T, v3 bool) {
	m, bankAddr := chainWithoutStoredCommitmentHistory(t, v3)
	ctx := context.Background()
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	proof, err := api.GetProof(ctx, bankAddr, nil, bnhPtr(rpc.BlockNumberOrHashWithNumber(1)))
	requirePrunedProofError(t, err)
	require.ErrorContains(t, err, "commitment trie for block 1")
	require.Nil(t, proof)
}

// TestGetProofStorageKeyEncoding pins the storage-key echo format eth_getProof shares
// with geth for keys of at most 32 bytes: a shorter key comes back canonicalized, a
// full 32-byte key comes back verbatim.
func TestGetProofStorageKeyEncoding(t *testing.T) {
	t.Parallel()

	hashSizedKey := "0x00000000000000000000000000000000000000000000000000000000deadbeef"
	tests := []struct {
		name string
		key  []byte
		want string
	}{
		{"single byte", []byte{0x0a}, "0xa"},
		{"leading zero byte dropped", []byte{0x00, 0xde, 0xad}, "0xdead"},
		{"no leading zeros", []byte{0xde, 0xad, 0xbe, 0xef}, "0xdeadbeef"},
		{"zero", []byte{0x00}, "0x0"},
		{"hash sized key kept verbatim", hexutil.FromHex(hashSizedKey), hashSizedKey},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			info := StorageKeysInfo{KeyLength: len(tt.key)}
			info.Hash.SetBytes(tt.key)
			require.Equal(t, tt.want, info.EncodeKey())
		})
	}
}

// Odd-length keys are read as if left-padded with a zero digit, and a key of more than 32 bytes
// is rejected; every other input decodes, or fails, exactly as it does for []hexutil.Bytes.
func TestStorageKeysUnmarshalJSON(t *testing.T) {
	t.Parallel()

	slotOne := common.BytesToHash([]byte{0x01})
	hashKey := hexutil.Bytes(slotOne[:])
	tests := []struct {
		name  string
		input string
		want  StorageKeys
	}{
		{"empty list", `[]`, StorageKeys{}},
		{"empty key", `["0x"]`, StorageKeys{{}}},
		{"odd length", `["0x0","0x1","0xabc","0X1"]`, StorageKeys{{0x00}, {0x01}, {0x0a, 0xbc}, {0x01}}},
		{"odd length keeps leading zeros", `["0x001"]`, StorageKeys{{0x00, 0x01}}},
		{"even length", `["0x01","0x0abc"]`, StorageKeys{{0x01}, {0x0a, 0xbc}}},
		{"63 digits", `["0x` + strings.Repeat("0", 62) + `1"]`, StorageKeys{hashKey}},
		{"64 digits", `["0x` + strings.Repeat("0", 63) + `1"]`, StorageKeys{hashKey}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var got StorageKeys
			require.NoError(t, json.Unmarshal([]byte(tt.input), &got))
			require.Equal(t, tt.want, got)
		})
	}

	// Not first: a check of the first key alone would accept these lists.
	for _, input := range []string{`["0x04","0x` + strings.Repeat("0", 64) + `1"]`, `["0x04","0x` + strings.Repeat("00", 33) + `"]`} {
		t.Run("error too long "+input, func(t *testing.T) {
			t.Parallel()
			var got StorageKeys
			require.EqualError(t, json.Unmarshal([]byte(input), &got), "storage key too long (max 32 bytes, got 33)")
		})
	}

	for _, input := range []string{`["01"]`, `["0x01","01"]`, `["0xg1"]`, `["0x1g"]`, `[1]`, `[null]`} {
		t.Run("error "+input, func(t *testing.T) {
			t.Parallel()
			var want []hexutil.Bytes
			wantErr := json.Unmarshal([]byte(input), &want)
			require.Error(t, wantErr)
			var got StorageKeys
			require.EqualError(t, json.Unmarshal([]byte(input), &got), wantErr.Error())
		})
	}
}

// TestGetProofRequestShapes covers the shapes eth_getProof must honour: the account
// fields for each account shape, the block parameter forms execution-apis allows, and
// the storage-key list rules.
func TestGetProofRequestShapes(t *testing.T) {
	runCommitmentV3Tests(t, testGetProofRequestShapes)
}

func testGetProofRequestShapes(t *testing.T, v3 bool) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })

	m, bankAddr, contractAddr, _ := chainWithDeployedContract(t)
	ctx := context.Background()
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	head := bnhPtr(rpc.BlockNumberOrHashWithNumber(6))

	key := func(b byte) hexutil.Bytes {
		k := common.Hash{}
		k[31] = b
		return k[:]
	}

	headProof, err := api.GetProof(ctx, bankAddr, nil, head)
	require.NoError(t, err)

	// Block 3, not the head: blocks 4 to 6 are empty, so a by-hash lookup that regressed
	// to resolving "latest" would still match a head-block proof.
	var midHash common.Hash
	require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
		var err error
		midHash, _, err = m.BlockReader.CanonicalHash(ctx, tx, 3)
		return err
	}))
	midProof, err := api.GetProof(ctx, bankAddr, nil, bnhPtr(rpc.BlockNumberOrHashWithNumber(3)))
	require.NoError(t, err)

	// An account with an empty storage trie answers a key request with an empty proof
	// array, the shape geth and besu use, rather than reth's 0x80 sentinel node.
	t.Run("eoa", func(t *testing.T) {
		proof, err := api.GetProof(ctx, bankAddr, []hexutil.Bytes{key(0)}, head)
		require.NoError(t, err)
		require.Equal(t, bankAddr, proof.Address)
		require.Equal(t, empty.CodeHash, proof.CodeHash)
		require.Equal(t, empty.RootHash, proof.StorageHash)
		require.False(t, (*uint256.Int)(proof.Balance).IsZero())
		require.NotEmpty(t, proof.AccountProof)
		require.Len(t, proof.StorageProof, 1)
		require.Empty(t, proof.StorageProof[0].Proof)
		require.True(t, (*uint256.Int)(proof.StorageProof[0].Value).IsZero())
	})

	t.Run("contract", func(t *testing.T) {
		proof, err := api.GetProof(ctx, contractAddr, nil, head)
		require.NoError(t, err)
		require.Equal(t, contractAddr, proof.Address)
		require.NotEqual(t, empty.CodeHash, proof.CodeHash)
		require.NotEqual(t, empty.RootHash, proof.StorageHash)
		require.Equal(t, hexutil.Uint64(1), proof.Nonce)
	})

	t.Run("no account", func(t *testing.T) {
		missing := common.HexToAddress("0x0000000000000000000000000000000000000001")
		proof, err := api.GetProof(ctx, missing, []hexutil.Bytes{key(0)}, head)
		require.NoError(t, err)
		require.Equal(t, missing, proof.Address)
		require.Equal(t, hexutil.Uint64(0), proof.Nonce)
		require.True(t, (*uint256.Int)(proof.Balance).IsZero())
		require.Equal(t, common.Hash{}, proof.CodeHash)
		require.Equal(t, common.Hash{}, proof.StorageHash)
		require.NotEmpty(t, proof.AccountProof, "a missing account still needs an exclusion proof")
		require.Len(t, proof.StorageProof, 1)
		require.Empty(t, proof.StorageProof[0].Proof)
		require.True(t, (*uint256.Int)(proof.StorageProof[0].Value).IsZero())
	})

	t.Run("omitted block defaults to latest", func(t *testing.T) {
		proof, err := api.GetProof(ctx, bankAddr, nil, nil)
		require.NoError(t, err)
		require.Equal(t, headProof.AccountProof, proof.AccountProof)
	})

	t.Run("by canonical hash", func(t *testing.T) {
		proof, err := api.GetProof(ctx, bankAddr, nil, bnhPtr(rpc.BlockNumberOrHashWithHash(midHash, true)))
		require.NoError(t, err)
		require.Equal(t, midProof.AccountProof, proof.AccountProof)
		require.NotEqual(t, headProof.AccountProof, proof.AccountProof, "a block hash must not resolve to latest")
	})

	t.Run("earliest tag is genesis", func(t *testing.T) {
		proof, err := api.GetProof(ctx, bankAddr, nil, bnhPtr(rpc.BlockNumberOrHashWithNumber(rpc.EarliestBlockNumber)))
		require.NoError(t, err)
		require.Equal(t, hexutil.Uint64(0), proof.Nonce, "the bank has sent no transaction at genesis")
		require.NotEqual(t, headProof.AccountProof, proof.AccountProof)
	})

	t.Run("pending is rejected", func(t *testing.T) {
		proof, err := api.GetProof(ctx, bankAddr, nil, bnhPtr(rpc.BlockNumberOrHashWithNumber(rpc.PendingBlockNumber)))
		require.ErrorIs(t, err, errPendingStateNotSupported)
		require.Nil(t, proof)
	})

	t.Run("unknown block", func(t *testing.T) {
		proof, err := api.GetProof(ctx, bankAddr, nil, bnhPtr(rpc.BlockNumberOrHashWithNumber(999_999)))
		var notFound rpc.BlockNotFoundErr
		require.ErrorAs(t, err, &notFound)
		require.Nil(t, proof)
	})

	t.Run("non-canonical hash", func(t *testing.T) {
		side := writeNonCanonicalTestBlock(t, m)
		for _, requireCanonical := range []bool{true, false} {
			proof, err := api.GetProof(ctx, bankAddr, nil, bnhPtr(rpc.BlockNumberOrHashWithHash(side.Hash(), requireCanonical)))
			require.ErrorAs(t, err, &rpchelper.NonCanonicalHashError{}, "requireCanonical=%v", requireCanonical)
			require.Nil(t, proof)
		}
	})

	t.Run("too many keys", func(t *testing.T) {
		proof, err := api.GetProof(ctx, contractAddr, make([]hexutil.Bytes, maxGetProofKeys+1), head)
		require.Nil(t, proof)
		var customErr *rpc.CustomError
		require.ErrorAs(t, err, &customErr)
		require.Equal(t, rpc.ErrCodeInvalidParams, customErr.ErrorCode())
	})

	t.Run("duplicate keys each get a proof, in request order", func(t *testing.T) {
		keys := []hexutil.Bytes{key(4), key(0), key(4)}
		proof, err := api.GetProof(ctx, contractAddr, keys, head)
		require.NoError(t, err)
		require.Len(t, proof.StorageProof, len(keys))
		for i, k := range keys {
			require.Equal(t, hexutil.Encode(k), proof.StorageProof[i].Key)
		}
		require.Equal(t, proof.StorageProof[0], proof.StorageProof[2])
	})

	t.Run("odd-length keys match their even-length form", func(t *testing.T) {
		server := rpc.NewServer(50, false, false, true, log.New(), 100)
		require.NoError(t, server.RegisterName("eth", EthAPI(api)))
		client := rpc.DialInProc(server, log.New())
		t.Cleanup(func() { client.Close(); server.Stop() })

		getProof := func(keys ...string) string {
			var res json.RawMessage
			require.NoError(t, client.CallContext(ctx, &res, "eth_getProof", contractAddr, keys, "0x6"))
			return string(res)
		}
		zeros := strings.Repeat("0", 62)
		require.JSONEq(t,
			getProof("0x00", "0x04", "0x08", "0x0a", "0x0"+zeros+"4"),
			getProof("0x0", "0x4", "0x8", "0xa", "0x"+zeros+"4"))
	})
}

// TestGetProofJSONShape pins the wire format the execution-apis fixtures require: an
// empty storage-key list serializes as an array rather than null, and a short key is
// echoed minimized next to a zero value.
func TestGetProofJSONShape(t *testing.T) {
	runCommitmentV3Tests(t, testGetProofJSONShape)
}

func testGetProofJSONShape(t *testing.T, v3 bool) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })

	m, bankAddr, _, _ := chainWithDeployedContract(t)
	requireCommitmentVariant(t, m, v3)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	ctx := context.Background()
	head := bnhPtr(rpc.BlockNumberOrHashWithNumber(6))

	t.Run("no keys serializes as an empty array", func(t *testing.T) {
		proof, err := api.GetProof(ctx, bankAddr, nil, head)
		require.NoError(t, err)
		encoded, err := json.Marshal(proof)
		require.NoError(t, err)
		require.Contains(t, string(encoded), `"storageProof":[]`)
	})

	t.Run("short key echoes minimized", func(t *testing.T) {
		proof, err := api.GetProof(ctx, bankAddr, []hexutil.Bytes{{0x00}}, head)
		require.NoError(t, err)
		encoded, err := json.Marshal(proof)
		require.NoError(t, err)
		require.Contains(t, string(encoded), `"storageProof":[{"key":"0x0","value":"0x0","proof":[]}]`)
	})
}

func TestGetBlockByTimestampLatestTime(t *testing.T) {
	ctx := context.Background()
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)

	latestBlock, err := m.BlockReader.CurrentBlock(tx)
	require.NoError(t, err)
	response := ethapi.RPCMarshalBlock(latestBlock, true, false)
	if rpc.BlockNumber(latestBlock.NumberU64()) == rpc.PendingBlockNumber {
		response.MarkPending()
	}

	block, err := api.GetBlockByTimestamp(ctx, rpc.Timestamp(latestBlock.Time()), false)
	require.NoError(t, err)

	require.Equal(t, response.Timestamp, block.Timestamp)
	require.Equal(t, response.Hash, block.Hash)
}

func TestGetBlockByTimestampOldestTime(t *testing.T) {
	ctx := context.Background()
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)

	oldestBlock, err := m.BlockReader.BlockByNumber(m.Ctx, tx, 0)
	require.NoError(t, err)

	response := ethapi.RPCMarshalBlock(oldestBlock, true, false)
	if rpc.BlockNumber(oldestBlock.NumberU64()) == rpc.PendingBlockNumber {
		response.MarkPending()
	}

	block, err := api.GetBlockByTimestamp(ctx, rpc.Timestamp(oldestBlock.Time()), false)
	require.NoError(t, err)

	require.Equal(t, response.Timestamp, block.Timestamp)
	require.Equal(t, response.Hash, block.Hash)
}

func TestGetBlockByTimeHigherThanLatestBlock(t *testing.T) {
	ctx := context.Background()
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)

	latestBlock, err := m.BlockReader.CurrentBlock(tx)
	require.NoError(t, err)

	response := ethapi.RPCMarshalBlock(latestBlock, true, false)
	if rpc.BlockNumber(latestBlock.NumberU64()) == rpc.PendingBlockNumber {
		response.MarkPending()
	}

	block, err := api.GetBlockByTimestamp(ctx, rpc.Timestamp(latestBlock.Time()+999999999999), false)
	require.NoError(t, err)

	require.Equal(t, response.Timestamp, block.Timestamp)
	require.Equal(t, response.Hash, block.Hash)
}

func TestGetBlockByTimeMiddle(t *testing.T) {
	ctx := context.Background()
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)

	currentHeader := rawdb.ReadCurrentHeader(tx)
	oldestHeader, err := api._blockReader.HeaderByNumber(ctx, tx, 0)
	require.NoError(t, err)
	require.NotNil(t, oldestHeader)

	middleNumber := (currentHeader.Number.Uint64() + oldestHeader.Number.Uint64()) / 2
	middleBlock, err := m.BlockReader.BlockByNumber(m.Ctx, tx, middleNumber)
	require.NoError(t, err)

	response := ethapi.RPCMarshalBlock(middleBlock, true, false)
	if rpc.BlockNumber(middleBlock.NumberU64()) == rpc.PendingBlockNumber {
		response.MarkPending()
	}

	block, err := api.GetBlockByTimestamp(ctx, rpc.Timestamp(middleBlock.Time()), false)
	require.NoError(t, err)
	require.Equal(t, response.Timestamp, block.Timestamp)
	require.Equal(t, response.Hash, block.Hash)
}

func TestGetBlockByTimestamp(t *testing.T) {
	ctx := context.Background()
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)

	highestBlockNumber := rawdb.ReadCurrentHeader(tx).Number
	pickedBlock, err := m.BlockReader.BlockByNumber(m.Ctx, tx, highestBlockNumber.Uint64()/3)
	require.NoError(t, err)
	require.NotNil(t, pickedBlock)
	response := ethapi.RPCMarshalBlock(pickedBlock, true, false)
	if rpc.BlockNumber(pickedBlock.NumberU64()) == rpc.PendingBlockNumber {
		response.MarkPending()
	}

	block, err := api.GetBlockByTimestamp(ctx, rpc.Timestamp(pickedBlock.Time()), false)
	require.NoError(t, err)

	require.Equal(t, response.Timestamp, block.Timestamp)
	require.Equal(t, response.Hash, block.Hash)
}

// contractHexString is the output of compiling the following solidity contract:
//
// pragma solidity ^0.8.0;
//
//	contract Box {
//	    uint256 private _value0x0;
//	    uint256 private _value0x1;
//	    uint256 private _value0x2;
//	    uint256 private _value0x3;
//	    uint256 private _value0x4;
//	    uint256 private _value0x5;
//	    uint256 private _value0x6;
//	    uint256 private _value0x7;
//	    uint256 private _value0x8;
//	    uint256 private _value0x9;
//	    uint256 private _value0xa;
//	    uint256 private _value0xb;
//	    uint256 private _value0xc;
//	    uint256 private _value0xd;
//	    uint256 private _value0xe;
//	    uint256 private _value0xf;
//	    uint256 private _value0x10;
//
//	    // Emitted when the stored value changes
//	    event ValueChanged(uint256 value);
//
//	    // Stores a new value in the contract
//	    function store(uint256 value) public {
//	        _value0x0 = value;
//	        _value0x1 = value;
//	        _value0x2 = value;
//	        _value0x3 = value;
//	        _value0x4 = value;
//	        _value0x5 = value;
//	        _value0x6 = value;
//	        _value0x7 = value;
//	        _value0x8 = value;
//	        _value0x9 = value;
//	        _value0xa = value;
//	        _value0xb = value;
//	        _value0xc = value;
//	        _value0xd = value;
//	        _value0xe = value;
//	        _value0xf = value;
//	        _value0x10 = value;
//	        emit ValueChanged(value);
//	    }
//
//	    // Reads the last stored value
//	    function retrieve() public view returns (uint256) {
//	        return _value0x0;
//	    }
//	}
//
// You may produce this hex string by saving the contract into a file
// Box.sol and invoking
//
//	solc Box.sol --bin --abi --optimize
//
// This contract is a slight modification of Box.sol to use more storage nodes
// and ensure the contract storage will contain at least 1 non-leaf node (by
// storing 17 values).
const contractHexString = "0x608060405234801561001057600080fd5b5061013f806100206000396000f3fe608060405234801561001057600080fd5b50600436106100365760003560e01c80632e64cec11461003b5780636057361d14610050575b600080fd5b60005460405190815260200160405180910390f35b61006361005e3660046100f0565b610065565b005b6000819055600181905560028190556003819055600481905560058190556006819055600781905560088190556009819055600a819055600b819055600c819055600d819055600e819055600f81905560108190556040518181527f93fe6d397c74fdf1402a8b72e47b68512f0510d7b98a4bc4cbdf6ac7108b3c599060200160405180910390a150565b60006020828403121561010257600080fd5b503591905056fea2646970667358221220031e17f1bd1d1dcbee088287a905b152410b180064c149763590a0bbc516d95e64736f6c63430008130033"

var contractFuncSelector = crypto.Keccak256([]byte("store(uint256)"))[:4]

// contractInvocationData returns data suitable for invoking the 'store'
// function of the contract in contractHexString, note
func contractInvocationData(val byte) []byte {
	return hexutil.MustDecode(fmt.Sprintf("0x%x00000000000000000000000000000000000000000000000000000000000000%02x", contractFuncSelector, val))
}

func generatePseudoRandomECDSAKey(rand io.Reader) (*ecdsa.PrivateKey, error) {
	return ecdsa.GenerateKey(crypto.S256(), rand)
}

func generatePseudoRandomECDSAKeyPairs(rand io.Reader, n int) ([]*ecdsa.PrivateKey, []*ecdsa.PublicKey, error) {
	privateKeys := make([]*ecdsa.PrivateKey, n)
	publicKeys := make([]*ecdsa.PublicKey, n)
	var err error
	for i := range n {
		privateKeys[i], err = generatePseudoRandomECDSAKey(rand)
		if err != nil {
			return nil, nil, err
		}
		publicKeys[i] = &privateKeys[i].PublicKey
	}
	return privateKeys, publicKeys, nil
}

func chainWithDeployedContract(t *testing.T) (*execmoduletester.ExecModuleTester, common.Address, common.Address, common.Address) {
	t.Helper()
	return chainWithDeployedContractAndConfig(t, chain.TestChainBerlinConfig)
}

// fundedBankGenesis returns a fresh ExecModuleTester whose genesis funds a
// bank account keyed by a fixed, well-known private key, under cfg.
func fundedBankGenesis(t testing.TB, cfg *chain.Config) (m *execmoduletester.ExecModuleTester, bankKey *ecdsa.PrivateKey, bankAddress common.Address) {
	t.Helper()

	bankKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	bankAddress = crypto.PubkeyToAddress(bankKey.PublicKey)

	bankFunds, ok := new(big.Int).SetString("100000000000000000000", 10)
	require.True(t, ok)

	chainConfig := cfg.Copy()
	gspec := &types.Genesis{
		Config: chainConfig,
		Alloc:  types.GenesisAlloc{bankAddress: {Balance: bankFunds}},
	}
	if cfg.AmsterdamTime != nil {
		// EIP-2780 account-creating transfers cost 204600 (incl. 183600 NEW_ACCOUNT
		// state gas); MPT-filler blocks need the larger budget.
		gspec.GasLimit = 60_000_000
	}

	m = execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(bankKey))
	return m, bankKey, bankAddress
}

func chainWithDeployedContractAndConfig(t testing.TB, cfg *chain.Config) (*execmoduletester.ExecModuleTester, common.Address, common.Address, common.Address) {
	t.Helper()

	var (
		seed            = int64(12345)
		rng             = rand.New(rand.NewSource(seed)) // rng for filler accounts
		nFillerAccounts = 400                            // nr. of accounts to fill up MPT
		signer          = types.LatestSignerForChainID(nil)
		txFeeCap        = uint256.NewInt(1_000_000_000_000)
		contract        = hexutil.MustDecode(contractHexString)
	)
	m, bankKey, bankAddress := fundedBankGenesis(t, cfg)

	receiverKey, err := crypto.HexToECDSA("a71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f292")
	require.NoError(t, err)
	receiverAddress := crypto.PubkeyToAddress(receiverKey.PublicKey)

	transferGasLimit := uint64(21000)
	if cfg.AmsterdamTime != nil {
		// A value transfer that creates the recipient costs 21000 (value-transfer
		// intrinsic) + 183600 (EIP-2780 NEW_ACCOUNT state gas) = 204600;
		// fundedBankGenesis budgets the matching block gas under Amsterdam.
		transferGasLimit = 204_600
	}
	// accounts to fill up MPT
	_, fillerPublicKeys, err := generatePseudoRandomECDSAKeyPairs(rng, nFillerAccounts)
	require.NoError(t, err)

	db := m.DB

	var contractAddr common.Address

	chain, err := m.GenerateChain(6, func(i int, block *blockgen.BlockGen) {
		nonce := block.TxNonce(bankAddress)
		switch i {
		case 0:
			tx, err := types.SignTx(&types.LegacyTx{
				CommonTx: types.CommonTx{
					Nonce:    nonce,
					GasLimit: 1e6,
					Value:    uint256.Int{},
					Data:     contract,
				},
				GasPrice: *txFeeCap,
			}, *signer, bankKey)
			require.NoError(t, err)
			block.AddTx(tx)
			contractAddr = types.CreateAddress(bankAddress, nonce)
		case 1:
			txn, err := types.SignTx(&types.LegacyTx{
				CommonTx: types.CommonTx{
					Nonce:    nonce,
					To:       &contractAddr,
					GasLimit: 900000,
					Value:    uint256.Int{},
					Data:     contractInvocationData(1),
				},
				GasPrice: *txFeeCap,
			}, *signer, bankKey)
			require.NoError(t, err)
			block.AddTx(txn)
			// send txs to filler addresses, so that MPT may be populated ( populate only half in this block, to not exceed gas limit)
			nonce++
			for idx := 0; idx < nFillerAccounts/2; idx++ {
				transferAmount := big.NewInt(1e1)
				fillerAddress := crypto.PubkeyToAddress(*fillerPublicKeys[idx])
				txn, err := types.SignTx(&types.LegacyTx{
					CommonTx: types.CommonTx{
						Nonce:    nonce,
						To:       &fillerAddress,
						GasLimit: transferGasLimit,
						Value:    *uint256.MustFromBig(transferAmount),
					},
					GasPrice: *txFeeCap,
				}, *signer, bankKey)
				require.NoError(t, err)
				block.AddTx(txn)
				nonce++
			}
		case 2:
			txn, err := types.SignTx(&types.LegacyTx{
				CommonTx: types.CommonTx{
					Nonce:    nonce,
					To:       &contractAddr,
					GasLimit: 900000,
					Value:    uint256.Int{},
					Data:     contractInvocationData(2),
				},
				GasPrice: *txFeeCap,
			}, *signer, bankKey)
			require.NoError(t, err)
			block.AddTx(txn)
			// send txs to filler addresses, so that MPT may be populated
			// ( populate the second half in this block)
			nonce++
			for idx := nFillerAccounts / 2; idx < nFillerAccounts; idx++ {
				transferAmount := big.NewInt(1e1)
				fillerAddress := crypto.PubkeyToAddress(*fillerPublicKeys[idx])
				txn, err := types.SignTx(&types.LegacyTx{
					CommonTx: types.CommonTx{
						Nonce:    nonce,
						To:       &fillerAddress,
						GasLimit: transferGasLimit,
						Value:    *uint256.MustFromBig(transferAmount),
					},
					GasPrice: *txFeeCap,
				}, *signer, bankKey)
				require.NoError(t, err)
				block.AddTx(txn)
				nonce++
			}

		case 3:
			transferAmount := big.NewInt(1e2)
			txn, err := types.SignTx(&types.LegacyTx{
				CommonTx: types.CommonTx{
					Nonce:    nonce,
					To:       &receiverAddress,
					GasLimit: transferGasLimit,
					Value:    *uint256.MustFromBig(transferAmount),
				},
				GasPrice: *txFeeCap,
			}, *signer, bankKey)
			require.NoError(t, err)
			block.AddTx(txn)
		case 4:
			// empty block
		case 5:
			// empty block
		}
	})
	require.NoError(t, err)

	err = m.InsertChain(chain)
	require.NoError(t, err)

	ctx := context.Background()
	tx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	stateReader, err := rpchelper.CreateHistoryStateReader(ctx, tx, 1, 0, rawdbv3.TxNums)
	require.NoError(t, err)
	st := state.New(stateReader)
	defer st.Close()
	exist, err := st.Exist(accounts.InternAddress(contractAddr))
	require.NoError(t, err)
	assert.False(t, exist, "Contract should not exist at block #1")

	stateReader, err = rpchelper.CreateHistoryStateReader(ctx, tx, 2, 0, rawdbv3.TxNums)
	require.NoError(t, err)
	st = state.New(stateReader)
	defer st.Close()
	exist, err = st.Exist(accounts.InternAddress(contractAddr))
	require.NoError(t, err)
	assert.True(t, exist, "Contract should exist at block #2")

	// Confirm the filler transfers actually created their accounts: an
	// under-budgeted transfer silently OOGs (failed receipt, no panic) and leaves
	// the MPT unpopulated, which would defeat the point of the fillers.
	stateReader, err = rpchelper.CreateHistoryStateReader(ctx, tx, 6, 0, rawdbv3.TxNums)
	require.NoError(t, err)
	st = state.New(stateReader)
	defer st.Close()
	createdFillers := 0
	for _, pk := range fillerPublicKeys {
		exist, err := st.Exist(accounts.InternAddress(crypto.PubkeyToAddress(*pk)))
		require.NoError(t, err)
		if exist {
			createdFillers++
		}
	}
	require.Equal(t, nFillerAccounts, createdFillers, "all filler transfers should have created their accounts")

	return m, bankAddress, contractAddr, receiverAddress
}

func TestBlockOrLatest(t *testing.T) {
	number := rpc.BlockNumberOrHashWithNumber(5)
	hash := rpc.BlockNumberOrHashWithHash(common.Hash{0x01}, true)
	pending := rpc.BlockNumberOrHashWithNumber(rpc.PendingBlockNumber)

	for _, tc := range []struct {
		name string
		arg  *rpc.BlockNumberOrHash
		want rpc.BlockNumberOrHash
	}{
		{name: "omitted defaults to latest", arg: nil, want: rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)},
		{name: "number is kept", arg: &number, want: number},
		{name: "hash keeps requireCanonical", arg: &hash, want: hash},
		{name: "pending is left to the caller to reject", arg: &pending, want: pending},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, blockOrLatest(tc.arg))
		})
	}
}

// TestCallRejectsMalformedBlobArgs pins that eth_call applies the EIP-4844
// structural rules to caller-supplied blobVersionedHashes. Typed transactions
// are checked when decoded; a Message built from CallArgs never is.
func TestCallRejectsMalformedBlobArgs(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, bankAddr, contractAddr, _ := chainWithDeployedContractAndConfig(t, chain.AllProtocolChanges)
	api := newTestEthAPIWithFilters(t, m)

	callData := hexutil.Bytes(contractInvocationData(1))
	validHash := common.Hash{kzg.BlobCommitmentVersionKZG}

	t.Run("well formed blob hashes are accepted", func(t *testing.T) {
		_, err := ethCall(api, context.Background(), ethapi.CallArgs{
			From:                &bankAddr,
			To:                  &contractAddr,
			Data:                &callData,
			BlobVersionedHashes: []common.Hash{validHash},
		}, nil, nil, nil)
		require.NoError(t, err)
	})

	t.Run("wrong version byte is rejected", func(t *testing.T) {
		_, err := ethCall(api, context.Background(), ethapi.CallArgs{
			From:                &bankAddr,
			To:                  &contractAddr,
			Data:                &callData,
			BlobVersionedHashes: []common.Hash{{0x02}},
		}, nil, nil, nil)
		require.ErrorIs(t, err, types.ErrBlobTxnInvalidVersionedHash)
	})

	t.Run("empty blob hash list is rejected", func(t *testing.T) {
		_, err := ethCall(api, context.Background(), ethapi.CallArgs{
			From:                &bankAddr,
			To:                  &contractAddr,
			Data:                &callData,
			BlobVersionedHashes: []common.Hash{},
		}, nil, nil, nil)
		require.ErrorIs(t, err, types.ErrBlobTxnEmptyBlobs)
	})

	for _, blobFeeCap := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("blob fee cap %d without blob hashes is rejected", blobFeeCap), func(t *testing.T) {
			_, err := ethCall(api, context.Background(), ethapi.CallArgs{
				From:             &bankAddr,
				To:               &contractAddr,
				Data:             &callData,
				MaxFeePerBlobGas: (*hexutil.U256)(uint256.NewInt(blobFeeCap)),
			}, nil, nil, nil)
			require.ErrorIs(t, err, ethapi.ErrBlobFeeCapWithoutBlobHashes)
		})
	}

	t.Run("blob contract creation is rejected", func(t *testing.T) {
		_, err := ethCall(api, context.Background(), ethapi.CallArgs{
			From:                &bankAddr,
			Data:                &callData,
			BlobVersionedHashes: []common.Hash{validHash},
		}, nil, nil, nil)
		require.ErrorIs(t, err, types.ErrNilToFieldTx)
	})
}

// TestCallRejectsAccessListBeforeBerlin covers the JSON-RPC conversion path:
// CallArgs.ToMessage builds a Message without the per-type AsMessage gate, so
// an EIP-2930 access list would otherwise be accepted before Berlin.
func TestCallRejectsAccessListBeforeBerlin(t *testing.T) {
	preBerlin := chain.TestChainBerlinConfig.Copy()
	preBerlin.BerlinBlock = nil

	recipient := common.HexToAddress("0x3333333333333333333333333333333333333333")
	accessList := types.AccessList{{
		Address:     common.HexToAddress("0x4444444444444444444444444444444444444444"),
		StorageKeys: []common.Hash{{0x01}},
	}}

	call := func(t *testing.T, cfg *chain.Config, al *types.AccessList) error {
		t.Helper()
		m, _, bankAddr := fundedBankGenesis(t, cfg)
		api := newTestEthAPIWithFilters(t, m)
		_, err := ethCall(api, context.Background(), ethapi.CallArgs{
			From:       &bankAddr,
			To:         &recipient,
			AccessList: al,
		}, nil, nil, nil)
		return err
	}

	t.Run("access list before Berlin is rejected", func(t *testing.T) {
		require.ErrorIs(t, call(t, preBerlin, &accessList), types.ErrAccessListPreBerlin)
	})

	t.Run("empty but present access list before Berlin is rejected", func(t *testing.T) {
		require.ErrorIs(t, call(t, preBerlin, &types.AccessList{}), types.ErrAccessListPreBerlin)
	})

	t.Run("absent access list before Berlin is accepted", func(t *testing.T) {
		require.NoError(t, call(t, preBerlin, nil))
	})

	t.Run("access list from Berlin on is accepted", func(t *testing.T) {
		require.NoError(t, call(t, chain.TestChainBerlinConfig, &accessList))
	})
}

// TestCallRejectsBlobHashesBeforeCancun is the blob counterpart: blobVersionedHashes
// supplied through CallArgs never reach BlobTx.AsMessage, which is what normally
// gates EIP-4844 on Cancun.
func TestCallRejectsBlobHashesBeforeCancun(t *testing.T) {
	preCancun := chain.TestChainOsakaConfig.Copy()
	preCancun.CancunTime = nil
	preCancun.PragueTime = nil
	preCancun.OsakaTime = nil

	recipient := common.HexToAddress("0x3333333333333333333333333333333333333333")
	validHash := common.Hash{kzg.BlobCommitmentVersionKZG}

	call := func(t *testing.T, cfg *chain.Config, hashes []common.Hash, blobFeeCap *hexutil.U256) error {
		t.Helper()
		m, _, bankAddr := fundedBankGenesis(t, cfg)
		api := newTestEthAPIWithFilters(t, m)
		_, err := ethCall(api, context.Background(), ethapi.CallArgs{
			From:                &bankAddr,
			To:                  &recipient,
			BlobVersionedHashes: hashes,
			MaxFeePerBlobGas:    blobFeeCap,
		}, nil, nil, nil)
		return err
	}

	t.Run("blob hashes before Cancun are rejected", func(t *testing.T) {
		require.ErrorIs(t, call(t, preCancun, []common.Hash{validHash}, nil), types.ErrBlobTxnPreCancun)
	})

	t.Run("empty but present blob hash list before Cancun is rejected", func(t *testing.T) {
		require.ErrorIs(t, call(t, preCancun, []common.Hash{}, nil), types.ErrBlobTxnPreCancun)
	})

	t.Run("blob fee cap without blob hashes before Cancun is rejected for the missing hashes", func(t *testing.T) {
		require.ErrorIs(t, call(t, preCancun, nil, (*hexutil.U256)(uint256.NewInt(0))), ethapi.ErrBlobFeeCapWithoutBlobHashes)
	})

	t.Run("absent blob hashes before Cancun are accepted", func(t *testing.T) {
		require.NoError(t, call(t, preCancun, nil, nil))
	})

	t.Run("blob hashes from Cancun on are accepted", func(t *testing.T) {
		require.NoError(t, call(t, chain.TestChainOsakaConfig, []common.Hash{validHash}, nil))
	})
}

// TestCreateAccessListAuthGas pins that the authorization count is bounded by the
// intrinsic gas check alone. A gas limit eth_estimateGas returned must be accepted,
// and one below the intrinsic cost must be refused by that check rather than by a
// separate count heuristic.
func TestCreateAccessListAuthGas(t *testing.T) {
	const authCount = 9

	authorizations := func(addr common.Address) []types.JsonAuthorization {
		auths := make([]types.JsonAuthorization, authCount)
		for i := range auths {
			auths[i] = types.JsonAuthorization{}.FromAuthorization(types.Authorization{
				ChainID: *uint256.NewInt(1337),
				Address: addr,
				Nonce:   uint64(i),
				YParity: 1,
				R:       *uint256.NewInt(0x1111),
				S:       *uint256.NewInt(0x2222),
			})
		}
		return auths
	}

	preAmsterdam := chain.AllProtocolChanges.Copy()
	preAmsterdam.AmsterdamTime = nil

	for _, tc := range []struct {
		name string
		cfg  *chain.Config
	}{
		{"amsterdam", chain.AllProtocolChanges},
		{"pre-amsterdam", preAmsterdam},
	} {
		t.Run(tc.name+" accepts the estimated gas", func(t *testing.T) {
			m, bankAddress, _, receiverAddress := chainWithDeployedContractAndConfig(t, tc.cfg)
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

			args := ethapi.CallArgs{
				From:              &bankAddress,
				To:                &receiverAddress,
				AuthorizationList: authorizations(receiverAddress),
			}

			estimate, err := api.EstimateGas(context.Background(), &args, nil, nil, nil)
			require.NoError(t, err)

			args.Gas = &estimate
			_, err = api.CreateAccessList(context.Background(), args, nil, nil, nil)
			require.NoError(t, err, "eth_estimateGas result must be accepted by eth_createAccessList")
		})
	}

	// Amsterdam prices an authorization below the count heuristic's old divisor, so
	// this is the case that heuristic used to reject.
	t.Run("amsterdam estimate lands under the old divisor", func(t *testing.T) {
		m, bankAddress, _, receiverAddress := chainWithDeployedContractAndConfig(t, chain.AllProtocolChanges)
		api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

		estimate, err := api.EstimateGas(context.Background(), &ethapi.CallArgs{
			From:              &bankAddress,
			To:                &receiverAddress,
			AuthorizationList: authorizations(receiverAddress),
		}, nil, nil, nil)
		require.NoError(t, err)
		require.Less(t, uint64(estimate), authCount*uint64(params.CallNewAccountGas))
	})

	t.Run("under-gassed reports the intrinsic shortfall", func(t *testing.T) {
		m, bankAddress, _, receiverAddress := chainWithDeployedContractAndConfig(t, chain.AllProtocolChanges)
		api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

		gas := hexutil.Uint64(params.TxGas)
		_, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
			From:              &bankAddress,
			To:                &receiverAddress,
			Gas:               &gas,
			AuthorizationList: authorizations(receiverAddress),
		}, nil, nil, nil)
		// The intrinsic gas check rejects it and names the shortfall, which the
		// removed guard could not do.
		require.ErrorContains(t, err, "intrinsic gas too low")
	})

	t.Run("no gas field leaves the rpc gas cap to refuse it", func(t *testing.T) {
		m, bankAddress, _, receiverAddress := chainWithDeployedContractAndConfig(t, chain.AllProtocolChanges)
		api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

		auths := make([]types.JsonAuthorization, 4096)
		for i := range auths {
			auths[i] = authorizations(receiverAddress)[0]
		}
		_, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
			From:              &bankAddress,
			To:                &receiverAddress,
			AuthorizationList: auths,
		}, nil, nil, nil)
		require.ErrorIs(t, err, protocol.ErrIntrinsicGas)
	})
}

// TestExcludeAuthoritiesOrder pins that no authority is recovered until the intrinsic
// gas check has passed. An authority only reaches excl through a recovery, so an empty
// excl on a refused request means none of them ran.
func TestExcludeAuthoritiesOrder(t *testing.T) {
	const gasCap = 5_000_000

	amsterdam := &chain.Rules{
		ChainID:     uint256.NewInt(1337),
		IsHomestead: true, IsIstanbul: true, IsBerlin: true, IsLondon: true,
		IsShanghai: true, IsCancun: true, IsPrague: true, IsOsaka: true, IsAmsterdam: true,
	}
	delegate := common.HexToAddress("0x11")
	from, to := common.HexToAddress("0x22"), common.HexToAddress("0x33")

	sign := func(t *testing.T, nonce uint64) types.JsonAuthorization {
		t.Helper()
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		auth, err := types.SignAuthorization(key, *uint256.NewInt(1337), delegate, nonce)
		require.NoError(t, err)
		return types.JsonAuthorization{}.FromAuthorization(auth)
	}
	message := func(t *testing.T, auths []types.JsonAuthorization, gas *hexutil.Uint64) *types.Message {
		t.Helper()
		msg, err := (&ethapi.CallArgs{From: &from, To: &to, Gas: gas, AuthorizationList: auths}).ToMessage(gasCap, nil)
		require.NoError(t, err)
		return msg
	}

	lowGas := hexutil.Uint64(params.TxGas)
	for _, tc := range []struct {
		name  string
		count int
		gas   *hexutil.Uint64
	}{
		{"gas below the intrinsic cost recovers nothing", 64, &lowGas},
		{"no gas field leaves the rpc gas cap to refuse it", 4096, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// One signature replicated: these cases only need the list to be too
			// long, and signing every entry would dominate the test.
			auth := sign(t, 0)
			auths := make([]types.JsonAuthorization, tc.count)
			for i := range auths {
				auths[i] = auth
			}
			excl := map[common.Address]struct{}{}

			err := excludeAuthorities(message(t, auths, tc.gas), amsterdam, excl)

			require.ErrorIs(t, err, protocol.ErrIntrinsicGas)
			require.Empty(t, excl, "the request was refused, so no authority may be recovered")
		})
	}

	// The oracle for the cases above: distinct authorities do land in excl when the
	// list is affordable, so an empty excl there would be the test failing to look.
	t.Run("an affordable list is recovered", func(t *testing.T) {
		auths := make([]types.JsonAuthorization, 8)
		for i := range auths {
			auths[i] = sign(t, uint64(i))
		}
		excl := map[common.Address]struct{}{}
		gas := hexutil.Uint64(1_000_000)

		require.NoError(t, excludeAuthorities(message(t, auths, &gas), amsterdam, excl))

		require.Len(t, excl, 8)
	})
}

// TestCreateAccessListExcludedAccessList pins that a caller-supplied entry the
// tracer drops is not charged for. The sender is pre-warmed, so its entry never
// reaches the executor and must not count against the gas limit either.
func TestCreateAccessListExcludedAccessList(t *testing.T) {
	m, bankAddress, _, receiverAddress := chainWithDeployedContractAndConfig(t, chain.AllProtocolChanges)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	auth, err := types.SignAuthorization(key, *uint256.NewInt(1337), receiverAddress, 0)
	require.NoError(t, err)

	keys := make([]common.Hash, 200)
	for i := range keys {
		keys[i] = common.BigToHash(big.NewInt(int64(i)))
	}
	// The sender is in excl, so NewAccessListTracer drops this whole entry.
	accessList := types.AccessList{{Address: bankAddress, StorageKeys: keys}}
	gas := hexutil.Uint64(280_000)

	res, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
		From:              &bankAddress,
		To:                &receiverAddress,
		Gas:               &gas,
		AccessList:        &accessList,
		AuthorizationList: []types.JsonAuthorization{types.JsonAuthorization{}.FromAuthorization(auth)},
	}, nil, nil, nil)

	require.NoError(t, err)
	require.Empty(t, res.Error)
}

// TestCreateAccessListPreBerlin pins that eth_createAccessList rejects on a
// pre-Berlin block, same as eth_call: EIP-2930 access lists are not a
// meaningful concept there, regardless of whether the caller supplied one or
// the call would otherwise touch storage.
func TestCreateAccessListPreBerlin(t *testing.T) {
	preBerlin := chain.TestChainBerlinConfig.Copy()
	preBerlin.BerlinBlock = nil

	t.Run("plain transfer rejects pre-Berlin", func(t *testing.T) {
		m, bankKey, bankAddr := fundedBankGenesis(t, preBerlin)
		_ = bankKey
		api := newTestEthAPIWithFilters(t, m)
		recipient := common.HexToAddress("0x3333333333333333333333333333333333333333")

		_, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
			From: &bankAddr,
			To:   &recipient,
		}, nil, nil, nil)
		require.ErrorIs(t, err, types.ErrAccessListPreBerlin)
	})

	t.Run("contract call rejects pre-Berlin", func(t *testing.T) {
		m, bankAddress, contractAddress, _ := chainWithDeployedContractAndConfig(t, preBerlin)
		api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)
		data := hexutil.Bytes(contractInvocationData(42))

		_, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
			From: &bankAddress,
			To:   &contractAddress,
			Data: &data,
		}, nil, nil, nil)
		require.ErrorIs(t, err, types.ErrAccessListPreBerlin)
	})

	t.Run("caller-supplied seed access list rejects pre-Berlin", func(t *testing.T) {
		m, bankKey, bankAddr := fundedBankGenesis(t, preBerlin)
		_ = bankKey
		api := newTestEthAPIWithFilters(t, m)
		recipient := common.HexToAddress("0x3333333333333333333333333333333333333333")
		seed := types.AccessList{{Address: common.HexToAddress("0x4444444444444444444444444444444444444444")}}

		_, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
			From:       &bankAddr,
			To:         &recipient,
			AccessList: &seed,
		}, nil, nil, nil)
		require.ErrorIs(t, err, types.ErrAccessListPreBerlin)
	})

	t.Run("eth_call with an explicit access list rejects pre-Berlin", func(t *testing.T) {
		m, bankKey, bankAddr := fundedBankGenesis(t, preBerlin)
		_ = bankKey
		api := newTestEthAPIWithFilters(t, m)
		recipient := common.HexToAddress("0x3333333333333333333333333333333333333333")
		al := types.AccessList{{Address: common.HexToAddress("0x4444444444444444444444444444444444444444")}}

		_, err := ethCall(api, context.Background(), ethapi.CallArgs{
			From:       &bankAddr,
			To:         &recipient,
			AccessList: &al,
		}, nil, nil, nil)
		require.ErrorIs(t, err, types.ErrAccessListPreBerlin)
	})

	t.Run("access list from Berlin on still converges", func(t *testing.T) {
		m, bankAddress, contractAddress, _ := chainWithDeployedContractAndConfig(t, chain.TestChainBerlinConfig)
		api := newEthApiForTest(newBaseApiForTest(m), m.DB, stubTxPoolClient{}, nil)
		data := hexutil.Bytes(contractInvocationData(42))

		res, err := api.CreateAccessList(context.Background(), ethapi.CallArgs{
			From: &bankAddress,
			To:   &contractAddress,
			Data: &data,
		}, nil, nil, nil)
		require.NoError(t, err)
		require.Empty(t, res.Error)
		require.Len(t, *res.Accesslist, 1)
		require.Equal(t, contractAddress, (*res.Accesslist)[0].Address)
	})
}

func TestCreateAccessListOptimizeGasKeepsColdFeeRecipient(t *testing.T) {
	t.Parallel()
	feeRecipient := common.HexToAddress("0xfee1")
	reader := common.HexToAddress("0xc0de")
	caller := common.HexToAddress("0xca11")
	created := types.CreateAddress(testAddr, 0)
	readOwnSlot := []byte{byte(vm.PUSH1), 0, byte(vm.SLOAD), byte(vm.POP), byte(vm.STOP)}
	for _, tc := range []struct {
		name     string
		config   *chain.Config
		coinbase common.Address
		args     ethapi.CallArgs
		want     types.AccessList
	}{
		{"cold before Shanghai", chain.TestChainBerlinConfig, feeRecipient, ethapi.CallArgs{From: &testAddr, To: &reader}, types.AccessList{{Address: feeRecipient, StorageKeys: []common.Hash{}}}},
		{"warm as the recipient before Shanghai", chain.TestChainBerlinConfig, feeRecipient, ethapi.CallArgs{From: &testAddr, To: &feeRecipient}, types.AccessList{}},
		{"warm as the sender before Shanghai", chain.TestChainBerlinConfig, feeRecipient, ethapi.CallArgs{From: &feeRecipient, To: &caller}, types.AccessList{}},
		{"warm as the created contract before Shanghai", chain.TestChainBerlinConfig, created, ethapi.CallArgs{From: &testAddr, Data: (*hexutil.Bytes)(&readOwnSlot)}, types.AccessList{}},
		{"warm since Shanghai", chain.TestChainOsakaConfig, feeRecipient, ethapi.CallArgs{From: &testAddr, To: &reader}, types.AccessList{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := execmoduletester.New(t, execmoduletester.WithKey(testKey), execmoduletester.WithGenesisSpec(&types.Genesis{
				Config: tc.config.Copy(),
				Alloc: types.GenesisAlloc{
					reader:       {Balance: big.NewInt(0), Code: []byte{byte(vm.COINBASE), byte(vm.BALANCE), byte(vm.POP), byte(vm.STOP)}, Nonce: 1},
					feeRecipient: {Balance: big.NewInt(0), Code: readOwnSlot, Nonce: 1},
					caller: {Balance: big.NewInt(0), Code: []byte{
						byte(vm.PUSH1), 0, byte(vm.DUP1), byte(vm.DUP1), byte(vm.DUP1), byte(vm.DUP1),
						byte(vm.COINBASE), byte(vm.GAS), byte(vm.CALL), byte(vm.POP), byte(vm.STOP),
					}, Nonce: 1},
					testAddr: {Balance: big.NewInt(common.Ether)},
				},
			}))
			ch, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) { b.SetCoinbase(tc.coinbase) })
			require.NoError(t, err)
			require.NoError(t, m.InsertChain(ch))

			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
			optimizeGas := true
			res, err := api.CreateAccessList(m.Ctx, tc.args, nil, nil, &optimizeGas)
			require.NoError(t, err)
			require.Empty(t, res.Error)
			require.Equal(t, tc.want, *res.Accesslist)
		})
	}
}

func TestGetProofSystemContractSlotMatchesProof(t *testing.T) {
	runCommitmentV3Tests(t, testGetProofSystemContractSlotMatchesProof)
}

func testGetProofSystemContractSlotMatchesProof(t *testing.T, v3 bool) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	chainConfig := chain.TestChainOsakaConfig.Copy()
	historyAddr := params.HistoryStorageAddress.Value()
	gspec := &types.Genesis{
		Config: chainConfig,
		Alloc: types.GenesisAlloc{
			historyAddr:                 {Balance: big.NewInt(0), Code: sloadStub, Nonce: 1},
			common.HexToAddress("0x01"): {Balance: big.NewInt(1)},
		},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec))
	ch, err := m.GenerateChain(3, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	require.NoError(t, m.DB.Update(context.Background(), func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	require.NoError(t, m.InsertChain(ch))
	requireCommitmentVariant(t, m, v3)
	api := NewEthAPI(newBaseApiForTest(m), m.DB, nil, nil, nil, &rpccfg.EthApiConfig{GasCap: 5000000}, log.New())

	const bn = 2
	slot := func(n uint64) hexutil.Bytes {
		var h common.Hash
		binary.BigEndian.PutUint64(h[24:], n)
		return h[:]
	}
	proof, err := api.GetProof(context.Background(), historyAddr, []hexutil.Bytes{slot(bn - 1), slot(bn)}, bnhPtr(rpc.BlockNumberOrHashWithNumber(bn)))
	require.NoError(t, err)
	require.NoError(t, trie.VerifyAccountProof(ch.Blocks[bn-1].Root(), proof))
	require.Len(t, proof.StorageProof, 2)

	written, notYetWritten := proof.StorageProof[0], proof.StorageProof[1]
	require.Equal(t, ch.Blocks[bn-2].Hash(), common.Hash((*uint256.Int)(written.Value).Bytes32()))
	require.NoError(t, trie.VerifyStorageProof(proof.StorageHash, written))
	require.True(t, (*uint256.Int)(notYetWritten.Value).IsZero(), "slot %d at block %d holds %x, which only block %d writes", bn, bn, (*uint256.Int)(notYetWritten.Value).Bytes32(), bn+1)
	require.NoError(t, trie.VerifyStorageProof(proof.StorageHash, notYetWritten))
}

// A chainId for another chain makes a call object invalid whatever the state, so every
// endpoint that takes ethapi.CallArgs rejects it as invalid params instead of running the call.
func TestCallArgsRejectOtherChainID(t *testing.T) {
	m, _, bank := fundedBankGenesis(t, chain.TestChainOsakaConfig)
	api, debugApi := newCallManyApisForTest(m)
	ctx := context.Background()
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	txIndex := -1
	stateCtx := StateContext{BlockNumber: latest, TransactionIndex: &txIndex}

	own := ethapi.CallArgs{From: &bank, To: &bank, ChainID: (*hexutil.U256)(uint256.NewInt(1337))}
	other := own
	other.ChainID = (*hexutil.U256)(uint256.NewInt(1))
	bundles := []Bundle{{Transactions: []ethapi.CallArgs{own, other}}}

	_, err := ethCall(api, ctx, own, &latest, nil, nil)
	require.NoError(t, err)

	mismatch := "chainId does not match node's (have=1, want=1337)"
	for name, tc := range map[string]struct {
		call func() error
		want string
	}{
		"eth_call": {func() error {
			_, err := ethCall(api, ctx, other, &latest, nil, nil)
			return err
		}, mismatch},
		"eth_estimateGas": {func() error {
			_, err := api.EstimateGas(ctx, &other, &latest, nil, nil)
			return err
		}, mismatch},
		"eth_createAccessList": {func() error {
			_, err := api.CreateAccessList(ctx, other, &latest, nil, nil)
			return err
		}, mismatch},
		"eth_callMany": {func() error {
			_, err := api.CallMany(ctx, bundles, stateCtx, nil, nil)
			return err
		}, "bundle 0, transaction 1: " + mismatch},
		"debug_traceCall": {func() error {
			return debugApi.TraceCall(ctx, other, &latest, nil, jsonstream.New(io.Discard))
		}, mismatch},
		"debug_traceCallMany": {func() error {
			return debugApi.TraceCallMany(ctx, bundles, stateCtx, nil, jsonstream.New(io.Discard))
		}, "bundle 0, transaction 1: " + mismatch},
	} {
		t.Run(name, func(t *testing.T) {
			err := tc.call()
			var rpcErr rpc.Error
			require.ErrorAs(t, err, &rpcErr)
			require.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.ErrorCode())
			require.EqualError(t, err, tc.want)
		})
	}
}

// TestExecutionGasCapAmsterdam checks that after Amsterdam (EIP-8037) the read-only calls (eth_call,
// debug_traceCall, trace_call and eth_simulateV1 without validation) may spend more than
// params.MaxTxnGasLimit on execution, while eth_estimateGas, eth_createAccessList and eth_simulateV1
// with validation are still bound by it.
func TestExecutionGasCapAmsterdam(t *testing.T) {
	const (
		threshold = 20_000_000 // Execution gas the contract requires, above params.MaxTxnGasLimit
		gasLimit  = 30_000_000 // Gas limit of the calls
		gasCap    = 50_000_000 // RPC gas cap
	)
	bankKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	bank := crypto.PubkeyToAddress(bankKey.PublicKey)
	contract := common.HexToAddress("0x000000000000000000000000000000000000c0de")
	m := execmoduletester.New(t, execmoduletester.WithKey(bankKey), execmoduletester.WithGenesisSpec(&types.Genesis{
		Config:   chain.AllProtocolChanges,
		GasLimit: 60_000_000,
		Alloc: types.GenesisAlloc{
			bank: {Balance: new(big.Int).Mul(big.NewInt(100), big.NewInt(1e18))},
			// Returns the gas left at entry if it is at least threshold, reverts otherwise:
			//   GAS PUSH4 threshold DUP2 LT PUSH1 0x11 JUMPI
			//   PUSH0 MSTORE PUSH1 0x20 PUSH0 RETURN
			//   JUMPDEST PUSH0 PUSH0 REVERT
			contract: {Code: hexutil.MustDecode("0x5a6301312d0081106011575f5260205ff35b5f5ffd"), Balance: new(big.Int)},
		},
	}))
	ctx := context.Background()
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	gas := hexutil.Uint64(gasLimit)
	args := ethapi.CallArgs{From: &bank, To: &contract, Gas: &gas, MaxFeePerGas: (*hexutil.U256)(uint256.NewInt(100e9))}
	requireGasLeft := func(t *testing.T, ret []byte) {
		t.Helper()
		require.Len(t, ret, 32)
		require.GreaterOrEqual(t, new(uint256.Int).SetBytes(ret).Uint64(), uint64(threshold))
	}

	ethAPI := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	ethAPI.GasCap = gasCap

	t.Run("eth_call", func(t *testing.T) {
		ret, err := ethCall(ethAPI, ctx, args, &latest, nil, nil)
		require.NoError(t, err)
		requireGasLeft(t, ret)
	})
	t.Run("debug_traceCall", func(t *testing.T) {
		api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{GasCap: gasCap})
		var buf bytes.Buffer
		s := jsonstream.New(&buf)
		require.NoError(t, api.TraceCall(ctx, args, &latest, nil, s))
		require.NoError(t, s.Flush())
		var res ethapi.ExecutionResult
		require.NoError(t, json.Unmarshal(buf.Bytes(), &res))
		require.False(t, res.Failed, buf.String())
		requireGasLeft(t, hexutil.MustDecode(res.ReturnValue))
	})
	t.Run("trace_call", func(t *testing.T) {
		api := NewTraceAPI(newBaseApiForTest(m), m.DB, &rpccfg.TraceApiConfig{GasCap: gasCap})
		res, err := api.Call(ctx, TraceCallParam{From: &bank, To: &contract, Gas: &gas}, []string{TraceTypeTrace}, &latest, nil, nil)
		require.NoError(t, err)
		requireGasLeft(t, res.Output)
	})
	t.Run("eth_estimateGas", func(t *testing.T) {
		// The estimate must not be a gas limit a transaction cannot execute with.
		estimate, err := ethAPI.EstimateGas(ctx, &args, &latest, nil, nil)
		require.Error(t, err, "estimate %d", estimate)
	})
	t.Run("eth_createAccessList", func(t *testing.T) {
		res, err := ethAPI.CreateAccessList(ctx, args, &latest, nil, nil)
		require.NoError(t, err)
		require.NotEmpty(t, res.Error)
	})
	for _, validation := range []bool{false, true} {
		t.Run(fmt.Sprintf("eth_simulateV1 validation=%v", validation), func(t *testing.T) {
			res, err := ethAPI.SimulateV1(ctx, SimulationRequest{
				BlockStateCalls: []SimulatedBlock{{Calls: []ethapi.CallArgs{args}}},
				Validation:      validation,
			}, new(latest))
			require.NoError(t, err)
			call := res[0].Calls[0]
			if validation {
				require.Equal(t, hexutil.Uint64(types.ReceiptStatusFailed), call.Status)
				return
			}
			require.Equal(t, hexutil.Uint64(types.ReceiptStatusSuccessful), call.Status, "%v", call.Error)
			requireGasLeft(t, hexutil.MustDecode(call.ReturnData))
		})
	}
}

// TestSimulateGasLimitAmsterdam checks that after Amsterdam (EIP-8037) the default and the maximum gas of a
// call in eth_simulateV1 without validation account for the uncapped execution gas of the preceding calls.
func TestSimulateGasLimitAmsterdam(t *testing.T) {
	const gasLimit = 30_000_000 // Block gas limit, above params.MaxTxnGasLimit
	m, _, bank := fundedBankGenesis(t, chain.AllProtocolChanges)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	api.GasCap = 50_000_000
	blockGasLimit := hexutil.Uint64(gasLimit)
	simulate := func(calls ...ethapi.CallArgs) (SimulationResult, error) {
		return api.SimulateV1(context.Background(), SimulationRequest{
			BlockStateCalls: []SimulatedBlock{{BlockOverrides: &ethapi.BlockOverrides{GasLimit: &blockGasLimit}, Calls: calls}},
		}, new(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
	}
	newArgs := func(gas *hexutil.Uint64) ethapi.CallArgs {
		return ethapi.CallArgs{From: &bank, To: &bank, Gas: gas}
	}

	// A call without gas following another call defaults to the gas left.
	res, err := simulate(newArgs(nil), newArgs(nil))
	require.NoError(t, err)
	for i, call := range res[0].Calls {
		require.Equal(t, hexutil.Uint64(types.ReceiptStatusSuccessful), call.Status, "call %d: %v", i, call.Error)
	}

	// A call with more gas than left in the block is rejected with the block gas limit error.
	gas := hexutil.Uint64(gasLimit)
	_, err = simulate(newArgs(nil), newArgs(&gas))
	var rpcErr rpc.Error
	require.ErrorAs(t, err, &rpcErr)
	require.Equal(t, rpc.ErrCodeBlockGasLimitReached, rpcErr.ErrorCode())
}

// An explicit gas of 0 is a gas limit like any other: only a missing gas falls back to --rpc.gascap.
func TestCallGasDefaultsOnlyWhenMissing(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	to := common.HexToAddress("0x000000000000000000000000000000000000dead")
	txIndex := -1
	stateCtx := StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber), TransactionIndex: &txIndex}
	bundles := func(args ethapi.CallArgs) []Bundle { return []Bundle{{Transactions: []ethapi.CallArgs{args}}} }
	calls := func(gasCap uint64) map[string]func(ethapi.CallArgs) error {
		debugApi := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{GasCap: gasCap})
		graphqlApi := NewGraphQLAPI(newBaseApiForTest(m), m.DB, nil, nil, &rpccfg.GraphQLApiConfig{GasCap: gasCap})
		return map[string]func(ethapi.CallArgs) error{
			"debug_traceCallMany": func(args ethapi.CallArgs) error {
				return debugApi.TraceCallMany(m.Ctx, bundles(args), stateCtx, nil, jsonstream.New(&bytes.Buffer{}))
			},
			"graphql": func(args ethapi.CallArgs) error {
				_, err := graphqlApi.Call(m.Ctx, rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber), args)
				return err
			},
		}
	}
	ethApi := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	withGasCap := calls(rpccfg.DefaultGasCap)
	withGasCap["eth_call"] = func(args ethapi.CallArgs) error {
		_, err := ethCall(ethApi, m.Ctx, args, nil, nil, nil)
		return err
	}
	withGasCap["eth_callMany"] = func(args ethapi.CallArgs) error {
		_, err := ethApi.CallMany(m.Ctx, bundles(args), stateCtx, nil, nil)
		return err
	}
	zero := hexutil.Uint64(0)
	for name, call := range withGasCap {
		t.Run(name, func(t *testing.T) {
			require.ErrorIs(t, call(ethapi.CallArgs{To: &to, Gas: &zero}), protocol.ErrIntrinsicGas)
			require.NoError(t, call(ethapi.CallArgs{To: &to}))
		})
	}
	// The eth namespace turns --rpc.gascap=0 into no cap when it starts; these two get the flag as it is.
	for name, call := range calls(0) {
		t.Run(name+"/no gas cap", func(t *testing.T) {
			require.NoError(t, call(ethapi.CallArgs{To: &to}))
		})
	}
}

// historyReaderCode returns what the EIP-2935 contract holds in the slot named by the call data,
// and also reads its own slot 1 when that is not zero, so gas and access lists depend on it too.
func historyReaderCode() []byte {
	code := []byte{0x5f, 0x35, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0x60, 0x20, 0x5f, 0x73} // MSTORE(0, CALLDATALOAD(0)), then STATICCALL
	history := params.HistoryStorageAddress.Value()
	code = append(code, history[:]...)
	return append(code, 0x5a, 0xfa, 0x50,
		0x5f, 0x51, 0x15, 0x60, 0x2c, 0x57, // skip the next line when the result is zero
		0x60, 0x01, 0x54, 0x50,
		0x5b, 0x60, 0x20, 0x5f, 0xf3)
}

func TestCallsExcludeNextBlockSystemCall(t *testing.T) {
	t.Parallel()
	const (
		bn        = 2
		written   = bn - 1 // its hash is stored by block bn
		next      = bn     // its hash is stored by block bn+1
		neverUsed = 200
	)
	reader := common.HexToAddress("0xc0de")
	m := execmoduletester.New(t, execmoduletester.WithKey(testKey), execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: chain.TestChainOsakaConfig.Copy(),
		Alloc: types.GenesisAlloc{
			params.HistoryStorageAddress.Value(): {Balance: big.NewInt(0), Code: sloadStub, Nonce: 1},
			reader:                               {Balance: big.NewInt(0), Code: historyReaderCode(), Nonce: 1},
			testAddr:                             {Balance: big.NewInt(common.Ether)},
		},
	}))
	callData := func(slot uint64) hexutil.Bytes {
		word := common.BigToHash(new(big.Int).SetUint64(slot))
		return word[:]
	}
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	bundle := map[uint64]common.Hash{}
	ch, err := m.GenerateChain(bn+2, func(i int, b *blockgen.BlockGen) {
		if i != bn+1 {
			return
		}
		for nonce, slot := range []uint64{written, next} {
			txn, err := types.SignTx(types.NewTransaction(uint64(nonce), reader, new(uint256.Int), 100_000, uint256.NewInt(100*common.GWei), callData(slot)), *signer, testKey)
			require.NoError(t, err)
			b.AddTx(txn)
			bundle[slot] = txn.Hash()
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(ch))

	ctx := m.Ctx
	at := rpc.BlockNumberOrHashWithNumber(bn)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	args := func(slot uint64) ethapi.CallArgs {
		data := callData(slot)
		return ethapi.CallArgs{From: &testAddr, To: &reader, Data: &data}
	}
	hashOfWritten := ch.Blocks[written-1].Hash()

	t.Run("eth_call", func(t *testing.T) {
		read := func(slot uint64) common.Hash {
			res, err := ethCall(api, ctx, args(slot), &at, nil, nil)
			require.NoError(t, err)
			return common.BytesToHash(res)
		}
		require.Equal(t, hashOfWritten, read(written))
		require.Equal(t, common.Hash{}, read(next))
	})
	t.Run("graphql call", func(t *testing.T) {
		gql := NewGraphQLAPI(newBaseApiForTest(m), m.DB, api, nil, &rpccfg.GraphQLApiConfig{})
		read := func(slot uint64) common.Hash {
			res, err := gql.Call(ctx, at, args(slot))
			require.NoError(t, err)
			return common.BytesToHash(res.Data)
		}
		require.Equal(t, hashOfWritten, read(written))
		require.Equal(t, common.Hash{}, read(next))
	})
	t.Run("eth_callBundle", func(t *testing.T) {
		read := func(slot uint64) common.Hash {
			res, err := api.CallBundle(ctx, []common.Hash{bundle[slot]}, at, nil)
			require.NoError(t, err)
			return res["results"].([]map[string]any)[0]["value"].(common.Hash)
		}
		require.Equal(t, hashOfWritten, read(written))
		require.Equal(t, common.Hash{}, read(next))
	})
	t.Run("eth_estimateGas", func(t *testing.T) {
		estimate := func(slot uint64) hexutil.Uint64 {
			callArgs := args(slot)
			gas, err := api.EstimateGas(ctx, &callArgs, &at, nil, nil)
			require.NoError(t, err)
			return gas
		}
		require.Greater(t, estimate(written), estimate(neverUsed))
		require.Equal(t, estimate(neverUsed), estimate(next))
	})
	t.Run("eth_createAccessList", func(t *testing.T) {
		readsOwnSlot := func(slot uint64) bool {
			res, err := api.CreateAccessList(ctx, args(slot), &at, nil, nil)
			require.NoError(t, err)
			require.Empty(t, res.Error)
			for _, entry := range *res.Accesslist {
				if entry.Address == reader {
					return len(entry.StorageKeys) > 0
				}
			}
			return false
		}
		require.True(t, readsOwnSlot(written))
		require.False(t, readsOwnSlot(next))
	})
	t.Run("trace_rawTransaction", func(t *testing.T) {
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
			rawdb.WriteForkchoiceHead(tx, ch.Blocks[bn-1].Hash()) // execution stays ahead of latest
			return nil
		}))
		traceAPI := newTraceApiForTest(m)
		read := func(slot uint64) common.Hash {
			txn, err := types.SignTx(types.NewTransaction(0, reader, new(uint256.Int), 100_000, uint256.NewInt(100*common.GWei), callData(slot)), *signer, testKey)
			require.NoError(t, err)
			var encoded bytes.Buffer
			require.NoError(t, txn.MarshalBinary(&encoded))
			res, err := traceAPI.RawTransaction(ctx, encoded.Bytes(), []string{TraceTypeTrace})
			require.NoError(t, err)
			return common.BytesToHash(res.Output)
		}
		require.Equal(t, hashOfWritten, read(written))
		require.Equal(t, common.Hash{}, read(next))
	})
}
