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
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"strconv"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/execution/abi/bind"
	"github.com/erigontech/erigon/execution/abi/bind/backends"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonrpc/contracts"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

// Pins that an EVM stored after the deadline has already fired is still cancelled.
func TestSetupEVMTimeoutCancelsEVMStoredAfterExpiry(t *testing.T) {
	parent, cancelParent := context.WithCancel(context.Background())
	cancelParent()

	_, storeEVM, cleanup := setupEVMTimeout(parent, time.Hour)
	defer cleanup()

	// let the one-shot AfterFunc fire before any EVM is registered
	time.Sleep(50 * time.Millisecond)

	evm := vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, chain.AllProtocolChanges, vm.Config{})
	storeEVM(evm)
	require.True(t, evm.Cancelled())
}

func newCallManyApisForTest(m *execmoduletester.ExecModuleTester) (*APIImpl, *DebugAPIImpl) {
	baseApi := newBaseApiForTest(m)
	return newEthApiForTest(baseApi, m.DB, nil, nil),
		NewPrivateDebugAPI(baseApi, m.DB, nil, &rpccfg.DebugApiConfig{GasCap: 5000000})
}

// A state context carrying neither a block number nor a block hash is what a caller
// sends by omitting "blockNumber" or by misspelling it.
func TestCallManyRejectsStateContextWithoutBlockSelector(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api, debugApi := newCallManyApisForTest(m)
	ctx := context.Background()
	var invalidParams *rpc.InvalidParamsError

	t.Run("eth_callMany", func(t *testing.T) {
		_, err := api.CallMany(ctx, nil, StateContext{}, nil, nil)
		require.ErrorAs(t, err, &invalidParams)
	})

	t.Run("debug_traceCallMany", func(t *testing.T) {
		err := debugApi.TraceCallMany(ctx, nil, StateContext{}, nil, jsonstream.New(io.Discard))
		require.ErrorAs(t, err, &invalidParams)
	})
}

// The funded account spends most of its balance in block 1, so the call is only
// covered if block 0 is answered from genesis state.
func TestCallManyAtGenesisReadsGenesisState(t *testing.T) {
	const (
		genesisBalance = 1_000_000_000_000_000_000
		spent          = 900_000_000_000_000_000
		transferred    = 500_000_000_000_000_000
	)

	m := execmoduletester.New(t,
		execmoduletester.WithGenesisSpec(&types.Genesis{
			Config:     chain.TestChainBerlinConfig,
			Alloc:      types.GenesisAlloc{testAddr: {Balance: big.NewInt(genesisBalance)}},
			Difficulty: uint256.NewInt(1),
		}),
		execmoduletester.WithKey(testKey),
	)
	signer := types.LatestSignerForChainID(nil)
	c, err := m.GenerateChain(1, func(_ int, block *blockgen.BlockGen) {
		txn, err := types.SignTx(types.NewTransaction(block.TxNonce(testAddr), common.Address{1},
			uint256.NewInt(spent), params.TxGas, nil, nil), *signer, testKey)
		require.NoError(t, err)
		block.AddTx(txn)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(c))

	to := common.Address{2}
	args := ethapi.CallArgs{From: &testAddr, To: &to, Value: (*hexutil.U256)(uint256.NewInt(transferred))}
	api, _ := newCallManyApisForTest(m)

	res, err := api.CallMany(context.Background(), []Bundle{{Transactions: []ethapi.CallArgs{args}}},
		StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(0)}, nil, nil)
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.Len(t, res[0], 1)
	require.NotContains(t, res[0][0], "error")
}

// TestCallManyTransactionIndexBeforeBlockEnd checks that an explicit
// transaction index runs the bundles before the block's closing operations,
// also at the block's transaction count, and the default after them: the
// coinbase's balance shows the block reward Finalize credits.
func TestCallManyTransactionIndexBeforeBlockEnd(t *testing.T) {
	coinbase := common.Address{0xcb}
	m := execmoduletester.New(t,
		execmoduletester.WithGenesisSpec(&types.Genesis{
			Config:     chain.TestChainBerlinConfig,
			Alloc:      types.GenesisAlloc{testAddr: {Balance: big.NewInt(1_000_000_000_000_000_000)}},
			Difficulty: uint256.NewInt(1),
		}),
		execmoduletester.WithKey(testKey),
	)
	signer := types.LatestSignerForChainID(nil)
	// Block 1 holds a transfer, block 2 nothing.
	c, err := m.GenerateChain(2, func(i int, block *blockgen.BlockGen) {
		block.SetCoinbase(coinbase)
		if i > 0 {
			return
		}
		txn, err := types.SignTx(types.NewTransaction(block.TxNonce(testAddr), common.Address{1},
			uint256.NewInt(1), params.TxGas, uint256.NewInt(1), nil), *signer, testKey)
		require.NoError(t, err)
		block.AddTx(txn)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(c))
	api, _ := newCallManyApisForTest(m)
	ctx := context.Background()

	balanceAt := func(n int64) uint256.Int {
		sel := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(n))
		b, err := api.GetBalance(ctx, coinbase, &sel)
		require.NoError(t, err)
		return *uint256.MustFromBig(b.ToInt())
	}
	// Returns the coinbase's balance: PUSH20 coinbase BALANCE PUSH1 0 MSTORE PUSH1 32 PUSH1 0 RETURN.
	reader := common.Address{0xbe}
	code := hexutil.Bytes(append(append([]byte{byte(vm.PUSH20)}, coinbase[:]...),
		byte(vm.BALANCE), byte(vm.PUSH1), 0, byte(vm.MSTORE), byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN)))
	callMany := func(block int64, txIndex *int) uint256.Int {
		res, err := api.CallMany(ctx, []Bundle{{Transactions: []ethapi.CallArgs{{From: &testAddr, To: &reader}}}},
			StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(block)), TransactionIndex: txIndex},
			&ethapi.StateOverrides{accounts.InternAddress(reader): {Code: &code}}, nil)
		require.NoError(t, err)
		require.NotContains(t, res[0][0], "error")
		raw, err := hex.DecodeString(res[0][0]["value"].(string))
		require.NoError(t, err)
		var v uint256.Int
		v.SetBytes(raw)
		return v
	}
	zero, one := 0, 1
	after1, after2 := balanceAt(1), balanceAt(2)
	var reward uint256.Int
	reward.Sub(&after2, &after1)
	require.False(t, reward.IsZero(), "block 2 credits its coinbase")
	var before1End uint256.Int
	before1End.Sub(&after1, &reward)

	require.Equal(t, after1, callMany(2, &zero), "empty block 2, transaction index 0")
	require.Equal(t, after2, callMany(2, nil), "empty block 2, default")
	require.Equal(t, before1End, callMany(1, &one), "block 1, transaction index 1")
	require.Equal(t, after1, callMany(1, nil), "block 1, default")

	minusTwo := -2
	_, err = api.CallMany(ctx, []Bundle{{Transactions: []ethapi.CallArgs{{From: &testAddr, To: &reader}}}},
		StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(1), TransactionIndex: &minusTwo}, nil, nil)
	require.ErrorContains(t, err, "out of range")
}

// A hash selector must answer for the same state as the number it resolves to.
func TestCallManyHashSelectorMatchesNumber(t *testing.T) {
	m, chain, _ := rpcdaemontest.CreateTestExecModule(t)
	api, _ := newCallManyApisForTest(m)
	ctx := context.Background()

	target := chain.Blocks[len(chain.Blocks)-1]
	to := common.Address{3}
	gas := hexutil.Uint64(21_000)
	bundles := []Bundle{{Transactions: []ethapi.CallArgs{{
		From: &m.Address, To: &to, Gas: &gas, Value: (*hexutil.U256)(uint256.NewInt(1)),
	}}}}

	byNumber, err := api.CallMany(ctx, bundles,
		StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(target.NumberU64()))}, nil, nil)
	require.NoError(t, err)

	byHash, err := api.CallMany(ctx, bundles,
		StateContext{BlockNumber: rpc.BlockNumberOrHashWithHash(target.Hash(), false)}, nil, nil)
	require.NoError(t, err)

	require.Equal(t, byNumber, byHash)
	require.NotContains(t, byNumber[0][0], "error")
}

// State is read from canonical history by number, which a side block at the same
// height does not share.
func TestCallManyRejectsNonCanonicalBlockHash(t *testing.T) {
	m, chain, orphanedChains := rpcdaemontest.CreateTestExecModule(t)
	api, _ := newCallManyApisForTest(m)
	ctx := context.Background()

	canonical := chain.Blocks[0]
	side := orphanedChains[0].Blocks[0]
	require.Equal(t, canonical.NumberU64(), side.NumberU64())
	require.NotEqual(t, canonical.Hash(), side.Hash())

	to := common.Address{3}
	gas := hexutil.Uint64(21_000)
	bundles := []Bundle{{Transactions: []ethapi.CallArgs{{
		From: &m.Address, To: &to, Gas: &gas, Value: (*hexutil.U256)(uint256.NewInt(1)),
	}}}}

	res, err := api.CallMany(ctx, bundles,
		StateContext{BlockNumber: rpc.BlockNumberOrHashWithHash(canonical.Hash(), false)}, nil, nil)
	require.NoError(t, err)
	require.NotContains(t, res[0][0], "error")

	_, err = api.CallMany(ctx, bundles,
		StateContext{BlockNumber: rpc.BlockNumberOrHashWithHash(side.Hash(), false)}, nil, nil)
	require.ErrorContains(t, err, "is not currently canonical")
}

func TestCapEVMTimeout(t *testing.T) {
	for _, tc := range []struct {
		server   time.Duration
		clientMs int64
		want     time.Duration
	}{
		{5 * time.Minute, 0, 5 * time.Minute},
		{5 * time.Minute, -1, 5 * time.Minute},
		{5 * time.Minute, (24 * time.Hour).Milliseconds(), 5 * time.Minute},
		{5 * time.Minute, 1000, time.Second},
		{0, 1000, time.Second},
		{0, 0, 0},
		{1500 * time.Microsecond, 1, time.Millisecond},
		{0, math.MaxInt64, time.Duration(math.MaxInt64/int64(time.Millisecond)) * time.Millisecond},
	} {
		require.Equal(t, tc.want, capEVMTimeout(tc.server, tc.clientMs), "server %v, client %d ms", tc.server, tc.clientMs)
	}
}

func TestCallManyAppliesTheReturnDataLimit(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api, _ := newCallManyApisForTest(m)
	api.ReturnDataLimit = 16
	txIndex := -1
	stateCtx := StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber), TransactionIndex: &txIndex}
	returns32 := common.HexToAddress("0x00000000000000000000000000000000000000ab")
	code := hexutil.Bytes(hexutil.MustDecode("0x60206000f3"))
	overrides := ethapi.StateOverrides{accounts.InternAddress(returns32): {Code: &code}}

	_, err := api.CallMany(context.Background(), []Bundle{{Transactions: []ethapi.CallArgs{{To: &returns32}}}}, stateCtx, &overrides, nil)
	require.ErrorContains(t, err, "--rpc.returndata.limit")
}

func TestCallManySharesTheGasCapAcrossTheRequest(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api, _ := newCallManyApisForTest(m)
	api.GasCap = 100_000
	txIndex := -1
	stateCtx := StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber), TransactionIndex: &txIndex}
	burner, cheap := common.HexToAddress("0x00000000000000000000000000000000000000ac"), common.HexToAddress("0x00000000000000000000000000000000000000ad")
	code := hexutil.Bytes(hexutil.MustDecode("0x5b600056"))
	overrides := ethapi.StateOverrides{accounts.InternAddress(burner): {Code: &code}}

	aboveBudget := hexutil.Uint64(api.GasCap)
	for name, gas := range map[string]*hexutil.Uint64{"default gas": nil, "gas above the remaining budget": &aboveBudget} {
		t.Run(name, func(t *testing.T) {
			_, err := api.CallMany(context.Background(), []Bundle{{Transactions: []ethapi.CallArgs{{To: &cheap}, {To: &burner, Gas: gas}, {To: &burner, Gas: gas}}}}, stateCtx, &overrides, nil)
			require.ErrorContains(t, err, "--rpc.gascap")
		})
	}
}

func TestCallManyWithoutAGasCapRunsTheCalls(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api, _ := newCallManyApisForTest(m)
	api.GasCap = 0
	txIndex := -1
	stateCtx := StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber), TransactionIndex: &txIndex}
	to := common.HexToAddress("0x00000000000000000000000000000000000000ae")

	results, err := api.CallMany(context.Background(), []Bundle{{Transactions: []ethapi.CallArgs{{To: &to}}}}, stateCtx, nil, nil)
	require.NoError(t, err)
	require.NotContains(t, results[0][0], "error")
}

func TestCallManyEmptyBundles(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api, debugApi := newCallManyApisForTest(m)
	ctx := context.Background()

	txIndex := -1
	stateCtx := StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber), TransactionIndex: &txIndex}

	for name, bundles := range map[string][]Bundle{
		"noBundles":         {},
		"noTransactions":    {{}, {}},
		"emptyTransactions": {{Transactions: []ethapi.CallArgs{}}},
	} {
		_, err := api.CallMany(ctx, bundles, stateCtx, nil, nil)
		require.EqualError(t, err, "empty bundles", name)

		var buf bytes.Buffer
		stream := jsonstream.New(&buf)
		err = debugApi.TraceCallMany(ctx, bundles, stateCtx, nil, stream)
		require.EqualError(t, err, "empty bundles", name)
	}
}

// block 1 contains 3 Transactions
//	 1. deploy token A
//	 2. mint address 2 100 token
//	 3. transfer from address 2 to address 1

// test 2 bundles
// check balance of addr1 and addr 2 at the end of block and interblock

func TestCallMany(t *testing.T) {
	var (
		key, _   = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		key1, _  = crypto.HexToECDSA("49a7b37aa6f6645917e7b807e9d1c00d4fa71f18343b0d4122a4d2df64dd6fee")
		key2, _  = crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
		address  = crypto.PubkeyToAddress(key.PublicKey)
		address1 = crypto.PubkeyToAddress(key1.PublicKey)
		address2 = crypto.PubkeyToAddress(key2.PublicKey)
		gspec    = &types.Genesis{
			Alloc: types.GenesisAlloc{
				address:  {Balance: big.NewInt(9000000000000000000)},
				address1: {Balance: big.NewInt(200000000000000000)},
				address2: {Balance: big.NewInt(300000000000000000)},
			},
			GasLimit: 10000000,
		}
		chainID = uint256.NewInt(1337)
		ctx     = context.Background()

		addr1BalanceCheck = "70a08231" + "000000000000000000000000" + address1.Hex()[2:]
		addr2BalanceCheck = "70a08231" + "000000000000000000000000" + address2.Hex()[2:]
		transferAddr2     = "70a08231" + "000000000000000000000000" + address1.Hex()[2:] + "0000000000000000000000000000000000000000000000000000000000000064"
	)

	hexBytes, _ := hex.DecodeString(addr2BalanceCheck)
	balanceCallAddr2 := hexutil.Bytes(hexBytes)
	hexBytes, _ = hex.DecodeString(addr1BalanceCheck)
	balanceCallAddr1 := hexutil.Bytes(hexBytes)
	hexBytes, _ = hex.DecodeString(transferAddr2)
	transferCallData := hexutil.Bytes(hexBytes)

	// submit 3 Transactions and commit the results
	transactOpts, _ := bind.NewKeyedTransactorWithChainID(key, chainID)
	transactOpts1, _ := bind.NewKeyedTransactorWithChainID(key1, chainID)
	transactOpts2, _ := bind.NewKeyedTransactorWithChainID(key2, chainID)

	contractBackend := backends.NewSimulatedBackend(t, gspec.Alloc, gspec.GasLimit)
	defer contractBackend.Close()
	stateCache := kvcache.New(kvcache.DefaultCoherentConfig)
	tokenAddr, _, tokenContract, _ := contracts.DeployToken(transactOpts, contractBackend, address1)
	_, err := tokenContract.Mint(transactOpts1, address2, big.NewInt(100))
	require.NoError(t, err)
	_, err = tokenContract.Transfer(transactOpts2, address1, big.NewInt(100))
	require.NoError(t, err)
	contractBackend.Commit()

	// set up the callargs
	var nonce hexutil.Uint64 = 1
	var secondNonce hexutil.Uint64 = 2

	db := contractBackend.DB()
	engine := contractBackend.Engine()
	api := newEthApiForTest(NewBaseApi(nil, stateCache, contractBackend.BlockReader(), engine, &rpccfg.BaseApiConfig{Dirs: datadir.New(t.TempDir())}), db, nil, nil)

	callArgAddr1 := ethapi.CallArgs{
		From: &address, To: &tokenAddr, Nonce: &nonce,
		GasPrice: (*hexutil.U256)(uint256.NewInt(1e9)),
		Data:     &balanceCallAddr1,
	}
	callArgAddr2 := ethapi.CallArgs{
		From: &address, To: &tokenAddr, Nonce: &secondNonce,
		GasPrice: (*hexutil.U256)(uint256.NewInt(1e9)),
		Data:     &balanceCallAddr2,
	}

	callArgTransferAddr2 := ethapi.CallArgs{
		From: &address2, To: &tokenAddr, Nonce: &nonce,
		GasPrice: (*hexutil.U256)(uint256.NewInt(1e9)),
		Data:     &transferCallData,
	}

	timeout := int64(50000)
	txIndex := -1
	res, err := api.CallMany(ctx, []Bundle{{
		Transactions: []ethapi.CallArgs{callArgAddr1, callArgAddr2},
	}}, StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber), TransactionIndex: &txIndex}, nil, &timeout)
	if err != nil {
		t.Errorf("eth_callMany: %v", err)
	}

	// parse the results and do balance checks
	addr1CalRet := fmt.Sprintf("%v", res[0][0]["value"])[2:]
	addr2CalRet := fmt.Sprintf("%v", res[0][1]["value"])[2:]
	addr1Balance, err := strconv.ParseInt(addr1CalRet, 16, 64)
	if err != nil {
		t.Errorf("eth_callMany: %v", err)
	}
	addr2Balance, err := strconv.ParseInt(addr2CalRet, 16, 64)
	if err != nil {
		t.Errorf("eth_callMany: %v", err)
	}
	if addr1Balance != 100 || addr2Balance != 0 {
		t.Errorf("eth_callMany: %v", "balanceUnmatch")
	}

	txIndex = 2
	res, err = api.CallMany(ctx, []Bundle{{
		Transactions: []ethapi.CallArgs{callArgAddr1, callArgAddr2},
	}}, StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(1), TransactionIndex: &txIndex}, nil, &timeout)
	if err != nil {
		t.Errorf("eth_callMany: %v", err)
	}

	addr1CalRet = fmt.Sprintf("%v", res[0][0]["value"])[2:]
	addr2CalRet = fmt.Sprintf("%v", res[0][1]["value"])[2:]
	addr1Balance, err = strconv.ParseInt(addr1CalRet, 16, 64)
	if err != nil {
		t.Errorf("%v", err)
	}
	addr2Balance, err = strconv.ParseInt(addr2CalRet, 16, 64)
	if err != nil {
		t.Errorf("%v", err)
	}

	if addr1Balance != 0 || addr2Balance != 100 {
		t.Errorf("eth_callMany: %s", "balanceUnmatch")
	}
	txIndex = -1
	res, err = api.CallMany(ctx, []Bundle{{Transactions: []ethapi.CallArgs{callArgTransferAddr2, callArgAddr1, callArgAddr2}}}, StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber), TransactionIndex: &txIndex}, nil, &timeout)
	if err != nil {
		t.Errorf("%v", err)
	}

	addr1CalRet = fmt.Sprintf("%v", res[0][1]["value"])[2:]
	addr2CalRet = fmt.Sprintf("%v", res[0][2]["value"])[2:]

	addr1Balance, err = strconv.ParseInt(addr1CalRet, 16, 64)
	if err != nil {
		t.Errorf("%v", err)
	}
	addr2Balance, err = strconv.ParseInt(addr2CalRet, 16, 64)
	if err != nil {
		t.Errorf("%v", err)
	}
	if addr1Balance != 100 || addr2Balance != 0 {
		t.Errorf("eth_callMany: %s", "balanceUnmatch")
	}
}

// A state override applies after the replayed transactions, so a replayed tx neither
// sees it nor hides it with its own write.
func TestCallManyStateOverrideAppliesAfterReplay(t *testing.T) {
	key, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	key1, _ := crypto.HexToECDSA("49a7b37aa6f6645917e7b807e9d1c00d4fa71f18343b0d4122a4d2df64dd6fee")
	address := crypto.PubkeyToAddress(key.PublicKey)
	address1 := crypto.PubkeyToAddress(key1.PublicKey)
	backend := backends.NewSimulatedBackend(t, types.GenesisAlloc{
		address:  {Balance: big.NewInt(9000000000000000000)},
		address1: {Balance: big.NewInt(200000000000000000)},
	}, 10000000)
	defer backend.Close()
	chainID := uint256.NewInt(1337)
	opts, _ := bind.NewKeyedTransactorWithChainID(key, chainID)
	opts1, _ := bind.NewKeyedTransactorWithChainID(key1, chainID)
	_, _, token, err := contracts.DeployToken(opts, backend, address1)
	require.NoError(t, err)
	_, err = token.Mint(opts1, address, big.NewInt(1)) // tx 1 of block 1: address1 pays its gas
	require.NoError(t, err)
	backend.Commit()
	api := newEthApiForTest(NewBaseApi(nil, kvcache.New(kvcache.DefaultCoherentConfig), backend.BlockReader(), backend.Engine(), &rpccfg.BaseApiConfig{Dirs: datadir.New(t.TempDir())}), backend.DB(), nil, nil)

	// PUSH20 address1 BALANCE PUSH1 0 MSTORE PUSH1 32 PUSH1 0 RETURN
	code := hexutil.Bytes(append(append([]byte{0x73}, address1[:]...), 0x31, 0x60, 0x00, 0x52, 0x60, 0x20, 0x60, 0x00, 0xf3))
	probe := common.HexToAddress("0x00000000000000000000000000000000000000cc")
	want := uint256.NewInt(12345)
	balance := (*hexutil.U256)(want)
	overrides := ethapi.StateOverrides{
		accounts.InternAddress(probe):    {Code: &code},
		accounts.InternAddress(address1): {Balance: &balance},
	}
	txIndex := 2 // replay the deployment and the mint, then run the bundle
	timeout := int64(50000)
	res, err := api.CallMany(context.Background(), []Bundle{{Transactions: []ethapi.CallArgs{{From: &address, To: &probe}}}},
		StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(1), TransactionIndex: &txIndex}, &overrides, &timeout)
	require.NoError(t, err)
	require.NotContains(t, res[0][0], "error")
	require.Equal(t, hex.EncodeToString(want.PaddedBytes(32)), res[0][0]["value"])
}

// countingWriter counts the transport writes a stream makes, and can fail one.
type countingWriter struct {
	writes int
	failAt int
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.failAt > 0 && w.writes >= w.failAt {
		return 0, errors.New("client stopped reading")
	}
	return len(p), nil
}

// TestTraceCallManyStreamsEachResult pins that a custom tracer's result reaches
// the transport as each call finishes, rather than being held until the whole
// bundle is traced, and that a transport error surfaces to the caller.
func TestTraceCallManyStreamsEachResult(t *testing.T) {
	key, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	address := crypto.PubkeyToAddress(key.PublicKey)
	gspec := &types.Genesis{
		Alloc:    types.GenesisAlloc{address: {Balance: big.NewInt(9000000000000000000)}},
		GasLimit: 10000000,
	}

	contractBackend := backends.NewSimulatedBackend(t, gspec.Alloc, gspec.GasLimit)
	defer contractBackend.Close()
	contractBackend.Commit()

	baseApi := NewBaseApi(nil, kvcache.New(kvcache.DefaultCoherentConfig), contractBackend.BlockReader(), contractBackend.Engine(), &rpccfg.BaseApiConfig{Dirs: datadir.New(t.TempDir())})
	debugApi := NewPrivateDebugAPI(baseApi, contractBackend.DB(), nil, &rpccfg.DebugApiConfig{GasCap: 5000000})

	calls := make([]ethapi.CallArgs, 4)
	for i := range calls {
		nonce := hexutil.Uint64(i)
		to := address
		calls[i] = ethapi.CallArgs{
			From: &address, To: &to, Nonce: &nonce,
			GasPrice: (*hexutil.U256)(uint256.NewInt(1e9)),
		}
	}
	bundles := []Bundle{{Transactions: calls}}
	txIndex := -1
	stateCtx := StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber), TransactionIndex: &txIndex}
	tracerName := "callTracer"
	config := &tracersConfig.TraceConfig{Tracer: &tracerName}

	w := &countingWriter{}
	stream := jsonstream.New(w)
	require.NoError(t, debugApi.TraceCallMany(context.Background(), bundles, stateCtx, config, stream))
	require.GreaterOrEqual(t, w.writes, len(calls), "each traced call must reach the transport as it is produced")

	failing := &countingWriter{failAt: 2}
	stream = jsonstream.New(failing)
	require.Error(t, debugApi.TraceCallMany(context.Background(), bundles, stateCtx, config, stream))
}

// A state override on a precompile applies to the bundle as it does to eth_call:
// a code override replaces the precompile, and a moved precompile runs at its
// new address.
func TestCallManyStateOverridePrecompile(t *testing.T) {
	m, _, bankAddr := fundedBankGenesis(t, chain.AllProtocolChanges)
	api, _ := newCallManyApisForTest(m)

	identity := common.HexToAddress("0x0000000000000000000000000000000000000004")
	moveTo := common.HexToAddress("0x00000000000000000000000000000000000000ee")
	revert := hexutil.Bytes(hexutil.MustDecode("0x60006000fd"))
	input := hexutil.Bytes{0xde, 0xad, 0xbe, 0xef}
	latest := StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)}
	callTo := func(to common.Address) ethapi.CallArgs {
		return ethapi.CallArgs{
			From:         &bankAddr,
			To:           &to,
			Data:         &input,
			MaxFeePerGas: (*hexutil.U256)(uint256.NewInt(2e9)),
		}
	}

	t.Run("code replaces the precompile", func(t *testing.T) {
		res, err := api.CallMany(context.Background(), []Bundle{{Transactions: []ethapi.CallArgs{callTo(identity)}}}, latest, &ethapi.StateOverrides{
			accounts.InternAddress(identity): {Code: &revert},
		}, nil)
		require.NoError(t, err)
		require.Len(t, res, 1)
		require.Len(t, res[0], 1)
		require.Equal(t, "execution reverted", res[0][0]["error"])
	})

	t.Run("moved precompile runs at the new address in every call", func(t *testing.T) {
		// The override is applied once, so the moved set has to reach every
		// call of every bundle.
		bundles := []Bundle{
			{Transactions: []ethapi.CallArgs{callTo(moveTo), callTo(moveTo)}},
			{Transactions: []ethapi.CallArgs{callTo(moveTo)}},
		}
		res, err := api.CallMany(context.Background(), bundles, latest, &ethapi.StateOverrides{
			accounts.InternAddress(identity): {MovePrecompileTo: &moveTo},
		}, nil)
		require.NoError(t, err)
		require.Len(t, res, 2)
		require.Len(t, res[0], 2)
		require.Len(t, res[1], 1)
		for i, bundle := range res {
			for j, call := range bundle {
				require.NotContains(t, call, "error", "bundle %d, call %d", i, j)
				require.Equal(t, "deadbeef", call["value"], "bundle %d, call %d", i, j)
			}
		}
	})
}

// A bundle that moves the block past a fork has to see that fork's precompiles,
// with or without a state override.
func TestCallManyBundleCrossingForkUsesItsPrecompiles(t *testing.T) {
	const pragueTime = 1 << 40
	cfg := chain.AllProtocolChanges.Copy()
	cfg.PragueTime = common.NewUint64(pragueTime)
	cfg.OsakaTime = nil
	cfg.AmsterdamTime = nil
	m, _, bankAddr := fundedBankGenesis(t, cfg)
	api, debugAPI := newCallManyApisForTest(m)

	bls12G1Add := common.HexToAddress("0x0b")
	input := hexutil.Bytes(make([]byte, 256))
	bundles := []Bundle{{
		Transactions: []ethapi.CallArgs{{
			From:         &bankAddr,
			To:           &bls12G1Add,
			Data:         &input,
			MaxFeePerGas: (*hexutil.U256)(uint256.NewInt(2e9)),
		}},
		BlockOverride: ethapi.BlockOverrides{Time: new(hexutil.Uint64(pragueTime))},
	}}
	latest := StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)}
	unrelatedBalance := (*hexutil.U256)(uint256.NewInt(1))
	stateOverride := &ethapi.StateOverrides{
		accounts.InternAddress(common.HexToAddress("0x2000")): {Balance: &unrelatedBalance},
	}
	pointAtInfinity := hex.EncodeToString(make([]byte, 128))

	for _, tc := range []struct {
		name     string
		override *ethapi.StateOverrides
	}{
		{name: "without state override"},
		{name: "with state override", override: stateOverride},
	} {
		t.Run("eth_callMany "+tc.name, func(t *testing.T) {
			res, err := api.CallMany(context.Background(), bundles, latest, tc.override, nil)
			require.NoError(t, err)
			require.Len(t, res, 1)
			require.Len(t, res[0], 1)
			require.NotContains(t, res[0][0], "error")
			require.Equal(t, pointAtInfinity, res[0][0]["value"])
		})
		t.Run("debug_traceCallMany "+tc.name, func(t *testing.T) {
			tracer := "callTracer"
			var traces [][]struct {
				Output hexutil.Bytes `json:"output"`
				Error  string        `json:"error"`
			}
			readGasTrace(t, &traces, func(stream *jsonstream.Stream) error {
				return debugAPI.TraceCallMany(m.Ctx, bundles, latest, &tracersConfig.TraceConfig{Tracer: &tracer, StateOverrides: tc.override}, stream)
			})
			require.Len(t, traces, 1)
			require.Len(t, traces[0], 1)
			require.Empty(t, traces[0][0].Error)
			require.Equal(t, pointAtInfinity, hex.EncodeToString(traces[0][0].Output))
		})
	}
}

// eth_callMany and debug_traceCallMany price each call as eth_call does: a call without fee fields skips the fee checks
// and sees no base fee, and a call naming blob hashes without a blob fee sees no blob base fee, without changing the
// fees the next call of the bundle sees.
func TestCallManyPricesCallsAsEthCall(t *testing.T) {
	m, bankAddr, contractAddr, _ := chainWithDeployedContractAndConfig(t, chain.TestChainOsakaConfig)
	api, debugApi := newCallManyApisForTest(m)
	stateCtx := StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)}
	unfunded := common.HexToAddress("0x0000000000000000000000000000000000077777")
	oneWei, priced := (*hexutil.U256)(uint256.NewInt(1)), (*hexutil.U256)(uint256.NewInt(1e12))
	callTracer := "callTracer"
	unpricedBlobCall := ethapi.CallArgs{From: &unfunded, To: &contractAddr, BlobVersionedHashes: []common.Hash{{1}}}
	for _, op := range []vm.OpCode{vm.BASEFEE, vm.BLOBBASEFEE} {
		code := hexutil.Bytes(runtimeReturningOpcode(byte(op)))
		overrides := ethapi.StateOverrides{accounts.InternAddress(contractAddr): {Code: &code}}
		for name, args := range map[string]ethapi.CallArgs{
			"no fee fields, unfunded sender": {From: &unfunded, To: &contractAddr},
			"priced":                         {From: &bankAddr, To: &contractAddr, MaxFeePerGas: priced},
			"priced below the base fee":      {From: &bankAddr, To: &contractAddr, MaxFeePerGas: oneWei},
			"blob hashes without a blob fee": unpricedBlobCall,
		} {
			t.Run(fmt.Sprintf("%s/%s", op, name), func(t *testing.T) {
				want, wantErr := ethCall(api, m.Ctx, args, nil, &overrides, nil)
				bundles := []Bundle{{Transactions: []ethapi.CallArgs{unpricedBlobCall, args}}}
				results, err := api.CallMany(m.Ctx, bundles, stateCtx, &overrides, nil)
				traceCallMany := func(stream *jsonstream.Stream) error {
					return debugApi.TraceCallMany(m.Ctx, bundles, stateCtx, &tracersConfig.TraceConfig{Tracer: &callTracer, StateOverrides: &overrides}, stream)
				}
				if wantErr != nil {
					require.ErrorContains(t, err, wantErr.Error())
					require.ErrorContains(t, traceCallMany(jsonstream.New(io.Discard)), wantErr.Error())
					return
				}
				require.NoError(t, err)
				value, ok := results[0][1]["value"].(string)
				require.True(t, ok, "%v", results[0][1])
				require.Equal(t, want.String(), "0x"+value)
				var traces [][]struct{ Output hexutil.Bytes }
				readGasTrace(t, &traces, traceCallMany)
				require.Equal(t, want, traces[0][1].Output)
			})
		}
	}
}

func TestCallManyRejectsBlockNumberOverrideAbove64Bits(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api, debugApi := newCallManyApisForTest(m)
	ctx := context.Background()
	txIndex := -1
	stateCtx := StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber), TransactionIndex: &txIndex}
	to := common.HexToAddress("0x00000000000000000000000000000000000000af")
	above := new(uint256.Int).Lsh(uint256.NewInt(1), 64)
	above.AddUint64(above, 5)
	override := ethapi.BlockOverrides{Number: (*hexutil.U256)(above)}
	calls := []ethapi.CallArgs{{To: &to}}
	withOverride := []Bundle{{Transactions: calls, BlockOverride: override}}
	var invalid *rpc.InvalidParamsError

	_, err := api.CallMany(ctx, withOverride, stateCtx, nil, nil)
	require.ErrorAs(t, err, &invalid, "eth_callMany bundle override")

	err = debugApi.TraceCallMany(ctx, withOverride, stateCtx, nil, jsonstream.New(io.Discard))
	require.ErrorAs(t, err, &invalid, "debug_traceCallMany bundle override")

	err = debugApi.TraceCallMany(ctx, []Bundle{{Transactions: calls}}, stateCtx, &tracersConfig.TraceConfig{BlockOverrides: &override}, jsonstream.New(io.Discard))
	require.ErrorAs(t, err, &invalid, "debug_traceCallMany global override")

	callTracer := "callTracer"
	w := &countingWriter{}
	err = debugApi.TraceCallMany(ctx, []Bundle{{Transactions: calls}, withOverride[0]}, stateCtx, &tracersConfig.TraceConfig{Tracer: &callTracer}, jsonstream.New(w))
	require.ErrorAs(t, err, &invalid, "debug_traceCallMany later bundle override")
	require.Zero(t, w.writes, "debug_traceCallMany later bundle override")
}
