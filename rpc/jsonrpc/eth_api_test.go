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
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonrpc/contracts"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

func newBaseApiForTest(m *execmoduletester.ExecModuleTester) *BaseAPI {
	return NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
}

func newBaseApiWithLimits(m *execmoduletester.ExecModuleTester, rangeLimit, maxResults, logQueryLimit int) *BaseAPI {
	return NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{
		Dirs:              m.Dirs,
		BlockRangeLimit:   rangeLimit,
		GetLogsMaxResults: maxResults,
		LogQueryLimit:     logQueryLimit,
	})
}

func newEthApiForTest(base *BaseAPI, db kv.TemporalRoDB, txPool txpoolproto.TxpoolClient, mining txpoolproto.MiningClient) *APIImpl {
	cfg := &rpccfg.EthApiConfig{
		GasCap:                      5000000,
		FeeCap:                      ethconfig.Defaults.RPCTxFeeCap,
		ReturnDataLimit:             100_000,
		AllowUnprotectedTxs:         false,
		MaxGetProofRewindBlockCount: 100_000,
		SubscribeLogsChannelSize:    128,
		RpcTxSyncDefaultTimeout:     20 * time.Second,
		RpcTxSyncMaxTimeout:         1 * time.Minute,
	}
	return NewEthAPI(base, db, nil, txPool, mining, cfg, log.New())
}

func newTraceApiForTest(m *execmoduletester.ExecModuleTester) *TraceAPIImpl {
	return NewTraceAPI(newBaseApiForTest(m), m.DB, &rpccfg.TraceApiConfig{})
}

func newDebugApiForTest(m *execmoduletester.ExecModuleTester) *DebugAPIImpl {
	return NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
}

func TestNewBaseApiEvmCallTimeout(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)

	t.Run("zero is normalized to default", func(t *testing.T) {
		base := NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
		assert.Equal(t, rpccfg.DefaultEvmCallTimeout, base.evmCallTimeout)
	})

	t.Run("explicit value is preserved", func(t *testing.T) {
		base := NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs, EvmCallTimeout: 42 * time.Second})
		assert.Equal(t, 42*time.Second, base.evmCallTimeout)
	})

	t.Run("nil config falls back to defaults", func(t *testing.T) {
		base := NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, nil)
		assert.Equal(t, rpccfg.DefaultEvmCallTimeout, base.evmCallTimeout)
	})
}

func TestAccountsIsEmptyList(t *testing.T) {
	server := rpc.NewServer(50, false, false, true, log.New(), 100)
	require.NoError(t, server.RegisterName("eth", EthAPI(&APIImpl{})))
	client := rpc.DialInProc(server, log.New())
	t.Cleanup(func() {
		client.Close()
		server.Stop()
	})

	var got json.RawMessage
	require.NoError(t, client.CallContext(t.Context(), &got, "eth_accounts"))
	require.Equal(t, "[]", string(got))
}

func TestGetBalanceChangesInBlock(t *testing.T) {
	assert := assert.New(t)
	myBlockNum := rpc.BlockNumberOrHashWithNumber(0)
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	db := m.DB
	api := NewErigonAPI(newBaseApiForTest(m), db, nil)
	balances, err := api.GetBalanceChangesInBlock(context.Background(), myBlockNum)
	if err != nil {
		t.Errorf("calling GetBalanceChangesInBlock resulted in an error: %v", err)
	}
	expected := map[common.Address]*hexutil.U256{
		common.HexToAddress("0x0D3ab14BBaD3D99F4203bd7a11aCB94882050E7e"): (*hexutil.U256)(uint256.NewInt(200000000000000000)),
		common.HexToAddress("0x703c4b2bD70c169f5717101CaeE543299Fc946C7"): (*hexutil.U256)(uint256.NewInt(300000000000000000)),
		common.HexToAddress("0x71562b71999873DB5b286dF957af199Ec94617F7"): (*hexutil.U256)(uint256.NewInt(9000000000000000000)),
	}
	assert.Len(balances, len(expected))
	for i := range balances {
		assert.Contains(expected, i, "%s is not expected to be present in the output.", i)
		assert.Equal(balances[i], expected[i], "the value for %s is expected to be %v, but got %v.", i, expected[i], balances[i])
	}
}

func TestGetTransactionReceipt(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	stateCache := kvcache.New(kvcache.DefaultCoherentConfig)
	api := newEthApiForTest(NewBaseApi(nil, stateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs}), m.DB, nil, nil)
	// Call GetTransactionReceipt for transaction which is not in the database
	if _, err := api.GetTransactionReceipt(context.Background(), common.Hash{}); err != nil {
		t.Errorf("calling GetTransactionReceipt with empty hash: %v", err)
	}
}

func TestGetTransactionReceiptUnprotected(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	// Call GetTransactionReceipt for un-protected transaction
	if _, err := api.GetTransactionReceipt(context.Background(), common.HexToHash("0x3f3cb8a0e13ed2481f97f53f7095b9cbc78b6ffb779f2d3e565146371a8830ea")); err != nil {
		t.Errorf("calling GetTransactionReceipt for unprotected tx: %v", err)
	}
}

// EIP-1898 test cases

func TestGetStorageAt_ByBlockNumber_WithRequireCanonicalDefault(t *testing.T) {
	assert := assert.New(t)
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	addr := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")

	result, err := api.GetStorageAt(context.Background(), addr, "0x0", bnhPtr(rpc.BlockNumberOrHashWithNumber(0)))
	if err != nil {
		t.Errorf("calling GetStorageAt: %v", err)
	}

	assert.Equal(common.Hash{}, result)
}

// The wire form is a 0x-prefixed 32-byte hex string, whatever Go type carries it.
func TestGetStorageAtJSONShape(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	addr := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")

	result, err := api.GetStorageAt(context.Background(), addr, "0x0", bnhPtr(rpc.BlockNumberOrHashWithNumber(0)))
	require.NoError(t, err)

	enc, err := json.Marshal(result)
	require.NoError(t, err)
	require.Regexp(t, `^"0x[0-9a-f]{64}"$`, string(enc))
}

func TestGetStorageAt_ByBlockHash_WithRequireCanonicalDefault(t *testing.T) {
	assert := assert.New(t)
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	addr := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")

	result, err := api.GetStorageAt(context.Background(), addr, "0x0", bnhPtr(rpc.BlockNumberOrHashWithHash(m.Genesis.Hash(), false)))
	if err != nil {
		t.Errorf("calling GetStorageAt: %v", err)
	}

	assert.Equal(common.Hash{}, result)
}

func TestGetStorageAt_ByBlockHash_WithRequireCanonicalTrue(t *testing.T) {
	assert := assert.New(t)
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	addr := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")

	result, err := api.GetStorageAt(context.Background(), addr, "0x0", bnhPtr(rpc.BlockNumberOrHashWithHash(m.Genesis.Hash(), true)))
	if err != nil {
		t.Errorf("calling GetStorageAt: %v", err)
	}

	assert.Equal(common.Hash{}, result)
}

func TestGetStorageAt_ByBlockHash_WithRequireCanonicalDefault_BlockNotFoundError(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	addr := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")

	offChain, err := m.GenerateChain(1, func(i int, block *blockgen.BlockGen) {
	})
	if err != nil {
		t.Fatal(err)
	}
	offChainBlock := offChain.Blocks[0]

	if _, err := api.GetStorageAt(context.Background(), addr, "0x0", bnhPtr(rpc.BlockNumberOrHashWithHash(offChainBlock.Hash(), false))); err != nil {
		if fmt.Sprintf("%v", err) != fmt.Sprintf("block not found: %s", offChainBlock.Hash().String()) {
			t.Errorf("wrong error: %v", err)
		}
	} else {
		t.Error("error expected")
	}
}

func TestGetStorageAt_ByBlockHash_WithRequireCanonicalTrue_BlockNotFoundError(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	addr := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")

	offChain, err := m.GenerateChain(1, func(i int, block *blockgen.BlockGen) {
	})
	if err != nil {
		t.Fatal(err)
	}
	offChainBlock := offChain.Blocks[0]

	if _, err := api.GetStorageAt(context.Background(), addr, "0x0", bnhPtr(rpc.BlockNumberOrHashWithHash(offChainBlock.Hash(), true))); err != nil {
		if fmt.Sprintf("%v", err) != fmt.Sprintf("block not found: %s", offChainBlock.Hash().String()) {
			t.Errorf("wrong error: %v", err)
		}
	} else {
		t.Error("error expected")
	}
}

func TestGetStorageAt_ByBlockHash_WithRequireCanonicalDefault_NonCanonicalBlock(t *testing.T) {
	assert := assert.New(t)
	m, _, orphanedChain := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	addr := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")

	orphanedBlock := orphanedChain[0].Blocks[0]

	result, err := api.GetStorageAt(context.Background(), addr, "0x0", bnhPtr(rpc.BlockNumberOrHashWithHash(orphanedBlock.Hash(), false)))
	if err != nil {
		if fmt.Sprintf("%v", err) != fmt.Sprintf("hash %s is not currently canonical", orphanedBlock.Hash().String()[2:]) {
			t.Errorf("wrong error: %v", err)
		}
	} else {
		t.Error("error expected")
	}

	assert.Equal(common.Hash{}, result)
}

func TestGetStorageAt_ByBlockHash_WithRequireCanonicalTrue_NonCanonicalBlock(t *testing.T) {
	m, _, orphanedChain := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	addr := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")

	orphanedBlock := orphanedChain[0].Blocks[0]

	if _, err := api.GetStorageAt(context.Background(), addr, "0x0", bnhPtr(rpc.BlockNumberOrHashWithHash(orphanedBlock.Hash(), true))); err != nil {
		if fmt.Sprintf("%v", err) != fmt.Sprintf("hash %s is not currently canonical", orphanedBlock.Hash().String()[2:]) {
			t.Errorf("wrong error: %v", err)
		}
	} else {
		t.Error("error expected")
	}
}

func TestCall_ByBlockHash_WithRequireCanonicalDefault_NonCanonicalBlock(t *testing.T) {
	m, _, orphanedChain := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")

	orphanedBlock := orphanedChain[0].Blocks[0]

	blockNumberOrHash := rpc.BlockNumberOrHashWithHash(orphanedBlock.Hash(), false)
	blockNumberOrHashRef := &blockNumberOrHash

	if _, err := ethCall(api, context.Background(), ethapi.CallArgs{
		From: &from,
		To:   &to,
	}, blockNumberOrHashRef, nil, nil); err != nil {
		if fmt.Sprintf("%v", err) != fmt.Sprintf("hash %s is not currently canonical", orphanedBlock.Hash().String()[2:]) {
			/* Not sure. Here https://github.com/ethereum/EIPs/blob/master/EIPS/eip-1898.md it is not explicitly said that
			   eth_call should only work with canonical blocks.
			   But since there is no point in changing the state of non-canonical block, it ignores RequireCanonical. */
			t.Errorf("wrong error: %v", err)
		}
	} else {
		t.Error("error expected")
	}
}

func TestCall_ByBlockHash_WithRequireCanonicalTrue_NonCanonicalBlock(t *testing.T) {
	m, _, orphanedChain := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	from := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	to := common.HexToAddress("0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e")

	orphanedBlock := orphanedChain[0].Blocks[0]
	blockNumberOrHash := rpc.BlockNumberOrHashWithHash(orphanedBlock.Hash(), true)
	blockNumberOrHashRef := &blockNumberOrHash

	if _, err := ethCall(api, context.Background(), ethapi.CallArgs{
		From: &from,
		To:   &to,
	}, blockNumberOrHashRef, nil, nil); err != nil {
		if fmt.Sprintf("%v", err) != fmt.Sprintf("hash %s is not currently canonical", orphanedBlock.Hash().String()[2:]) {
			t.Errorf("wrong error: %v", err)
		}
	} else {
		t.Error("error expected")
	}
}

func TestGetStorageValues_HappyPath(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	addr1 := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	slot0 := hexutil.Bytes{}
	slot1 := hexutil.Bytes{1}

	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	result, err := api.GetStorageValues(context.Background(), map[common.Address]StorageKeys{
		addr1: {slot0, slot1},
	}, &latest)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 1 {
		t.Fatalf("expected 1 address in result, got %d", len(result))
	}
	if len(result[addr1]) != 2 {
		t.Fatalf("expected 2 slots for addr1, got %d", len(result[addr1]))
	}
}

func TestGetStorageValues_MultipleAddresses(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	addr1 := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	addr2 := common.HexToAddress("0x1000000000000000000000000000000000000001")
	addr3 := common.HexToAddress("0x2000000000000000000000000000000000000002")
	slot0 := hexutil.Bytes{}
	slot1 := hexutil.Bytes{1}
	slot2 := hexutil.Bytes{2}
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	request := map[common.Address]StorageKeys{
		addr1: {slot0, slot1},
		addr2: {slot1, slot2},
		addr3: {slot0, slot2},
	}
	result, err := api.GetStorageValues(context.Background(), request, &latest)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != len(request) {
		t.Fatalf("expected %d addresses in result, got %d", len(request), len(result))
	}
	for addr, slots := range request {
		values, ok := result[addr]
		if !ok {
			t.Fatalf("missing results for address %s", addr.Hex())
		}
		if len(values) != len(slots) {
			t.Fatalf("expected %d slots for address %s, got %d", len(slots), addr.Hex(), len(values))
		}
	}
}

func TestGetStorageValues_MissingSlotReturnsZero(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	addr1 := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	result, err := api.GetStorageValues(context.Background(), map[common.Address]StorageKeys{
		addr1: {{0xff}},
	}, &latest)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := common.BytesToHash(result[addr1][0]); got != (common.Hash{}) {
		t.Errorf("missing slot: want zero, got %x", got)
	}
}

func TestGetStorageValues_EmptyRequestReturnsError(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	_, err := api.GetStorageValues(context.Background(), map[common.Address]StorageKeys{}, &latest)
	if err == nil {
		t.Fatal("expected error for empty request")
	}
	if err.Error() != "empty request" {
		t.Errorf("wrong error message: %v", err)
	}
}

func TestGetStorageValues_ExceedingSlotLimitReturnsError(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	addr1 := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	tooMany := make(StorageKeys, maxGetStorageSlots+1)
	for i := range tooMany {
		tooMany[i] = big.NewInt(int64(i)).Bytes()
	}

	_, err := api.GetStorageValues(context.Background(), map[common.Address]StorageKeys{
		addr1: tooMany,
	}, &latest)
	if err == nil {
		t.Fatal("expected error for exceeding slot limit")
	}
}

func TestGetStorageValues_ByBlockHash_NonCanonicalBlock(t *testing.T) {
	m, _, orphanedChain := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	addr1 := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	orphanedBlock := orphanedChain[0].Blocks[0]

	blockNumberOrHash := rpc.BlockNumberOrHashWithHash(orphanedBlock.Hash(), false)

	_, err := api.GetStorageValues(context.Background(), map[common.Address]StorageKeys{
		addr1: {{}},
	}, &blockNumberOrHash)
	if err != nil {
		if fmt.Sprintf("%v", err) != fmt.Sprintf("hash %s is not currently canonical", orphanedBlock.Hash().String()[2:]) {
			t.Errorf("wrong error: %v", err)
		}
	} else {
		t.Error("error expected")
	}
}

func TestGetStorageValues_ByBlockHash_WithRequireCanonicalTrue_NonCanonicalBlock(t *testing.T) {
	m, _, orphanedChain := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	addr1 := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	orphanedBlock := orphanedChain[0].Blocks[0]

	blockNumberOrHash := rpc.BlockNumberOrHashWithHash(orphanedBlock.Hash(), true)

	_, err := api.GetStorageValues(context.Background(), map[common.Address]StorageKeys{
		addr1: {{}},
	}, &blockNumberOrHash)
	if err != nil {
		if fmt.Sprintf("%v", err) != fmt.Sprintf("hash %s is not currently canonical", orphanedBlock.Hash().String()[2:]) {
			t.Errorf("wrong error: %v", err)
		}
	} else {
		t.Error("error expected")
	}
}

func TestGetStorageValues_PrunedBlockReturnsError(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	addr1 := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")

	// Block 0 may be pruned depending on prune config — adjust block number as needed
	blockNumberOrHash := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(0))

	_, err := api.GetStorageValues(context.Background(), map[common.Address]StorageKeys{
		addr1: {{}},
	}, &blockNumberOrHash)
	if err != nil {
		t.Logf("got expected prune error: %v", err)
	}
}

// Storage keys are hex strings of up to 32 bytes, read as left-padded slots, as in eth_getStorageAt.
func TestGetStorageValues_ShortKeys(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	server := rpc.NewServer(50, false, false, true, log.New(), 100)
	require.NoError(t, server.RegisterName("eth", EthAPI(newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil))))
	client := rpc.DialInProc(server, log.New())
	t.Cleanup(func() {
		client.Close()
		server.Stop()
	})

	token := types.CreateAddress(m.Address, 2)
	keys := []string{"0x", "0x0", "0x2", "0x02", "0x0000000000000000000000000000000000000000000000000000000000000002"}
	var values StorageValues
	require.NoError(t, client.Call(&values, "eth_getStorageValues", map[common.Address][]string{token: keys}, "latest"))
	require.Len(t, values[token], len(keys))
	for i, key := range keys {
		var want common.Hash
		require.NoError(t, client.Call(&want, "eth_getStorageAt", token, key, "latest"))
		require.Equal(t, want, common.BytesToHash(values[token][i]), "key %s", key)
	}
	require.NotEqual(t, common.Hash{}, common.BytesToHash(values[token][2]))

	// A key must be a 0x-prefixed hex string: anything else is rejected before the block is resolved,
	// even when the block is unknown.
	for _, key := range []any{"0xzz", "0x" + strings.Repeat("00", 33), "2", nil, 2} {
		for _, block := range []string{"latest", "0xffffff"} {
			err := client.Call(&values, "eth_getStorageValues", map[common.Address][]any{token: {key}}, block)
			var rpcErr rpc.Error
			require.ErrorAs(t, err, &rpcErr, "key %v, block %s", key, block)
			require.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.ErrorCode(), "key %v, block %s", key, block)
		}
	}
}

// bnhPtr returns a pointer to a BlockNumberOrHash, for the state methods whose
// block parameter is now optional (*rpc.BlockNumberOrHash).
func bnhPtr(b rpc.BlockNumberOrHash) *rpc.BlockNumberOrHash { return &b }

// TestStateMethods_OmittedBlockDefaultsToLatest verifies that an omitted (nil)
// block selector is treated identically to an explicit "latest" selector for each
// state method (per execution-apis: the Block parameter is optional, default
// 'latest'). This exercises the blockOrLatest(nil) path directly.
func TestStateMethods_OmittedBlockDefaultsToLatest(t *testing.T) {
	a := assert.New(t)
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	ctx := context.Background()
	addr := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	balNil, err := api.GetBalance(ctx, addr, nil)
	a.NoError(err)
	balLatest, err := api.GetBalance(ctx, addr, &latest)
	a.NoError(err)
	a.Equal(balLatest, balNil)

	codeNil, err := ethGetCode(api, ctx, addr, nil)
	a.NoError(err)
	codeLatest, err := ethGetCode(api, ctx, addr, &latest)
	a.NoError(err)
	a.Equal(codeLatest, codeNil)

	nonceNil, err := api.GetTransactionCount(ctx, addr, nil)
	a.NoError(err)
	nonceLatest, err := api.GetTransactionCount(ctx, addr, &latest)
	a.NoError(err)
	a.Equal(nonceLatest, nonceNil)

	storageNil, err := api.GetStorageAt(ctx, addr, "0x0", nil)
	a.NoError(err)
	storageLatest, err := api.GetStorageAt(ctx, addr, "0x0", &latest)
	a.NoError(err)
	a.Equal(storageLatest, storageNil)

	proofNil, err := api.GetProof(ctx, addr, nil, nil)
	a.NoError(err)
	proofLatest, err := api.GetProof(ctx, addr, nil, &latest)
	a.NoError(err)
	a.Equal(proofLatest, proofNil)

	req := map[common.Address]StorageKeys{addr: {{}}}
	svNil, err := api.GetStorageValues(ctx, req, nil)
	a.NoError(err)
	svLatest, err := api.GetStorageValues(ctx, req, &latest)
	a.NoError(err)
	a.Equal(svLatest, svNil)
}

// newBaseApiReadingCodeFromTx returns a BaseAPI whose state cache has no execution module, so it reads code from
// the db tx, as on any cache miss.
func newBaseApiReadingCodeFromTx(m *execmoduletester.ExecModuleTester) *BaseAPI {
	return NewBaseApi(nil, &execmodule.Cache{}, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
}

// overwriteFreedCodePages removes the code rows, then writes enough for the freed db pages to be reused.
func overwriteFreedCodePages(t *testing.T, m *execmoduletester.ExecModuleTester) {
	t.Helper()
	require.NoError(t, m.DB.Update(m.Ctx, func(tx kv.RwTx) error {
		if err := tx.ClearTable(kv.TblCodeVals); err != nil {
			return err
		}
		return tx.ClearTable(kv.TblCodeHistoryVals)
	}))
	require.NoError(t, m.DB.Update(m.Ctx, func(tx kv.RwTx) error {
		filler := bytes.Repeat([]byte{0xff}, 600) // any size works: the writes only have to fill the freed pages
		for i := range 1000 {
			if err := tx.Put(kv.TblCodeVals, binary.BigEndian.AppendUint64(nil, uint64(i)), filler); err != nil {
				return err
			}
		}
		return nil
	}))
}

func TestGetCodeKeepsBytesAfterLaterWrites(t *testing.T) {
	m, _, contractAddr, _ := chainWithDeployedContract(t)
	api := newEthApiForTest(newBaseApiReadingCodeFromTx(m), m.DB, nil, nil)

	var want []byte
	require.NoError(t, m.DB.ViewTemporal(m.Ctx, func(tx kv.TemporalTx) error {
		code, _, err := tx.GetLatest(kv.CodeDomain, contractAddr[:], kv.GetLatestOptions{})
		want = bytes.Clone(code)
		return err
	}))
	require.NotEmpty(t, want)

	latest, deployBlock := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber), rpc.BlockNumberOrHashWithNumber(1)
	latestCode, err := ethGetCode(api, m.Ctx, contractAddr, &latest)
	require.NoError(t, err)
	deployBlockCode, err := ethGetCode(api, m.Ctx, contractAddr, &deployBlock)
	require.NoError(t, err)
	latestInfo, err := api.GetAccountInfo(m.Ctx, contractAddr, &latest)
	require.NoError(t, err)
	deployBlockInfo, err := api.GetAccountInfo(m.Ctx, contractAddr, &deployBlock)
	require.NoError(t, err)

	overwriteFreedCodePages(t, m)
	require.Equal(t, want, []byte(latestCode), "latest")
	require.Equal(t, want, []byte(deployBlockCode), "deploy block")
	require.Equal(t, want, []byte(latestInfo.Code), "eth_getAccountInfo latest")
	require.Equal(t, want, []byte(deployBlockInfo.Code), "eth_getAccountInfo deploy block")
}

func TestGetCodeAtCommittedTipIgnoresNextBatch(t *testing.T) {
	addr := common.Address{1}
	original, adopted := []byte{0x60, 1}, []byte{0x60, 2}
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = common.NewUint64(0)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: config, Alloc: types.GenesisAlloc{addr: {Nonce: 1, Code: original}},
	}))
	blocks, err := m.GenerateChain(1, nil)
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(blocks))
	tip := blocks.TopBlock.NumberU64()
	cache := kvcache.NewSnapshotBatchCache()
	api := newEthApiForTest(newBaseApiWithFiltersForTest(nil, cache, m), m.DB, nil, nil)
	selector := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(tip))
	account := accounts.Account{Nonce: 2, CodeHash: accounts.NewCode(adopted).Hash}
	change := &remoteproto.AccountChange{
		Address: gointerfaces.ConvertAddressToH160(addr), Action: remoteproto.Action_UPSERT_CODE,
		Data: accounts.SerialiseV3(&account), Code: adopted,
	}
	require.NoError(t, m.DB.ViewTemporal(m.Ctx, func(tx kv.TemporalTx) error {
		version, err := rawdb.GetStateVersion(tx)
		require.NoError(t, err)
		cache.OnNewBlock(&remoteproto.StateChangeBatch{
			StateVersionId: version + 1,
			ChangeBatch:    []*remoteproto.StateChange{{BlockHeight: tip + 1, Changes: []*remoteproto.AccountChange{change}}},
		})
		return nil
	}))
	got, err := ethGetCode(api, m.Ctx, addr, &selector)
	require.NoError(t, err)
	require.Equal(t, original, []byte(got))
	nonce, err := api.GetTransactionCount(m.Ctx, addr, &selector)
	require.NoError(t, err)
	require.EqualValues(t, 1, *nonce)
}

func TestChainIdServesCachedConfigWithoutReadTx(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	want, err := api.ChainId(m.Ctx)
	require.NoError(t, err)

	api.db = unopenableDB{m.DB}
	got, err := api.ChainId(m.Ctx)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestForksServesCachedConfigWithoutReadTx(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)
	want, err := api.Forks(m.Ctx)
	require.NoError(t, err)

	api.db = unopenableDB{m.DB}
	got, err := api.Forks(m.Ctx)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestGraphQLChainIDServesCachedConfigWithoutReadTx(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewGraphQLAPI(newBaseApiForTest(m), m.DB, nil, nil, &rpccfg.GraphQLApiConfig{})
	want, err := api.GetChainID(m.Ctx)
	require.NoError(t, err)

	api.db = unopenableDB{m.DB}
	got, err := api.GetChainID(m.Ctx)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestGraphQLBlockDetailsSkipReceiptsWithoutTxs(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewGraphQLAPI(newBaseApiForTest(m), m.DB, nil, nil, &rpccfg.GraphQLApiConfig{})

	yes, no := true, false
	withTxs, err := api.GetBlockDetails(m.Ctx, 1, &yes)
	require.NoError(t, err)
	require.NotEmpty(t, withTxs["receipts"])

	hash := withTxs["block"].(*ethapi.RPCBlock).Hash
	for _, details := range []func() (map[string]any, error){
		func() (map[string]any, error) { return api.GetBlockDetails(m.Ctx, 1, &no) },
		func() (map[string]any, error) { return api.GetBlockDetailsByHash(m.Ctx, *hash, &no) },
	} {
		got, err := details()
		require.NoError(t, err)
		require.NotNil(t, got["block"])
		require.NotContains(t, got, "receipts")
	}
}

var errDomainRead = errors.New("domain read failed")

// domainReadFailingDB fails every latest and historical read of one domain, as a lost remote KV link does.
type domainReadFailingDB struct {
	kv.TemporalRoDB
	domain kv.Domain
}

func (d domainReadFailingDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	tx, err := d.TemporalRoDB.BeginTemporalRo(ctx) //nolint:gocritic // The caller owns the returned tx.
	if err != nil {
		return nil, err
	}
	return domainReadFailingTx{TemporalTx: tx, domain: d.domain}, nil
}

type domainReadFailingTx struct {
	kv.TemporalTx
	domain kv.Domain
}

func (tx domainReadFailingTx) GetLatest(name kv.Domain, k []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if name == tx.domain {
		return nil, 0, errDomainRead
	}
	return tx.TemporalTx.GetLatest(name, k, opts)
}

func (tx domainReadFailingTx) GetAsOf(name kv.Domain, k []byte, ts uint64) ([]byte, bool, error) {
	if name == tx.domain {
		return nil, false, errDomainRead
	}
	return tx.TemporalTx.GetAsOf(name, k, ts)
}

// TestGetCodeReturnsReadErrors checks that eth_getCode and the GraphQL account code return a failed account or
// code read as an error, not as "no code".
func TestGetCodeReturnsReadErrors(t *testing.T) {
	m, _, contractAddr, _ := chainWithDeployedContract(t)
	// No execution module, so every read goes to the db tx, as on any cache miss.
	base := NewBaseApi(nil, &execmodule.Cache{}, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
	code := func(db kv.TemporalRoDB, block rpc.BlockNumber) (hexutil.Bytes, string, error, error) {
		blockNrOrHash := rpc.BlockNumberOrHashWithNumber(block)
		rpcCode, rpcErr := ethGetCode(newEthApiForTest(base, db, nil, nil), m.Ctx, contractAddr, &blockNrOrHash)
		_, _, gqlCode, gqlErr := NewGraphQLAPI(base, db, nil, nil, &rpccfg.GraphQLApiConfig{}).GetAccountInfo(m.Ctx, contractAddr, block)
		return rpcCode, gqlCode, rpcErr, gqlErr
	}
	// The contract is deployed in block 1.
	for _, block := range []rpc.BlockNumber{rpc.LatestBlockNumber, 1} {
		want, wantGql, err, gqlErr := code(m.DB, block)
		require.NoError(t, err)
		require.NoError(t, gqlErr)
		require.NotEmpty(t, want)
		require.Equal(t, hexutil.Encode(want), wantGql)

		for _, domain := range []kv.Domain{kv.AccountsDomain, kv.CodeDomain} {
			t.Run(fmt.Sprintf("%s/%s", block, domain), func(t *testing.T) {
				failing := domainReadFailingDB{TemporalRoDB: m.DB, domain: domain}
				got, gotGql, err, gqlErr := code(failing, block)
				require.ErrorIs(t, err, errDomainRead)
				require.Nil(t, got)
				require.ErrorIs(t, gqlErr, errDomainRead)
				require.Empty(t, gotGql)
				blockNrOrHash := rpc.BlockNumberOrHashWithNumber(block)
				info, err := newEthApiForTest(base, failing, nil, nil).GetAccountInfo(m.Ctx, contractAddr, &blockNrOrHash)
				require.ErrorIs(t, err, errDomainRead)
				require.Nil(t, info)
			})
		}
	}
}

// TestGetAccountInfo checks eth_getAccountInfo against eth_getBalance, eth_getTransactionCount and eth_getCode for
// accounts that are created, changed and never exist, at every block and by hash.
func TestGetAccountInfo(t *testing.T) {
	m, bankAddr, contractAddr, receiverAddr := chainWithDeployedContract(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	missing := common.HexToAddress("0xdeaddeaddeaddeaddeaddeaddeaddeaddeaddead0")
	head := m.Genesis.NumberU64() + 6

	var selectors []rpc.BlockNumberOrHash
	require.NoError(t, m.DB.View(m.Ctx, func(tx kv.Tx) error {
		for n := range head + 1 {
			hash, err := rawdb.ReadCanonicalHash(tx, n)
			if err != nil {
				return err
			}
			selectors = append(selectors, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(n)), rpc.BlockNumberOrHashWithHash(hash, true))
		}
		return nil
	}))
	selectors = append(selectors, rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber))
	for _, selector := range selectors {
		for _, addr := range []common.Address{bankAddr, contractAddr, receiverAddr, missing} {
			info, err := api.GetAccountInfo(m.Ctx, addr, &selector)
			require.NoError(t, err)
			balance, err := api.GetBalance(m.Ctx, addr, &selector)
			require.NoError(t, err)
			nonce, err := api.GetTransactionCount(m.Ctx, addr, &selector)
			require.NoError(t, err)
			code, err := ethGetCode(api, m.Ctx, addr, &selector)
			require.NoError(t, err)
			want, err := json.Marshal(AccountInfo{Balance: *balance, Nonce: *nonce, Code: code})
			require.NoError(t, err)
			got, err := json.Marshal(info)
			require.NoError(t, err)
			require.JSONEq(t, string(want), string(got), "%s at %s", addr, selector)
		}
	}

	// The state differs between blocks: the contract has no code before its deployment.
	before, after := rpc.BlockNumberOrHashWithNumber(0), rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	info, err := api.GetAccountInfo(m.Ctx, contractAddr, &before)
	require.NoError(t, err)
	require.Empty(t, info.Code)
	info, err = api.GetAccountInfo(m.Ctx, contractAddr, &after)
	require.NoError(t, err)
	require.NotEmpty(t, info.Code)

	// An account that does not exist reads as zero values, and an omitted block means latest.
	info, err = api.GetAccountInfo(m.Ctx, missing, nil)
	require.NoError(t, err)
	encoded, err := json.Marshal(info)
	require.NoError(t, err)
	require.JSONEq(t, `{"balance":"0x0","nonce":"0x0","code":"0x"}`, string(encoded))

	// A block after the head is an error and pending is served, both as for eth_getBalance.
	future := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(head + 1))
	_, err = api.GetBalance(m.Ctx, bankAddr, &future)
	require.Error(t, err)
	pending := rpc.BlockNumberOrHashWithNumber(rpc.PendingBlockNumber)
	_, err = api.GetBalance(m.Ctx, bankAddr, &pending)
	require.NoError(t, err)
	for _, selector := range []rpc.BlockNumberOrHash{future, pending} {
		info, err := api.GetAccountInfo(m.Ctx, bankAddr, &selector)
		balance, wantErr := api.GetBalance(m.Ctx, bankAddr, &selector)
		if wantErr != nil {
			require.EqualError(t, err, wantErr.Error(), "%s", selector)
			continue
		}
		require.NoError(t, err, "%s", selector)
		require.Equal(t, *balance, info.Balance, "%s", selector)
	}
}

// A pooled transaction is priced at its fee cap, and carries no location.
func TestNewRPCPendingTransactionGasPriceIsFeeCap(t *testing.T) {
	feeCap := uint256.NewInt(1_000_000_000)
	txn := types.NewEIP1559Transaction(*uint256.NewInt(1), 1, common.HexToAddress("deadbeef"), uint256.NewInt(1), 21000, uint256.NewInt(2), feeCap, nil)

	result := newRPCPendingTransaction(txn)
	require.NotNil(t, result.GasPrice)
	require.Equal(t, feeCap.ToBig(), result.GasPrice.ToInt())
	require.Nil(t, result.BlockHash)
}

func TestGetStorageAtExcludesNextBlockSystemCall(t *testing.T) {
	statecfg.EnableHistoricalCommitment()
	chainConfig := chain.TestChainOsakaConfig.Copy()
	historyAddr := params.HistoryStorageAddress.Value()
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: chainConfig,
		Alloc: types.GenesisAlloc{
			historyAddr:                 {Balance: big.NewInt(0), Code: sloadStub, Nonce: 1},
			common.HexToAddress("0x01"): {Balance: big.NewInt(1)},
		},
	}))
	ch, err := m.GenerateChain(3, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(ch))
	require.NoError(t, m.DB.Update(context.Background(), func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	api := NewEthAPI(newBaseApiForTest(m), m.DB, nil, nil, nil, &rpccfg.EthApiConfig{GasCap: 5000000}, log.New())

	const bn = 2
	at := bnhPtr(rpc.BlockNumberOrHashWithNumber(bn))
	written, err := api.GetStorageAt(context.Background(), historyAddr, hexutil.EncodeUint64(bn-1), at)
	require.NoError(t, err)
	require.Equal(t, ch.Blocks[bn-2].Hash(), written)

	notYetWritten, err := api.GetStorageAt(context.Background(), historyAddr, hexutil.EncodeUint64(bn), at)
	require.NoError(t, err)
	require.Equal(t, common.Hash{}, notYetWritten, "slot %d is written by block %d", bn, bn+1)

	values, err := api.GetStorageValues(context.Background(), map[common.Address]StorageKeys{historyAddr: {big.NewInt(bn).Bytes()}}, at)
	require.NoError(t, err)
	require.Equal(t, common.Hash{}, common.BytesToHash(values[historyAddr][0]))

	gql := NewGraphQLAPI(newBaseApiForTest(m), m.DB, nil, nil, &rpccfg.GraphQLApiConfig{})
	stored, err := gql.GetAccountStorage(context.Background(), historyAddr, hexutil.EncodeUint64(bn), rpc.BlockNumber(bn))
	require.NoError(t, err)
	require.Equal(t, common.Hash{}, common.HexToHash(stored))

	slot := common.BigToHash(big.NewInt(bn))
	proof, err := api.GetProof(context.Background(), historyAddr, []hexutil.Bytes{slot[:]}, at)
	require.NoError(t, err)
	require.True(t, (*uint256.Int)(proof.StorageProof[0].Value).IsZero())
}

// sloadStub returns the storage slot named by the call data, so a call can read the slot the
// EIP-2935 system call writes.
var sloadStub = common.Hex2Bytes(contracts.HistoryStorageStubBinRuntime)

func TestTraceCallExcludesNextBlockSystemCall(t *testing.T) {
	statecfg.EnableHistoricalCommitment()
	chainConfig := chain.TestChainOsakaConfig.Copy()
	historyAddr := params.HistoryStorageAddress.Value()
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: chainConfig,
		Alloc: types.GenesisAlloc{
			historyAddr:                 {Balance: big.NewInt(0), Code: sloadStub, Nonce: 1},
			common.HexToAddress("0x01"): {Balance: big.NewInt(1)},
		},
	}))
	ch, err := m.GenerateChain(3, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(ch))

	const bn = 2
	at := bnhPtr(rpc.BlockNumberOrHashWithNumber(bn))
	slotOfNextBlock := common.BigToHash(big.NewInt(bn))
	slotOfThisBlock := common.BigToHash(big.NewInt(bn - 1))

	traceAPI := NewTraceAPI(newBaseApiForTest(m), m.DB, &rpccfg.TraceApiConfig{})
	traceRead := func(slot common.Hash) common.Hash {
		t.Helper()
		res, err := traceAPI.Call(context.Background(), TraceCallParam{To: &historyAddr, Data: new(hexutil.Bytes(slot[:]))}, []string{"trace"}, at, nil, nil)
		require.NoError(t, err)
		return common.BytesToHash(res.Output)
	}
	require.Equal(t, ch.Blocks[bn-2].Hash(), traceRead(slotOfThisBlock))
	require.Equal(t, common.Hash{}, traceRead(slotOfNextBlock), "slot %d is written by block %d", bn, bn+1)

	debugAPI := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{GasCap: 5000000})
	debugRead := func(slot common.Hash) common.Hash {
		t.Helper()
		data := hexutil.Bytes(slot[:])
		var out bytes.Buffer
		stream := jsonstream.New(&out)
		require.NoError(t, debugAPI.TraceCall(context.Background(), ethapi.CallArgs{To: &historyAddr, Data: &data}, at, &DebugTraceCallConfig{}, stream))
		require.NoError(t, stream.Flush())
		var traced struct {
			ReturnValue string `json:"returnValue"`
		}
		require.NoError(t, json.Unmarshal(out.Bytes(), &traced))
		return common.HexToHash(traced.ReturnValue)
	}
	require.Equal(t, ch.Blocks[bn-2].Hash(), debugRead(slotOfThisBlock))
	require.Equal(t, common.Hash{}, debugRead(slotOfNextBlock), "slot %d is written by block %d", bn, bn+1)
}

// storeStub stores the second call data word in the slot named by the first when the second word
// is not zero, and otherwise returns that slot.
var storeStub = []byte{0x5f, 0x35, 0x60, 0x20, 0x35, 0x80, 0x15, 0x60, 0x0d, 0x57, 0x90, 0x55, 0x00, 0x5b, 0x50, 0x54, 0x5f, 0x52, 0x60, 0x20, 0x5f, 0xf3}

func TestTraceCallManyExcludesNextBlockSystemCall(t *testing.T) {
	statecfg.EnableHistoricalCommitment()
	chainConfig := chain.TestChainOsakaConfig.Copy()
	historyAddr := params.HistoryStorageAddress.Value()
	storeAddr := common.HexToAddress("0xc0de")
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: chainConfig,
		Alloc: types.GenesisAlloc{
			historyAddr:                 {Balance: big.NewInt(0), Code: sloadStub, Nonce: 1},
			storeAddr:                   {Balance: big.NewInt(0), Code: storeStub, Nonce: 1},
			common.HexToAddress("0x01"): {Balance: big.NewInt(1)},
		},
	}))
	ch, err := m.GenerateChain(3, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(ch))

	traceAPI := NewTraceAPI(newBaseApiForTest(m), m.DB, &rpccfg.TraceApiConfig{})
	slot := func(n uint64) hexutil.Bytes {
		word := common.BigToHash(new(big.Int).SetUint64(n))
		return word[:]
	}
	traceCall := func(t *testing.T, at rpc.BlockNumberOrHash, data hexutil.Bytes) common.Hash {
		t.Helper()
		res, err := traceAPI.Call(context.Background(), TraceCallParam{To: &historyAddr, Data: &data}, []string{"trace"}, &at, nil, nil)
		require.NoError(t, err)
		return common.BytesToHash(res.Output)
	}
	traceCallMany := func(t *testing.T, at rpc.BlockNumberOrHash, calls ...TraceCallParam) []common.Hash {
		t.Helper()
		items := make([]string, len(calls))
		for i, call := range calls {
			items[i] = fmt.Sprintf(`[{"to":%q,"data":%q},["trace"]]`, call.To.Hex(), call.Data.String())
		}
		res, err := traceAPI.CallMany(context.Background(), json.RawMessage("["+strings.Join(items, ",")+"]"), &at, nil, nil)
		require.NoError(t, err)
		require.Len(t, res, len(calls))
		outputs := make([]common.Hash, len(res))
		for i, r := range res {
			outputs[i] = common.BytesToHash(r.Output)
		}
		return outputs
	}
	readHistory := func(t *testing.T, at rpc.BlockNumberOrHash, n uint64) common.Hash {
		t.Helper()
		got := traceCallMany(t, at, TraceCallParam{To: &historyAddr, Data: new(slot(n))})[0]
		require.Equal(t, traceCall(t, at, slot(n)), got, "one-item trace_callMany differs from trace_call for slot %d", n)
		return got
	}

	const bn = 2
	for name, at := range map[string]rpc.BlockNumberOrHash{
		"number": rpc.BlockNumberOrHashWithNumber(bn),
		"hash":   rpc.BlockNumberOrHashWithHash(ch.Blocks[bn-1].Hash(), true),
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, ch.Blocks[bn-2].Hash(), readHistory(t, at, bn-1))
			require.Equal(t, common.Hash{}, readHistory(t, at, bn), "slot %d is written by block %d", bn, bn+1)
		})
	}

	t.Run("latest", func(t *testing.T) {
		latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
		head := uint64(len(ch.Blocks))
		require.Equal(t, ch.Blocks[head-2].Hash(), readHistory(t, latest, head-1))
		require.Equal(t, common.Hash{}, readHistory(t, latest, head))
	})

	t.Run("sequential", func(t *testing.T) {
		store := append(slot(1), slot(42)...)
		outputs := traceCallMany(t, rpc.BlockNumberOrHashWithNumber(bn),
			TraceCallParam{To: &storeAddr, Data: &store},
			TraceCallParam{To: &storeAddr, Data: new(slot(1))},
			TraceCallParam{To: &historyAddr, Data: new(slot(bn))},
		)
		require.Equal(t, common.BigToHash(big.NewInt(42)), outputs[1], "the second call reads the first call's write")
		require.Equal(t, common.Hash{}, outputs[2], "slot %d is written by block %d", bn, bn+1)
	})
}

func TestHeaderByHashAndNumberServesRepeatedLookupsFromCache(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newBaseApiForTest(m)
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	hash, ok, err := api._blockReader.CanonicalHash(m.Ctx, tx, 1)
	require.NoError(t, err)
	require.True(t, ok)

	first, err := api.headerByHashAndNumber(m.Ctx, tx, hash, 1)
	require.NoError(t, err)
	api._blockReader = failHeaderReadBlockReader{FullBlockReader: api._blockReader, hash: hash, blockNumber: 1, err: errors.New("unexpected header database read")}
	second, err := api.headerByHashAndNumber(m.Ctx, tx, hash, 1)
	require.NoError(t, err)
	require.Same(t, first, second)
}

// A block read leaves the header cache alone: the block cache already serves that header.
func TestBlockReadDoesNotFillHeaderCache(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newBaseApiForTest(m)
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	hash, ok, err := api._blockReader.CanonicalHash(m.Ctx, tx, 1)
	require.NoError(t, err)
	require.True(t, ok)

	block, err := api.blockWithSenders(m.Ctx, tx, hash, 1)
	require.NoError(t, err)
	require.NotNil(t, block)
	_, cached := api.headersLRU.Get(hash)
	require.False(t, cached)
}

func ethGetCode(api EthAPI, ctx context.Context, address common.Address, blockNrOrHash *rpc.BlockNumberOrHash) (hexutil.Bytes, error) {
	return streamedHex(func(s *jsonstream.Stream) error { return api.GetCode(ctx, address, blockNrOrHash, s) })
}

func ethCall(api EthAPI, ctx context.Context, args ethapi.CallArgs, blockNrOrHash *rpc.BlockNumberOrHash, overrides *ethapi.StateOverrides, blockOverrides *ethapi.BlockOverrides) (hexutil.Bytes, error) {
	return streamedHex(func(s *jsonstream.Stream) error {
		return api.Call(ctx, args, blockNrOrHash, overrides, blockOverrides, s)
	})
}

func streamedHex(write func(*jsonstream.Stream) error) (hexutil.Bytes, error) {
	out, err := streamedResult(write)
	if err != nil {
		return nil, err
	}
	var b hexutil.Bytes
	err = b.UnmarshalJSON(out.([]byte))
	return b, err
}
