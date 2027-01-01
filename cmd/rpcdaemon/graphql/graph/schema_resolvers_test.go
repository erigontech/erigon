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

package graph

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/99designs/gqlgen/graphql"
	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"github.com/vektah/gqlparser/v2/ast"

	"github.com/erigontech/erigon/cmd/rpcdaemon/graphql/graph/model"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
	ethapi "github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonrpc"
)

// TestBlockResolver_Account_InvalidAddress verifies that a malformed address
// string is rejected before any GraphQL API call is made.
func TestBlockResolver_Account_InvalidAddress(t *testing.T) {
	r := &blockResolver{&Resolver{}} // GraphQLAPI is nil; validation fires before it is called

	tests := []struct {
		name    string
		address string
	}{
		{"empty string", ""},
		{"not hex", "not-an-address"},
		{"too short", "0x1234"},
		{"non-hex chars", "0xGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGG"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := r.Account(context.Background(), &model.Block{Number: 1}, tt.address)
			if err == nil {
				t.Errorf("address %q: expected error, got nil", tt.address)
			}
		})
	}
}

// TestNewAccountAtBlock verifies that the constructor sets BlockNum correctly.
func TestNewAccountAtBlock(t *testing.T) {
	acc := model.NewAccountAtBlock(42, "")
	if acc == nil {
		t.Fatal("expected non-nil Account")
	}
	if acc.BlockNum != 42 {
		t.Errorf("expected BlockNum=42, got %d", acc.BlockNum)
	}
}

func TestBlockResolver_TransactionAt(t *testing.T) {
	r := &blockResolver{&Resolver{}}

	tx0 := &model.Transaction{Hash: "0xaaa"}
	tx1 := &model.Transaction{Hash: "0xbbb"}
	block := &model.Block{Transactions: []*model.Transaction{tx0, tx1}}

	tests := []struct {
		name  string
		index int
		want  *model.Transaction
	}{
		{"first", 0, tx0},
		{"second", 1, tx1},
		{"out of range", 2, nil},
		{"negative", -1, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := r.TransactionAt(context.Background(), block, tt.index)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("TransactionAt(%d) = %v, want %v", tt.index, got, tt.want)
			}
		})
	}
}

func TestAddressesFromModel(t *testing.T) {
	addrs, err := addressesFromModel(nil)
	if err != nil || len(addrs) != 0 {
		t.Fatal("expected empty slice for nil input")
	}

	addrs, err = addressesFromModel([]string{"0x1234567890123456789012345678901234567890"})
	if err != nil {
		t.Fatal(err)
	}
	if len(addrs) != 1 || addrs[0] != common.HexToAddress("0x1234567890123456789012345678901234567890") {
		t.Fatal("unexpected address value")
	}

	_, err = addressesFromModel([]string{"not-an-address"})
	if err == nil {
		t.Fatal("expected error for invalid address")
	}
}

func TestTopicsFromModel(t *testing.T) {
	topics, err := topicsFromModel(nil)
	if err != nil || len(topics) != 0 {
		t.Fatal("expected empty for nil input")
	}

	validTopic := "0x" + strings.Repeat("ab", 32)
	topics, err = topicsFromModel([][]string{{validTopic}})
	if err != nil {
		t.Fatal(err)
	}
	if len(topics) != 1 || len(topics[0]) != 1 {
		t.Fatal("unexpected topic shape")
	}

	if topics[0][0] != common.HexToHash(validTopic) {
		t.Fatal("unexpected topic value")
	}

	for _, invalid := range []string{"not-hex", "0xff" + validTopic[2:], validTopic[:64], validTopic[2:], "0x", ""} {
		_, err = topicsFromModel([][]string{{invalid}})
		if err == nil {
			t.Fatalf("expected error for invalid topic %q", invalid)
		}
	}
}

func TestDecodeOptionalAddress(t *testing.T) {
	addr, err := decodeOptionalAddress(nil, "from")
	if err != nil || addr != nil {
		t.Fatal("expected nil, nil for nil input")
	}

	invalid := "not-an-address"
	_, err = decodeOptionalAddress(&invalid, "from")
	if err == nil {
		t.Fatal("expected error for invalid address")
	}

	valid := "0x1234567890123456789012345678901234567890"
	addr, err = decodeOptionalAddress(&valid, "from")
	if err != nil {
		t.Fatal(err)
	}
	if addr == nil || *addr != common.HexToAddress(valid) {
		t.Fatal("unexpected address value")
	}
}

func TestDecodeOptionalBig(t *testing.T) {
	b, err := decodeOptionalU256(nil, "gasPrice")
	if err != nil || b != nil {
		t.Fatal("expected nil, nil for nil input")
	}

	invalid := "not-hex"
	_, err = decodeOptionalU256(&invalid, "gasPrice")
	if err == nil {
		t.Fatal("expected error for invalid hex")
	}

	valid := "0x1234"
	b, err = decodeOptionalU256(&valid, "gasPrice")
	if err != nil {
		t.Fatal(err)
	}
	if b == nil || b.ToInt().Uint64() != 0x1234 {
		t.Fatal("unexpected big value")
	}
}

// queryPendingCall runs pending.call with one field of its data set to value. A value of $v
// is declared as a variable of type gqlType.
func queryPendingCall(t *testing.T, field, gqlType, value, variables string) (string, *mockGraphQLAPI) {
	t.Helper()
	operation := "query"
	if value == "$v" {
		operation = "query($v:" + gqlType + ")"
	}
	mock := &mockGraphQLAPI{callResult: &jsonrpc.GraphQLCallResult{Status: 1}}
	srv := handler.New(NewExecutableSchema(Config{Resolvers: &Resolver{GraphQLAPI: mock}}))
	srv.AddTransport(transport.POST{})
	body, err := json.Marshal(map[string]any{
		"query":     operation + "{pending{call(data:{" + field + ":" + value + "}){status}}}",
		"variables": json.RawMessage(variables),
	})
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec.Body.String(), mock
}

func TestCallDataBigIntInputForms(t *testing.T) {
	t.Parallel()

	const maxU256 = "115792089237316195423570985008687907853269984665640564039457584007913129639935"
	for _, tt := range []struct{ name, value, variables, want string }{
		{"hexString", `"0x3e8"`, `{}`, "0x3e8"},
		{"decimalString", `"1000"`, `{}`, "0x3e8"},
		{"number", `1000`, `{}`, "0x3e8"},
		{"numberVariable", `$v`, `{"v":1000}`, "0x3e8"},
		{"decimalStringVariable", `$v`, `{"v":"1000"}`, "0x3e8"},
		{"zero", `0`, `{}`, "0x0"},
		{"maxDecimalString", `"` + maxU256 + `"`, `{}`, "0x" + strings.Repeat("f", 64)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, mock := queryPendingCall(t, "value", "BigInt", tt.value, tt.variables)
			require.JSONEq(t, `{"data":{"pending":{"call":{"status":"0x1"}}}}`, got)
			require.Equal(t, tt.want, mock.callArgs.Value.String())
		})
	}
	for _, tt := range []struct{ value, variables, wantErr string }{
		{`-1`, `{}`, `invalid value "-1"`},
		{`"1.5"`, `{}`, `invalid value "1.5"`},
		{`"3e8"`, `{}`, `invalid value "3e8"`},
		{`""`, `{}`, `invalid value ""`},
		{`"` + maxU256 + `0"`, `{}`, `invalid value "` + maxU256 + `0"`},
		{`1000.0`, `{}`, "must be an integer"},
		{`1e3`, `{}`, "must be an integer"},
		{`12345678901234567891.0`, `{}`, "must be an integer"},
		{`$v`, `{"v":12345678901234567891.0}`, `invalid value "12345678901234567891.0"`},
	} {
		t.Run("rejects "+tt.value+" "+tt.variables, func(t *testing.T) {
			t.Parallel()
			got, mock := queryPendingCall(t, "value", "BigInt", tt.value, tt.variables)
			require.Contains(t, strings.ReplaceAll(got, `\"`, `"`), tt.wantErr)
			require.Nil(t, mock.callArgs.Value)
		})
	}
}

func TestCallDataLongInputForms(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name, gqlType, value, variables string
		want                            uint64
	}{
		{"number", "Long", `21000`, `{}`, 21000},
		{"numberVariable", "Long", `$v`, `{"v":21000}`, 21000},
		{"maxNumberVariable", "Long", `$v`, `{"v":18446744073709551615}`, math.MaxUint64},
		{"default", "Long=21000", `$v`, `{}`, 21000},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, mock := queryPendingCall(t, "gas", tt.gqlType, tt.value, tt.variables)
			require.JSONEq(t, `{"data":{"pending":{"call":{"status":"0x1"}}}}`, got)
			require.Equal(t, tt.want, uint64(*mock.callArgs.Gas))
		})
	}
	for _, tt := range []struct{ name, gqlType, value, variables, wantErr string }{
		{"fractional", "Long", `100000.7`, `{}`, "type Long must be an integer, got float 100000.7"},
		{"whole float", "Long", `7.0`, `{}`, "type Long must be an integer, got float 7"},
		{"fractional variable", "Long", `$v`, `{"v":1.9}`, `type Long has an invalid value "1.9"`},
		{"fractional default", "Long=1.5", `$v`, `{}`, "type Long must be an integer, got float 1.5"},
	} {
		t.Run("rejects "+tt.name, func(t *testing.T) {
			t.Parallel()
			got, mock := queryPendingCall(t, "gas", tt.gqlType, tt.value, tt.variables)
			require.Contains(t, strings.ReplaceAll(got, `\"`, `"`), tt.wantErr)
			require.Nil(t, mock.callArgs.Gas)
		})
	}
}

func TestRpcLogsToModel(t *testing.T) {
	result := rpcLogsToModel(nil)
	if len(result) != 0 {
		t.Fatal("expected empty for nil input")
	}

	addr := common.HexToAddress("0x1234567890123456789012345678901234567890")
	blockHash := common.HexToHash("0x" + strings.Repeat("bb", 32))
	txHash := common.HexToHash("0x" + strings.Repeat("cc", 32))
	topic := common.HexToHash("0x" + strings.Repeat("dd", 32))

	logs := types.Logs{
		{
			Address:     addr,
			Topics:      []common.Hash{topic},
			Data:        hexutil.Bytes{0x01, 0x02},
			BlockNumber: 42,
			BlockHash:   blockHash,
			TxHash:      txHash,
			Index:       3,
		},
	}
	result = rpcLogsToModel(logs)
	if len(result) != 1 {
		t.Fatalf("expected 1 log, got %d", len(result))
	}
	ml := result[0]
	if ml.Index != 3 {
		t.Errorf("unexpected Index: %d", ml.Index)
	}
	if ml.Account == nil || ml.Account.Address != strings.ToLower(addr.Hex()) {
		t.Errorf("unexpected Account.Address: %v", ml.Account)
	}
	if ml.Account.BlockNum != 42 {
		t.Errorf("unexpected Account.BlockNum: %d", ml.Account.BlockNum)
	}
	if len(ml.Topics) != 1 || ml.Topics[0] != topic.Hex() {
		t.Errorf("unexpected Topics: %v", ml.Topics)
	}
	if ml.Transaction == nil || ml.Transaction.Hash != txHash.Hex() {
		t.Errorf("unexpected Transaction.Hash: %v", ml.Transaction)
	}
	if ml.Transaction.Block == nil || ml.Transaction.Block.Hash != blockHash.Hex() {
		t.Errorf("unexpected Transaction.Block.Hash: %v", ml.Transaction.Block)
	}
}

// mockGraphQLAPI is a minimal stub of jsonrpc.GraphQLAPI for resolver-level tests.
type mockGraphQLAPI struct {
	getLogsCrit   filters.FilterCriteria
	getLogsResult types.Logs
	getLogsErr    error

	callBlock  rpc.BlockNumberOrHash
	callArgs   ethapi.CallArgs
	callResult *jsonrpc.GraphQLCallResult
	callErr    error

	estimateGasBlock  rpc.BlockNumberOrHash
	estimateGasArgs   ethapi.CallArgs
	estimateGasResult uint64
	estimateGasErr    error

	gasPriceResult string
	gasPriceErr    error

	maxPriorityFeeResult string
	maxPriorityFeeErr    error

	sendRawTx     hexutil.Bytes
	sendRawResult common.Hash
	sendRawErr    error

	pendingTxns []types.Transaction
	pendingErr  error

	accountInfoAddr  common.Address
	accountInfoBlock rpc.BlockNumberOrHash
	storageBlock     rpc.BlockNumberOrHash
	accountBalance   string
	accountNonce     uint64
	accountCode      string
	accountInfoErr   error

	blockDetails map[string]any
	withTxs      *bool
	txBlockNum   uint64
	txFound      bool
}

func (m *mockGraphQLAPI) GetBlockDetails(_ context.Context, _ rpc.BlockNumber, withTxs *bool) (map[string]any, error) {
	m.withTxs = withTxs
	return m.blockDetails, nil
}

func (m *mockGraphQLAPI) GetBlockDetailsByHash(_ context.Context, _ common.Hash, withTxs *bool) (map[string]any, error) {
	m.withTxs = withTxs
	return m.blockDetails, nil
}
func (m *mockGraphQLAPI) GetLatestBlockNumber(_ context.Context) (uint64, error) { return 0, nil }
func (m *mockGraphQLAPI) GetChainID(_ context.Context) (*uint256.Int, error)     { return nil, nil }
func (m *mockGraphQLAPI) GetAccountInfo(_ context.Context, addr common.Address, block rpc.BlockNumberOrHash) (string, uint64, string, error) {
	m.accountInfoAddr = addr
	m.accountInfoBlock = block
	return m.accountBalance, m.accountNonce, m.accountCode, m.accountInfoErr
}

func (m *mockGraphQLAPI) GetAccountStorage(_ context.Context, _ common.Address, _ string, block rpc.BlockNumberOrHash) (string, error) {
	m.storageBlock = block
	return "", nil
}

func (m *mockGraphQLAPI) GetBlockNumberForTx(_ context.Context, _ common.Hash) (uint64, bool, error) {
	return m.txBlockNum, m.txFound, nil
}

func (m *mockGraphQLAPI) SendRawTransaction(_ context.Context, data hexutil.Bytes) (common.Hash, error) {
	m.sendRawTx = data
	return m.sendRawResult, m.sendRawErr
}

func (m *mockGraphQLAPI) Call(_ context.Context, block rpc.BlockNumberOrHash, args ethapi.CallArgs) (*jsonrpc.GraphQLCallResult, error) {
	m.callBlock = block
	m.callArgs = args
	return m.callResult, m.callErr
}

func (m *mockGraphQLAPI) EstimateGas(_ context.Context, block rpc.BlockNumberOrHash, args ethapi.CallArgs) (uint64, error) {
	m.estimateGasBlock = block
	m.estimateGasArgs = args
	return m.estimateGasResult, m.estimateGasErr
}

func (m *mockGraphQLAPI) GasPrice(_ context.Context) (string, error) {
	return m.gasPriceResult, m.gasPriceErr
}

func (m *mockGraphQLAPI) MaxPriorityFeePerGas(_ context.Context) (string, error) {
	return m.maxPriorityFeeResult, m.maxPriorityFeeErr
}

func (m *mockGraphQLAPI) GetLogs(_ context.Context, crit filters.FilterCriteria) (types.Logs, error) {
	m.getLogsCrit = crit
	return m.getLogsResult, m.getLogsErr
}

func (m *mockGraphQLAPI) Syncing(_ context.Context) (*jsonrpc.GraphQLSyncState, error) {
	return nil, nil
}

func (m *mockGraphQLAPI) GetPendingTransactions(_ context.Context) ([]types.Transaction, error) {
	return m.pendingTxns, m.pendingErr
}

func (m *mockGraphQLAPI) GetPoolTransaction(_ context.Context, hash common.Hash) (types.Transaction, bool, error) {
	for _, txn := range m.pendingTxns {
		if txn.Hash() == hash {
			return txn, true, nil
		}
	}
	return nil, false, m.pendingErr
}

func TestBlockResolver_Logs(t *testing.T) {
	blockHash := "0x" + strings.Repeat("aa", 32)
	addr := "0x1234567890123456789012345678901234567890"
	topic := "0x" + strings.Repeat("bb", 32)

	t.Run("success — criteria and result", func(t *testing.T) {
		mock := &mockGraphQLAPI{
			getLogsResult: types.Logs{
				{
					Address:     common.HexToAddress(addr),
					BlockNumber: 10,
					BlockHash:   common.HexToHash(blockHash),
					TxHash:      common.HexToHash("0x" + strings.Repeat("cc", 32)),
				},
			},
		}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		obj := &model.Block{Number: 10, Hash: blockHash}
		filter := model.BlockFilterCriteria{
			Addresses: []string{addr},
			Topics:    [][]string{{topic}},
		}

		got, err := r.Logs(context.Background(), obj, filter)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if mock.getLogsCrit.BlockHash == nil || mock.getLogsCrit.BlockHash.Hex() != blockHash {
			t.Errorf("BlockHash not set correctly in crit: %v", mock.getLogsCrit.BlockHash)
		}
		if len(mock.getLogsCrit.Addresses) != 1 || mock.getLogsCrit.Addresses[0] != common.HexToAddress(addr) {
			t.Errorf("Addresses not set correctly: %v", mock.getLogsCrit.Addresses)
		}
		if len(mock.getLogsCrit.Topics) != 1 || len(mock.getLogsCrit.Topics[0]) != 1 {
			t.Errorf("Topics not set correctly: %v", mock.getLogsCrit.Topics)
		}
		if len(got) != 1 {
			t.Errorf("expected 1 log, got %d", len(got))
		}
	})

	t.Run("error from GetLogs propagates", func(t *testing.T) {
		mock := &mockGraphQLAPI{getLogsErr: errors.New("db error")}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		_, err := r.Logs(context.Background(), &model.Block{Hash: blockHash}, model.BlockFilterCriteria{})
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("invalid address returns error", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		_, err := r.Logs(context.Background(), &model.Block{Hash: blockHash}, model.BlockFilterCriteria{
			Addresses: []string{"not-an-address"},
		})
		if err == nil {
			t.Fatal("expected error for invalid address, got nil")
		}
	})

	t.Run("invalid topic returns error", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		_, err := r.Logs(context.Background(), &model.Block{Hash: blockHash}, model.BlockFilterCriteria{
			Topics: [][]string{{"not-hex"}},
		})
		if err == nil {
			t.Fatal("expected error for invalid topic, got nil")
		}
	})
}

func TestBlockResolver_Call(t *testing.T) {
	toAddr := "0x1234567890123456789012345678901234567890"

	t.Run("success — args and result", func(t *testing.T) {
		mock := &mockGraphQLAPI{
			callResult: &jsonrpc.GraphQLCallResult{
				Data:    hexutil.Bytes{0xde, 0xad},
				GasUsed: 21000,
				Status:  1,
			},
		}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		obj := &model.Block{Number: 5}
		got, err := r.Call(context.Background(), obj, model.CallData{To: &toAddr})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		require.Equal(t, rpc.BlockNumberOrHashWithNumber(5), mock.callBlock)
		if mock.callArgs.To == nil || *mock.callArgs.To != common.HexToAddress(toAddr) {
			t.Errorf("To address not set: %v", mock.callArgs.To)
		}
		if got.GasUsed != 21000 {
			t.Errorf("GasUsed: want 21000, got %d", got.GasUsed)
		}
		if got.Status != 1 {
			t.Errorf("Status: want 1, got %d", got.Status)
		}
		if got.Data != hexutil.Encode([]byte{0xde, 0xad}) {
			t.Errorf("Data: unexpected value %q", got.Data)
		}
	})

	t.Run("revert — status 0 and gas used", func(t *testing.T) {
		mock := &mockGraphQLAPI{
			callResult: &jsonrpc.GraphQLCallResult{
				Data:    hexutil.Bytes{0x08, 0xc3, 0x79, 0xa0},
				GasUsed: 15000,
				Status:  0,
			},
		}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		got, err := r.Call(context.Background(), &model.Block{Number: 1}, model.CallData{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.Status != 0 {
			t.Errorf("Status: want 0, got %d", got.Status)
		}
		if got.GasUsed != 15000 {
			t.Errorf("GasUsed: want 15000, got %d", got.GasUsed)
		}
	})

	t.Run("error from Call propagates", func(t *testing.T) {
		mock := &mockGraphQLAPI{callErr: errors.New("execution error")}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		_, err := r.Call(context.Background(), &model.Block{Number: 1}, model.CallData{})
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("invalid to address returns error", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		bad := "not-an-address"
		_, err := r.Call(context.Background(), &model.Block{Number: 1}, model.CallData{To: &bad})
		if err == nil {
			t.Fatal("expected error for invalid to address, got nil")
		}
	})
}

func TestQueryResolver_Logs(t *testing.T) {
	t.Run("fromBlock and toBlock set correctly", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &queryResolver{&Resolver{GraphQLAPI: mock}}
		from := uint64(100)
		to := uint64(200)
		_, err := r.Logs(context.Background(), model.FilterCriteria{FromBlock: &from, ToBlock: &to})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if mock.getLogsCrit.FromBlock == nil || mock.getLogsCrit.FromBlock.Uint64() != 100 {
			t.Errorf("FromBlock: want 100, got %v", mock.getLogsCrit.FromBlock)
		}
		if mock.getLogsCrit.ToBlock == nil || mock.getLogsCrit.ToBlock.Uint64() != 200 {
			t.Errorf("ToBlock: want 200, got %v", mock.getLogsCrit.ToBlock)
		}
	})

	t.Run("nil fromBlock and toBlock not set", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &queryResolver{&Resolver{GraphQLAPI: mock}}
		_, err := r.Logs(context.Background(), model.FilterCriteria{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if mock.getLogsCrit.FromBlock != nil || mock.getLogsCrit.ToBlock != nil {
			t.Error("expected nil FromBlock and ToBlock when not provided")
		}
	})

	t.Run("error from GetLogs propagates", func(t *testing.T) {
		mock := &mockGraphQLAPI{getLogsErr: errors.New("storage error")}
		r := &queryResolver{&Resolver{GraphQLAPI: mock}}
		_, err := r.Logs(context.Background(), model.FilterCriteria{})
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("invalid address returns error", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &queryResolver{&Resolver{GraphQLAPI: mock}}
		_, err := r.Logs(context.Background(), model.FilterCriteria{Addresses: []string{"bad"}})
		if err == nil {
			t.Fatal("expected error for invalid address, got nil")
		}
	})
}

func TestMutationResolver_SendRawTransaction(t *testing.T) {
	validHex := "0x" + strings.Repeat("ab", 20)
	wantHash := common.HexToHash("0x" + strings.Repeat("cc", 32))

	t.Run("success — decodes hex and returns hash", func(t *testing.T) {
		mock := &mockGraphQLAPI{sendRawResult: wantHash}
		r := &mutationResolver{&Resolver{GraphQLAPI: mock}}
		got, err := r.SendRawTransaction(context.Background(), validHex)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != wantHash.Hex() {
			t.Errorf("hash: want %q, got %q", wantHash.Hex(), got)
		}
		wantBytes, _ := hexutil.Decode(validHex)
		if string(mock.sendRawTx) != string(wantBytes) {
			t.Errorf("decoded bytes not forwarded correctly")
		}
	})

	t.Run("invalid hex returns error", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &mutationResolver{&Resolver{GraphQLAPI: mock}}
		_, err := r.SendRawTransaction(context.Background(), "not-hex")
		if err == nil {
			t.Fatal("expected error for invalid hex, got nil")
		}
	})

	t.Run("error from SendRawTransaction propagates", func(t *testing.T) {
		mock := &mockGraphQLAPI{sendRawErr: errors.New("nonce too low")}
		r := &mutationResolver{&Resolver{GraphQLAPI: mock}}
		_, err := r.SendRawTransaction(context.Background(), validHex)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestBlockResolver_EstimateGas(t *testing.T) {
	toAddr := "0x1234567890123456789012345678901234567890"

	t.Run("success — block number and args forwarded", func(t *testing.T) {
		mock := &mockGraphQLAPI{estimateGasResult: 42000}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		got, err := r.EstimateGas(context.Background(), &model.Block{Number: 7}, model.CallData{To: &toAddr})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != 42000 {
			t.Errorf("gas: want 42000, got %d", got)
		}
		require.Equal(t, rpc.BlockNumberOrHashWithNumber(7), mock.estimateGasBlock)
		if mock.estimateGasArgs.To == nil || *mock.estimateGasArgs.To != common.HexToAddress(toAddr) {
			t.Errorf("To address not forwarded: %v", mock.estimateGasArgs.To)
		}
	})

	t.Run("error from EstimateGas propagates", func(t *testing.T) {
		mock := &mockGraphQLAPI{estimateGasErr: errors.New("out of gas")}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		_, err := r.EstimateGas(context.Background(), &model.Block{Number: 1}, model.CallData{})
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("invalid calldata returns error before API call", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		bad := "not-an-address"
		_, err := r.EstimateGas(context.Background(), &model.Block{Number: 1}, model.CallData{To: &bad})
		if err == nil {
			t.Fatal("expected error for invalid to address, got nil")
		}
		require.Zero(t, mock.estimateGasBlock, "API should not be called when calldata is invalid")
	})
}

func TestQueryResolver_GasPrice(t *testing.T) {
	t.Run("success — returns price string", func(t *testing.T) {
		mock := &mockGraphQLAPI{gasPriceResult: "0x3b9aca00"}
		r := &queryResolver{&Resolver{GraphQLAPI: mock}}
		got, err := r.GasPrice(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "0x3b9aca00" {
			t.Errorf("gasPrice: want %q, got %q", "0x3b9aca00", got)
		}
	})

	t.Run("error from GasPrice propagates", func(t *testing.T) {
		mock := &mockGraphQLAPI{gasPriceErr: errors.New("node not ready")}
		r := &queryResolver{&Resolver{GraphQLAPI: mock}}
		_, err := r.GasPrice(context.Background())
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestQueryResolver_MaxPriorityFeePerGas(t *testing.T) {
	r := &queryResolver{&Resolver{GraphQLAPI: &mockGraphQLAPI{maxPriorityFeeResult: "0x3b9aca00"}}}
	got, err := r.MaxPriorityFeePerGas(context.Background())
	require.NoError(t, err)
	require.Equal(t, "0x3b9aca00", got)

	r = &queryResolver{&Resolver{GraphQLAPI: &mockGraphQLAPI{maxPriorityFeeErr: errors.New("node not ready")}}}
	_, err = r.MaxPriorityFeePerGas(context.Background())
	require.Error(t, err)
}

func TestAccountResolver_Storage(t *testing.T) {
	validAddr := "0x1234567890123456789012345678901234567890"
	validSlot := "0x" + strings.Repeat("ab", 32)

	t.Run("success", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &accountResolver{&Resolver{GraphQLAPI: mock}}
		_, err := r.Storage(context.Background(), &model.Account{Address: validAddr}, validSlot)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	invalidAddrs := []struct {
		name string
		addr string
	}{
		{"empty", ""},
		{"not hex", "not-an-address"},
		{"too short", "0x1234"},
	}
	for _, tt := range invalidAddrs {
		t.Run("invalid address — "+tt.name, func(t *testing.T) {
			r := &accountResolver{&Resolver{}}
			_, err := r.Storage(context.Background(), &model.Account{Address: tt.addr}, validSlot)
			if err == nil {
				t.Fatalf("address %q: expected error, got nil", tt.addr)
			}
		})
	}

	invalidSlots := []struct {
		name string
		slot string
	}{
		{"no 0x prefix", strings.Repeat("ab", 32)},
		{"too short", "0xabcd"},
		{"too long", "0x" + strings.Repeat("ab", 33)},
		{"decimal string", "12345"},
	}
	for _, tt := range invalidSlots {
		t.Run("invalid slot — "+tt.name, func(t *testing.T) {
			r := &accountResolver{&Resolver{}}
			_, err := r.Storage(context.Background(), &model.Account{Address: validAddr}, tt.slot)
			if err == nil {
				t.Fatalf("slot %q: expected error, got nil", tt.slot)
			}
		})
	}
}

func TestQueryResolver_Transaction_InvalidHash(t *testing.T) {
	r := &queryResolver{&Resolver{}} // GraphQLAPI is nil; error fires before it is called

	tests := []struct {
		name string
		hash string
	}{
		{"empty", ""},
		{"no 0x prefix", "abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890"},
		{"invalid hex chars", "0xGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGG"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := r.Transaction(context.Background(), tt.hash)
			if err == nil {
				t.Errorf("hash %q: expected error, got nil", tt.hash)
			}
		})
	}
}

func TestQueryResolver_TransactionPoolError(t *testing.T) {
	mock := &mockGraphQLAPI{pendingErr: errors.New("pool error")}
	r := &queryResolver{&Resolver{GraphQLAPI: mock}}
	_, err := r.Transaction(t.Context(), common.Hash{0x01}.Hex())
	require.ErrorIs(t, err, mock.pendingErr)
}

// requesting is the context of a resolver whose query selects field.
func requesting(t *testing.T, field string) context.Context {
	ctx := graphql.WithOperationContext(t.Context(), &graphql.OperationContext{})
	return graphql.WithFieldContext(ctx, &graphql.FieldContext{Field: graphql.CollectedField{
		Selections: ast.SelectionSet{&ast.Field{Name: field, Alias: field}},
	}})
}

func TestQueryResolver_Pending(t *testing.T) {
	t.Run("empty pool — zero count and empty slice", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &queryResolver{&Resolver{GraphQLAPI: mock}}
		got, err := r.Pending(requesting(t, "transactions"))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got == nil {
			t.Fatal("expected non-nil Pending")
		}
		if got.TransactionCount != 0 {
			t.Errorf("TransactionCount: want 0, got %d", got.TransactionCount)
		}
		if len(got.Transactions) != 0 {
			t.Errorf("Transactions: want empty, got %d", len(got.Transactions))
		}
	})

	t.Run("one pending tx — count and nonce/gas populated", func(t *testing.T) {
		tx := &types.LegacyTx{CommonTx: types.CommonTx{Nonce: 50, GasLimit: 1048575, V: *uint256.NewInt(27), R: *uint256.NewInt(0x0a), S: *uint256.NewInt(0x0b)}}
		mock := &mockGraphQLAPI{pendingTxns: []types.Transaction{tx}}
		r := &queryResolver{&Resolver{GraphQLAPI: mock}}
		got, err := r.Pending(requesting(t, "transactions"))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.TransactionCount != 1 {
			t.Errorf("TransactionCount: want 1, got %d", got.TransactionCount)
		}
		if len(got.Transactions) != 1 {
			t.Fatalf("Transactions: want 1 entry, got %d", len(got.Transactions))
		}
		if got.Transactions[0].Nonce != "0x32" {
			t.Errorf("Nonce: want 0x32, got %q", got.Transactions[0].Nonce)
		}
		if got.Transactions[0].Gas != 1048575 {
			t.Errorf("Gas: want 1048575, got %d", got.Transactions[0].Gas)
		}
		if tx := got.Transactions[0]; tx.V != "0x1b" || tx.R != "0xa" || tx.S != "0xb" {
			t.Errorf("signature: want 0x1b 0xa 0xb, got %q %q %q", tx.V, tx.R, tx.S)
		}
	})

	t.Run("only the count requested — transactions are not built", func(t *testing.T) {
		mock := &mockGraphQLAPI{pendingTxns: []types.Transaction{&types.LegacyTx{}}}
		r := &queryResolver{&Resolver{GraphQLAPI: mock}}
		got, err := r.Pending(requesting(t, "transactionCount"))
		require.NoError(t, err)
		require.Equal(t, uint64(1), got.TransactionCount)
		require.Nil(t, got.Transactions)
	})

	t.Run("error from GetPendingTransactions propagates", func(t *testing.T) {
		mock := &mockGraphQLAPI{pendingErr: errors.New("pool unavailable")}
		r := &queryResolver{&Resolver{GraphQLAPI: mock}}
		_, err := r.Pending(requesting(t, "transactions"))
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestQueryResolver_PendingTransactionFields(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := strings.ToLower(crypto.PubkeyToAddress(key.PublicKey).Hex())
	to := common.HexToAddress("0xAbCdEf0123456789aBcDeF0123456789AbCdEf04")
	signer := *types.LatestSignerForChainID(uint256.NewInt(1337))
	sign := func(txn types.Transaction, signer types.Signer) types.Transaction {
		signed, err := types.SignTx(txn, signer, key)
		require.NoError(t, err)
		return signed
	}
	blobTxn := sign(&types.BlobTx{
		DynamicFeeTransaction: types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: 3, GasLimit: 21000, To: &to, Value: *uint256.NewInt(5), Data: []byte{0xde, 0xad}},
			ChainID:  *uint256.NewInt(1337), TipCap: *uint256.NewInt(2), FeeCap: *uint256.NewInt(100),
			AccessList: types.AccessList{{Address: to, StorageKeys: []common.Hash{{0x0a}}}},
		},
		MaxFeePerBlobGas:    *uint256.NewInt(9),
		BlobVersionedHashes: []common.Hash{{0x01}},
	}, signer).(*types.BlobTx)
	v, r, s := blobTxn.RawSignatureValues()
	var rawBlobTxn bytes.Buffer // without the sidecar
	require.NoError(t, blobTxn.MarshalBinary(&rawBlobTxn))
	pooledBlobTxn := blobTxn.WithSidecar(&types.BlobTxWrapper{WrapperVersion: 1})
	creation := sign(&types.LegacyTx{CommonTx: types.CommonTx{GasLimit: 53000}, GasPrice: *uint256.NewInt(60)}, *types.MakeFrontierSigner())
	setCode := sign(&types.SetCodeTransaction{
		DynamicFeeTransaction: types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{GasLimit: 60000, To: &to},
			ChainID:  *uint256.NewInt(1337), TipCap: *uint256.NewInt(2), FeeCap: *uint256.NewInt(100),
		},
		Authorizations: []types.Authorization{{ChainID: *uint256.NewInt(1337), Address: to}},
	}, signer)

	post := func(txn types.Transaction, query string) (string, *mockGraphQLAPI) {
		mock := &mockGraphQLAPI{accountBalance: "0x1", accountCode: "0x", pendingTxns: []types.Transaction{txn}}
		srv := handler.New(NewExecutableSchema(Config{Resolvers: &Resolver{GraphQLAPI: mock}}))
		srv.AddTransport(transport.POST{})
		body, err := json.Marshal(map[string]string{"query": query})
		require.NoError(t, err)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec.Body.String(), mock
	}
	want := func(txn string) string { return `{"data":{"pending":{"transactions":[` + txn + `]}}}` }
	// query also looks the transaction up by hash: both queries must give the same fields.
	query := func(txn types.Transaction, fields string) (string, *mockGraphQLAPI) {
		pending, mock := post(txn, "{pending{transactions{"+fields+"}}}")
		byHash, byHashMock := post(txn, `{transaction(hash:"`+txn.Hash().Hex()+`"){`+fields+`}}`)
		byHash = strings.TrimSuffix(strings.TrimPrefix(byHash, `{"data":{"transaction":`), `}}`)
		require.JSONEq(t, pending, want(byHash))
		require.Equal(t, mock.accountInfoBlock, byHashMock.accountInfoBlock)
		return pending, mock
	}

	got, _ := query(pooledBlobTxn, `hash nonce gas type value gasPrice maxFeePerGas maxPriorityFeePerGas maxFeePerBlobGas inputData v r s raw rawReceipt accessList{address storageKeys}`)
	require.JSONEq(t, want(`{"hash":"`+blobTxn.Hash().Hex()+`","nonce":"0x3","gas":"0x5208","type":"0x3","value":"0x5",
		"gasPrice":"0x64","maxFeePerGas":"0x64","maxPriorityFeePerGas":"0x2","maxFeePerBlobGas":"0x9","inputData":"0xdead",
		"v":"`+v.Hex()+`","r":"`+r.Hex()+`","s":"`+s.Hex()+`","raw":"`+hexutil.Encode(rawBlobTxn.Bytes())+`","rawReceipt":"0x",
		"accessList":[{"address":"0xabcdef0123456789abcdef0123456789abcdef04","storageKeys":["`+common.Hash{0x0a}.Hex()+`"]}]}`), got)

	got, mock := query(pooledBlobTxn, `from{address balance}`)
	require.JSONEq(t, want(`{"from":{"address":"`+sender+`","balance":"0x1"}}`), got)
	require.Equal(t, rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber), mock.accountInfoBlock)

	got, mock = query(pooledBlobTxn, `to{address balance}`)
	require.JSONEq(t, want(`{"to":{"address":"0xabcdef0123456789abcdef0123456789abcdef04","balance":"0x1"}}`), got)
	require.Equal(t, rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber), mock.accountInfoBlock)

	_, mock = query(pooledBlobTxn, `from(block:7){balance}`)
	require.Equal(t, rpc.BlockNumberOrHashWithNumber(7), mock.accountInfoBlock)

	got, _ = query(creation, `from{address} to{address} value gasPrice maxFeePerGas maxPriorityFeePerGas inputData accessList{address}
		block{number} index status gasUsed cumulativeGasUsed effectiveGasPrice createdContract{address} logs{index}`)
	require.JSONEq(t, want(`{"from":{"address":"`+sender+`"},"to":null,"value":"0x0","gasPrice":"0x3c","maxFeePerGas":null,
		"maxPriorityFeePerGas":null,"inputData":"0x","accessList":null,"block":null,"index":null,"status":null,"gasUsed":null,
		"cumulativeGasUsed":null,"effectiveGasPrice":null,"createdContract":null,"logs":null}`), got)

	got, _ = query(setCode, `type gasPrice maxFeePerGas maxPriorityFeePerGas effectiveTip from{address} accessList{address}`)
	require.JSONEq(t, want(`{"type":"0x4","gasPrice":"0x64","maxFeePerGas":"0x64","maxPriorityFeePerGas":"0x2","effectiveTip":null,
		"from":{"address":"`+sender+`"},"accessList":[]}`), got)

	frame := &types.FrameTransaction{ChainID: *uint256.NewInt(1337), SenderAddress: common.Address{0x02}, Frames: []types.Frame{{}}}
	frame.SetSender(accounts.InternAddress(frame.SenderAddress))
	got, _ = query(frame, `type accessList{address}`)
	require.JSONEq(t, want(`{"type":"0x6","accessList":null}`), got)
}

func TestPendingResolver_Account_InvalidAddress(t *testing.T) {
	r := &pendingResolver{&Resolver{}}
	_, err := r.Account(context.Background(), &model.Pending{}, "not-an-address")
	if err == nil {
		t.Fatal("expected error for invalid address, got nil")
	}
}

func TestPendingResolver_Call_ForwardsPendingBlockNumber(t *testing.T) {
	mock := &mockGraphQLAPI{callResult: &jsonrpc.GraphQLCallResult{Status: 1}}
	r := &pendingResolver{&Resolver{GraphQLAPI: mock}}
	_, err := r.Call(context.Background(), &model.Pending{}, model.CallData{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	require.Equal(t, rpc.BlockNumberOrHashWithNumber(rpc.PendingBlockNumber), mock.callBlock)
}

func TestPendingResolver_EstimateGas_ForwardsPendingBlockNumber(t *testing.T) {
	mock := &mockGraphQLAPI{estimateGasResult: 21000}
	r := &pendingResolver{&Resolver{GraphQLAPI: mock}}
	got, err := r.EstimateGas(context.Background(), &model.Pending{}, model.CallData{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != 21000 {
		t.Errorf("gas: want 21000, got %d", got)
	}
	require.Equal(t, rpc.BlockNumberOrHashWithNumber(rpc.PendingBlockNumber), mock.estimateGasBlock)
}

func TestBlockResolver_Miner(t *testing.T) {
	minerAddr := "0x1234567890123456789012345678901234567890"
	obj := &model.Block{Number: 10, Miner: &model.Account{Address: minerAddr, BlockNum: 10}}

	t.Run("populates account state at the block", func(t *testing.T) {
		mock := &mockGraphQLAPI{accountBalance: "0x64", accountNonce: 7, accountCode: "0xabcd"}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		got, err := r.Miner(requesting(t, "balance"), obj, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.Balance != "0x64" || got.TransactionCount != 7 || got.Code != "0xabcd" {
			t.Errorf("miner account not populated: %+v", got)
		}
		require.Equal(t, rpc.BlockNumberOrHashWithNumber(10), mock.accountInfoBlock)
		if mock.accountInfoAddr != common.HexToAddress(minerAddr) {
			t.Errorf("wrong address queried: %s", mock.accountInfoAddr)
		}
	})

	t.Run("honors the block argument", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		override := uint64(5)
		if _, err := r.Miner(requesting(t, "balance"), obj, &override); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		require.Equal(t, rpc.BlockNumberOrHashWithNumber(5), mock.accountInfoBlock)
	})

	t.Run("nil miner returns an error without a state read", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		got, err := r.Miner(context.Background(), &model.Block{Number: 10}, nil)
		if err == nil || got != nil {
			t.Fatalf("expected (nil, error), got (%v, %v)", got, err)
		}
	})

	t.Run("miner stub with empty address returns an error without a state read", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		obj := &model.Block{Number: 10, Miner: &model.Account{BlockNum: 10}}
		got, err := r.Miner(requesting(t, "balance"), obj, nil)
		if err == nil || got != nil {
			t.Fatalf("expected (nil, error), got (%v, %v)", got, err)
		}
	})

	t.Run("GetAccountInfo error propagates", func(t *testing.T) {
		mock := &mockGraphQLAPI{accountInfoErr: errors.New("state pruned")}
		r := &blockResolver{&Resolver{GraphQLAPI: mock}}
		if _, err := r.Miner(requesting(t, "balance"), obj, nil); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestTransactionResolver_CreatedContract(t *testing.T) {
	contractAddr := "0x1234567890123456789012345678901234567890"

	t.Run("populates contract account at the tx block", func(t *testing.T) {
		mock := &mockGraphQLAPI{accountBalance: "0x1", accountNonce: 1, accountCode: "0xdead"}
		r := &transactionResolver{&Resolver{GraphQLAPI: mock}}
		obj := &model.Transaction{
			Block:           &model.Block{Number: 42},
			CreatedContract: &model.Account{Address: contractAddr, BlockNum: 42},
		}
		got, err := r.CreatedContract(requesting(t, "balance"), obj, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.Balance != "0x1" || got.TransactionCount != 1 || got.Code != "0xdead" {
			t.Errorf("createdContract account not populated: %+v", got)
		}
		require.Equal(t, rpc.BlockNumberOrHashWithNumber(42), mock.accountInfoBlock)
	})

	t.Run("nil for non-contract-creating tx", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &transactionResolver{&Resolver{GraphQLAPI: mock}}
		obj := &model.Transaction{Block: &model.Block{Number: 42}}
		got, err := r.CreatedContract(requesting(t, "balance"), obj, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != nil {
			t.Errorf("expected nil createdContract, got %+v", got)
		}
	})

	t.Run("honors the block argument", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &transactionResolver{&Resolver{GraphQLAPI: mock}}
		obj := &model.Transaction{
			Block:           &model.Block{Number: 42},
			CreatedContract: &model.Account{Address: contractAddr, BlockNum: 42},
		}
		override := uint64(7)
		if _, err := r.CreatedContract(requesting(t, "balance"), obj, &override); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		require.Equal(t, rpc.BlockNumberOrHashWithNumber(7), mock.accountInfoBlock)
	})
}

func TestLogResolver_Account(t *testing.T) {
	logAddr := "0x1234567890123456789012345678901234567890"
	obj := &model.Log{Account: &model.Account{Address: logAddr, BlockNum: 10}}

	t.Run("populates emitting account at the log's block", func(t *testing.T) {
		mock := &mockGraphQLAPI{accountBalance: "0x2", accountNonce: 3, accountCode: "0xbeef"}
		r := &logResolver{&Resolver{GraphQLAPI: mock}}
		got, err := r.Account(requesting(t, "balance"), obj, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.Balance != "0x2" || got.TransactionCount != 3 || got.Code != "0xbeef" {
			t.Errorf("log account not populated: %+v", got)
		}
		require.Equal(t, rpc.BlockNumberOrHashWithNumber(10), mock.accountInfoBlock)
	})

	t.Run("honors the block argument", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &logResolver{&Resolver{GraphQLAPI: mock}}
		override := uint64(99)
		if _, err := r.Account(requesting(t, "balance"), obj, &override); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		require.Equal(t, rpc.BlockNumberOrHashWithNumber(99), mock.accountInfoBlock)
	})

	t.Run("nil account returns an error", func(t *testing.T) {
		mock := &mockGraphQLAPI{}
		r := &logResolver{&Resolver{GraphQLAPI: mock}}
		got, err := r.Account(context.Background(), &model.Log{}, nil)
		if err == nil || got != nil {
			t.Fatalf("expected (nil, error), got (%v, %v)", got, err)
		}
	})
}

// Transactions are built only when the query selects them, so every path that reaches them must still return them.
func TestQueryResolver_BlockTransactionsBySelection(t *testing.T) {
	t.Parallel()

	to := common.HexToAddress("0xAbCdEf0123456789aBcDeF0123456789AbCdEf04")
	header := &types.Header{Number: *uint256.NewInt(7), BaseFee: uint256.NewInt(50)}
	txn := &types.LegacyTx{CommonTx: types.CommonTx{Nonce: 1, GasLimit: 21000, To: &to, Value: *uint256.NewInt(5)}, GasPrice: *uint256.NewInt(60)}
	block := types.NewBlockFromStorage(header.Hash(), header, []types.Transaction{txn}, nil, nil, nil)
	receipt := &types.Receipt{Status: types.ReceiptStatusSuccessful, TxHash: txn.Hash(), GasUsed: 21000, BlockNumber: uint256.NewInt(7)}
	mock := &mockGraphQLAPI{
		blockDetails: map[string]any{
			"block":    &jsonrpc.GraphQLBlock{RPCBlock: ethapi.RPCMarshalBlock(block, false, false)},
			"receipts": []*jsonrpc.GraphQLReceipt{jsonrpc.NewGraphQLReceipt(receipt, txn, chain.TestChainOsakaConfig, header)},
		},
		txBlockNum: 7,
		txFound:    true,
	}
	srv := handler.New(NewExecutableSchema(Config{Resolvers: &Resolver{GraphQLAPI: mock}}))
	srv.AddTransport(transport.POST{})

	query := func(q string) string {
		body, err := json.Marshal(map[string]string{"query": q})
		require.NoError(t, err)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec.Body.String()
	}

	require.JSONEq(t, `{"data":{"block":{"number":"0x7"}}}`, query(`{block(number:7){number}}`))
	require.Equal(t, ptr(false), mock.withTxs, "a number-only query must not ask for the transactions")
	hash := txn.Hash().Hex()
	for _, q := range []string{
		`{block(number:7){transactions{hash}}}`,
		`{block(number:7){transactionAt(index:0){hash}}}`,
		`{block(number:7){...F}} fragment F on Block{transactions{hash}}`,
		`{blocks(from:7,to:7){transactions{hash}}}`,
		`{transaction(hash:"` + hash + `"){hash}}`,
	} {
		require.Contains(t, query(q), hash, q)
		require.Equal(t, ptr(true), mock.withTxs, q)
	}
}

// State is read at the hash of the loaded block, unless the query names another block.
func TestStateIsReadAtTheLoadedBlock(t *testing.T) {
	t.Parallel()

	addr := common.HexToAddress("0xabcdef0123456789abcdef0123456789abcdef04")
	header := &types.Header{Number: *uint256.NewInt(7), BaseFee: uint256.NewInt(50)}
	txn := &types.LegacyTx{CommonTx: types.CommonTx{GasLimit: 21000, To: &addr}, GasPrice: *uint256.NewInt(60)}
	txn.SetSender(accounts.InternAddress(addr))
	ommer := &types.Header{Number: *uint256.NewInt(6)}
	block := types.NewBlockFromStorage(header.Hash(), header, []types.Transaction{txn}, []*types.Header{ommer}, nil, nil)
	hash, ommerHash := block.Hash(), ommer.Hash()
	logs := types.Logs{{Address: addr, BlockNumber: 7, BlockHash: hash, TxHash: txn.Hash()}}
	receipt := &types.Receipt{TxHash: txn.Hash(), BlockNumber: uint256.NewInt(7), ContractAddress: addr, Logs: logs}
	query := func(t *testing.T, q string) *mockGraphQLAPI {
		mock := &mockGraphQLAPI{
			accountBalance: "0x1",
			callResult:     &jsonrpc.GraphQLCallResult{},
			getLogsResult:  logs,
			blockDetails: map[string]any{
				"block":    &jsonrpc.GraphQLBlock{RPCBlock: ethapi.RPCMarshalBlock(block, false, false)},
				"ommers":   []*jsonrpc.GraphQLBlock{jsonrpc.NewGraphQLOmmer(ommer)},
				"receipts": []*jsonrpc.GraphQLReceipt{jsonrpc.NewGraphQLReceipt(receipt, txn, chain.TestChainOsakaConfig, header)},
			},
		}
		require.NotContains(t, queryBlocks(t, mock, q), "errors")
		return mock
	}
	storage := `{storage(slot:"` + common.Hash{}.Hex() + `")}`

	for name, path := range map[string]string{
		"account":         `account(address:"` + addr.Hex() + `")%s`,
		"miner":           `miner%s`,
		"from":            `transactions{from%s}`,
		"to":              `transactions{to%s}`,
		"createdContract": `transactions{createdContract%s}`,
		"txnLogAccount":   `transactions{logs{account%s}}`,
		"logAccount":      `logs(filter:{}){account%s}`,
		"transactionAt":   `transactionAt(index:0){from%s}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, selector := range []string{`hash:"` + hash.Hex() + `"`, `number:7`} {
				at := func(fields string) *mockGraphQLAPI {
					return query(t, `{block(`+selector+`){`+strings.Replace(path, "%s", fields, 1)+`}}`)
				}
				require.Equal(t, rpc.BlockNumberOrHashWithHash(hash, true), at("{balance}").accountInfoBlock)
				mock := at(storage)
				require.Equal(t, rpc.BlockNumberOrHashWithHash(hash, true), mock.storageBlock)
				require.Zero(t, mock.accountInfoAddr, "storage alone must not read the account")
				require.Zero(t, at("{address}").accountInfoAddr, "the address alone must not read the state")
			}
		})
	}

	mock := query(t, `{block(hash:"`+hash.Hex()+`"){transactions{from(block:5){balance `+storage[1:]+`}}}`)
	require.Equal(t, rpc.BlockNumberOrHashWithNumber(5), mock.accountInfoBlock)
	require.Equal(t, rpc.BlockNumberOrHashWithNumber(5), mock.storageBlock)

	account := `account(address:"` + addr.Hex() + `")`
	for _, ommerAccount := range []string{account, "miner"} {
		require.Equal(t, rpc.BlockNumberOrHashWithHash(ommerHash, true), query(t, `{block(number:7){ommers{`+ommerAccount+`{balance}}}}`).accountInfoBlock)
	}
	require.Equal(t, rpc.BlockNumberOrHashWithNumber(rpc.PendingBlockNumber), query(t, `{pending{`+account+`{balance}}}`).accountInfoBlock)
	require.Zero(t, query(t, `{pending{`+account+`{address}}}`).accountInfoAddr)

	mock = query(t, `{block(number:7){call(data:{}){status} estimateGas(data:{})}}`)
	require.Equal(t, rpc.BlockNumberOrHashWithHash(hash, true), mock.callBlock)
	require.Equal(t, rpc.BlockNumberOrHashWithHash(hash, true), mock.estimateGasBlock)
}

type countingBlocksAPI struct {
	mockGraphQLAPI
	readLimit   int
	calls       int
	latestCalls int
}

func (m *countingBlocksAPI) GetLatestBlockNumber(context.Context) (uint64, error) {
	m.latestCalls++
	return math.MaxInt64, nil
}

func (m *countingBlocksAPI) GetBlockDetails(_ context.Context, number rpc.BlockNumber, _ *bool) (map[string]any, error) {
	m.calls++
	if number < 0 || m.calls > m.readLimit {
		return nil, nil
	}
	header := &types.Header{Number: *uint256.NewInt(uint64(number))}
	block := types.NewBlockFromStorage(header.Hash(), header, nil, nil, nil, nil)
	return map[string]any{"block": &jsonrpc.GraphQLBlock{RPCBlock: ethapi.RPCMarshalBlock(block, false, false)}}, nil
}

func queryBlocks(t *testing.T, api jsonrpc.GraphQLAPI, query string) string {
	t.Helper()
	srv := handler.New(NewExecutableSchema(Config{Resolvers: &Resolver{GraphQLAPI: api}}))
	srv.AddTransport(transport.POST{})
	body, err := json.Marshal(map[string]string{"query": query})
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec.Body.String()
}

func TestQueryResolver_Block_Bounds(t *testing.T) {
	for _, number := range []string{"0x8000000000000000", "9223372036854775808", "0xfffffffffffffffe", "0xffffffffffffffff"} {
		mock := &countingBlocksAPI{}
		body := queryBlocks(t, mock, `{block(number:"`+number+`"){number}}`)
		require.Zero(t, mock.calls, number)
		require.Contains(t, body, "invalid block number", number)
	}
	for _, number := range []string{"0x7fffffffffffffff", "9223372036854775807"} {
		mock := &countingBlocksAPI{readLimit: 1}
		body := queryBlocks(t, mock, `{block(number:"`+number+`"){number}}`)
		require.JSONEq(t, `{"data":{"block":{"number":"0x7fffffffffffffff"}}}`, body)
	}
}

func TestBlockResolver_MinerRejectsInvalidOverride(t *testing.T) {
	mock := &countingBlocksAPI{readLimit: 1}
	body := queryBlocks(t, mock, `{block(number:7){miner(block:"0xffffffffffffffff"){balance}}}`)
	require.Contains(t, body, "invalid block number")
	require.Zero(t, mock.accountInfoBlock)
}

func TestQueryResolver_Blocks_Bounds(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		args       string
		wantFirst  uint64
		wantReads  int
		wantLatest int
	}{
		{name: "full range", args: "from:1,to:25", wantFirst: 1, wantReads: 25},
		{name: "too many blocks", args: "from:1,to:26"},
		{name: "reversed", args: "from:2,to:1"},
		{name: "wide range", args: `from:0,to:"0xffffffffffffffff"`},
		{name: "latest", args: `from:"0x7ffffffffffffffd"`, wantFirst: math.MaxInt64 - 2, wantReads: 3, wantLatest: 1},
		{name: "end outside RPC range", args: `from:"0x7fffffffffffffff",to:"0x8000000000000000"`},
		{name: "start outside RPC range", args: `from:"0x8000000000000000"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := &countingBlocksAPI{readLimit: tc.wantReads}
			body := queryBlocks(t, mock, "{blocks("+tc.args+"){number}}")
			require.Equal(t, tc.wantLatest, mock.latestCalls)
			require.Equal(t, tc.wantReads, mock.calls)
			if tc.wantReads == 0 {
				require.Contains(t, body, "Invalid params")
				return
			}

			require.NotContains(t, body, "errors")
			var result struct {
				Data struct {
					Blocks []struct{ Number string }
				}
			}
			require.NoError(t, json.Unmarshal([]byte(body), &result))
			require.Len(t, result.Data.Blocks, tc.wantReads)
			for i, block := range result.Data.Blocks {
				require.Equal(t, hexutil.EncodeUint64(tc.wantFirst+uint64(i)), block.Number)
			}
		})
	}
}

type chainBlocksAPI struct {
	mockGraphQLAPI
	byNumber map[uint64]*types.Block
}

func (m *chainBlocksAPI) details(b *types.Block) map[string]any {
	if b == nil {
		return nil
	}
	return map[string]any{"block": &jsonrpc.GraphQLBlock{RPCBlock: ethapi.RPCMarshalBlock(b, false, false)}, "receipts": []*jsonrpc.GraphQLReceipt{}}
}

func (m *chainBlocksAPI) GetBlockDetails(_ context.Context, number rpc.BlockNumber, _ *bool) (map[string]any, error) {
	return m.details(m.byNumber[uint64(number)]), nil
}

func (m *chainBlocksAPI) GetBlockDetailsByHash(_ context.Context, hash common.Hash, _ *bool) (map[string]any, error) {
	for _, b := range m.byNumber {
		if b.Hash() == hash {
			return m.details(b), nil
		}
	}
	return nil, nil
}

func TestBlockResolver_ParentIsTheParentBlock(t *testing.T) {
	t.Parallel()

	genesis := types.NewBlockFromStorage(common.Hash{}, &types.Header{GasLimit: 5000}, nil, nil, nil, nil)
	genesisHash := genesis.Header().Hash()
	genesis = types.NewBlockFromStorage(genesisHash, genesis.Header(), nil, nil, nil, nil)
	childHeader := &types.Header{Number: *uint256.NewInt(1), ParentHash: genesisHash, GasLimit: 6000}
	child := types.NewBlockFromStorage(childHeader.Hash(), childHeader, nil, nil, nil, nil)
	mock := &chainBlocksAPI{byNumber: map[uint64]*types.Block{0: genesis, 1: child}}

	srv := handler.New(NewExecutableSchema(Config{Resolvers: &Resolver{GraphQLAPI: mock}}))
	srv.AddTransport(transport.POST{})
	query := func(q string) string {
		body, err := json.Marshal(map[string]string{"query": q})
		require.NoError(t, err)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec.Body.String()
	}

	require.JSONEq(t,
		`{"data":{"block":{"parent":{"number":"0x0","hash":"`+genesisHash.Hex()+`","gasLimit":"0x1388"}}}}`,
		query(`{block(number:1){parent{number hash gasLimit}}}`))
	require.JSONEq(t, `{"data":{"block":{"parent":null}}}`, query(`{block(number:0){parent{hash}}}`))
}

func TestLogResolver_TransactionIsTheEmittingTransaction(t *testing.T) {
	t.Parallel()

	to := common.HexToAddress("0xAbCdEf0123456789aBcDeF0123456789AbCdEf04")
	emitter := common.HexToAddress("0x00000000000000000000000000000000000000e1")
	header := &types.Header{Number: *uint256.NewInt(7), BaseFee: uint256.NewInt(50)}
	txn := &types.LegacyTx{CommonTx: types.CommonTx{Nonce: 1, GasLimit: 50000, To: &to, Value: *uint256.NewInt(5)}, GasPrice: *uint256.NewInt(60)}
	block := types.NewBlockFromStorage(header.Hash(), header, []types.Transaction{txn}, nil, nil, nil)
	log := &types.Log{Address: emitter, BlockNumber: 7, BlockHash: block.Hash(), TxHash: txn.Hash()}
	receipt := &types.Receipt{Status: types.ReceiptStatusSuccessful, TxHash: txn.Hash(), GasUsed: 30000, CumulativeGasUsed: 30000, BlockNumber: uint256.NewInt(7), Logs: types.Logs{log}}
	mock := &mockGraphQLAPI{
		blockDetails: map[string]any{
			"block":    &jsonrpc.GraphQLBlock{RPCBlock: ethapi.RPCMarshalBlock(block, false, false)},
			"receipts": []*jsonrpc.GraphQLReceipt{jsonrpc.NewGraphQLReceipt(receipt, txn, chain.TestChainOsakaConfig, header)},
		},
		getLogsResult: types.Logs{log},
		txBlockNum:    7,
		txFound:       true,
	}
	srv := handler.New(NewExecutableSchema(Config{Resolvers: &Resolver{GraphQLAPI: mock}}))
	srv.AddTransport(transport.POST{})
	query := func(q string) string {
		body, err := json.Marshal(map[string]string{"query": q})
		require.NoError(t, err)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec.Body.String()
	}

	tx := `{"hash":"` + txn.Hash().Hex() + `","gasUsed":"0x7530","to":{"address":"` + strings.ToLower(to.Hex()) + `"}}`
	require.JSONEq(t,
		`{"data":{"block":{"transactions":[{"logs":[{"transaction":`+tx+`}]}]}}}`,
		query(`{block(number:7){transactions{logs{transaction{hash gasUsed to{address}}}}}}`))
	require.JSONEq(t,
		`{"data":{"logs":[{"transaction":`+tx+`}]}}`,
		query(`{logs(filter:{}){transaction{hash gasUsed to{address}}}}`))
	require.JSONEq(t,
		`{"data":{"block":{"logs":[{"transaction":`+tx+`}]}}}`,
		query(`{block(number:7){logs(filter:{}){transaction{hash gasUsed to{address}}}}}`))
}

type countingByHashAPI struct {
	*mockGraphQLAPI
	byHash atomic.Int32
}

func (m *countingByHashAPI) GetBlockDetailsByHash(ctx context.Context, hash common.Hash, withTxs *bool) (map[string]any, error) {
	m.byHash.Add(1)
	return m.mockGraphQLAPI.GetBlockDetailsByHash(ctx, hash, withTxs)
}

func TestLogResolver_TransactionLoadsEachBlockOnce(t *testing.T) {
	t.Parallel()

	to := common.HexToAddress("0xAbCdEf0123456789aBcDeF0123456789AbCdEf04")
	header := &types.Header{Number: *uint256.NewInt(7), BaseFee: uint256.NewInt(50)}
	txns := []types.Transaction{
		&types.LegacyTx{CommonTx: types.CommonTx{Nonce: 1, GasLimit: 50000, To: &to}, GasPrice: *uint256.NewInt(60)},
		&types.LegacyTx{CommonTx: types.CommonTx{Nonce: 2, GasLimit: 50000, To: &to}, GasPrice: *uint256.NewInt(60)},
	}
	block := types.NewBlockFromStorage(header.Hash(), header, txns, nil, nil, nil)
	var logs types.Logs
	var receipts []*jsonrpc.GraphQLReceipt
	for i, txn := range txns {
		txLogs := types.Logs{
			{Address: to, BlockNumber: 7, BlockHash: block.Hash(), TxHash: txn.Hash(), TxIndex: hexutil.Uint(i)},
			{Address: to, BlockNumber: 7, BlockHash: block.Hash(), TxHash: txn.Hash(), TxIndex: hexutil.Uint(i)},
		}
		logs = append(logs, txLogs...)
		gasUsed := uint64(21000 * (i + 1))
		receipt := &types.Receipt{Status: types.ReceiptStatusSuccessful, TxHash: txn.Hash(), TransactionIndex: uint(i), GasUsed: gasUsed, CumulativeGasUsed: gasUsed, BlockNumber: uint256.NewInt(7), Logs: txLogs}
		receipts = append(receipts, jsonrpc.NewGraphQLReceipt(receipt, txn, chain.TestChainOsakaConfig, header))
	}
	mock := &countingByHashAPI{mockGraphQLAPI: &mockGraphQLAPI{
		blockDetails:  map[string]any{"block": &jsonrpc.GraphQLBlock{RPCBlock: ethapi.RPCMarshalBlock(block, false, false)}, "receipts": receipts},
		getLogsResult: logs,
	}}
	srv := handler.New(NewExecutableSchema(Config{Resolvers: &Resolver{GraphQLAPI: mock}}))
	srv.AddTransport(transport.POST{})
	query := func(q string) string {
		body, err := json.Marshal(map[string]string{"query": q})
		require.NoError(t, err)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec.Body.String()
	}

	tx0 := `{"hash":"` + txns[0].Hash().Hex() + `","gasUsed":"0x5208"}`
	tx1 := `{"hash":"` + txns[1].Hash().Hex() + `","gasUsed":"0xa410"}`
	require.JSONEq(t,
		`{"data":{"logs":[{"transaction":`+tx0+`},{"transaction":`+tx0+`},{"transaction":`+tx1+`},{"transaction":`+tx1+`}]}}`,
		query(`{logs(filter:{}){transaction{hash gasUsed}}}`))
	require.EqualValues(t, 1, mock.byHash.Load())

	mock.byHash.Store(0)
	require.Contains(t, query(`{logs(filter:{}){transaction{hash}}}`), txns[1].Hash().Hex())
	require.Zero(t, mock.byHash.Load())
}
