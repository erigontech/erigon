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

package jsonrpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

type blockHashReader struct {
	dbservices.FullBlockReader
	missing uint64
	hashes  []uint64
}

func (r *blockHashReader) CanonicalHash(ctx context.Context, tx kv.Getter, number uint64) (common.Hash, bool, error) {
	r.hashes = append(r.hashes, number)
	if number != 0 && number == r.missing {
		return common.Hash{}, false, nil
	}
	return r.FullBlockReader.CanonicalHash(ctx, tx, number)
}

func blockHashChain(t *testing.T, code []byte, calls uint64) (*execmoduletester.ExecModuleTester, *blockgen.ChainPack, common.Address) {
	t.Helper()
	contract := common.HexToAddress("0xc0de")
	m := execmoduletester.New(t, execmoduletester.WithKey(testKey), execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: chain.TestChainBerlinConfig,
		Alloc: types.GenesisAlloc{
			testAddr: {Balance: big.NewInt(common.Ether)},
			contract: {Code: code, Balance: new(big.Int)},
		},
	}))
	generated, err := m.GenerateChain(3, func(i int, block *blockgen.BlockGen) {
		if i != 2 {
			return
		}
		add := func(tx types.Transaction) {
			tx, err := types.SignTx(tx, *types.LatestSigner(m.ChainConfig), testKey)
			require.NoError(t, err)
			block.AddTxWithChain(func(_ common.Hash, number uint64) (*types.Header, error) {
				return block.PrevBlock(int(number) - 1).Header(), nil
			}, nil, tx)
		}
		for nonce := range calls {
			add(types.NewTransaction(nonce, contract, new(uint256.Int), 100_000, uint256.NewInt(1), nil))
		}
		returnOneByte := []byte{byte(vm.PUSH1), 1, byte(vm.PUSH1), 0, byte(vm.RETURN)}
		initCode := slices.Concat(requireParentHash(block.PrevBlock(1).Hash()), []byte{byte(vm.PUSH5)}, returnOneByte, []byte{
			byte(vm.PUSH1), 0, byte(vm.MSTORE), byte(vm.PUSH1), 5, byte(vm.PUSH1), 27, byte(vm.PUSH1), 0, byte(vm.CREATE),
		}, returnOneByte)
		add(types.NewContractCreation(calls, new(uint256.Int), 100_000, uint256.NewInt(1), initCode))
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	return m, generated, contract
}

func requireParentHash(hash common.Hash) []byte {
	code := append([]byte{byte(vm.PUSH32)}, hash[:]...)
	return append(code, byte(vm.PUSH1), 1, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.EQ), byte(vm.PUSH1), 46, byte(vm.JUMPI),
		byte(vm.PUSH1), 0, byte(vm.DUP1), byte(vm.REVERT), byte(vm.JUMPDEST))
}

func TestBlockTraceFailsOnMissingHash(t *testing.T) {
	m, _, _ := blockHashChain(t, []byte{byte(vm.PUSH1), 1, byte(vm.BLOCKHASH), byte(vm.STOP)}, 12)
	tracer := "callTracer"
	for _, cpus := range []int{1, 16} {
		t.Run(fmt.Sprintf("%d cores", cpus), func(t *testing.T) {
			withReplayCPUs(t, cpus)
			api := newDebugApiForTest(m)
			var out bytes.Buffer
			trace := func() error {
				out.Reset()
				stream := jsonstream.New(&out)
				err := api.TraceBlockByNumber(t.Context(), 3, &tracersConfig.TraceConfig{Tracer: &tracer}, stream)
				return errors.Join(err, stream.Flush())
			}
			require.NoError(t, trace())
			require.Contains(t, out.String(), "txHash")
			api._blockReader = &missingHashReader{FullBlockReader: api._blockReader}
			require.ErrorContains(t, trace(), "canonical hash of block 1 not found")
			if cpus > 1 {
				require.NotContains(t, out.String(), "txHash")
			}
		})
	}
}

type missingHashReader struct{ dbservices.FullBlockReader }

func (r *missingHashReader) CanonicalHash(ctx context.Context, tx kv.Getter, number uint64) (common.Hash, bool, error) {
	if number == 1 {
		return common.Hash{}, false, nil
	}
	return r.FullBlockReader.CanonicalHash(ctx, tx, number)
}

func TestDebugTraceBlockHashReadsCanonicalHashOnce(t *testing.T) {
	const head = 40
	contract := common.HexToAddress("0xc0de")
	var code hexutil.Bytes
	for i, number := range []byte{1, 2, 1, head - 1, head} {
		code = append(code, byte(vm.PUSH1), number, byte(vm.BLOCKHASH), byte(vm.PUSH1), byte(32*i), byte(vm.MSTORE))
	}
	code = append(code, byte(vm.PUSH1), 160, byte(vm.PUSH1), 0, byte(vm.RETURN))

	m := execmoduletester.New(t)
	var txHash common.Hash
	generated, err := m.GenerateChain(head, func(i int, block *blockgen.BlockGen) {
		if i != head-1 {
			return
		}
		tx, err := types.SignTx(&types.LegacyTx{
			CommonTx: types.CommonTx{To: &contract, GasLimit: 100_000},
			GasPrice: *uint256.NewInt(1_000_000_000),
		}, *types.LatestSigner(m.ChainConfig), m.Key)
		require.NoError(t, err)
		block.AddTx(tx)
		txHash = tx.Hash()
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	firstHash, secondHash, parentHash := generated.Blocks[0].Hash(), generated.Blocks[1].Hash(), generated.Blocks[head-1].ParentHash()

	for _, tc := range []struct {
		name   string
		number uint64
		want   [5]common.Hash
		hashes []uint64
	}{
		{name: "lowered number", number: 2, want: [5]common.Hash{0: firstHash, 2: firstHash}, hashes: []uint64{1}},
		{name: "raised number", number: head + 10, want: [5]common.Hash{firstHash, secondHash, firstHash, parentHash}, hashes: []uint64{1, 2}},
	} {
		want := common.Bytes2Hex(bytes.Join([][]byte{tc.want[0][:], tc.want[1][:], tc.want[2][:], tc.want[3][:], tc.want[4][:]}, nil))
		config := &tracersConfig.TraceConfig{
			BlockOverrides: &ethapi.BlockOverrides{Number: newBig(tc.number)},
			StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Code: &code}},
		}
		trace := func(t *testing.T, run func(api *DebugAPIImpl, stream *jsonstream.Stream) error, result any) {
			api := newDebugApiForTest(m)
			reader := &blockHashReader{FullBlockReader: api._blockReader}
			api._blockReader = reader
			readGasTrace(t, result, func(stream *jsonstream.Stream) error { return run(api, stream) })
			hashes := slices.DeleteFunc(reader.hashes, func(number uint64) bool { return number == 0 || number == head })
			require.Equal(t, tc.hashes, hashes)
		}
		t.Run("transaction/"+tc.name, func(t *testing.T) {
			var got ethapi.ExecutionResult
			trace(t, func(api *DebugAPIImpl, stream *jsonstream.Stream) error {
				return api.TraceTransaction(t.Context(), txHash, config, stream)
			}, &got)
			require.Equal(t, want, common.Bytes2Hex(common.FromHex(got.ReturnValue)))
		})
		t.Run("missing hash/"+tc.name, func(t *testing.T) {
			api := newDebugApiForTest(m)
			api._blockReader = &blockHashReader{FullBlockReader: api._blockReader, missing: 1}
			_, err := streamedResult(func(stream *jsonstream.Stream) error {
				return api.TraceTransaction(t.Context(), txHash, config, stream)
			})
			require.EqualError(t, err, "tracing failed: canonical hash of block 1 not found")
		})
		t.Run("block/"+tc.name, func(t *testing.T) {
			var got []struct{ Result ethapi.ExecutionResult }
			trace(t, func(api *DebugAPIImpl, stream *jsonstream.Stream) error {
				return api.TraceBlockByNumber(t.Context(), rpc.BlockNumber(head), config, stream)
			}, &got)
			require.Len(t, got, 1)
			require.Equal(t, want, common.Bytes2Hex(common.FromHex(got[0].Result.ReturnValue)))
		})
	}
}

func TestTraceBlockHashUsesStateViewOnRemoteReorg(t *testing.T) {
	returnAncestorHashes := []byte{
		byte(vm.PUSH1), 2, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.DUP1), byte(vm.DUP1), byte(vm.SSTORE),
		byte(vm.PUSH1), 0, byte(vm.MSTORE),
		byte(vm.PUSH1), 1, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.PUSH1), 32, byte(vm.MSTORE),
		byte(vm.PUSH1), 64, byte(vm.PUSH1), 0, byte(vm.RETURN),
	}
	m, generated, contract := blockHashChain(t, returnAncestorHashes, 1)
	block := generated.Blocks[2]
	txHash, grandparentHash, parentHash := block.Transactions()[0].Hash(), generated.Blocks[0].Hash(), generated.Blocks[1].Hash()
	ancestorHashes := hexutil.Encode(slices.Concat(grandparentHash[:], parentHash[:]))
	replacement := generated.Copy().Headers
	replacement[0].Extra = []byte("replacement")
	for i, header := range replacement[1:] {
		header.ParentHash = replacement[i].Hash()
	}
	setCanonical := func(headers []*types.Header) {
		require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
			for _, header := range headers {
				if err := rawdb.WriteCanonicalHash(tx, header.Hash(), header.Number.Uint64()); err != nil {
					return err
				}
			}
			return nil
		}))
	}
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		for i, header := range replacement {
			if err := rawdb.WriteHeader(tx, header); err != nil {
				return err
			}
			if err := rawdb.WriteBody(tx, header.Hash(), header.Number.Uint64(), generated.Blocks[i].Body()); err != nil {
				return err
			}
		}
		return nil
	}))

	base := NewBaseApi(nil, m.StateCache, rpcdaemonBlockReader(t, m, true), m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
	debugAPI := func(db kv.TemporalRoDB) *DebugAPIImpl {
		return NewPrivateDebugAPI(base, db, nil, &rpccfg.DebugApiConfig{})
	}
	trace := func(result any, run func(stream *jsonstream.Stream) error) error {
		out, err := streamedResult(run)
		if err != nil {
			return err
		}
		return json.Unmarshal(out.([]byte), result)
	}
	traceBlock := func(run func(stream *jsonstream.Stream) error) (any, error) {
		var got []struct{ Result ethapi.ExecutionResult }
		if err := trace(&got, run); err != nil {
			return nil, err
		}
		return got[0].Result.ReturnValue, nil
	}
	for _, tc := range []struct {
		name  string
		byTxn bool
		want  any
		call  func(ctx context.Context, db kv.TemporalRoDB) (any, error)
	}{
		{name: "debug_traceTransaction", byTxn: true, want: ancestorHashes, call: func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			var got ethapi.ExecutionResult
			err := trace(&got, func(stream *jsonstream.Stream) error {
				return debugAPI(db).TraceTransaction(ctx, txHash, nil, stream)
			})
			return got.ReturnValue, err
		}},
		{name: "debug_traceBlockByNumber", want: ancestorHashes, call: func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			return traceBlock(func(stream *jsonstream.Stream) error {
				return debugAPI(db).TraceBlockByNumber(ctx, rpc.BlockNumber(block.NumberU64()), nil, stream)
			})
		}},
		{name: "ots", byTxn: true, want: ancestorHashes, call: func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			tx, err := db.BeginTemporalRo(ctx)
			if err != nil {
				return nil, err
			}
			defer tx.Rollback()
			result, err := NewOtterscanAPI(base, db, 25).runTracer(ctx, tx, txHash, nil)
			if err != nil {
				return nil, err
			}
			return hexutil.Encode(result.ReturnData), nil
		}},
	} {
		for _, reorg := range []struct {
			name          string
			headers       []*types.Header
			replacesBlock bool
		}{
			{name: "ancestors replaced", headers: replacement[:2]},
			{name: "traced block replaced", headers: replacement, replacesBlock: true},
		} {
			t.Run(tc.name+"/"+reorg.name, func(t *testing.T) {
				tx, err := m.DB.BeginTemporalRo(t.Context())
				require.NoError(t, err)
				defer tx.Rollback()
				setCanonical(reorg.headers)
				defer setCanonical(generated.Headers)
				got, err := tc.call(t.Context(), historyViewDB{TemporalRoDB: m.DB, tx: tx})
				if tc.byTxn && reorg.replacesBlock {
					require.ErrorContains(t, err, "not canonical in the state view")
					return
				}
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			})
		}
		for _, change := range []struct {
			name                                       string
			beforeRequest, returns, filesOnly, unwinds bool
		}{
			{name: "view renewed onto a reorg"},
			{name: "view renewed onto an earlier reorg", beforeRequest: true},
			{name: "view renewed onto a reorg and back", returns: true},
			{name: "view renewed onto an unwind", unwinds: true},
			{name: "history files changed in the same view", filesOnly: true},
		} {
			t.Run(tc.name+"/"+change.name, func(t *testing.T) {
				renewals := 0
				for {
					view := &renewingTx{}
					renew := func() {
						if change.filesOnly {
							view.generation++
							return
						}
						tx, err := m.DB.BeginTemporalRo(t.Context())
						require.NoError(t, err)
						t.Cleanup(tx.Rollback)
						view.TemporalTx = tx
					}
					tx, err := m.DB.BeginTemporalRo(t.Context())
					require.NoError(t, err)
					t.Cleanup(tx.Rollback)
					view.TemporalTx = tx
					if change.beforeRequest {
						setCanonical(replacement)
					}
					reads := 0
					view.beforeRead = func() {
						switch reads++; {
						case reads == renewals+1:
							switch {
							case change.unwinds:
								require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
									return rawdb.TruncateCanonicalHash(tx, 1, false)
								}))
							case !change.filesOnly:
								setCanonical(replacement)
							}
							renew()
						case reads == renewals+2 && change.returns:
							setCanonical(generated.Headers)
							renew()
						}
					}
					_, err = tc.call(t.Context(), historyViewDB{TemporalRoDB: m.DB, tx: view})
					setCanonical(generated.Headers)
					if reads <= renewals {
						break
					}
					renewals++
					require.Error(t, err, "read %d", renewals)
					require.NotErrorAs(t, err, new(*json.SyntaxError), "read %d", renewals)
				}
				require.Greater(t, renewals, 2)
			})
		}
	}
	latest, blockHash := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(block.NumberU64())), block.Hash()
	callArgs := ethapi.CallArgs{From: &testAddr, To: &contract, Gas: new(hexutil.Uint64(100_000))}
	ethAPI := func(db kv.TemporalRoDB) *APIImpl { return newEthApiForTest(base, db, nil, nil) }
	traceAPI := func(db kv.TemporalRoDB) *TraceAPIImpl { return NewTraceAPI(base, db, &rpccfg.TraceApiConfig{}) }
	requireHash := hexutil.Bytes(append(requireParentHash(parentHash), byte(vm.STOP)))
	created := types.CreateAddress(testAddr, 1)
	creation := block.Transactions()[1].Hash()
	otsAPI := func(db kv.TemporalRoDB) *OtterscanAPIImpl { return NewOtterscanAPI(base, db, 25) }
	overlayAPI := func(db kv.TemporalRoDB) *OverlayAPIImpl {
		return NewOverlayAPI(base, db, &rpccfg.OverlayApiConfig{GasCap: 1_000_000, OverlayReplayBlockTimeout: time.Minute}, otsAPI(db))
	}
	returnParentHash := hexutil.Bytes{
		byte(vm.PUSH1), 1, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.PUSH1), 0, byte(vm.MSTORE),
		byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN),
	}
	logParentHash := hexutil.Bytes{
		byte(vm.PUSH1), 1, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.PUSH1), 0, byte(vm.DUP1), byte(vm.LOG1), byte(vm.STOP),
	}
	rawTx, err := types.SignTx(types.NewTransaction(2, contract, new(uint256.Int), 100_000, uint256.NewInt(1), nil), *types.LatestSigner(m.ChainConfig), testKey)
	require.NoError(t, err)
	var encodedTx bytes.Buffer
	require.NoError(t, rawTx.MarshalBinary(&encodedTx))
	for name, call := range map[string]struct {
		want any
		run  func(ctx context.Context, db kv.TemporalRoDB) (any, error)
	}{
		"eth_call": {ancestorHashes, func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			got, err := ethAPI(db).Call(ctx, callArgs, &latest, nil, nil)
			return hexutil.Encode(got), err
		}},
		"eth_callMany": {ancestorHashes[2:], func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			got, err := ethAPI(db).CallMany(ctx, []Bundle{{Transactions: []ethapi.CallArgs{callArgs}}}, StateContext{BlockNumber: latest, TransactionIndex: new(0)}, nil, nil)
			if err != nil {
				return nil, err
			}
			return got[0][0]["value"], nil
		}},
		"eth_createAccessList": {grandparentHash, func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			got, err := ethAPI(db).CreateAccessList(ctx, callArgs, &latest, nil, nil)
			if err != nil {
				return nil, err
			}
			return (*got.Accesslist)[0].StorageKeys[0], nil
		}},
		"eth_simulateV1": {hexutil.Encode(slices.Concat(parentHash[:], blockHash[:])), func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			got, err := ethAPI(db).SimulateV1(ctx, SimulationRequest{BlockStateCalls: []SimulatedBlock{{Calls: []ethapi.CallArgs{callArgs}}}}, latest)
			if err != nil {
				return nil, err
			}
			return got[0].Calls[0].ReturnData, nil
		}},
		"trace_call": {ancestorHashes, func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			got, err := traceAPI(db).Call(ctx, TraceCallParam{From: &testAddr, To: &contract, Gas: new(hexutil.Uint64(100_000))}, []string{TraceTypeTrace}, &latest, nil, nil)
			if err != nil {
				return nil, err
			}
			return got.Output.String(), nil
		}},
		"trace_replayTransaction": {ancestorHashes, func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			got, err := traceAPI(db).ReplayTransaction(ctx, txHash, []string{TraceTypeTrace}, nil)
			if err != nil {
				return nil, err
			}
			return got.Output.String(), nil
		}},
		"trace_replayBlockTransactions": {ancestorHashes, func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			got, err := traceAPI(db).ReplayBlockTransactions(ctx, latest, []string{TraceTypeTrace}, nil)
			if err != nil {
				return nil, err
			}
			return got[0].Output.String(), nil
		}},
		"trace_block": {ancestorHashes, func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			got, err := traceAPI(db).Block(ctx, rpc.BlockNumber(block.NumberU64()), nil)
			if err != nil {
				return nil, err
			}
			return got[0].Result.(*TraceResult).Output.String(), nil
		}},
		"eth_estimateGas": {nil, func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			_, err := ethAPI(db).EstimateGas(ctx, &callArgs, &latest, &ethapi.StateOverrides{accounts.InternAddress(contract): {Code: &requireHash}}, nil)
			return nil, err
		}},
		"eth_callBundle": {common.Hash(parentHash), func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			got, err := ethAPI(db).CallBundle(ctx, []common.Hash{txHash}, rpc.BlockNumberOrHashWithNumber(2), nil)
			if err != nil {
				return nil, err
			}
			return got["results"].([]map[string]any)[0]["value"], nil
		}},
		"graphql call": {ancestorHashes, func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			got, err := NewGraphQLAPI(base, db, ethAPI(db), nil, &rpccfg.GraphQLApiConfig{GasCap: 1_000_000}).Call(ctx, rpc.BlockNumber(block.NumberU64()), callArgs)
			if err != nil {
				return nil, err
			}
			return hexutil.Encode(got.Data), nil
		}},
		"trace_callMany": {ancestorHashes, func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			calls := fmt.Sprintf(`[[{"from":%q,"to":%q,"gas":"0x186a0"},["trace"]]]`, testAddr, contract)
			got, err := traceAPI(db).CallMany(ctx, json.RawMessage(calls), &latest, nil, nil)
			if err != nil {
				return nil, err
			}
			return got[0].Output.String(), nil
		}},
		"trace_rawTransaction": {ancestorHashes, func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			got, err := traceAPI(db).RawTransaction(ctx, encodedTx.Bytes(), []string{TraceTypeTrace})
			if err != nil {
				return nil, err
			}
			return got.Output.String(), nil
		}},
		"trace_filter": {ancestorHashes, func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			var got []struct{ Result struct{ Output string } }
			number := rpc.BlockNumber(block.NumberU64())
			if err := trace(&got, func(stream *jsonstream.Stream) error {
				return traceAPI(db).Filter(ctx, TraceFilterRequest{FromBlock: &number, ToBlock: &number, ToAddress: []*common.Address{&contract}}, nil, stream)
			}); err != nil {
				return nil, err
			}
			return got[0].Result.Output, nil
		}},
		"ots_getContractCreator": {&ContractCreatorData{Tx: creation, Creator: created}, func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			return otsAPI(db).GetContractCreator(ctx, types.CreateAddress(created, 1))
		}},
		"overlay_callConstructor": {hexutil.Bytes(parentHash[:]), func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			got, err := overlayAPI(db).CallConstructor(ctx, created, returnParentHash)
			if err != nil {
				return nil, err
			}
			return *got.Code, nil
		}},
		"overlay_getLogs": {common.Hash(parentHash), func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			number := new(big.Int).SetUint64(block.NumberU64())
			got, err := overlayAPI(db).GetLogs(ctx, filters.FilterCriteria{FromBlock: number, ToBlock: number}, &ethapi.StateOverrides{accounts.InternAddress(contract): {Code: &logParentHash}}, nil)
			if err != nil {
				return nil, err
			}
			return got[0].Topics[0], nil
		}},
	} {
		t.Run(name+"/ancestors replaced", func(t *testing.T) {
			tx, err := m.DB.BeginTemporalRo(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			setCanonical(replacement[:2])
			defer setCanonical(generated.Headers)
			got, err := call.run(t.Context(), historyViewDB{TemporalRoDB: m.DB, tx: heldTx{tx}})
			require.NoError(t, err)
			require.EqualValues(t, call.want, got)
		})
	}
	t.Run("ots_getContractCreator/creation block replaced", func(t *testing.T) {
		ctx := t.Context()
		tx, err := m.DB.BeginTemporalRo(ctx)
		require.NoError(t, err)
		defer tx.Rollback()

		txns := slices.Clone(block.Transactions())
		original := txns[1]
		replacement := types.NewContractCreation(original.GetNonce(), original.GetValue(), original.GetGasLimit()+1, original.GetFeeCap(), original.GetData())
		txns[1], err = types.SignTx(replacement, *types.LatestSigner(m.ChainConfig), testKey)
		require.NoError(t, err)
		fork := types.NewBlock(block.Header(), txns, nil, generated.Receipts[2], nil, nil)
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
			if err := rawdb.WriteBlock(tx, fork); err != nil {
				return err
			}
			return rawdb.WriteCanonicalHash(tx, fork.Hash(), fork.NumberU64())
		}))
		defer setCanonical(generated.Headers)

		api := otsAPI(historyViewDB{TemporalRoDB: m.DB, tx: heldTx{tx}})
		got, err := api.GetContractCreator(ctx, types.CreateAddress(created, 1))
		require.NoError(t, err)
		require.Equal(t, created, got.Creator)
		require.Equal(t, creation.Hex(), got.Tx.Hex(), "replacement transaction %s", txns[1].Hash())
	})
	t.Run("debug_traceTransaction/canonical block not executed in the view", func(t *testing.T) {
		setExecuted := func(number uint64) {
			require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
				return stages.SaveStageProgress(tx, stages.Execution, number)
			}))
		}
		setExecuted(block.NumberU64() - 1)
		tx, err := m.DB.BeginTemporalRo(t.Context())
		require.NoError(t, err)
		defer tx.Rollback()
		setExecuted(block.NumberU64())
		err = trace(new(ethapi.ExecutionResult), func(stream *jsonstream.Stream) error {
			return debugAPI(historyViewDB{TemporalRoDB: m.DB, tx: tx}).TraceTransaction(t.Context(), txHash, nil, stream)
		})
		var notExecuted *rpchelper.BlockNotExecutedError
		require.ErrorAs(t, err, &notExecuted)
	})
	t.Run("debug_traceTransaction/another transaction at the index", func(t *testing.T) {
		tx, err := m.DB.BeginTemporalRo(t.Context())
		require.NoError(t, err)
		defer tx.Rollback()
		blockNum, txNum, ok, err := base._txnReader.TxnLookup(t.Context(), tx, txHash)
		require.NoError(t, err)
		require.True(t, ok)
		base._txnReader = staticTxnReader{TxnReader: base._txnReader, blockNumber: blockNum, txNum: txNum}
		err = trace(new(ethapi.ExecutionResult), func(stream *jsonstream.Stream) error {
			return debugAPI(m.DB).TraceTransaction(t.Context(), common.Hash{1}, nil, stream)
		})
		require.ErrorContains(t, err, "not found")
	})
}

type heldTx struct{ kv.TemporalTx }

func (heldTx) Rollback() {}

type renewingTx struct {
	kv.TemporalTx
	beforeRead func()
	generation uint64
}

func (tx *renewingTx) Debug() kv.TemporalDebugTx {
	return renewingDebugTx{tx.TemporalTx.Debug(), tx.generation}
}

func (tx *renewingTx) Cursor(table string) (kv.Cursor, error) {
	tx.beforeRead()
	return tx.TemporalTx.Cursor(table)
}

func (tx *renewingTx) GetOne(table string, key []byte) ([]byte, error) {
	tx.beforeRead()
	return tx.TemporalTx.GetOne(table, key)
}

type renewingDebugTx struct {
	kv.TemporalDebugTx
	generation uint64
}

func (tx renewingDebugTx) HistoryFilesGeneration() uint64 { return tx.generation }

type failFirstHeaderReader struct{ dbservices.FullBlockReader }

var errHeaderRead = errors.New("header read failed")

func (r failFirstHeaderReader) HeaderByNumber(ctx context.Context, tx kv.Getter, number uint64) (*types.Header, error) {
	if number == 1 {
		return nil, errHeaderRead
	}
	return r.FullBlockReader.HeaderByNumber(ctx, tx, number)
}

func (r failFirstHeaderReader) CanonicalHash(ctx context.Context, tx kv.Getter, number uint64) (common.Hash, bool, error) {
	if number == 1 {
		return common.Hash{}, false, errHeaderRead
	}
	return r.FullBlockReader.CanonicalHash(ctx, tx, number)
}

func TestNestedBlockHashReadErrorFailsCall(t *testing.T) {
	outer, inner := common.HexToAddress("0xc0de"), common.HexToAddress("0xc0df")
	innerCode := hexutil.Bytes{byte(vm.PUSH1), 1, byte(vm.BLOCKHASH), byte(vm.STOP)}
	outerCode := hexutil.Bytes{byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH20)}
	outerCode = append(outerCode, inner[:]...)
	outerCode = append(outerCode, byte(vm.PUSH2), 0x20, 0, byte(vm.CALL), byte(vm.PUSH1), 0, byte(vm.MSTORE), byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN))
	overrides := &ethapi.StateOverrides{accounts.InternAddress(outer): {Code: &outerCode}, accounts.InternAddress(inner): {Code: &innerCode}}
	m := execmoduletester.New(t)
	generated, err := m.GenerateChain(4, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	latest := rpc.BlockNumberOrHashWithNumber(4)
	for _, want := range []error{nil, errHeaderRead} {
		reader := func(base *BaseAPI) {
			if want != nil {
				base._blockReader = failFirstHeaderReader{base._blockReader}
			}
		}
		t.Run(fmt.Sprintf("eth_call/%v", want), func(t *testing.T) {
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
			reader(api.BaseAPI)
			_, err := api.Call(t.Context(), ethapi.CallArgs{To: &outer}, &latest, overrides, nil)
			require.ErrorIs(t, err, want)
		})
		t.Run(fmt.Sprintf("eth_estimateGas/%v", want), func(t *testing.T) {
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
			reader(api.BaseAPI)
			_, err := api.EstimateGas(t.Context(), &ethapi.CallArgs{To: &outer}, &latest, overrides, nil)
			require.ErrorIs(t, err, want)
		})
	}
}
