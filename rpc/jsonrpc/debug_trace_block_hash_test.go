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
	"fmt"
	"math/big"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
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

func TestBlockTraceFailsOnMissingHash(t *testing.T) {
	contract := common.HexToAddress("0xc0de")
	m := execmoduletester.New(t, execmoduletester.WithKey(testKey), execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: chain.TestChainBerlinConfig,
		Alloc: types.GenesisAlloc{
			testAddr: {Balance: big.NewInt(common.Ether)},
			contract: {Code: []byte{byte(vm.PUSH1), 1, byte(vm.BLOCKHASH), byte(vm.STOP)}, Balance: new(big.Int)},
		},
	}))
	generated, err := m.GenerateChain(3, func(i int, block *blockgen.BlockGen) {
		if i != 2 {
			return
		}
		for nonce := range uint64(12) {
			tx, err := types.SignTx(types.NewTransaction(nonce, contract, new(uint256.Int), 100_000, uint256.NewInt(1), nil), *types.LatestSigner(m.ChainConfig), testKey)
			require.NoError(t, err)
			block.AddTxWithChain(func(_ common.Hash, number uint64) (*types.Header, error) {
				return block.PrevBlock(int(number) - 1).Header(), nil
			}, nil, tx)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	tracer := "callTracer"
	for _, cpus := range []int{1, 16} {
		t.Run(fmt.Sprintf("%d cores", cpus), func(t *testing.T) {
			withReplayCPUs(t, cpus)
			api := newDebugApiForTest(m)
			trace := func() error {
				_, err := streamedResult(func(stream *jsonstream.Stream) error {
					return api.TraceBlockByNumber(t.Context(), 3, &tracersConfig.TraceConfig{Tracer: &tracer}, stream)
				})
				return err
			}
			require.NoError(t, trace())
			api._blockReader = &missingHashReader{FullBlockReader: api._blockReader}
			require.ErrorContains(t, trace(), "canonical hash of block 1 not found")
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
			var got struct {
				Failed     bool
				StructLogs []struct{ Op, Error string }
			}
			readGasTrace(t, &got, func(stream *jsonstream.Stream) error {
				return api.TraceTransaction(t.Context(), txHash, config, stream)
			})
			require.True(t, got.Failed)
			last := got.StructLogs[len(got.StructLogs)-1]
			require.Equal(t, "BLOCKHASH", last.Op)
			require.Equal(t, "canonical hash of block 1 not found", last.Error)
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
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	contract := common.HexToAddress("0xc0de")
	returnAncestorHashes := []byte{
		byte(vm.PUSH1), 2, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.DUP1), byte(vm.DUP1), byte(vm.SSTORE),
		byte(vm.PUSH1), 0, byte(vm.MSTORE),
		byte(vm.PUSH1), 1, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.PUSH1), 32, byte(vm.MSTORE),
		byte(vm.PUSH1), 64, byte(vm.PUSH1), 0, byte(vm.RETURN),
	}
	m := execmoduletester.New(t, execmoduletester.WithKey(testKey), execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: chain.TestChainBerlinConfig,
		Alloc: types.GenesisAlloc{
			testAddr: {Balance: big.NewInt(common.Ether)},
			contract: {Code: returnAncestorHashes, Balance: new(big.Int)},
		},
	}))
	generated, err := m.GenerateChain(3, func(i int, block *blockgen.BlockGen) {
		if i != 2 {
			return
		}
		tx, err := types.SignTx(types.NewTransaction(0, contract, new(uint256.Int), 100_000, uint256.NewInt(1), nil), *types.LatestSigner(m.ChainConfig), testKey)
		require.NoError(t, err)
		block.AddTxWithChain(func(_ common.Hash, number uint64) (*types.Header, error) {
			return block.PrevBlock(int(number) - 1).Header(), nil
		}, nil, tx)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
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
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	roots, err := newDebugApiForTest(m).IntermediateRoots(t.Context(), block.Hash(), nil)
	require.NoError(t, err)
	encodedBlock, err := rlp.EncodeToBytes(block)
	require.NoError(t, err)
	unknownHeader := block.Header()
	unknownHeader.Extra = []byte("unknown")
	encodedUnknownBlock, err := rlp.EncodeToBytes(block.WithSeal(unknownHeader))
	require.NoError(t, err)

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
		{name: "debug_traceBlock", want: ancestorHashes, call: func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			return traceBlock(func(stream *jsonstream.Stream) error {
				return debugAPI(db).TraceBlock(ctx, encodedBlock, &tracersConfig.TraceConfig{NoRefunds: new(true)}, stream)
			})
		}},
		{name: "debug_traceBlock on its parent", want: ancestorHashes, call: func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			return traceBlock(func(stream *jsonstream.Stream) error {
				return debugAPI(db).TraceBlock(ctx, encodedUnknownBlock, nil, stream)
			})
		}},
		{name: "debug_intermediateRoots", want: roots, call: func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			return debugAPI(db).IntermediateRoots(ctx, block.Hash(), nil)
		}},
		{name: "debug_intermediateRoots of an empty block", want: []common.Hash{}, call: func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			return debugAPI(db).IntermediateRoots(ctx, parentHash, nil)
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
	for name, call := range map[string]struct {
		want any
		run  func(ctx context.Context, db kv.TemporalRoDB) (any, error)
	}{
		"eth_call": {ancestorHashes, func(ctx context.Context, db kv.TemporalRoDB) (any, error) {
			var got string
			err := trace(&got, func(stream *jsonstream.Stream) error {
				return ethAPI(db).Call(ctx, callArgs, &latest, nil, nil, stream)
			})
			return got, err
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
			got, err := ethAPI(db).SimulateV1(ctx, SimulationRequest{BlockStateCalls: []SimulatedBlock{{Calls: []ethapi.CallArgs{callArgs}}}}, &latest)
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
	} {
		t.Run(name+"/ancestors replaced", func(t *testing.T) {
			tx, err := m.DB.BeginTemporalRo(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			setCanonical(replacement[:2])
			defer setCanonical(generated.Headers)
			got, err := call.run(t.Context(), historyViewDB{TemporalRoDB: m.DB, tx: tx})
			require.NoError(t, err)
			require.EqualValues(t, call.want, got)
		})
	}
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
