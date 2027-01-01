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
	"io"
	"math/big"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/tracing/tracers/logger"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/transactions"
)

// withReplayCPUs makes the block replays of this test see n cores: one core keeps the
// sequential path, more cores take the parallel one.
func withReplayCPUs(t *testing.T, n int) {
	prev := runtime.GOMAXPROCS(n)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
}

// requireSameTraceOnAnyCores traces block 1 with one core and with 16 cores and requires
// the same bytes, which it returns. parallel tells which path the 16 cores must take.
func requireSameTraceOnAnyCores(t *testing.T, m *execmoduletester.ExecModuleTester, parallel bool, config func() *tracersConfig.TraceConfig) string {
	trace := func(cpus int, parallel bool) string {
		withReplayCPUs(t, cpus)
		db := newOpenTxCountingDB(t, m.DB)
		api := newDebugApiForTest(m)
		api.db = db
		var buf bytes.Buffer
		stream := jsonstream.New(&buf)
		ctx, cancel := context.WithTimeout(m.Ctx, time.Minute)
		defer cancel()
		require.NoError(t, api.TraceBlockByNumber(ctx, rpc.BlockNumber(1), config(), stream))
		require.NoError(t, stream.Flush())
		require.Equal(t, parallel, len(db.txs) > 1, "cpus=%d: only replay workers open more read txs", cpus)
		return buf.String()
	}
	want := trace(1, false)
	got := trace(16, parallel)
	require.Equal(t, want, got)
	return got
}

// withWaitingTraceSlots gives this test n waiting slots of its own. In a synctest bubble it must be called inside it:
// waiting on a channel from outside does not count as blocked. At the end every slot must be free again.
func withWaitingTraceSlots(t *testing.T, n int) {
	prev, slots := waitingTraceSlots, make(chan struct{}, n)
	waitingTraceSlots = slots
	t.Cleanup(func() {
		waitingTraceSlots = prev
		require.Empty(t, slots, "waiting slots still held")
	})
}

func prestateDiffTracer() *tracersConfig.TraceConfig {
	prestate := "prestateTracer"
	diffMode := json.RawMessage(`{"diffMode":true}`)
	return &tracersConfig.TraceConfig{Tracer: &prestate, TracerConfig: &diffMode}
}

// TestTraceBlockParallelMatchesSequential pins that tracing a block's transactions on
// parallel workers, each on the history state before it, writes the same bytes as replaying
// them one after another on one state.
func TestTraceBlockParallelMatchesSequential(t *testing.T) {
	m, _ := createLogIndexTestModule(t)
	configs := map[string]func() *tracersConfig.TraceConfig{
		"struct logger": func() *tracersConfig.TraceConfig { return nil },
		"struct logger with limit": func() *tracersConfig.TraceConfig {
			return &tracersConfig.TraceConfig{LogConfig: &logger.LogConfig{Limit: 3}}
		},
		"callTracer withLog":      withLogCallTracer,
		"prestateTracer diffMode": prestateDiffTracer,
		"erc7562Tracer withLog": func() *tracersConfig.TraceConfig {
			name := "erc7562Tracer"
			cfg := json.RawMessage(`{"withLog":true}`)
			return &tracersConfig.TraceConfig{Tracer: &name, TracerConfig: &cfg}
		},
	}
	for name, config := range configs {
		t.Run(name, func(t *testing.T) {
			requireSameTraceOnAnyCores(t, m, true, config)
		})
	}
}

var clearSlotAddr = common.HexToAddress("0x00000000000000000000000000000000000066ff")

// createClearSlotTestModule builds a one-block chain with two transactions of one sender
// to a contract that clears its storage slot 0: the first one earns a storage refund.
func createClearSlotTestModule(t *testing.T) *execmoduletester.ExecModuleTester {
	t.Helper()
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	gspec := &types.Genesis{
		Config: chain.TestChainBerlinConfig,
		Alloc: types.GenesisAlloc{
			sender: {Balance: big.NewInt(1000000000)},
			clearSlotAddr: {
				Code:    program.New().Push(0).Push(0).Op(vm.SSTORE).Op(vm.STOP).Bytes(),
				Storage: map[common.Hash]common.Hash{{}: common.BytesToHash([]byte{1})},
				Nonce:   1,
			},
		},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))
	signer := *types.LatestSignerForChainID(nil)
	chainPack, err := m.GenerateChain(1, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		for nonce := range 2 {
			txn, err := types.SignTx(types.NewTransaction(uint64(nonce), clearSlotAddr, &u256.Num0, 100000, &u256.Num1, nil), signer, key)
			require.NoError(t, err)
			b.AddTx(txn)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chainPack))
	return m
}

// TestTraceBlockParallelKeepsCarriedState pins that a request whose options change the state
// one transaction leaves to the next is answered as a replay on one state.
func TestTraceBlockParallelKeepsCarriedState(t *testing.T) {
	m := createClearSlotTestModule(t)
	configs := map[string]func() *tracersConfig.TraceConfig{
		"blockOverrides feeRecipient": func() *tracersConfig.TraceConfig {
			config := prestateDiffTracer()
			feeRecipient := common.HexToAddress("0x00000000000000000000000000000000000077ff")
			config.BlockOverrides = &ethapi.BlockOverrides{FeeRecipient: &feeRecipient}
			return config
		},
		"noRefunds": func() *tracersConfig.TraceConfig {
			config := prestateDiffTracer()
			noRefunds := true
			config.NoRefunds = &noRefunds
			return config
		},
	}
	for name, config := range configs {
		t.Run(name, func(t *testing.T) {
			requireSameTraceOnAnyCores(t, m, false, config)
		})
	}
}

// createManyTxnsTestModule builds a one-block chain of 12 transactions to the log emitting
// contracts: more than the window of the 4 workers that 16 cores give, so they wait for
// the writer.
func createManyTxnsTestModule(t *testing.T) *execmoduletester.ExecModuleTester {
	t.Helper()
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(logIndexTestGenesis(crypto.PubkeyToAddress(key.PublicKey))), execmoduletester.WithKey(key))
	signer := *types.LatestSignerForChainID(nil)
	contracts := []common.Address{emitTwoAddr, emitOneAddr, emitAroundAddr, emitAroundRevertAddr}
	chainPack, err := m.GenerateChain(1, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		for nonce := range 12 {
			txn, err := types.SignTx(types.NewTransaction(uint64(nonce), contracts[nonce%len(contracts)], &u256.Num0, 200000, &u256.Num1, nil), signer, key)
			require.NoError(t, err)
			b.AddTx(txn)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chainPack))
	return m
}

// TestTraceBlockParallelMatchesSequentialBeyondWindow pins the output of a block whose
// workers are held back by the window.
func TestTraceBlockParallelMatchesSequentialBeyondWindow(t *testing.T) {
	m := createManyTxnsTestModule(t)
	withReplayCPUs(t, 16)
	require.Less(t, 2*debugTraceBlockWorkers(12), 12, "the window must be smaller than the block")
	requireSameTraceOnAnyCores(t, m, true, withLogCallTracer)
}

// createCallsTestModule builds a one-block chain with one transaction per input, each a call to code.
func createCallsTestModule(t *testing.T, code []byte, inputs ...[]byte) (*execmoduletester.ExecModuleTester, *types.Block) {
	t.Helper()
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	to := common.HexToAddress("0x00000000000000000000000000000000000088ff")
	gspec := &types.Genesis{
		Config:   chain.TestChainBerlinConfig,
		GasLimit: 30_000_000,
		Alloc: types.GenesisAlloc{
			crypto.PubkeyToAddress(key.PublicKey): {Balance: big.NewInt(1000000000)},
			to:                                    {Code: code, Nonce: 1},
		},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))
	signer := *types.LatestSignerForChainID(nil)
	chainPack, err := m.GenerateChain(1, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		for nonce, input := range inputs {
			txn, err := types.SignTx(types.NewTransaction(uint64(nonce), to, &u256.Num0, 400000, &u256.Num1, input), signer, key)
			require.NoError(t, err)
			b.AddTx(txn)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chainPack))
	return m, chainPack.TopBlock
}

// createLargeTraceTestModule builds a one-block chain of 12 transactions. The struct logs of most of them span many
// chunks: every call counts down from its call data, then reads a storage slot.
func createLargeTraceTestModule(t *testing.T) (*execmoduletester.ExecModuleTester, *types.Block) {
	t.Helper()
	loop := []byte{
		byte(vm.PUSH1), 0, byte(vm.CALLDATALOAD),
		byte(vm.JUMPDEST), byte(vm.PUSH1), 1, byte(vm.SWAP1), byte(vm.SUB),
		byte(vm.DUP1), byte(vm.PUSH1), 3, byte(vm.JUMPI),
		byte(vm.PUSH1), 0, byte(vm.SLOAD), byte(vm.STOP),
	}
	inputs := make([][]byte, 12)
	for i := range inputs {
		count := common.BigToHash(big.NewInt(int64(1 + 1500*(i%4))))
		inputs[i] = count[:]
	}
	return createCallsTestModule(t, loop, inputs...)
}

func TestTraceBlockParallelMatchesSequentialOnMemoryAndReturnData(t *testing.T) {
	const identity = 4
	code := program.New().Push(0).Op(vm.CALLDATALOAD).Push(0).Op(vm.MSTORE).
		Call(nil, common.BytesToAddress([]byte{identity}), 0, 0, 32, 32, 32).Op(vm.POP).Return(0, 64).Bytes()
	first, second := common.Hash{0x11, 31: 0x11}, common.Hash{0x22, 31: 0x22}
	m, _ := createCallsTestModule(t, code, first[:], second[:])
	got := requireSameTraceOnAnyCores(t, m, true, func() *tracersConfig.TraceConfig {
		return &tracersConfig.TraceConfig{LogConfig: &logger.LogConfig{EnableMemory: true, EnableReturnData: true}}
	})
	var traces []struct {
		Result struct {
			StructLogs []struct {
				Memory     []string `json:"memory"`
				ReturnData string   `json:"returnData"`
			} `json:"structLogs"`
		} `json:"result"`
	}
	require.NoError(t, json.Unmarshal([]byte(got), &traces))
	require.Len(t, traces, 2)
	for i, word := range []common.Hash{first, second} {
		last := traces[i].Result.StructLogs[len(traces[i].Result.StructLogs)-1]
		require.Equal(t, []string{word.Hex(), word.Hex()}, last.Memory)
		require.Equal(t, word.Hex(), last.ReturnData)
	}
}

func TestTraceBlockTimeoutEndsStructLoggerOnAnyCores(t *testing.T) {
	m := createClearSlotTestModule(t)
	for _, timeout := range []string{"0s", "-1s"} {
		for _, cpus := range []int{1, 16} {
			withReplayCPUs(t, cpus)
			err := newDebugApiForTest(m).TraceBlockByNumber(m.Ctx, rpc.BlockNumber(1), &tracersConfig.TraceConfig{Timeout: &timeout}, jsonstream.New(io.Discard))
			require.ErrorIs(t, err, transactions.ErrTraceTimeout, "timeout=%s cpus=%d", timeout, cpus)
		}
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// TestTraceBlockParallelWaitKeepsTimeout stalls the client after the first transaction for much longer than the trace
// timeout: the ones that wait for their turn meanwhile must not time out.
func TestTraceBlockParallelWaitKeepsTimeout(t *testing.T) {
	m, _ := createLargeTraceTestModule(t)
	withReplayCPUs(t, 16)
	timeout := "1s"
	synctest.Test(t, func(t *testing.T) {
		withWaitingTraceSlots(t, 1)
		stall := sync.OnceFunc(func() { time.Sleep(time.Minute) })
		stream := jsonstream.New(writerFunc(func(p []byte) (int, error) {
			stall()
			return len(p), nil
		}))
		require.NoError(t, newDebugApiForTest(m).TraceBlockByNumber(t.Context(), rpc.BlockNumber(1), &tracersConfig.TraceConfig{Timeout: &timeout}, stream))
	})
}

func TestTraceBlockReturnsReadError(t *testing.T) {
	m := createClearSlotTestModule(t)
	errRead := errors.New("read failed")
	callTracer := "callTracer"
	for _, tc := range []struct {
		domain kv.Domain
		cpus   int
	}{{kv.StorageDomain, 1}, {kv.StorageDomain, 16}, {kv.ReceiptDomain, 16}} {
		withReplayCPUs(t, tc.cpus)
		for name, config := range map[string]*tracersConfig.TraceConfig{"struct logger": nil, callTracer: {Tracer: &callTracer}} {
			db := newOpenTxCountingDB(t, m.DB)
			db.beforeHistoryRead = func(name kv.Domain, _ uint64) error {
				if name == tc.domain {
					return errRead
				}
				return nil
			}
			api := newDebugApiForTest(m)
			api.db = db
			err := api.TraceBlockByNumber(m.Ctx, rpc.BlockNumber(1), config, jsonstream.New(io.Discard))
			require.ErrorIs(t, err, errRead, "%s cpus=%d %s", tc.domain, tc.cpus, name)
			require.Zero(t, db.open.Load())
		}
	}
}

// TestTraceBlockStopsWhenClientIsGone has a client that stops reading in one transaction, and leaves once the trace
// waits for a free chunk or, with many slots, once the transactions after it have queued their output.
func TestTraceBlockStopsWhenClientIsGone(t *testing.T) {
	m, block := createLargeTraceTestModule(t)
	errGone := errors.New("client is gone")
	for _, tc := range []struct{ cpus, slots, txnIndex int }{{1, 1, 11}, {16, 1, 11}, {16, 256, 1}} {
		withReplayCPUs(t, tc.cpus)
		goneAt := []byte(block.Transactions()[tc.txnIndex].Hash().Hex())
		db := newOpenTxCountingDB(t, m.DB)
		api := newDebugApiForTest(m)
		api.db = db
		synctest.Test(t, func(t *testing.T) {
			withWaitingTraceSlots(t, tc.slots)
			stream := jsonstream.New(writerFunc(func(p []byte) (int, error) {
				if bytes.Contains(p, goneAt) {
					synctest.Wait()
					return 0, errGone
				}
				return len(p), nil
			}))
			require.ErrorIs(t, api.TraceBlockByNumber(t.Context(), rpc.BlockNumber(1), nil, stream), errGone, "%+v", tc)
		})
		require.Zero(t, db.open.Load(), "%+v", tc)
	}
}

// TestTraceBlockParallelSharesWaitingSlots has clients that stop reading and so hold every waiting slot: another
// request must still get its whole trace.
func TestTraceBlockParallelSharesWaitingSlots(t *testing.T) {
	m, _ := createLargeTraceTestModule(t)
	want := requireSameTraceOnAnyCores(t, m, true, func() *tracersConfig.TraceConfig { return nil })
	api := newDebugApiForTest(m)
	const slots = 4
	synctest.Test(t, func(t *testing.T) {
		withWaitingTraceSlots(t, slots)
		resume := make(chan struct{})
		var stalled sync.WaitGroup
		defer func() {
			close(resume)
			stalled.Wait()
		}()
		for range 3 {
			stalled.Go(func() {
				stream := jsonstream.New(writerFunc(func(p []byte) (int, error) {
					<-resume
					return len(p), nil
				}))
				assert.NoError(t, api.TraceBlockByNumber(t.Context(), rpc.BlockNumber(1), nil, stream))
			})
		}
		synctest.Wait()
		require.Len(t, waitingTraceSlots, slots)

		var got bytes.Buffer
		stream := jsonstream.New(&got)
		require.NoError(t, api.TraceBlockByNumber(t.Context(), rpc.BlockNumber(1), nil, stream))
		require.NoError(t, stream.Flush())
		require.True(t, want == got.String())
	})
}

// TestTraceBlockParallelCancelBeforeLargeResult cancels the request when a transaction has its turn but no output yet,
// and then writes more than the free chunks hold.
func TestTraceBlockParallelCancelBeforeLargeResult(t *testing.T) {
	m := createClearSlotTestModule(t)
	withReplayCPUs(t, 16)
	useOpcodeCounter()
	counter := "opcodeCounter"
	large := strings.Repeat("a", 20*traceChunkSize)
	synctest.Test(t, func(t *testing.T) {
		withWaitingTraceSlots(t, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var canceling atomic.Bool
		ctx = withTraceResult(ctx, func(_ int, s *jsonstream.Stream) {
			if canceling.CompareAndSwap(false, true) {
				synctest.Wait()
				cancel()
			}
			<-ctx.Done()
			s.WriteString(large)
		})
		err := newDebugApiForTest(m).TraceBlockByNumber(ctx, rpc.BlockNumber(1), &tracersConfig.TraceConfig{Tracer: &counter}, jsonstream.New(io.Discard))
		require.ErrorIs(t, err, context.Canceled)
	})
}

// TestTraceBlockParallelCancelAfterReplay cancels the request when every transaction is traced and the first or the
// last one is being written.
func TestTraceBlockParallelCancelAfterReplay(t *testing.T) {
	m := createClearSlotTestModule(t)
	withReplayCPUs(t, 16)
	for _, cancelAt := range []int{1, 2} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			writes := 0
			stream := jsonstream.New(writerFunc(func(p []byte) (int, error) {
				if writes++; writes == cancelAt {
					synctest.Wait()
					cancel()
				}
				return len(p), nil
			}))
			require.ErrorIs(t, newDebugApiForTest(m).TraceBlockByNumber(ctx, rpc.BlockNumber(1), nil, stream), context.Canceled, "write %d", cancelAt)
			require.Equal(t, cancelAt, writes)
		})
	}
}

// TestTraceBlockParallelCancelInLastTransaction cancels the request when a part of the last
// transaction is already written: its object must still end, and the request must fail.
func TestTraceBlockParallelCancelInLastTransaction(t *testing.T) {
	m, block := createLargeTraceTestModule(t)
	withReplayCPUs(t, 16)
	api := newDebugApiForTest(m)

	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	minTxNum, err := api._txNumReader.Min(m.Ctx, tx, 1)
	require.NoError(t, err)
	last := block.Transactions().Len() - 1
	lastTxNum := minTxNum + 1 + uint64(last)
	lastHash := []byte(block.Transactions()[last].Hash().Hex())

	ctx, cancel := context.WithCancel(m.Ctx)
	defer cancel()
	lastWritten := make(chan struct{})
	markWritten := sync.OnceFunc(func() { close(lastWritten) })
	db := newOpenTxCountingDB(t, m.DB)
	db.beforeHistoryRead = func(name kv.Domain, txNum uint64) error {
		if name == kv.StorageDomain && txNum == lastTxNum {
			select {
			case <-lastWritten:
			case <-time.After(time.Minute):
				return errors.New("no part of the last transaction was written")
			}
			cancel()
		}
		return nil
	}
	api.db = db
	var got bytes.Buffer
	stream := jsonstream.New(writerFunc(func(p []byte) (int, error) {
		if bytes.Contains(p, lastHash) {
			markWritten()
		}
		return got.Write(p)
	}))
	require.ErrorIs(t, api.TraceBlockByNumber(ctx, rpc.BlockNumber(1), nil, stream), context.Canceled)
	var traces []json.RawMessage
	require.NoError(t, json.Unmarshal(append(got.Bytes(), ']'), &traces))
	require.Len(t, traces, last+1)
}

// TestTraceBlockParallelPanicKeepsValidJSON crashes the tracer of the first transaction while it writes its result. Its
// object must end when a part of it is already written, and must not be written at all otherwise.
func TestTraceBlockParallelPanicKeepsValidJSON(t *testing.T) {
	m := createClearSlotTestModule(t)
	withReplayCPUs(t, 16)
	useOpcodeCounter()
	counter := "opcodeCounter"
	for _, partWritten := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx := withTraceResult(t.Context(), func(txnIndex int, s *jsonstream.Stream) {
				if txnIndex != 0 {
					s.WriteNil()
					return
				}
				if partWritten {
					s.WriteString(strings.Repeat("a", 2*traceChunkSize))
					assert.NoError(t, s.Flush())
				}
				synctest.Wait()
				panic("test crash")
			})
			var got bytes.Buffer
			stream := jsonstream.New(&got)
			err := newDebugApiForTest(m).TraceBlockByNumber(ctx, rpc.BlockNumber(1), &tracersConfig.TraceConfig{Tracer: &counter}, stream)
			require.ErrorIs(t, err, errReplayWorkerPanic)
			require.NoError(t, stream.Flush())
			var traces []json.RawMessage
			require.NoError(t, json.Unmarshal(append(got.Bytes(), ']'), &traces))
			require.Equal(t, partWritten, len(traces) > 0)
		})
	}
}

// TestTraceBlockParallelFailureDoesNotWaitForTurn fails the second transaction when its queued output holds every
// waiting slot and the first one still runs: it must end at once and give the slots back.
func TestTraceBlockParallelFailureDoesNotWaitForTurn(t *testing.T) {
	m := createClearSlotTestModule(t)
	withReplayCPUs(t, 16)
	useOpcodeCounter()
	counter := "opcodeCounter"
	synctest.Test(t, func(t *testing.T) {
		const slots = 1
		withWaitingTraceSlots(t, slots)
		queued, held := 0, -1
		ctx := withTraceResult(t.Context(), func(txnIndex int, s *jsonstream.Stream) {
			if txnIndex == 0 {
				synctest.Wait()
				held = len(waitingTraceSlots)
				s.WriteNil()
				return
			}
			s.WriteString(strings.Repeat("a", jsonstream.FlushThreshold))
			assert.NoError(t, s.Flush())
			queued = len(waitingTraceSlots)
			s.WriteString("b")
			panic("test crash")
		})
		err := newDebugApiForTest(m).TraceBlockByNumber(ctx, rpc.BlockNumber(1), &tracersConfig.TraceConfig{Tracer: &counter}, jsonstream.New(io.Discard))
		require.ErrorIs(t, err, errReplayWorkerPanic)
		require.Equal(t, slots, queued)
		require.Zero(t, held)
	})
}
