// Copyright 2015 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package runtime

import (
	"bytes"
	"fmt"
	"math/big"
	goruntime "runtime"
	"strings"
	"testing"
	"unsafe"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers/logger"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/asm"
	"github.com/erigontech/erigon/execution/vm/program"
)

func TestModExpInputFromPreviousTxOutput(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	cfg := &Config{State: ts, ChainConfig: chain.AllProtocolChanges}
	identity := accounts.InternAddress(common.BytesToAddress([]byte{4}))
	modExp := accounts.InternAddress(common.BytesToAddress([]byte{5}))

	const modLen = 192
	input := make([]byte, 96, 98+modLen)
	input[31], input[63], input[95] = 1, 1, modLen
	input = append(input, 2, 3) // base, exponent
	input = append(input, bytes.Repeat([]byte{0xfb}, modLen)...)
	want := common.LeftPadBytes([]byte{8}, modLen)

	previous, _, err := Call(identity, input, cfg)
	require.NoError(t, err)
	out, _, err := Call(modExp, previous, cfg)
	require.NoError(t, err)
	require.Equal(t, want, out)
	require.Equal(t, input, previous)

	out, _, err = Call(modExp, bytes.Clone(input), cfg)
	require.NoError(t, err)
	require.Equal(t, want, out, "the precompile cache")
}

func TestDefaults(t *testing.T) {
	t.Parallel()
	cfg := new(Config)
	setDefaults(cfg)

	if cfg.Difficulty == nil {
		t.Error("expected difficulty to be non nil")
	}
	if cfg.GasLimit == 0 {
		t.Error("didn't expect gaslimit to be zero")
	}
	if cfg.GetHashFn == nil {
		t.Error("expected time to be non nil")
	}
}

func TestEVM(t *testing.T) {
	t.Parallel()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("crashed with: %v", r)
		}
	}()

	if _, _, err := Execute([]byte{
		byte(vm.DIFFICULTY),
		byte(vm.TIMESTAMP),
		byte(vm.GASLIMIT),
		byte(vm.PUSH1),
		byte(vm.ORIGIN),
		byte(vm.BLOCKHASH),
		byte(vm.COINBASE),
	}, nil, nil); err != nil {
		t.Fatal("didn't expect error", err)
	}
}

func TestExecute(t *testing.T) {
	t.Parallel()
	ret, _, err := Execute([]byte{
		byte(vm.PUSH1), 10,
		byte(vm.PUSH1), 0,
		byte(vm.MSTORE),
		byte(vm.PUSH1), 32,
		byte(vm.PUSH1), 0,
		byte(vm.RETURN),
	}, nil, nil)
	if err != nil {
		t.Fatal("didn't expect error", err)
	}

	num := new(big.Int).SetBytes(ret)
	if num.Cmp(big.NewInt(10)) != 0 {
		t.Error("Expected 10, got", num)
	}
}

// The second SSTORE to a slot in one snapshot adds no journal entry, so only the epoch tells the
// frame slot cache that the slot changed.
func TestSloadSeesSecondSstoreInOneSnapshot(t *testing.T) {
	t.Parallel()
	ret, _, err := Execute([]byte{
		byte(vm.PUSH1), 1, byte(vm.PUSH1), 0, byte(vm.SSTORE),
		byte(vm.PUSH1), 2, byte(vm.PUSH1), 0, byte(vm.SSTORE),
		byte(vm.PUSH1), 0, byte(vm.SLOAD),
		byte(vm.PUSH1), 0, byte(vm.MSTORE),
		byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN),
	}, nil, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(2), new(uint256.Int).SetBytes(ret).Uint64())
}

func TestLogNotStoredWithoutReceipts(t *testing.T) {
	t.Parallel()
	code := []byte{
		byte(vm.PUSH1), 0x77, // stays below the LOG1 operands
		byte(vm.PUSH1), 0xff,
		byte(vm.PUSH1), 32,
		byte(vm.PUSH1), 0,
		byte(vm.LOG1),
		byte(vm.PUSH1), 0,
		byte(vm.MSTORE),
		byte(vm.PUSH1), 32,
		byte(vm.PUSH1), 0,
		byte(vm.RETURN),
	}
	for _, tc := range []struct {
		noReceipts bool
		logs       int
	}{{false, 1}, {true, 0}} {
		statedb := state.New(state.NewNoopReader())
		ret, _, err := Execute(code, nil, &Config{State: statedb, EVMConfig: vm.Config{NoReceipts: tc.noReceipts}})
		require.NoError(t, err)
		require.Equal(t, uint64(0x77), new(uint256.Int).SetBytes(ret).Uint64(), "noReceipts=%v", tc.noReceipts)
		require.Len(t, statedb.GetRawLogs(0), tc.logs, "noReceipts=%v", tc.noReceipts)
	}
}

func TestCall(t *testing.T) {
	t.Parallel()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, domains := temporaltest.NewTestTxSD(t, db)

	state := state.New(state.NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
	defer state.Close()
	address := accounts.InternAddress(common.HexToAddress("0xaa"))
	require.NoError(t, state.SetCode(address, []byte{
		byte(vm.PUSH1), 10,
		byte(vm.PUSH1), 0,
		byte(vm.MSTORE),
		byte(vm.PUSH1), 32,
		byte(vm.PUSH1), 0,
		byte(vm.RETURN),
	}, tracing.CodeChangeUnspecified))

	ret, _, err := Call(address, nil, &Config{State: state})
	if err != nil {
		t.Fatal("didn't expect error", err)
	}

	num := new(big.Int).SetBytes(ret)
	if num.Cmp(big.NewInt(10)) != 0 {
		t.Error("Expected 10, got", num)
	}
}

func TestCallDoesNotCreateOrigin(t *testing.T) {
	t.Parallel()
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	origin := accounts.InternAddress(common.HexToAddress("0xbb"))
	address := accounts.InternAddress(common.HexToAddress("0xaa"))
	require.NoError(t, statedb.SetCode(address, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))

	_, _, err := Call(address, nil, &Config{State: statedb, Origin: origin})
	require.NoError(t, err)
	exists, err := statedb.Exist(origin)
	require.NoError(t, err)
	require.False(t, exists)
}

// returnCalldata32 returns the first 32 bytes of its calldata.
var returnCalldata32 = []byte{
	byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.CALLDATACOPY),
	byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN),
}

func TestCallReusesOutputBufferAcrossTransactions(t *testing.T) {
	t.Parallel()
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	address := accounts.InternAddress(common.HexToAddress("0xaa"))
	require.NoError(t, statedb.SetCode(address, returnCalldata32, tracing.CodeChangeUnspecified))
	cfg := &Config{State: statedb}

	first, _, err := Call(address, nil, cfg)
	require.NoError(t, err)
	second, _, err := Call(address, nil, cfg)
	require.NoError(t, err)
	require.Same(t, unsafe.SliceData(first), unsafe.SliceData(second))
}

// A transaction that returned a large output does not leave its buffer to the next one.
func TestCallDropsAnOversizedOutputBuffer(t *testing.T) {
	t.Parallel()
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	address := accounts.InternAddress(common.HexToAddress("0xaa"))
	returnCalldataSize := []byte{byte(vm.PUSH1), 0, byte(vm.CALLDATALOAD), byte(vm.PUSH1), 0, byte(vm.RETURN)}
	require.NoError(t, statedb.SetCode(address, returnCalldataSize, tracing.CodeChangeUnspecified))
	cfg := &Config{State: statedb}
	size := func(n int) []byte { return common.LeftPadBytes(big.NewInt(int64(n)).Bytes(), 32) }

	large, _, err := Call(address, size(2*1024*1024), cfg)
	require.NoError(t, err)
	small, _, err := Call(address, size(32), cfg)
	require.NoError(t, err)
	require.NotSame(t, unsafe.SliceData(large), unsafe.SliceData(small))
}

// Inner frames that return more than a kept output buffer hand their memory to the caller, and the
// next frame reuses it, so a run of 1 MiB returns allocates about one buffer, not one per call.
func TestLargeInnerOutputsReuseOneBuffer(t *testing.T) {
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	const size, calls = 1 << 20, 6
	callee := accounts.InternAddress(common.HexToAddress("0xbb"))
	calleeCode := program.New().Push(size).Push0().Push0().Op(vm.CODECOPY).Push(size).Push0().Op(vm.RETURN).Bytes()
	require.NoError(t, statedb.SetCode(callee, calleeCode, tracing.CodeChangeUnspecified))
	p := program.New()
	for range calls {
		p.StaticCall(nil, callee.Value(), 0, 0, 0, 0).Op(vm.POP)
	}
	p.Push(32).Push0().Push0().Op(vm.RETURNDATACOPY).Return(0, 32)
	caller := accounts.InternAddress(common.HexToAddress("0xaa"))
	require.NoError(t, statedb.SetCode(caller, p.Bytes(), tracing.CodeChangeUnspecified))
	cfg := &Config{State: statedb}

	var before, after goruntime.MemStats
	goruntime.ReadMemStats(&before)
	out, _, err := Call(caller, nil, cfg)
	goruntime.ReadMemStats(&after)
	require.NoError(t, err)
	require.Equal(t, calleeCode, out[:len(calleeCode)])
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(3*size))
}

// A large nested output handed to the caller stays intact while the caller reads it, does not
// leak into the next frame's fresh memory, and is not handed over when a tracer may keep it.
func TestCRLentOutputCopyThenCall(t *testing.T) {
	const size, marker = 300 << 10, uint64(0xc0ffee)
	offsets := []int{0, 128 << 10, size - 32}
	a := program.New()
	for _, off := range offsets {
		a.Push(marker).Push(off).Op(vm.MSTORE)
	}
	a.Return(0, size)
	b := program.New().Push(offsets[0]).Op(vm.MLOAD)
	for _, off := range offsets[1:] {
		b.Push(off).Op(vm.MLOAD).Op(vm.OR)
	}
	b.Push0().Op(vm.MSTORE).Return(0, 32)
	addrA := accounts.InternAddress(common.HexToAddress("0xa1"))
	addrB := accounts.InternAddress(common.HexToAddress("0xb1"))
	c := program.New().StaticCall(nil, addrA.Value(), 0, 0, 0, 0).Op(vm.POP).
		Push(32).Push(offsets[1]).Push(32).Op(vm.RETURNDATACOPY).
		StaticCall(nil, addrB.Value(), 0, 0, 0, 32).Op(vm.POP).
		Return(0, 64)
	markerWord := uint256.NewInt(marker).Bytes32()
	want := append(make([]byte, 32), markerWord[:]...)

	var kept []byte
	keepOutput := &tracing.Hooks{OnExit: func(_ int, output []byte, _ uint64, _ error, _ bool) {
		if len(output) == size {
			kept = output
		}
	}}
	for _, tc := range []struct {
		name  string
		hooks *tracing.Hooks
	}{
		{"no tracer", nil},
		{"exit hook keeps output", keepOutput},
		{"struct logger", logger.NewStructLogger(&logger.LogConfig{}).Hooks()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			statedb := state.New(state.NewNoopReader())
			defer statedb.Close()
			caller := accounts.InternAddress(common.HexToAddress("0xc1"))
			for addr, code := range map[accounts.Address][]byte{addrA: a.Bytes(), addrB: b.Bytes(), caller: c.Bytes()} {
				require.NoError(t, statedb.SetCode(addr, code, tracing.CodeChangeUnspecified))
			}
			kept = nil
			out, _, err := Call(caller, nil, &Config{State: statedb, EVMConfig: vm.Config{Tracer: tc.hooks}})
			require.NoError(t, err)
			require.Equal(t, want, out)
			if tc.hooks == keepOutput {
				require.Len(t, kept, size)
				for _, off := range offsets {
					require.Equal(t, markerWord[:], kept[off:off+32], "kept output at %d", off)
				}
			}
		})
	}
}

// A system call runs without Prepare and keeps its output, as the EIP-7002 requests do.
func TestCallWithoutPrepareGetsItsOwnOutput(t *testing.T) {
	t.Parallel()
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	address := accounts.InternAddress(common.HexToAddress("0xaa"))
	require.NoError(t, statedb.SetCode(address, returnCalldata32, tracing.CodeChangeUnspecified))
	cfg := &Config{State: statedb}
	first, second := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)

	out, _, err := Call(address, first, cfg)
	require.NoError(t, err)
	_, _, _, err = NewEnv(cfg).Call(cfg.Origin, address, second, mdgas.MdGas{Execution: cfg.GasLimit}, uint256.Int{}, false)
	require.NoError(t, err)
	require.Equal(t, first, out)
}

func TestTopLevelStaticCallKeepsEarlierOutput(t *testing.T) {
	t.Parallel()
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	address := accounts.InternAddress(common.HexToAddress("0xaa"))
	require.NoError(t, statedb.SetCode(address, returnCalldata32, tracing.CodeChangeUnspecified))
	cfg := &Config{State: statedb}
	setDefaults(cfg)
	evm := NewEnv(cfg)
	statedb.Prepare(evm.ChainRules(), cfg.Origin, cfg.Coinbase, address, nil, nil)
	gas := mdgas.MdGas{Execution: cfg.GasLimit}
	first, second := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	a, _, _, err := evm.Call(cfg.Origin, address, first, gas, uint256.Int{}, false)
	require.NoError(t, err)
	b, _, _, err := evm.StaticCall(cfg.Origin, address, second, gas)
	require.NoError(t, err)
	require.Equal(t, second, b)
	require.Equal(t, first, a)
}

func TestCreatedCodeOutlivesNextTransaction(t *testing.T) {
	t.Parallel()
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	address := accounts.InternAddress(common.HexToAddress("0xaa"))
	require.NoError(t, statedb.SetCode(address, returnCalldata32, tracing.CodeChangeUnspecified))
	cfg := &Config{State: statedb}
	setDefaults(cfg)
	vmenv := NewEnv(cfg)
	rules := vmenv.ChainRules()
	gas := mdgas.MdGas{Execution: cfg.GasLimit}
	code := bytes.Repeat([]byte{1}, 32)
	initCode := append(append([]byte{byte(vm.PUSH32)}, code...),
		byte(vm.PUSH1), 0, byte(vm.MSTORE), byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN))

	statedb.Prepare(rules, cfg.Origin, cfg.Coinbase, address, vm.ActivePrecompiles(rules), nil)
	_, _, _, err := vmenv.Call(cfg.Origin, address, nil, gas, uint256.Int{}, false)
	require.NoError(t, err)
	statedb.Prepare(rules, cfg.Origin, cfg.Coinbase, accounts.NilAddress, vm.ActivePrecompiles(rules), nil)
	deployed, created, _, _, err := vmenv.Create(cfg.Origin, initCode, gas, uint256.Int{}, nil, false)
	require.NoError(t, err)
	reader := vm.NewContract(cfg.Origin, address, uint256.Int{})
	reader.Code = returnCalldata32
	_, _, _, err = vmenv.Run(*reader, gas, nil, true)
	require.NoError(t, err)
	require.Equal(t, code, deployed)
	_, _, err = Call(address, bytes.Repeat([]byte{2}, 32), cfg)
	require.NoError(t, err)

	got, err := statedb.GetCode(created)
	require.NoError(t, err)
	require.Equal(t, code, got)
}

func TestInnerCreatedCodeOutlivesNextCall(t *testing.T) {
	t.Parallel()
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	callee := common.HexToAddress("0xaa")
	factory := accounts.InternAddress(common.HexToAddress("0xbb"))
	code := bytes.Repeat([]byte{1}, 32)
	require.NoError(t, statedb.SetCode(accounts.InternAddress(callee), returnCalldata32, tracing.CodeChangeUnspecified))
	require.NoError(t, statedb.SetCode(factory, program.New().
		Create2(program.New().ReturnData(code).Bytes(), 0).
		Mstore(bytes.Repeat([]byte{2}, 32), 0).
		Call(nil, callee, 0, 0, 32, 0, 32).Op(vm.POP).
		Push(0).Op(vm.MSTORE).Return(0, 32).Bytes(), tracing.CodeChangeUnspecified))

	ret, _, err := Call(factory, nil, &Config{State: statedb})
	require.NoError(t, err)
	got, err := statedb.GetCode(accounts.InternAddress(common.BytesToAddress(ret)))
	require.NoError(t, err)
	require.Equal(t, code, got)
}

// A tracer that never sees call outputs must not turn off the identity output buffer.
func TestIdentityReusesOutputBufferUnderEnterTracer(t *testing.T) {
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	address := accounts.InternAddress(common.HexToAddress("0xaa"))
	const calls = 100
	p := program.New().Mstore([]byte{1}, 1024)
	for range calls {
		p.StaticCall(nil, 0x4, 0, 1024, 0, 0).Op(vm.POP)
	}
	require.NoError(t, statedb.SetCode(address, p.Bytes(), tracing.CodeChangeUnspecified))
	cfg := &Config{State: statedb}
	cfg.EVMConfig.Tracer = &tracing.Hooks{OnEnterV2: func(int, byte, accounts.Address, accounts.Address, bool, []byte, mdgas.MdGas, uint256.Int, []byte) {}}

	allocs := testing.AllocsPerRun(3, func() {
		_, _, err := Call(address, nil, cfg)
		require.NoError(t, err)
	})
	require.Less(t, allocs, float64(calls))
}

// An identity call with too little gas fails on the buffer-reusing path too.
func TestIdentityOutOfGasFails(t *testing.T) {
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	address := accounts.InternAddress(common.HexToAddress("0xaa"))
	// 1024 bytes cost 15 + 3*32 = 111 gas; 50 is not enough.
	p := program.New().Mstore([]byte{1}, 1024).
		StaticCall(uint256.NewInt(50), 0x4, 0, 1024, 0, 0).
		Push0().Op(vm.MSTORE).Return(0, 32)
	require.NoError(t, statedb.SetCode(address, p.Bytes(), tracing.CodeChangeUnspecified))
	ret, _, err := Call(address, nil, &Config{State: statedb})
	require.NoError(t, err)
	require.Equal(t, make([]byte, 32), ret, "STATICCALL to identity with too little gas must return 0")
}

// The identity output must not change when the caller later overwrites the input memory.
func TestIdentityReturnDataOutlivesInputMemory(t *testing.T) {
	t.Parallel()
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	address := accounts.InternAddress(common.HexToAddress("0xaa"))
	input := bytes.Repeat([]byte{1}, 32)
	require.NoError(t, statedb.SetCode(address, program.New().
		Mstore(input, 0).
		StaticCall(nil, 0x4, 0, 32, 0, 0).Op(vm.POP).
		Mstore(bytes.Repeat([]byte{2}, 32), 0).
		Push(32).Push(0).Push(32).Op(vm.RETURNDATACOPY).
		Return(32, 32).Bytes(), tracing.CodeChangeUnspecified))

	ret, _, err := Call(address, nil, &Config{State: statedb})
	require.NoError(t, err)
	require.Equal(t, input, ret)
}

func TestCreateInsufficientBalanceLeavesGasUntouched(t *testing.T) {
	t.Parallel()
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	const gasLimit = uint64(500_000)
	_, _, gasRemaining, err := Create(
		[]byte{byte(vm.STOP)},
		&Config{
			GasLimit: gasLimit,
			Value:    *uint256.NewInt(1),
			State:    statedb,
		},
	)
	require.ErrorIs(t, err, vm.ErrInsufficientBalance)
	require.Equal(t, mdgas.MdGas{Execution: gasLimit}, gasRemaining)
}

func TestCreateInsufficientBalancePreservesPreAmsterdamTrace(t *testing.T) {
	t.Parallel()
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	var entered []byte
	exited := 0
	hooks := &tracing.Hooks{
		OnEnter: func(_ int, typ byte, _, _ accounts.Address, _ bool, _ []byte, _ uint64, _ uint256.Int, _ []byte) {
			entered = append(entered, typ)
		},
		OnExit: func(_ int, _ []byte, _ uint64, _ error, _ bool) {
			exited++
		},
	}
	_, _, _, err := Create(
		[]byte{byte(vm.STOP)},
		&Config{
			ChainConfig: chain.TestChainOsakaConfig,
			EVMConfig:   vm.Config{Tracer: hooks},
			GasLimit:    500_000,
			Value:       *uint256.NewInt(1),
			State:       statedb,
		},
	)
	require.ErrorIs(t, err, vm.ErrInsufficientBalance)
	require.Equal(t, []byte{byte(vm.CREATE)}, entered)
	require.Equal(t, 1, exited)
}

func TestCreateRuntimeOutOfGasEmitsCallGasChanges(t *testing.T) {
	t.Parallel()
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	type gasChange struct {
		old    uint64
		new    uint64
		reason tracing.GasChangeReason
	}
	var gasChanges []gasChange
	hooks := &tracing.Hooks{
		OnGasChange: func(old, newGas uint64, reason tracing.GasChangeReason) {
			if reason == tracing.GasChangeCallInitialBalance || reason == tracing.GasChangeCallFailedExecution {
				gasChanges = append(gasChanges, gasChange{old: old, new: newGas, reason: reason})
			}
		},
	}
	gasLimit := uint64(params.StateGasNewAccount - 1)
	_, _, _, err := Create(
		[]byte{byte(vm.STOP)},
		&Config{
			EVMConfig: vm.Config{Tracer: hooks},
			GasLimit:  gasLimit,
			State:     statedb,
		},
	)
	require.ErrorIs(t, err, vm.ErrRuntimeOutOfGas)
	require.Equal(
		t,
		[]gasChange{
			{old: 0, new: gasLimit, reason: tracing.GasChangeCallInitialBalance},
			{old: gasLimit, new: 0, reason: tracing.GasChangeCallFailedExecution},
		},
		gasChanges,
	)
}

func TestCallChargesAmsterdamNewAccountStateGas(t *testing.T) {
	t.Parallel()

	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, domains := temporaltest.NewTestTxSD(t, db)
	statedb := state.New(state.NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
	defer statedb.Close()

	sender := accounts.InternAddress(common.HexToAddress("0x1000"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2000"))
	value := uint256.NewInt(1)
	require.NoError(t, statedb.SetBalance(sender, *value, tracing.BalanceChangeUnspecified))

	const gasLimit = uint64(500_000)
	_, gasRemaining, err := Call(recipient, nil, &Config{
		ChainConfig: chain.AllProtocolChanges,
		Origin:      sender,
		GasLimit:    gasLimit,
		Value:       *value,
		State:       statedb,
	})
	require.NoError(t, err)
	require.Equal(t, mdgas.MdGas{Execution: gasLimit - params.StateGasNewAccount}, gasRemaining)
}

func TestCallChargesAmsterdamDelegationTargetAccess(t *testing.T) {
	t.Parallel()

	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, domains := temporaltest.NewTestTxSD(t, db)
	statedb := state.New(state.NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
	defer statedb.Close()

	recipient := accounts.InternAddress(common.HexToAddress("0x2000"))
	delegatedTo := accounts.InternAddress(common.HexToAddress("0x3000"))
	require.NoError(t, statedb.SetCode(recipient, types.AddressToDelegation(delegatedTo), tracing.CodeChangeUnspecified))
	require.NoError(t, statedb.SetCode(delegatedTo, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))

	const gasLimit = uint64(100_000)
	_, gasRemaining, err := Call(recipient, nil, &Config{
		ChainConfig: chain.AllProtocolChanges,
		GasLimit:    gasLimit,
		State:       statedb,
	})
	require.NoError(t, err)
	require.Equal(t, mdgas.MdGas{Execution: gasLimit - params.ColdAccountAccessCostEIP8038}, gasRemaining)
	require.True(t, statedb.AddressInAccessList(delegatedTo))
}

func TestCallWarmsPragueDelegationTarget(t *testing.T) {
	t.Parallel()

	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, domains := temporaltest.NewTestTxSD(t, db)
	statedb := state.New(state.NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
	defer statedb.Close()

	recipient := accounts.InternAddress(common.HexToAddress("0x2000"))
	delegatedTo := accounts.InternAddress(common.HexToAddress("0x3000"))
	require.NoError(t, statedb.SetCode(recipient, types.AddressToDelegation(delegatedTo), tracing.CodeChangeUnspecified))
	require.NoError(t, statedb.SetCode(delegatedTo, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))

	_, _, err := Call(recipient, nil, &Config{
		ChainConfig: chain.TestChainOsakaConfig,
		GasLimit:    100_000,
		State:       statedb,
	})
	require.NoError(t, err)
	require.True(t, statedb.AddressInAccessList(delegatedTo))
}

func TestDelegationDesignatorIsFollowedOnlyFromPrague(t *testing.T) {
	t.Parallel()

	cancun := chain.TestChainOsakaConfig.Copy()
	cancun.PragueTime = nil
	cancun.OsakaTime = nil

	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2000"))
	delegatedTo := accounts.InternAddress(common.HexToAddress("0x3000"))
	one := common.LeftPadBytes([]byte{1}, 32)
	const gasLimit = uint64(1_000_000)
	childGas := uint256.NewInt(0x10000)

	newState := func(t *testing.T, callerCode []byte) *state.TransactionState {
		statedb := state.New(state.NewNoopReader())
		t.Cleanup(statedb.Close)
		require.NoError(t, statedb.SetCode(recipient, types.AddressToDelegation(delegatedTo), tracing.CodeChangeUnspecified))
		require.NoError(t, statedb.SetCode(delegatedTo, program.New().Push(1).Push(0).Op(vm.MSTORE).Return(0, 32).Bytes(), tracing.CodeChangeUnspecified))
		if callerCode != nil {
			require.NoError(t, statedb.SetCode(caller, callerCode, tracing.CodeChangeUnspecified))
		}
		return statedb
	}

	calls := map[string]*program.Program{
		"CALL":         program.New().Call(childGas, recipient.Value(), 0, 0, 0, 0, 0),
		"CALLCODE":     program.New().CallCode(childGas, recipient.Value(), 0, 0, 0, 0, 0),
		"DELEGATECALL": program.New().DelegateCall(childGas, recipient.Value(), 0, 0, 0, 0),
		"STATICCALL":   program.New().StaticCall(childGas, recipient.Value(), 0, 0, 0, 0),
	}

	for _, tc := range []struct {
		name   string
		config *chain.Config
		prague bool
	}{
		{"cancun", cancun, false},
		{"prague", chain.TestChainOsakaConfig, true},
	} {
		t.Run(tc.name+"/top-level", func(t *testing.T) {
			t.Parallel()
			ret, gasRemaining, err := Call(recipient, nil, &Config{ChainConfig: tc.config, GasLimit: gasLimit, State: newState(t, nil)})
			if tc.prague {
				require.NoError(t, err)
				require.Equal(t, one, ret)
				return
			}
			require.ErrorIs(t, err, &vm.ErrInvalidOpCode{})
			require.Empty(t, ret)
			require.Equal(t, mdgas.MdGas{}, gasRemaining)
		})
		for op, call := range calls {
			t.Run(tc.name+"/"+op, func(t *testing.T) {
				t.Parallel()
				var childGasUsed uint64
				var childErr error
				hooks := &tracing.Hooks{
					OnExit: func(depth int, _ []byte, gasUsed uint64, err error, _ bool) {
						if depth == 1 {
							childGasUsed, childErr = gasUsed, err
						}
					},
				}
				callerCode := program.New().Append(call.Bytes()).Push(0).Op(vm.MSTORE).Return(0, 32).Bytes()
				ret, _, err := Call(caller, nil, &Config{
					ChainConfig: tc.config,
					GasLimit:    gasLimit,
					State:       newState(t, callerCode),
					EVMConfig:   vm.Config{Tracer: hooks},
				})
				require.NoError(t, err)
				if tc.prague {
					require.NoError(t, childErr)
					require.Equal(t, one, ret)
					return
				}
				require.ErrorIs(t, childErr, &vm.ErrInvalidOpCode{})
				require.Equal(t, childGas.Uint64(), childGasUsed)
				require.Equal(t, make([]byte, 32), ret)
			})
		}
	}
}

func fakeHeader(n uint64, parentHash common.Hash) *types.Header {
	return &types.Header{
		Coinbase:   common.HexToAddress("0x00000000000000000000000000000000deadbeef"),
		Number:     *uint256.NewInt(n),
		ParentHash: parentHash,
		Time:       n,
		Nonce:      types.BlockNonce{0x1},
		Extra:      []byte{},
		GasLimit:   100000,
	}
}

type dummyChain struct {
	counter int
}

// Engine retrieves the chain's rules engine.
func (d *dummyChain) Engine() rules.Engine {
	return nil
}

// GetHeader returns the hash corresponding to their hash.
func (d *dummyChain) GetHeader(h common.Hash, n uint64) (*types.Header, error) {
	d.counter++
	parentHash := common.Hash{}
	s := common.LeftPadBytes(new(big.Int).SetUint64(n-1).Bytes(), 32)
	copy(parentHash[:], s)

	// parentHash := common.Hash{byte(n - 1)}
	// fmt.Printf("GetHeader(%x, %d) => header with parent %x\n", h, n, parentHash)
	return fakeHeader(n, parentHash), nil
}

// TestBlockhash tests the blockhash operation. It's a bit special, since it internally
// requires access to a chain reader.
func TestBlockhash(t *testing.T) {
	t.Parallel()
	// Current head
	n := uint64(1000)
	parentHash := common.Hash{}
	s := common.LeftPadBytes(new(big.Int).SetUint64(n-1).Bytes(), 32)
	copy(parentHash[:], s)
	header := fakeHeader(n, parentHash)

	// This is the contract we're using. It requests the blockhash for current num (should be all zeroes),
	// then iteratively fetches all blockhashes back to n-260.
	// It returns
	// 1. the first (should be zero)
	// 2. the second (should be the parent hash)
	// 3. the last non-zero hash
	// By making the chain reader return hashes which correlate to the number, we can
	// verify that it obtained the right hashes where it should

	/*

		pragma solidity ^0.5.3;
		contract Hasher{

			function test() public view returns (bytes32, bytes32, bytes32){
				uint256 x = block.number;
				bytes32 first;
				bytes32 last;
				bytes32 zero;
				zero = blockhash(x); // Should be zeroes
				first = blockhash(x-1);
				for(uint256 i = 2 ; i < 260; i++){
					bytes32 hash = blockhash(x - i);
					if (uint256(hash) != 0){
						last = hash;
					}
				}
				return (zero, first, last);
			}
		}

	*/
	// The contract above
	data := common.Hex2Bytes("6080604052348015600f57600080fd5b50600436106045576000357c010000000000000000000000000000000000000000000000000000000090048063f8a8fd6d14604a575b600080fd5b60506074565b60405180848152602001838152602001828152602001935050505060405180910390f35b600080600080439050600080600083409050600184034092506000600290505b61010481101560c35760008186034090506000816001900414151560b6578093505b5080806001019150506094565b508083839650965096505050505090919256fea165627a7a72305820462d71b510c1725ff35946c20b415b0d50b468ea157c8c77dff9466c9cb85f560029")
	// The method call to 'test()'
	input := common.Hex2Bytes("f8a8fd6d")
	chain := &dummyChain{}
	cfg := &Config{
		GetHashFn:   protocol.GetHashFn(header, chain.GetHeader),
		BlockNumber: header.Number.Uint64(),
	}
	setDefaults(cfg)
	pragueTime := uint64(1)
	cfg.ChainConfig.PragueTime = &pragueTime
	ret, _, err := Execute(data, input, cfg)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if len(ret) != 96 {
		t.Fatalf("expected returndata to be 96 bytes, got %d", len(ret))
	}

	zero := new(big.Int).SetBytes(ret[0:32])
	first := new(big.Int).SetBytes(ret[32:64])
	last := new(big.Int).SetBytes(ret[64:96])
	if zero.Sign() != 0 {
		t.Fatalf("expected zeroes, got %x", ret[0:32])
	}
	if first.Uint64() != 999 {
		t.Fatalf("second block should be 999, got %d (%x)", first, ret[32:64])
	}
	if last.Uint64() != 744 {
		t.Fatalf("last block should be 744, got %d (%x)", last, ret[64:96])
	}
	if exp, got := 255, chain.counter; exp != got {
		t.Errorf("suboptimal; too much chain iteration, expected %d, got %d", exp, got)
	}
}

// TestEip2929Cases contains various testcases that are used for
// EIP-2929 about gas repricings
func TestEip2929Cases(t *testing.T) {
	id := 1
	prettyPrint := func(code []byte) {
		instrs := make([]string, 0)
		it := asm.NewInstructionIterator(code)
		for it.Next() {
			if it.Arg() != nil && 0 < len(it.Arg()) {
				instrs = append(instrs, fmt.Sprintf("%v 0x%x", it.Op(), it.Arg()))
			} else {
				instrs = append(instrs, fmt.Sprintf("%v", it.Op()))
			}
		}
		ops := strings.Join(instrs, ", ")
		// fmt.Printf("### Case %d\n\n", id)
		// fmt.Printf("%v\n\nBytecode: \n```\n0x%x\n```\nOperations: \n```\n%v\n```\n\n",
		//	comment,
		//	code, ops)
		_ = ops
		id++
		cfg := &Config{
			EVMConfig: vm.Config{
				Tracer:    logger.NewStructLogger(nil).Hooks(),
				ExtraEips: []int{2929},
			},
		}
		setDefaults(cfg)
		//nolint:errcheck
		Execute(code, nil, cfg)
	}

	{ // First eip testcase
		code := []byte{
			// Three checks against a precompile
			byte(vm.PUSH1), 1, byte(vm.EXTCODEHASH), byte(vm.POP),
			byte(vm.PUSH1), 2, byte(vm.EXTCODESIZE), byte(vm.POP),
			byte(vm.PUSH1), 3, byte(vm.BALANCE), byte(vm.POP),
			// Three checks against a non-precompile
			byte(vm.PUSH1), 0xf1, byte(vm.EXTCODEHASH), byte(vm.POP),
			byte(vm.PUSH1), 0xf2, byte(vm.EXTCODESIZE), byte(vm.POP),
			byte(vm.PUSH1), 0xf3, byte(vm.BALANCE), byte(vm.POP),
			// Same three checks (should be cheaper)
			byte(vm.PUSH1), 0xf2, byte(vm.EXTCODEHASH), byte(vm.POP),
			byte(vm.PUSH1), 0xf3, byte(vm.EXTCODESIZE), byte(vm.POP),
			byte(vm.PUSH1), 0xf1, byte(vm.BALANCE), byte(vm.POP),
			// Check the origin, and the 'this'
			byte(vm.ORIGIN), byte(vm.BALANCE), byte(vm.POP),
			byte(vm.ADDRESS), byte(vm.BALANCE), byte(vm.POP),

			byte(vm.STOP),
		}
		prettyPrint(code)
	}

	{ // EXTCODECOPY
		code := []byte{
			// extcodecopy( 0xff,0,0,0,0)
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, // length, codeoffset, memoffset
			byte(vm.PUSH1), 0xff, byte(vm.EXTCODECOPY),
			// extcodecopy( 0xff,0,0,0,0)
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, // length, codeoffset, memoffset
			byte(vm.PUSH1), 0xff, byte(vm.EXTCODECOPY),
			// extcodecopy( this,0,0,0,0)
			byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, byte(vm.PUSH1), 0x00, // length, codeoffset, memoffset
			byte(vm.ADDRESS), byte(vm.EXTCODECOPY),

			byte(vm.STOP),
		}
		prettyPrint(code)
	}

	{ // SLOAD + SSTORE
		code := []byte{
			// Add slot `0x1` to access list
			byte(vm.PUSH1), 0x01, byte(vm.SLOAD), byte(vm.POP), // SLOAD( 0x1) (add to access list)
			// Write to `0x1` which is already in access list
			byte(vm.PUSH1), 0x11, byte(vm.PUSH1), 0x01, byte(vm.SSTORE), // SSTORE( loc: 0x01, val: 0x11)
			// Write to `0x2` which is not in access list
			byte(vm.PUSH1), 0x11, byte(vm.PUSH1), 0x02, byte(vm.SSTORE), // SSTORE( loc: 0x02, val: 0x11)
			// Write again to `0x2`
			byte(vm.PUSH1), 0x11, byte(vm.PUSH1), 0x02, byte(vm.SSTORE), // SSTORE( loc: 0x02, val: 0x11)
			// Read slot in access list (0x2)
			byte(vm.PUSH1), 0x02, byte(vm.SLOAD), // SLOAD( 0x2)
			// Read slot in access list (0x1)
			byte(vm.PUSH1), 0x01, byte(vm.SLOAD), // SLOAD( 0x1)
		}
		prettyPrint(code)
	}
	{ // Call variants
		code := []byte{
			// identity precompile
			byte(vm.PUSH1), 0x0, byte(vm.DUP1), byte(vm.DUP1), byte(vm.DUP1), byte(vm.DUP1),
			byte(vm.PUSH1), 0x04, byte(vm.PUSH1), 0x0, byte(vm.CALL), byte(vm.POP),

			// random account - call 1
			byte(vm.PUSH1), 0x0, byte(vm.DUP1), byte(vm.DUP1), byte(vm.DUP1), byte(vm.DUP1),
			byte(vm.PUSH1), 0xff, byte(vm.PUSH1), 0x0, byte(vm.CALL), byte(vm.POP),

			// random account - call 2
			byte(vm.PUSH1), 0x0, byte(vm.DUP1), byte(vm.DUP1), byte(vm.DUP1), byte(vm.DUP1),
			byte(vm.PUSH1), 0xff, byte(vm.PUSH1), 0x0, byte(vm.STATICCALL), byte(vm.POP),
		}
		prettyPrint(code)
	}
}

// TestCreate2CollisionWithEIP7702Delegation verifies that CREATE2 to an address
// with an EIP-7702 delegation designator triggers ErrContractAddressCollision,
// matching geth's behavior. The delegation designator (0xef0100 ++ address) is
// non-empty code and must be treated as an occupied account.
// See https://github.com/ethereum-bounty/erigon/issues/2
func TestCreate2CollisionWithEIP7702Delegation(t *testing.T) {
	t.Parallel()

	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, domains := temporaltest.NewTestTxSD(t, db)
	statedb := state.New(state.NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
	defer statedb.Close()

	sender := accounts.InternAddress(common.HexToAddress("0x1234"))
	require.NoError(t, statedb.CreateAccount(sender, true))
	require.NoError(t, statedb.AddBalance(sender, *uint256.NewInt(1e18), tracing.BalanceChangeUnspecified))

	// Initcode that just returns empty runtime code (PUSH1 0, PUSH1 0, RETURN).
	initcode := []byte{byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.RETURN)}

	// Compute the CREATE2 target address: keccak256(0xff ++ factory ++ salt ++ keccak256(initcode))[12:]
	salt := uint256.NewInt(0)
	factoryAddr := common.HexToAddress("0xfac0")
	create2Addr := types.CreateAddress2(factoryAddr, salt.Bytes32(), accounts.InternCodeHash(crypto.Keccak256Hash(initcode)))
	delegatedAddr := accounts.InternAddress(create2Addr)

	// Set an EIP-7702 delegation on the target address (points to some arbitrary empty account).
	delegationTarget := common.HexToAddress("0xdead")
	delegationCode := types.AddressToDelegation(accounts.InternAddress(delegationTarget))
	require.NoError(t, statedb.CreateAccount(delegatedAddr, true))
	require.NoError(t, statedb.SetCode(delegatedAddr, delegationCode, tracing.CodeChangeUnspecified))

	// Build a factory contract that executes CREATE2 with the initcode and salt=0.
	// The factory is placed at factoryAddr.
	factory := program.New()
	factory.Create2(initcode, salt)
	// Push the result to storage slot 0 for inspection.
	factory.Push(0).Op(vm.SSTORE)

	require.NoError(t, statedb.CreateAccount(accounts.InternAddress(factoryAddr), true))
	require.NoError(t, statedb.SetCode(accounts.InternAddress(factoryAddr), factory.Bytes(), tracing.CodeChangeUnspecified))

	cfg := &Config{
		State:  statedb,
		Origin: sender,
	}

	_, _, err := Call(accounts.InternAddress(factoryAddr), nil, cfg)
	require.NoError(t, err) // the CALL itself succeeds; CREATE2 failure is internal

	// The CREATE2 should have failed (collision), so the factory's SSTORE
	// should have stored the zero address (CREATE2 returns 0 on failure).
	val, err := statedb.GetState(accounts.InternAddress(factoryAddr), accounts.StorageKey{})
	require.NoError(t, err)
	require.True(t, val.IsZero(), "CREATE2 should have returned 0 (collision), but got %x", val)

	// Also verify that the delegation code on the target address is still intact.
	code, err := statedb.GetCode(delegatedAddr)
	require.NoError(t, err)
	require.Equal(t, delegationCode, code, "delegation code should be unchanged")
}

// TestCreateCollisionWithEIP7702Delegation verifies that CREATE (not just CREATE2)
// also collides with an EIP-7702 delegated account.
func TestCreateCollisionWithEIP7702Delegation(t *testing.T) {
	t.Parallel()

	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, domains := temporaltest.NewTestTxSD(t, db)
	statedb := state.New(state.NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
	defer statedb.Close()

	sender := accounts.InternAddress(common.HexToAddress("0x1234"))
	require.NoError(t, statedb.CreateAccount(sender, true))
	require.NoError(t, statedb.AddBalance(sender, *uint256.NewInt(1e18), tracing.BalanceChangeUnspecified))

	// Initcode that returns empty runtime code.
	initcode := []byte{byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.RETURN)}

	// Compute the CREATE target address: keccak256(rlp([factory, nonce]))[12:]
	// Factory nonce starts at 1 (after SpuriousDragon sets it during create).
	// But for the factory contract already deployed, its nonce is 0 initially;
	// CREATE uses current nonce then increments. So target = CreateAddress(factory, 1)
	// because the factory itself has nonce=1 set by SpuriousDragon during deployment.
	// We'll use a simpler approach: just precompute and set delegation on the target.
	factoryAddr := common.HexToAddress("0xfac1")
	factoryAcct := accounts.InternAddress(factoryAddr)

	// Factory nonce will be 1 (set by SpuriousDragon on CreateAccount).
	// CREATE uses nonce of the calling contract. The factory already exists with nonce=0.
	// EVM increments nonce before CREATE, but here the factory's nonce is 0.
	// Actually in the EVM, CREATE does: target = CreateAddress(caller, callerNonce), then increments.
	// Since our factory is pre-deployed with nonce 0, CREATE target = CreateAddress(factoryAddr, 0).
	createAddr := types.CreateAddress(factoryAddr, 0)
	delegatedAddr := accounts.InternAddress(createAddr)

	// Set an EIP-7702 delegation on the target address.
	delegationTarget := common.HexToAddress("0xdead")
	delegationCode := types.AddressToDelegation(accounts.InternAddress(delegationTarget))
	require.NoError(t, statedb.CreateAccount(delegatedAddr, true))
	require.NoError(t, statedb.SetCode(delegatedAddr, delegationCode, tracing.CodeChangeUnspecified))

	// Build a factory that executes CREATE with the initcode.
	factory := program.New()
	factory.MstoreSmall(initcode, 0)
	factory.Push(len(initcode)). // size
					Push(32 - len(initcode)). // offset (right-aligned in the 32-byte word)
					Push(0).                  // value
					Op(vm.CREATE)
	factory.Push(0).Op(vm.SSTORE) // store result in slot 0

	require.NoError(t, statedb.CreateAccount(factoryAcct, true))
	require.NoError(t, statedb.SetCode(factoryAcct, factory.Bytes(), tracing.CodeChangeUnspecified))

	cfg := &Config{
		State:  statedb,
		Origin: sender,
	}

	_, _, err := Call(factoryAcct, nil, cfg)
	require.NoError(t, err)

	// CREATE should have failed (collision), returning 0.
	val, err := statedb.GetState(factoryAcct, accounts.StorageKey{})
	require.NoError(t, err)
	require.True(t, val.IsZero(), "CREATE should have returned 0 (collision), but got %x", val)
}

// TestGasTracingNoUnderflowOnStateGas verifies that the OnGasChange tracer
// callback receives correct (non-underflowing) gas values when an opcode
// charges state gas under EIP-8037 multi-dimensional gas (Amsterdam rules).
//
// The bug: the interpreter accumulated both execution and state dynamic gas into
// a single `cost` variable, then computed `gasCopy - cost` for the tracer
// callback. Because `gasCopy` only captured execution gas, the subtraction
// underflowed when state gas was non-zero (e.g. SSTORE creating a new slot).
func TestGasTracingNoUnderflowOnStateGas(t *testing.T) {
	t.Parallel()

	// Track all OnGasChange calls and check for underflow.
	type gasChange struct {
		oldGas uint64
		newGas uint64
		reason tracing.GasChangeReason
	}
	var gasChanges []gasChange

	hooks := &tracing.Hooks{
		OnGasChange: func(old, newGas uint64, reason tracing.GasChangeReason) {
			gasChanges = append(gasChanges, gasChange{old, newGas, reason})
			// The key invariant: new gas must never exceed old gas for a
			// consumption event (GasChangeCallOpCode). A uint64 underflow
			// would produce a very large value.
			if reason == tracing.GasChangeCallOpCode && newGas > old {
				t.Errorf("OnGasChange underflow: old=%d new=%d reason=%s", old, newGas, reason)
			}
		},
	}

	// Build bytecode: SSTORE(slot=0, value=1) then STOP.
	// Under Amsterdam with an empty slot this triggers state gas.
	code := []byte{
		byte(vm.PUSH1), 1, // value = 1
		byte(vm.PUSH1), 0, // slot = 0
		byte(vm.SSTORE), // creates new slot -> charges state gas
		byte(vm.STOP),
	}

	cfg := &Config{
		EVMConfig: vm.Config{Tracer: hooks},
		GasLimit:  10_000_000,
	}

	_, _, err := Execute(code, nil, cfg)
	require.NoError(t, err)

	// Verify we actually observed at least one GasChangeCallOpCode event
	// (the SSTORE should have triggered it).
	found := false
	for _, gc := range gasChanges {
		if gc.reason == tracing.GasChangeCallOpCode {
			found = true
			break
		}
	}
	require.True(t, found, "expected at least one GasChangeCallOpCode event from SSTORE")
}

// runZeroValueSystemCall executes a zero-value system call (caller =
// SystemAddress) to a trivial contract and returns the state, the call-level
// BAL and the balance-change tracer events seen on SystemAddress.
func runZeroValueSystemCall(t *testing.T, aura bool) (*state.TransactionState, types.BlockAccessList, int) {
	t.Helper()

	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, domains := temporaltest.NewTestTxSD(t, db)
	statedb := state.New(state.NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
	t.Cleanup(statedb.Close)

	systemAddr := params.SystemAddress
	target := accounts.InternAddress(common.HexToAddress("0xbeef"))

	// Deploy a trivial contract at the target that returns 0x42.
	require.NoError(t, statedb.CreateAccount(target, true))
	require.NoError(t, statedb.SetCode(target, []byte{
		byte(vm.PUSH1), 0x42,
		byte(vm.PUSH1), 0,
		byte(vm.MSTORE),
		byte(vm.PUSH1), 32,
		byte(vm.PUSH1), 0,
		byte(vm.RETURN),
	}, tracing.CodeChangeUnspecified))

	balChanges := 0
	hooks := &tracing.Hooks{
		OnBalanceChange: func(addr accounts.Address, prev, newBal uint256.Int, reason tracing.BalanceChangeReason) {
			if addr == systemAddr {
				balChanges++
			}
		},
	}

	cfg := &Config{
		State:     statedb,
		Origin:    systemAddr,
		EVMConfig: vm.Config{Tracer: hooks},
		GasLimit:  10_000_000,
	}
	setDefaults(cfg)
	if aura {
		cfg.ChainConfig.Aura = &chain.AuRaConfig{}
	}

	vmenv := NewEnv(cfg)
	rules := vmenv.ChainRules()
	require.Equal(t, aura, rules.IsAura)
	statedb.Prepare(rules, systemAddr, cfg.Coinbase, target, vm.ActivePrecompiles(rules), nil)

	ret, _, _, err := vmenv.Call(
		systemAddr,
		target,
		nil,
		mdgas.SplitTxnGasLimit(cfg.GasLimit, 0, rules, false),
		uint256.Int{}, // value = 0
		false,
	)
	require.NoError(t, err)

	// The contract should have returned 0x42.
	require.Equal(t, 32, len(ret))
	require.Equal(t, byte(0x42), ret[31])

	b := state.NewBlockAccessListBuilder()
	b.AddAt(statedb.Version().TxIndex, *statedb.Reads(), statedb.Writes())
	return statedb, b.Build(), balChanges
}

// TestSystemCallZeroValueSkipsTransferChecks verifies that a system call
// (caller = SystemAddress, value = 0) does not access its caller: SYSTEM_ADDRESS
// is neither created nor recorded in the BAL (EIP-7928), and no balance-change
// hooks fire for it.
func TestSystemCallZeroValueSkipsTransferChecks(t *testing.T) {
	t.Parallel()

	statedb, bal, balChanges := runZeroValueSystemCall(t, false)

	exists, err := statedb.Exist(params.SystemAddress)
	require.NoError(t, err)
	require.False(t, exists, "a system call must not create SYSTEM_ADDRESS")

	for _, accountChanges := range bal {
		require.NotEqual(t, params.SystemAddress.Value(), accountChanges.Address,
			"SYSTEM_ADDRESS should be absent from the BAL after a zero-value syscall")
	}
	require.Zero(t, balChanges, "no balance-change events expected for SYSTEM_ADDRESS on zero-value syscall")
}

// TestSystemCallZeroValueTouchesCallerOnAura verifies the Gnosis/AuRa invariant
// (PR 5645, Issue 18276): a zero-value system call still touches SYSTEM_ADDRESS
// so the empty system account exists after the call, without a transfer.
func TestSystemCallZeroValueTouchesCallerOnAura(t *testing.T) {
	t.Parallel()

	statedb, _, balChanges := runZeroValueSystemCall(t, true)

	exists, err := statedb.Exist(params.SystemAddress)
	require.NoError(t, err)
	require.True(t, exists, "SYSTEM_ADDRESS should exist after a zero-value syscall on AuRa")

	empty, err := statedb.Empty(params.SystemAddress)
	require.NoError(t, err)
	require.True(t, empty, "SYSTEM_ADDRESS should remain empty after a zero-value syscall on AuRa")

	require.Zero(t, balChanges, "no balance-change events expected for SYSTEM_ADDRESS on zero-value syscall")
}

// LOG's BlockNumber comes from the EVM context. Entry points that do not set a
// transaction context leave the state's block number at zero, so the opcode
// must not source it from there.
func TestLogBlockNumberFromEVMContext(t *testing.T) {
	t.Parallel()

	cfg := &Config{BlockNumber: 42}
	_, ts, err := Execute([]byte{
		byte(vm.PUSH1), 0,
		byte(vm.PUSH1), 0,
		byte(vm.LOG0),
	}, nil, cfg)

	require.NoError(t, err)

	logs := ts.GetRawLogs(0)
	require.Len(t, logs, 1)
	require.Equal(t, hexutil.Uint64(42), logs[0].BlockNumber)
}

// TestOpcodeMaskFiltersDelivery pins that the interpreter honours a tracer's opcode
// mask: without this, dropping the check in interpreter.go breaks nothing a test sees.
func TestOpcodeMaskFiltersDelivery(t *testing.T) {
	t.Parallel()
	code := []byte{
		byte(vm.PUSH1), 0x00,
		byte(vm.SLOAD),
		byte(vm.PUSH1), 0x00,
		byte(vm.PUSH1), 0x00,
		byte(vm.MSTORE),
		byte(vm.PUSH1), 0x00,
		byte(vm.SLOAD),
		byte(vm.POP),
		byte(vm.STOP),
	}

	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			run := func(mask *tracing.OpcodeMask) []byte {
				var seen []byte
				hooks := &tracing.Hooks{OnOpcodeMask: mask}
				if version == "v2" {
					hooks.OnOpcodeV2 = func(_ uint64, op byte, _ mdgas.MdGas, _ mdgas.MdGasCost, _ tracing.OpContext, _ []byte, _ int, _ error) {
						seen = append(seen, op)
					}
				} else {
					hooks.OnOpcode = func(_ uint64, op byte, _, _ uint64, _ tracing.OpContext, _ []byte, _ int, _ error) {
						seen = append(seen, op)
					}
				}
				cfg := &Config{EVMConfig: vm.Config{Tracer: hooks}}
				if _, _, err := Execute(code, nil, cfg); err != nil {
					t.Fatal(err)
				}
				return seen
			}

			unmasked := run(nil)
			require.Equal(t, []byte{
				byte(vm.PUSH1), byte(vm.SLOAD),
				byte(vm.PUSH1), byte(vm.PUSH1), byte(vm.MSTORE),
				byte(vm.PUSH1), byte(vm.SLOAD), byte(vm.POP), byte(vm.STOP),
			}, unmasked, "a nil mask must deliver every executed opcode, in execution order")

			masked := run(tracing.NewOpcodeMask(byte(vm.SLOAD)))
			require.Equal(t, []byte{byte(vm.SLOAD), byte(vm.SLOAD)}, masked,
				"a mask must deliver exactly the opcodes it names, in execution order")
		})
	}
}

// TestOpcodeMaskStillReportsFaults pins that filtering which opcodes a tracer sees
// does not cost it the fault: an excluded opcode that fails still reaches OnFault.
func TestOpcodeMaskStillReportsFaults(t *testing.T) {
	t.Parallel()
	code := []byte{byte(vm.PUSH1), 0x01, byte(vm.PUSH1), 0x02, byte(vm.ADD), byte(vm.STOP)}

	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			var opcodes []byte
			var faults []byte
			hooks := &tracing.Hooks{OnOpcodeMask: tracing.NewOpcodeMask(byte(vm.SLOAD))}
			if version == "v2" {
				hooks.OnOpcodeV2 = func(_ uint64, op byte, _ mdgas.MdGas, _ mdgas.MdGasCost, _ tracing.OpContext, _ []byte, _ int, _ error) {
					opcodes = append(opcodes, op)
				}
				hooks.OnFaultV2 = func(_ uint64, op byte, _ mdgas.MdGas, _ mdgas.MdGasCost, _ tracing.OpContext, _ int, _ error) {
					faults = append(faults, op)
				}
			} else {
				hooks.OnOpcode = func(_ uint64, op byte, _, _ uint64, _ tracing.OpContext, _ []byte, _ int, _ error) {
					opcodes = append(opcodes, op)
				}
				hooks.OnFault = func(_ uint64, op byte, _, _ uint64, _ tracing.OpContext, _ int, _ error) {
					faults = append(faults, op)
				}
			}
			cfg := &Config{
				GasLimit:  5, // too little to finish, so an excluded opcode faults
				EVMConfig: vm.Config{Tracer: hooks},
			}
			if _, _, err := Execute(code, nil, cfg); err == nil {
				t.Fatal("expected the run to fail on gas")
			}
			require.Empty(t, opcodes, "the mask excludes every opcode this code runs")
			require.NotEmpty(t, faults, "an excluded opcode that faults must still reach OnFault")
		})
	}
}

// loadTo is SLOAD slot, MSTORE at.
func loadTo(p *program.Program, slot, at int) *program.Program {
	return p.Push(slot).Op(vm.SLOAD).Push(at).Op(vm.MSTORE)
}

// Repeat storage reads are served from caches on both the serial and the versioned path.
// Both must match the versioned path with the caches off, in results and gas.
func TestStorageCachesMatchVersionedPath(t *testing.T) {
	writeThenRevert := program.New().Sstore(1, 7).Push(0).Push(0).Op(vm.REVERT).Bytes()
	warmThenRevert := program.New().Push(2).Op(vm.SLOAD, vm.POP).Push(0).Push(0).Op(vm.REVERT).Bytes()
	c1, c2 := common.HexToAddress("0x2001"), common.HexToAddress("0x2002")
	p := program.New()
	loadTo(p, 1, 0)
	loadTo(p, 1, 32)
	p.Sstore(1, 5)
	loadTo(p, 1, 64)
	p.Sstore(1, 5)
	p.DelegateCall(nil, c1, 0, 0, 0, 0).Op(vm.POP)
	loadTo(p, 1, 96)
	p.DelegateCall(nil, c2, 0, 0, 0, 0).Op(vm.POP)
	loadTo(p, 2, 128)
	p.Sstore(1, 0)
	loadTo(p, 1, 160)
	p.Return(0, 192)

	run := func(statedb *state.TransactionState) (uint64, []byte) {
		t.Helper()
		defer statedb.Close()
		top := accounts.InternAddress(common.HexToAddress("0x2000"))
		require.NoError(t, statedb.SetCode(top, p.Bytes(), tracing.CodeChangeUnspecified))
		require.NoError(t, statedb.SetCode(accounts.InternAddress(c1), writeThenRevert, tracing.CodeChangeUnspecified))
		require.NoError(t, statedb.SetCode(accounts.InternAddress(c2), warmThenRevert, tracing.CodeChangeUnspecified))
		const gasLimit = 2_000_000
		ret, left, err := Call(top, nil, &Config{State: statedb, GasLimit: gasLimit})
		require.NoError(t, err)
		return gasLimit - left.Total(), ret
	}
	versioned := func() *state.TransactionState {
		ts := state.NewWithVersionMap(state.NewNoopReader(), state.NewVersionMap(nil))
		return ts
	}
	was := dbg.TraceTransactionIO
	t.Cleanup(func() { dbg.TraceTransactionIO = was })
	dbg.TraceTransactionIO = true // turns the caches off
	wantGas, want := run(versioned())
	dbg.TraceTransactionIO = false
	require.Equal(t, uint64(5), new(uint256.Int).SetBytes(want[96:128]).Uint64(), "a reverted DELEGATECALL wrote the slot")
	for name, statedb := range map[string]*state.TransactionState{"versioned": versioned(), "serial": state.New(state.NewNoopReader())} {
		gas, got := run(statedb)
		require.Equal(t, want, got, name)
		require.Equal(t, wantGas, gas, name)
	}
}

// Frames reuse pooled contexts. A frame with another storage address must not read the
// previous frame's slots, even when nothing changed the state in between.
func TestStorageCacheIsPerFrame(t *testing.T) {
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	x, y := common.HexToAddress("0x2001"), common.HexToAddress("0x2002")
	readSlot := program.New()
	loadTo(readSlot, 1, 0).Return(0, 32)
	for addr, v := range map[common.Address]uint64{x: 11, y: 22} {
		require.NoError(t, statedb.SetCode(accounts.InternAddress(addr), readSlot.Bytes(), tracing.CodeChangeUnspecified))
		require.NoError(t, statedb.SetState(accounts.InternAddress(addr), accounts.InternKey(common.BigToHash(big.NewInt(1))), *uint256.NewInt(v)))
	}
	// The first two calls warm both accounts and slots, so the last two change nothing.
	p := program.New().StaticCall(nil, x, 0, 0, 0, 0).Op(vm.POP).StaticCall(nil, y, 0, 0, 0, 0).Op(vm.POP)
	p.StaticCall(nil, x, 0, 0, 0, 32).Op(vm.POP).StaticCall(nil, y, 0, 0, 32, 32).Op(vm.POP).Return(0, 64)
	top := accounts.InternAddress(common.HexToAddress("0x2000"))
	require.NoError(t, statedb.SetCode(top, p.Bytes(), tracing.CodeChangeUnspecified))
	ret, _, err := Call(top, nil, &Config{State: statedb, GasLimit: 1_000_000})
	require.NoError(t, err)
	require.Equal(t, []uint64{11, 22}, []uint64{new(uint256.Int).SetBytes(ret[:32]).Uint64(), new(uint256.Int).SetBytes(ret[32:]).Uint64()})
}

// Without EIP-161 an empty account survives in the post-state, so a zero-value
// call has to leave its origin existing even though nothing transfers. A chain
// past Spurious Dragon that disables EIP-161 keeps that behaviour.
func TestCallCreatesItsOriginWithoutEIP161(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		cfg  *chain.Config
	}{
		{"pre-spurious-dragon", &chain.Config{ChainID: uint256.NewInt(1), HomesteadBlock: common.NewUint64(0)}},
		{"eip161-disabled", &chain.Config{ChainID: uint256.NewInt(1), HomesteadBlock: common.NewUint64(0), SpuriousDragonBlock: common.NewUint64(0), DisabledEIPs: []int{161}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
			tx, domains := temporaltest.NewTestTxSD(t, db)

			ts := state.New(state.NewReaderV3(domains.AsStateGetter(tx, execctxapi.StateGetterOptions{})))
			defer ts.Close()
			address := accounts.InternAddress(common.HexToAddress("0xaa"))
			require.NoError(t, ts.SetCode(address, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))

			origin := accounts.InternAddress(common.HexToAddress("0xf00d"))
			_, _, err := Call(address, nil, &Config{State: ts, Origin: origin, ChainConfig: tc.cfg})
			require.NoError(t, err)

			exists, err := ts.Exist(origin)
			require.NoError(t, err)
			require.True(t, exists, "the origin must exist in the post-state")
		})
	}
}

// Execute re-creates the contract on every run, so a Config reused across runs must not
// carry the previous run's storage into the new contract.
func TestExecuteReusedConfigStartsWithEmptyStorage(t *testing.T) {
	cfg := &Config{}
	_, _, err := Execute(program.New().Sstore(0, 1).Bytes(), nil, cfg)
	require.NoError(t, err)
	defer cfg.State.Close()
	p := program.New()
	loadTo(p, 0, 0)
	ret, _, err := Execute(p.Return(0, 32).Bytes(), nil, cfg)
	require.NoError(t, err)
	require.Zero(t, new(uint256.Int).SetBytes(ret).Uint64())
}

func TestExecuteReusedConfigStartsWithoutPreviousCode(t *testing.T) {
	cfg := &Config{}
	ret, _, err := Execute(program.New().Push(0x2a).Push(0).Op(vm.MSTORE8).Return(0, 1).Bytes(), nil, cfg)
	require.NoError(t, err)
	defer cfg.State.Close()
	require.Equal(t, []byte{0x2a}, ret)
	ret, _, err = Execute(nil, nil, cfg)
	require.NoError(t, err)
	require.Empty(t, ret)
}

func TestStateReadableAfterExecuteReturns(t *testing.T) {
	absent := accounts.InternAddress(common.HexToAddress("0xbb"))
	cfg := &Config{}
	_, _, err := Execute(program.New().Push(absent.Value()).Op(vm.BALANCE, vm.POP).Bytes(), nil, cfg)
	require.NoError(t, err)
	defer cfg.State.Close()
	val, err := cfg.State.GetState(absent, accounts.StorageKey{})
	require.NoError(t, err)
	require.True(t, val.IsZero())
	untouched := accounts.InternAddress(common.HexToAddress("0xcc"))
	val, err = cfg.State.GetState(untouched, accounts.StorageKey{})
	require.NoError(t, err)
	require.True(t, val.IsZero(), "an address the run never read is read after return too")
	_, err = cfg.State.FinalizedWrites(NewEnv(cfg).ChainRules())
	require.NoError(t, err)
}

func TestCreateOnReusedConfigDeploysAtTheNextNonce(t *testing.T) {
	cfg := &Config{}
	initCode := program.New().Push(0x2a).Push(0).Op(vm.MSTORE8).Return(0, 1).Bytes()
	_, first, _, err := Create(initCode, cfg)
	require.NoError(t, err)
	_, second, _, err := Create(initCode, cfg)
	require.NoError(t, err)
	require.NotEqual(t, first, second)
	for _, addr := range []common.Address{first, second} {
		code, err := cfg.State.GetCode(accounts.InternAddress(addr))
		require.NoError(t, err)
		require.Equal(t, []byte{0x2a}, code)
	}
}

func TestExecuteLeavesThePreviousStateUsable(t *testing.T) {
	cfg := &Config{}
	_, first, err := Execute(program.New().Push(0).Push(0).Op(vm.LOG0).Bytes(), nil, cfg)
	require.NoError(t, err)
	defer first.Close()
	_, _, err = Execute(nil, nil, cfg)
	require.NoError(t, err)
	defer cfg.State.Close()
	require.Len(t, first.GetRawLogs(first.TxnIndex()), 1)
}

func TestStateReadableAfterCreateReturns(t *testing.T) {
	absent := accounts.InternAddress(common.HexToAddress("0xbb"))
	cfg := &Config{}
	_, _, _, err := Create(program.New().Push(absent.Value()).Op(vm.BALANCE, vm.POP).Bytes(), cfg)
	require.NoError(t, err)
	defer cfg.State.Close()
	val, err := cfg.State.GetState(absent, accounts.StorageKey{})
	require.NoError(t, err)
	require.True(t, val.IsZero())
}

type storageRecorder struct {
	*state.NoopWriter
	values map[common.Hash]uint256.Int
}

func (w *storageRecorder) WriteAccountStorage(_ accounts.Address, _ uint64, key accounts.StorageKey, _, value uint256.Int) error {
	w.values[key.Value()] = value
	return nil
}

func TestExecuteStorageReachesWriterOnCommit(t *testing.T) {
	cfg := &Config{}
	_, _, err := Execute(program.New().Sstore(0, 9).Bytes(), nil, cfg)
	require.NoError(t, err)
	defer cfg.State.Close()
	w := &storageRecorder{NoopWriter: state.NewNoopWriter(), values: map[common.Hash]uint256.Int{}}
	writes, err := cfg.State.FinalizedWrites(NewEnv(cfg).ChainRules())
	require.NoError(t, err)
	cfg.State.FlushWritesToVersionMap(writes)
	require.NoError(t, cfg.State.WriteFlushedTo(writes, w))
	require.Equal(t, map[common.Hash]uint256.Int{{}: *uint256.NewInt(9)}, w.values)
}

func TestExecuteKeepsCallerTxIndexOnFirstRun(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, sd := temporaltest.NewTestTxSD(t, db)
	ts := state.NewWithVersionMap(state.NewReaderV3(sd.AsStateGetter(tx, execctxapi.StateGetterOptions{})), state.NewVersionMap(nil))
	defer ts.Close()
	ts.WithTxContext(42, 7)
	_, _, err := Execute(program.New().Push(0).Push(0).Op(vm.LOG0).Bytes(), nil, &Config{State: ts})
	require.NoError(t, err)
	require.Equal(t, 7, ts.TxnIndex())
	require.Len(t, ts.GetRawLogs(7), 1)
}

// The trace index records every frame an enter hook sees, with or without a user tracer.
func TestTraceAddressesRecordEveryEnteredFrame(t *testing.T) {
	addr := func(a uint64) accounts.Address {
		return accounts.InternAddress(common.BytesToAddress(uint256.NewInt(a).Bytes()))
	}
	top, inner, lib, codeLib, reverter, destructor, creator := addr(0xaa), addr(0xbb), addr(0xcc), addr(0xcd), addr(0xdd), addr(0xee), addr(0xf0)
	revertingInit := []byte{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.REVERT)}
	created := accounts.InternAddress(types.CreateAddress(creator.Value(), 0))
	created2 := accounts.InternAddress(types.CreateAddress2(creator.Value(), uint256.NewInt(1).Bytes32(), accounts.InternCodeHash(crypto.Keccak256Hash(revertingInit))))
	codes := map[accounts.Address][]byte{
		top: program.New().
			Call(nil, 0xbb, 0, 0, 0, 0, 0).Op(vm.POP).
			Call(nil, 0xdd, 0, 0, 0, 0, 0).Op(vm.POP).
			Call(nil, 0xee, 0, 0, 0, 0, 0).Op(vm.POP).
			Call(nil, 0xf0, 0, 0, 0, 0, 0).Op(vm.POP).
			Push(0).Push(0).Push(1).Op(vm.CREATE).Op(vm.POP). // no balance for the value
			Bytes(),
		inner: program.New().
			StaticCall(nil, 0x4, 0, 0, 0, 0).Op(vm.POP).
			DelegateCall(nil, 0xcc, 0, 0, 0, 0).Op(vm.POP).
			CallCode(nil, 0xcd, 0, 0, 0, 0, 0).Op(vm.POP).
			Bytes(),
		lib:        program.New().Op(vm.STOP).Bytes(),
		codeLib:    program.New().Op(vm.STOP).Bytes(),
		reverter:   program.New().Push0().Push0().Op(vm.REVERT).Bytes(),
		destructor: program.New().Selfdestruct(0xff).Bytes(),
		creator: program.New().
			Push(0).Push(0).Push(0).Op(vm.CREATE).Op(vm.POP).
			Mstore(revertingInit, 0).
			Push(1).Push(len(revertingInit)).Push(0).Push(0).Op(vm.CREATE2).Op(vm.POP).
			Bytes(),
	}
	// Amsterdam, Osaka, Shanghai: the last two forward a CREATE that fails on balance, Shanghai has the pre-EIP-6780 SELFDESTRUCT.
	for _, forks := range []int{0, 1, 4} {
		run := func(hooks *tracing.Hooks) (froms, tos map[accounts.Address]struct{}) {
			statedb := state.New(state.NewNoopReader())
			defer statedb.Close()
			for a, code := range codes {
				require.NoError(t, statedb.SetCode(a, code, tracing.CodeChangeUnspecified))
			}
			cfg := &Config{State: statedb}
			setDefaults(cfg)
			for _, fork := range []**uint64{&cfg.ChainConfig.AmsterdamTime, &cfg.ChainConfig.OsakaTime, &cfg.ChainConfig.PragueTime, &cfg.ChainConfig.CancunTime}[:forks] {
				*fork = nil
			}
			cfg.EVMConfig = vm.Config{Tracer: hooks}
			vmenv := NewEnv(cfg)
			rules := vmenv.ChainRules()
			statedb.Prepare(rules, cfg.Origin, cfg.Coinbase, top, vm.ActivePrecompiles(rules), nil)
			vmenv.RecordTraceAddresses()
			_, _, _, err := vmenv.Call(cfg.Origin, top, nil, mdgas.SplitTxnGasLimit(cfg.GasLimit, 0, rules, false), cfg.Value, false)
			require.NoError(t, err)
			return vmenv.TakeTraceAddresses()
		}
		froms, tos := map[accounts.Address]struct{}{}, map[accounts.Address]struct{}{}
		withHooksFroms, withHooksTos := run(&tracing.Hooks{OnEnterV2: func(_ int, _ byte, from, to accounts.Address, _ bool, _ []byte, _ mdgas.MdGas, _ uint256.Int, _ []byte) {
			froms[from], tos[to] = struct{}{}, struct{}{}
		}})
		for _, a := range []accounts.Address{inner, lib, codeLib, reverter, destructor, addr(0x4), addr(0xff), creator, created, created2} {
			require.Contains(t, tos, a)
		}
		if forks == 0 {
			require.Len(t, tos, 11)
		} else {
			require.Len(t, tos, 12, "the forwarded CREATE that fails on balance is entered too")
		}
		require.Equal(t, froms, withHooksFroms)
		require.Equal(t, tos, withHooksTos)
		withoutHooksFroms, withoutHooksTos := run(nil)
		require.Equal(t, froms, withoutHooksFroms)
		require.Equal(t, tos, withoutHooksTos)
	}
}
