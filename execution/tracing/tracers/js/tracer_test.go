// Copyright 2021 The go-ethereum Authors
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

package js

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/execution/vm/program"
)

type vmContext struct {
	blockCtx evmtypes.BlockContext
	txCtx    evmtypes.TxContext
}

func testCtx() *vmContext {
	return &vmContext{blockCtx: evmtypes.BlockContext{BlockNumber: 1}, txCtx: evmtypes.TxContext{GasPrice: *uint256.NewInt(100000)}}
}

func runTrace(tracer *tracers.Tracer, vmctx *vmContext, chaincfg *chain.Config, contractCode []byte) (json.RawMessage, error) {
	//c := vm.NewJumpDestCache(16)
	var (
		env             = vm.NewEVM(vmctx.blockCtx, vmctx.txCtx, state.New(state.NewNoopReader()), chaincfg, vm.Config{Tracer: tracer.Hooks})
		gasLimit uint64 = 31000
		startGas        = mdgas.MdGas{Execution: 10000}
		value           = uint256.Int{}
		contract        = *vm.NewContract(accounts.ZeroAddress, accounts.ZeroAddress, value)
	)
	contract.Code = []byte{byte(vm.PUSH1), 0x1, byte(vm.PUSH1), 0x1, 0x0}
	if contractCode != nil {
		contract.Code = contractCode
	}

	tracer.OnTxStart(env.GetVMContext(), types.NewTransaction(0, accounts.ZeroAddress.Value(), nil, gasLimit, nil, nil), contract.Caller())
	tracer.EmitEnter(0, byte(vm.CALL), contract.Caller(), contract.Address(), false, nil, startGas, value, contractCode)
	ret, endGas, gasUsed, err := env.Run(contract, startGas, []byte{}, false)
	tracer.EmitExit(0, ret, gasUsed, err, true)
	// Rest gas assumes no refund
	tracer.EmitTxEnd(&types.Receipt{GasUsed: gasLimit - endGas.Total()}, mdgas.TxnGasUsage{}, nil)
	if err != nil {
		return nil, err
	}
	return tracer.GetResult()
}

func TestTracer(t *testing.T) {
	execTracer := func(code string, contract []byte) ([]byte, string) {
		t.Helper()
		tracer, err := newJsTracer(code, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		ret, err := runTrace(tracer, testCtx(), chain.AllProtocolChanges, contract)
		if err != nil {
			return nil, err.Error() // Stringify to allow comparison without nil checks
		}
		return ret, ""
	}
	for i, tt := range []struct {
		code     string
		want     string
		fail     string
		contract []byte
	}{
		{ // tests that we don't panic on bad arguments to memory access
			code: "{depths: [], step: function(log) { this.depths.push(log.memory.slice(-1,-2)); }, fault: function() {}, result: function() { return this.depths; }}",
			want: ``,
			fail: "tracer accessed out of bound memory: offset -1, end -2 at step (<eval>:1:53(13))    in server-side tracer function 'step'",
		}, { // tests that we don't panic on bad arguments to stack peeks
			code: "{depths: [], step: function(log) { this.depths.push(log.stack.peek(-1)); }, fault: function() {}, result: function() { return this.depths; }}",
			want: ``,
			fail: "tracer accessed out of bound stack: size 0, index -1 at step (<eval>:1:53(11))    in server-side tracer function 'step'",
		}, { //  tests that we don't panic on bad arguments to memory getUint
			code: "{ depths: [], step: function(log, db) { this.depths.push(log.memory.getUint(-64));}, fault: function() {}, result: function() { return this.depths; }}",
			want: ``,
			fail: "tracer accessed out of bound memory: available 0, offset -64, size 32 at step (<eval>:1:58(11))    in server-side tracer function 'step'",
		}, { // tests some general counting
			code: "{count: 0, step: function() { this.count += 1; }, fault: function() {}, result: function() { return this.count; }}",
			want: `3`,
		}, { // tests that depth is reported correctly
			code: "{depths: [], step: function(log) { this.depths.push(log.stack.length()); }, fault: function() {}, result: function() { return this.depths; }}",
			want: `[0,1,2]`,
		}, { // tests memory length
			code: "{lengths: [], step: function(log) { this.lengths.push(log.memory.length()); }, fault: function() {}, result: function() { return this.lengths; }}",
			want: `[0,0,0]`,
		}, { // tests to-string of opcodes
			code: "{opcodes: [], step: function(log) { this.opcodes.push(log.op.toString()); }, fault: function() {}, result: function() { return this.opcodes; }}",
			want: `["PUSH1","PUSH1","STOP"]`,
		}, { // tests gasUsed
			code: "{depths: [], step: function() {}, fault: function() {}, result: function(ctx) { return ctx.gasPrice+'.'+ctx.gasUsed; }}",
			want: `"100000.21006"`,
		}, {
			code: "{res: null, step: function(log) {}, fault: function() {}, result: function() { return toWord('0xffaa') }}",
			want: `{"0":0,"1":0,"2":0,"3":0,"4":0,"5":0,"6":0,"7":0,"8":0,"9":0,"10":0,"11":0,"12":0,"13":0,"14":0,"15":0,"16":0,"17":0,"18":0,"19":0,"20":0,"21":0,"22":0,"23":0,"24":0,"25":0,"26":0,"27":0,"28":0,"29":0,"30":255,"31":170}`,
		}, { // test feeding a buffer back into go
			code: "{res: null, step: function(log) { var address = log.contract.getAddress(); this.res = toAddress(address); }, fault: function() {}, result: function() { return this.res }}",
			want: `{"0":0,"1":0,"2":0,"3":0,"4":0,"5":0,"6":0,"7":0,"8":0,"9":0,"10":0,"11":0,"12":0,"13":0,"14":0,"15":0,"16":0,"17":0,"18":0,"19":0}`,
		}, {
			code: "{res: null, step: function(log) { var address = '0x0000000000000000000000000000000000000000'; this.res = toAddress(address); }, fault: function() {}, result: function() { return this.res }}",
			want: `{"0":0,"1":0,"2":0,"3":0,"4":0,"5":0,"6":0,"7":0,"8":0,"9":0,"10":0,"11":0,"12":0,"13":0,"14":0,"15":0,"16":0,"17":0,"18":0,"19":0}`,
		}, {
			code: "{res: null, step: function(log) { var address = Array.prototype.slice.call(log.contract.getAddress()); this.res = toAddress(address); }, fault: function() {}, result: function() { return this.res }}",
			want: `{"0":0,"1":0,"2":0,"3":0,"4":0,"5":0,"6":0,"7":0,"8":0,"9":0,"10":0,"11":0,"12":0,"13":0,"14":0,"15":0,"16":0,"17":0,"18":0,"19":0}`,
		}, {
			code:     "{res: [], step: function(log) { var op = log.op.toString(); if (op === 'MSTORE8' || op === 'STOP') { this.res.push(log.memory.slice(0, 2)) } }, fault: function() {}, result: function() { return this.res }}",
			want:     `[{"0":0,"1":0},{"0":255,"1":0}]`,
			contract: []byte{byte(vm.PUSH1), byte(0xff), byte(vm.PUSH1), byte(0x00), byte(vm.MSTORE8), byte(vm.STOP)},
		}, {
			code:     "{res: [], step: function(log) { if (log.op.toString() === 'STOP') { this.res.push(log.memory.slice(5, 1025 * 1024)) } }, fault: function() {}, result: function() { return this.res }}",
			want:     "",
			fail:     "reached limit for padding memory slice: 1049568 at step (<eval>:1:83(20))    in server-side tracer function 'step'",
			contract: []byte{byte(vm.PUSH1), byte(0xff), byte(vm.PUSH1), byte(0x00), byte(vm.MSTORE8), byte(vm.STOP)},
		}, {
			code: "{step: function() { var f = function() { f() }; f() }, fault: function() {}, result: function() {}}",
			want: "",
			fail: "tracer exceeded the maximum call stack size of 4096    in server-side tracer function 'step'",
		}, {
			code: "{step: function() {}, fault: function() {}, result: function() { var o = {get a() { return o.a }}; return o }}",
			want: "",
			fail: "tracer exceeded the maximum call stack size of 4096    in server-side tracer function 'result'",
		}, { // tests ctx.coinbase
			code: "{lengths: [], step: function(log) { }, fault: function() {}, result: function(ctx) { var coinbase = ctx.coinbase; return toAddress(coinbase); }}",
			want: `{"0":0,"1":0,"2":0,"3":0,"4":0,"5":0,"6":0,"7":0,"8":0,"9":0,"10":0,"11":0,"12":0,"13":0,"14":0,"15":0,"16":0,"17":0,"18":0,"19":0}`,
		},
	} {
		if have, err := execTracer(tt.code, tt.contract); tt.want != string(have) || tt.fail != err {
			t.Errorf("testcase %d: expected return value to be '%s' got '%s', error to be '%s' got '%s'\n\tcode: %v", i, tt.want, string(have), tt.fail, err, tt.code)
		}
	}
}

func TestHalt(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	timeout := errors.New("stahp")
	tracer, err := newJsTracer("{step: function() { while(1); }, result: function() { return null; }, fault: function(){}}", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(1 * time.Second)
		tracer.Stop(timeout)
	}()
	if _, err = runTrace(tracer, testCtx(), chain.AllProtocolChanges, nil); !strings.Contains(err.Error(), "stahp") {
		t.Errorf("Expected timeout error, got %v", err)
	}
}

func TestHaltBetweenSteps(t *testing.T) {
	//c := vm.NewJumpDestCache(16)
	tracer, err := newJsTracer("{step: function() {}, fault: function() {}, result: function() { return null; }}", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	env := vm.NewEVM(evmtypes.BlockContext{BlockNumber: 1}, evmtypes.TxContext{GasPrice: *uint256.NewInt(1)}, state.New(state.NewNoopReader()), chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})
	scope := &vm.CallContext{
		Contract: *vm.NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{}),
	}
	tracer.OnTxStart(env.GetVMContext(), types.NewTransaction(0, accounts.ZeroAddress.Value(), new(uint256.Int), 0, new(uint256.Int), nil), accounts.ZeroAddress)
	tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, []byte{}, mdgas.MdGas{}, uint256.Int{}, []byte{})
	tracer.EmitOpcode(0, 0, mdgas.MdGas{}, mdgas.MdGasCost{}, scope, nil, 0, nil)
	timeout := errors.New("stahp")
	tracer.Stop(timeout)
	tracer.EmitOpcode(0, 0, mdgas.MdGas{}, mdgas.MdGasCost{}, scope, nil, 0, nil)

	if _, err := tracer.GetResult(); !strings.Contains(err.Error(), timeout.Error()) {
		t.Errorf("Expected timeout error, got %v", err)
	}
}

// testNoStepExec tests a regular value transfer (no exec), and accessing the statedb
// in 'result'
func TestNoStepExec(t *testing.T) {
	execTracer := func(code string) []byte {
		t.Helper()
		tracer, err := newJsTracer(code, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		env := vm.NewEVM(evmtypes.BlockContext{BlockNumber: 1}, evmtypes.TxContext{GasPrice: *uint256.NewInt(100)}, state.New(state.NewNoopReader()), chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})
		tracer.OnTxStart(env.GetVMContext(), types.NewTransaction(0, accounts.ZeroAddress.Value(), new(uint256.Int), 0, new(uint256.Int), nil), accounts.ZeroAddress)
		tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, []byte{}, mdgas.MdGas{Execution: 1000}, uint256.Int{}, []byte{})
		tracer.EmitExit(0, nil, mdgas.MdGasUsage{}, nil, false)
		ret, err := tracer.GetResult()
		if err != nil {
			t.Fatal(err)
		}
		return ret
	}
	for i, tt := range []struct {
		code string
		want string
	}{
		{ // tests that we don't panic on accessing the db methods
			code: "{depths: [], step: function() {}, fault: function() {},  result: function(ctx, db){ return db.getBalance(ctx.to)} }",
			want: `"0"`,
		},
	} {
		if have := execTracer(tt.code); tt.want != string(have) {
			t.Errorf("testcase %d: expected return value to be %s got %s\n\tcode: %v", i, tt.want, string(have), tt.code)
		}
	}
}

func TestIsPrecompile(t *testing.T) {
	chaincfg := &chain.Config{ChainID: uint256.NewInt(1), HomesteadBlock: common.NewUint64(0), DAOForkBlock: nil, TangerineWhistleBlock: common.NewUint64(0), SpuriousDragonBlock: common.NewUint64(0), ByzantiumBlock: common.NewUint64(100), ConstantinopleBlock: common.NewUint64(0), PetersburgBlock: common.NewUint64(0), IstanbulBlock: common.NewUint64(200), MuirGlacierBlock: common.NewUint64(0), BerlinBlock: common.NewUint64(300), LondonBlock: common.NewUint64(0), TerminalTotalDifficulty: nil, Ethash: new(chain.EthashConfig)}
	chaincfg.ByzantiumBlock = common.NewUint64(100)
	chaincfg.IstanbulBlock = common.NewUint64(200)
	chaincfg.BerlinBlock = common.NewUint64(300)
	txCtx := evmtypes.TxContext{GasPrice: *uint256.NewInt(100000)}
	tracer, err := newJsTracer("{addr: toAddress('0000000000000000000000000000000000000009'), res: null, step: function() { this.res = isPrecompiled(this.addr); }, fault: function() {}, result: function() { return this.res; }}", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	blockCtx := evmtypes.BlockContext{BlockNumber: 150}
	res, err := runTrace(tracer, &vmContext{blockCtx, txCtx}, chaincfg, nil)
	if err != nil {
		t.Error(err)
	}
	if string(res) != "false" {
		t.Errorf("tracer should not consider blake2f as precompile in byzantium")
	}

	tracer, _ = newJsTracer("{addr: toAddress('0000000000000000000000000000000000000009'), res: null, step: function() { this.res = isPrecompiled(this.addr); }, fault: function() {}, result: function() { return this.res; }}", nil, nil)
	blockCtx = evmtypes.BlockContext{BlockNumber: 250}
	res, err = runTrace(tracer, &vmContext{blockCtx, txCtx}, chaincfg, nil)
	if err != nil {
		t.Error(err)
	}
	if string(res) != "true" {
		t.Errorf("tracer should consider blake2f as precompile in istanbul")
	}
}

func TestAccountRead(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0x1000"))
	from := accounts.InternAddress(common.HexToAddress("0x2000"))
	delegator := accounts.InternAddress(common.HexToAddress("0x3000"))
	for _, tc := range []struct {
		name string
		to   accounts.Address
		run  func(t *testing.T, env *vm.EVM, tracer *tracers.Tracer)
	}{
		{
			name: "read by a precompile",
			to:   addr,
			run: func(t *testing.T, env *vm.EVM, tracer *tracers.Tracer) {
				tracer.OnEnterV2(0, byte(vm.CALL), from, addr, false, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, nil)
				tracer.OnAccountRead(addr)
			},
		},
		{
			name: "delegate of the top-level frame",
			to:   delegator,
			run: func(t *testing.T, env *vm.EVM, tracer *tracers.Tracer) {
				_, _, _, err := env.Call(from, delegator, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
				require.NoError(t, err)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracer, err := newJsTracer(`{
				read: null,
				accountRead: function(addr, db, ctx) {
					this.read = {address: toHex(addr), code: toHex(db.getCode(addr)), from: toHex(ctx.from), to: toHex(ctx.to)};
				},
				fault: function() {},
				result: function() { return this.read; }
			}`, nil, nil)
			require.NoError(t, err)
			require.NotNil(t, tracer.OnAccountRead)
			ts := state.New(state.NewNoopReader())
			t.Cleanup(ts.Close)
			require.NoError(t, ts.SetCode(addr, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
			require.NoError(t, ts.SetCode(delegator, types.AddressToDelegation(addr), tracing.CodeChangeUnspecified))
			env := vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})
			tracer.OnTxStart(env.GetVMContext(), types.NewTransaction(0, tc.to.Value(), nil, 100_000, nil, nil), from)
			tc.run(t, env, tracer)
			result, err := tracer.GetResult()
			require.NoError(t, err)
			toValue := tc.to.Value()
			require.JSONEq(t, `{"address":"0x0000000000000000000000000000000000001000","code":"0x00","from":"0x0000000000000000000000000000000000002000","to":"`+hexutil.Encode(toValue[:])+`"}`, string(result))
		})
	}
}

func TestStorageAccess(t *testing.T) {
	tracer, err := newJsTracer(`{
		access: null,
		storageAccess: function(addr, slot, db, ctx) {
			this.access = {address: toHex(addr), slot: toHex(slot), value: toHex(db.getState(addr, slot)), from: toHex(ctx.from)};
		},
		fault: function() {},
		result: function() { return this.access; }
	}`, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, tracer.OnStorageAccess)
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	addr := accounts.InternAddress(common.HexToAddress("0x1000"))
	from := accounts.InternAddress(common.HexToAddress("0x2000"))
	slot := accounts.InternKey(common.Hash{31: 7})
	require.NoError(t, ts.SetState(addr, slot, *uint256.NewInt(42)))
	env := vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})
	tracer.OnTxStart(env.GetVMContext(), types.NewTransaction(0, addr.Value(), nil, 100_000, nil, nil), from)
	tracer.OnEnterV2(0, byte(vm.CALL), from, addr, false, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, nil)
	tracer.OnStorageAccess(addr, slot)
	result, err := tracer.GetResult()
	require.NoError(t, err)
	require.JSONEq(t, `{"address":"0x0000000000000000000000000000000000001000","slot":"0x0000000000000000000000000000000000000000000000000000000000000007","value":"0x000000000000000000000000000000000000000000000000000000000000002a","from":"0x0000000000000000000000000000000000002000"}`, string(result))
}

func TestAccountReadError(t *testing.T) {
	tracer, err := newJsTracer(`{
		reads: 0,
		accountRead: function() { this.reads++; throw new Error("read failed"); },
		fault: function() {},
		result: function() { return this.reads; }
	}`, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, tracer.OnAccountRead)
	tracer.OnAccountRead(accounts.ZeroAddress)
	tracer.OnAccountRead(accounts.ZeroAddress)
	result, err := tracer.GetResult()
	require.ErrorContains(t, err, "read failed")
	require.ErrorContains(t, err, "tracer function 'accountRead'")
	require.JSONEq(t, `1`, string(result))
}

func TestEnterExit(t *testing.T) {
	// c := vm.NewJumpDestCache(16)
	// test that either both or none of enter() and exit() are defined
	if _, err := newJsTracer("{step: function() {}, fault: function() {}, result: function() { return null; }, enter: function() {}}", new(tracers.Context), nil); err == nil {
		t.Fatal("tracer creation should've failed without exit() definition")
	}
	if _, err := newJsTracer("{step: function() {}, fault: function() {}, result: function() { return null; }, enter: function() {}, exit: function() {}}", new(tracers.Context), nil); err != nil {
		t.Fatal(err)
	}
	// test that the enter and exit method are correctly invoked and the values passed
	tracer, err := newJsTracer(`{
		enters: 0, exits: 0,
		step: function() {},
		fault: function() {},
		result: function() {
			return {enters: this.enters, exits: this.exits, enterGas: this.enterGas,
				stateGasReservoir: this.stateGas, gasUsed: this.gasUsed,
				stateGasUsed: this.stateGasUsed};
		},
		enter: function(frame) {
			this.enters++;
			this.enterGas = frame.getGas();
			this.stateGas = frame.getStateGas();
		},
		exit: function(res) {
			this.exits++;
			this.gasUsed = res.getGasUsed();
			this.stateGasUsed = res.getStateGasUsed();
		}
	}`, new(tracers.Context), nil)
	if err != nil {
		t.Fatal(err)
	}
	scope := &vm.CallContext{
		Contract: *vm.NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{}),
	}
	tracer.EmitEnter(1, byte(vm.CALL), scope.Contract.Caller(), scope.Contract.Address(), false, []byte{}, mdgas.MdGas{Execution: 1000, State: 200}, uint256.Int{}, []byte{})
	tracer.EmitExit(1, []byte{}, mdgas.MdGasUsage{Execution: 400, State: -30, StateSpill: 10}, nil, false)

	have, err := tracer.GetResult()
	if err != nil {
		t.Fatal(err)
	}
	want := `{"enters":1,"exits":1,"enterGas":1000,"stateGasReservoir":200,"gasUsed":400,"stateGasUsed":-30}`
	if string(have) != want {
		t.Errorf("Number of invocations of enter() and exit() is wrong. Have %s, want %s\n", have, want)
	}
}

func TestFaultStateGasWithoutStep(t *testing.T) {
	tracer, err := newJsTracer(`{
		fault: function(log) {
			this.gas = [log.getGas(), log.getStateGas(), log.getCost(), log.getStateGasCost()];
		},
		result: function() { return this.gas; }
	}`, nil, nil)
	require.NoError(t, err)
	tracer.EmitFault(0, byte(vm.SSTORE), mdgas.MdGas{Execution: 100, State: 200}, mdgas.MdGasCost{Execution: 10, State: -300}, nil, 1, vm.ErrOutOfGas)
	result, err := tracer.GetResult()
	require.NoError(t, err)
	require.JSONEq(t, `[100,200,10,-300]`, string(result))
}

func TestRefundBeforeStep(t *testing.T) {
	tracer, err := newJsTracer(`{
		refunds: [],
		step: function(log) { this.refunds.push(log.getRefund()); },
		fault: function() {},
		result: function() { return this.refunds; }
	}`, nil, nil)
	require.NoError(t, err)
	code := program.New().Sstore(0, 1).Sstore(0, 0).Op(vm.STOP).Bytes()
	contract := accounts.InternAddress(common.HexToAddress("0xc0de"))
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	require.NoError(t, ts.SetCode(contract, code, tracing.CodeChangeContractCreation))
	ctx := testCtx()
	env := vm.NewEVM(ctx.blockCtx, ctx.txCtx, ts, chain.TestChainOsakaConfig, vm.Config{Tracer: tracer.Hooks})
	tracer.OnTxStart(env.GetVMContext(), types.NewTransaction(0, contract.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
	_, _, _, err = env.Call(accounts.ZeroAddress, contract, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
	require.NoError(t, err)
	out, err := tracer.GetResult()
	require.NoError(t, err)
	require.JSONEq(t, fmt.Sprintf(`[0,0,0,0,0,0,%d]`, params.SstoreWriteCreateEIP2929), string(out))
}

func TestSetSelfDelegateEvmdisTracer(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = new(uint64)
	authority := accounts.InternAddress(common.Address{19: 0x20})
	wallet := accounts.InternAddress(common.Address{19: 0x21})
	caller := accounts.InternAddress(common.Address{19: 0x22})

	for _, tc := range []struct {
		name     string
		target   accounts.Address
		delegate byte
		wantErr  string
	}{
		{"success", authority, 0x42, ""},
		{"zero delegate", authority, 0, vm.ErrSelfDelegateToZeroAddress.Error()},
		{"undelegated account", wallet, 0x42, vm.ErrSelfDelegateWithoutDelegation.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracer, err := tracers.New("evmdisTracer", nil, nil)
			require.NoError(t, err)
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			require.NoError(t, ts.SetCode(authority, types.AddressToDelegation(wallet), tracing.CodeChangeAuthorization))
			require.NoError(t, ts.SetCode(wallet, []byte{byte(vm.PUSH1), tc.delegate, byte(vm.SETSELFDELEGATE), byte(vm.STOP)}, tracing.CodeChangeContractCreation))
			callerCode := program.New().Call(nil, tc.target.Value(), 0, 0, 0, 0, 0).Op(vm.STOP).Bytes()
			require.NoError(t, ts.SetCode(caller, callerCode, tracing.CodeChangeContractCreation))
			ctx := testCtx()
			env := vm.NewEVM(ctx.blockCtx, ctx.txCtx, ts, config, vm.Config{Tracer: tracer.Hooks})
			tracer.OnTxStart(env.GetVMContext(), types.NewTransaction(0, caller.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
			_, _, _, err = env.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
			require.NoError(t, err)
			out, err := tracer.GetResult()
			require.NoError(t, err)
			var ops []struct {
				Op     byte   `json:"op"`
				Error  string `json:"error"`
				Return any    `json:"return"`
				Ops    []struct {
					Op     byte     `json:"op"`
					Result []string `json:"result"`
				} `json:"ops"`
			}
			require.NoError(t, json.Unmarshal(out, &ops))
			require.NotEmpty(t, ops)
			call := ops[len(ops)-1]
			require.Equal(t, byte(vm.CALL), call.Op)
			require.Len(t, call.Ops, 2)
			require.Equal(t, byte(vm.SETSELFDELEGATE), call.Ops[1].Op)
			require.Empty(t, call.Ops[1].Result)
			require.Equal(t, tc.wantErr, call.Error)
			if tc.wantErr != "" {
				require.Nil(t, call.Return)
				return
			}
			require.Equal(t, []string{"42"}, call.Ops[0].Result)
			require.NotNil(t, call.Return)
			require.Empty(t, call.Return)
		})
	}
}

func TestLegacyCallGasUsage(t *testing.T) {
	for _, tc := range []struct {
		name  string
		clear bool
	}{
		{name: "state spill"},
		{name: "state refill", clear: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracer, err := newJsTracer("callTracerLegacy", nil, nil)
			require.NoError(t, err)
			ts := state.New(state.NewNoopReader())
			t.Cleanup(ts.Close)
			parent := accounts.InternAddress(common.HexToAddress("0x2000"))
			child := accounts.InternAddress(common.HexToAddress("0x1000"))
			require.NoError(t, ts.SetCode(parent, []byte{
				byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0),
				byte(vm.PUSH2), 0x10, 0x00, byte(vm.GAS), byte(vm.CALL), byte(vm.POP), byte(vm.STOP),
			}, tracing.CodeChangeUnspecified))
			value := byte(1)
			if tc.clear {
				require.NoError(t, ts.SetState(child, accounts.InternKey(common.Hash{}), *uint256.NewInt(1)))
				value = 0
			}
			require.NoError(t, ts.SetCode(child, []byte{
				byte(vm.PUSH1), value, byte(vm.PUSH0), byte(vm.SSTORE), byte(vm.STOP),
			}, tracing.CodeChangeUnspecified))
			var childUsage mdgas.MdGasUsage
			onExit := tracer.OnExitV2
			tracer.OnExitV2 = func(depth int, output []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool) {
				if depth == 1 {
					childUsage = gasUsed
				}
				onExit(depth, output, gasUsed, err, reverted)
			}
			blockCtx := evmtypes.BlockContext{Transfer: misc.Transfer}
			env := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})
			tracer.OnTxStart(env.GetVMContext(), types.NewTransaction(0, parent.Value(), nil, 500_000, nil, nil), accounts.ZeroAddress)
			_, _, _, err = env.Call(accounts.ZeroAddress, parent, nil,
				mdgas.MdGas{Execution: 500_000, State: params.StateGasPerStorageSet / 2}, uint256.Int{}, false)
			require.NoError(t, err)
			if tc.clear {
				require.Negative(t, childUsage.State)
			} else {
				require.Positive(t, childUsage.StateSpill)
			}
			tracer.EmitTxEnd(&types.Receipt{}, mdgas.TxnGasUsage{}, nil)
			result, err := tracer.GetResult()
			require.NoError(t, err)
			var output struct {
				StateGas string `json:"stateGasReservoir"`
				Calls    []struct {
					GasUsed      string         `json:"gasUsed"`
					StateGas     string         `json:"stateGasReservoir"`
					StateGasUsed *hexutil.Int64 `json:"stateGasUsed"`
				} `json:"calls"`
			}
			require.NoError(t, json.Unmarshal(result, &output))
			require.Len(t, output.Calls, 1)
			require.Equal(t, uint256.NewInt(childUsage.Execution).Hex(), output.Calls[0].GasUsed)
			require.NotNil(t, output.Calls[0].StateGasUsed)
			require.EqualValues(t, childUsage.State, *output.Calls[0].StateGasUsed)
			wantStateGas := uint256.NewInt(params.StateGasPerStorageSet / 2).Hex()
			require.Equal(t, wantStateGas, output.StateGas)
			require.Equal(t, wantStateGas, output.Calls[0].StateGas)
			again, err := tracer.GetResult()
			require.NoError(t, err)
			require.JSONEq(t, string(result), string(again))
		})
	}
}

func TestSetup(t *testing.T) {
	// Test empty config
	_, err := newJsTracer(`{setup: function(cfg) { if (cfg !== "{}") { throw("invalid empty config") } }, fault: function() {}, result: function() {}}`, new(tracers.Context), nil)
	if err != nil {
		t.Error(err)
	}

	cfg, err := json.Marshal(map[string]string{"foo": "bar"})
	if err != nil {
		t.Fatal(err)
	}
	// Test no setup func
	_, err = newJsTracer(`{fault: function() {}, result: function() {}}`, new(tracers.Context), cfg)
	if err != nil {
		t.Fatal(err)
	}
	// Test config value
	tracer, err := newJsTracer("{config: null, setup: function(cfg) { this.config = JSON.parse(cfg) }, step: function() {}, fault: function() {}, result: function() { return this.config.foo }}", new(tracers.Context), cfg)
	if err != nil {
		t.Fatal(err)
	}
	have, err := tracer.GetResult()
	if err != nil {
		t.Fatal(err)
	}
	if string(have) != `"bar"` {
		t.Errorf("tracer returned wrong result. have: %s, want: \"bar\"\n", string(have))
	}
}

func TestGetCodeBufferDoesNotAliasState(t *testing.T) {
	tracer, err := newJsTracer(`{done: false, step: function(log, db) {
		if (this.done) { return; }
		var code = db.getCode(log.contract.getAddress());
		for (var i = 0; i < code.length; i++) { code[i] = 0xfe; }
		this.done = true;
	}, fault: function() {}, result: function() { return this.done; }}`, nil, nil)
	require.NoError(t, err)
	code := []byte{byte(vm.PUSH1), 0x1, byte(vm.POP), byte(vm.STOP)}
	want := bytes.Clone(code)
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	addr := accounts.InternAddress(common.HexToAddress("0x1000"))
	require.NoError(t, ts.SetCode(addr, code, tracing.CodeChangeUnspecified))

	env := vm.NewEVM(evmtypes.BlockContext{Transfer: misc.Transfer}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})
	tracer.OnTxStart(env.GetVMContext(), types.NewTransaction(0, addr.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
	_, _, _, err = env.Call(accounts.ZeroAddress, addr, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
	require.NoError(t, err)
	tracer.EmitTxEnd(&types.Receipt{}, mdgas.TxnGasUsage{}, nil)
	result, err := tracer.GetResult()
	require.NoError(t, err)
	require.JSONEq(t, `true`, string(result))

	got, err := ts.GetCode(addr)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestConstructorStopsWhenCancelled(t *testing.T) {
	t.Parallel()
	for name, code := range map[string]string{
		"tracer body":                   "(function(){ while (true) {} })()",
		"setup":                         "{result: function() {}, fault: function() {}, setup: function() { while (true) {} }}",
		"getter":                        "{get result() { while (true) {} }, fault: function() {}}",
		"getter throws a looping proxy": "{get result() { throw new Proxy({}, {getPrototypeOf: function() { while (true) {} }}) }, fault: function() {}}",
		"getter throws a proxy that loops when printed": "{get result() { throw new Proxy({}, {get: function() { while (true) {} }}) }, fault: function() {}}",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond) // long enough to reach the loop
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := newJsTracer(code, &tracers.Context{Ctx: ctx}, nil)
				done <- err
			}()
			select {
			case err := <-done:
				require.Error(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("the tracer constructor did not stop")
			}
		})
	}
}

func TestTracerErrorDoesNotRunJavaScript(t *testing.T) {
	t.Parallel()
	const trap = `new Proxy({}, {getPrototypeOf: function() { throw new Error("trap") }})`
	for name, code := range map[string]string{
		"constructor": `{get result() { throw ` + trap + ` }, fault: function() {}}`,
		"result":      `{result: function() { throw ` + trap + ` }, fault: function() {}}`,
		"step":        `{step: function() { throw ` + trap + ` }, result: function() {}, fault: function() {}}`,
		"marshal":     `{result: function() { return {toJSON: function() { throw ` + trap + ` }} }, fault: function() {}}`,
		"interrupt while printing": `{result: function() {
			var a = []; Object.defineProperty(a, Symbol.iterator, {get: function() { throw ` + trap + ` }})
			throw {toString: function() { return toHex(a) }}
		}, fault: function() {}}`,
		"converter": `{setup: function() {
			var f = function() { throw ` + trap + ` }
			Math.floor = f; Math.ceil = f; String.prototype.split = f
		}, result: function() {}, fault: function() {}}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var err error
			require.NotPanics(t, func() {
				var tracer *tracers.Tracer
				if tracer, err = newJsTracer(code, new(tracers.Context), nil); err == nil {
					_, err = runTrace(tracer, testCtx(), chain.AllProtocolChanges, nil)
				}
			})
			require.Error(t, err)
			require.NotPanics(t, func() { _ = errors.Is(err, io.EOF) })
		})
	}
}

func TestInvalidBufferArguments(t *testing.T) {
	t.Parallel()
	for name, call := range map[string]string{
		"missing argument":      `toHex()`,
		"no constructor":        `toHex(Object.create(null))`,
		"fake without buffer":   `toHex({constructor: Uint8Array})`,
		"fake with null buffer": `toHex({constructor: Uint8Array, buffer: null})`,
		"fake with a number":    `toHex({constructor: Uint8Array, buffer: 1})`,
		"string converter":      `toAddress(Object.create(null))`,
		"second argument":       `toContract2("0x00", "0x00")`,
		"db method":             `db.getBalance(Object.create(null))`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tracer, err := newJsTracer(`{result: function(ctx, db) { return `+call+` }, fault: function() {}}`, nil, nil)
			require.NoError(t, err)
			require.NotPanics(t, func() { _, err = runTrace(tracer, testCtx(), chain.AllProtocolChanges, nil) })
			require.ErrorContains(t, err, "invalid buffer type")
		})
	}
}

func TestTimeoutWhilePrintingInterruptIsKept(t *testing.T) {
	t.Parallel()
	const code = `{result: function() {
		var a = []; Object.defineProperty(a, Symbol.iterator, {get: function() { throw {toString: function() { while (true) {} }} }})
		toHex(a)
	}, fault: function() {}}`
	tracer, err := newJsTracer(code, new(tracers.Context), nil)
	require.NoError(t, err)
	timeout := errors.New("execution timeout")
	defer time.AfterFunc(100*time.Millisecond, func() { tracer.Stop(timeout) }).Stop()
	_, err = tracer.GetResult()
	require.ErrorIs(t, err, timeout)
}

func TestMarshalErrorDescribesStackOverflow(t *testing.T) {
	t.Parallel()
	tracer, err := newJsTracer(`{result: function() { return {toJSON: function() { throw {toString: function() { return String(this) }} }} }, fault: function() {}}`, new(tracers.Context), nil)
	require.NoError(t, err)
	_, err = runTrace(tracer, testCtx(), chain.AllProtocolChanges, nil)
	require.ErrorContains(t, err, "maximum call stack size")
}

func TestTracerInterfaceErrors(t *testing.T) {
	tests := []struct {
		name string
		code string
		want string
	}{
		{"null", `null`, "Cannot convert undefined or null to object"},
		{"undefined", `undefined`, "Cannot convert undefined or null to object"},
		{"result getter throws", `{get result() { throw 1 }, fault: function() {}}`, "trace object property result: 1"},
		{"fault getter throws", `{result: function() {}, get fault() { throw new Error("boom") }}`, "trace object property fault: Error: boom"},
		{"step getter throws", `{result: function() {}, fault: function() {}, get step() { throw new Error("boom") }}`, "trace object property step: Error: boom"},
		{"enter getter throws", `{result: function() {}, fault: function() {}, get enter() { throw new Error("boom") }, exit: function() {}}`, "trace object property enter: Error: boom"},
		{"exit getter throws", `{result: function() {}, fault: function() {}, enter: function() {}, get exit() { throw new Error("boom") }}`, "trace object property exit: Error: boom"},
		{"accountRead getter throws", `{result: function() {}, fault: function() {}, get accountRead() { throw new Error("boom") }}`, "trace object property accountRead: Error: boom"},
		{"setup getter throws", `{result: function() {}, fault: function() {}, get setup() { throw new Error("boom") }}`, "trace object property setup: Error: boom"},
		{"incomplete enter and exit pair before throwing setup getter", `{result: function() {}, fault: function() {}, enter: function() {}, get setup() { throw new Error("boom") }}`, "trace object must expose either both or none of enter() and exit()"},
		{"missing result before throwing getter", `{get fault() { throw new Error("boom") }}`, "trace object must expose a function result()"},
		{"result getter recurses", `{get result() { return this.result }, fault: function() {}}`, "trace object property result: tracer exceeded the maximum call stack size"},
		{"setup recurses", `{result: function() {}, fault: function() {}, setup: function() { this.setup() }}`, "maximum call stack size"},
		{"primitive", `1`, "trace object must expose a function result()"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var err error
			require.NotPanics(t, func() {
				_, err = newJsTracer(tt.code, new(tracers.Context), nil)
			})
			require.ErrorContains(t, err, tt.want)
		})
	}

	tracer, err := newJsTracer(`{result: function() {}, fault: function() {}}`, new(tracers.Context), nil)
	require.NoError(t, err)
	require.Nil(t, tracer.OnAccountRead)
}

// A tracer walking the call tree recurses once per call frame, and EVM calls nest up to 1024 deep
// when the 63/64 gas rule does not apply. Recursion through a native callback, as in
// callTracerLegacy's finalize, uses two frames per level.
func TestTracerRecursionAsDeepAsCallFrames(t *testing.T) {
	code := `{result: function() {}, fault: function() {}, setup: function() {
		var walk = function(depth) { return depth == 0 ? 0 : 1 + walk(depth - 1) };
		walk(1025);
		var finalize = function(depth) { return depth == 0 ? [] : [depth - 1].map(finalize, this) };
		finalize(1025);
	}}`
	_, err := newJsTracer(code, new(tracers.Context), nil)
	require.NoError(t, err)
}

func TestEmptyInputAndOutputAreEmptyBuffers(t *testing.T) {
	tracer, err := newJsTracer(`{step: function() {}, fault: function() {}, result: function(ctx) { return toHex(ctx.input) + toHex(ctx.output); }}`, nil, nil)
	require.NoError(t, err)
	res, err := runTrace(tracer, testCtx(), chain.AllProtocolChanges, nil)
	require.NoError(t, err)
	require.JSONEq(t, `"0x0x"`, string(res))
}

func TestInputBufferDoesNotAliasCallInput(t *testing.T) {
	tracer, err := newJsTracer(`{step: function() {}, fault: function() {}, result: function(ctx) {
		for (var i = 0; i < ctx.input.length; i++) { ctx.input[i] = 0xfe; }
		return toHex(ctx.input);
	}}`, nil, nil)
	require.NoError(t, err)
	input := []byte{0x01, 0x02, 0x03}
	want := bytes.Clone(input)
	env := vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, state.New(state.NewNoopReader()), chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})
	tracer.OnTxStart(env.GetVMContext(), types.NewTransaction(0, accounts.ZeroAddress.Value(), nil, 100_000, nil, input), accounts.ZeroAddress)
	tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, input, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, nil)
	tracer.EmitExit(0, nil, mdgas.MdGasUsage{}, nil, false)
	tracer.EmitTxEnd(&types.Receipt{}, mdgas.TxnGasUsage{}, nil)
	_, err = tracer.GetResult()
	require.NoError(t, err)
	require.Equal(t, want, input)
}

func TestTopLevelPrimitiveResults(t *testing.T) {
	run := func(result string) (json.RawMessage, error) {
		tracer, err := newJsTracer(`{step: function() {}, fault: function() {}, result: function(ctx) { return `+result+`; }}`, nil, nil)
		require.NoError(t, err)
		return runTrace(tracer, testCtx(), chain.AllProtocolChanges, nil)
	}
	res, err := run(`'to=' + toHex(ctx.to)`)
	require.NoError(t, err)
	require.JSONEq(t, `"to=0x0000000000000000000000000000000000000000"`, string(res))

	res, err = run(`'é ' + '😀'`)
	require.NoError(t, err)
	require.JSONEq(t, `"é 😀"`, string(res), "a non-ASCII string is a JSON string")
	res, err = run(`'😀'.slice(0, 1)`)
	require.NoError(t, err)
	require.Equal(t, `"\ud83d"`, string(res), "a lone high surrogate keeps its code unit, as JSON.stringify does")
	res, err = run(`'😀'.slice(1)`)
	require.NoError(t, err)
	require.Equal(t, `"\ude00"`, string(res), "a lone low surrogate keeps its code unit")

	for _, nonFinite := range []string{`NaN`, `Infinity`, `-Infinity`} {
		_, err = run(nonFinite)
		require.Error(t, err, "%s has no JSON encoding", nonFinite)
	}
	res, err = run(`-0`)
	require.NoError(t, err)
	require.Equal(t, `-0`, string(res))

	res, err = run(`(String.prototype.toJSON = function() { return 'changed'; }, 'original')`)
	require.NoError(t, err)
	require.JSONEq(t, `"original"`, string(res), "JSON.stringify reads no toJSON hook of a primitive")
	res, err = run(`(Number.prototype.toJSON = function() { return 'changed'; }, 1)`)
	require.NoError(t, err)
	require.JSONEq(t, `1`, string(res))

	res, err = run(`(BigInt.prototype.toJSON = function(key) { return key === '' ? 'root' : 'member ' + key; }, 42n)`)
	require.NoError(t, err)
	require.JSONEq(t, `"root"`, string(res), "a root value gets the key \"\"")

	undefinedRes, err := run(`undefined`)
	require.NoError(t, err)
	symbolRes, err := run(`Symbol('x')`)
	require.NoError(t, err)
	require.Equal(t, string(undefinedRes), string(symbolRes), "JSON.stringify treats undefined and a Symbol the same")
	for _, hookResult := range []string{`undefined`, `Symbol('x')`, `function() {}`} {
		res, err = run(`(BigInt.prototype.toJSON = function() { return ` + hookResult + `; }, 42n)`)
		require.NoError(t, err, hookResult)
		require.Equal(t, string(undefinedRes), string(res), "a BigInt hook that returns %s gives an undefined result", hookResult)
	}

	_, nestedErr := run(`{amount: 42n}`)
	require.Error(t, nestedErr)
	_, err = run(`42n`)
	require.EqualError(t, err, nestedErr.Error(), "a top-level BigInt fails as a nested one does")
}

func TestTxStartReceivesTheAccountsTheTxNames(t *testing.T) {
	run := func(t *testing.T, tx types.Transaction, from accounts.Address) []string {
		tracer, err := newJsTracer(`{
			got: [],
			txStart: function(addrs, db) {
				this.got = addrs.map(toHex);
				for (var i = 0; i < addrs.length; i++) { addrs[i][0] = 0xff; }
			},
			fault: function() {},
			result: function() { return this.got; }
		}`, nil, nil)
		require.NoError(t, err)
		env := vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, state.New(state.NewNoopReader()), chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})
		tracer.OnTxStart(env.GetVMContext(), tx, from)
		res, err := tracer.GetResult()
		require.NoError(t, err)
		var got []string
		require.NoError(t, json.Unmarshal(res, &got))
		return got
	}
	hex := func(a common.Address) string { return strings.ToLower(a.Hex()) }
	sender, to, target := common.HexToAddress("0x1000"), common.HexToAddress("0x2000"), common.HexToAddress("0x4000")
	from := accounts.InternAddress(sender)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	auth, err := types.SignAuthorization(key, *uint256.NewInt(1), common.HexToAddress("0x3000"), 0)
	require.NoError(t, err)
	badAuth := auth
	badAuth.S.Clear()

	t.Run("call", func(t *testing.T) {
		tx := types.NewTransaction(0, to, nil, 100_000, nil, nil)
		require.Equal(t, []string{hex(sender), hex(to)}, run(t, tx, from))
		require.Equal(t, to, *tx.GetTo(), "a buffer must not alias the tx")
		require.Equal(t, sender, from.Value(), "a buffer must not alias the sender")
	})
	t.Run("create", func(t *testing.T) {
		require.Equal(t, []string{hex(sender), hex(types.CreateAddress(sender, 0))}, run(t, types.NewContractCreation(0, nil, 100_000, nil, nil), from))
	})
	t.Run("authorizations skip an invalid signature", func(t *testing.T) {
		tx := &types.SetCodeTransaction{DynamicFeeTransaction: types.DynamicFeeTransaction{CommonTx: types.CommonTx{To: &to}}, Authorizations: []types.Authorization{badAuth, auth}}
		require.Equal(t, []string{hex(sender), hex(to), hex(crypto.PubkeyToAddress(key.PublicKey))}, run(t, tx, from), "a delegate is not named: execution can still reject the authorization")
	})
	t.Run("frames", func(t *testing.T) {
		tx := &types.FrameTransaction{SenderAddress: sender, Frames: []types.Frame{{Mode: types.FrameVerify}, {Mode: types.FrameSender, Target: &target}}}
		require.Equal(t, []string{hex(sender), hex(sender), hex(target)}, run(t, tx, from))
		require.Equal(t, common.HexToAddress("0x4000"), *tx.Frames[1].Target, "a buffer must not alias a frame target")
	})
}

func TestTxStartErrorFailsTheResult(t *testing.T) {
	tracer, err := newJsTracer(`{
		txStart: function() { throw new Error("boom"); },
		fault: function() {},
		result: function() { return null; }
	}`, nil, nil)
	require.NoError(t, err)
	env := vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, state.New(state.NewNoopReader()), chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})
	tracer.OnTxStart(env.GetVMContext(), types.NewTransaction(0, common.Address{}, nil, 100_000, nil, nil), accounts.ZeroAddress)
	_, err = tracer.GetResult()
	require.ErrorContains(t, err, "boom")
}

func TestStopEndsSignerRecovery(t *testing.T) {
	tracer, err := newJsTracer("{txStart: function() {}, fault: function() {}, result: function() { return null; }}", nil, nil)
	require.NoError(t, err)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	auth, err := types.SignAuthorization(key, *uint256.NewInt(1), common.HexToAddress("0x3000"), 0)
	require.NoError(t, err)
	to := common.HexToAddress("0x2000")
	tx := &types.SetCodeTransaction{DynamicFeeTransaction: types.DynamicFeeTransaction{CommonTx: types.CommonTx{To: &to}}, Authorizations: slices.Repeat([]types.Authorization{auth}, 100_000)}
	env := vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, state.New(state.NewNoopReader()), chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})
	timeout := errors.New("stahp")
	defer time.AfterFunc(10*time.Millisecond, func() { tracer.Stop(timeout) }).Stop()

	start := time.Now()
	tracer.OnTxStart(env.GetVMContext(), tx, accounts.ZeroAddress)
	require.Less(t, time.Since(start), time.Second, "recovering every signer takes seconds")
	_, err = tracer.GetResult()
	require.ErrorContains(t, err, timeout.Error())
}

func TestPrestateTracerLegacyResultWithoutEntryFrame(t *testing.T) {
	tracer, err := newJsTracer("prestateTracerLegacy", nil, nil)
	require.NoError(t, err)
	res, err := tracer.GetResult()
	require.NoError(t, err)
	require.JSONEq(t, `{}`, string(res))
}

func TestAccountReadDelegateCalledByConstructor(t *testing.T) {
	tracer, err := newJsTracer(`{
		read: [],
		accountRead: function(addr, db) { this.read.push(toHex(addr) + ":" + toHex(db.getCode(addr))); },
		fault: function() {},
		result: function() { return this.read; }
	}`, nil, nil)
	require.NoError(t, err)
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	authority := accounts.InternAddress(common.HexToAddress("0x1000"))
	delegate := accounts.InternAddress(common.HexToAddress("0x2000"))
	from := accounts.InternAddress(common.HexToAddress("0x3000"))
	require.NoError(t, ts.SetCode(authority, types.AddressToDelegation(delegate), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(delegate, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
	constructor := program.New().Call(nil, authority.Value(), 0, 0, 0, 0, 0).Bytes()
	env := vm.NewEVM(evmtypes.BlockContext{CanTransfer: protocol.CanTransfer, Transfer: misc.Transfer}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})
	tracer.OnTxStart(env.GetVMContext(), types.NewContractCreation(0, nil, 100_000, nil, constructor), from)
	_, _, _, _, err = env.Create(from, constructor, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, nil, false)
	require.NoError(t, err)
	result, err := tracer.GetResult()
	require.NoError(t, err)
	require.JSONEq(t, `["0x0000000000000000000000000000000000002000:0x00"]`, string(result))
}

func TestAccountReadErrorStopsEnter(t *testing.T) {
	tracer, err := newJsTracer(`{
		accountRead: function() { throw "accountRead failed"; },
		enter: function() { throw "enter failed"; },
		exit: function() {},
		fault: function() {},
		result: function() { return null; }
	}`, nil, nil)
	require.NoError(t, err)
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	from := accounts.InternAddress(common.HexToAddress("0x1000"))
	caller := accounts.InternAddress(common.HexToAddress("0x2000"))
	authority := accounts.InternAddress(common.HexToAddress("0x3000"))
	delegate := accounts.InternAddress(common.HexToAddress("0x4000"))
	require.NoError(t, ts.SetCode(caller, program.New().Call(nil, authority.Value(), 0, 0, 0, 0, 0).Bytes(), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(authority, types.AddressToDelegation(delegate), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(delegate, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
	env := vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})
	tracer.OnTxStart(env.GetVMContext(), types.NewTransaction(0, caller.Value(), nil, 100_000, nil, nil), from)
	_, _, _, err = env.Call(from, caller, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
	require.NoError(t, err)
	_, err = tracer.GetResult()
	require.ErrorContains(t, err, "accountRead failed")
}

func TestLegacyPrestateUndefinedCreate2BeforeConstantinople(t *testing.T) {
	tracer, err := newJsTracer("prestateTracerLegacy", nil, nil)
	require.NoError(t, err)
	frontier := &chain.Config{ChainID: uint256.NewInt(1)}
	_, err = runTrace(tracer, testCtx(), frontier, []byte{byte(vm.CREATE2)})
	var invalid *vm.ErrInvalidOpCode
	require.ErrorAs(t, err, &invalid)
	_, err = tracer.GetResult()
	require.NoError(t, err)
}

type storageReadErrReader struct{ *state.NoopReader }

func (storageReadErrReader) ReadAccountStorage(accounts.Address, accounts.StorageKey) (uint256.Int, bool, error) {
	return uint256.Int{}, false, errors.New("storage read failed")
}

func TestGetStateStopsTheTraceOnAReadError(t *testing.T) {
	tracer, err := newJsTracer(`{
		value: null,
		storageAccess: function(addr, slot, db) { this.value = toHex(db.getState(addr, slot)); },
		fault: function() {},
		result: function() { return this.value.length; }
	}`, nil, nil)
	require.NoError(t, err)
	ts := state.New(storageReadErrReader{state.NewNoopReader()})
	t.Cleanup(ts.Close)
	addr := accounts.InternAddress(common.HexToAddress("0x1000"))
	env := vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})
	tracer.OnTxStart(env.GetVMContext(), types.NewTransaction(0, addr.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
	tracer.OnStorageAccess(addr, accounts.InternKey(common.Hash{}))
	_, err = tracer.GetResult()
	require.ErrorContains(t, err, "storage read failed")
}

func TestLegacy4byteSkipsAFaultedCall(t *testing.T) {
	tracer, err := newJsTracer("4byteTracerLegacy", nil, nil)
	require.NoError(t, err)
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	parent := accounts.InternAddress(common.HexToAddress("0x2000"))
	child := accounts.InternAddress(common.HexToAddress("0x1000"))
	require.NoError(t, ts.SetCode(parent, []byte{
		byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0),
		byte(vm.PUSH2), 0x10, 0x00, byte(vm.PUSH2), 0x27, 0x10, byte(vm.CALL), byte(vm.POP), byte(vm.STOP),
	}, tracing.CodeChangeUnspecified))
	// The child calls with 4 input bytes 2 MiB past its empty memory: the memory growth runs out of gas.
	require.NoError(t, ts.SetCode(child, []byte{
		byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH1), 4, byte(vm.PUSH3), 0x20, 0x00, 0x00,
		byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.GAS), byte(vm.CALL), byte(vm.STOP),
	}, tracing.CodeChangeUnspecified))
	env := vm.NewEVM(evmtypes.BlockContext{Transfer: misc.Transfer}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})
	tracer.OnTxStart(env.GetVMContext(), types.NewTransaction(0, parent.Value(), nil, 500_000, nil, nil), accounts.ZeroAddress)
	_, _, _, err = env.Call(accounts.ZeroAddress, parent, nil, mdgas.MdGas{Execution: 500_000}, uint256.Int{}, false)
	require.NoError(t, err)
	tracer.EmitTxEnd(&types.Receipt{}, mdgas.TxnGasUsage{}, nil)
	result, err := tracer.GetResult()
	require.NoError(t, err)
	require.JSONEq(t, `{}`, string(result))
}
