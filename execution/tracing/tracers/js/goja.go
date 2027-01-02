// Copyright 2022 The go-ethereum Authors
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
	"math/big"
	"slices"
	"sync/atomic"
	"time"

	"github.com/dlclark/regexp2/v2"
	"github.com/dop251/goja"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	jsassets "github.com/erigontech/erigon/execution/tracing/tracers/js/internal/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

var assetTracers = make(map[string]string)

// init retrieves the JavaScript transaction tracers included in go-ethereum.
func init() {
	var err error
	assetTracers, err = jsassets.Load()
	if err != nil {
		panic(err)
	}
	tracers.RegisterLookup(true, newJsTracer)
	// goja runs some patterns on regexp2, whose matches ignore Interrupt and by default never time out.
	// A pattern takes the timeout when it is compiled, so the timeout is set first.
	regexp2.DefaultMatchTimeout = regexpMatchTimeout
	bigIntProgram = goja.MustCompile("bigInt", bigIntegerJS, false)
}

// regexpMatchTimeout bounds, to about one second, how long a trace can run past its deadline inside one
// regexp2 match: regexp2 has no per-match cancel, adds its clock period to the deadline and checks it
// from time to time, so it cannot use the deadline of each trace.
const regexpMatchTimeout = time.Second

// bigIntProgram converts hex strings into big ints. Only init compiles it, after it sets the regexp2 timeout.
var bigIntProgram *goja.Program

// maxCallStackSize leaves room for a tracer that walks the call tree through a native callback
// such as Array.map, which uses two frames per EVM call frame (up to 1024 when the 63/64 gas rule
// does not apply), and stops runaway recursion before it exhausts memory or the Go stack.
// Recursion through JS getters costs more than quadratic time in goja, so a much larger limit makes
// such a tracer run for seconds.
const maxCallStackSize = 4096

var (
	errStackOverflow = fmt.Errorf("tracer exceeded the maximum call stack size of %d", maxCallStackSize)
	errInvalidThrow  = errors.New("the tracer threw a value that cannot be printed")
	errInvalidBuffer = errors.New("invalid buffer type")
)

type (
	toBigFn   = func(vm *goja.Runtime, val string) (goja.Value, error)
	toBufFn   = func(vm *goja.Runtime, val []byte) (goja.Value, error)
	fromBufFn = func(vm *goja.Runtime, buf goja.Value, allowString bool) ([]byte, error)
)

func toBuf(vm *goja.Runtime, bufType goja.Value, val []byte) (goja.Value, error) {
	// bufType is usually Uint8Array. This is equivalent to `new Uint8Array(val)` in JS.
	return vm.New(bufType, vm.ToValue(vm.NewArrayBuffer(val)))
}

func fromBuf(vm *goja.Runtime, bufType goja.Value, buf goja.Value, allowString bool) ([]byte, error) {
	if buf == nil { // goja passes nil for an argument the script left out
		return nil, errInvalidBuffer
	}
	obj := buf.ToObject(vm)
	switch obj.ClassName() {
	case "String":
		if !allowString {
			break
		}
		return common.FromHex(obj.String()), nil

	case "Array":
		var b []byte
		if err := vm.ExportTo(buf, &b); err != nil {
			return nil, err
		}
		return b, nil

	case "Object":
		constructor := obj.Get("constructor")
		if constructor == nil || !constructor.SameAs(bufType) {
			break
		}
		buffer := obj.Get("buffer")
		if buffer == nil {
			break
		}
		if b, ok := buffer.Export().(goja.ArrayBuffer); ok {
			return b.Bytes(), nil
		}
	}
	return nil, errInvalidBuffer
}

// jsTracer is an implementation of the Tracer interface which evaluates
// JS functions on the relevant EVM hooks. It uses Goja as its JS engine.
type jsTracer struct {
	vm                *goja.Runtime
	env               *tracing.VMContext
	toBig             toBigFn               // Converts a hex string into a JS bigint
	toBuf             toBufFn               // Converts a []byte into a JS buffer
	fromBuf           fromBufFn             // Converts an array, hex string or Uint8Array to a []byte
	ctx               map[string]goja.Value // KV-bag passed to JS in `result`
	activePrecompiles []accounts.Address    // List of active precompiles at current block
	traceStep         bool                  // True if tracer object exposes a `step()` method
	traceFrame        bool                  // True if tracer object exposes the `enter()` and `exit()` methods
	err               error                 // Any error that should stop tracing
	obj               *goja.Object          // Trace object
	stopped           atomic.Bool
	delegate          accounts.Address // the delegate a call frame loads its code from, until the frame enters

	// Methods exposed by tracer
	result        goja.Callable
	fault         goja.Callable
	step          goja.Callable
	enter         goja.Callable
	exit          goja.Callable
	accountRead   goja.Callable
	storageAccess goja.Callable
	txStart       goja.Callable

	// Underlying structs being passed into JS
	log         *steplog
	frame       *callframe
	frameResult *callframeResult

	// Goja-wrapping of types prepared for JS consumption
	logValue         goja.Value
	dbValue          goja.Value
	frameValue       goja.Value
	frameResultValue goja.Value
}

// newJsTracer instantiates a new JS tracer instance. code is either
// the name of a built-in JS tracer or a Javascript snippet which
// evaluates to an expression returning an object with certain methods.
// The methods `result` and `fault` are required to be present.
// The methods `step`, `enter`, `exit`, `accountRead`, `storageAccess` and `txStart` are optional,
// but note that `enter` and `exit` always go together.
// accountRead(addr, db, ctx) receives a byte-buffer address before a precompile
// reads that account, after the account access gas is paid, and the EIP-7702 or
// EIP-7851 delegate a call frame loads its code from, when the frame starts, even if
// the frame then fails before the code runs. ctx contains
// the transaction context available so far; completion fields such as gasUsed are not set yet.
// storageAccess(addr, slot, db, ctx) receives byte buffers for an account and one of its
// storage slots when protocol code reads or writes the slot without executing SLOAD or
// SSTORE, after the access is paid and before a write changes the slot.
// txStart(addrs, db) runs before a transaction changes any state. addrs holds byte-buffer
// addresses of the accounts the transaction names: the sender, the recipient, the address a
// creation deploys to or the frame targets, and the signers of its EIP-7702 authorizations.
func newJsTracer(code string, ctx *tracers.Context, cfg json.RawMessage) (tracer *tracers.Tracer, err error) {
	if c, ok := assetTracers[code]; ok {
		code = c
	}
	vm := goja.New()
	vm.SetMaxCallStackSize(maxCallStackSize)
	if ctx != nil && ctx.Ctx != nil {
		defer context.AfterFunc(ctx.Ctx, func() { vm.Interrupt("execution timeout") })()
	}
	defer func() {
		if r := recover(); r != nil {
			tracer, err = nil, uncatchableError(r)
		}
		err = plainError(vm, err)
	}()
	// By default field names are exported to JS as is, i.e. capitalized.
	vm.SetFieldNameMapper(goja.UncapFieldNameMapper())
	t := &jsTracer{
		vm:  vm,
		ctx: make(map[string]goja.Value),
	}
	if ctx == nil {
		ctx = new(tracers.Context)
	}
	if ctx.BlockHash != (common.Hash{}) {
		t.ctx["blockHash"] = vm.ToValue(ctx.BlockHash[:])
		if ctx.TxHash != (common.Hash{}) {
			t.ctx["txIndex"] = vm.ToValue(ctx.TxIndex)
			t.ctx["txHash"] = vm.ToValue(ctx.TxHash[:])
		}
	}

	if err := t.setTypeConverters(); err != nil {
		return nil, err
	}
	t.setBuiltinFunctions()
	ret, err := vm.RunString("(" + code + ")")
	if err != nil {
		return nil, err
	}
	// Check tracer's interface for required and optional methods.
	// ToObject on null/undefined and a getter that throws both panic;
	// vm.Try returns either as an error.
	var obj *goja.Object
	if ex := vm.Try(func() { obj = ret.ToObject(vm) }); ex != nil {
		return nil, ex
	}
	method := func(name string) (fn goja.Callable, ok bool, err error) {
		// vm.Try does not catch stack overflow or interrupt; they panic through it.
		defer func() {
			if r := recover(); r != nil {
				fn, ok, err = nil, false, fmt.Errorf("trace object property %s: %w", name, plainError(vm, uncatchableError(r)))
			}
		}()
		if ex := vm.Try(func() { fn, ok = goja.AssertFunction(obj.Get(name)) }); ex != nil {
			return nil, false, fmt.Errorf("trace object property %s: %w", name, plainError(vm, ex))
		}
		return fn, ok, nil
	}
	t.obj = obj
	var ok bool
	if t.result, ok, err = method("result"); err != nil {
		return nil, err
	} else if !ok {
		return nil, errors.New("trace object must expose a function result()")
	}
	if t.fault, ok, err = method("fault"); err != nil {
		return nil, err
	} else if !ok {
		return nil, errors.New("trace object must expose a function fault()")
	}
	if t.step, t.traceStep, err = method("step"); err != nil {
		return nil, err
	}
	if t.enter, t.traceFrame, err = method("enter"); err != nil {
		return nil, err
	}
	var hasExit bool
	if t.exit, hasExit, err = method("exit"); err != nil {
		return nil, err
	}
	if t.traceFrame != hasExit {
		return nil, errors.New("trace object must expose either both or none of enter() and exit()")
	}
	if t.accountRead, _, err = method("accountRead"); err != nil {
		return nil, err
	}
	if t.storageAccess, _, err = method("storageAccess"); err != nil {
		return nil, err
	}
	if t.txStart, _, err = method("txStart"); err != nil {
		return nil, err
	}

	// Pass in config
	setup, hasSetup, err := method("setup")
	if err != nil {
		return nil, err
	}
	if hasSetup {
		cfgStr := "{}"
		if cfg != nil {
			cfgStr = string(cfg)
		}
		if _, err := setup(obj, vm.ToValue(cfgStr)); err != nil {
			return nil, err
		}
	}
	// Setup objects carrying data to JS. These are created once and re-used.
	t.log = &steplog{
		vm:       vm,
		op:       &opObj{vm: vm},
		memory:   &memoryObj{vm: vm, toBig: t.toBig, toBuf: t.toBuf},
		stack:    &stackObj{vm: vm, toBig: t.toBig},
		contract: &contractObj{vm: vm, toBig: t.toBig, toBuf: t.toBuf},
	}
	t.frame = &callframe{vm: vm, toBig: t.toBig, toBuf: t.toBuf}
	t.frameResult = &callframeResult{vm: vm, toBuf: t.toBuf}
	t.frameValue = t.frame.setupObject()
	t.frameResultValue = t.frameResult.setupObject()
	t.logValue = t.log.setupObject()
	hooks := &tracing.Hooks{
		OnTxStart:           t.OnTxStart,
		OnSystemCallStartV2: t.OnSystemCallStartV2,
		OnTxEndV2:           t.OnTxEndV2,
		OnEnterV2:           t.OnEnterV2,
		OnExitV2:            t.OnExitV2,
		OnOpcodeV2:          t.OnOpcodeV2,
		OnFaultV2:           t.OnFaultV2,
	}
	if t.accountRead != nil {
		hooks.OnAccountRead = t.OnAccountRead
		hooks.OnDelegateRead = t.OnDelegateRead
	}
	if t.storageAccess != nil {
		hooks.OnStorageAccess = t.OnStorageAccess
	}
	return &tracers.Tracer{
		Hooks:     hooks,
		GetResult: t.GetResult,
		Stop:      t.Stop,
	}, nil
}

// OnTxStart implements the Tracer interface and is invoked at the beginning of
// transaction processing.
func (t *jsTracer) OnTxStart(env *tracing.VMContext, tx types.Transaction, from accounts.Address) {
	t.onExecutionStart(env, tx.GetGasLimit())
	if t.txStart == nil || t.err != nil {
		return
	}
	named := []common.Address{from.Value()}
	if frameTx, ok := tx.Unwrap().(*types.FrameTransaction); ok {
		for i := range frameTx.Frames {
			named = append(named, frameTx.Frames[i].ResolvedTarget(frameTx.SenderAddress))
		}
	} else if to := tx.GetTo(); to != nil {
		named = append(named, *to)
	} else {
		nonce, err := env.TransactionState.GetNonce(from)
		if err != nil {
			t.onError("txStart", err)
			return
		}
		named = append(named, types.CreateAddress(from.Value(), nonce))
	}
	auths := tx.GetAuthorizations()
	for i := 0; i < len(auths) && !t.stopped.Load(); i++ {
		if signer, err := auths[i].RecoverSigner(); err == nil {
			named = append(named, signer)
		}
	}
	bufs := make([]any, len(named))
	for i := range named {
		buf, err := t.toBuf(t.vm, named[i][:])
		if err != nil {
			t.onError("txStart", err)
			return
		}
		bufs[i] = buf
	}
	if _, err := t.txStart(t.obj, t.vm.NewArray(bufs...), t.dbValue); err != nil {
		t.onError("txStart", err)
	}
}

func (t *jsTracer) OnSystemCallStartV2(env *tracing.VMContext) {
	t.onExecutionStart(env, 0)
}

func (t *jsTracer) onExecutionStart(env *tracing.VMContext, gasLimit uint64) {
	t.env = env

	db := &dbObj{ts: env.TransactionState, vm: t.vm, toBig: t.toBig, toBuf: t.toBuf, fromBuf: t.fromBuf}
	t.dbValue = db.setupObject()
	t.activePrecompiles = vm.ActivePrecompiles(env.Rules)
	t.ctx["block"] = t.vm.ToValue(t.env.BlockNumber)
	t.ctx["gas"] = t.vm.ToValue(gasLimit)
	gasPriceBig, err := t.toBig(t.vm, env.GasPrice.String())
	if err != nil {
		t.err = err
		return
	}
	t.ctx["gasPrice"] = gasPriceBig
	var coinbaseValue common.Address
	if !env.Coinbase.IsNil() {
		coinbaseValue = env.Coinbase.Value()
	}
	coinbase, err := t.toBuf(t.vm, coinbaseValue[:])
	if err != nil {
		t.err = err
		return
	}
	t.ctx["coinbase"] = t.vm.ToValue(coinbase)
}

// OnTxEndV2 implements the Tracer interface and is invoked at the end of
// transaction processing.
func (t *jsTracer) OnTxEndV2(receipt *types.Receipt, txnGasUsage mdgas.TxnGasUsage, err error) {
	if err != nil {
		// Don't override vm error
		if _, ok := t.ctx["error"]; !ok {
			t.ctx["error"] = t.vm.ToValue(err.Error())
		}
		return
	}
	t.ctx["gasUsed"] = t.vm.ToValue(receipt.GasUsed)
	if t.env.Rules.IsAmsterdam {
		t.ctx["regularGasUsed"] = t.vm.ToValue(txnGasUsage.BlockExecutionGasUsed)
		t.ctx["stateGasUsed"] = t.vm.ToValue(txnGasUsage.BlockStateGasUsed)
		t.ctx["gasRefund"] = t.vm.ToValue(txnGasUsage.GasRefund)
	}
}

// onStart implements the Tracer interface to initialize the tracing operation.
func (t *jsTracer) onStart(from accounts.Address, to accounts.Address, create bool, input []byte, gas mdgas.MdGas, value uint256.Int) {
	if t.err != nil {
		return
	}
	if create {
		t.ctx["type"] = t.vm.ToValue("CREATE")
	} else {
		t.ctx["type"] = t.vm.ToValue("CALL")
	}
	fromValue := from.Value()
	t.ctx["from"] = t.vm.ToValue(fromValue[:])
	toValue := to.Value()
	t.ctx["to"] = t.vm.ToValue(toValue[:])
	t.ctx["input"] = t.vm.ToValue(append([]byte{}, input...))
	if gas.State != 0 {
		t.ctx["stateGas"] = t.vm.ToValue(gas.State)
	}
	valueBig, err := t.toBig(t.vm, value.ToBig().String())
	if err != nil {
		t.err = err
		return
	}
	t.ctx["value"] = valueBig
}

// OnOpcodeV2 implements the Tracer interface to trace a single step of VM execution
func (t *jsTracer) OnOpcodeV2(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, rData []byte, depth int, err error) {
	if !t.traceStep {
		return
	}
	if t.err != nil {
		return
	}

	log := t.log
	log.op.op = vm.OpCode(op)
	log.memory.memory = scope.MemoryData()
	log.stack.stack = scope.StackData()
	log.contract.scope = scope
	log.pc = pc
	log.gas = gas
	log.cost = cost
	log.refund = scope.RefundBeforeOpcode()
	log.depth = depth
	log.err = err
	if _, err := t.step(t.obj, t.logValue, t.dbValue); err != nil {
		t.onError("step", err)
	}
}

func (t *jsTracer) OnAccountRead(addr accounts.Address) {
	if t.err != nil {
		return
	}
	address := addr.Value()
	value, err := t.toBuf(t.vm, address[:])
	if err != nil {
		t.onError("accountRead", err)
		return
	}
	if _, err := t.accountRead(t.obj, value, t.dbValue, t.vm.ToValue(t.ctx)); err != nil {
		t.onError("accountRead", err)
	}
}

func (t *jsTracer) OnStorageAccess(addr accounts.Address, slot accounts.StorageKey) {
	if t.err != nil {
		return
	}
	address, key := addr.Value(), slot.Value()
	addrValue, err := t.toBuf(t.vm, address[:])
	if err != nil {
		t.onError("storageAccess", err)
		return
	}
	slotValue, err := t.toBuf(t.vm, key[:])
	if err != nil {
		t.onError("storageAccess", err)
		return
	}
	if _, err := t.storageAccess(t.obj, addrValue, slotValue, t.dbValue, t.vm.ToValue(t.ctx)); err != nil {
		t.onError("storageAccess", err)
	}
}

// OnFaultV2 implements the Tracer interface to trace an execution fault
func (t *jsTracer) OnFaultV2(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, depth int, err error) {
	if t.err != nil {
		return
	}
	t.log.gas = gas
	t.log.cost = cost
	t.log.err = err
	if _, err := t.fault(t.obj, t.logValue, t.dbValue); err != nil {
		t.onError("fault", err)
	}
}

// onEnd is called after the call finishes to finalize the tracing.
func (t *jsTracer) onEnd(output []byte, err error) {
	t.ctx["output"] = t.vm.ToValue(append([]byte{}, output...))
	if err != nil {
		t.ctx["error"] = t.vm.ToValue(err.Error())
	}
}

// OnEnterV2 is called when EVM enters a new scope (via call, create or selfdestruct).
func (t *jsTracer) OnEnterV2(depth int, typ byte, from accounts.Address, to accounts.Address, precompile bool, input []byte, gas mdgas.MdGas, value uint256.Int, code []byte) {
	if t.err != nil {
		return
	}
	if depth == 0 {
		t.onStart(from, to, vm.OpCode(typ) == vm.CREATE, input, gas, value)
	}
	if !t.delegate.IsNil() {
		delegate := t.delegate
		t.delegate = accounts.NilAddress
		t.OnAccountRead(delegate)
	}
	if depth == 0 || !t.traceFrame || t.err != nil {
		return
	}

	t.frame.typ = vm.OpCode(typ).String()
	t.frame.from = from
	t.frame.to = to
	t.frame.input = bytes.Clone(input)
	t.frame.gas = gas
	t.frame.value = nil
	t.frame.value = value.ToBig()

	if _, err := t.enter(t.obj, t.frameValue); err != nil {
		t.onError("enter", err)
	}
}

// OnDelegateRead keeps the delegate until the frame enters, so a top-level delegate sees the ctx that onStart sets.
func (t *jsTracer) OnDelegateRead(delegate accounts.Address) {
	t.delegate = delegate
}

// OnExitV2 is called when EVM exits a scope, even if the scope didn't
// execute any code.
func (t *jsTracer) OnExitV2(depth int, output []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool) {
	if t.err != nil {
		return
	}

	if depth == 0 {
		t.onEnd(output, err)
		return
	}

	if !t.traceFrame {
		return
	}

	t.frameResult.gasUsed = gasUsed
	t.frameResult.output = bytes.Clone(output)
	t.frameResult.err = err

	if _, err := t.exit(t.obj, t.frameResultValue); err != nil {
		t.onError("exit", err)
	}
}

// GetResult calls the Javascript 'result' function and returns its value, or any accumulated error.
// The error that stopped the trace wins over an error of 'result', which often follows from it.
func (t *jsTracer) GetResult() (json.RawMessage, error) {
	encoded, err := t.encodeResult()
	if t.err != nil {
		return encoded, plainError(t.vm, t.err)
	}
	return encoded, err
}

func (t *jsTracer) encodeResult() (json.RawMessage, error) {
	ctx := t.vm.ToValue(t.ctx)
	res, err := t.result(t.obj, ctx, t.dbValue)
	if err != nil {
		return nil, wrapError(t.vm, "result", err)
	}
	var encoded []byte
	// json.Marshal may call errors.Is on a toJSON error, which runs JavaScript.
	if ex := t.vm.Try(func() { encoded, err = marshalResult(t.vm, res) }); ex != nil {
		err = ex
	}
	if err != nil {
		return nil, plainError(t.vm, err)
	}
	return json.RawMessage(encoded), nil
}

func marshalResult(vm *goja.Runtime, res goja.Value) (encoded []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			encoded, err = nil, wrapError(vm, "result", uncatchableError(r))
		}
	}()
	if !goja.IsString(res) && !goja.IsBigInt(res) {
		return json.Marshal(res)
	}
	// A string or BigInt is stringified as the "" property of an object without a prototype, as
	// JSON.stringify does: a string keeps its UTF-16 code units and runs no toJSON hook, and a BigInt
	// hook gets the key "". json.Marshal does not encode a long concatenated string as a string.
	holder := vm.CreateObject(nil)
	if err := holder.Set("", res); err != nil {
		return nil, err
	}
	encoded, err = json.Marshal(holder)
	if err != nil {
		return nil, err
	}
	if string(encoded) == "{}" { // a toJSON hook returned undefined, a Symbol or a function
		return json.Marshal(goja.Undefined())
	}
	return encoded[len(`{"":`) : len(encoded)-1], nil
}

// Stop terminates execution of the tracer at the first opportune moment.
func (t *jsTracer) Stop(err error) {
	t.stopped.Store(true)
	t.vm.Interrupt(err)
}

// onError records err: later hooks skip, and GetResult returns it.
func (t *jsTracer) onError(context string, err error) {
	t.err = wrapError(t.vm, context, err)
}

func wrapError(vm *goja.Runtime, context string, err error) error {
	return fmt.Errorf("%w    in server-side tracer function '%v'", plainError(vm, err), context)
}

func plainError(vm *goja.Runtime, err error) (plain error) {
	exception, ok := errors.AsType[*goja.Exception](err)
	if !ok {
		return describeStackOverflow(err)
	}
	defer func() {
		if r := recover(); r != nil {
			plain = uncatchableError(r)
			if _, ok := errors.AsType[*goja.Exception](plain); ok {
				plain = errInvalidThrow
			}
			plain = describeStackOverflow(plain)
		}
	}()
	var msg string
	if ex := vm.Try(func() { msg = exception.Error() }); ex != nil {
		return errInvalidThrow
	}
	return errors.New(msg)
}

// uncatchableError returns the goja error that vm.Try does not catch and that reaches Go as a panic,
// for instance from Object.Get or Object.MarshalJSON. It re-panics on any other value.
func uncatchableError(r any) error {
	switch err := r.(type) {
	case *goja.InterruptedError, *goja.StackOverflowError:
		return err.(error)
	default:
		panic(r)
	}
}

// describeStackOverflow replaces goja's StackOverflowError, whose message is "<nil>".
func describeStackOverflow(err error) error {
	if _, ok := errors.AsType[*goja.StackOverflowError](err); ok {
		return errStackOverflow
	}
	return err
}

// setBuiltinFunctions injects Go functions which are available to tracers into the environment.
// It depends on type converters having been set up.
func (t *jsTracer) setBuiltinFunctions() {
	vm := t.vm
	// TODO: load console from goja-nodejs
	_ = vm.Set("toHex", func(v goja.Value) string {
		b, err := t.fromBuf(vm, v, false)
		if err != nil {
			vm.Interrupt(err)
			return ""
		}
		return hexutil.Encode(b)
	})
	_ = vm.Set("toWord", func(v goja.Value) goja.Value {
		// TODO: add test with []byte len < 32 or > 32
		b, err := t.fromBuf(vm, v, true)
		if err != nil {
			vm.Interrupt(err)
			return nil
		}
		word := common.BytesToHash(b)
		b = word[:]
		res, err := t.toBuf(vm, b)
		if err != nil {
			vm.Interrupt(err)
			return nil
		}
		return res
	})
	_ = vm.Set("toAddress", func(v goja.Value) goja.Value {
		a, err := t.fromBuf(vm, v, true)
		if err != nil {
			vm.Interrupt(err)
			return nil
		}
		addr := common.BytesToAddress(a)
		a = addr[:]
		res, err := t.toBuf(vm, a)
		if err != nil {
			vm.Interrupt(err)
			return nil
		}
		return res
	})
	_ = vm.Set("toContract", func(from goja.Value, nonce uint) goja.Value {
		a, err := t.fromBuf(vm, from, true)
		if err != nil {
			vm.Interrupt(err)
			return nil
		}
		addr := common.BytesToAddress(a)
		contractAddr := types.CreateAddress(addr, uint64(nonce))
		b := contractAddr[:]
		res, err := t.toBuf(vm, b)
		if err != nil {
			vm.Interrupt(err)
			return nil
		}
		return res
	})
	_ = vm.Set("toContract2", func(from goja.Value, salt string, initcode goja.Value) goja.Value {
		a, err := t.fromBuf(vm, from, true)
		if err != nil {
			vm.Interrupt(err)
			return nil
		}
		addr := common.BytesToAddress(a)
		code, err := t.fromBuf(vm, initcode, true)
		if err != nil {
			vm.Interrupt(err)
			return nil
		}
		code = bytes.Clone(code)
		codeHash := accounts.InternCodeHash(crypto.Keccak256Hash(code))
		contractAddr := types.CreateAddress2(addr, common.HexToHash(salt), codeHash)
		b := contractAddr[:]
		res, err := t.toBuf(vm, b)
		if err != nil {
			vm.Interrupt(err)
			return nil
		}
		return res
	})
	_ = vm.Set("isPrecompiled", func(v goja.Value) bool {
		a, err := t.fromBuf(vm, v, true)
		if err != nil {
			vm.Interrupt(err)
			return false
		}
		addr := accounts.InternAddress(common.BytesToAddress(a))
		return slices.Contains(t.activePrecompiles, addr)
	})
	_ = vm.Set("slice", func(slice goja.Value, start, end int) goja.Value {
		b, err := t.fromBuf(vm, slice, false)
		if err != nil {
			vm.Interrupt(err)
			return nil
		}
		if start < 0 || start > end || end > len(b) {
			vm.Interrupt(fmt.Sprintf("Tracer accessed out of bound memory: available %d, offset %d, size %d", len(b), start, end-start))
			return nil
		}
		res, err := t.toBuf(vm, b[start:end])
		if err != nil {
			vm.Interrupt(err)
			return nil
		}
		return res
	})
}

// setTypeConverters sets up utilities for converting Go types into those
// suitable for JS consumption.
func (t *jsTracer) setTypeConverters() error {
	// Inject bigint logic.
	toBigCode, err := t.vm.RunProgram(bigIntProgram)
	if err != nil {
		return err
	}
	// Used to create JS bigint objects from go.
	toBigFn, ok := goja.AssertFunction(toBigCode)
	if !ok {
		return errors.New("failed to bind bigInt func")
	}
	toBigWrapper := func(vm *goja.Runtime, val string) (goja.Value, error) {
		return toBigFn(goja.Undefined(), vm.ToValue(val))
	}
	t.toBig = toBigWrapper
	// NOTE: We need this workaround to create JS buffers because
	// goja doesn't at the moment expose constructors for typed arrays.
	//
	// Cache uint8ArrayType once to be used every time for less overhead.
	uint8ArrayType := t.vm.Get("Uint8Array")
	toBufWrapper := func(vm *goja.Runtime, val []byte) (goja.Value, error) {
		return toBuf(vm, uint8ArrayType, val)
	}
	t.toBuf = toBufWrapper
	fromBufWrapper := func(vm *goja.Runtime, buf goja.Value, allowString bool) ([]byte, error) {
		return fromBuf(vm, uint8ArrayType, buf, allowString)
	}
	t.fromBuf = fromBufWrapper
	return nil
}

type opObj struct {
	vm *goja.Runtime
	op vm.OpCode
}

func (o *opObj) ToNumber() int {
	return int(o.op)
}

func (o *opObj) ToString() string {
	return o.op.String()
}

func (o *opObj) IsPush() bool {
	return o.op == vm.PUSH0 || o.op.IsPushWithImmediateArgs()
}

func (o *opObj) setupObject() *goja.Object {
	obj := o.vm.NewObject()
	_ = obj.Set("toNumber", o.vm.ToValue(o.ToNumber))
	_ = obj.Set("toString", o.vm.ToValue(o.ToString))
	_ = obj.Set("isPush", o.vm.ToValue(o.IsPush))
	return obj
}

type memoryObj struct {
	memory []byte
	vm     *goja.Runtime
	toBig  toBigFn
	toBuf  toBufFn
}

func (mo *memoryObj) Slice(begin, end int64) goja.Value {
	b, err := mo.slice(begin, end)
	if err != nil {
		mo.vm.Interrupt(err)
		return nil
	}
	res, err := mo.toBuf(mo.vm, b)
	if err != nil {
		mo.vm.Interrupt(err)
		return nil
	}
	return res
}

// slice returns the requested range of memory as a byte slice.
func (mo *memoryObj) slice(begin, end int64) ([]byte, error) {
	if end == begin {
		return []byte{}, nil
	}
	if end < begin || begin < 0 {
		return nil, fmt.Errorf("tracer accessed out of bound memory: offset %d, end %d", begin, end)
	}
	slice, err := tracers.GetMemoryCopyPadded(mo.memory, begin, end-begin)
	if err != nil {
		return nil, err
	}
	return slice, nil
}

func (mo *memoryObj) GetUint(addr int64) goja.Value {
	value, err := mo.getUint(addr)
	if err != nil {
		mo.vm.Interrupt(err)
		return nil
	}
	res, err := mo.toBig(mo.vm, value.String())
	if err != nil {
		mo.vm.Interrupt(err)
		return nil
	}
	return res
}

// getUint returns the 32 bytes at the specified address interpreted as a uint.
func (mo *memoryObj) getUint(addr int64) (*big.Int, error) {
	if len(mo.memory) < int(addr)+32 || addr < 0 {
		return nil, fmt.Errorf("tracer accessed out of bound memory: available %d, offset %d, size %d", len(mo.memory), addr, 32)
	}
	return new(big.Int).SetBytes(tracers.MemoryPtr(mo.memory, addr, 32)), nil
}

func (mo *memoryObj) Length() int {
	return len(mo.memory)
}

func (mo *memoryObj) setupObject() *goja.Object {
	o := mo.vm.NewObject()
	_ = o.Set("slice", mo.vm.ToValue(mo.Slice))
	_ = o.Set("getUint", mo.vm.ToValue(mo.GetUint))
	_ = o.Set("length", mo.vm.ToValue(mo.Length))
	return o
}

type stackObj struct {
	stack []uint256.Int
	vm    *goja.Runtime
	toBig toBigFn
}

func (s *stackObj) Peek(idx int) goja.Value {
	value, err := s.peek(idx)
	if err != nil {
		s.vm.Interrupt(err)
		return nil
	}
	res, err := s.toBig(s.vm, value.String())
	if err != nil {
		s.vm.Interrupt(err)
		return nil
	}
	return res
}

// peek returns the nth-from-the-top element of the stack.
func (s *stackObj) peek(idx int) (*big.Int, error) {
	if len(s.stack) <= idx || idx < 0 {
		return nil, fmt.Errorf("tracer accessed out of bound stack: size %d, index %d", len(s.stack), idx)
	}
	return tracers.StackBack(s.stack, idx).ToBig(), nil
}

func (s *stackObj) Length() int {
	return len(s.stack)
}

func (s *stackObj) setupObject() *goja.Object {
	o := s.vm.NewObject()
	_ = o.Set("peek", s.vm.ToValue(s.Peek))
	_ = o.Set("length", s.vm.ToValue(s.Length))
	return o
}

type dbObj struct {
	ts      tracing.TransactionState
	vm      *goja.Runtime
	toBig   toBigFn
	toBuf   toBufFn
	fromBuf fromBufFn
}

func (do *dbObj) GetBalance(addrSlice goja.Value) goja.Value {
	a, err := do.fromBuf(do.vm, addrSlice, false)
	if err != nil {
		do.vm.Interrupt(err)
		return nil
	}
	addr := accounts.InternAddress(common.BytesToAddress(a))
	value, err := do.ts.GetBalance(addr)
	if err != nil {
		do.vm.Interrupt(err)
		return nil
	}
	res, err := do.toBig(do.vm, value.ToBig().String())
	if err != nil {
		do.vm.Interrupt(err)
		return nil
	}
	return res
}

func (do *dbObj) GetNonce(addrSlice goja.Value) uint64 {
	a, err := do.fromBuf(do.vm, addrSlice, false)
	if err != nil {
		do.vm.Interrupt(err)
		return 0
	}
	addr := accounts.InternAddress(common.BytesToAddress(a))
	nonce, err := do.ts.GetNonce(addr)
	if err != nil {
		do.vm.Interrupt(err)
		return 0
	}
	return nonce
}

func (do *dbObj) GetCode(addrSlice goja.Value) goja.Value {
	a, err := do.fromBuf(do.vm, addrSlice, false)
	if err != nil {
		do.vm.Interrupt(err)
		return nil
	}
	addr := accounts.InternAddress(common.BytesToAddress(a))
	code, err := do.ts.GetCode(addr)
	if err != nil {
		do.vm.Interrupt(err)
		return nil
	}
	// The JS buffer is writable and code may be shared with other readers.
	res, err := do.toBuf(do.vm, bytes.Clone(code))
	if err != nil {
		do.vm.Interrupt(err)
		return nil
	}
	return res
}

func (do *dbObj) GetState(addrSlice goja.Value, hashSlice goja.Value) goja.Value {
	a, err := do.fromBuf(do.vm, addrSlice, false)
	if err != nil {
		do.vm.Interrupt(err)
		return nil
	}
	addr := accounts.InternAddress(common.BytesToAddress(a))
	h, err := do.fromBuf(do.vm, hashSlice, false)
	if err != nil {
		do.vm.Interrupt(err)
		return nil
	}
	hash := accounts.InternKey(common.BytesToHash(h))
	outValue, err := do.ts.GetState(addr, hash)
	if err != nil {
		do.vm.Interrupt(err)
		return nil
	}
	res, err := do.toBuf(do.vm, outValue.PaddedBytes(32))
	if err != nil {
		do.vm.Interrupt(err)
		return nil
	}
	return res
}

func (do *dbObj) Exists(addrSlice goja.Value) bool {
	a, err := do.fromBuf(do.vm, addrSlice, false)
	if err != nil {
		do.vm.Interrupt(err)
		return false
	}
	addr := accounts.InternAddress(common.BytesToAddress(a))
	exists, err := do.ts.Exist(addr)
	if err != nil {
		do.vm.Interrupt(err)
		return false
	}
	return exists
}

func (do *dbObj) setupObject() *goja.Object {
	o := do.vm.NewObject()
	_ = o.Set("getBalance", do.vm.ToValue(do.GetBalance))
	_ = o.Set("getNonce", do.vm.ToValue(do.GetNonce))
	_ = o.Set("getCode", do.vm.ToValue(do.GetCode))
	_ = o.Set("getState", do.vm.ToValue(do.GetState))
	_ = o.Set("exists", do.vm.ToValue(do.Exists))
	return o
}

type contractObj struct {
	scope tracing.OpContext
	vm    *goja.Runtime
	toBig toBigFn
	toBuf toBufFn
}

func (co *contractObj) GetCaller() goja.Value {
	callerValue := co.scope.Caller().Value()
	res, err := co.toBuf(co.vm, callerValue[:])
	if err != nil {
		co.vm.Interrupt(err)
		return nil
	}
	return res
}

func (co *contractObj) GetAddress() goja.Value {
	addrValue := co.scope.Address().Value()
	res, err := co.toBuf(co.vm, addrValue[:])
	if err != nil {
		co.vm.Interrupt(err)
		return nil
	}
	return res
}

func (co *contractObj) GetValue() goja.Value {
	value := co.scope.CallValue()
	res, err := co.toBig(co.vm, value.String())
	if err != nil {
		co.vm.Interrupt(err)
		return nil
	}
	return res
}

func (co *contractObj) GetInput() goja.Value {
	input := bytes.Clone(co.scope.CallInput())
	res, err := co.toBuf(co.vm, input)
	if err != nil {
		co.vm.Interrupt(err)
		return nil
	}
	return res
}

func (co *contractObj) setupObject() *goja.Object {
	o := co.vm.NewObject()
	_ = o.Set("getCaller", co.vm.ToValue(co.GetCaller))
	_ = o.Set("getAddress", co.vm.ToValue(co.GetAddress))
	_ = o.Set("getValue", co.vm.ToValue(co.GetValue))
	_ = o.Set("getInput", co.vm.ToValue(co.GetInput))
	return o
}

type callframe struct {
	vm    *goja.Runtime
	toBig toBigFn
	toBuf toBufFn

	typ   string
	from  accounts.Address
	to    accounts.Address
	input []byte
	gas   mdgas.MdGas
	value *big.Int
}

func (f *callframe) GetType() string {
	return f.typ
}

func (f *callframe) GetFrom() goja.Value {
	fromValue := f.from.Value()
	res, err := f.toBuf(f.vm, fromValue[:])
	if err != nil {
		f.vm.Interrupt(err)
		return nil
	}
	return res
}

func (f *callframe) GetTo() goja.Value {
	toValue := f.to.Value()
	res, err := f.toBuf(f.vm, toValue[:])
	if err != nil {
		f.vm.Interrupt(err)
		return nil
	}
	return res
}

func (f *callframe) GetInput() goja.Value {
	input := f.input
	res, err := f.toBuf(f.vm, input)
	if err != nil {
		f.vm.Interrupt(err)
		return nil
	}
	return res
}

func (f *callframe) GetGas() uint64 {
	return f.gas.Execution
}

func (f *callframe) GetStateGas() uint64 {
	return f.gas.State
}

func (f *callframe) GetValue() goja.Value {
	if f.value == nil {
		return goja.Undefined()
	}
	res, err := f.toBig(f.vm, f.value.String())
	if err != nil {
		f.vm.Interrupt(err)
		return nil
	}
	return res
}

func (f *callframe) setupObject() *goja.Object {
	o := f.vm.NewObject()
	_ = o.Set("getType", f.vm.ToValue(f.GetType))
	_ = o.Set("getFrom", f.vm.ToValue(f.GetFrom))
	_ = o.Set("getTo", f.vm.ToValue(f.GetTo))
	_ = o.Set("getInput", f.vm.ToValue(f.GetInput))
	_ = o.Set("getGas", f.vm.ToValue(f.GetGas))
	_ = o.Set("getStateGas", f.vm.ToValue(f.GetStateGas))
	_ = o.Set("getValue", f.vm.ToValue(f.GetValue))
	return o
}

type callframeResult struct {
	vm    *goja.Runtime
	toBuf toBufFn

	gasUsed mdgas.MdGasUsage
	output  []byte
	err     error
}

func (r *callframeResult) GetGasUsed() uint64 {
	return r.gasUsed.Execution
}

func (r *callframeResult) GetStateGasUsed() int64 {
	return r.gasUsed.State
}

func (r *callframeResult) GetOutput() goja.Value {
	res, err := r.toBuf(r.vm, r.output)
	if err != nil {
		r.vm.Interrupt(err)
		return nil
	}
	return res
}

func (r *callframeResult) GetError() goja.Value {
	if r.err != nil {
		return r.vm.ToValue(r.err.Error())
	}
	return goja.Undefined()
}

func (r *callframeResult) setupObject() *goja.Object {
	o := r.vm.NewObject()
	_ = o.Set("getGasUsed", r.vm.ToValue(r.GetGasUsed))
	_ = o.Set("getStateGasUsed", r.vm.ToValue(r.GetStateGasUsed))
	_ = o.Set("getOutput", r.vm.ToValue(r.GetOutput))
	_ = o.Set("getError", r.vm.ToValue(r.GetError))
	return o
}

type steplog struct {
	vm *goja.Runtime

	op       *opObj
	memory   *memoryObj
	stack    *stackObj
	contract *contractObj

	pc     uint64
	gas    mdgas.MdGas
	cost   mdgas.MdGasCost
	depth  int
	refund uint64
	err    error
}

func (l *steplog) GetPC() uint64          { return l.pc }
func (l *steplog) GetGas() uint64         { return l.gas.Execution }
func (l *steplog) GetStateGas() uint64    { return l.gas.State }
func (l *steplog) GetCost() uint64        { return l.cost.Execution }
func (l *steplog) GetStateGasCost() int64 { return l.cost.State }
func (l *steplog) GetDepth() int          { return l.depth }
func (l *steplog) GetRefund() uint64      { return l.refund }

func (l *steplog) GetError() goja.Value {
	if l.err != nil {
		return l.vm.ToValue(l.err.Error())
	}
	return goja.Undefined()
}

func (l *steplog) setupObject() *goja.Object {
	o := l.vm.NewObject()
	// Setup basic fields.
	_ = o.Set("getPC", l.vm.ToValue(l.GetPC))
	_ = o.Set("getGas", l.vm.ToValue(l.GetGas))
	_ = o.Set("getStateGas", l.vm.ToValue(l.GetStateGas))
	_ = o.Set("getCost", l.vm.ToValue(l.GetCost))
	_ = o.Set("getStateGasCost", l.vm.ToValue(l.GetStateGasCost))
	_ = o.Set("getDepth", l.vm.ToValue(l.GetDepth))
	_ = o.Set("getRefund", l.vm.ToValue(l.GetRefund))
	_ = o.Set("getError", l.vm.ToValue(l.GetError))
	// Setup nested objects.
	_ = o.Set("op", l.op.setupObject())
	_ = o.Set("stack", l.stack.setupObject())
	_ = o.Set("memory", l.memory.setupObject())
	_ = o.Set("contract", l.contract.setupObject())
	return o
}
