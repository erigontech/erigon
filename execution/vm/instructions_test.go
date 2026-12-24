// Copyright 2017 The go-ethereum Authors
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

//nolint:errcheck
package vm

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"math/rand/v2"
	"os"
	"strings"
	"testing"
	"unsafe"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

const opTestArg = "ABCDEF090807060504030201ffffffffffffffffffffffffffffffffffffffff"

type TwoOperandTestcase struct {
	X        string
	Y        string
	Expected string
}

type twoOperandParams struct {
	x string
	y string
}

var (
	commonParams []*twoOperandParams
	twoOpMethods map[string]executionFunc
)

func init() {
	// Params is a list of common edgecases that should be used for some common tests
	params := []string{
		"0000000000000000000000000000000000000000000000000000000000000000", // 0
		"0000000000000000000000000000000000000000000000000000000000000001", // +1
		"0000000000000000000000000000000000000000000000000000000000000005", // +5
		"7ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffe", // + max -1
		"7fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", // + max
		"8000000000000000000000000000000000000000000000000000000000000000", // - max
		"8000000000000000000000000000000000000000000000000000000000000001", // - max+1
		"fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffb", // - 5
		"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", // - 1
	}
	// Params are combined so each param is used on each 'side'
	commonParams = make([]*twoOperandParams, len(params)*len(params))
	for i, x := range params {
		for j, y := range params {
			commonParams[i*len(params)+j] = &twoOperandParams{x, y}
		}
	}
	twoOpMethods = map[string]executionFunc{
		"add":     opAdd,
		"sub":     opSub,
		"mul":     opMul,
		"div":     opDiv,
		"sdiv":    opSdiv,
		"mod":     opMod,
		"smod":    opSmod,
		"exp":     opExp,
		"signext": opSignExtend,
		"lt":      opLt,
		"gt":      opGt,
		"slt":     opSlt,
		"sgt":     opSgt,
		"eq":      opEq,
		"and":     opAnd,
		"or":      opOr,
		"xor":     opXor,
		"byte":    opByte,
		"shl":     opSHL,
		"shr":     opSHR,
		"sar":     opSAR,
	}
}

func testTwoOperandOp(t *testing.T, tests []TwoOperandTestcase, opFn executionFunc, name string) {
	var (
		evm         = NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, chain.AllProtocolChanges, Config{})
		callContext = withTestStack(&CallContext{})
		pc          = uint64(0)
	)

	for i, test := range tests {
		x := *uint256.NewInt(0).SetBytes(common.Hex2Bytes(test.X))
		y := *uint256.NewInt(0).SetBytes(common.Hex2Bytes(test.Y))
		expected := new(uint256.Int).SetBytes(common.Hex2Bytes(test.Expected))
		callContext.Stack.push(x)
		callContext.Stack.push(y)
		opFn(pc, evm, callContext)
		if callContext.Stack.top != 1 {
			t.Errorf("Expected one item on stack after %v, got %d: ", name, callContext.Stack.top)
		}
		actual := callContext.Stack.popCopy()

		if actual.Cmp(expected) != 0 {
			t.Errorf("Testcase %v %d, %v(%x, %x): expected  %x, got %x", name, i, name, x, y, expected, &actual)
		}
	}
}

func TestOpDivPowerOfTwo(t *testing.T) {
	t.Parallel()
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, chain.AllProtocolChanges, Config{})
	callContext := withTestStack(&CallContext{})
	xs := []*uint256.Int{
		uint256.NewInt(0), uint256.NewInt(7), new(uint256.Int).SetAllOne(),
		uint256.MustFromHex("0x87ffb8b26394face67d77fae3608d0891"),
		uint256.MustFromHex("0x40cf02000000000000000000000000000000000000000000000000000000000"),
	}
	one := uint256.NewInt(1)
	for n := range uint(256) {
		p := new(uint256.Int).Lsh(one, n)
		for _, y := range []*uint256.Int{p, new(uint256.Int).AddUint64(p, 1), new(uint256.Int).Sub(p, one)} {
			for _, x := range xs {
				callContext.Stack.push(*y)
				callContext.Stack.push(*x)
				opDiv(0, evm, callContext)
				got, want := callContext.Stack.popCopy(), new(uint256.Int).Div(x, y)
				require.Equal(t, want, &got, "%x / %x", x, y)
			}
		}
	}
}

func TestByteOp(t *testing.T) {
	t.Parallel()
	tests := []TwoOperandTestcase{
		{"ABCDEF0908070605040302010000000000000000000000000000000000000000", "00", "AB"},
		{"ABCDEF0908070605040302010000000000000000000000000000000000000000", "01", "CD"},
		{"00CDEF090807060504030201ffffffffffffffffffffffffffffffffffffffff", "00", "00"},
		{"00CDEF090807060504030201ffffffffffffffffffffffffffffffffffffffff", "01", "CD"},
		{"0000000000000000000000000000000000000000000000000000000000102030", "1F", "30"},
		{"0000000000000000000000000000000000000000000000000000000000102030", "1E", "20"},
		{"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "20", "00"},
		{"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "FFFFFFFFFFFFFFFF", "00"},
	}
	testTwoOperandOp(t, tests, opByte, "byte")
}

func TestSHL(t *testing.T) {
	t.Parallel()
	// Testcases from https://github.com/ethereum/EIPs/blob/master/EIPS/eip-145.md#shl-shift-left
	tests := []TwoOperandTestcase{
		{"0000000000000000000000000000000000000000000000000000000000000001", "01", "0000000000000000000000000000000000000000000000000000000000000002"},
		{"0000000000000000000000000000000000000000000000000000000000000001", "ff", "8000000000000000000000000000000000000000000000000000000000000000"},
		{"0000000000000000000000000000000000000000000000000000000000000001", "0100", "0000000000000000000000000000000000000000000000000000000000000000"},
		{"0000000000000000000000000000000000000000000000000000000000000001", "0101", "0000000000000000000000000000000000000000000000000000000000000000"},
		{"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "00", "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"},
		{"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "01", "fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffe"},
		{"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "ff", "8000000000000000000000000000000000000000000000000000000000000000"},
		{"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "0100", "0000000000000000000000000000000000000000000000000000000000000000"},
		{"0000000000000000000000000000000000000000000000000000000000000000", "01", "0000000000000000000000000000000000000000000000000000000000000000"},
		{"7fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "01", "fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffe"},
	}
	testTwoOperandOp(t, tests, opSHL, "shl")
}

func TestSHR(t *testing.T) {
	t.Parallel()
	// Testcases from https://github.com/ethereum/EIPs/blob/master/EIPS/eip-145.md#shr-logical-shift-right
	tests := []TwoOperandTestcase{
		{"0000000000000000000000000000000000000000000000000000000000000001", "00", "0000000000000000000000000000000000000000000000000000000000000001"},
		{"0000000000000000000000000000000000000000000000000000000000000001", "01", "0000000000000000000000000000000000000000000000000000000000000000"},
		{"8000000000000000000000000000000000000000000000000000000000000000", "01", "4000000000000000000000000000000000000000000000000000000000000000"},
		{"8000000000000000000000000000000000000000000000000000000000000000", "ff", "0000000000000000000000000000000000000000000000000000000000000001"},
		{"8000000000000000000000000000000000000000000000000000000000000000", "0100", "0000000000000000000000000000000000000000000000000000000000000000"},
		{"8000000000000000000000000000000000000000000000000000000000000000", "0101", "0000000000000000000000000000000000000000000000000000000000000000"},
		{"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "00", "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"},
		{"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "01", "7fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"},
		{"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "ff", "0000000000000000000000000000000000000000000000000000000000000001"},
		{"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "0100", "0000000000000000000000000000000000000000000000000000000000000000"},
		{"0000000000000000000000000000000000000000000000000000000000000000", "01", "0000000000000000000000000000000000000000000000000000000000000000"},
	}
	testTwoOperandOp(t, tests, opSHR, "shr")
}

func TestSAR(t *testing.T) {
	t.Parallel()
	// Testcases from https://github.com/ethereum/EIPs/blob/master/EIPS/eip-145.md#sar-arithmetic-shift-right
	tests := []TwoOperandTestcase{
		{"0000000000000000000000000000000000000000000000000000000000000001", "00", "0000000000000000000000000000000000000000000000000000000000000001"},
		{"0000000000000000000000000000000000000000000000000000000000000001", "01", "0000000000000000000000000000000000000000000000000000000000000000"},
		{"8000000000000000000000000000000000000000000000000000000000000000", "01", "c000000000000000000000000000000000000000000000000000000000000000"},
		{"8000000000000000000000000000000000000000000000000000000000000000", "ff", "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"},
		{"8000000000000000000000000000000000000000000000000000000000000000", "0100", "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"},
		{"8000000000000000000000000000000000000000000000000000000000000000", "0101", "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"},
		{"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "00", "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"},
		{"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "01", "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"},
		{"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "ff", "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"},
		{"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "0100", "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"},
		{"0000000000000000000000000000000000000000000000000000000000000000", "01", "0000000000000000000000000000000000000000000000000000000000000000"},
		{"4000000000000000000000000000000000000000000000000000000000000000", "fe", "0000000000000000000000000000000000000000000000000000000000000001"},
		{"7fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "f8", "000000000000000000000000000000000000000000000000000000000000007f"},
		{"7fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "fe", "0000000000000000000000000000000000000000000000000000000000000001"},
		{"7fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "ff", "0000000000000000000000000000000000000000000000000000000000000000"},
		{"7fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", "0100", "0000000000000000000000000000000000000000000000000000000000000000"},
	}

	testTwoOperandOp(t, tests, opSAR, "sar")
}

func TestAddMod(t *testing.T) {
	t.Parallel()
	var (
		evm         = NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, chain.AllProtocolChanges, Config{})
		callContext = withTestStack(&CallContext{})
		pc          = uint64(0)
	)
	tests := []struct {
		x        string
		y        string
		z        string
		expected string
	}{
		{
			"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
			"fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffe",
			"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
			"fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffe",
		},
	}
	// x + y = 0x1fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffd
	// in 256 bit repr, fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffd

	for i, test := range tests {
		x := *new(uint256.Int).SetBytes(common.Hex2Bytes(test.x))
		y := *new(uint256.Int).SetBytes(common.Hex2Bytes(test.y))
		z := *new(uint256.Int).SetBytes(common.Hex2Bytes(test.z))
		expected := new(uint256.Int).SetBytes(common.Hex2Bytes(test.expected))
		callContext.Stack.push(z)
		callContext.Stack.push(y)
		callContext.Stack.push(x)
		opAddmod(pc, evm, callContext)
		actual := callContext.Stack.popCopy()
		if actual.Cmp(expected) != 0 {
			t.Errorf("Testcase %d, expected  %x, got %x", i, expected, actual)
		}
	}
}

// MULMOD reuses a modulus's reciprocal across calls, so changing the modulus must not reuse a stale one.
func TestMulModAcrossModuli(t *testing.T) {
	t.Parallel()
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, chain.AllProtocolChanges, Config{})
	callContext := withTestStack(&CallContext{})
	hex := func(s string) *big.Int { v, _ := new(big.Int).SetString(s, 16); return v }
	m1 := hex("fffffffffffffffffffffffffffffffffffffffffffffffffffffffefffffc2f")
	m2 := hex("30644e72e131a029b85045b68181585d97816a916871ca8d3c208c16d87cfd47")
	m3 := hex("ffffffff")
	x := hex("d4c3b2a1f0e9d8c7b6a5948372615049382716051f2e3d4c5b6a798897a6b5c4")
	y := hex("1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef")
	for i, m := range []*big.Int{m1, m1, m2, m1, m3, m2} {
		want := new(big.Int).Mod(new(big.Int).Mul(x, y), m)
		callContext.Stack.push(*uint256.MustFromBig(m))
		callContext.Stack.push(*uint256.MustFromBig(y))
		callContext.Stack.push(*uint256.MustFromBig(x))
		opMulmod(0, evm, callContext)
		got := callContext.Stack.popCopy()
		require.Zero(t, want.Cmp(got.ToBig()), "call %d", i)
	}

	cached := callContext.mulmodModulus
	callContext.Stack.push(*uint256.MustFromBig(m1))
	callContext.Stack.push(*uint256.MustFromBig(y))
	callContext.Stack.push(uint256.Int{})
	opMulmod(0, evm, callContext)
	got := callContext.Stack.popCopy()
	require.True(t, got.IsZero())
	require.Equal(t, cached, callContext.mulmodModulus, "a zero product must not replace the cached modulus")
}

// getResult is a convenience function to generate the expected values
// func getResult(args []*twoOperandParams, opFn executionFunc) []TwoOperandTestcase {
// 	var (
// 		evm         = NewEVM(BlockContext{}, TxContext{}, nil, chain.AllProtocolChanges, Config{})
// 		stack       = stack.New()
// 		pc          = uint64(0)
// 	)
// 	result := make([]TwoOperandTestcase, len(args))
// 	for i, param := range args {
// 		x := new(uint256.Int).SetBytes(common.Hex2Bytes(param.x))
// 		y := new(uint256.Int).SetBytes(common.Hex2Bytes(param.y))
// 		stack.push(x)
// 		stack.push(y)
// 		opFn(&pc, evm, &callCtx{nil, stack, nil})
// 		actual := stack.pop()
// 		result[i] = TwoOperandTestcase{param.x, param.y, fmt.Sprintf("%064x", actual)}
// 	}
// 	return result
// }

// utility function to fill the json-file with testcases
// Enable this test to generate the 'testcases_xx.json' files
// func TestWriteExpectedValues(t *testing.T) {
// 	for name, method := range twoOpMethods {
// 		data, err := json.Marshal(getResult(commonParams, method))
// 		if err != nil {
// 			t.Fatal(err)
// 		}
// 		_ = os.WriteFile(fmt.Sprintf("testdata/testcases_%v.json", name), data, 0644)
// 		if err != nil {
// 			t.Fatal(err)
// 		}
// 	}
// }

// TestJsonTestcases runs through all the testcases defined as json-files
func TestJsonTestcases(t *testing.T) {
	t.Parallel()
	for name := range twoOpMethods {
		data, err := os.ReadFile(fmt.Sprintf("testdata/testcases_%v.json", name))
		if err != nil {
			t.Fatal("Failed to read file", err)
		}
		var testcases []TwoOperandTestcase
		json.Unmarshal(data, &testcases)
		testTwoOperandOp(t, testcases, twoOpMethods[name], name)
	}
}

func innerOutputsShareBuffer(cfg Config) bool {
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, chain.AllProtocolChanges, cfg)
	evm.depth = 2
	var mem Memory
	mem.Resize(32)
	a, b := evm.output(&mem, 0, 32), evm.output(&mem, 0, 32)
	return unsafe.SliceData(a) == unsafe.SliceData(b)
}

// Tracers that see outputs (callTracer, opcode tracers) keep them, so those get copies.
func TestInnerFrameOutputBufferPerTracer(t *testing.T) {
	for name, tc := range map[string]struct {
		hooks *tracing.Hooks
		share bool
	}{
		"none":   {nil, true},
		"enter":  {&tracing.Hooks{OnEnterV2: func(int, byte, accounts.Address, accounts.Address, bool, []byte, mdgas.MdGas, uint256.Int, []byte) {}}, true},
		"exit":   {&tracing.Hooks{OnExit: func(int, []byte, uint64, error, bool) {}}, false},
		"opcode": {&tracing.Hooks{OnOpcode: func(uint64, byte, uint64, uint64, tracing.OpContext, []byte, int, error) {}}, false},
	} {
		require.Equal(t, tc.share, innerOutputsShareBuffer(Config{Tracer: tc.hooks}), name)
	}
}

func TestOpMstore(t *testing.T) {
	t.Parallel()
	var (
		evm         = NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, chain.AllProtocolChanges, Config{})
		callContext = withTestStack(&CallContext{})
	)

	callContext.Memory.Resize(64)
	pc := uint64(0)
	v := "abcdef00000000000000abba000000000deaf000000c0de00100000000133700"
	callContext.Stack.push(*new(uint256.Int).SetBytes(common.Hex2Bytes(v)))
	callContext.Stack.push(uint256.Int{})
	opMstore(pc, evm, callContext)
	if got := common.Bytes2Hex(callContext.Memory.GetCopy(0, 32)); got != v {
		t.Fatalf("Mstore fail, got %v, expected %v", got, v)
	}
	callContext.Stack.push(*new(uint256.Int).SetOne())
	callContext.Stack.push(uint256.Int{})
	opMstore(pc, evm, callContext)
	if common.Bytes2Hex(callContext.Memory.GetCopy(0, 32)) != "0000000000000000000000000000000000000000000000000000000000000001" {
		t.Fatalf("Mstore failed to overwrite previous value")
	}
}

var retSink []byte

// The CALL/CREATE trace formatters must read the operands the op is about to
// pop (top-relative), not fixed slots near the array's capacity.
func TestStaticCallTraceReadsStackTop(t *testing.T) {
	callContext := withTestStack(&CallContext{})
	callContext.Memory.Resize(64)
	callContext.Memory.Set(0, 4, []byte{0xde, 0xad, 0xbe, 0xef})
	wantAddr := common.HexToAddress("0x1122334455667788990011223344556677889900")

	// STATICCALL operands, top-down: gas, addr, inOffset, inSize, retOffset, retSize
	callContext.Stack.push(uint256.Int{})                           // retSize
	callContext.Stack.push(uint256.Int{})                           // retOffset
	callContext.Stack.push(*uint256.NewInt(4))                      // inSize
	callContext.Stack.push(uint256.Int{})                           // inOffset
	callContext.Stack.push(*new(uint256.Int).SetBytes(wantAddr[:])) // addr
	callContext.Stack.push(*uint256.NewInt(21000))                  // gas

	got := stStaticCall(0, callContext)
	wantHex := fmt.Sprintf("%x", wantAddr)
	if !strings.Contains(got, wantHex) || !strings.Contains(got, "deadbeef") {
		t.Fatalf("trace read wrong stack slots: got %q, want addr %s and args deadbeef", got, wantHex)
	}
}

// CREATE2 must be wired to stCreate2 (not stCreate), which labels the op
// "CREATE2" and includes the salt operand it reads from the fourth slot.
func TestCreate2TraceWiring(t *testing.T) {
	jt := newAmsterdamInstructionSet()
	callContext := withTestStack(&CallContext{})
	callContext.Memory.Resize(64)
	callContext.Memory.Set(0, 4, []byte{0xde, 0xad, 0xbe, 0xef})

	// CREATE2 operands, top-down: endowment, offset, size, salt
	callContext.Stack.push(*uint256.NewInt(0xcafe)) // salt
	callContext.Stack.push(*uint256.NewInt(4))      // size
	callContext.Stack.push(uint256.Int{})           // offset
	callContext.Stack.push(*uint256.NewInt(7))      // endowment

	got := jt[CREATE2].string(0, callContext)
	if !strings.HasPrefix(got, "CREATE2 ") {
		t.Fatalf("CREATE2 traced with wrong formatter: got %q", got)
	}
	if !strings.Contains(got, "51966") || !strings.Contains(got, "deadbeef") {
		t.Fatalf("CREATE2 trace missing salt/input: got %q, want salt 51966 and deadbeef", got)
	}
}

func TestCreate2InitCodeAllocations(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	evm.depth = int(params.CallCreateDepth) + 1 // exclude child execution from the allocation count.
	scope := evm.getCallContext(NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{}), nil, mdgas.MdGas{Execution: 500_000})
	defer evm.putCallContext(scope)
	scope.Memory.Resize(64)
	clear(scope.Memory.Data())
	allocations := func(memorySize int, initCodeSize uint64) float64 {
		return testing.AllocsPerRun(100, func() {
			scope.Memory.store = scope.Memory.store[:memorySize]
			scope.Memory.lastGasCost = 0
			scope.Stack.Reset()
			scope.Stack.push(uint256.Int{})
			scope.Stack.push(*uint256.NewInt(initCodeSize))
			scope.Stack.push(uint256.Int{})
			scope.Stack.push(uint256.Int{})
			if _, err := gasCreate2Eip3860(evm, scope, scope.Gas(), 64); err != nil {
				t.Fatal(err)
			}
			scope.Memory.Resize(64)
			if _, _, err := opCreate2(0, evm, scope); err != nil {
				t.Fatal(err)
			}
		})
	}
	empty := allocations(64, 0)
	withoutPadding := allocations(64, 64)
	withPadding := allocations(32, 64)
	if withoutPadding > empty || withPadding > empty+1 {
		t.Fatalf("CREATE2 allocations: empty %g, in memory %g, zero-padded %g", empty, withoutPadding, withPadding)
	}
}

func TestStackPopHelpers(t *testing.T) {
	st := &Stack{data: new([stackLimit]uint256.Int)}

	// pop2Uint64 returns the low 64 bits of (top, next) and shrinks by two.
	st.push(*uint256.NewInt(0xAAAA)) // next
	st.push(*uint256.NewInt(0xBBBB)) // top
	if x, y := st.pop2Uint64(); x != 0xBBBB || y != 0xAAAA {
		t.Fatalf("pop2Uint64 = (%#x, %#x), want (0xbbbb, 0xaaaa)", x, y)
	}
	if st.len() != 0 {
		t.Fatalf("pop2Uint64 len = %d, want 0", st.len())
	}

	// popRef returns a pointer to the just-popped slot, shrinks by one, and the
	// pointed-to value stays valid until the next push reuses that slot.
	st.push(*uint256.NewInt(1)) // stays below
	st.push(*uint256.NewInt(2)) // popped by popRef
	ref := st.pop()
	if st.len() != 1 {
		t.Fatalf("popRef len = %d, want 1", st.len())
	}
	if ref.Uint64() != 2 {
		t.Fatalf("popRef value = %d, want 2", ref.Uint64())
	}
	if got := st.peek().Uint64(); got != 1 {
		t.Fatalf("popRef disturbed slot below: peek = %d, want 1", got)
	}
	if ref.Uint64() != 2 {
		t.Fatalf("popRef pointer invalidated before push: got %d, want 2", ref.Uint64())
	}
	st.push(*uint256.NewInt(9))
	if ref.Uint64() != 9 {
		t.Fatalf("push did not reuse popRef slot: ref = %d, want 9", ref.Uint64())
	}

	// popRef2Peek1 returns (top, next, third), shrinks by two, and leaves the
	// third slot as the new top so the result can be built in place.
	st.Reset()
	st.push(*uint256.NewInt(3)) // third: stays as new top
	st.push(*uint256.NewInt(2)) // next
	st.push(*uint256.NewInt(1)) // top
	x, y, z := st.pop2Peek1()
	if x.Uint64() != 1 || y.Uint64() != 2 || z.Uint64() != 3 {
		t.Fatalf("popRef2Peek1 = (%d, %d, %d), want (1, 2, 3)", x.Uint64(), y.Uint64(), z.Uint64())
	}
	if st.len() != 1 {
		t.Fatalf("popRef2Peek1 len = %d, want 1", st.len())
	}
	if st.peek() != z {
		t.Fatalf("popRef2Peek1 left wrong slot on top: peek = %p, want %p", st.peek(), z)
	}

	// dup takes a depth below the top: dup(0) duplicates the top item.
	st.Reset()
	st.push(*uint256.NewInt(7)) // depth 1
	st.push(*uint256.NewInt(8)) // depth 0
	st.dup(1)
	if st.len() != 3 || st.peek().Uint64() != 7 {
		t.Fatalf("dup(1) = (len %d, top %d), want (3, 7)", st.len(), st.peek().Uint64())
	}
}

func TestOpTstore(t *testing.T) {
	t.Parallel()
	var (
		state       = state.New(nil)
		evm         = NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, state, chain.AllProtocolChanges, Config{})
		caller      = accounts.ZeroAddress
		to          = accounts.InternAddress(common.Address{1})
		callContext = withTestStack(&CallContext{Contract: *NewContract(caller, to, uint256.Int{})})
		value       = common.Hex2Bytes("abcdef00000000000000abba000000000deaf000000c0de00100000000133700")
	)
	defer state.Close()

	pc := uint64(0)
	// push the value to the stack
	callContext.Stack.push(*new(uint256.Int).SetBytes(value))
	// push the location to the stack
	callContext.Stack.push(uint256.Int{})
	opTstore(pc, evm, callContext)
	// there should be no elements on the stack after TSTORE
	if callContext.Stack.len() != 0 {
		t.Fatal("stack wrong size")
	}
	// push the location to the stack
	callContext.Stack.push(uint256.Int{})
	opTload(pc, evm, callContext)
	// there should be one element on the stack after TLOAD
	if callContext.Stack.len() != 1 {
		t.Fatal("stack wrong size")
	}
	val := callContext.Stack.peek()
	if !bytes.Equal(val.Bytes(), value) {
		t.Fatal("incorrect element read from transient storage")
	}
}

func TestCreate2Addreses(t *testing.T) {
	t.Parallel()
	type testcase struct {
		origin   string
		salt     string
		code     string
		expected string
	}

	for i, tt := range []testcase{
		{
			origin:   "0x0000000000000000000000000000000000000000",
			salt:     "0x0000000000000000000000000000000000000000",
			code:     "0x00",
			expected: "0x4d1a2e2bb4f88f0250f26ffff098b0b30b26bf38",
		},
		{
			origin:   "0xdeadbeef00000000000000000000000000000000",
			salt:     "0x0000000000000000000000000000000000000000",
			code:     "0x00",
			expected: "0xB928f69Bb1D91Cd65274e3c79d8986362984fDA3",
		},
		{
			origin:   "0xdeadbeef00000000000000000000000000000000",
			salt:     "0xfeed000000000000000000000000000000000000",
			code:     "0x00",
			expected: "0xD04116cDd17beBE565EB2422F2497E06cC1C9833",
		},
		{
			origin:   "0x0000000000000000000000000000000000000000",
			salt:     "0x0000000000000000000000000000000000000000",
			code:     "0xdeadbeef",
			expected: "0x70f2b2914A2a4b783FaEFb75f459A580616Fcb5e",
		},
		{
			origin:   "0x00000000000000000000000000000000deadbeef",
			salt:     "0xcafebabe",
			code:     "0xdeadbeef",
			expected: "0x60f3f640a8508fC6a86d45DF051962668E1e8AC7",
		},
		{
			origin:   "0x00000000000000000000000000000000deadbeef",
			salt:     "0xcafebabe",
			code:     "0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
			expected: "0x1d8bfDC5D46DC4f61D6b6115972536eBE6A8854C",
		},
		{
			origin:   "0x0000000000000000000000000000000000000000",
			salt:     "0x0000000000000000000000000000000000000000",
			code:     "0x",
			expected: "0xE33C0C7F7df4809055C3ebA6c09CFe4BaF1BD9e0",
		},
	} {

		origin := common.BytesToAddress(common.FromHex(tt.origin))
		salt := common.BytesToHash(common.FromHex(tt.salt))
		code := common.FromHex(tt.code)
		codeHash := accounts.InternCodeHash(crypto.Keccak256Hash(code))
		address := types.CreateAddress2(origin, salt, codeHash)
		/*
			stack          := newstack()
			// salt, but we don't need that for this test
			stack.push(big.NewInt(int64(len(code)))) //size
			stack.push(big.NewInt(0)) // memstart
			stack.push(big.NewInt(0)) // value
			gas, _ := gasCreate2(params.GasTable{}, nil, nil, stack, nil, 0)
			fmt.Printf("Example %d\n* address `0x%x`\n* salt `0x%x`\n* init_code `0x%x`\n* gas (assuming no mem expansion): `%v`\n* result: `%s`\n\n", i,origin, salt, code, gas, address.String())
		*/
		expected := common.BytesToAddress(common.FromHex(tt.expected))
		if !bytes.Equal(expected[:], address[:]) {
			t.Errorf("test %d: expected %s, got %s", i, expected.String(), address.String())
		}
	}
}

func TestOpMCopy(t *testing.T) {
	t.Parallel()
	// Test cases from https://eips.ethereum.org/EIPS/eip-5656#test-cases
	for i, tc := range []struct {
		dst, src, len string
		pre           string
		want          string
		wantGas       uint64
	}{
		{ // MCOPY 0 32 32 - copy 32 bytes from offset 32 to offset 0.
			dst: "0x0", src: "0x20", len: "0x20",
			pre:     "0000000000000000000000000000000000000000000000000000000000000000 000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
			want:    "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f 000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
			wantGas: 6,
		},

		{ // MCOPY 0 0 32 - copy 32 bytes from offset 0 to offset 0.
			dst: "0x0", src: "0x0", len: "0x20",
			pre:     "0101010101010101010101010101010101010101010101010101010101010101",
			want:    "0101010101010101010101010101010101010101010101010101010101010101",
			wantGas: 6,
		},
		{ // MCOPY 0 1 8 - copy 8 bytes from offset 1 to offset 0 (overlapping).
			dst: "0x0", src: "0x1", len: "0x8",
			pre:     "000102030405060708 000000000000000000000000000000000000000000000000",
			want:    "010203040506070808 000000000000000000000000000000000000000000000000",
			wantGas: 6,
		},
		{ // MCOPY 1 0 8 - copy 8 bytes from offset 0 to offset 1 (overlapping).
			dst: "0x1", src: "0x0", len: "0x8",
			pre:     "000102030405060708 000000000000000000000000000000000000000000000000",
			want:    "000001020304050607 000000000000000000000000000000000000000000000000",
			wantGas: 6,
		},
		// Tests below are not in the EIP, but maybe should be added
		{ // MCOPY 0xFFFFFFFFFFFF 0xFFFFFFFFFFFF 0 - copy zero bytes from out-of-bounds index(overlapping).
			dst: "0xFFFFFFFFFFFF", src: "0xFFFFFFFFFFFF", len: "0x0",
			pre:     "11",
			want:    "11",
			wantGas: 3,
		},
		{ // MCOPY 0xFFFFFFFFFFFF 0 0 - copy zero bytes from start of mem to out-of-bounds.
			dst: "0xFFFFFFFFFFFF", src: "0x0", len: "0x0",
			pre:     "11",
			want:    "11",
			wantGas: 3,
		},
		{ // MCOPY 0 0xFFFFFFFFFFFF 0 - copy zero bytes from out-of-bounds to start of mem
			dst: "0x0", src: "0xFFFFFFFFFFFF", len: "0x0",
			pre:     "11",
			want:    "11",
			wantGas: 3,
		},
		{ // MCOPY - copy 1 from space outside of uint64  space
			dst: "0x0", src: "0x10000000000000000", len: "0x1",
			pre: "0",
		},
		{ // MCOPY - copy 1 from 0 to space outside of uint64
			dst: "0x10000000000000000", src: "0x0", len: "0x1",
			pre: "0",
		},
		{ // MCOPY - copy nothing from 0 to space outside of uint64
			dst: "0x10000000000000000", src: "0x0", len: "0x0",
			pre:     "",
			want:    "",
			wantGas: 3,
		},
		{ // MCOPY - copy 1 from 0x20 to 0x10, with no prior allocated mem
			dst: "0x10", src: "0x20", len: "0x1",
			pre: "",
			// 64 bytes
			want:    "0x00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
			wantGas: 12,
		},
		{ // MCOPY - copy 1 from 0x19 to 0x10, with no prior allocated mem
			dst: "0x10", src: "0x19", len: "0x1",
			pre: "",
			// 32 bytes
			want:    "0x0000000000000000000000000000000000000000000000000000000000000000",
			wantGas: 9,
		},
	} {
		var (
			evm         = NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, chain.AllProtocolChanges, Config{})
			callContext = withTestStack(&CallContext{})
			pc          = uint64(0)
		)
		data := common.FromHex(strings.ReplaceAll(tc.pre, " ", ""))
		// Set pre
		callContext.Memory.Resize(uint64(len(data)))
		callContext.Memory.Set(0, uint64(len(data)), data)
		// Push stack args
		len, _ := uint256.FromHex(tc.len)
		src, _ := uint256.FromHex(tc.src)
		dst, _ := uint256.FromHex(tc.dst)

		callContext.Stack.push(*len)
		callContext.Stack.push(*src)
		callContext.Stack.push(*dst)
		wantErr := (tc.wantGas == 0)
		// Calc mem expansion
		var memorySize uint64
		if memSize, overflow := memoryMcopy(callContext); overflow {
			if wantErr {
				continue
			}
			t.Errorf("overflow")
		} else {
			var overflow bool
			if memorySize, overflow = math.SafeMul(ToWordSize(memSize), 32); overflow {
				t.Error(ErrGasUintOverflow)
			}
		}
		// and the dynamic cost
		var haveGas uint64
		if dynamicCost, err := gasMcopy(evm, callContext, mdgas.MdGas{}, memorySize); err != nil {
			t.Error(err)
		} else {
			haveGas = GasFastestStep + dynamicCost.Execution
		}
		// Expand mem
		if memorySize > 0 {
			callContext.Memory.Resize(memorySize)
		}
		// Do the copy
		opMcopy(pc, evm, callContext)
		want := common.FromHex(strings.ReplaceAll(tc.want, " ", ""))
		if have := callContext.Memory.store; !bytes.Equal(want, have) {
			t.Errorf("case %d: \nwant: %#x\nhave: %#x\n", i, want, have)
		}
		wantGas := tc.wantGas
		if haveGas != wantGas {
			t.Errorf("case %d: gas wrong, want %d have %d\n", i, wantGas, haveGas)
		}
	}
}

func TestOpCLZ(t *testing.T) {
	tests := []struct {
		name     string
		inputHex string // hexadecimal input for clarity
		want     uint64 // expected CLZ result
	}{
		{"zero", "0x0", 256},
		{"one", "0x1", 255},
		{"all-ones (256 bits)", "0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", 0},
		{"low-10-bytes ones", "0xffffffffff", 216}, // 10 bytes = 80 bits, so 256-80=176? Actually input is 0xffffffffff = 40 bits so 256-40=216
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var (
				evm         = NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, chain.AllProtocolChanges, Config{})
				callContext = withTestStack(&CallContext{})
			)

			pc := uint64(0)

			// parse input
			val := new(uint256.Int)
			if _, err := fmt.Sscan(tc.inputHex, val); err != nil {
				// fallback: try hex
				val.SetFromHex(tc.inputHex)
			}

			callContext.Stack.push(*val)
			opCLZ(pc, evm, callContext)

			if gotLen := callContext.Stack.len(); gotLen != 1 {
				t.Fatalf("stack length = %d; want 1", gotLen)
			}
			result := callContext.Stack.popCopy()

			if got := result.Uint64(); got != tc.want {
				t.Fatalf("clz(%q) = %d; want %d", tc.inputHex, got, tc.want)
			}
		})
	}
}

func TestOpDifficulty(t *testing.T) {
	t.Parallel()
	randao := common.HexToHash("0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20")
	difficulty := uint256.MustFromHex("0x7000000000000007600000000000000650000000000000054000000000000004")
	tests := []struct {
		name     string
		blockCtx evmtypes.BlockContext
		want     uint256.Int
	}{
		{"prevrandao", evmtypes.BlockContext{PrevRanDao: &randao, Difficulty: *difficulty}, *new(uint256.Int).SetBytes(randao[:])},
		{"zero prevrandao", evmtypes.BlockContext{PrevRanDao: &common.Hash{}, Difficulty: *difficulty}, uint256.Int{}},
		{"difficulty", evmtypes.BlockContext{Difficulty: *difficulty}, *difficulty},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			evm := NewEVM(tc.blockCtx, evmtypes.TxContext{}, nil, chain.AllProtocolChanges, Config{})
			callContext := withTestStack(&CallContext{})
			callContext.Stack.push(*uint256.NewInt(1))
			callContext.Stack.push(*uint256.MustFromHex("0x5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a"))
			callContext.Stack.pop()
			pc, res, err := opDifficulty(42, evm, callContext)
			require.NoError(t, err)
			require.Nil(t, res)
			require.Equal(t, uint64(42), pc)
			require.Equal(t, 2, callContext.Stack.len())
			require.Equal(t, tc.want, *callContext.Stack.peek())
			require.Equal(t, *uint256.NewInt(1), *callContext.Stack.back(1))
		})
	}
}

func TestPushMatchesSetBytes(t *testing.T) {
	code := make([]byte, 70)
	for i := range code {
		code[i] = 0x5a ^ byte(i*37)
	}
	for size := uint64(1); size <= 32; size++ {
		push := makePush(size, int(size))
		for pc := range uint64(len(code)) {
			scope := withTestStack(&CallContext{})
			scope.Contract.Code = code
			fillSlotAboveTopWithOnes(&scope.Stack)
			next, _, err := push(pc, nil, scope)
			require.NoError(t, err)
			require.Equal(t, pc+size, next)
			start, end := min(pc+1, uint64(len(code))), min(pc+1+size, uint64(len(code)))
			want := new(uint256.Int).SetBytes(common.RightPadBytes(code[start:end], int(size)))
			require.Equal(t, want, scope.Stack.peek(), "PUSH%d at pc %d", size, pc)
			require.Equal(t, 2, scope.Stack.len())
		}
	}
}

func fillSlotAboveTopWithOnes(st *Stack) {
	st.pushRef().SetAllOne()
	st.pushRef().SetAllOne()
	st.pop()
}

// TestPush sanity-checks how code with immediates are handled when the code size is
// smaller than the size of the immediate.
func TestPush(t *testing.T) {
	code := common.FromHex("0011223344556677889900aabbccddeeff0102030405060708090a0b0c0d0e0ff1e1d1c1b1a19181716151413121")
	push32 := makePush(32, 32)

	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, chain.AllProtocolChanges, Config{})
	callContext := withTestStack(&CallContext{})
	callContext.Contract.Code = code

	for i, want := range []string{
		"0x11223344556677889900aabbccddeeff0102030405060708090a0b0c0d0e0ff1",
		"0x223344556677889900aabbccddeeff0102030405060708090a0b0c0d0e0ff1e1",
		"0x3344556677889900aabbccddeeff0102030405060708090a0b0c0d0e0ff1e1d1",
		"0x44556677889900aabbccddeeff0102030405060708090a0b0c0d0e0ff1e1d1c1",
		"0x556677889900aabbccddeeff0102030405060708090a0b0c0d0e0ff1e1d1c1b1",
		"0x6677889900aabbccddeeff0102030405060708090a0b0c0d0e0ff1e1d1c1b1a1",
		"0x77889900aabbccddeeff0102030405060708090a0b0c0d0e0ff1e1d1c1b1a191",
		"0x889900aabbccddeeff0102030405060708090a0b0c0d0e0ff1e1d1c1b1a19181",
		"0x9900aabbccddeeff0102030405060708090a0b0c0d0e0ff1e1d1c1b1a1918171",
		"0xaabbccddeeff0102030405060708090a0b0c0d0e0ff1e1d1c1b1a191817161",
		"0xaabbccddeeff0102030405060708090a0b0c0d0e0ff1e1d1c1b1a19181716151",
		"0xbbccddeeff0102030405060708090a0b0c0d0e0ff1e1d1c1b1a1918171615141",
		"0xccddeeff0102030405060708090a0b0c0d0e0ff1e1d1c1b1a191817161514131",
		"0xddeeff0102030405060708090a0b0c0d0e0ff1e1d1c1b1a19181716151413121",
		"0xeeff0102030405060708090a0b0c0d0e0ff1e1d1c1b1a1918171615141312100",
		"0xff0102030405060708090a0b0c0d0e0ff1e1d1c1b1a191817161514131210000",
		"0x102030405060708090a0b0c0d0e0ff1e1d1c1b1a19181716151413121000000",
		"0x2030405060708090a0b0c0d0e0ff1e1d1c1b1a1918171615141312100000000",
		"0x30405060708090a0b0c0d0e0ff1e1d1c1b1a191817161514131210000000000",
		"0x405060708090a0b0c0d0e0ff1e1d1c1b1a19181716151413121000000000000",
		"0x5060708090a0b0c0d0e0ff1e1d1c1b1a1918171615141312100000000000000",
		"0x60708090a0b0c0d0e0ff1e1d1c1b1a191817161514131210000000000000000",
		"0x708090a0b0c0d0e0ff1e1d1c1b1a19181716151413121000000000000000000",
		"0x8090a0b0c0d0e0ff1e1d1c1b1a1918171615141312100000000000000000000",
		"0x90a0b0c0d0e0ff1e1d1c1b1a191817161514131210000000000000000000000",
		"0xa0b0c0d0e0ff1e1d1c1b1a19181716151413121000000000000000000000000",
		"0xb0c0d0e0ff1e1d1c1b1a1918171615141312100000000000000000000000000",
		"0xc0d0e0ff1e1d1c1b1a191817161514131210000000000000000000000000000",
		"0xd0e0ff1e1d1c1b1a19181716151413121000000000000000000000000000000",
		"0xe0ff1e1d1c1b1a1918171615141312100000000000000000000000000000000",
		"0xff1e1d1c1b1a191817161514131210000000000000000000000000000000000",
		"0xf1e1d1c1b1a19181716151413121000000000000000000000000000000000000",
		"0xe1d1c1b1a1918171615141312100000000000000000000000000000000000000",
		"0xd1c1b1a191817161514131210000000000000000000000000000000000000000",
		"0xc1b1a19181716151413121000000000000000000000000000000000000000000",
		"0xb1a1918171615141312100000000000000000000000000000000000000000000",
		"0xa191817161514131210000000000000000000000000000000000000000000000",
		"0x9181716151413121000000000000000000000000000000000000000000000000",
		"0x8171615141312100000000000000000000000000000000000000000000000000",
		"0x7161514131210000000000000000000000000000000000000000000000000000",
		"0x6151413121000000000000000000000000000000000000000000000000000000",
		"0x5141312100000000000000000000000000000000000000000000000000000000",
		"0x4131210000000000000000000000000000000000000000000000000000000000",
		"0x3121000000000000000000000000000000000000000000000000000000000000",
		"0x2100000000000000000000000000000000000000000000000000000000000000",
		"0x0",
	} {
		pc := uint64(i)
		push32(pc, evm, callContext)
		res := callContext.Stack.popCopy()
		if have := res.Hex(); have != want {
			t.Fatalf("case %d, have %v want %v", i, have, want)
		}
	}
}

func TestEIP8024_Execution(t *testing.T) {
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, chain.AllProtocolChanges, Config{})

	tests := []struct {
		name        string
		codeHex     string
		wantErr     error
		wantOperand *byte
		wantOpcode  OpCode
		wantVals    []uint64
	}{
		{
			name:    "DUPN",
			codeHex: "60016000808080808080808080808080808080e680", // encode_single(17) = 0x80
			wantVals: []uint64{
				1,
				0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
				1,
			},
		},
		{
			name:       "DUPN_MISSING_IMMEDIATE",
			codeHex:    "60016000808080808080808080808080808080e6", // missing immediate defaults to 0x00, decode_single(0x00) = 145
			wantErr:    &ErrStackUnderflow{},
			wantOpcode: DUPN,
		},
		{
			name:    "SWAPN",
			codeHex: "600160008080808080808080808080808080806002e780", // encode_single(17) = 0x80
			wantVals: []uint64{
				1,
				0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
				2,
			},
		},
		{
			name:       "SWAPN_MISSING_IMMEDIATE",
			codeHex:    "600160008080808080808080808080808080806002e7", // missing immediate defaults to 0x00, decode_single(0x00) = 145
			wantErr:    &ErrStackUnderflow{},
			wantOpcode: SWAPN,
		},
		{
			name:     "EXCHANGE",
			codeHex:  "600060016002e88e", // encode_pair(1, 2) = 0x8e
			wantVals: []uint64{2, 0, 1},
		},
		{
			name:    "EXCHANGE_MISSING_IMMEDIATE",
			codeHex: "600060006000600060006000600060006000600060006000600060006000600060006000600060006000600060006000600060006000600060016002e8",
			// missing immediate defaults to 0x00, decode_pair(0x00) = (9, 16),
			// swapping two zero-valued stack positions → no visible change
			wantVals: []uint64{
				2, 1,
				0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
			},
		},
		{
			name:        "INVALID_DUPN_LOW",
			codeHex:     "e65b",
			wantErr:     &ErrInvalidOpCode{},
			wantOpcode:  DUPN,
			wantOperand: ptrToByte(0x5b),
		},
		{
			name:        "INVALID_SWAPN_LOW",
			codeHex:     "e75b",
			wantErr:     &ErrInvalidOpCode{},
			wantOpcode:  SWAPN,
			wantOperand: ptrToByte(0x5b),
		},
		{
			name:    "JUMP over INVALID_DUPN",
			codeHex: "600456e65b",
			wantErr: nil,
		},
		{
			name:       "UNDERFLOW_DUPN_1",
			codeHex:    "6000808080808080808080808080808080e680", // encode_single(17) = 0x80, need 17 items, have 16
			wantErr:    &ErrStackUnderflow{},
			wantOpcode: DUPN,
		},
		{
			name:        "INVALID_EXCHANGE_LOW",
			codeHex:     "e852", // 0x52 = 82, first byte in invalid range (81 < x < 128)
			wantErr:     &ErrInvalidOpCode{},
			wantOpcode:  EXCHANGE,
			wantOperand: ptrToByte(0x52),
		},
		{
			name:        "INVALID_DUPN_HIGH",
			codeHex:     "e67f",
			wantErr:     &ErrInvalidOpCode{},
			wantOpcode:  DUPN,
			wantOperand: ptrToByte(0x7f),
		},
		{
			name:        "INVALID_SWAPN_HIGH",
			codeHex:     "e77f",
			wantErr:     &ErrInvalidOpCode{},
			wantOpcode:  SWAPN,
			wantOperand: ptrToByte(0x7f),
		},
		{
			name:        "INVALID_EXCHANGE_HIGH",
			codeHex:     "e87f",
			wantErr:     &ErrInvalidOpCode{},
			wantOpcode:  EXCHANGE,
			wantOperand: ptrToByte(0x7f),
		},
		{
			name:       "UNDERFLOW_DUPN_2",
			codeHex:    "5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5fe680", // encode_single(17) = 0x80, need 17 items, have 16
			wantErr:    &ErrStackUnderflow{},
			wantOpcode: DUPN,
		},
		{
			name:       "UNDERFLOW_SWAPN",
			codeHex:    "5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5f5fe780", // encode_single(17) = 0x80, need 18 items, have 17
			wantErr:    &ErrStackUnderflow{},
			wantOpcode: SWAPN,
		},
		{
			name:       "UNDERFLOW_EXCHANGE",
			codeHex:    "60016002e88e", // encode_pair(1, 2) = 0x8e, need 3 items, have 2
			wantErr:    &ErrStackUnderflow{},
			wantOpcode: EXCHANGE,
		},
		{
			name:     "PC_INCREMENT",
			codeHex:  "600060006000e88e15", // encode_pair(1, 2) = 0x8e
			wantVals: []uint64{1, 0, 0},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			code := common.FromHex(tc.codeHex)
			pc := uint64(0)
			callContext := withTestStack(new(CallContext))
			callContext.Contract.Code = code
			var err error
			var errOp OpCode
			for pc < uint64(len(code)) && err == nil {
				op := code[pc]
				switch OpCode(op) {
				case STOP:
					return
				case PUSH1:
					pc, _, err = opPush1(pc, evm, callContext)
				case DUP1:
					dup1 := makeDup(1)
					pc, _, err = dup1(pc, evm, callContext)
				case JUMP:
					pc, _, err = opJump(pc, evm, callContext)
				case JUMPDEST:
					pc, _, err = opJumpdest(pc, evm, callContext)
				case DUPN:
					pc, _, err = opDupN(pc, evm, callContext)
				case ISZERO:
					pc, _, err = opIszero(pc, evm, callContext)
				case PUSH0:
					pc, _, err = opPush0(pc, evm, callContext)
				case SWAPN:
					pc, _, err = opSwapN(pc, evm, callContext)
				case EXCHANGE:
					pc, _, err = opExchange(pc, evm, callContext)
				default:
					t.Fatalf("unexpected opcode %s at pc=%d", OpCode(op), pc)
				}
				if err != nil {
					errOp = OpCode(op)
				}
				pc++
			}
			if tc.wantErr != nil {
				// Fail because we wanted an error, but didn't get one.
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				// Fail if the wrong opcode threw an error.
				if errOp != tc.wantOpcode {
					t.Fatalf("expected error from opcode %s, got %s", tc.wantOpcode, errOp)
				}
				var invalidOp *ErrInvalidOpCode
				var stackUnderflow *ErrStackUnderflow
				switch {
				case errors.As(tc.wantErr, &invalidOp):
					var got *ErrInvalidOpCode
					if !errors.As(err, &got) {
						t.Fatalf("expected ErrInvalidOpCode, got %v", err)
					}
					if got.opcode != tc.wantOpcode {
						t.Fatalf("ErrInvalidOpCode.opcode=%s; want %s", got.opcode, tc.wantOpcode)
					}
					if tc.wantOperand != nil {
						if got.operand == nil {
							t.Fatalf("ErrInvalidOpCode.operand=nil; want 0x%02x", *tc.wantOperand)
						}
						if *got.operand != *tc.wantOperand {
							t.Fatalf("ErrInvalidOpCode.operand=0x%02x; want 0x%02x", *got.operand, *tc.wantOperand)
						}
					}
				case errors.As(tc.wantErr, &stackUnderflow):
					if _, ok := errors.AsType[*ErrStackUnderflow](err); !ok {
						t.Fatalf("expected ErrStackUnderflow, got %v", err)
					}
				default:
					t.Fatalf("unsupported wantErr type %T", tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			stack := callContext.Stack
			got := make([]uint64, 0, stack.len())
			for i := stack.len() - 1; i >= 0; i-- {
				got = append(got, stack.data[i].Uint64())
			}
			if len(got) != len(tc.wantVals) {
				t.Fatalf("stack len=%d; want %d", len(got), len(tc.wantVals))
			}
			for i := range got {
				if got[i] != tc.wantVals[i] {
					t.Fatalf("[%s] stack[%d]=%d; want %d\nstack=%v",
						tc.name, i, got[i], tc.wantVals[i], got)
				}
			}
		})
	}
}

func ptrToByte(v byte) *byte {
	b := v
	return &b
}

func TestLogDataSurvivesMemoryAndArenaReuse(t *testing.T) {
	t.Parallel()
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	scope := withTestStack(&CallContext{Contract: *NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})})
	op := makeLog(3)
	for i, size := range []int{1024 * 1024, 1024, 32, 0, 1024 * 1024} {
		ts.WithTxContext(1, 0)
		scope.Memory.Resize(uint64(size + 6))
		data := bytes.Repeat([]byte{byte(i + 1)}, size)
		scope.Memory.Set(6, uint64(size), data)
		for range 3 {
			scope.Stack.push(uint256.Int{})
		}
		scope.Stack.push(*uint256.NewInt(uint64(size)))
		scope.Stack.push(*uint256.NewInt(6))
		_, _, err := op(0, evm, scope)
		require.NoError(t, err)
		clear(scope.Memory.Data())
		logs := ts.GetRawLogs(0)
		require.Len(t, logs, 1)
		require.Equal(t, []common.Hash{{}, {}, {}}, logs[0].Topics)
		require.Len(t, logs[0].Data, size)
		require.True(t, bytes.Equal(data, logs[0].Data), "log data changed for size %d", size)
		ts.Reset()
	}
}

func TestExpSmallOperandBoundaries(t *testing.T) {
	t.Parallel()
	modulus := new(big.Int).Lsh(big.NewInt(1), 256)
	for _, base := range []uint64{0, 1, 2, 3, 7, 13, 136279841, 1 << 31, 1 << 32, 1 << 63, ^uint64(0)} {
		for power := range uint64(66) {
			scope := withTestStack(&CallContext{})
			scope.Stack.push(*uint256.NewInt(power))
			scope.Stack.push(*uint256.NewInt(base))
			_, _, err := opExp(0, nil, scope)
			require.NoError(t, err)
			want := new(big.Int).Exp(new(big.Int).SetUint64(base), new(big.Int).SetUint64(power), modulus)
			got := scope.Stack.popCopy()
			require.Zero(t, want.Cmp(got.ToBig()), "base=%d exponent=%d", base, power)
		}
	}
}

func TestExpMatchesBigInt(t *testing.T) {
	t.Parallel()
	modulus := new(big.Int).Lsh(big.NewInt(1), 256)
	edges := []uint256.Int{{}, {1}, {2}, {3}, {1<<62 - 1}, {1 << 62}, {1<<62 + 1}, {1 << 63}, {0, 1}, {0, 0, 1}, {0, 0, 0, 1 << 63}, *new(uint256.Int).SetAllOne()}
	rng := rand.New(rand.NewPCG(1, 2))
	random := func() uint256.Int {
		x := uint256.Int{rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64()}
		return *x.Rsh(&x, uint(rng.IntN(256)))
	}
	bases := append([]uint256.Int{
		{3},
		{5},
		{0x081f7721},
		{1 << 32},
		{^uint64(0) - 2, ^uint64(0), ^uint64(0), ^uint64(0)},
		{4},
		{6},
		{10},
		{12},
		{0x100},
		{0, 6},
		{2, 1},
		{0, 0, 0, 1 << 62},
	}, edges...)
	exponents := append([]uint256.Int{{8}, {31}, {64}, {85}, {86}, {127}, {128}, {255}, {256}}, edges...)
	for range 200 {
		bases = append(bases, random())
		exponents = append(exponents, random())
	}
	for _, base := range bases {
		for _, exponent := range exponents {
			scope := withTestStack(&CallContext{})
			scope.Stack.push(exponent)
			scope.Stack.push(base)
			_, _, err := opExp(0, nil, scope)
			require.NoError(t, err)
			want := new(big.Int).Exp(base.ToBig(), exponent.ToBig(), modulus)
			got := scope.Stack.popCopy()
			require.Zero(t, want.Cmp(got.ToBig()), "base=%x exponent=%x", &base, &exponent)
		}
	}
}

func TestExpEvenShortcuts(t *testing.T) {
	for _, tc := range []struct{ base, exponent, want uint256.Int }{
		{uint256.Int{12}, uint256.Int{128}, uint256.Int{}},
		{uint256.Int{256}, uint256.Int{31}, uint256.Int{0, 0, 0, 1 << 56}},
	} {
		got := tc.exponent
		require.True(t, expEven(&got, &tc.base, &tc.exponent), "base=%x exponent=%x", &tc.base, &tc.exponent)
		require.Equal(t, tc.want, got)
	}
}

func TestExpNegativeOneParity(t *testing.T) {
	modulus := new(big.Int).Lsh(big.NewInt(1), 256)
	base := new(uint256.Int).SetAllOne()
	for _, exponent := range []uint256.Int{{}, {1}, {2}, {3}, {0, 1}, {1, 1}, {0, 0, 0, 1}, {1, 0, 0, 1}, *new(uint256.Int).SetAllOne()} {
		scope := withTestStack(&CallContext{})
		scope.Stack.push(exponent)
		scope.Stack.push(*base)
		_, _, err := opExp(0, nil, scope)
		want := new(big.Int).Exp(base.ToBig(), exponent.ToBig(), modulus)
		if err != nil || scope.Stack.peek().ToBig().Cmp(want) != 0 {
			t.Fatalf("exp %x: got %x, %v; want %x", exponent, scope.Stack.peek(), err, want)
		}
	}
}

func TestContextAddressWordsReusedFrame(t *testing.T) {
	evm := &EVM{}
	addresses := []accounts.Address{
		accounts.NilAddress,
		accounts.ZeroAddress,
		accounts.InternAddress(common.HexToAddress("0x1234567890abcdef1234567890abcdef12345678")),
		accounts.InternAddress(common.HexToAddress("0xabcdef0123456789abcdef0123456789abcdef01")),
	}
	for frame := range addresses {
		address := addresses[frame]
		origin := addresses[(frame+1)%len(addresses)]
		caller := addresses[(frame+2)%len(addresses)]
		coinbase := addresses[(frame+3)%len(addresses)]
		evm.TxContext = evmtypes.TxContext{Origin: origin}
		evm.Context = evmtypes.BlockContext{Coinbase: coinbase}
		scope := evm.getCallContext(NewContract(caller, address, uint256.Int{}), nil, mdgas.MdGas{})
		for _, tc := range []struct {
			name    string
			op      executionFunc
			address accounts.Address
		}{
			{"ADDRESS", opAddress, address},
			{"ORIGIN", opOrigin, origin},
			{"CALLER", opCaller, caller},
			{"COINBASE", opCoinbase, coinbase},
		} {
			value := tc.address.Value()
			want := new(uint256.Int).SetBytes(value[:])
			for range 2 {
				scope.Stack.push(*uint256.MustFromHex("0x5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a"))
				scope.Stack.pop()
				_, _, err := tc.op(0, evm, scope)
				if err != nil || *scope.Stack.peek() != *want {
					t.Fatalf("frame %d %s: got %x, %v; want %x", frame, tc.name, scope.Stack.peek(), err, want)
				}
				scope.Stack.Reset()
			}
		}
		evm.putCallContext(scope)
	}
}

// A context idle in the pool must not pin interned keys: a handle keeps its canonical
// map entry alive.
func TestPutReleasesFrameSlotKeys(t *testing.T) {
	var evm EVM
	ctx := evm.getCallContext(&Contract{}, nil, mdgas.MdGas{})
	ctx.slots.key[0] = accounts.InternKey(common.Hash{1})
	ctx.slots.key[1] = accounts.InternKey(common.Hash{2})
	evm.putCallContext(ctx)
	require.Equal(t, [2]accounts.StorageKey{}, ctx.slots.key)
}

// A failed header read is the node's failure, not the transaction's. BLOCKHASH records it as a
// state read error, so the executor does not judge the block by the call it aborted.
func TestBlockhashRecordsAHeaderReadError(t *testing.T) {
	t.Parallel()
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	readErr := errors.New("header read failed")
	blockCtx := gasTraceBlockContext()
	blockCtx.BlockNumber = 10
	blockCtx.GetHash = func(uint64) (common.Hash, error) { return common.Hash{}, readErr }
	evm := NewEVM(blockCtx, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	c := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	c.Code = []byte{byte(PUSH1), 9, byte(BLOCKHASH)}

	_, _, _, err := evm.run(c, mdgas.MdGas{Execution: 100_000}, nil, false, false, false)
	require.ErrorIs(t, err, readErr)
	require.ErrorIs(t, ts.StateReadError(), readErr)
}

type segmentCodeReader struct {
	state.NoopReader
	addr         accounts.Address
	code         []byte
	segmentReads int
	attempts     int
	refuse       bool
}

func (r *segmentCodeReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	if addr != r.addr {
		return nil, nil
	}
	acc := accounts.NewAccount()
	acc.Nonce = 1
	acc.Incarnation = 1
	acc.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(r.code))
	return &acc, nil
}

func (r *segmentCodeReader) ReadAccountCode(addr accounts.Address) ([]byte, error) {
	if addr != r.addr {
		return nil, nil
	}
	return r.code, nil
}

func (r *segmentCodeReader) ReadAccountCodeSegmentTo(addr accounts.Address, from uint64, dst []byte) (bool, error) {
	r.attempts++
	if r.refuse {
		return false, nil
	}
	r.segmentReads++
	if addr != r.addr {
		return false, nil
	}
	common.CopySegment(dst, r.code, from)
	return true, nil
}

func runExtCodeCopy(t *testing.T, segments bool, memOffset, codeOffset, length uint256.Int, memSize uint64) (mem []byte, attempts, segmentReads int) {
	t.Helper()

	addrBytes := common.Address{0xC0, 0xDE}
	addr := accounts.InternAddress(addrBytes)
	code := make([]byte, 64)
	for i := range code {
		code[i] = byte(i + 1)
	}
	reader := &segmentCodeReader{addr: addr, code: code, refuse: !segments}
	ts := state.NewWithVersionMap(reader, state.NewVersionMap(nil))
	ts.WithTxContext(100, 1)
	ts.SetVersion(0)

	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	callContext := withTestStack(&CallContext{cacheGen: 1})
	callContext.Memory.Resize(memSize)
	callContext.Memory.Set(0, memSize, bytes.Repeat([]byte{0xff}, int(memSize)))
	callContext.Stack.push(length)
	callContext.Stack.push(codeOffset)
	callContext.Stack.push(memOffset)
	var addrWord uint256.Int
	addrWord.SetBytes(addrBytes[:])
	callContext.Stack.push(addrWord)

	_, _, err := opExtCodeCopy(0, evm, callContext)
	require.NoError(t, err)
	return bytes.Clone(callContext.Memory.store), reader.attempts, reader.segmentReads
}

func TestOpExtCodeCopySegmentReadMatchesNormalPath(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		memOffset, codeOffset, length uint256.Int
		memSize                       uint64
	}{
		{name: "range inside code", memOffset: *uint256.NewInt(8), codeOffset: *uint256.NewInt(4), length: *uint256.NewInt(16), memSize: 32},
		{name: "range past code end", memOffset: *uint256.NewInt(0), codeOffset: *uint256.NewInt(60), length: *uint256.NewInt(16), memSize: 32},
		{name: "offset overflow", memOffset: *uint256.NewInt(0), codeOffset: *new(uint256.Int).Lsh(uint256.NewInt(1), 70), length: *uint256.NewInt(16), memSize: 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := bytes.Repeat([]byte{0xff}, int(tc.memSize))
			for i := uint64(0); i < tc.length.Uint64(); i++ {
				var b byte
				if src, overflow := new(uint256.Int).AddOverflow(&tc.codeOffset, uint256.NewInt(i)); !overflow && src.IsUint64() && src.Uint64() < 64 {
					b = byte(src.Uint64() + 1)
				}
				want[tc.memOffset.Uint64()+i] = b
			}
			off, offAttempts, _ := runExtCodeCopy(t, false, tc.memOffset, tc.codeOffset, tc.length, tc.memSize)
			on, _, onSegmentReads := runExtCodeCopy(t, true, tc.memOffset, tc.codeOffset, tc.length, tc.memSize)
			require.Equal(t, want, off, "a declined segment read must take the normal path")
			require.Equal(t, want, on)
			require.Equal(t, 1, offAttempts, "the refused run must try the segment read")
			require.Equal(t, 1, onSegmentReads, "the miss must be read as a segment")
		})
	}
}

// withTestStack gives a frame built outside getCallContext its own operand stack.
func withTestStack(ctx *CallContext) *CallContext {
	ctx.Stack.data = new([stackLimit]uint256.Int)
	return ctx
}

func TestMulmodMatchesUint256(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(9, 10))
	allOnes := *new(uint256.Int).SetAllOne()
	vals := []uint256.Int{{}, {1}, allOnes, {math.MaxUint64 - 1, math.MaxUint64, math.MaxUint64, math.MaxUint64}, {0, 0, 0, 1 << 63}}
	for range 40 {
		vals = append(vals, uint256.Int{rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64()})
	}
	// mulDiv alternates 2^256-1 with its divisor, so the moduli alternate here too.
	moduli := []uint256.Int{allOnes, {rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64() | 1}, allOnes, {12345}, allOnes}
	scope := &CallContext{}
	for _, x := range vals {
		for _, y := range vals {
			for _, m := range moduli {
				want := new(uint256.Int).MulMod(&x, &y, &m)
				scope.Stack.push(m)
				scope.Stack.push(y)
				scope.Stack.push(x)
				_, _, err := opMulmod(0, nil, scope)
				require.NoError(t, err)
				require.Equal(t, want, scope.Stack.pop(), "x %x y %x m %x", &x, &y, &m)
			}
		}
	}
}

// TestSignExtendMatchesUint256 pins opSignExtend against uint256.ExtendSign for every byte number below 40 and for
// byte numbers above 64 bits, over values with the sign bit set and clear.
func TestSignExtendMatchesUint256(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2))
	byteNums := []uint256.Int{*new(uint256.Int).Lsh(uint256.NewInt(1), 64), *new(uint256.Int).SetAllOne()}
	for b := range uint64(40) {
		byteNums = append(byteNums, *uint256.NewInt(b))
	}
	for range 64 {
		x := uint256.Int{rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64()}
		for _, b := range byteNums {
			want := new(uint256.Int).ExtendSign(&x, &b)
			scope := &CallContext{}
			scope.Stack.push(x)
			scope.Stack.push(b)
			_, _, err := opSignExtend(0, nil, scope)
			require.NoError(t, err)
			require.Equal(t, want, scope.Stack.peek(), "x %x byte %d", &x, &b)
		}
	}
}

// TestShiftsMatchUint256 pins opSHL and opSHR against uint256.Lsh and uint256.Rsh for every shift below 260 and for
// shifts above 64 bits.
func TestShiftsMatchUint256(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(3, 4))
	shifts := []uint256.Int{*new(uint256.Int).Lsh(uint256.NewInt(1), 64), *new(uint256.Int).SetAllOne()}
	for n := range uint64(260) {
		shifts = append(shifts, *uint256.NewInt(n))
	}
	for range 16 {
		x := uint256.Int{rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64()}
		for _, n := range shifts {
			for _, tc := range []struct {
				op   executionFunc
				want func(z, x *uint256.Int, n uint) *uint256.Int
			}{{opSHL, (*uint256.Int).Lsh}, {opSHR, (*uint256.Int).Rsh}} {
				want := new(uint256.Int)
				if n.LtUint64(256) {
					tc.want(want, &x, uint(n[0]))
				}
				scope := &CallContext{}
				scope.Stack.push(x)
				scope.Stack.push(n)
				_, _, err := tc.op(0, nil, scope)
				require.NoError(t, err)
				require.Equal(t, want, scope.Stack.peek(), "x %x shift %d", &x, &n)
			}
		}
	}
}

func TestSdivMatchesUint256(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(5, 6))
	i64 := func(v int64) uint256.Int {
		return *new(uint256.Int).ExtendSign(new(uint256.Int).SetUint64(uint64(v)), uint256.NewInt(7))
	}
	var vals []uint256.Int
	for _, v := range []int64{0, 1, -1, 2, -2, 7, -7, math.MaxInt64, math.MinInt64, math.MinInt64 + 1} {
		vals = append(vals, i64(v))
	}
	vals = append(vals, *new(uint256.Int).Lsh(uint256.NewInt(1), 63), *new(uint256.Int).Lsh(uint256.NewInt(1), 64), *new(uint256.Int).SetAllOne(),
		*new(uint256.Int).Lsh(uint256.NewInt(1), 255), uint256.Int{0, math.MaxUint64, math.MaxUint64, math.MaxUint64})
	for range 64 {
		v := int64(rng.Uint64()) >> rng.IntN(64)
		vals = append(vals, i64(v), uint256.Int{rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64()})
	}
	for _, x := range vals {
		for _, y := range vals {
			want := new(uint256.Int).SDiv(&x, &y)
			scope := &CallContext{}
			scope.Stack.push(y)
			scope.Stack.push(x)
			_, _, err := opSdiv(0, nil, scope)
			require.NoError(t, err)
			require.Equal(t, want, scope.Stack.peek(), "x %x y %x", &x, &y)
		}
	}
}
