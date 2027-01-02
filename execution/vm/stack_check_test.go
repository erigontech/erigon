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

package vm

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

// TestStackBoundsCheckEquivalence proves the interpreter's single unsigned
// range check fires exactly when the two-comparison form would, and that
// stackBoundsErr reproduces the same error type and fields, over the whole
// reachable domain (and beyond: negative lengths, in case of stack
// corruption).
func TestStackBoundsCheckEquivalence(t *testing.T) {
	t.Parallel()
	for numPop := 0; numPop <= 20; numPop++ {
		for numPush := 0; numPush <= 20; numPush++ {
			op := &operation{numPop: numPop, maxStack: maxStack(numPop, numPush)}
			for sLen := -2; sLen <= 1200; sLen++ {
				var want error
				if sLen < op.numPop {
					want = &ErrStackUnderflow{stackLen: sLen, required: op.numPop}
				} else if sLen > op.maxStack {
					want = &ErrStackOverflow{stackLen: sLen, limit: op.maxStack}
				}
				fired := uint(sLen-op.numPop) > uint(op.maxStack-op.numPop)
				require.Equal(t, want != nil, fired,
					"numPop=%d maxStack=%d sLen=%d", op.numPop, op.maxStack, sLen)
				if fired {
					require.Equal(t, want, stackBoundsErr(sLen, op))
				}
			}
		}
	}
}

// TestStackBoundsInvariant pins the table invariant the range check relies on:
// every entry of every fork table (including EnableEIP-patched copies, which
// go through validateAndFillMaxStack) satisfies 0 <= numPop <= maxStack.
func TestStackBoundsInvariant(t *testing.T) {
	t.Parallel()
	tables := map[string]*JumpTable{
		"frontier":         &frontierInstructionSet,
		"homestead":        &homesteadInstructionSet,
		"tangerineWhistle": &tangerineWhistleInstructionSet,
		"spuriousDragon":   &spuriousDragonInstructionSet,
		"byzantium":        &byzantiumInstructionSet,
		"constantinople":   &constantinopleInstructionSet,
		"istanbul":         &istanbulInstructionSet,
		"berlin":           &berlinInstructionSet,
		"london":           &londonInstructionSet,
		"shanghai":         &shanghaiInstructionSet,
		"cancun":           &cancunInstructionSet,
		"prague":           &pragueInstructionSet,
		"osaka":            &osakaInstructionSet,
		"amsterdam":        &amsterdamInstructionSet,
	}
	for name, jt := range tables {
		for i, op := range jt {
			require.NotNilf(t, op, "%s[0x%02X] nil entry", name, i)
			require.GreaterOrEqualf(t, op.numPop, 0, "%s[0x%02X]", name, i)
			require.LessOrEqualf(t, op.numPop, op.maxStack, "%s[0x%02X]", name, i)
		}
	}
}

// TestFastPathMatchesJumpTables pins the constants hard-coded in the
// interpreter's fast path to every jump table it can run with.
func TestFastPathMatchesJumpTables(t *testing.T) {
	t.Parallel()
	// DUPs and PUSH3+ are closures, whose code pointers differ by inlining site,
	// so they are checked by behaviour instead of by function identity.
	tables := append(slices.Clone(forkInstructionSets), &proofInstructionSet)
	for _, jt := range forkInstructionSets {
		for eip := range activators {
			cp := copyJumpTable(jt)
			require.NoError(t, EnableEIP(eip, cp))
			tables = append(tables, cp)
		}
	}
	for i, jt := range tables {
		for op, w := range fastPathOps {
			got := &jt[op]
			if undefined(got) || w.memorySize != nil && got.memorySize == nil {
				// The op is not in this fork, and the fast path checks for that.
				continue
			}
			if w.execute != nil {
				require.Equal(t, reflect.ValueOf(w.execute).Pointer(), reflect.ValueOf(got.execute).Pointer(), "table %d %s execute", i, op)
			} else {
				scope := withTestStack(new(CallContext))
				for v := range uint64(16) {
					scope.Stack.pushRef().SetUint64(v)
				}
				if op.IsPushWithImmediateArgs() {
					// The immediate is 16, the top the check below wants.
					scope.Contract.Code = append(make([]byte, op-PUSH0), 16)
				}
				_, _, err := got.execute(0, nil, scope)
				require.NoError(t, err)
				require.Equal(t, 17, scope.Stack.len(), "table %d %s stack", i, op)
				require.Equal(t, uint64(16-w.numPop), scope.Stack.peek().Uint64(), "table %d %s top", i, op)
			}
			require.Equal(t, w.gas, got.constantGas, "table %d %s gas", i, op)
			require.Equal(t, w.numPop, got.numPop, "table %d %s numPop", i, op)
			require.Equal(t, w.numPush, got.numPush, "table %d %s numPush", i, op)
			if w.memorySize == nil {
				require.Nil(t, got.dynamicGas, "table %d %s dynamicGas", i, op)
				require.Nil(t, got.memorySize, "table %d %s memorySize", i, op)
				continue
			}
			require.Equal(t, reflect.ValueOf(w.dynamicGas).Pointer(), reflect.ValueOf(got.dynamicGas).Pointer(), "table %d %s dynamicGas", i, op)
			require.Equal(t, reflect.ValueOf(w.memorySize).Pointer(), reflect.ValueOf(got.memorySize).Pointer(), "table %d %s memorySize", i, op)
		}
	}
}

// An op that leaves the fast path gives the same result from the jump table, only slower.
func TestQuickPushOpsAreOnTheFastPath(t *testing.T) {
	t.Parallel()
	for i := range bogotaInstructionSet {
		op := &bogotaInstructionSet[i]
		if op.constantGas == GasQuickStep && op.numPop == 0 && op.numPush == 1 {
			_, ok := fastPathOps[OpCode(i)]
			require.True(t, ok, "%s", OpCode(i))
		}
	}
}

var forkInstructionSets = []*JumpTable{
	&frontierInstructionSet, &homesteadInstructionSet, &tangerineWhistleInstructionSet,
	&spuriousDragonInstructionSet, &byzantiumInstructionSet, &constantinopleInstructionSet,
	&istanbulInstructionSet, &berlinInstructionSet, &londonInstructionSet,
	&shanghaiInstructionSet, &cancunInstructionSet, &pragueInstructionSet,
	&osakaInstructionSet, &amsterdamInstructionSet, &bogotaInstructionSet,
}

func undefined(op *operation) bool {
	return reflect.ValueOf(op.execute).Pointer() == reflect.ValueOf(opUndefined).Pointer()
}

// fastPathWant is one fastPathOps entry, generated with the fast-path switch in vm_run_gen.go.
type fastPathWant struct {
	execute         executionFunc
	gas             uint64
	numPop, numPush int
	memorySize      memorySizeFunc
	dynamicGas      gasFunc
}

// TestRunIsGenerated fails when vm_run_gen.go or fast_path_gen_test.go are
// stale against execution/vm/vmgen.
func TestRunIsGenerated(t *testing.T) {
	// The test cache keys on the files this process reads, not on what go run reads.
	srcs, err := filepath.Glob("vmgen/*.go")
	require.NoError(t, err)
	require.NotEmpty(t, srcs)
	for _, src := range srcs {
		_, err := os.ReadFile(src)
		require.NoError(t, err)
	}
	out, err := exec.CommandContext(t.Context(), "go", "run", "./vmgen", "-check").CombinedOutput()
	require.NoError(t, err, string(out))
}

// TestRunHasOnlyColdJumpTable fails when Go compiles run's hot opcode switch to a
// jump table, which it does once the cases are dense enough: the indirect jump made
// the fast path slower than the compare tree. The cold switch is a jump table by design
// on the targets where Go makes them.
func TestRunHasOnlyColdJumpTable(t *testing.T) {
	src, err := os.ReadFile("vm_run_gen.go")
	require.NoError(t, err)
	coldLine := slices.IndexFunc(strings.Split(string(src), "\n"), func(l string) bool {
		return strings.TrimSpace(l) == "switch coldCase[op] {"
	}) + 1
	require.Positive(t, coldLine)
	// The test binary has no symbol table; the package archive keeps it.
	pkg := filepath.Join(t.TempDir(), "vm.a")
	// Flags such as -gcflags=-N or -spectre=ret turn jump tables off, from GOFLAGS or the go env file.
	build := exec.CommandContext(t.Context(), "go", "build", "-o", pkg, ".")
	build.Env = append(os.Environ(), "GOFLAGS=", "GOENV=off")
	out, err := build.CombinedOutput()
	require.NoError(t, err, string(out))
	out, err = exec.CommandContext(t.Context(), "go", "tool", "objdump", "-s", `vm\.\(\*EVM\)\.run$`, pkg).Output()
	require.NoError(t, err)
	require.Contains(t, string(out), "vm_run_gen.go")
	tableJump := regexp.MustCompile(`(?m)^\s*vm_run_gen\.go:(\d+)\s.*\tJMP (0\(\w+\)\(\w+\*8\)|\(R\d+\))\s`)
	jumps := tableJump.FindAllStringSubmatch(string(out), -1)
	for _, j := range jumps {
		require.Equal(t, strconv.Itoa(coldLine), j[1], "a jump table other than the cold switch")
	}
	// The targets where Go makes jump tables; the pattern above matches them.
	if slices.Contains([]string{"amd64", "arm64", "loong64"}, runtime.GOARCH) {
		require.Len(t, jumps, 1, "the cold switch is not a jump table")
	}
}

// TestRunLoopHeadStoresNothing fails when Go spills run's loop-carried registers at
// the top of the loop, which every op then pays: a value live across a call in any
// case is spilled there unless vmgen saves it around that call.
func TestRunLoopHeadStoresNothing(t *testing.T) {
	src, err := os.ReadFile("vm_run_gen.go")
	require.NoError(t, err)
	head := slices.IndexFunc(strings.Split(string(src), "\n"), func(l string) bool {
		return strings.Contains(l, "pc >= uint64(len(contract.Code))")
	}) + 1
	require.Positive(t, head)
	pkg := filepath.Join(t.TempDir(), "vm.a")
	out, err := exec.CommandContext(t.Context(), "go", "build", "-o", pkg, ".").CombinedOutput()
	require.NoError(t, err, string(out))
	out, err = exec.CommandContext(t.Context(), "go", "tool", "objdump", "-s", `vm\.\(\*EVM\)\.run$`, pkg).Output()
	require.NoError(t, err)
	// The loop head is the first run of instructions from its line; the out-of-line
	// stop path comes from the same line further down.
	at := fmt.Sprintf("vm_run_gen.go:%d\t", head)
	lines := strings.Split(string(out), "\n")
	first := slices.IndexFunc(lines, func(l string) bool { return strings.Contains(l, at) })
	require.Positive(t, first)
	spill := regexp.MustCompile(`\tMOV\w*\s+[^,\s]+, -?\w*\(R?SP\)`)
	for _, l := range lines[first:] {
		if !strings.Contains(l, at) {
			break
		}
		require.False(t, spill.MatchString(l), "run spills at the top of its loop: %s", l)
	}
}

// TestRunEmptyCodeReturnsBeforeTraceChoice pins that Run returns for empty code
// before it asks the state whether to trace instructions, so an EVM without a
// state still runs empty code.
func TestRunEmptyCodeReturnsBeforeTraceChoice(t *testing.T) {
	defer func(v bool) { dbg.TraceInstructions = v }(dbg.TraceInstructions)
	dbg.TraceInstructions = true
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, chain.AllProtocolChanges, Config{})
	gas := mdgas.MdGas{Execution: 100}
	ret, left, _, err := evm.Run(*NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{}), gas, nil, false)
	require.NoError(t, err)
	require.Nil(t, ret)
	require.Equal(t, gas, left)
}

// TestRunMatchesRunTraced runs each program through run and through runTraced,
// which has no fast path, at every gas budget up to the program's full cost, so
// every fast-path body must match its jump-table op in result, gas and error.
// It also runs them through runHooked and runTraced with an opcode hook on every
// op off the fast path, which must see the same events.
// Programs end by returning their top four stack items. A failing op's gas is
// not in the measured cost, so the full budget is always run as well.
func TestRunMatchesRunTraced(t *testing.T) {
	t.Parallel()
	var slowOps []byte
	for op := range 256 {
		if !(&tracing.Hooks{OnOpcodeMask: tracing.NewOpcodeMask(byte(op))}).WantsAnyOpcode(fastPathMask) {
			slowOps = append(slowOps, byte(op))
		}
	}
	slowMask := tracing.NewOpcodeMask(slowOps...)
	runOnce := func(jt *JumpTable, code, input []byte, gas uint64, traced, hooked bool) (string, []byte, uint64) {
		var events []string
		var cfg Config
		if hooked {
			cfg.Tracer = &tracing.Hooks{
				OnOpcodeV2: func(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, rData []byte, depth int, err error) {
					events = append(events, fmt.Sprintf("%d:%v:%d:%+v:%d:%v stack=%v mem=%x ret=%x refund=%d",
						pc, OpCode(op), gas.Execution, cost, depth, err, scope.StackData(), scope.MemoryData(), rData, scope.RefundBeforeOpcode()))
				},
				OnOpcodeMask: slowMask,
			}
		}
		// A fresh state per run: a shared one leaves the first run's cold accesses warm.
		ts := state.New(state.NewNoopReader())
		defer ts.Close()
		// Distinct context values, so an inlined context op that reads the wrong field shows.
		block := gasTraceBlockContext()
		block.Coinbase = accounts.InternAddress(common.HexToAddress("0x0b"))
		block.GasLimit, block.BlockNumber, block.Time = 21, 22, 23
		block.Difficulty, block.BaseFee, block.BlobBaseFee = *uint256.NewInt(24), *uint256.NewInt(25), *uint256.NewInt(26)
		txCtx := evmtypes.TxContext{
			Origin:     accounts.InternAddress(common.HexToAddress("0x0a")),
			GasPrice:   *uint256.NewInt(27),
			BlobHashes: []common.Hash{common.HexToHash("0x28"), common.HexToHash("0x29")},
		}
		evm := NewEVM(block, txCtx, ts, chain.AllProtocolChanges, cfg)
		if jt != nil {
			evm.jt = jt
		}
		c := NewContract(accounts.InternAddress(common.HexToAddress("0x0d")), accounts.InternAddress(common.HexToAddress("0x0e")), *uint256.NewInt(7))
		c.Code = code
		f := evm.run
		switch {
		case traced:
			f = evm.runTraced
		case hooked:
			f = evm.runHooked
		}
		evm.pushFrame(STOP, c.caller, c.addr, mdgas.MdGas{Execution: gas}, 0, false, c, input, jt == &proofInstructionSet)
		ret, left, used, err := f(hooked, false)
		return fmt.Sprintf("ret=%x left=%d used=%+v err=%v events=%v", ret, left.Execution, used, err, events), ret, gas - left.Execution
	}
	t.Run("calldataload", func(t *testing.T) {
		calldata := make([]byte, 40)
		for i := range calldata {
			calldata[i] = byte(i + 1)
		}
		callDataLoad := func(offset *uint256.Int) []byte {
			offsetBytes := offset.Bytes()
			if len(offsetBytes) == 0 {
				offsetBytes = []byte{0}
			}
			code := append([]byte{byte(PUSH1) + byte(len(offsetBytes)-1)}, offsetBytes...)
			return append(code, byte(CALLDATALOAD), byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), 32, byte(PUSH1), 0, byte(RETURN))
		}
		wantCallDataLoad := func(offset *uint256.Int) []byte {
			want := make([]byte, 32)
			if offset.IsUint64() && offset.Uint64() < uint64(len(calldata)) {
				copy(want, calldata[offset.Uint64():])
			}
			return want
		}
		callDataLoadOffsets := []struct {
			name   string
			offset *uint256.Int
		}{
			{name: "0", offset: new(uint256.Int)},
			{name: "L-32", offset: uint256.NewInt(uint64(len(calldata) - 32))},
			{name: "L-31", offset: uint256.NewInt(uint64(len(calldata) - 31))},
			{name: "L-1", offset: uint256.NewInt(uint64(len(calldata) - 1))},
			{name: "L", offset: uint256.NewInt(uint64(len(calldata)))},
			{name: "L+1", offset: uint256.NewInt(uint64(len(calldata) + 1))},
			{name: "2^64-1", offset: new(uint256.Int).SetUint64(^uint64(0))},
			{name: "2^64", offset: new(uint256.Int).Lsh(uint256.NewInt(1), 64)},
		}
		for _, tc := range callDataLoadOffsets {
			for _, traced := range []bool{false, true} {
				_, got, _ := runOnce(nil, callDataLoad(tc.offset), calldata, 100, traced, false)
				require.Equal(t, wantCallDataLoad(tc.offset), got, "%s traced=%v", tc.name, traced)
			}
		}
	})
	prog := func(parts ...any) []byte {
		var b []byte
		for _, p := range parts {
			switch p := p.(type) {
			case OpCode:
				b = append(b, byte(p))
			case int:
				b = append(b, byte(p))
			case []byte:
				b = append(b, p...)
			}
		}
		return append(b, byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), 32, byte(MSTORE), byte(PUSH1), 64, byte(MSTORE),
			byte(PUSH1), 96, byte(MSTORE), byte(PUSH1), 128, byte(PUSH1), 0, byte(RETURN))
	}
	pushes := func(n int) []byte { return bytes.Repeat([]byte{byte(PUSH1), 1}, n) }
	jumpdests := func(n int) []byte { return bytes.Repeat([]byte{byte(JUMPDEST)}, n) }
	programs := map[string][]byte{
		"arith":            prog(PUSH1, 7, PUSH1, 3, SUB, PUSH1, 5, MUL, PUSH1, 2, DIV, PUSH1, 9, LT, PUSH1, 1, GT, PUSH1, 0, EQ, ISZERO, PUSH2, 0xff, 0x0f, AND, PUSH1, 4, ADD, PUSH1, 0, ISZERO, PUSH1, 6, PUSH1, 6, EQ),
		"loop":             prog(PUSH1, 5, JUMPDEST, PUSH1, 1, SWAP1, SUB, DUP1, PUSH1, 2, JUMPI, PUSH1, 17, JUMP, INVALID, INVALID, INVALID, JUMPDEST, pushes(3)),
		"memory_grow":      prog(PUSH2, 0x10, 0x00, MLOAD, PUSH1, 0xcc, PUSH3, 0x01, 0x00, 0x01, MSTORE, PUSH2, 0x0f, 0xe1, MLOAD, PUSH3, 0x01, 0x00, 0x01, MLOAD, MSIZE),
		"memory_grow_over": prog(PUSH5, 0x20, 0, 0, 0, 0, MLOAD),
		"memory":           prog(PUSH1, 0xaa, PUSH1, 0, MSTORE, PUSH1, 0, MLOAD, PUSH1, 16, MLOAD, PUSH1, 32, MLOAD, PUSH1, 0xbb, PUSH1, 8, MSTORE, PUSH1, 33, MLOAD, PUSH1, 8, MLOAD),
		"memhuge":          prog(PUSH8, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, MLOAD),
		"memover":          prog(PUSH9, 1, 0, 0, 0, 0, 0, 0, 0, 0, PUSH1, 1, SWAP1, MSTORE),
		"mstore8":          prog(pushes(2), PUSH1, 0xaa, PUSH1, 0, MSTORE, PUSH2, 0x12, 0x34, PUSH1, 31, MSTORE8, PUSH1, 0xcd, PUSH1, 32, MSTORE8, PUSH1, 0xef, PUSH1, 0, MSTORE8, PUSH1, 0, MLOAD, PUSH1, 32, MLOAD),
		"m8over":           prog(PUSH1, 0, PUSH1, 0, MSTORE, PUSH1, 1, PUSH9, 1, 0, 0, 0, 0, 0, 0, 0, 0, MSTORE8),
		"push1end":         {byte(PUSH1)},
		"push2end":         {byte(PUSH1), 1, byte(PUSH2), 0x12},
		"push9end":         {byte(PUSH1), 1, byte(PUSH9), 1, 2, 3},
		"badjump":          prog(PUSH1, 0, JUMP),
		"jumpdata":         prog(PUSH2, 0x5b, 0x00, PUSH1, 1, JUMP),
		"jumpinot":         prog(PUSH1, 0, PUSH1, 0xff, JUMPI, pushes(4)),
		"jumpibad":         prog(PUSH1, 1, PUSH1, 0xff, JUMPI),
		"jumpend":          {byte(PUSH1), 3, byte(JUMP), byte(JUMPDEST)},
		// Runs of JUMPDESTs longer and shorter than a word, entered by a jump and by falling through,
		// and short runs within the last word of the code.
		"jumpdests":    prog(jumpdests(19), PUSH1, 1, jumpdests(9), PUSH1, 33, JUMP, jumpdests(12), pushes(3)),
		"jumpdestsend": slices.Concat(jumpdests(13), []byte{byte(PUSH1), 1}, jumpdests(2), []byte{byte(PUSH1), 2}, jumpdests(3)),
		// A failed frame returns no data, whatever the last CALL returned.
		"callthenbadjump": {byte(PUSH1), 32, byte(PUSH1), 0, byte(PUSH1), 32, byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 4, byte(GAS), byte(CALL), byte(PUSH1), 0, byte(JUMP)},
		"callthenend":     {byte(PUSH1), 32, byte(PUSH1), 0, byte(PUSH1), 32, byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 4, byte(GAS), byte(CALL)},
		// Clearing a slot it set gives a refund, which the SLOAD hook then reads.
		"refund": prog(PUSH1, 1, PUSH1, 0, SSTORE, PUSH1, 0, PUSH1, 0, SSTORE, PUSH1, 0, SLOAD, pushes(3)),
	}
	// A copy op's dst src len over 64 distinct bytes, returning all of memory. RETURNDATACOPY
	// copies the 32 bytes the identity precompile returns.
	copyOp := func(op OpCode, dst, src, length []byte) []byte {
		lo, hi := make([]byte, 32), make([]byte, 32)
		for i := range 32 {
			lo[i], hi[i] = byte(i+1), byte(i+33)
		}
		var b []byte
		b = append(b, byte(PUSH32))
		b = append(b, lo...)
		b = append(b, byte(PUSH1), 0, byte(MSTORE), byte(PUSH32))
		b = append(b, hi...)
		b = append(b, byte(PUSH1), 32, byte(MSTORE))
		if op == RETURNDATACOPY {
			b = append(b, byte(PUSH1), 32, byte(PUSH1), 0, byte(PUSH1), 32, byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 4, byte(GAS), byte(CALL), byte(POP))
		}
		for _, w := range [][]byte{length, src, dst} {
			b = append(b, byte(PUSH1)+byte(len(w)-1))
			b = append(b, w...)
		}
		return append(b, byte(op), byte(MSIZE), byte(PUSH1), 0, byte(RETURN))
	}
	n := func(v int) []byte { return []byte{byte(v)} }
	// 2^bits + low, as a big-endian push operand.
	pow2 := func(bits int, low byte) []byte {
		b := make([]byte, bits/8+1)
		b[0], b[len(b)-1] = 1, low
		return b
	}
	for name, args := range map[string][3][]byte{
		"dstend":      {n(32), n(0), n(32)},
		"dstpastend":  {n(33), n(0), n(32)},
		"srcend":      {n(0), n(32), n(32)},
		"srcpastend":  {n(0), n(33), n(32)},
		"srcfar":      {n(0), n(250), n(16)},
		"all":         {n(0), n(0), n(64)},
		"zeroatend":   {n(64), n(64), n(0)},
		"zeropastend": {n(65), n(65), n(0)},
		"overlapup":   {n(1), n(0), n(40)},
		"overlapdown": {n(0), n(1), n(40)},
		"dsthuge":     {{1, 0, 0, 0, 0, 0, 0, 0, 0}, n(0), n(1)},
		"srchuge":     {n(0), {1, 0, 0, 0, 0, 0, 0, 0, 0}, n(1)},
		"srchugezero": {n(0), {1, 0, 0, 0, 0, 0, 0, 0, 0}, n(0)},
		"lenhuge":     {n(0), n(0), {1, 0, 0, 0, 0, 0, 0, 0, 32}},
		"dst2pow128":  {pow2(128, 0), n(0), n(1)},
		"dst2pow192":  {pow2(192, 0), n(0), n(1)},
		"src2pow128":  {n(0), pow2(128, 0), n(1)},
		"src2pow192":  {n(0), pow2(192, 0), n(1)},
		"len2pow128":  {n(0), n(0), pow2(128, 32)},
		"len2pow192":  {n(0), n(0), pow2(192, 32)},
	} {
		for _, op := range []OpCode{MCOPY, CODECOPY, CALLDATACOPY, RETURNDATACOPY} {
			programs[strings.ToLower(op.String())+name] = copyOp(op, args[0], args[1], args[2])
		}
	}
	for op, w := range fastPathOps {
		if w.numPop > 0 {
			programs["under"+op.String()] = prog(pushes(w.numPop-1), op)
		}
		if w.numPush > w.numPop {
			programs["over"+op.String()] = prog(pushes(stackLimit), op)
		}
	}
	rng := rand.New(rand.NewPCG(1, 2))
	// The generic MOD sees whether the fast path stored gasLeft back.
	alphabet := append(slices.Sorted(maps.Keys(fastPathOps)), MOD)
	for i := range 300 {
		b := pushes(8)
		for range 40 {
			switch rng.IntN(6) {
			case 0, 1:
				b = append(b, byte(PUSH1), byte(rng.IntN(120)))
			case 2:
				b = append(b, byte(PUSH2), byte(rng.IntN(2)), byte(rng.IntN(256)))
			default:
				// Jumps land on their own JUMPDEST, so the program runs on to the tail that returns the stack.
				switch op := alphabet[rng.IntN(len(alphabet))]; op {
				case JUMP:
					dest := len(b) + 4
					b = append(b, byte(PUSH2), byte(dest>>8), byte(dest), byte(JUMP), byte(JUMPDEST))
				case JUMPI:
					dest := len(b) + 6
					b = append(b, byte(PUSH1), byte(rng.IntN(2)), byte(PUSH2), byte(dest>>8), byte(dest), byte(JUMPI), byte(JUMPDEST))
				default:
					b = append(b, byte(op))
					if op.IsPushWithImmediateArgs() {
						for range op - PUSH0 {
							b = append(b, byte(rng.IntN(256)))
						}
					}
				}
			}
		}
		programs[fmt.Sprintf("random%d", i)] = prog(b)
	}
	checkPrograms := func(t *testing.T, jt *JumpTable, programs map[string][]byte) {
		for name, code := range programs {
			const plenty = 1_000_000
			_, _, cost := runOnce(jt, code, nil, plenty, true, false)
			budgets := []uint64{plenty, cost / 2, cost - 1, cost, cost + 1}
			if cost < 2000 {
				for gas := range cost + 2 {
					budgets = append(budgets, gas)
				}
			}
			for _, gas := range budgets {
				for _, hooked := range []bool{false, true} {
					want, _, _ := runOnce(jt, code, nil, gas, true, hooked)
					got, _, _ := runOnce(jt, code, nil, gas, false, hooked)
					require.Equal(t, want, got, "%s at gas %d hooked %v", name, gas, hooked)
				}
			}
		}
	}
	t.Run("existing", func(t *testing.T) { checkPrograms(t, nil, programs) })
	t.Run("proof", func(t *testing.T) {
		staticCall := func(target int) []byte {
			return prog(pushes(3), PUSH0, PUSH0, PUSH0, PUSH0, PUSH1, target, GAS, STATICCALL)
		}
		proofs := map[string][]byte{
			"arith":    programs["arith"],
			"memory":   programs["memory"],
			"loop":     programs["loop"],
			"identity": staticCall(4),
			"contract": staticCall(0x42),
		}
		for op := range fastPathOps {
			if undefined(&proofInstructionSet[op]) {
				proofs[op.String()] = prog(pushes(17), op)
			}
		}
		checkPrograms(t, &proofInstructionSet, proofs)
	})
}

// TestRunTakesCopyFastPath fails when an allocated copy falls back to the
// jump table, which the result comparison above cannot see.
func TestRunTakesCopyFastPath(t *testing.T) {
	t.Parallel()
	errJumpTable := errors.New("jump table copy")
	copyArgs := []byte{byte(PUSH1), 8, byte(PUSH1), 0, byte(PUSH1), 1}
	for _, c := range []struct {
		name string
		op   OpCode
		args []byte
	}{
		{"MCOPY", MCOPY, copyArgs},
		{"CODECOPY", CODECOPY, copyArgs},
		{"CALLDATACOPY", CALLDATACOPY, copyArgs},
		{"RETURNDATACOPY", RETURNDATACOPY, []byte{byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 1}}, // there is no return data
		{"KECCAK256", KECCAK256, []byte{byte(PUSH1), 8, byte(PUSH1), 0}},
		{"KECCAK256/empty_beyond_memory", KECCAK256, []byte{byte(PUSH1), 0, byte(PUSH2), 0x10, 0x00}},
	} {
		for _, traced := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/traced=%v", c.name, traced), func(t *testing.T) {
				ts := state.New(state.NewNoopReader())
				defer ts.Close()
				evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
				jt := *evm.jt
				jt[c.op].execute = func(uint64, *EVM, *CallContext) (uint64, []byte, error) { return 0, nil, errJumpTable }
				evm.jt = &jt
				contract := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
				contract.Code = append(append([]byte{byte(PUSH1), 32, byte(PUSH1), 0, byte(MSTORE)}, c.args...), byte(c.op))
				f := evm.run
				if traced {
					f = evm.runTraced
				}
				_, _, _, err := runFrom(evm, f, contract, mdgas.MdGas{Execution: 100_000}, nil, false)
				if traced {
					require.ErrorIs(t, err, errJumpTable)
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}

// TestZeroLengthCopyNeedsNoMemory pins that a zero-length copy runs on the fast path and succeeds at any
// memory offset without expanding memory, while RETURNDATACOPY still checks its data range.
func TestZeroLengthCopyNeedsNoMemory(t *testing.T) {
	t.Parallel()
	memOffsets := map[string][]byte{
		"above memory size": {byte(PUSH2), 0x10, 0x00},
		"above 2^64":        {byte(PUSH9), 1, 0, 0, 0, 0, 0, 0, 0, 1},
	}
	for name, memOffset := range memOffsets {
		for _, op := range []OpCode{CALLDATACOPY, CODECOPY, RETURNDATACOPY, MCOPY} {
			for _, traced := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/traced=%v", op, name, traced), func(t *testing.T) {
					ts := state.New(state.NewNoopReader())
					defer ts.Close()
					evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
					c := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
					// length 0, data offset 1, then the memory offset; return MSIZE
					c.Code = slices.Concat([]byte{byte(PUSH0), byte(PUSH1), 1}, memOffset,
						[]byte{byte(op), byte(MSIZE), byte(PUSH0), byte(MSTORE), byte(PUSH1), 32, byte(PUSH0), byte(RETURN)})
					f := evm.runTraced
					if !traced {
						jt := *evm.jt
						jt[op].execute = func(uint64, *EVM, *CallContext) (uint64, []byte, error) {
							return 0, nil, errors.New("jump table copy")
						}
						evm.jt, f = &jt, evm.run
					}
					ret, _, _, err := runFrom(evm, f, c, mdgas.MdGas{Execution: 100_000}, nil, false)
					if op == RETURNDATACOPY {
						require.ErrorIs(t, err, ErrReturnDataOutOfBounds)
						return
					}
					require.NoError(t, err)
					require.Equal(t, make([]byte, 32), ret, "memory size after the copy")
				})
			}
		}
	}
}

// TestRunTakesMstore8FastPath fails when MSTORE8 into allocated memory falls
// back to the jump table.
func TestRunTakesMstore8FastPath(t *testing.T) {
	t.Parallel()
	errJumpTable := errors.New("jump table MSTORE8")
	ibs := state.New(state.NewNoopReader())
	defer ibs.Close()
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ibs, chain.AllProtocolChanges, Config{})
	jt := *evm.jt
	jt[MSTORE8].execute = func(uint64, *EVM, *CallContext) (uint64, []byte, error) { return 0, nil, errJumpTable }
	evm.jt = &jt
	c := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	c.Code = []byte{byte(PUSH1), 32, byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), 0xab, byte(PUSH1), 31, byte(MSTORE8)}
	_, _, _, err := runFrom(evm, evm.run, c, mdgas.MdGas{Execution: 100_000}, nil, false)
	require.NoError(t, err)
	_, _, _, err = runFrom(evm, evm.runTraced, c, mdgas.MdGas{Execution: 100_000}, nil, false)
	require.ErrorIs(t, err, errJumpTable)
}

// TestRunTakesMemoryGrowFastPath fails when an MLOAD or MSTORE that grows
// memory falls back to the jump table.
func TestRunTakesMemoryGrowFastPath(t *testing.T) {
	t.Parallel()
	errJumpTable := errors.New("jump table op")
	for op, code := range map[OpCode][]byte{
		MLOAD:  {byte(PUSH1), 0, byte(MLOAD)},
		MSTORE: {byte(PUSH1), 1, byte(PUSH1), 0, byte(MSTORE)},
	} {
		ts := state.New(state.NewNoopReader())
		evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
		jt := *evm.jt
		jt[op].execute = func(uint64, *EVM, *CallContext) (uint64, []byte, error) { return 0, nil, errJumpTable }
		evm.jt = &jt
		c := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
		c.Code = code
		_, _, _, err := runFrom(evm, evm.run, c, mdgas.MdGas{Execution: 100_000}, nil, false)
		require.NoError(t, err, "%s", op)
		_, _, _, err = runFrom(evm, evm.runTraced, c, mdgas.MdGas{Execution: 100_000}, nil, false)
		require.ErrorIs(t, err, errJumpTable, "%s", op)
		ts.Close()
	}
}

func TestRunRejectsMcopyBeforeCancun(t *testing.T) {
	t.Parallel()
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	evm.jt = &shanghaiInstructionSet
	c := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	c.Code = []byte{byte(PUSH1), 32, byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 0, byte(MCOPY)}
	_, _, _, err := runFrom(evm, evm.run, c, mdgas.MdGas{Execution: 100_000}, nil, false)
	var invalid *ErrInvalidOpCode
	require.ErrorAs(t, err, &invalid)
}

func TestRunRejectsFastOpsBeforeTheirFork(t *testing.T) {
	t.Parallel()
	for _, jt := range forkInstructionSets {
		for op := range fastPathOps {
			if !undefined(&jt[op]) {
				continue
			}
			ts := state.New(state.NewNoopReader())
			evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
			evm.jt = jt
			c := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
			c.Code = append(bytes.Repeat([]byte{byte(PUSH1), 1}, 16), byte(op))
			_, _, _, err := runFrom(evm, evm.run, c, mdgas.MdGas{Execution: 100_000}, nil, false)
			ts.Close()
			var invalid *ErrInvalidOpCode
			require.ErrorAs(t, err, &invalid, "%s", op)
		}
	}
}

// runFrom pushes c as Run does and runs it with loop, one of run, runHooked and runTraced.
func runFrom(evm *EVM, loop func(debug, trace bool) ([]byte, mdgas.MdGas, mdgas.MdGasUsage, error), c *Contract, gas mdgas.MdGas, input []byte, debug bool) ([]byte, mdgas.MdGas, mdgas.MdGasUsage, error) {
	evm.pushFrame(STOP, c.caller, c.addr, gas, 0, false, c, input, false)
	return loop(debug, false)
}
