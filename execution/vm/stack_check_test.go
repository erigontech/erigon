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
	"slices"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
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
	tables := slices.Clone(forkInstructionSets)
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
				scope := new(CallContext)
				for v := range uint64(16) {
					scope.Stack.pushRef().SetUint64(v)
				}
				if op.IsPushWithImmediateArgs() {
					// The immediate is 16, the top the check below wants.
					scope.Contract.Code = append(make([]byte, op-PUSH0), 16)
				}
				// Without receipts a LOG only pops its operands.
				_, _, err := got.execute(0, &EVM{config: Config{NoReceipts: true}}, scope)
				require.NoError(t, err)
				if w.numPush == 0 {
					require.Equal(t, 16-w.numPop, scope.Stack.len(), "table %d %s stack", i, op)
				} else {
					require.Equal(t, 17, scope.Stack.len(), "table %d %s stack", i, op)
					require.Equal(t, uint64(16-w.numPop), scope.Stack.peek().Uint64(), "table %d %s top", i, op)
				}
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

var forkInstructionSets = []*JumpTable{
	&frontierInstructionSet, &homesteadInstructionSet, &tangerineWhistleInstructionSet,
	&spuriousDragonInstructionSet, &byzantiumInstructionSet, &constantinopleInstructionSet,
	&istanbulInstructionSet, &berlinInstructionSet, &londonInstructionSet,
	&shanghaiInstructionSet, &cancunInstructionSet, &pragueInstructionSet,
	&osakaInstructionSet, &amsterdamInstructionSet,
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

// TestRunHasNoJumpTable fails when Go compiles run's opcode switch to a jump
// table, which it does once the cases are dense enough. The indirect jump made
// the fast path slower than the compare tree.
func TestRunHasNoJumpTable(t *testing.T) {
	// The test binary has no symbol table; the package archive keeps it.
	pkg := filepath.Join(t.TempDir(), "vm.a")
	out, err := exec.CommandContext(t.Context(), "go", "build", "-o", pkg, ".").CombinedOutput()
	require.NoError(t, err, string(out))
	out, err = exec.CommandContext(t.Context(), "go", "tool", "objdump", "-s", `vm\.\(\*EVM\)\.run$`, pkg).Output()
	require.NoError(t, err)
	require.Contains(t, string(out), "vm_run_gen.go")
	tableJump := regexp.MustCompile(`(?m)\tJMP (0\(\w+\)\(\w+\*8\)|\(R\d+\))\s`)
	require.Empty(t, tableJump.FindString(string(out)), "run dispatches through a jump table")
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
// Programs end by returning their top four stack items. A failing op's gas is
// not in the measured cost, so the full budget is always run as well.
func TestRunMatchesRunTraced(t *testing.T) {
	t.Parallel()
	var readOnly bool
	runOnce := func(code, input []byte, gas uint64, traced bool) (string, []byte, uint64) {
		// A fresh state per run: a shared one leaves the first run's cold accesses warm.
		ibs := state.New(state.NewNoopReader())
		defer ibs.Close()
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
		evm := NewEVM(block, txCtx, ibs, chain.AllProtocolChanges, Config{})
		c := NewContract(accounts.InternAddress(common.HexToAddress("0x0d")), accounts.InternAddress(common.HexToAddress("0x0e")), *uint256.NewInt(7))
		c.Code = code
		f := evm.run
		if traced {
			f = evm.runTraced
		}
		ret, left, used, err := f(*c, mdgas.MdGas{Execution: gas}, input, readOnly, false, false)
		var logs []string
		for _, l := range ibs.Logs() {
			logs = append(logs, fmt.Sprintf("%x %x %x %d", l.Address, l.Topics, l.Data, l.BlockNumber))
		}
		return fmt.Sprintf("ret=%x left=%d used=%+v err=%v logs=%v", ret, left.Execution, used, err, logs), ret, gas - left.Execution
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
				_, got, _ := runOnce(callDataLoad(tc.offset), calldata, 100, traced)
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
	programs := map[string][]byte{
		"arith":    prog(PUSH1, 7, PUSH1, 3, SUB, PUSH1, 5, MUL, PUSH1, 2, DIV, PUSH1, 9, LT, PUSH1, 1, GT, PUSH1, 0, EQ, ISZERO, PUSH2, 0xff, 0x0f, AND, PUSH1, 4, ADD, PUSH1, 0, ISZERO, PUSH1, 6, PUSH1, 6, EQ),
		"loop":     prog(PUSH1, 5, JUMPDEST, PUSH1, 1, SWAP1, SUB, DUP1, PUSH1, 2, JUMPI, PUSH1, 17, JUMP, INVALID, INVALID, INVALID, JUMPDEST, pushes(3)),
		"memory":   prog(PUSH1, 0xaa, PUSH1, 0, MSTORE, PUSH1, 0, MLOAD, PUSH1, 16, MLOAD, PUSH1, 32, MLOAD, PUSH1, 0xbb, PUSH1, 8, MSTORE, PUSH1, 33, MLOAD, PUSH1, 8, MLOAD),
		"memhuge":  prog(PUSH8, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, MLOAD),
		"memover":  prog(PUSH9, 1, 0, 0, 0, 0, 0, 0, 0, 0, PUSH1, 1, SWAP1, MSTORE),
		"mstore8":  prog(pushes(2), PUSH1, 0xaa, PUSH1, 0, MSTORE, PUSH2, 0x12, 0x34, PUSH1, 31, MSTORE8, PUSH1, 0xcd, PUSH1, 32, MSTORE8, PUSH1, 0xef, PUSH1, 0, MSTORE8, PUSH1, 0, MLOAD, PUSH1, 32, MLOAD),
		"m8over":   prog(PUSH1, 0, PUSH1, 0, MSTORE, PUSH1, 1, PUSH9, 1, 0, 0, 0, 0, 0, 0, 0, 0, MSTORE8),
		"push1end": {byte(PUSH1)},
		"push2end": {byte(PUSH1), 1, byte(PUSH2), 0x12},
		"push9end": {byte(PUSH1), 1, byte(PUSH9), 1, 2, 3},
		"badjump":  prog(PUSH1, 0, JUMP),
		"jumpdata": prog(PUSH2, 0x5b, 0x00, PUSH1, 1, JUMP),
		"jumpinot": prog(PUSH1, 0, PUSH1, 0xff, JUMPI, pushes(4)),
		"jumpibad": prog(PUSH1, 1, PUSH1, 0xff, JUMPI),
		"jumpend":  {byte(PUSH1), 3, byte(JUMP), byte(JUMPDEST)},
		"logs":     prog(PUSH1, 0xaa, PUSH1, 0, MSTORE, PUSH1, 0, PUSH1, 0, LOG0, PUSH1, 3, PUSH1, 30, LOG0, PUSH1, 7, PUSH1, 32, PUSH1, 0, LOG1, PUSH1, 1, PUSH1, 2, PUSH1, 3, PUSH1, 4, PUSH1, 2, PUSH1, 31, LOG4, pushes(4)),
		"logzero":  prog(PUSH1, 9, PUSH1, 0, PUSH9, 1, 0, 0, 0, 0, 0, 0, 0, 0, LOG1, pushes(4)),
		"logpast":  prog(PUSH1, 0xaa, PUSH1, 0, MSTORE, PUSH1, 2, PUSH1, 31, LOG0, PUSH1, 1, PUSH1, 64, LOG0, pushes(4)),
		"loghuge":  prog(PUSH9, 1, 0, 0, 0, 0, 0, 0, 0, 0, PUSH1, 0, LOG0),
		// A failed frame returns no data, whatever the last CALL returned.
		"callthenbadjump": {byte(PUSH1), 32, byte(PUSH1), 0, byte(PUSH1), 32, byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 4, byte(GAS), byte(CALL), byte(PUSH1), 0, byte(JUMP)},
		"callthenend":     {byte(PUSH1), 32, byte(PUSH1), 0, byte(PUSH1), 32, byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 4, byte(GAS), byte(CALL)},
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
	// The generic MOD and SIGNEXTEND see whether the fast path stored gasLeft back.
	alphabet := append(slices.Sorted(maps.Keys(fastPathOps)), MOD, SIGNEXTEND)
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
	// A static frame rejects every LOG, the fast path's included.
	t.Run("static", func(t *testing.T) {
		readOnly = true
		defer func() { readOnly = false }()
		code := prog(PUSH1, 0, PUSH1, 0, LOG0)
		want, _, _ := runOnce(code, nil, 100_000, true)
		got, _, _ := runOnce(code, nil, 100_000, false)
		require.Contains(t, want, ErrWriteProtection.Error())
		require.Equal(t, want, got)
	})
	t.Run("existing", func(t *testing.T) {
		for name, code := range programs {
			const plenty = 1_000_000
			_, _, cost := runOnce(code, nil, plenty, true)
			budgets := []uint64{plenty, cost / 2, cost - 1, cost, cost + 1}
			if cost < 2000 {
				for gas := range cost + 2 {
					budgets = append(budgets, gas)
				}
			}
			for _, gas := range budgets {
				want, _, _ := runOnce(code, nil, gas, true)
				got, _, _ := runOnce(code, nil, gas, false)
				require.Equal(t, want, got, "%s at gas %d", name, gas)
			}
		}
	})
}

// TestRunTakesCopyFastPath fails when an allocated copy falls back to the
// jump table, which the result comparison above cannot see.
func TestRunTakesCopyFastPath(t *testing.T) {
	t.Parallel()
	errJumpTable := errors.New("jump table copy")
	for _, op := range []OpCode{MCOPY, CODECOPY, CALLDATACOPY, RETURNDATACOPY} {
		for _, traced := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/traced=%v", op, traced), func(t *testing.T) {
				ibs := state.New(state.NewNoopReader())
				defer ibs.Close()
				evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ibs, chain.AllProtocolChanges, Config{})
				jt := *evm.jt
				jt[op].execute = func(uint64, *EVM, *CallContext) (uint64, []byte, error) { return 0, nil, errJumpTable }
				evm.jt = &jt
				length := byte(8)
				if op == RETURNDATACOPY {
					length = 0 // there is no return data
				}
				c := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
				c.Code = []byte{byte(PUSH1), 32, byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), length, byte(PUSH1), 0, byte(PUSH1), 1, byte(op)}
				f := evm.run
				if traced {
					f = evm.runTraced
				}
				_, _, _, err := f(*c, mdgas.MdGas{Execution: 100_000}, nil, false, false, false)
				if traced {
					require.ErrorIs(t, err, errJumpTable)
				} else {
					require.NoError(t, err)
				}
			})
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
	_, _, _, err := evm.run(*c, mdgas.MdGas{Execution: 100_000}, nil, false, false, false)
	require.NoError(t, err)
	_, _, _, err = evm.runTraced(*c, mdgas.MdGas{Execution: 100_000}, nil, false, false, false)
	require.ErrorIs(t, err, errJumpTable)
}

// TestRunTakesLogFastPath fails when a LOG of allocated memory, or of none,
// falls back to the jump table.
func TestRunTakesLogFastPath(t *testing.T) {
	t.Parallel()
	errJumpTable := errors.New("jump table LOG")
	for _, code := range [][]byte{
		{byte(PUSH1), 32, byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), 1, byte(PUSH1), 31, byte(PUSH1), 0, byte(LOG1)},
		{byte(PUSH0), byte(PUSH0), byte(LOG0)},
		{byte(PUSH1), 0, byte(PUSH2), 0xff, 0xff, byte(LOG0)},
	} {
		ibs := state.New(state.NewNoopReader())
		evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ibs, chain.AllProtocolChanges, Config{})
		jt := *evm.jt
		for op := LOG0; op <= LOG4; op++ {
			jt[op].execute = func(uint64, *EVM, *CallContext) (uint64, []byte, error) { return 0, nil, errJumpTable }
		}
		evm.jt = &jt
		c := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
		c.Code = code
		_, _, _, err := evm.run(*c, mdgas.MdGas{Execution: 100_000}, nil, false, false, false)
		require.NoError(t, err, "%x", code)
		_, _, _, err = evm.runTraced(*c, mdgas.MdGas{Execution: 100_000}, nil, false, false, false)
		require.ErrorIs(t, err, errJumpTable, "%x", code)
		ibs.Close()
	}
}

func TestRunRejectsMcopyBeforeCancun(t *testing.T) {
	t.Parallel()
	ibs := state.New(state.NewNoopReader())
	defer ibs.Close()
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ibs, chain.AllProtocolChanges, Config{})
	evm.jt = &shanghaiInstructionSet
	c := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	c.Code = []byte{byte(PUSH1), 32, byte(PUSH1), 0, byte(MSTORE), byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 0, byte(MCOPY)}
	_, _, _, err := evm.run(*c, mdgas.MdGas{Execution: 100_000}, nil, false, false, false)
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
			ibs := state.New(state.NewNoopReader())
			evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ibs, chain.AllProtocolChanges, Config{})
			evm.jt = jt
			c := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
			c.Code = append(bytes.Repeat([]byte{byte(PUSH1), 1}, 16), byte(op))
			_, _, _, err := evm.run(*c, mdgas.MdGas{Execution: 100_000}, nil, false, false, false)
			ibs.Close()
			var invalid *ErrInvalidOpCode
			require.ErrorAs(t, err, &invalid, "%s", op)
		}
	}
}
