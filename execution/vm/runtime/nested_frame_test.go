package runtime

import (
	"fmt"
	"math"
	"math/big"
	goruntime "runtime"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

// nestedFrameCode holds held items, then calls itself with the calldata word minus one,
// or calls leaf once the word is zero.
func nestedFrameCode(leaf accounts.Address, held int) []byte {
	p := program.New()
	for range held {
		p.Push0()
	}
	p.Push0().Op(vm.CALLDATALOAD)                                                                  // depth
	p.Op(vm.DUP1).Push(1).Op(vm.SWAP1, vm.SUB).Push0().Op(vm.MSTORE)                               // mem[0] = depth-1
	p.Push0().Push0().Push(32).Push0().Push0()                                                     // outSize, outOffset, inSize, inOffset, value
	p.Op(vm.DUP6, vm.ISZERO).Push(leaf.Value()).Op(vm.ADDRESS, vm.XOR, vm.MUL, vm.ADDRESS, vm.XOR) // depth == 0 ? leaf : self
	return p.Op(vm.GAS, vm.CALL, vm.STOP).Bytes()
}

// nestedFrameLeaf runs body while more than 60000 gas is left, then reverts with 32 bytes.
func nestedFrameLeaf(body ...vm.OpCode) []byte {
	p, loop := program.New().Jumpdest()
	p.Op(body...).Push(60000).Op(vm.GAS, vm.GT).Push(loop).Op(vm.JUMPI)
	return p.Push(32).Push0().Op(vm.REVERT).Bytes()
}

type nestedFrameEnv struct {
	cfg   *Config
	env   *vm.EVM
	entry accounts.Address
	input []byte
}

func newNestedFrameEnv(tb testing.TB, depth uint16, held int, body ...vm.OpCode) *nestedFrameEnv {
	cfg := new(Config)
	setDefaults(cfg)
	cfg.State = state.NewWithVersionMap(state.NewNoopReader(), state.NewVersionMap(nil))
	cfg.State.SetNoConflictDetection()
	tb.Cleanup(cfg.State.Close)
	cfg.GasLimit = 1 << 24
	leaf := accounts.InternAddress(common.HexToAddress("0x1eaf"))
	e := &nestedFrameEnv{cfg: cfg, entry: accounts.InternAddress(common.HexToAddress("0xe0")), input: make([]byte, 32)}
	e.input[30], e.input[31] = byte(depth>>8), byte(depth)
	for addr, code := range map[accounts.Address][]byte{
		leaf:    nestedFrameLeaf(body...),
		e.entry: nestedFrameCode(leaf, held),
	} {
		require.NoError(tb, cfg.State.CreateAccount(addr, true))
		require.NoError(tb, cfg.State.SetCode(addr, code, tracing.CodeChangeUnspecified))
	}
	e.env = NewEnv(cfg)
	return e
}

func (e *nestedFrameEnv) run(tb testing.TB) {
	if err := e.call(); err != nil {
		tb.Fatal(err)
	}
}

// call is run for goroutines other than the test's, which must not call tb.Fatal.
func (e *nestedFrameEnv) call() error {
	snap := e.cfg.State.PushSnapshot()
	_, _, _, err := e.env.Call(e.cfg.Origin, e.entry, e.input, mdgas.MdGas{Execution: e.cfg.GasLimit, State: 1 << 20}, e.cfg.Value, false)
	e.cfg.State.RevertToSnapshot(snap, nil)
	e.cfg.State.PopSnapshot(snap)
	return err
}

// requireDepth fails unless the chain of e reaches the leaf, at depth+1.
func (e *nestedFrameEnv) requireDepth(tb testing.TB, depth uint16) {
	deepest := 0
	e.cfg.EVMConfig.Tracer = &tracing.Hooks{OnEnter: func(d int, _ byte, _, _ accounts.Address, _ bool, _ []byte, _ uint64, _ uint256.Int, _ []byte) {
		deepest = max(deepest, d)
	}}
	e.env = NewEnv(e.cfg)
	e.run(tb)
	require.Equal(tb, int(depth)+1, deepest, "the chain reaches the leaf")
	e.cfg.EVMConfig.Tracer = nil
	e.env = NewEnv(e.cfg)
}

func TestDeepCallChainMemoryFollowsStackItems(t *testing.T) {
	e := newNestedFrameEnv(t, 250, 3, vm.GAS, vm.GAS, vm.SSTORE)
	e.requireDepth(t, 250)

	goruntime.GC()
	goruntime.GC()
	var before, after goruntime.MemStats
	goruntime.ReadMemStats(&before)
	e.run(t)
	goruntime.ReadMemStats(&after)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(2<<20), "a frame holding a few stack items must not cost a whole 32 KB operand stack")
}

func TestDeepCallChainKeepsGoStackFlat(t *testing.T) {
	const depth = 500
	e := newNestedFrameEnv(t, depth, 3, vm.GAS, vm.POP)
	e.cfg.GasLimit = uint64(200_000 * math.Pow(64.0/63.0, depth))
	goFrames := 0
	e.cfg.EVMConfig.Tracer = &tracing.Hooks{OnEnter: func(d int, _ byte, _, _ accounts.Address, _ bool, _ []byte, _ uint64, _ uint256.Int, _ []byte) {
		if d == depth {
			goFrames = goruntime.Callers(0, make([]uintptr, 10_000))
		}
	}}
	e.env = NewEnv(e.cfg)
	e.run(t)
	require.Positive(t, goFrames, "the chain reaches the depth")
	require.Less(t, goFrames, 100, "Go frames under a call at depth %d", depth)
}

// holdAndCallCode holds held+1 copies of its depth word, calls next with depth-1
// (overflow once the depth is zero), then fails unless the call result and every
// held item survived the callee.
func holdAndCallCode(next, overflow accounts.Address, held int) []byte {
	const fail = 3
	p := program.New().Push(5).Op(vm.JUMP, vm.JUMPDEST, vm.INVALID, vm.JUMPDEST)
	p.Push0().Op(vm.CALLDATALOAD)
	for range held {
		p.Op(vm.DUP1)
	}
	p.Op(vm.DUP1).Push(1).Op(vm.SWAP1, vm.SUB).Push0().Op(vm.MSTORE)
	p.Push0().Push0().Push(32).Push0().Push0()
	p.Op(vm.DUP6, vm.ISZERO).Push(overflow.Value()).Push(next.Value()).Op(vm.XOR, vm.MUL).Push(next.Value()).Op(vm.XOR)
	p.Op(vm.GAS, vm.CALL)
	p.Op(vm.DUP2, vm.ISZERO, vm.ISZERO, vm.EQ, vm.ISZERO).Push(fail).Op(vm.JUMPI)
	for range held + 1 {
		p.Push0().Op(vm.CALLDATALOAD, vm.EQ, vm.ISZERO).Push(fail).Op(vm.JUMPI)
	}
	return p.Op(vm.STOP).Bytes()
}

// newHoldEnv chains two contracts that hold heldA and heldB items; the last one
// calls a contract that fills its whole operand stack and overflows it.
func newHoldEnv(tb testing.TB, depth uint16, heldA, heldB int, tracer *tracing.Hooks) *nestedFrameEnv {
	e := newNestedFrameEnv(tb, depth, 0)
	e.cfg.GasLimit = 1 << 46
	e.cfg.EVMConfig.Tracer = tracer
	b := accounts.InternAddress(common.HexToAddress("0xb0"))
	ovf := accounts.InternAddress(common.HexToAddress("0xf0"))
	overflow := program.New().Push0()
	for range 1024 {
		overflow.Op(vm.DUP1)
	}
	for addr, code := range map[accounts.Address][]byte{
		e.entry: holdAndCallCode(b, ovf, heldA),
		b:       holdAndCallCode(e.entry, ovf, heldB),
		ovf:     overflow.Bytes(),
	} {
		require.NoError(tb, e.cfg.State.CreateAccount(addr, true))
		require.NoError(tb, e.cfg.State.SetCode(addr, code, tracing.CodeChangeUnspecified))
	}
	e.env = NewEnv(e.cfg)
	return e
}

func TestCallerStackItemsSurviveCallee(t *testing.T) {
	for name, tracer := range map[string]*tracing.Hooks{
		"run": nil,
		"runHooked": {
			OnOpcode:     func(uint64, byte, uint64, uint64, tracing.OpContext, []byte, int, error) {},
			OnOpcodeMask: tracing.NewOpcodeMask(byte(vm.CALL)),
		},
		"runTraced": {
			OnOpcode: func(uint64, byte, uint64, uint64, tracing.OpContext, []byte, int, error) {},
			OnFault:  func(uint64, byte, uint64, uint64, tracing.OpContext, int, error) {},
		},
	} {
		// held 1015 (1016 items) is the most this code allows: the CALL setup needs 8 more slots.
		for _, held := range [][2]int{{0, 0}, {1015, 1015}, {1015, 0}, {0, 1015}, {500, 700}, {1013, 1}} {
			for _, depth := range []uint16{1, 2, 3, 40} {
				t.Run(fmt.Sprintf("%s/%d_%d/%d", name, held[0], held[1], depth), func(t *testing.T) {
					e := newHoldEnv(t, depth, held[0], held[1], tracer)
					e.run(t)
					e.run(t) // a warm pool hands back chunks with stale items
				})
			}
		}
	}
}

func TestHookPanicInCalleeLeavesEVMUsable(t *testing.T) {
	for _, tc := range []struct {
		hook   string
		create bool
		static bool
	}{{"exit", false, false}, {"exit", true, false}, {"gas", true, false}, {"opcode", false, false}, {"opcode", true, false}, {"opcode", false, true}} {
		t.Run(fmt.Sprintf("%s/create=%v/static=%v", tc.hook, tc.create, tc.static), func(t *testing.T) {
			armed, lastDepth := true, 0
			var depths []int
			boom := func(d, at int) {
				if armed && d == at {
					armed = false
					panic("boom")
				}
			}
			tracer := &tracing.Hooks{
				OnEnter: func(d int, _ byte, _, _ accounts.Address, _ bool, _ []byte, _ uint64, _ uint256.Int, _ []byte) {
					depths, lastDepth = append(depths, d), d
				},
			}
			switch tc.hook {
			case "exit":
				tracer.OnExit = func(d int, _ []byte, _ uint64, _ error, _ bool) { boom(d, 2) }
			case "gas":
				tracer.OnGasChange = func(_, _ uint64, reason tracing.GasChangeReason) {
					if reason == tracing.GasChangeCallLeftOverRefunded {
						boom(lastDepth, 2)
					}
				}
			default:
				tracer.OnOpcode = func(_ uint64, _ byte, _, _ uint64, _ tracing.OpContext, _ []byte, d int, _ error) { boom(d, 3) }
			}
			cfg := &Config{EVMConfig: vm.Config{Tracer: tracer}, GasLimit: 5_000_000}
			setDefaults(cfg)
			cfg.State = state.NewWithVersionMap(state.NewNoopReader(), state.NewVersionMap(nil))
			cfg.State.SetNoConflictDetection()
			t.Cleanup(cfg.State.Close)
			addr := func(i int) accounts.Address {
				return accounts.InternAddress(common.BigToAddress(big.NewInt(int64(0xc000 + i))))
			}
			for i := range 4 {
				p := program.New()
				switch {
				case i == 3:
					p.Op(vm.STOP)
				case i == 1 && tc.create:
					p.Push(1).Push(0).Push(0).Op(vm.CREATE, vm.POP, vm.STOP)
				case i == 1 && tc.static:
					p.Push(0).Push(0).Push(0).Push(0).Push(addr(i+1).Value()).Op(vm.GAS, vm.STATICCALL, vm.POP, vm.STOP)
				case i == 0:
					// The SSTORE fails if the EVM stays read-only after an unwound static call.
					p.Push(0).Push(0).Push(0).Push(0).Push(0).Push(addr(1).Value()).Op(vm.GAS, vm.CALL, vm.POP).Push(1).Push(1).Op(vm.SSTORE, vm.STOP)
				default:
					p.Push(0).Push(0).Push(0).Push(0).Push(0).Push(addr(i+1).Value()).Op(vm.GAS, vm.CALL, vm.POP, vm.STOP)
				}
				require.NoError(t, cfg.State.CreateAccount(addr(i), true))
				require.NoError(t, cfg.State.SetCode(addr(i), p.Bytes(), tracing.CodeChangeUnspecified))
			}
			env := NewEnv(cfg)
			var err error
			call := func() {
				_, _, _, err = env.Call(cfg.Origin, addr(0), nil, mdgas.MdGas{Execution: cfg.GasLimit}, uint256.Int{}, false)
			}
			snapshot := cfg.State.PushSnapshot()
			cfg.State.PopSnapshot(snapshot)
			require.PanicsWithValue(t, "boom", call, "the hook's panic reaches the caller")
			require.Equal(t, snapshot, cfg.State.PushSnapshot(), "the unwound frames popped their snapshots")
			cfg.State.PopSnapshot(snapshot)
			depths = nil
			require.NotPanics(t, call, "the EVM runs after a recovered panic")
			require.NoError(t, err)
			if tc.create {
				require.Equal(t, []int{0, 1, 2}, depths)
			} else {
				require.Equal(t, []int{0, 1, 2, 3}, depths)
			}
		})
	}
}

func TestEmptyInitCodeTracesNoOpcode(t *testing.T) {
	for _, op := range []vm.OpCode{vm.CREATE, vm.CREATE2} {
		t.Run(op.String(), func(t *testing.T) {
			nested := 0
			cfg := &Config{ChainConfig: chain.TestChainOsakaConfig, GasLimit: 1_000_000, EVMConfig: vm.Config{Tracer: &tracing.Hooks{
				OnOpcode: func(_ uint64, _ byte, _, _ uint64, _ tracing.OpContext, _ []byte, d int, _ error) {
					if d > 1 {
						nested++
					}
				},
			}}}
			_, st, err := Execute(program.New().Push(0).Push(0).Push(0).Push(0).Op(op, vm.STOP).Bytes(), nil, cfg)
			require.NoError(t, err)
			st.Close()
			require.Zero(t, nested, "opcodes traced in the empty constructor")
		})
	}
}

func TestPanicInExitHookTracesNoFault(t *testing.T) {
	var faults []string
	hooks := &tracing.Hooks{
		OnOpcode: func(uint64, byte, uint64, uint64, tracing.OpContext, []byte, int, error) {},
		OnFault: func(pc uint64, op byte, _, _ uint64, _ tracing.OpContext, d int, err error) {
			faults = append(faults, fmt.Sprintf("pc=%d op=%s depth=%d err=%v", pc, vm.OpCode(op), d, err))
		},
		OnExit: func(d int, _ []byte, _ uint64, _ error, _ bool) {
			if d == 1 {
				panic("boom")
			}
		},
	}
	cfg := &Config{EVMConfig: vm.Config{Tracer: hooks}, GasLimit: 1_000_000}
	setDefaults(cfg)
	cfg.State = state.NewWithVersionMap(state.NewNoopReader(), state.NewVersionMap(nil))
	cfg.State.SetNoConflictDetection()
	t.Cleanup(cfg.State.Close)
	callee := accounts.InternAddress(common.HexToAddress("0xc001"))
	caller := accounts.InternAddress(common.HexToAddress("0xc000"))
	call := program.New().Push(0).Push(0).Push(0).Push(0).Push(0).Push(callee.Value()).Op(vm.GAS, vm.CALL, vm.POP, vm.STOP).Bytes()
	for addr, code := range map[accounts.Address][]byte{caller: call, callee: {byte(vm.STOP)}} {
		require.NoError(t, cfg.State.CreateAccount(addr, true))
		require.NoError(t, cfg.State.SetCode(addr, code, tracing.CodeChangeUnspecified))
	}
	require.PanicsWithValue(t, "boom", func() {
		_, _, _, _ = NewEnv(cfg).Call(cfg.Origin, caller, nil, mdgas.MdGas{Execution: cfg.GasLimit}, uint256.Int{}, false)
	})
	require.Empty(t, faults)
}
