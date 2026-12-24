package runtime

import (
	goruntime "runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// nestedFrameCode recurses into itself while the calldata word is non-zero, then calls leaf.
func nestedFrameCode(leaf accounts.Address) []byte {
	l := leaf.Value()
	c := []byte{
		byte(vm.PUSH0), byte(vm.CALLDATALOAD), byte(vm.DUP1), byte(vm.ISZERO), byte(vm.PUSH1), 0, byte(vm.JUMPI), // 0..6, leaf label at [5]
		byte(vm.PUSH1), 1, byte(vm.SWAP1), byte(vm.SUB), byte(vm.PUSH0), byte(vm.MSTORE),
		byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH1), 32, byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.ADDRESS), byte(vm.GAS), byte(vm.CALL),
		byte(vm.PUSH1), 0, byte(vm.JUMPI), // ok label at [23]
		byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.REVERT),
	}
	ok := len(c)
	c = append(c, byte(vm.JUMPDEST), byte(vm.STOP))
	leafLabel := len(c)
	c = append(c, byte(vm.JUMPDEST), byte(vm.POP), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH20))
	c = append(c, l[:]...)
	c = append(c, byte(vm.GAS), byte(vm.CALL), byte(vm.POP), byte(vm.RETURNDATASIZE), byte(vm.PUSH1), byte(ok), byte(vm.JUMPI), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.REVERT))
	c[5], c[23] = byte(leafLabel), byte(ok)
	return c
}

// nestedFrameLeaf runs body while more than 60000 gas is left, then reverts with 32 bytes.
func nestedFrameLeaf(body ...vm.OpCode) []byte {
	c := []byte{byte(vm.JUMPDEST)}
	for _, op := range body {
		c = append(c, byte(op))
	}
	return append(c, byte(vm.PUSH3), 0x00, 0xea, 0x60, byte(vm.GAS), byte(vm.GT), byte(vm.PUSH0), byte(vm.JUMPI),
		byte(vm.PUSH1), 32, byte(vm.PUSH0), byte(vm.REVERT))
}

type nestedFrameEnv struct {
	cfg   *Config
	env   *vm.EVM
	entry accounts.Address
	input []byte
}

func newNestedFrameEnv(tb testing.TB, depth uint16, body ...vm.OpCode) *nestedFrameEnv {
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
		e.entry: nestedFrameCode(leaf),
	} {
		require.NoError(tb, cfg.State.CreateAccount(addr, true))
		require.NoError(tb, cfg.State.SetCode(addr, code, tracing.CodeChangeUnspecified))
	}
	e.env = NewEnv(cfg)
	return e
}

func (e *nestedFrameEnv) run(tb testing.TB) {
	snap := e.cfg.State.PushSnapshot()
	if _, _, _, err := e.env.Call(e.cfg.Origin, e.entry, e.input, mdgas.MdGas{Execution: e.cfg.GasLimit, State: 1 << 20}, e.cfg.Value, false); err != nil {
		tb.Fatal(err)
	}
	e.cfg.State.RevertToSnapshot(snap, nil)
	e.cfg.State.PopSnapshot(snap)
}

func TestDeepCallChainMemoryFollowsStackItems(t *testing.T) {
	e := newNestedFrameEnv(t, 250, vm.GAS, vm.GAS, vm.SSTORE)
	goruntime.GC()
	goruntime.GC()
	var before, after goruntime.MemStats
	goruntime.ReadMemStats(&before)
	e.run(t)
	goruntime.ReadMemStats(&after)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(2<<20), "a frame holding a few stack items must not cost a whole 32 KB operand stack")
}
