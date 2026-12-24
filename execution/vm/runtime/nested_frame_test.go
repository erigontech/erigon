package runtime

import (
	goruntime "runtime"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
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
	snap := e.cfg.State.PushSnapshot()
	if _, _, _, err := e.env.Call(e.cfg.Origin, e.entry, e.input, mdgas.MdGas{Execution: e.cfg.GasLimit, State: 1 << 20}, e.cfg.Value, false); err != nil {
		tb.Fatal(err)
	}
	e.cfg.State.RevertToSnapshot(snap, nil)
	e.cfg.State.PopSnapshot(snap)
}

func TestDeepCallChainMemoryFollowsStackItems(t *testing.T) {
	e := newNestedFrameEnv(t, 250, 3, vm.GAS, vm.GAS, vm.SSTORE)
	deepest := 0
	e.cfg.EVMConfig.Tracer = &tracing.Hooks{OnEnter: func(depth int, _ byte, _, _ accounts.Address, _ bool, _ []byte, _ uint64, _ uint256.Int, _ []byte) {
		deepest = max(deepest, depth)
	}}
	e.env = NewEnv(e.cfg)
	e.run(t)
	require.Equal(t, 251, deepest, "the chain reaches the leaf")
	e.cfg.EVMConfig.Tracer = nil
	e.env = NewEnv(e.cfg)

	goruntime.GC()
	goruntime.GC()
	var before, after goruntime.MemStats
	goruntime.ReadMemStats(&before)
	e.run(t)
	goruntime.ReadMemStats(&after)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(2<<20), "a frame holding a few stack items must not cost a whole 32 KB operand stack")
}
