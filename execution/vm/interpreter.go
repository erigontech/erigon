// Copyright 2014 The go-ethereum Authors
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

package vm

//go:generate go run ./vmgen

import (
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// Config are the configuration options for the Interpreter
type Config struct {
	Tracer        *tracing.Hooks
	NoRecursion   bool // Disables call, callcode, delegate call and create
	NoBaseFee     bool // Skips the EIP-1559 and EIP-4844 fee cap checks (needed for 0 price calls)
	NoReceipts    bool // Do not calculate receipts
	NoBAL         bool // Do not record the accesses an EIP-7928 block access list needs
	ReadOnly      bool // Do no perform any block finalisation
	StatelessExec bool // true is certain conditions (like state trie root hash matching) need to be relaxed for stateless EVM execution
	RestoreState  bool // Revert all changes made to the state (useful for constant system calls)

	ExtraEips []int // Additional EIPS that are to be enabled

	// OverrideInitCode selects replacement initcode by deployment address during RPC replay.
	// CREATE2 derives that address from the original initcode. A match can supply empty initcode.
	// The VM clears the original code hash so the replacement bypasses the shared JUMPDEST cache.
	OverrideInitCode func(address accounts.Address) (replacement []byte, matched bool)
	// OriginalCreate2InitCode lets replay identify the target when a CREATE2 gas
	// check fails before the VM derives the address.
	OriginalCreate2InitCode *Create2InitCode
	// OnInitCodeOverrideError reports gas or preparation errors that occur before a
	// nested constructor frame opens. The receiver filters by deployment address.
	OnInitCodeOverrideError func(address accounts.Address, err error)
}

func (vmConfig *Config) HasEip3860(rules *chain.Rules) bool {
	return slices.Contains(vmConfig.ExtraEips, 3860) || rules.IsShanghai
}

type addressWordIndex uint8

const (
	addressWordSelf addressWordIndex = iota
	addressWordOrigin
	addressWordCaller
	addressWordCoinbase
	addressWordCount
)

// CallContext contains the things that are per-call, such as stack and memory.
type CallContext struct {
	gas               uint64
	savedPC           uint64 // run's pc across an out-of-line call
	stateGas          uint64
	stateGasSpill     uint64
	frameContext      *state.FrameContext
	newAccountCharged bool
	hasDelegation     bool // gasSetSelfDelegate found a delegation indicator on the execution account
	nested            bool // entered on errEnterFrame: the caller's frame waits in the same loop
	input             []byte
	Memory            Memory

	// Opcode-scoped key/address intern cache. cacheGen is incremented once per
	// opcode dispatch in the interpreter loop; cachedKeyGen/cachedAddrGen hold
	// the generation at which the entry was populated. An entry is valid only
	// when its gen equals cacheGen, giving the gas phase and execute phase of
	// the same opcode a shared interned value without a second intern lookup.
	cacheGen      uint64
	cachedKeyGen  uint64
	cachedAddrGen uint64
	cachedKey     accounts.StorageKey
	cachedAddr    accounts.Address

	// mulmodModulus is the last full-width MULMOD modulus and mulmodReciprocal its
	// reciprocal: a contract reduces many products by one modulus.
	mulmodModulus    uint256.Int
	mulmodReciprocal [5]uint64

	Contract        Contract
	create          createGasPreparation
	slots           frameSlots
	callee          calleeMemo
	Stack           Stack
	addressWords    [addressWordCount]uint256.Int
	addressWordsSet [addressWordCount]bool
	refund          uint64 // the transaction's refund counter before the traced opcode
}

// calleeMemo is the non-delegated target of the frame's last CALL, CALLCODE, DELEGATECALL or STATICCALL, set
// when its gas was charged; opCall adds the target's code. A repeated call to a warm target skips the
// access-set, delegation and code lookups. The next gas charge drops the target and its code when the target
// differs, is cold or ReusesCallee rejects it.
type calleeMemo struct {
	off  bool // for the whole frame: an opcode or gas-change hook may change the callee after its gas charge
	addr accounts.Address
	code accounts.Code
}

// maxFrameSlotMisses is how many fills a frame makes without a hit before it stops caching.
const maxFrameSlotMisses = 8

// frameSlots holds the frame's last two storage reads by stack word, ahead of key interning:
// the frame's storage address is fixed. A read under the current stamp also means the slot
// is warm, because warming it is journalled and so changed the stamp before the read.
type frameSlots struct {
	on bool // reads can be cached; fixed for the frame unless it keeps missing
	// fills since the last hit: a frame that only reads new slots turns the cache off
	misses int
	stamp  state.ReadStamp
	next   int
	// The gas function's lookup, for the op that follows it; valid while memoGen == cacheGen.
	memoGen uint64
	memo    int
	ok      [2]bool
	key     [2]accounts.StorageKey
	word    [2]uint256.Int
	val     [2]uint256.Int
}

// lookupSlot returns the frame's entry for the top-of-stack word, or -1; called only when
// slots.on. It records the result for the op, and a hit's interned key for peekStorageKey.
func (ctx *CallContext) lookupSlot(evm *EVM) int {
	f := &ctx.slots
	i := -1
	if stamp, _ := evm.TransactionState().ReadStamp(); f.stamp == stamp {
		word := ctx.Stack.peek()
		for j := range f.ok {
			if f.ok[j] && f.word[j] == *word {
				i = j
				f.misses = 0
				ctx.cachedKey, ctx.cachedKeyGen = f.key[j], ctx.cacheGen
				break
			}
		}
	}
	f.memo, f.memoGen = i, ctx.cacheGen
	return i
}

func (f *frameSlots) put(stamp state.ReadStamp, word uint256.Int, key accounts.StorageKey, v uint256.Int) {
	if f.misses++; f.misses > maxFrameSlotMisses {
		f.on = false
		return
	}
	if f.stamp != stamp {
		f.ok = [2]bool{}
		f.stamp = stamp
	}
	i := f.next
	f.next ^= 1
	f.ok[i], f.key[i], f.word[i], f.val[i] = true, key, word, v
}

// peekStorageKey returns the top-of-stack value as an interned StorageKey.
// The result is cached for the lifetime of one opcode dispatch (gas phase +
// execute phase share the same cacheGen), so the key is resolved at most
// once per opcode. Callers must invoke this before any stack mutation
// (pop/push/swap) within the same dispatch — the cache is keyed by generation
// only and will not detect a changed stack top within the same opcode.
func (ctx *CallContext) peekStorageKey(evm *EVM) accounts.StorageKey {
	if ctx.cachedKeyGen == ctx.cacheGen {
		return ctx.cachedKey
	}
	return ctx.memoStorageKey(evm)
}

// memoStorageKey is outlined from peekStorageKey, and memoAddress from
// peekAddress, to keep the two peek functions inside the inlining budget.
// Folding either back into its caller costs about 10% on the call benchmarks.
func (ctx *CallContext) memoStorageKey(evm *EVM) accounts.StorageKey {
	ctx.cachedKey = evm.intraBlockState.InternStorageKey(ctx.Stack.peek())
	ctx.cachedKeyGen = ctx.cacheGen
	return ctx.cachedKey
}

// peekAddress returns the top-of-stack value as an interned Address.
// Cached like peekStorageKey; same constraint: call before any stack mutation.
func (ctx *CallContext) peekAddress(evm *EVM) accounts.Address {
	if ctx.cachedAddrGen == ctx.cacheGen {
		return ctx.cachedAddr
	}
	return ctx.memoAddress(evm)
}

func (ctx *CallContext) memoAddress(evm *EVM) accounts.Address {
	ctx.cachedAddr = evm.intraBlockState.InternAddress(ctx.Stack.peek())
	ctx.cachedAddrGen = ctx.cacheGen
	return ctx.cachedAddr
}

var contextPool = sync.Pool{
	New: func() any {
		return &CallContext{}
	},
}

func (evm *EVM) getCallContext(contract *Contract, input []byte, gas mdgas.MdGas) *CallContext {
	ctx := evm.spareFrame
	evm.spareFrame = nil
	if ctx == nil {
		var ok bool
		if ctx, ok = contextPool.Get().(*CallContext); !ok {
			log.Error("Type assertion failure", "err", "cannot get CallContext from contextPool")
		}
	}

	if o := evm.outputs; o != nil && cap(o.lent) > cap(ctx.Memory.store) {
		ctx.Memory.store, ctx.Memory.zeroed, o.lent = o.lent, 0, nil
	}
	if evm.callStack == nil {
		evm.callStack = callStackPool.Get().(*callStack)
	}
	evm.callStack.push(&ctx.Stack)
	ctx.gas = gas.Execution
	ctx.stateGas = gas.State
	ctx.stateGasSpill = 0
	ctx.frameContext = evm.FrameContext
	ctx.newAccountCharged = false
	ctx.addressWordsSet = [addressWordCount]bool{}
	ctx.input = input
	prevHash, prevAnalysis := ctx.Contract.CodeHash, ctx.Contract.analysis
	ctx.Contract = *contract
	if !ctx.Contract.CodeHash.IsZero() {
		if prevHash == ctx.Contract.CodeHash && prevAnalysis != nil {
			ctx.Contract.analysis = prevAnalysis
		} else {
			ctx.Contract.analysis = evm.jumpDests[ctx.Contract.CodeHash]
		}
	}
	return ctx
}

const maxJumpDests = 128

// putCallContext parks one nested frame's context on the EVM so the next nested
// frame takes it without the pool; the spare is not tied to the depth that left
// it. The outermost frame returns both contexts to the pool.
func (evm *EVM) putCallContext(ctx *CallContext) {
	ctx.frameContext = nil
	ctx.Memory.reset()
	if evm.callStack.pop() {
		callStackPool.Put(evm.callStack)
		evm.callStack = nil
	}
	ctx.Stack.Reset()
	ctx.cacheGen = 0
	ctx.stateGasSpill = 0
	ctx.newAccountCharged = false
	ctx.nested = false
	ctx.create = createGasPreparation{}
	ctx.callee = calleeMemo{}
	ctx.slots.ok = [2]bool{}                 // the next frame may have another storage address
	ctx.slots.key = [2]accounts.StorageKey{} // like cachedKey below: release the canon table entries
	ctx.slots.memoGen = ^uint64(0)
	// Use sentinel values so that a peek call before the first cacheGen++ is
	// always a miss rather than returning a stale handle from a prior use.
	ctx.cachedKeyGen = ^uint64(0)
	ctx.cachedAddrGen = ^uint64(0)
	// A held handle keeps its canon table entry alive, so zero them while the context is idle in the pool.
	ctx.cachedKey = accounts.NilKey
	ctx.cachedAddr = accounts.NilAddress
	ctx.input = nil
	// A later call with the same hash can reuse the verified bitmap.
	if evm.depth > 1 && ctx.Contract.analysisLookedUp && len(evm.jumpDests) < maxJumpDests {
		if evm.jumpDests == nil {
			evm.jumpDests = make(map[accounts.CodeHash]bitvec)
		}
		evm.jumpDests[ctx.Contract.CodeHash] = ctx.Contract.analysis
	}
	if ctx.Contract.analysisFrameLocal {
		ctx.Contract = Contract{}
	} else {
		ctx.Contract = Contract{CodeHash: ctx.Contract.CodeHash, analysis: ctx.Contract.analysis}
	}
	if evm.depth > 1 && evm.spareFrame == nil {
		evm.spareFrame = ctx
		return
	}
	contextPool.Put(ctx)
	if evm.depth == 1 && evm.spareFrame != nil {
		contextPool.Put(evm.spareFrame)
		evm.spareFrame = nil
	}
	if evm.depth == 1 && evm.outputs != nil {
		evm.outputs.lent = nil
	}
}

func (ctx *CallContext) useMdGas(gas uint64, t mdgas.MdGasType, tracer *tracing.Hooks, reason tracing.GasChangeReason) (ok bool) {
	if ctx.frameContext != nil && t == mdgas.StateGas {
		// All EVM calls within a transaction frame share its state-gas budget.
		// State charges cannot borrow execution gas or use a per-call reservoir.
		old := ctx.Gas()
		if !ctx.frameContext.ChargeStateGas(gas) {
			return false
		}
		if reason != tracing.GasChangeIgnored && tracer.HasGasChangeHook() {
			tracer.EmitGasChange(old, ctx.Gas(), reason)
		}
		return true
	}
	remaining, stateSpill, ok := useMdGas(ctx.Gas(), gas, t, tracer, reason)
	if ok {
		ctx.gas = remaining.Execution
		ctx.stateGas = remaining.State
		ctx.stateGasSpill += stateSpill
	}
	return ok
}

// mergeChildStateGas takes over the child's state-gas spill, then absorbs state
// gas the child left in the reservoir, up to the spill available in this frame.
func (ctx *CallContext) mergeChildStateGas(childSpill uint64, tracer *tracing.Hooks) {
	if ctx.frameContext != nil {
		return
	}
	ctx.stateGasSpill += childSpill
	misplaced := min(ctx.stateGas, ctx.stateGasSpill)
	if misplaced == 0 {
		return
	}
	gasTracing := tracer.HasGasChangeHook()
	var old mdgas.MdGas
	if gasTracing {
		old = ctx.Gas()
	}
	ctx.stateGas -= misplaced
	ctx.refillStateGas(misplaced, nil, tracing.GasChangeIgnored) // capped by the spill, so LIFO returns all to gas_left
	if gasTracing {
		tracer.EmitGasChange(old, ctx.Gas(), tracing.GasChangeCallStateGasReturned)
	}
}

func (ctx *CallContext) refillStateGas(amount uint64, tracer *tracing.Hooks, reason tracing.GasChangeReason) {
	if ctx.frameContext != nil {
		old := ctx.Gas()
		ctx.frameContext.RefillStateGas(amount)
		if reason != tracing.GasChangeIgnored && tracer.HasGasChangeHook() {
			tracer.EmitGasChange(old, ctx.Gas(), reason)
		}
		return
	}
	remaining := ctx.Gas()
	gasTracing := reason != tracing.GasChangeIgnored && tracer.HasGasChangeHook()
	var old mdgas.MdGas
	if gasTracing {
		old = remaining
	}
	used := mdgas.MdGasUsage{State: int64(amount), StateSpill: ctx.stateGasSpill}
	mdgas.Refill(&remaining, &used, amount, mdgas.StateGas)
	ctx.gas = remaining.Execution
	ctx.stateGas = remaining.State
	ctx.stateGasSpill = used.StateSpill
	if gasTracing {
		tracer.EmitGasChange(old, remaining, reason)
	}
}

func useMdGas(initial mdgas.MdGas, gas uint64, t mdgas.MdGasType, tracer *tracing.Hooks, reason tracing.GasChangeReason) (mdgas.MdGas, uint64, bool) {
	remaining := initial
	var used mdgas.MdGasUsage
	if !mdgas.Consume(&remaining, &used, gas, t) {
		return initial, 0, false
	}
	if reason != tracing.GasChangeIgnored && tracer.HasGasChangeHook() {
		tracer.EmitGasChange(initial, remaining, reason)
	}
	return remaining, used.StateSpill, true
}

// MemoryData returns the underlying memory slice. Callers must not modify the contents
// of the returned data.
func (ctx *CallContext) MemoryData() []byte {
	return ctx.Memory.Data()
}

// StackData returns the stack data. Callers must not modify the contents
// of the returned data.
func (ctx *CallContext) StackData() []uint256.Int {
	if ctx.Stack.data == nil {
		return nil
	}
	return ctx.Stack.data[:ctx.Stack.top]
}

// Caller returns the current caller.
func (ctx *CallContext) Caller() accounts.Address {
	return ctx.Contract.Caller()
}

// Address returns the address where this scope of execution is taking place.
func (ctx *CallContext) Address() accounts.Address {
	return ctx.Contract.Address()
}

// CallValue returns the value supplied with this call.
func (ctx *CallContext) CallValue() uint256.Int {
	return ctx.Contract.Value()
}

// CallInput returns the input/calldata with this call. Callers must not modify
// the contents of the returned data.
func (ctx *CallContext) CallInput() []byte {
	return ctx.input
}

func (ctx *CallContext) Code() []byte {
	return ctx.Contract.Code
}

func (ctx *CallContext) CodeHash() accounts.CodeHash {
	return ctx.Contract.CodeHash
}

// RefundBeforeOpcode returns the transaction's refund counter from before the current
// opcode, which its gas function may have changed since. Only traced runs set it.
func (ctx *CallContext) RefundBeforeOpcode() uint64 {
	return ctx.refund
}

func (ctx *CallContext) Gas() mdgas.MdGas {
	if ctx.frameContext != nil {
		return mdgas.MdGas{Execution: ctx.gas, State: ctx.frameContext.StateGasLeft()}
	}
	return mdgas.MdGas{
		Execution: ctx.gas,
		State:     ctx.stateGas,
	}
}

// restoreChildGas returns the child frame's leftover gas to the parent.
// On success the parent adopts the child's remaining reservoir.
// On error handleFrameRevert adds childStateConsumed back to returnGas.State
// per EIP-8037: "all state gas consumed by the child… is restored to the
// parent's reservoir." Early-exit errors (collision, depth, insufficient
// balance) preserve gasRemaining.State so the reservoir is returned intact.
func (ctx *CallContext) restoreChildGas(returnGas mdgas.MdGas, tracer *tracing.Hooks) {
	if returnGas.Execution == 0 && returnGas.State == ctx.stateGas {
		return
	}
	gasTracing := tracer.HasGasChangeHook()
	var old mdgas.MdGas
	if gasTracing {
		old = ctx.Gas()
	}
	ctx.stateGas = returnGas.State
	ctx.gas += returnGas.Execution
	if gasTracing {
		tracer.EmitGasChange(old, ctx.Gas(), tracing.GasChangeCallLeftOverRefunded)
	}
}

func (ctx *CallContext) forwardStateGas(tracer *tracing.Hooks) {
	if ctx.frameContext != nil {
		return
	}
	if ctx.stateGas == 0 {
		return
	}
	if !tracer.HasGasChangeHook() {
		ctx.stateGas = 0
		return
	}
	old := ctx.Gas()
	ctx.stateGas = 0
	tracer.EmitGasChange(old, ctx.Gas(), tracing.GasChangeCallGasForwarded)
}

// callGas builds the MdGas to pass to a child CALL frame from the
// pre-computed callGasTemp (63/64 rule) and the current state reservoir.
func (ctx *CallContext) callGas(evm *EVM) mdgas.MdGas {
	return mdgas.MdGas{
		Execution: evm.CallGasTemp(),
		State:     ctx.Gas().State,
	}
}

func copyJumpTable(jt *JumpTable) *JumpTable {
	copy := *jt
	return &copy
}

// LookupInstructionSet returns a copy of the jump table active under rules.
func LookupInstructionSet(rules *chain.Rules) JumpTable {
	return *jumpTable(rules, Config{})
}

func jumpTable(chainRules *chain.Rules, cfg Config) *JumpTable {
	var jt *JumpTable
	switch {
	case chainRules.IsBogota:
		jt = &bogotaInstructionSet
	case chainRules.IsAmsterdam:
		jt = &amsterdamInstructionSet
	case chainRules.IsOsaka:
		jt = &osakaInstructionSet
	case chainRules.IsPrague:
		jt = &pragueInstructionSet
	case chainRules.IsCancun:
		jt = &cancunInstructionSet
	case chainRules.IsShanghai:
		jt = &shanghaiInstructionSet
	case chainRules.IsLondon:
		jt = &londonInstructionSet
	case chainRules.IsBerlin:
		jt = &berlinInstructionSet
	case chainRules.IsIstanbul:
		jt = &istanbulInstructionSet
	case chainRules.IsConstantinople:
		jt = &constantinopleInstructionSet
	case chainRules.IsByzantium:
		jt = &byzantiumInstructionSet
	case chainRules.IsSpuriousDragon:
		jt = &spuriousDragonInstructionSet
	case chainRules.IsTangerineWhistle:
		jt = &tangerineWhistleInstructionSet
	case chainRules.IsHomestead:
		jt = &homesteadInstructionSet
	default:
		jt = &frontierInstructionSet
	}
	if len(cfg.ExtraEips) > 0 {
		jt = copyJumpTable(jt)
		for i, eip := range cfg.ExtraEips {
			if err := EnableEIP(eip, jt); err != nil {
				// Disable it, so caller can check if it's activated or not
				cfg.ExtraEips = append(cfg.ExtraEips[:i], cfg.ExtraEips[i+1:]...)
				log.Error("EIP activation failed", "eip", eip, "err", err)
			}
		}
	}

	return jt
}

// stackBoundsErr reconstructs which bound the failed range check violated.
func stackBoundsErr(sLen int, operation *operation) error {
	if sLen < operation.numPop {
		return &ErrStackUnderflow{stackLen: sLen, required: operation.numPop}
	}
	return &ErrStackOverflow{stackLen: sLen, limit: operation.maxStack}
}

// traceGas picks the figure the dev instruction trace should report: call
// opcodes forward gas to the callee, so their charged cost is not the
// interesting number.
func traceGas(op OpCode, callGas mdgas.MdGasCost, cost mdgas.MdGasCost) mdgas.MdGasCost {
	switch op {
	case CALL, CALLCODE, DELEGATECALL, STATICCALL:
		return callGas
	}
	return cost
}

// Run loops and evaluates the contract's code with the given input data and returns
// the return byte-slice and an error if one occurred.
//
// It's important to note that any errors returned by the interpreter should be
// considered a revert-and-consume-all-gas operation except for
// ErrExecutionReverted which means revert-and-keep-gas-left.
func (evm *EVM) Run(contract Contract, gas mdgas.MdGas, input []byte, readOnly bool) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	// Don't bother with the execution if there's no code.
	if len(contract.Code) == 0 {
		return nil, gas, mdgas.MdGasUsage{}, nil
	}
	loop := evm.pickLoop()
	evm.pushFrame(STOP, contract.caller, contract.addr, gas, 0, false, &contract, input, readOnly)
	return evm.runFrames(loop)
}

// frameLoop says which loop runs frames: run if zero, else runHooked or runTraced with its arguments.
type frameLoop uint8

const (
	loopHooked frameLoop = 1 << iota
	loopTraced
	loopDebug // runTraced's debug argument
	loopTrace // runTraced's trace argument
)

// pickLoop returns the loop that the current tracer and debug settings need. It is picked before a
// frame is pushed, so a panic here leaves no frame behind.
func (evm *EVM) pickLoop() frameLoop {
	tracer := evm.config.Tracer
	debug := tracer != nil && (tracer.HasOpcodeHook() || tracer.HasGasChangeHook() || tracer.HasFaultHook())
	trace := dbg.TraceInstructions && evm.intraBlockState.Trace()
	// Contract proofs must consult their restricted jump table for every opcode.
	// Both generated loops inline some instructions that proofs forbid.
	if evm.pure || trace || dbg.TraceDynamicGas || (debug && !keepsFastPath(tracer)) {
		loop := loopTraced
		if debug {
			loop |= loopDebug
		}
		if trace {
			loop |= loopTrace
		}
		return loop
	}
	if debug {
		return loopHooked
	}
	return 0
}

// runFrames runs the top frame, and the frames its calls push, in loop until the top frame ends.
// A callee runs in the caller's loop only if it needs the same loop, so a hook that changes the
// tracer while frames run gets a loop of its own for the next callee.
func (evm *EVM) runFrames(loop frameLoop) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	if len(evm.callStack.frames) == 1 {
		defer func() { evm.txOutput = nil }()
	}
	outer := evm.loop
	evm.loop = loop
	defer func() { evm.loop = outer }()
	switch {
	case loop&loopTraced != 0:
		return evm.runTraced(loop&loopDebug != 0, loop&loopTrace != 0)
	case loop == loopHooked:
		return evm.runHooked(true, false)
	}
	return evm.run(false, false)
}

// keepsFastPath reports whether runHooked can serve tracer: it emits no gas change
// and no fault, and no opcode hook for the ops of its fast path.
func keepsFastPath(tracer *tracing.Hooks) bool {
	return !tracer.HasGasChangeHook() && !tracer.HasFaultHook() && !tracer.WantsAnyOpcode(fastPathMask)
}

// anyTrace is true here; execution/vm/vmgen sets it to false in run.
const anyTrace = true

// fastPath is false here; execution/vm/vmgen sets it to true in run and runHooked.
const fastPath = false

// runTraced is Run's loop with the tracing code. execution/vm/vmgen generates
// run in vm_run_gen.go from it, with anyTrace false and the fast-path switch,
// and runHooked in vm_run_hooked_gen.go, with the switch and the tracing code.
func (evm *EVM) runTraced(debug, trace bool) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	base := len(evm.callStack.frames) - 1
	defer func() {
		// The root frame's end returns the frame stack to its pool.
		if fs := evm.callStack; fs != nil && len(fs.frames) > base {
			evm.unwindCallFrames(base)
		}
	}()
	var (
		op          OpCode // current opcode
		callContext = evm.topContext()
		// For optimisation reason we're using uint64 as the program counter.
		// It's theoretically possible to go above 2^64. The YP defines the PC
		// to be uint256. Practically much less so feasible.
		pc   = uint64(0) // program counter
		cost mdgas.MdGasCost
		// copies used by tracer
		pcCopy  uint64 // the pc of a failed op, for traceFailedOp
		oldGas  mdgas.MdGas
		callGas mdgas.MdGasCost
		logged  bool   // the opcode hook already logged this op
		res     []byte // result of the opcode execution function
		tracer  = evm.config.Tracer
	)

	// The Interpreter main run loop (contextual). This loop runs until either an
	// explicit STOP, RETURN or SELFDESTRUCT is executed, an error occurred during
	// the execution of one of the operations or until the done flag is set by the
	// parent context.

	jt := evm.jt
frames:
	for {
		if anyTrace && debug {
			callContext.callee.off = tracer.HasOpcodeHook() || tracer.HasGasChangeHook()
		}
		// Hoist to locals so the compiler sees them as loop-invariant.
		contract := &callContext.Contract
		stack := callContext.Stack.view()
		// Checked once here, so Go drops the nil checks on stack.data inside the loop.
		if stack.data == nil {
			panic("frame without an operand stack")
		}
		// The fast path keeps gas in a register. It is stored back before the generic
		// path and after the loop, and reloaded after each generic op.
		gasLeft := callContext.gas

	run:
		for {
			// Past the end of the code is STOP. Exiting here, out of line, spares
			// every op a taken jump in GetOp.
			if fastPath && pc >= uint64(len(contract.Code)) {
				res, err = nil, errStopToken
				break run
			}
			op = contract.GetOp(pc)
			// The hottest constant-gas opcodes run inline, without the jump table and
			// its indirect call. A failed check falls through to the generic path,
			// which reports the error.
			if fastPath {
				// execution/vm/vmgen inserts the fastOps switch here.
				callContext.gas = gasLeft
			}
			callContext.cacheGen++
			callContext.savedPC = pc
			if anyTrace && debug {
				// Capture pre-execution values for tracing.
				logged = false
				pcCopy = pc
				oldGas = callContext.Gas()
				callContext.refund = evm.intraBlockState.GetRefund()
			}
			// Get the operation from the jump table and validate the stack to ensure there are
			// enough stack items available to perform the operation.
			operation := &jt[op]
			cost = mdgas.MdGasCost{Execution: operation.constantGas} // For tracing
			// Valid iff numPop <= sLen <= maxStack, as one unsigned range check:
			// a stack shallower than numPop wraps negative and fails the compare.
			if sLen := stack.len(); uint(sLen-operation.numPop) > uint(operation.maxStack-operation.numPop) {
				res, err = nil, stackBoundsErr(sLen, operation)
				goto failed
			}
			// for tracing: this gas consumption event is emitted below in the debug section.
			if callContext.gas < cost.Execution {
				res, err = nil, ErrOutOfGas
				goto failed
			} else {
				callContext.gas -= cost.Execution
			}

			// All ops with a dynamic memory usage also has a dynamic gas cost.
			var memorySize uint64
			if operation.dynamicGas != nil {
				// calculate the new memory size and expand the memory to fit
				// the operation
				// Memory check needs to be done prior to evaluating the dynamic gas portion,
				// to detect calculation overflows
				if operation.memorySize != nil {
					memSize, overflow := operation.memorySize(callContext)
					if overflow {
						res, err = nil, ErrGasUintOverflow
						goto failed
					}
					// memory is expanded in words of 32 bytes. Gas
					// is also calculated in words.
					if memorySize, overflow = math.SafeMul(ToWordSize(memSize), 32); overflow {
						res, err = nil, ErrGasUintOverflow
						goto failed
					}
				}
				// Reset callGasTemp so we can detect if dynamicGas sets it (CALL variants)
				evm.callGasTemp = 0
				// Consume the gas and return an error if not enough gas is available.
				// cost is explicitly set so that the capture state defer method can get the proper cost
				var dynamicCost mdgas.MdGasCost
				dynamicCost, err = operation.dynamicGas(evm, callContext, callContext.Gas(), memorySize)
				if err != nil {
					// Proof target checks run before the call's gas is calculated.
					if !errors.Is(err, ErrOutOfGas) && !errors.Is(err, ErrProofStaticCallTarget) {
						err = fmt.Errorf("%w: %w", ErrOutOfGas, err)
					}
					res = nil
					goto failed
				}
				if anyTrace {
					cost = cost.Plus(dynamicCost)
					callGas = cost
					callGas.Execution -= evm.CallGasTemp()
					if dbg.TraceDynamicGas && dynamicCost != (mdgas.MdGasCost{}) {
						gasCost := traceGas(op, callGas, cost)
						fmt.Printf("%d (%d.%d) Dynamic Gas: %d %d (%s)\n", evm.intraBlockState.BlockNumber(), evm.intraBlockState.TxIndex(), evm.intraBlockState.Incarnation(), gasCost.Execution, gasCost.State, op)
					}
				}
				if callContext.gas < dynamicCost.Execution {
					res, err = nil, ErrOutOfGas
					goto failed
				}
				callContext.gas -= dynamicCost.Execution
				if dynamicCost.State != 0 && !applyStateGas(callContext, dynamicCost.State) {
					res, err = nil, ErrOutOfGas
					goto failed
				}
			}

			// Do gas tracing before memory expansion
			if anyTrace && debug {
				if tracer.HasGasChangeHook() {
					tracer.EmitGasChange(oldGas, callContext.Gas(), tracing.GasChangeCallOpCode)
				}
				if tracer.HasOpcodeHook() && tracer.WantsOpcode(byte(op)) {
					tracer.EmitOpcode(pc, byte(op), oldGas, cost, callContext, evm.returnData, evm.depth, VMErrorFromErr(err))
					logged = true
				}
			}

			if memorySize > 0 {
				callContext.Memory.Resize(memorySize)
			}

			// TODO - move this to a trace & set in the worker

			if anyTrace && trace {
				var opstr string
				if operation.string != nil {
					opstr = operation.string(pc, callContext)
				} else {
					opstr = op.String()
				}

				gasCost := traceGas(op, callGas, cost)
				fmt.Printf("%d (%d.%d) %5d %5d %5d %s\n", evm.intraBlockState.BlockNumber(), evm.intraBlockState.TxIndex(), evm.intraBlockState.Incarnation(), pc, gasCost.Execution, gasCost.State, opstr)
			}

			// execute the operation
			pc, res, err = operation.execute(callContext.savedPC, evm, callContext)
			gasLeft = callContext.gas
			if err != nil {
				break run
			}
			pc++
		}
		// The generic path keeps callContext.gas current and jumps past this store when it fails.
		callContext.gas = gasLeft
	failed:
		if anyTrace && debug && err != nil && err != errStopToken && err != errEnterFrame { //nolint:errorlint // never wrapped
			evm.traceFailedOp(tracer, logged, pcCopy, op, oldGas, cost, callContext, err)
		}
		// Tested on callContext, not against base: a local live across the loop costs the fast path a register.
		if err == errEnterFrame { //nolint:errorlint // sentinel from the call opcodes
			callContext, pc, err = evm.topContext(), 0, nil
			callContext.nested = true
			continue frames
		}
		if callContext.nested {
			callContext, pc = evm.returnToCaller(callContext, res, err)
			err = nil
			continue frames
		}
		break
	}
	return evm.endRoot(callContext, res, err)
}

var errEnterFrame = &loopSignal{"enter call frame"}

func (evm *EVM) topContext() *CallContext {
	return evm.callStack.frames[len(evm.callStack.frames)-1].child
}

func (evm *EVM) returnToCaller(ctx *CallContext, ret []byte, err error) (*CallContext, uint64) {
	f, ret, gasRemaining, gasUsed, err := evm.endFrame(ctx, ret, err)
	evm.traceFrameExit(&f, gasRemaining, gasUsed, ret, err)
	parent := evm.topContext()
	if f.typ == CREATE || f.typ == CREATE2 {
		parent.createReturned(evm, ret, f.addr, gasRemaining, gasUsed, err, true, f.chargeNewAccount)
	} else {
		parent.callReturned(evm, f.typ, f.retOffset, f.retSize, ret, gasRemaining, gasUsed.StateSpill, err)
	}
	return parent, parent.savedPC + 1
}

// endRoot ends the frame runFrames started, after its code stopped with ret and err.
func (evm *EVM) endRoot(ctx *CallContext, ret []byte, err error) ([]byte, mdgas.MdGas, mdgas.MdGasUsage, error) {
	root := len(evm.callStack.frames) == 1
	f, ret, gasRemaining, gasUsed, err := evm.endFrame(ctx, ret, err)
	if root {
		// ret may live in txOutput, which a call from the exit trace must not reuse.
		evm.txOutput = nil
	}
	evm.traceFrameExit(&f, gasRemaining, gasUsed, ret, err)
	return ret, gasRemaining, gasUsed, err
}

// traceFrameExit reports the end of frame f after it was popped, so the exit hook runs with the
// caller's depth and read-only flag.
func (evm *EVM) traceFrameExit(f *callFrame, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, ret []byte, err error) {
	if f.gasTracing {
		evm.captureEnd(evm.depth, f.typ, f.caller, f.addr, gasRemaining, gasUsed, ret, err)
	}
}

// endFrame pops the top frame, whose code in ctx stopped with ret and err, and ends its call or
// create: the code deposit and the revert. These run after the pop, so their hooks see the
// caller's depth and read-only flag.
func (evm *EVM) endFrame(ctx *CallContext, ret []byte, err error) (callFrame, []byte, mdgas.MdGas, mdgas.MdGasUsage, error) {
	if err == errStopToken { //nolint:errorlint // never wrapped
		err = nil
	}
	if err != nil && evm.config.OnInitCodeOverrideError != nil {
		evm.reportCreateError(ctx, err)
	}
	f := evm.callStack.frames[len(evm.callStack.frames)-1]
	gasRemaining := ctx.Gas()
	gasUsed := mdgas.MdGasUsage{StateSpill: ctx.stateGasSpill, State: int64(f.gas.State) - int64(gasRemaining.State) + int64(ctx.stateGasSpill)}
	evm.popFrame(ctx)
	if f.typ == STOP {
		return f, ret, gasRemaining, gasUsed, err
	}
	ended := false
	defer func() {
		// A hook panicked: the frame is off the stack, so report its exit here, as the deferred end
		// of a recursive call does.
		if !ended {
			evm.intraBlockState.PopSnapshot(f.snapshot)
			gasUsed.Execution = deriveFrameExecutionGasUsed(f.gas.Total(), gasRemaining.Total(), gasUsed.State)
			evm.traceFrameExit(&f, gasRemaining, gasUsed, ret, err)
		}
	}()
	if f.typ == CREATE || f.typ == CREATE2 {
		ret, gasRemaining, gasUsed, err = evm.depositCode(f.addr, evm.depth, f.snapshot, f.gas.State, ret, gasRemaining, gasUsed, err)
	} else {
		if err == nil && evm.depth == 0 && f.typ == CALL {
			err = evm.commitPendingDelegations()
		}
		if err != nil || evm.config.RestoreState {
			evm.handleFrameRevert(&gasRemaining, &gasUsed, err, f.snapshot, f.gas.State)
		}
	}
	evm.intraBlockState.PopSnapshot(f.snapshot)
	gasUsed.Execution = deriveFrameExecutionGasUsed(f.gas.Total(), gasRemaining.Total(), gasUsed.State)
	ended = true
	return f, ret, gasRemaining, gasUsed, err
}

// popFrame removes the top frame and releases ctx, its code's context.
func (evm *EVM) popFrame(ctx *CallContext) {
	n := len(evm.callStack.frames) - 1
	restoreReadonly := evm.callStack.frames[n].restoreReadonly
	evm.callStack.frames[n] = callFrame{}
	evm.callStack.frames = evm.callStack.frames[:n]
	evm.putCallContext(ctx)
	if restoreReadonly {
		evm.readOnly = false
	}
	evm.depth--
}

// unwindCallFrames releases the frames a loop left open when it panicked, pops their snapshots and
// reports their exits, as the deferred end of a recursive call does. A frame leaves the stack before
// its revert and its snapshot pop, so each snapshot here is still open.
func (evm *EVM) unwindCallFrames(base int) {
	// A panicking exit hook replaces the panic, as a panicking deferred call does, and the
	// remaining frames are still released.
	var hookPanic any
	for n := len(evm.callStack.frames) - 1; n >= base; n-- {
		f := evm.callStack.frames[n]
		if f.typ != STOP {
			evm.intraBlockState.PopSnapshot(f.snapshot)
		}
		evm.popFrame(f.child)
		func() {
			defer func() {
				if r := recover(); r != nil {
					hookPanic = r
				}
			}()
			evm.traceFrameExit(&f, f.gas, mdgas.MdGasUsage{}, nil, nil)
		}()
	}
	if hookPanic != nil {
		panic(hookPanic)
	}
}

// traceFailedOp reports the op that ended a frame with err: to the opcode hook if it wants the op and
// did not log it yet, else to the fault hook.
func (evm *EVM) traceFailedOp(tracer *tracing.Hooks, logged bool, pc uint64, op OpCode, oldGas mdgas.MdGas, cost mdgas.MdGasCost, ctx *CallContext, err error) {
	switch {
	case !logged && tracer.HasOpcodeHook() && tracer.WantsOpcode(byte(op)):
		tracer.EmitOpcode(pc, byte(op), oldGas, cost, ctx, evm.returnData, evm.depth, VMErrorFromErr(err))
	case tracer.HasOpcodeHook() && tracer.HasFaultHook():
		tracer.EmitFault(pc, byte(op), oldGas, cost, ctx, evm.depth, VMErrorFromErr(err))
	}
}
