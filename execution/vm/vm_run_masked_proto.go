package vm

import (
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
)

// runMasked is run that calls a masked opcode hook on the generic path (prototype).
func (evm *EVM) runMasked(contract *Contract, gas mdgas.MdGas, input []byte, readOnly, debug, trace bool) (ret []byte, gasRemaining mdgas.MdGas, gasUsed mdgas.MdGasUsage, err error) {
	// Reset the previous call's return data. It's unimportant to preserve the old buffer
	// as every returning call will return new data anyway.
	evm.returnData = nil

	var (
		op          OpCode // current opcode
		callContext = evm.getCallContext(contract, input, gas)
		// For optimisation reason we're using uint64 as the program counter.
		// It's theoretically possible to go above 2^64. The YP defines the PC
		// to be uint256. Practically much less so feasible.
		pc   = uint64(0) // program counter
		cost mdgas.MdGasCost
		res  []byte // result of the opcode execution function
	)
	_, callContext.slots.on = evm.intraBlockState.ReadStamp()
	callContext.slots.misses = 0
	callContext.callee.off = true
	tracer := evm.config.Tracer

	// Make sure the readOnly is only set if we aren't in readOnly yet.
	// This makes also sure that the readOnly flag isn't removed for child calls.
	restoreReadonly := readOnly && !evm.readOnly
	if restoreReadonly {
		evm.readOnly = true
	}
	// Increment the call depth which is restricted to 1024
	evm.depth++
	defer func() {
		if err != nil && evm.config.OnInitCodeOverrideError != nil {
			evm.reportCreateError(callContext, err)
		}
		// EIP-8037: snapshot the spilled portion and derive the frame's net
		// state-gas usage from the reservoir delta before callContext.put()
		// clears them. A state charge lowers stateGas (or raises stateGasSpill
		// on spill) and a refill reverses it, so the net used (signed) is
		// (initialReservoir - stateGas) + stateGasSpill. gasUsed.Execution is
		// derived uniformly by evm.call/evm.create's defer from the final
		// gasRemaining (covers precompile/no-code paths and the revert burn).
		gasUsed.StateSpill = callContext.stateGasSpill
		gasUsed.State = int64(gas.State) - int64(callContext.Gas().State) + int64(callContext.stateGasSpill)
		evm.putCallContext(callContext)
		if restoreReadonly {
			evm.readOnly = false
		}
		evm.depth--
	}()

	// The Interpreter main run loop (contextual). This loop runs until either an
	// explicit STOP, RETURN or SELFDESTRUCT is executed, an error occurred during
	// the execution of one of the operations or until the done flag is set by the
	// parent context.

	// Hoist to locals so the compiler sees them as loop-invariant.
	stack := &callContext.Stack
	jt := evm.jt
	// The fast path keeps gas in a register. It is stored back before the generic
	// path and after the loop, and reloaded after each generic op.
	gasLeft := callContext.gas

run:
	for {
		// Past the end of the code is STOP. Exiting here, out of line, spares
		// every op a taken jump in GetOp.
		if !false && pc >= uint64(len(contract.Code)) {
			res, err = nil, errStopToken
			break run
		}
		op = contract.GetOp(pc)
		// The hottest constant-gas opcodes run inline, without the jump table and
		// its indirect call. A failed check falls through to the generic path,
		// which reports the error.
		if !false {
			sLen := stack.len()
			switch op {
			case PUSH1:
				if sLen < stackLimit && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					codeLen := uint64(len(callContext.Contract.Code))
					pc++
					if pc < codeLen {
						callContext.Stack.pushRef().SetUint64(uint64(callContext.Contract.Code[pc]))
					} else {
						callContext.Stack.pushRef().Clear()
					}
					pc++
					continue run
				}
			case PUSH2:
				if sLen < stackLimit && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					codeLen := uint64(len(callContext.Contract.Code))
					integer := callContext.Stack.pushRef()
					switch {
					case pc+2 < codeLen:
						integer.SetBytes2(callContext.Contract.Code[pc+1 : pc+3])
					case pc+1 < codeLen:
						integer.SetUint64(uint64(callContext.Contract.Code[pc+1]) << 8)
					default:
						integer.Clear()
					}
					pc += 2
					pc++
					continue run
				}
			case ADD:
				if sLen >= 2 && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					x, y := callContext.Stack.pop1Peek1()
					y.Add(x, y)
					pc++
					continue run
				}
			case POP:
				if sLen >= 1 && gasLeft >= GasQuickStep {
					gasLeft -= GasQuickStep
					callContext.Stack.drop()
					pc++
					continue run
				}
			case JUMPDEST:
				if gasLeft >= params.JumpdestGas {
					gasLeft -= params.JumpdestGas
					pc++
					continue run
				}
			case JUMP:
				if sLen >= 1 && gasLeft >= GasMidStep {
					gasLeft -= GasMidStep
					if evm.Cancelled() {
						res, err = nil, errStopToken
						break run
					}
					pos := callContext.Stack.pop()
					valid := callContext.Contract.analysedJumpdest(pos)
					if !valid {
						callContext.gas, callContext.savedPC = gasLeft, pc
						valid = callContext.Contract.validJumpdest(pos)
						gasLeft, pc = callContext.gas, callContext.savedPC
					}
					if !valid {
						res, err = nil, ErrInvalidJump
						break run
					}

					pc = pos.Uint64() - 1
					skip := min(gasLeft, params.JumpdestGas) / params.JumpdestGas
					gasLeft -= skip * params.JumpdestGas
					pc += skip + 1
					continue run
				}
			case JUMPI:
				if sLen >= 2 && gasLeft >= GasSlowStep {
					gasLeft -= GasSlowStep
					if evm.Cancelled() {
						res, err = nil, errStopToken
						break run
					}
					pos, cond := callContext.Stack.pop2()
					if cond.IsZero() {
						pc++
						continue run
					}
					valid := callContext.Contract.analysedJumpdest(pos)
					if !valid {
						callContext.gas, callContext.savedPC = gasLeft, pc
						valid = callContext.Contract.validJumpdest(pos)
						gasLeft, pc = callContext.gas, callContext.savedPC
					}
					if !valid {
						res, err = nil, ErrInvalidJump
						break run
					}
					pc = pos.Uint64() - 1
					skip := min(gasLeft, params.JumpdestGas) / params.JumpdestGas
					gasLeft -= skip * params.JumpdestGas
					pc += skip + 1
					continue run
				}
			case SUB:
				if sLen >= 2 && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					x, y := callContext.Stack.pop1Peek1()
					y.Sub(x, y)
					pc++
					continue run
				}
			case MUL:
				if sLen >= 2 && gasLeft >= GasFastStep {
					gasLeft -= GasFastStep
					x, y := callContext.Stack.pop1Peek1()
					callContext.gas, callContext.savedPC = gasLeft, pc
					y.Mul(x, y)
					gasLeft, pc = callContext.gas, callContext.savedPC
					pc++
					continue run
				}
			case DIV:
				if sLen >= 2 && gasLeft >= GasFastStep {
					gasLeft -= GasFastStep
					x, y := callContext.Stack.pop1Peek1()
					if y[0]&(y[0]-1) == 0 {
						if n, ok := log2Exact(y); ok {
							callContext.gas, callContext.savedPC = gasLeft, pc
							y.Rsh(x, n)
							gasLeft, pc = callContext.gas, callContext.savedPC
							pc++
							continue run
						}
					}
					callContext.gas, callContext.savedPC = gasLeft, pc
					y.Div(x, y)
					gasLeft, pc = callContext.gas, callContext.savedPC
					pc++
					continue run
				}
			case LT:
				if sLen >= 2 && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					x, y := callContext.Stack.pop1Peek1()
					if x.Lt(y) {
						y.SetOne()
					} else {
						y.Clear()
					}
					pc++
					continue run
				}
			case GT:
				if sLen >= 2 && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					x, y := callContext.Stack.pop1Peek1()
					if x.Gt(y) {
						y.SetOne()
					} else {
						y.Clear()
					}
					pc++
					continue run
				}
			case EQ:
				if sLen >= 2 && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					x, y := callContext.Stack.pop1Peek1()
					if x.Eq(y) {
						y.SetOne()
					} else {
						y.Clear()
					}
					pc++
					continue run
				}
			case AND:
				if sLen >= 2 && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					x, y := callContext.Stack.pop1Peek1()
					y.And(x, y)
					pc++
					continue run
				}
			case ISZERO:
				if sLen >= 1 && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					x := callContext.Stack.peek()
					if x.IsZero() {
						x.SetOne()
					} else {
						x.Clear()
					}
					pc++
					continue run
				}
			case CALLVALUE:
				if sLen < stackLimit && gasLeft >= GasQuickStep {
					gasLeft -= GasQuickStep
					callContext.Stack.push(callContext.Contract.value)
					pc++
					continue run
				}
			case MLOAD:
				if sLen >= 1 && callContext.Memory.allocated32(stack.peek()) && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					v := callContext.Stack.peek()
					offset := v.Uint64()
					v.SetBytes32(callContext.Memory.GetPtr(offset, 32))
					pc++
					continue run
				}
				if sLen >= 1 && gasLeft >= GasFastestStep {
					callContext.gas, callContext.savedPC = gasLeft, pc
					grown := callContext.Memory.expand32(stack.peek(), &callContext.gas, GasFastestStep)
					gasLeft, pc = callContext.gas, callContext.savedPC
					if grown {
						gasLeft -= GasFastestStep
						v := callContext.Stack.peek()
						offset := v.Uint64()
						v.SetBytes32(callContext.Memory.GetPtr(offset, 32))
						pc++
						continue run
					}
				}
			case MSTORE:
				if sLen >= 2 && callContext.Memory.allocated32(stack.peek()) && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					mStart, val := callContext.Stack.pop2()
					callContext.Memory.Set32(mStart.Uint64(), val)
					pc++
					continue run
				}
				if sLen >= 2 && gasLeft >= GasFastestStep {
					callContext.gas, callContext.savedPC = gasLeft, pc
					grown := callContext.Memory.expand32(stack.peek(), &callContext.gas, GasFastestStep)
					gasLeft, pc = callContext.gas, callContext.savedPC
					if grown {
						gasLeft -= GasFastestStep
						mStart, val := callContext.Stack.pop2()
						callContext.Memory.Set32(mStart.Uint64(), val)
						pc++
						continue run
					}
				}
			case PUSH0:
				if jt[PUSH0].constantGas != 0 && sLen < stackLimit && gasLeft >= GasQuickStep {
					gasLeft -= GasQuickStep
					callContext.Stack.pushRef().Clear()
					pc++
					continue run
				}
			case MCOPY:
				if sLen >= 3 && jt[MCOPY].memorySize != nil && callContext.Memory.allocatedCopy(stack.peek(), stack.back(1), stack.back(2)) && gasLeft >= GasFastestStep+params.CopyGas*ToWordSize(stack.back(2).Uint64()) {
					gasLeft -= GasFastestStep + params.CopyGas*ToWordSize(stack.back(2).Uint64())
					dst, src, length := callContext.Stack.pop3()
					callContext.gas, callContext.savedPC = gasLeft, pc
					callContext.Memory.Copy(dst.Uint64(), src.Uint64(), length.Uint64())
					gasLeft, pc = callContext.gas, callContext.savedPC
					pc++
					continue run
				}
			case PUSH3, PUSH4, PUSH5, PUSH6, PUSH7, PUSH8, PUSH9, PUSH10, PUSH11, PUSH12, PUSH13, PUSH14, PUSH15, PUSH16, PUSH17, PUSH18, PUSH19, PUSH20, PUSH21, PUSH22, PUSH23, PUSH24, PUSH25, PUSH26, PUSH27, PUSH28, PUSH29, PUSH30, PUSH31, PUSH32:
				if sLen < stackLimit && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					code := callContext.Contract.Code
					if end := pc + 1 + uint64(op-PUSH0); end <= uint64(len(code)) {
						if end < 32 {
							callContext.gas, callContext.savedPC = gasLeft, pc
							callContext.Stack.pushRef().SetBytes(code[pc+1 : end])
							gasLeft, pc = callContext.gas, callContext.savedPC
							pc = pc + uint64(op-PUSH0)
							pc++
							continue run
						}
						setBytes32Masked(callContext.Stack.pushRef(), (*[32]byte)(code[end-32:end]), &pushMasks[uint64(op-PUSH0)])
						pc = pc + uint64(op-PUSH0)
						pc++
						continue run
					}
					codeLen := len(callContext.Contract.Code)

					startMin := min(int(pc+1), codeLen)
					endMin := min(startMin+int(op-PUSH0), codeLen)

					integer := callContext.Stack.pushRef()
					callContext.gas, callContext.savedPC = gasLeft, pc
					integer.SetBytes(callContext.Contract.Code[startMin:endMin])
					gasLeft, pc = callContext.gas, callContext.savedPC

					if missing := int(op-PUSH0) - (endMin - startMin); missing > 0 {
						callContext.gas, callContext.savedPC = gasLeft, pc
						integer.ILsh(uint(8 * missing))
						gasLeft, pc = callContext.gas, callContext.savedPC
					}

					pc += uint64(op - PUSH0)
					pc++
					continue run
				}
			case DUP1:
				if sLen >= 1 && sLen < stackLimit && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					callContext.Stack.dup(0)
					pc++
					continue run
				}
			case DUP2:
				if sLen >= 2 && sLen < stackLimit && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					callContext.Stack.dup(1)
					pc++
					continue run
				}
			case DUP3:
				if sLen >= 3 && sLen < stackLimit && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					callContext.Stack.dup(2)
					pc++
					continue run
				}
			case DUP4:
				if sLen >= 4 && sLen < stackLimit && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					callContext.Stack.dup(3)
					pc++
					continue run
				}
			case DUP5:
				if sLen >= 5 && sLen < stackLimit && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					callContext.Stack.dup(4)
					pc++
					continue run
				}
			case DUP6:
				if sLen >= 6 && sLen < stackLimit && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					callContext.Stack.dup(5)
					pc++
					continue run
				}
			case DUP7:
				if sLen >= 7 && sLen < stackLimit && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					callContext.Stack.dup(6)
					pc++
					continue run
				}
			case DUP8:
				if sLen >= 8 && sLen < stackLimit && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					callContext.Stack.dup(7)
					pc++
					continue run
				}
			case SWAP1, SWAP2, SWAP3, SWAP4, SWAP5, SWAP6, SWAP7, SWAP8, SWAP9, SWAP10, SWAP11, SWAP12, SWAP13, SWAP14, SWAP15, SWAP16:
				if sLen >= int(op-SWAP1)+2 && gasLeft >= GasFastestStep {
					gasLeft -= GasFastestStep
					callContext.Stack.swap(int(op-SWAP1) + 1)
					pc++
					continue run
				}
			}
			if isColdOp[op] {
				switch op {
				case SIGNEXTEND:
					if sLen >= 2 && gasLeft >= GasFastStep {
						gasLeft -= GasFastStep
						back, num := callContext.Stack.pop1Peek1()
						callContext.gas, callContext.savedPC = gasLeft, pc
						num.ExtendSign(num, back)
						gasLeft, pc = callContext.gas, callContext.savedPC
						pc++
						continue run
					}
				case SLT:
					if sLen >= 2 && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						x, y := callContext.Stack.pop1Peek1()
						callContext.gas, callContext.savedPC = gasLeft, pc
						if x.Slt(y) {
							y.SetOne()
						} else {
							y.Clear()
						}
						gasLeft, pc = callContext.gas, callContext.savedPC
						pc++
						continue run
					}
				case SGT:
					if sLen >= 2 && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						x, y := callContext.Stack.pop1Peek1()
						callContext.gas, callContext.savedPC = gasLeft, pc
						if x.Sgt(y) {
							y.SetOne()
						} else {
							y.Clear()
						}
						gasLeft, pc = callContext.gas, callContext.savedPC
						pc++
						continue run
					}
				case OR:
					if sLen >= 2 && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						x, y := callContext.Stack.pop1Peek1()
						y.Or(x, y)
						pc++
						continue run
					}
				case XOR:
					if sLen >= 2 && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						x, y := callContext.Stack.pop1Peek1()
						y.Xor(x, y)
						pc++
						continue run
					}
				case NOT:
					if sLen >= 1 && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						x := callContext.Stack.peek()
						x.Not(x)
						pc++
						continue run
					}
				case BYTE:
					if sLen >= 2 && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						th, val := callContext.Stack.pop1Peek1()
						callContext.gas, callContext.savedPC = gasLeft, pc
						val.Byte(th)
						gasLeft, pc = callContext.gas, callContext.savedPC
						pc++
						continue run
					}
				case SHL:
					if jt[SHL].constantGas != 0 && sLen >= 2 && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						shift, value := callContext.Stack.pop1Peek1()
						if shift.LtUint64(256) {
							callContext.gas, callContext.savedPC = gasLeft, pc
							value.Lsh(value, uint(shift.Uint64()))
							gasLeft, pc = callContext.gas, callContext.savedPC
						} else {
							value.Clear()
						}
						pc++
						continue run
					}
				case SHR:
					if jt[SHR].constantGas != 0 && sLen >= 2 && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						shift, value := callContext.Stack.pop1Peek1()
						if shift.LtUint64(256) {
							callContext.gas, callContext.savedPC = gasLeft, pc
							value.Rsh(value, uint(shift.Uint64()))
							gasLeft, pc = callContext.gas, callContext.savedPC
						} else {
							value.Clear()
						}
						pc++
						continue run
					}
				case SAR:
					if jt[SAR].constantGas != 0 && sLen >= 2 && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						shift, value := callContext.Stack.pop1Peek1()
						if shift.GtUint64(255) {
							if value.Sign() >= 0 {
								value.Clear()
							} else {

								value.SetAllOne()
							}
							pc++
							continue run
						}
						n := uint(shift.Uint64())
						callContext.gas, callContext.savedPC = gasLeft, pc
						value.SRsh(value, n)
						gasLeft, pc = callContext.gas, callContext.savedPC
						pc++
						continue run
					}
				case ADDRESS:
					if sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						callContext.gas, callContext.savedPC = gasLeft, pc
						callContext.Stack.pushRef().Set(callContext.addressWord(addressWordSelf, callContext.Contract.Address()))
						gasLeft, pc = callContext.gas, callContext.savedPC
						pc++
						continue run
					}
				case ORIGIN:
					if sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						callContext.gas, callContext.savedPC = gasLeft, pc
						callContext.Stack.pushRef().Set(callContext.addressWord(addressWordOrigin, evm.Origin))
						gasLeft, pc = callContext.gas, callContext.savedPC
						pc++
						continue run
					}
				case CALLER:
					if sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						callContext.gas, callContext.savedPC = gasLeft, pc
						callContext.Stack.pushRef().Set(callContext.addressWord(addressWordCaller, callContext.Contract.Caller()))
						gasLeft, pc = callContext.gas, callContext.savedPC
						pc++
						continue run
					}
				case CALLDATASIZE:
					if sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						callContext.Stack.pushRef().SetUint64(uint64(len(callContext.input)))
						pc++
						continue run
					}
				case CALLDATALOAD:
					if sLen >= 1 && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						x := callContext.Stack.peek()
						offset, overflow := x.Uint64WithOverflow()
						if overflow {
							x.Clear()
							pc++
							continue run
						}

						if end := offset + 32; end >= offset && end <= uint64(len(callContext.input)) {
							x.SetBytes32(callContext.input[offset:end])
							pc++
							continue run
						}

						if offset >= uint64(len(callContext.input)) {
							x.Clear()
							pc++
							continue run
						}
						callContext.gas, callContext.savedPC = gasLeft, pc
						x.SetBytes(getData(callContext.input, offset, 32))
						gasLeft, pc = callContext.gas, callContext.savedPC
						pc++
						continue run
					}
				case CODESIZE:
					if sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						callContext.Stack.pushRef().SetUint64(uint64(len(callContext.Contract.Code)))
						pc++
						continue run
					}
				case GASPRICE:
					if sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						callContext.Stack.push(evm.GasPrice)
						pc++
						continue run
					}
				case RETURNDATASIZE:
					if jt[RETURNDATASIZE].constantGas != 0 && sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						callContext.Stack.pushRef().SetUint64(uint64(len(evm.returnData)))
						pc++
						continue run
					}
				case COINBASE:
					if sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						callContext.gas, callContext.savedPC = gasLeft, pc
						callContext.Stack.pushRef().Set(callContext.addressWord(addressWordCoinbase, evm.Context.Coinbase))
						gasLeft, pc = callContext.gas, callContext.savedPC
						pc++
						continue run
					}
				case TIMESTAMP:
					if sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						callContext.Stack.pushRef().SetUint64(evm.Context.Time)
						pc++
						continue run
					}
				case NUMBER:
					if sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						callContext.Stack.pushRef().SetUint64(evm.Context.BlockNumber)
						pc++
						continue run
					}
				case DIFFICULTY:
					if sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						if evm.Context.PrevRanDao != nil {

							callContext.Stack.pushRef().SetBytes32(evm.Context.PrevRanDao[:])
						} else {
							*callContext.Stack.pushRef() = evm.Context.Difficulty
						}
						pc++
						continue run
					}
				case GASLIMIT:
					if sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						if evm.Context.MaxGasLimit {
							callContext.Stack.pushRef().SetAllOne()
						} else {
							callContext.Stack.pushRef().SetUint64(evm.Context.GasLimit)
						}
						pc++
						continue run
					}
				case CHAINID:
					if jt[CHAINID].constantGas != 0 && sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						chainId := evm.ChainRules().ChainID
						callContext.Stack.pushRef().Set(chainId)
						pc++
						continue run
					}
				case BASEFEE:
					if jt[BASEFEE].constantGas != 0 && sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						baseFee := evm.Context.BaseFee
						callContext.Stack.push(baseFee)
						pc++
						continue run
					}
				case BLOBBASEFEE:
					if jt[BLOBBASEFEE].constantGas != 0 && sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						blobBaseFee := evm.Context.BlobBaseFee
						callContext.Stack.push(blobBaseFee)
						pc++
						continue run
					}
				case PC:
					if sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						callContext.Stack.pushRef().SetUint64(pc)
						pc++
						continue run
					}
				case MSIZE:
					if sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						callContext.Stack.pushRef().SetUint64(uint64(callContext.Memory.Len()))
						pc++
						continue run
					}
				case MSTORE8:
					if sLen >= 2 && stack.peek().LtUint64(uint64(len(callContext.Memory.store))) && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						off, val := callContext.Stack.pop2Uint64()
						callContext.Memory.store[off] = byte(val)
						pc++
						continue run
					}
				case GAS:
					if sLen < stackLimit && gasLeft >= GasQuickStep {
						gasLeft -= GasQuickStep
						callContext.Stack.pushRef().SetUint64(gasLeft)
						pc++
						continue run
					}
				case CALLDATACOPY:
					if sLen >= 3 && callContext.Memory.allocatedCopy(stack.peek(), stack.peek(), stack.back(2)) && gasLeft >= GasFastestStep+params.CopyGas*ToWordSize(stack.back(2).Uint64()) {
						gasLeft -= GasFastestStep + params.CopyGas*ToWordSize(stack.back(2).Uint64())
						memOffset, dataOffset, length := callContext.Stack.pop3()
						dataOffset64, overflow := dataOffset.Uint64WithOverflow()
						if overflow {
							dataOffset64 = math.MaxUint64
						}

						memOffset64 := memOffset.Uint64()
						length64 := length.Uint64()
						callContext.gas, callContext.savedPC = gasLeft, pc
						callContext.Memory.SetFromData(memOffset64, length64, dataOffset64, callContext.input)
						gasLeft, pc = callContext.gas, callContext.savedPC
						pc++
						continue run
					}
				case CODECOPY:
					if sLen >= 3 && callContext.Memory.allocatedCopy(stack.peek(), stack.peek(), stack.back(2)) && gasLeft >= GasFastestStep+params.CopyGas*ToWordSize(stack.back(2).Uint64()) {
						gasLeft -= GasFastestStep + params.CopyGas*ToWordSize(stack.back(2).Uint64())
						memOffset, codeOffset, length := callContext.Stack.pop3()
						uint64CodeOffset, overflow := codeOffset.Uint64WithOverflow()
						if overflow {
							uint64CodeOffset = math.MaxUint64
						}
						callContext.gas, callContext.savedPC = gasLeft, pc
						callContext.Memory.SetFromData(memOffset.Uint64(), length.Uint64(), uint64CodeOffset, callContext.Contract.Code)
						gasLeft, pc = callContext.gas, callContext.savedPC
						pc++
						continue run
					}
				case RETURNDATACOPY:
					if sLen >= 3 && jt[RETURNDATACOPY].memorySize != nil && callContext.Memory.allocatedCopy(stack.peek(), stack.peek(), stack.back(2)) && gasLeft >= GasFastestStep+params.CopyGas*ToWordSize(stack.back(2).Uint64()) {
						gasLeft -= GasFastestStep + params.CopyGas*ToWordSize(stack.back(2).Uint64())
						memOffset, dataOffset, length := callContext.Stack.pop3()

						offset64, overflow := dataOffset.Uint64WithOverflow()
						if overflow {
							res, err = nil, ErrReturnDataOutOfBounds
							break run
						}

						end := dataOffset
						_, overflow = end.AddOverflow(end, length)
						if overflow {
							res, err = nil, ErrReturnDataOutOfBounds
							break run
						}

						end64, overflow := end.Uint64WithOverflow()
						if overflow || uint64(len(evm.returnData)) < end64 {
							res, err = nil, ErrReturnDataOutOfBounds
							break run
						}
						callContext.gas, callContext.savedPC = gasLeft, pc
						callContext.Memory.Set(memOffset.Uint64(), length.Uint64(), evm.returnData[offset64:end64])
						gasLeft, pc = callContext.gas, callContext.savedPC
						pc++
						continue run
					}
				case BLOBHASH:
					if jt[BLOBHASH].constantGas != 0 && sLen >= 1 && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						idx := callContext.Stack.peek()
						if idx.LtUint64(uint64(len(evm.BlobHashes))) {
							hash := evm.BlobHashes[idx.Uint64()]
							idx.SetBytes32(hash[:])
						} else {
							idx.Clear()
						}
						pc++
						continue run
					}
				case CLZ:
					if jt[CLZ].constantGas != 0 && sLen >= 1 && gasLeft >= GasFastStep {
						gasLeft -= GasFastStep
						x := callContext.Stack.peek()

						x.SetUint64(256 - uint64(x.BitLen()))
						pc++
						continue run
					}
				case DUPN:
					if jt[DUPN].constantGas != 0 && sLen < stackLimit && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						code := callContext.Contract.Code
						pc++
						x := byte(0)
						if pc < uint64(len(code)) {
							x = code[pc]
						}

						if x > 90 && x < 128 {
							operand := x
							res, err = nil, &ErrInvalidOpCode{opcode: DUPN, operand: &operand}
							break run
						}
						n := decodeSingle(x)

						if callContext.Stack.len() < n {
							res, err = nil, &ErrStackUnderflow{stackLen: callContext.Stack.len(), required: n}
							break run
						}

						callContext.Stack.dup(n - 1)
						pc++
						continue run
					}
				case SWAPN:
					if jt[SWAPN].constantGas != 0 && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						code := callContext.Contract.Code
						pc++
						x := byte(0)
						if pc < uint64(len(code)) {
							x = code[pc]
						}

						if x > 90 && x < 128 {
							operand := x
							res, err = nil, &ErrInvalidOpCode{opcode: SWAPN, operand: &operand}
							break run
						}
						n := decodeSingle(x)

						if callContext.Stack.len() < n+1 {
							res, err = nil, &ErrStackUnderflow{stackLen: callContext.Stack.len(), required: n + 1}
							break run
						}

						callContext.Stack.swap(n)
						pc++
						continue run
					}
				case EXCHANGE:
					if jt[EXCHANGE].constantGas != 0 && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						code := callContext.Contract.Code
						pc++
						x := byte(0)
						if pc < uint64(len(code)) {
							x = code[pc]
						}

						if x > 81 && x < 128 {
							operand := x
							res, err = nil, &ErrInvalidOpCode{opcode: EXCHANGE, operand: &operand}
							break run
						}
						n, m := decodePair(x)
						need := max(n, m) + 1

						if callContext.Stack.len() < need {
							res, err = nil, &ErrStackUnderflow{stackLen: callContext.Stack.len(), required: need}
							break run
						}

						callContext.Stack.exchange(n, m)
						pc++
						continue run
					}
				case DUP9, DUP10, DUP11, DUP12, DUP13, DUP14, DUP15, DUP16:
					if sLen >= int(op-DUP1)+1 && sLen < stackLimit && gasLeft >= GasFastestStep {
						gasLeft -= GasFastestStep
						callContext.Stack.dup(int(op - DUP1))
						pc++
						continue run
					}
				}
			}
			callContext.gas = gasLeft
		}
		callContext.cacheGen++
		callContext.savedPC = pc
		if tracer.WantsOpcode(byte(op)) {
			tracer.EmitOpcode(pc, byte(op), callContext.Gas(), mdgas.MdGasCost{}, callContext, evm.returnData, evm.depth, nil)
		}
		// Get the operation from the jump table and validate the stack to ensure there are
		// enough stack items available to perform the operation.
		operation := &jt[op]
		cost = mdgas.MdGasCost{Execution: operation.constantGas} // For tracing
		// Valid iff numPop <= sLen <= maxStack, as one unsigned range check:
		// a stack shallower than numPop wraps negative and fails the compare.
		if sLen := stack.len(); uint(sLen-operation.numPop) > uint(operation.maxStack-operation.numPop) {
			return nil, callContext.Gas(), mdgas.MdGasUsage{}, stackBoundsErr(sLen, operation)
		}
		// for tracing: this gas consumption event is emitted below in the debug section.
		if callContext.gas < cost.Execution {
			return nil, callContext.Gas(), mdgas.MdGasUsage{}, ErrOutOfGas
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
					return nil, callContext.Gas(), mdgas.MdGasUsage{}, ErrGasUintOverflow
				}
				// memory is expanded in words of 32 bytes. Gas
				// is also calculated in words.
				if memorySize, overflow = math.SafeMul(ToWordSize(memSize), 32); overflow {
					return nil, callContext.Gas(), mdgas.MdGasUsage{}, ErrGasUintOverflow
				}
			}
			// Reset callGasTemp so we can detect if dynamicGas sets it (CALL variants)
			evm.callGasTemp = 0
			// Consume the gas and return an error if not enough gas is available.
			// cost is explicitly set so that the capture state defer method can get the proper cost
			var dynamicCost mdgas.MdGasCost
			dynamicCost, err = operation.dynamicGas(evm, callContext, callContext.Gas(), memorySize)
			if err != nil {
				if !errors.Is(err, ErrOutOfGas) {
					err = fmt.Errorf("%w: %w", ErrOutOfGas, err)
				}
				return nil, callContext.Gas(), mdgas.MdGasUsage{}, err
			}
			if callContext.gas < dynamicCost.Execution {
				return nil, callContext.Gas(), mdgas.MdGasUsage{}, ErrOutOfGas
			}
			callContext.gas -= dynamicCost.Execution
			if dynamicCost.State != 0 && !applyStateGas(callContext, dynamicCost.State) {
				return nil, callContext.Gas(), mdgas.MdGasUsage{}, ErrOutOfGas
			}
		}

		if memorySize > 0 {
			callContext.Memory.Resize(memorySize)
		}

		// execute the operation
		pc, res, err = operation.execute(callContext.savedPC, evm, callContext)
		gasLeft = callContext.gas
		if err != nil {
			break run
		}
		pc++
	}
	callContext.gas = gasLeft

	if errors.Is(err, errStopToken) {
		err = nil // clear stop token error
	}

	return res, callContext.Gas(), mdgas.MdGasUsage{}, err
}
