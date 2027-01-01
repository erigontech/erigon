package vm

import (
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
)

// genericStep runs op through the jump table. early reports an error found
// before execute, when callContext.gas is already current.
//
//go:noinline
func (evm *EVM) genericStep(callContext *CallContext, jt *JumpTable, op OpCode) (pc uint64, res []byte, err error, early bool) {
	operation := &jt[op]
	if sLen := callContext.Stack.len(); uint(sLen-operation.numPop) > uint(operation.maxStack-operation.numPop) {
		return 0, nil, stackBoundsErr(sLen, operation), true
	}
	if callContext.gas < operation.constantGas {
		return 0, nil, ErrOutOfGas, true
	}
	callContext.gas -= operation.constantGas
	var memorySize uint64
	if operation.dynamicGas != nil {
		if operation.memorySize != nil {
			memSize, overflow := operation.memorySize(callContext)
			if overflow {
				return 0, nil, ErrGasUintOverflow, true
			}
			if memorySize, overflow = math.SafeMul(ToWordSize(memSize), 32); overflow {
				return 0, nil, ErrGasUintOverflow, true
			}
		}
		evm.callGasTemp = 0
		var dynamicCost mdgas.MdGasCost
		dynamicCost, err = operation.dynamicGas(evm, callContext, callContext.Gas(), memorySize)
		if err != nil {
			if !errors.Is(err, ErrOutOfGas) && !errors.Is(err, ErrProofStaticCallTarget) {
				err = fmt.Errorf("%w: %w", ErrOutOfGas, err)
			}
			return 0, nil, err, true
		}
		if callContext.gas < dynamicCost.Execution {
			return 0, nil, ErrOutOfGas, true
		}
		callContext.gas -= dynamicCost.Execution
		if dynamicCost.State != 0 && !applyStateGas(callContext, dynamicCost.State) {
			return 0, nil, ErrOutOfGas, true
		}
	}
	if memorySize > 0 {
		callContext.Memory.Resize(memorySize)
	}
	pc, res, err = operation.execute(callContext.savedPC, evm, callContext)
	return pc, res, err, false
}
