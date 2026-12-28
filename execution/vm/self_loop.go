package vm

// selfLoopGasLeft returns gasLeft less the gas of every whole iteration of the loop from
// the JUMPDEST at dest to the JUMP at pc, if each iteration only burns gas: the loop is
// one block of constant-gas ops whose values all die in it, ended by a PUSH of dest. Such
// a loop runs until it is out of gas, so skipping whole iterations does not change the
// result: the caller runs the last partial iteration, which fails like it would anyway.
// sLen is the stack length at dest. Otherwise it returns gasLeft and marks the JUMP in
// c.notSelfLoop, so the next iteration of a loop that does more does not scan it again.
func (c *Contract) selfLoopGasLeft(jt *JumpTable, dest, pc, gasLeft uint64, sLen int) uint64 {
	if left := selfLoopGasLeft(jt, c.Code, dest, pc, gasLeft, sLen); left != gasLeft {
		return left
	}
	c.notSelfLoop = uint32(pc) + 1
	return gasLeft
}

func selfLoopGasLeft(jt *JumpTable, code []byte, dest, pc, gasLeft uint64, sLen int) uint64 {
	cost := jt[JUMPDEST].constantGas + jt[JUMP].constantGas
	height, peak := 0, 0 // stack items the iteration has pushed so far, and their maximum
	for i := dest + 1; i < pc; i++ {
		op := OpCode(code[i])
		switch {
		case op >= PUSH0 && op <= PUSH32, op >= DUP1 && op <= DUP16, op == POP, op == GAS, op == JUMPDEST:
		default:
			return gasLeft
		}
		o := &jt[op]
		if o.constantGas == 0 || o.dynamicGas != nil || height < o.numPop {
			return gasLeft
		}
		cost += o.constantGas
		height += o.numPush - o.numPop
		peak = max(peak, height)
		if op <= PUSH32 && op >= PUSH0 {
			n := uint64(op - PUSH0)
			// The last op must push dest and leave it as the only pushed item.
			if i+n+1 == pc {
				if height != 1 || sLen+peak > stackLimit || !pushedValueIs(code[i+1:pc], dest) {
					return gasLeft
				}
				return gasLeft % cost
			}
			i += n
		}
	}
	return gasLeft
}

func pushedValueIs(data []byte, v uint64) bool {
	var got uint64
	for _, b := range data {
		if got>>56 != 0 {
			return false
		}
		got = got<<8 | uint64(b)
	}
	return got == v
}
