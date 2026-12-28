package vm

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSelfLoopGasLeft(t *testing.T) {
	t.Parallel()
	loop := []byte{byte(JUMPDEST), byte(PUSH4), 1, 2, 3, 4, byte(PUSH5), 1, 2, 3, 4, 5, byte(POP), byte(POP), byte(PUSH6), 0, 0, 0, 0, 0, 0, byte(JUMP)}
	const loopGas = 1 + 3 + 3 + 2 + 2 + 3 + 8
	far := append(bytes.Repeat([]byte{byte(JUMPDEST)}, 301), byte(PUSH2), 0x01, 0x2c, byte(JUMP))
	tests := []struct {
		name   string
		code   []byte
		dest   uint64
		pc     uint64
		sLen   int
		folded bool
	}{
		{"dead pushes", loop, 0, uint64(len(loop) - 1), 0, true},
		{"push0", []byte{byte(JUMPDEST), byte(PUSH0), byte(JUMP)}, 0, 2, 0, true},
		{"grows the stack", []byte{byte(JUMPDEST), byte(PUSH1), 1, byte(PUSH1), 0, byte(JUMP)}, 0, 5, 0, false},
		{"pops an item from before", []byte{byte(JUMPDEST), byte(POP), byte(PUSH0), byte(JUMP)}, 0, 3, 1, false},
		{"pushes another destination", []byte{byte(JUMPDEST), byte(PUSH1), 7, byte(JUMP)}, 0, 3, 0, false},
		{"reads memory", []byte{byte(JUMPDEST), byte(MSIZE), byte(POP), byte(PUSH0), byte(JUMP)}, 0, 4, 0, false},
		{"no room for the pushes", loop, 0, uint64(len(loop) - 1), stackLimit - 1, false},
		{"room for the pushes", loop, 0, uint64(len(loop) - 1), stackLimit - 2, true},
		{"two-byte destination", far, 300, uint64(len(far) - 1), 0, true},
	}
	for _, tc := range tests {
		got := selfLoopGasLeft(&pragueInstructionSet, tc.code, tc.dest, tc.pc, 1000, tc.sLen)
		if !tc.folded {
			require.Equal(t, uint64(1000), got, tc.name)
			continue
		}
		require.Less(t, got, uint64(1000), tc.name)
	}
	require.Equal(t, uint64(1000%loopGas), selfLoopGasLeft(&pragueInstructionSet, loop, 0, uint64(len(loop)-1), 1000, 0))
	c := &Contract{Code: []byte{byte(JUMPDEST), byte(MSIZE), byte(POP), byte(PUSH0), byte(JUMP)}}
	require.Equal(t, uint64(1000), c.selfLoopGasLeft(&pragueInstructionSet, 0, 4, 1000, 0))
	require.Equal(t, uint32(5), c.notSelfLoop, "a loop that cannot be skipped is not scanned again")
	require.Equal(t, uint64(1000), selfLoopGasLeft(&frontierInstructionSet, []byte{byte(JUMPDEST), byte(PUSH0), byte(JUMP)}, 0, 2, 1000, 0), "PUSH0 before Shanghai")
}
