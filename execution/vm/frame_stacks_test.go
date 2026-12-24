package vm

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
)

func TestFrameStacksKeepCallerItems(t *testing.T) {
	for _, tops := range [][]int{
		{0, 0, 0},
		{7, 7, 7, 7},
		{1000, 1000, 1000, 1000, 1000, 1000},
		{stackLimit, stackLimit, stackLimit},     // the callee fills the chunk exactly
		{stackLimit, stackLimit, stackLimit, 1},  // the callee needs a new chunk
		{stackLimit, stackLimit, stackLimit - 1}, // one slot short of the end
	} {
		var f frameStacks
		callers := make([]Stack, len(tops))
		for d, top := range tops {
			f.push(&callers[d])
			for i := range top {
				callers[d].push(*uint256.NewInt(uint64(d<<16 | i)))
			}
		}
		var callee Stack
		f.push(&callee)
		for range stackLimit {
			callee.push(*uint256.NewInt(0xdead))
		}
		require.False(t, f.pop())
		require.Nil(t, callee.data)
		for d, top := range tops {
			for i := range top {
				require.Equal(t, uint64(d<<16|i), callers[d].data[i].Uint64(), "tops %v, frame %d", tops, d)
			}
		}
		for range len(callers) - 1 {
			require.False(t, f.pop())
		}
		require.True(t, f.pop())
	}
}
