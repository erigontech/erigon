package vm

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
)

func TestFrameStacksKeepCallerItems(t *testing.T) {
	for _, tc := range []struct {
		tops   []int
		chunks int
	}{
		{[]int{0, 0, 0}, 1},
		{[]int{7, 7, 7, 7}, 1},
		{[]int{1000, 1000, 1000, 1000, 1000, 1000}, 4},
		{[]int{stackLimit}, 1},     // the callee fills the chunk exactly
		{[]int{stackLimit, 1}, 2},  // the callee needs a new chunk
		{[]int{stackLimit - 1}, 1}, // one slot short of the end
	} {
		var f frameStacks
		callers := make([]Stack, len(tc.tops))
		for d, top := range tc.tops {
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
		require.Len(t, f.chunks, tc.chunks, "tops %v", tc.tops)
		require.False(t, f.pop())
		require.Nil(t, callee.data)
		for d, top := range tc.tops {
			for i := range top {
				require.Equal(t, uint64(d<<16|i), callers[d].data[i].Uint64(), "tops %v, frame %d", tc.tops, d)
			}
		}
		for range len(callers) - 1 {
			require.False(t, f.pop())
		}
		require.True(t, f.pop())
		for _, s := range f.spans[:cap(f.spans)] {
			require.Nil(t, s.stack, "a finished frame is not kept alive")
		}
		require.LessOrEqual(t, len(f.chunks), maxKeptStackChunks, "tops %v", tc.tops)
		for _, c := range f.chunks[len(f.chunks):cap(f.chunks)] {
			require.Nil(t, c, "a dropped chunk is not kept alive")
		}
	}
}
