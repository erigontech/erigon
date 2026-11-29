package vm

import (
	"unsafe"

	"github.com/holiman/uint256"
)

// Probe only: stack and memory access without bounds checks, for a cost-to-zero bound.

func (st *Stack) uAt(i int) *uint256.Int {
	return (*uint256.Int)(unsafe.Add(unsafe.Pointer(&st.data), uintptr(i)*32))
}

func (st *Stack) dupU(top, n int) {
	*st.uAt(top) = *st.uAt(top - n - 1)
	st.top = top + 1
}

func (m *Memory) u32(off uint64) *[32]byte {
	return (*[32]byte)(unsafe.Add(unsafe.Pointer(unsafe.SliceData(m.store)), off))
}
