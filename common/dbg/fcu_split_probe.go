package dbg

import (
	"sync"
	"sync/atomic"
)

var fcuSplit struct {
	sync.Mutex
	armed atomic.Bool
	kv    []any
}

// FcuSplitArm starts collecting [fcu-split] fields (probe).
func FcuSplitArm() {
	fcuSplit.Lock()
	fcuSplit.kv = fcuSplit.kv[:0]
	fcuSplit.Unlock()
	fcuSplit.armed.Store(true)
}

func FcuSplitArmed() bool { return fcuSplit.armed.Load() }

// FcuSplitAdd appends key/value pairs while armed (probe).
func FcuSplitAdd(kv ...any) {
	if !fcuSplit.armed.Load() {
		return
	}
	fcuSplit.Lock()
	fcuSplit.kv = append(fcuSplit.kv, kv...)
	fcuSplit.Unlock()
}

// FcuSplitTake disarms and returns the collected fields (probe).
func FcuSplitTake() []any {
	fcuSplit.armed.Store(false)
	fcuSplit.Lock()
	defer fcuSplit.Unlock()
	return append([]any(nil), fcuSplit.kv...)
}
