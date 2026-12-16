package exec

import (
	"sync"
	"sync/atomic"
)

// WalkedPaths holds the v3 paths of the current mempool warmup pass: account hash + slot hash (zero for an account).
var WalkedPaths atomic.Pointer[sync.Map]

func WalkedPathKey(account, slot []byte) (k [64]byte) {
	copy(k[:32], account)
	copy(k[32:], slot)
	return k
}

func IsWalkedPath(k [64]byte) bool {
	m := WalkedPaths.Load()
	if m == nil {
		return false
	}
	_, ok := m.Load(k)
	return ok
}
