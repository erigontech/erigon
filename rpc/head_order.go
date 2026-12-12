// Copyright 2026 The Erigon Authors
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

package rpc

import (
	"sync"
	"time"
)

// headOrder lets a connection with a heads subscription write the logs of a block after its
// own head of that block: logs ready before the head would otherwise hold the socket ahead of it.
type headOrder struct {
	mu      sync.Mutex
	subs    int
	written uint64
	wake    chan struct{} // closed when a head is written
}

func (o *headOrder) track() func() {
	o.mu.Lock()
	o.subs++
	o.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			o.mu.Lock()
			o.subs--
			o.mu.Unlock()
		})
	}
}

func (o *headOrder) headWritten(block uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if block > o.written {
		o.written = block
	}
	if o.wake != nil {
		close(o.wake)
		o.wake = nil
	}
}

func (o *headOrder) waitHead(block uint64, maxWait time.Duration) {
	wake, ok := o.pending(block)
	if !ok {
		return
	}
	timer := time.NewTimer(maxWait)
	defer timer.Stop()
	for ok {
		select {
		case <-wake:
		case <-timer.C:
			return
		}
		wake, ok = o.pending(block)
	}
}

// pending returns the channel to wait on while the head of block is not written yet.
func (o *headOrder) pending(block uint64) (<-chan struct{}, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.subs == 0 || o.written >= block {
		return nil, false
	}
	if o.wake == nil {
		o.wake = make(chan struct{})
	}
	return o.wake, true
}

func headOrderOf(n Notifier) *headOrder {
	if rn, ok := n.(*RemoteNotifier); ok {
		return &rn.h.heads
	}
	return nil
}

// TrackHeads marks the connection of n as one with a heads subscription until untrack is called.
func TrackHeads(n Notifier) (untrack func()) {
	if o := headOrderOf(n); o != nil {
		return o.track()
	}
	return func() {}
}

// HeadWritten records that the connection of n wrote the head of block.
func HeadWritten(n Notifier, block uint64) {
	if o := headOrderOf(n); o != nil {
		o.headWritten(block)
	}
}

// WaitHead waits, at most maxWait, until the connection of n wrote the head of block. It returns
// at once when the connection has no heads subscription.
func WaitHead(n Notifier, block uint64, maxWait time.Duration) {
	if o := headOrderOf(n); o != nil {
		o.waitHead(block, maxWait)
	}
}
