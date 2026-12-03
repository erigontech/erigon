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

package execmodule

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/types"
)

type mempoolWarmup struct {
	provide    exec.MempoolTransactions
	mu         sync.Mutex
	active     int
	generation uint64
	pending    *types.Header      // committed head that waits for the active payloads to return
	cancel     context.CancelFunc // set from a pass start until the next cancel, so a head gets at most one pass
	done       chan struct{}
}

func (e *ExecModule) SetMempoolWarmup(provide exec.MempoolTransactions) {
	if !dbg.MempoolWarmup || e.readAheader == nil {
		return
	}
	e.mempoolWarmup = &mempoolWarmup{provide: provide}
	if build := e.builderFunc; build != nil {
		e.builderFunc = func(ctx context.Context, params *builder.Parameters, interrupt *atomic.Bool) (*types.BlockWithReceipts, error) {
			defer e.BeginPayload()()
			return build(ctx, params, interrupt)
		}
	}
}

// cancelLocked does not wait: like the block read-ahead, a cancelled pass may still fill the state cache,
// so a head change or an unwind waits for it.
func (p *mempoolWarmup) cancelLocked() {
	if p.cancel != nil {
		p.cancel()
		p.cancel = nil
	}
}

func (e *ExecModule) BeginPayload() func() {
	p := e.mempoolWarmup
	if p == nil {
		return func() {}
	}
	logPayload := e.warmupTipPayload()
	p.mu.Lock()
	p.active++
	p.generation++
	p.pending = nil
	p.cancelLocked()
	p.mu.Unlock()
	return func() {
		logPayload()
		p.mu.Lock()
		defer p.mu.Unlock()
		p.active--
		if p.active == 0 && p.pending != nil {
			head := p.pending
			p.pending = nil
			e.startMempoolWarmupLocked(head)
		}
	}
}

// stopMempoolWarmup keeps the pending head: a pass that starts during a block validation is safe, since the state cache rejects stale fills.
func (e *ExecModule) stopMempoolWarmup() {
	if p := e.mempoolWarmup; p != nil {
		p.mu.Lock()
		p.cancelLocked()
		p.mu.Unlock()
	}
}

func (e *ExecModule) resetMempoolWarmup() {
	if p := e.mempoolWarmup; p != nil {
		p.mu.Lock()
		p.pending = nil
		p.mu.Unlock()
	}
	e.waitMempoolWarmup()
}

func (e *ExecModule) waitMempoolWarmup() {
	if p := e.mempoolWarmup; p != nil {
		p.mu.Lock()
		p.cancelLocked()
		done := p.done
		p.mu.Unlock()
		if done != nil {
			<-done
		}
	}
}

func (e *ExecModule) prepareMempoolWarmup() func(*types.Header) {
	p := e.mempoolWarmup
	if p == nil {
		return func(*types.Header) {}
	}
	p.mu.Lock()
	generation := p.generation
	p.mu.Unlock()
	return func(head *types.Header) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.generation != generation {
			return
		}
		if p.active != 0 {
			p.pending = head
			return
		}
		e.startMempoolWarmupLocked(head)
	}
}

func (e *ExecModule) startMempoolWarmupLocked(head *types.Header) {
	p := e.mempoolWarmup
	if p.cancel != nil || e.backgroundCtx.Err() != nil || !warmupTipOn(head.Number.Uint64()+1) {
		return
	}
	child := builder.MakeEmptyHeader(head, e.config, head.Time+e.config.SecondsPerSlot(), nil)
	if head.SlotNumber != nil {
		child.SlotNumber = common.NewUint64(*head.SlotNumber + 1)
	}
	ctx, cancel := context.WithCancel(e.backgroundCtx)
	prev, done := p.done, make(chan struct{})
	p.cancel, p.done = cancel, done
	go func() {
		defer close(done)
		defer cancel()
		if prev != nil {
			<-prev
		}
		e.readAheader.WarmMempool(ctx, e.db, e.blockReader, e.config, e.engine, child, p.provide, e.logger)
	}()
}
