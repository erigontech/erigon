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

// Package caplin is the CL flow-orchestration component. It subscribes
// to flow.UnwindCompleted on the storage bus and tears down + relaunches
// the in-process Caplin runtime so the CL renegotiates its anchor (via
// normal checkpoint-sync) against the post-unwind EL head.
//
// The component owns no CL-internal primitives: the restart path goes
// through CaplinService, and the EL-side catchup is driven by Erigon's
// existing engineapi initialCycle + snapshot-backed BlockReader path.
// See docs/plans/20260609-mode-b-cl-rewind-gap.md for the design.
package caplin

import (
	"fmt"
	"sync"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/components/storage/flow"
)

// defaultBridgeGrace is how long an unwind is given to prove the
// consensus layer bridged it before the runtime is torn down. A healthy
// Caplin issues a forkchoice update every slot, so this spans several
// slots on any supported chain.
const defaultBridgeGrace = 30 * time.Second

const defaultBridgePoll = 500 * time.Millisecond

// Restarter is the subset of CaplinService the component drives. Defined
// as an interface so unit tests can stub it.
type Restarter interface {
	Restart() error
}

// Provider is the CL component runtime state.
type Provider struct {
	mu         sync.Mutex
	bus        event.EventBus
	log        log.Logger
	restarter  Restarter
	subscribed bool

	elHead      func() uint64
	bridgeGrace time.Duration
	bridgePoll  time.Duration
}

// NewProvider constructs the CL component. The Restarter is set
// separately via SetRestarter once CaplinService is constructed —
// backend wiring builds them in two steps because the CaplinService
// closure captures backend deps not yet available when NewProvider runs.
func NewProvider(logger log.Logger) *Provider {
	return &Provider{
		log:         logger,
		bridgeGrace: defaultBridgeGrace,
		bridgePoll:  defaultBridgePoll,
	}
}

// SetExecutionHead wires the execution layer's current head block.
// Without it every unwind restarts Caplin unconditionally.
func (p *Provider) SetExecutionHead(head func() uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.elHead = head
}

func (p *Provider) setBridgeTimingForTest(grace, poll time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.bridgeGrace, p.bridgePoll = grace, poll
}

// SetRestarter wires the CaplinService into the component. Must be
// called before BindBus or the first UnwindCompleted event would no-op
// with a fatal log.
func (p *Provider) SetRestarter(r Restarter) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.restarter = r
}

// BindBus subscribes the component to flow.UnwindCompleted events on
// the given bus. Returns an error if the subscription fails or if the
// component was already bound.
func (p *Provider) BindBus(bus event.EventBus) error {
	if p == nil {
		return fmt.Errorf("caplin.BindBus: nil provider")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.subscribed {
		return fmt.Errorf("caplin.BindBus: already bound")
	}
	if bus == nil {
		return fmt.Errorf("caplin.BindBus: nil bus")
	}
	p.bus = bus
	if err := bus.Subscribe(func(e flow.UnwindCompleted) {
		p.onUnwindCompleted(e)
	}); err != nil {
		return fmt.Errorf("caplin.BindBus: subscribe UnwindCompleted: %w", err)
	}
	p.subscribed = true
	return nil
}

// onUnwindCompleted is the bus handler. An unwind leaves the consensus
// layer pointing past the execution layer, which it either reconciles
// through ordinary forkchoice or not at all; the restart exists for the
// second case. Tearing the runtime down costs a checkpoint sync, so the
// component first gives the unwind a bounded window to show it was
// bridged, and restarts only when it was not.
func (p *Provider) onUnwindCompleted(e flow.UnwindCompleted) {
	p.mu.Lock()
	r := p.restarter
	p.mu.Unlock()
	if r == nil {
		p.log.Error("[caplin-component] UnwindCompleted received but no Restarter wired; CL will wedge",
			"toBlock", e.ToBlock, "tipBlock", e.TipBlock)
		return
	}
	if p.bridgedWithoutRestart(e) {
		return
	}
	p.log.Info("[caplin-component] restart trigger",
		"toBlock", e.ToBlock, "tipBlock", e.TipBlock)
	if err := r.Restart(); err != nil {
		p.log.Error("[caplin-component] Caplin restart did not complete inline", "err", err,
			"toBlock", e.ToBlock, "tipBlock", e.TipBlock)
	}
}

// bridgedWithoutRestart reports whether the execution layer moved past
// the unwind target within the grace window. Only an accepted forkchoice
// update advances it, and only the consensus layer issues one, so the
// advance is proof the gap closed on its own. Waiting here can delay a
// restart by at most the grace window; it can never skip one.
func (p *Provider) bridgedWithoutRestart(e flow.UnwindCompleted) bool {
	p.mu.Lock()
	head, grace, poll := p.elHead, p.bridgeGrace, p.bridgePoll
	p.mu.Unlock()
	if head == nil {
		return false
	}
	deadline := time.Now().Add(grace)
	for {
		if at := head(); at > e.ToBlock {
			p.log.Info("[caplin-component] unwind bridged without restart",
				"toBlock", e.ToBlock, "tipBlock", e.TipBlock, "head", at)
			return true
		}
		if !time.Now().Before(deadline) {
			p.log.Info("[caplin-component] execution layer still at the unwind target; restarting Caplin",
				"toBlock", e.ToBlock, "tipBlock", e.TipBlock, "waited", grace)
			return false
		}
		time.Sleep(poll)
	}
}
