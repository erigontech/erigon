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

package composer

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/protocol"
	core "github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// ErrFull reports a Sync block without the gas for one more delivery.
var ErrFull = errors.New("the Sync block is full")

// Delivery is an incoming call delivered on a Sync block draft.
type Delivery struct {
	Call *protocol.IncomingCall
	// Sidecar is the call's inbound sidecar, the entry a batch carries.
	Sidecar *protocol.ExecutionEntry
	// Tx is the delivery's system transaction.
	Tx types.Transaction
}

// Deliveries delivers calls into the rollup of ctx on a fork of a Sync block
// draft. Each call is probed first: delivered with empty return data, the
// frame in which EEZL2 calls the proxy shows the target's output; the call
// is then delivered with it, and must succeed.
type Deliveries struct {
	ctx  protocol.SyncTxContext
	fork *Draft
	// parent is the Sync block's L1 parent; index, the group of the first
	// delivery.
	parent common.Hash
	index  uint64
	// Delivered are the deliveries made on fork, in order.
	Delivered []*Delivery
}

// NewDeliveries returns the deliveries of calls into ctx.RollupID on a fork of
// draft, the first the group at index of a Sync block on L1 parent parent.
func NewDeliveries(ctx protocol.SyncTxContext, parent common.Hash, index uint64, draft *Draft) (*Deliveries, error) {
	fork, err := draft.Fork()
	if err != nil {
		return nil, err
	}
	return &Deliveries{ctx: ctx, fork: fork, parent: parent, index: index}, nil
}

// Dispatch delivers c, returning the target's output. A failed state read
// returns ErrStateRead. The first delivery needs the full native budget; a
// later one with less is probed with the full budget and kept only where it
// runs as it does with it.
func (in *Deliveries) Dispatch(c *Call) ([]byte, error) {
	reduced := !in.fork.fullNative()
	switch {
	case c.RollupID != in.ctx.RollupID:
		return nil, Poison(fmt.Errorf("call to rollup %d, not %d", c.RollupID, in.ctx.RollupID))
	case c.Target == in.ctx.EEZL2:
		return nil, Poison(errors.New("a call to EEZL2 is not deliverable"))
	case reduced && len(in.Delivered) == 0:
		return nil, ErrFull
	}
	// refuse marks err final unless a state read failed or the run was cut.
	refuse := func(err error) error {
		if transient(err) {
			return err
		}
		return Poison(err)
	}
	call := &protocol.IncomingCall{
		SourceAddress: c.Source, SourceRollupID: c.SourceRollup, TargetAddress: c.Target, RollupID: c.RollupID,
		Value: c.Value.ToBig(), Data: c.Data,
	}
	probe, err := in.delivery(call)
	if err != nil {
		return nil, refuse(err)
	}
	fork, err := in.fork.Fork()
	if err != nil {
		return nil, err
	}
	t := &probeTracer{eezl2: accounts.InternAddress(in.ctx.EEZL2)}
	apply := fork.Apply
	if reduced {
		apply = fork.ApplyFull
	}
	if _, err := apply(probe.Tx, t.hooks()); errors.Is(err, core.ErrGasLimitReached) {
		return nil, ErrFull
	} else if err != nil {
		return nil, refuse(fmt.Errorf("probe of the delivery to %s: %w", c.Target, err))
	}
	if call.ReturnData, err = probed(t.captures); err != nil {
		return nil, Poison(fmt.Errorf("delivery to %s: %w", c.Target, err))
	}
	d, err := in.delivery(call)
	if err != nil {
		return nil, refuse(err)
	}
	if reduced {
		return in.deliverReduced(c, call, d)
	}
	// The probe passed the same gas check on the same block.
	receipt, err := in.fork.Apply(d.Tx, nil)
	if err != nil {
		return nil, refuse(fmt.Errorf("delivery to %s: %w", c.Target, err))
	}
	if receipt.Status != types.ReceiptStatusSuccessful {
		return nil, Poison(fmt.Errorf("delivery to %s with its probed output failed", c.Target))
	}
	in.Delivered = append(in.Delivered, d)
	return call.ReturnData, nil
}

// deliverReduced makes d, the delivery of c with less than the full native
// budget: it must succeed with the full budget, and is kept only where its
// run with its own budget ends as that one does; otherwise the block is
// full for it.
func (in *Deliveries) deliverReduced(c *Call, call *protocol.IncomingCall, d *Delivery) ([]byte, error) {
	full, err := in.fork.Fork()
	if err != nil {
		return nil, err
	}
	written := newWrites()
	fullReceipt, err := full.ApplyFull(d.Tx, written.hooks())
	switch {
	case transient(err):
		return nil, err
	case err != nil:
		return nil, Poison(fmt.Errorf("delivery to %s: %w", c.Target, err))
	case fullReceipt.Status != types.ReceiptStatusSuccessful:
		return nil, Poison(fmt.Errorf("delivery to %s with its probed output failed", c.Target))
	}
	receipt, err := in.fork.Apply(d.Tx, written.hooks())
	switch {
	case transient(err):
		return nil, err
	case err != nil:
		return nil, ErrFull
	}
	same, err := sameRun(in.fork, full, receipt, fullReceipt, written)
	if err != nil {
		return nil, err
	}
	if !same {
		return nil, ErrFull
	}
	in.Delivered = append(in.Delivered, d)
	return call.ReturnData, nil
}

// writes collects what a run may change: the accounts and storage slots it
// writes, whether or not a revert undoes them.
type writes struct {
	accounts map[accounts.Address]struct{}
	slots    map[accounts.Address]map[accounts.StorageKey]struct{}
}

func newWrites() *writes {
	return &writes{accounts: map[accounts.Address]struct{}{}, slots: map[accounts.Address]map[accounts.StorageKey]struct{}{}}
}

func (w *writes) hooks() *tracing.Hooks {
	account := func(a accounts.Address) { w.accounts[a] = struct{}{} }
	return &tracing.Hooks{
		OnBalanceChange: func(a accounts.Address, _, _ uint256.Int, _ tracing.BalanceChangeReason) { account(a) },
		OnNonceChange:   func(a accounts.Address, _, _ uint64) { account(a) },
		OnCodeChange:    func(a accounts.Address, _ accounts.CodeHash, _ []byte, _ accounts.CodeHash, _ []byte) { account(a) },
		OnStorageChange: func(a accounts.Address, slot accounts.StorageKey, _, _ uint256.Int) {
			if w.slots[a] == nil {
				w.slots[a] = map[accounts.StorageKey]struct{}{}
			}
			w.slots[a][slot] = struct{}{}
		},
	}
}

// sameRun reports whether a and b, drafts that ran the same transaction to
// receipts ra and rb, ended alike: the same status, gas and logs, and the
// same state at every key in w.
func sameRun(a, b *Draft, ra, rb *types.Receipt, w *writes) (bool, error) {
	if ra.Status != rb.Status || ra.GasUsed != rb.GasUsed || len(ra.Logs) != len(rb.Logs) {
		return false, nil
	}
	for i, l := range ra.Logs {
		if m := rb.Logs[i]; l.Address != m.Address || !slices.Equal(l.Topics, m.Topics) || !bytes.Equal(l.Data, m.Data) {
			return false, nil
		}
	}
	for addr := range w.accounts {
		same, err := sameAccount(a.ibs, b.ibs, addr)
		if err != nil || !same {
			return false, err
		}
	}
	for addr, slots := range w.slots {
		for slot := range slots {
			x, err := a.ibs.GetState(addr, slot)
			if err != nil {
				return false, errors.Join(ErrStateRead, err)
			}
			y, err := b.ibs.GetState(addr, slot)
			if err != nil {
				return false, errors.Join(ErrStateRead, err)
			}
			if x != y {
				return false, nil
			}
		}
	}
	return true, nil
}

// sameAccount reports whether addr has the same balance, nonce and code in
// a and b.
func sameAccount(a, b *state.IntraBlockState, addr accounts.Address) (bool, error) {
	for _, read := range []func(*state.IntraBlockState) (any, error){
		func(s *state.IntraBlockState) (any, error) { return s.GetBalance(addr) },
		func(s *state.IntraBlockState) (any, error) { return s.GetNonce(addr) },
		func(s *state.IntraBlockState) (any, error) { return s.GetCodeHash(addr) },
	} {
		x, err := read(a)
		if err != nil {
			return false, errors.Join(ErrStateRead, err)
		}
		y, err := read(b)
		if err != nil {
			return false, errors.Join(ErrStateRead, err)
		}
		if x != y {
			return false, nil
		}
	}
	return true, nil
}

// delivery builds the native transaction delivering call, the next group,
// with the gas the end of the fork leaves it.
func (in *Deliveries) delivery(call *protocol.IncomingCall) (*Delivery, error) {
	sidecar, err := protocol.NewInboundSidecar(call)
	if err != nil {
		return nil, err
	}
	tx, err := native(protocol.NativeDelivery(sidecar, in.ctx, in.parent, in.index+uint64(len(in.Delivered))))
	if err != nil {
		return nil, err
	}
	if tx, err = in.fork.Bind(tx); err != nil {
		return nil, err
	}
	return &Delivery{Call: call, Sidecar: sidecar, Tx: tx}, nil
}

type capture struct {
	success bool
	output  []byte
}

// probed is the target's output in a probe that captured captures: one
// successful call through the proxy.
func probed(captures []capture) ([]byte, error) {
	switch {
	case len(captures) == 0:
		return nil, errors.New("never called its proxy")
	case len(captures) > 1:
		return nil, fmt.Errorf("called proxies %d times: one call per delivery", len(captures))
	case !captures[0].success:
		return nil, fmt.Errorf("target reverted: %x", captures[0].output)
	}
	return captures[0].output, nil
}

// probeTracer captures the calls EEZL2 makes through executeOnBehalf.
type probeTracer struct {
	eezl2    accounts.Address
	frames   []bool
	captures []capture
}

func (p *probeTracer) hooks() *tracing.Hooks {
	return &tracing.Hooks{
		OnEnter: func(_ int, typ byte, from, _ accounts.Address, _ bool, input []byte, _ uint64, _ uint256.Int, _ []byte) {
			p.frames = append(p.frames, vm.OpCode(typ) == vm.CALL && from == p.eezl2 && bytes.HasPrefix(input, protocol.ExecuteOnBehalfSelector[:]))
		},
		OnExit: func(_ int, output []byte, _ uint64, err error, reverted bool) {
			matched := p.frames[len(p.frames)-1]
			p.frames = p.frames[:len(p.frames)-1]
			if matched {
				p.captures = append(p.captures, capture{success: err == nil && !reverted, output: bytes.Clone(output)})
			}
		},
	}
}
