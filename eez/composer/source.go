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
	"context"
	"errors"
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/execution/chain"
	core "github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

var (
	// ErrNoCalls refuses a transaction that calls no cross-chain proxy.
	ErrNoCalls = errors.New("the transaction calls no cross-chain proxy")
	// ErrRevertedCall refuses a transaction in which a frame enclosing a
	// cross-chain call fails: L1 would undo what the rollup kept.
	ErrRevertedCall = errors.New("a frame enclosing a cross-chain call failed")
)

// poison wraps the reason a transaction can never compose.
type poison struct{ err error }

func (p *poison) Error() string { return p.err.Error() }
func (p *poison) Unwrap() error { return p.err }

// Poison marks err as final for its transaction: retrying cannot help.
func Poison(err error) error { return &poison{err} }

// IsPoison reports an error Poison marked.
func IsPoison(err error) bool {
	_, ok := errors.AsType[*poison](err)
	return ok
}

// Call is a cross-chain call a source simulation met: a call to a proxy.
type Call struct {
	// Target is the contract the proxy stands for, on rollup RollupID.
	Target   common.Address
	RollupID uint64
	// Source is the proxy's caller, on rollup SourceRollup.
	Source       common.Address
	SourceRollup uint64
	Value        uint256.Int
	Data         []byte
	// Return is the target's output.
	Return []byte
	// Gas is the gas the call used where Execute ran it, the creation of its
	// source's proxy included.
	Gas uint64
}

// Dispatcher runs c on its target rollup and returns the target's output.
type Dispatcher func(c *Call) ([]byte, error)

// Source simulates the held transactions of one source chain on a fork of
// its state at a block: a call to a proxy registered with manager runs on
// its rollup through the dispatcher, and returns there without running the
// proxy or spending gas; its value moves to the manager, as the proxy
// forwards it. A transaction it keeps leaves its writes for the next.
type Source struct {
	config    *chain.Config
	header    *types.Header
	ibs       *state.TransactionState
	reads     *reads
	blockHash func(uint64) (common.Hash, error)
	manager   accounts.Address
	rollup    uint64
	rules     *chain.Rules
	// gasLimit is the posting's gas limit, zero for none; spent is the
	// target gas of its entries so far.
	gasLimit, spent uint64
	// open marks the posting open: outbound calls join it until a trigger
	// runs.
	open bool
}

// NewSource returns the simulation of the chain of config in the context of
// the block of header, on the state reader reads and the block hashes
// blockHash returns; rollup is the chain's rollup id.
func NewSource(config *chain.Config, header *types.Header, reader state.StateReader, blockHash func(uint64) (common.Hash, error), manager common.Address, rollup uint64) *Source {
	r := &reads{StateReader: reader}
	blockCtx := core.NewEVMBlockContext(header, blockHash, nil, accounts.InternAddress(header.Coinbase), config)
	rules := blockCtx.Rules(config)
	ibs := state.New(r)
	ibs.WithTxContext(header.Number.Uint64(), 0)
	return &Source{config: config, header: header, ibs: ibs, reads: r, blockHash: r.blockHash(blockHash), manager: accounts.InternAddress(manager), rollup: rollup, rules: rules}
}

// startBlock makes the writes the block starts with, on parent.
func (s *Source) startBlock(parent *types.Header, logger log.Logger) error {
	err := core.InitializeBlockExecutionWithHash(l1Engine, onlyHeader{h: parent}, s.header, s.config, s.ibs, logger, nil, s.blockHash)
	// A failed system call fails no block, but a failed read is not one.
	if failed := s.reads.failed(); failed != nil {
		return failed
	}
	if err != nil {
		return err
	}
	return s.finalize()
}

// l1Engine starts L1's blocks, all past the merge.
var l1Engine = merge.New(ethash.NewFaker())

// onlyHeader is a chain of which only h is known.
type onlyHeader struct {
	rules.ChainHeaderReader
	h *types.Header
}

func (c onlyHeader) GetHeader(hash common.Hash, _ uint64) *types.Header {
	if c.h.Hash() != hash {
		return nil
	}
	return c.h
}

// proxyAt returns the manager's record of addr, ok when addr is a
// registered proxy.
func (s *Source) proxyAt(addr common.Address) (p protocol.Proxy, ok bool, err error) {
	word, err := s.ibs.GetState(s.manager, accounts.InternKey(protocol.ProxyKey(addr)))
	if err != nil {
		return protocol.Proxy{}, false, err
	}
	p, ok = protocol.DecodeProxy(word.Bytes32())
	return p, ok, nil
}

// Nonce returns addr's nonce in the simulation.
func (s *Source) Nonce(addr common.Address) (uint64, error) {
	n, err := s.ibs.GetNonce(accounts.InternAddress(addr))
	if failed := s.reads.failed(); failed != nil {
		return 0, failed
	}
	return n, err
}

// Run simulates tx, dispatching each proxy call it makes, and returns the
// calls in order. It keeps tx's writes when accept, if set, takes the calls,
// and returns accept's error otherwise. Errors from the dispatcher come back
// as they are, a failed state read as ErrStateRead and an ended ctx as its
// error; a transaction without calls or with a failed frame around one is
// poison.
func (s *Source) Run(ctx context.Context, tx types.Transaction, dispatch Dispatcher, accept func([]*Call) error) ([]*Call, error) {
	if err := s.closePosting(); err != nil {
		return nil, err
	}
	var calls []*Call
	err := s.entry(func() error {
		var (
			failure error
			starts  []int
			spanned bool
		)
		hook := func(_ *vm.EVM, depth int, caller, addr accounts.Address, input []byte, value uint256.Int) ([]byte, bool, error) {
			if failure != nil {
				return nil, false, nil
			}
			fail := func(err error) ([]byte, bool, error) {
				failure = err
				return nil, true, vm.ErrExecutionReverted
			}
			p, ok, err := s.proxyAt(addr.Value())
			if err != nil {
				return fail(err)
			}
			if !ok {
				return nil, false, nil
			}
			c := &Call{Target: p.Address, RollupID: p.RollupID, Source: caller.Value(), SourceRollup: s.rollup, Value: value, Data: bytes.Clone(input)}
			out, err := dispatch(c)
			if err != nil {
				return fail(err)
			}
			c.Return = out
			calls = append(calls, c)
			if !value.IsZero() {
				if err := s.ibs.SubBalance(caller, value, tracing.BalanceChangeTransfer); err != nil {
					return fail(err)
				}
				if err := s.ibs.AddBalance(s.manager, value, tracing.BalanceChangeTransfer); err != nil {
					return fail(err)
				}
			}
			return out, true, nil
		}
		tracer := &tracing.Hooks{
			OnEnter: func(int, byte, accounts.Address, accounts.Address, bool, []byte, uint64, uint256.Int, []byte) {
				starts = append(starts, len(calls))
			},
			OnExit: func(_ int, _ []byte, _ uint64, err error, reverted bool) {
				start := starts[len(starts)-1]
				starts = starts[:len(starts)-1]
				if (reverted || err != nil) && len(calls) > start {
					spanned = true
				}
			},
		}
		evm := core.CreateEVM(s.config, s.blockHash, nil, accounts.InternAddress(s.header.Coinbase), s.ibs, s.header, vm.Config{CallOverride: hook, Tracer: tracer})
		msg, err := tx.AsMessage(*types.MakeSigner(s.config, s.header.Number.Uint64(), s.header.Time), s.header.BaseFee, s.rules)
		if err != nil {
			return Poison(err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		evm.Reset(core.NewEVMTxContext(msg), s.ibs)
		// A cancelled EVM stops as if at a STOP: the context, not the result,
		// tells a cut-short run.
		stop := context.AfterFunc(ctx, evm.Cancel)
		gp := new(core.GasPool).AddGas(s.header.GasLimit).AddBlobGas(s.config.GetMaxBlobGasPerBlock(s.header.Time))
		_, err = core.ApplyMessage(evm, msg, gp, true, false, nil)
		stop()
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case failure != nil:
			return failure
		case err != nil:
			return Poison(fmt.Errorf("transaction invalid on the source chain: %w", err))
		case spanned:
			return Poison(ErrRevertedCall)
		case len(calls) == 0:
			return Poison(ErrNoCalls)
		case accept != nil:
			return accept(calls)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := s.finalize(); err != nil {
		return nil, err
	}
	return calls, nil
}
