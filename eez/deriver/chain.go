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

package deriver

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/consensuschain"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/p2p/protocols/eth"
	"github.com/erigontech/erigon/rpc/jsonrpc/receipts"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/txnprovider"
)

var (
	// ErrRejected reports a block the local chain refuses to build or
	// validate.
	ErrRejected = errors.New("block rejected by the local chain")
	// ErrForkChoiceRefused reports a fork choice the execution module
	// refused.
	ErrForkChoiceRefused = errors.New("fork choice refused by the local chain")
	// ErrBadBlock reports a fork choice to a chain holding a block that
	// fails validation.
	ErrBadBlock = errors.New("bad block")
	// ErrUnwindTooDeep reports a fork choice that unwinds a block the
	// execution module keeps no changeset for.
	ErrUnwindTooDeep = errors.New("unwind below the blocks the local chain can undo")
)

// Chain is the local L2 chain that derivation reads and extends.
type Chain interface {
	HashReader
	// Head returns the header of the head block.
	Head(ctx context.Context) (*types.Header, error)
	// HeaderByNumber returns the canonical header at number, nil when there
	// is none.
	HeaderByNumber(ctx context.Context, number uint64) (*types.Header, error)
	// HeaderByHash returns the stored header with hash, canonical or not, nil
	// when there is none.
	HeaderByHash(ctx context.Context, hash common.Hash) (*types.Header, error)
	// BlockByNumber returns the canonical block at number, nil when there is
	// none.
	BlockByNumber(ctx context.Context, number uint64) (*types.Block, error)
	// Nonce returns the nonce of addr in the state after canonical block
	// number.
	Nonce(ctx context.Context, number uint64, addr common.Address) (uint64, error)
	// Storage returns the value of slot of addr in the state after
	// canonical block number.
	Storage(ctx context.Context, number uint64, addr common.Address, slot common.Hash) (common.Hash, error)
	// Receipts returns the receipts of a canonical block.
	Receipts(ctx context.Context, block *types.Block) (types.Receipts, error)
	// Extend builds the block of exactly txs on parent with header inputs in,
	// inserts it and makes it the head; safe and finalized must not be above
	// parent.
	Extend(ctx context.Context, parent *types.Header, in HeaderInputs, txs []types.Transaction, safe, finalized common.Hash) (*types.BlockWithReceipts, error)
	// Assemble builds the block of exactly txs on the head with header
	// inputs in, without inserting it.
	Assemble(ctx context.Context, in HeaderInputs, txs []types.Transaction) (*types.BlockWithReceipts, error)
	// Build builds a block on the head with header inputs in and the
	// transactions of txs that fit, inserts it and makes it the head; safe
	// and finalized must not be above the head.
	Build(ctx context.Context, in HeaderInputs, txs txnprovider.TxnProvider, safe, finalized common.Hash) (*types.BlockWithReceipts, error)
	// Propose builds a block on the head with header inputs in and the
	// transactions of txs that fit, without inserting it.
	Propose(ctx context.Context, in HeaderInputs, txs txnprovider.TxnProvider) (*types.BlockWithReceipts, error)
	// Insert stores blocks for a later fork choice to execute.
	Insert(ctx context.Context, blocks []*types.Block) error
	// Import stores block, a child of the head, and executes it without
	// making it the head, view reading its executed state; ErrRejected
	// reports a block execution refuses.
	Import(ctx context.Context, block *types.Block, view execmodule.BlockStateView) error
	// ForkChoice sets the head, safe and finalized blocks.
	ForkChoice(ctx context.Context, head, safe, finalized common.Hash) error
	// Finalized returns the finalized block of the last fork choice, the
	// zero hash before any.
	Finalized(ctx context.Context) (common.Hash, error)
}

// ExecChain is the Chain of an execution module that derivation drives
// alone.
type ExecChain struct {
	exec     *execmodule.ExecModule
	db       kv.TemporalRoDB
	reader   dbservices.FullBlockReader
	receipts *receipts.Generator
	config   *chain.Config
	// refused holds the cross-chain user transactions of the blocks fork
	// choices dropped.
	refused *Refusals
}

// NewExecChain returns the Chain of exec, read through db and reader.
func NewExecChain(exec *execmodule.ExecModule, db kv.TemporalRoDB, reader dbservices.FullBlockReader, receipts *receipts.Generator, config *chain.Config) *ExecChain {
	return &ExecChain{exec: exec, db: db, reader: reader, receipts: receipts, config: config, refused: NewRefusals()}
}

// Refusals returns the cross-chain user transactions of the blocks fork
// choices dropped, which no block may carry within their windows.
func (c *ExecChain) Refusals() *Refusals { return c.refused }

// dropped returns the cross-chain user transactions of the canonical blocks
// above h's highest canonical ancestor, which a fork choice of h drops, and
// the highest of those blocks.
func (c *ExecChain) dropped(ctx context.Context, h *types.Header) ([]common.Hash, uint64, error) {
	if h == nil {
		return nil, 0, nil
	}
	cur, err := c.Head(ctx)
	if err != nil || cur.Hash() == h.Hash() || cur.Hash() == h.ParentHash {
		return nil, 0, err
	}
	for {
		hash, ok, err := c.CanonicalHash(ctx, h.Number.Uint64())
		if err != nil {
			return nil, 0, err
		}
		if ok && hash == h.Hash() {
			break
		}
		if h, err = c.HeaderByHash(ctx, h.ParentHash); err != nil || h == nil {
			return nil, 0, err
		}
	}
	var refused []common.Hash
	for n := h.Number.Uint64() + 1; n <= cur.Number.Uint64(); n++ {
		b, err := c.BlockByNumber(ctx, n)
		if err != nil {
			return nil, 0, err
		}
		if b != nil {
			refused = append(refused, CrossChainUserTxs(b.Transactions())...)
		}
	}
	return refused, cur.Number.Uint64(), nil
}

func (c *ExecChain) CanonicalHash(ctx context.Context, number uint64) (hash common.Hash, ok bool, err error) {
	err = c.db.View(ctx, func(tx kv.Tx) error {
		hash, ok, err = c.reader.CanonicalHash(ctx, tx, number)
		return err
	})
	return hash, ok, err
}

func (c *ExecChain) CanonicalNumber(ctx context.Context, hash common.Hash) (number uint64, ok bool, err error) {
	err = c.db.View(ctx, func(tx kv.Tx) error {
		n, err := c.reader.HeaderNumber(ctx, tx, hash)
		if err != nil || n == nil {
			return err
		}
		// The number index keeps replaced siblings.
		canonical, found, err := c.reader.CanonicalHash(ctx, tx, *n)
		number, ok = *n, found && canonical == hash
		return err
	})
	return number, ok, err
}

func (c *ExecChain) Head(ctx context.Context) (h *types.Header, err error) {
	err = c.db.View(ctx, func(tx kv.Tx) error {
		hash := rawdb.ReadHeadBlockHash(tx)
		n, err := c.reader.HeaderNumber(ctx, tx, hash)
		if err != nil {
			return err
		}
		if n == nil {
			return fmt.Errorf("head block %x has no header", hash)
		}
		h, err = c.reader.Header(ctx, tx, hash, *n)
		return err
	})
	return h, err
}

func (c *ExecChain) Finalized(ctx context.Context) (hash common.Hash, err error) {
	err = c.db.View(ctx, func(tx kv.Tx) error {
		hash = rawdb.ReadForkchoiceFinalized(tx)
		return nil
	})
	return hash, err
}

func (c *ExecChain) HeaderByNumber(ctx context.Context, number uint64) (h *types.Header, err error) {
	err = c.db.View(ctx, func(tx kv.Tx) error {
		h, err = c.reader.HeaderByNumber(ctx, tx, number)
		return err
	})
	return h, err
}

func (c *ExecChain) HeaderByHash(ctx context.Context, hash common.Hash) (*types.Header, error) {
	return c.exec.GetHeader(ctx, &hash, nil)
}

func (c *ExecChain) BlockByNumber(ctx context.Context, number uint64) (b *types.Block, err error) {
	err = c.db.View(ctx, func(tx kv.Tx) error {
		b, err = c.reader.BlockByNumber(ctx, tx, number)
		return err
	})
	return b, err
}

// CanonicalBlock returns the canonical block with hash, nil when the chain
// holds none or another block has replaced it.
func (c *ExecChain) CanonicalBlock(ctx context.Context, hash common.Hash) (b *types.Block, err error) {
	err = c.db.View(ctx, func(tx kv.Tx) error {
		n, err := c.reader.HeaderNumber(ctx, tx, hash)
		if err != nil || n == nil {
			return err
		}
		canonical, ok, err := c.reader.CanonicalHash(ctx, tx, *n)
		if err != nil || !ok || canonical != hash {
			return err
		}
		b, _, err = c.reader.BlockWithSenders(ctx, tx, hash, *n)
		return err
	})
	return b, err
}

func (c *ExecChain) Nonce(ctx context.Context, number uint64, addr common.Address) (uint64, error) {
	nonces, err := c.Nonces(ctx, number, []common.Address{addr})
	return nonces[addr], err
}

// Nonces returns the nonces of addrs in the state after canonical block
// number.
func (c *ExecChain) Nonces(ctx context.Context, number uint64, addrs []common.Address) (map[common.Address]uint64, error) {
	nonces := make(map[common.Address]uint64, len(addrs))
	err := c.db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		executed, err := stages.GetStageProgress(tx, stages.Execution)
		if err != nil {
			return err
		}
		if number > executed {
			return fmt.Errorf("state after block %d: executed up to %d", number, executed)
		}
		// -1: before the next block's opening system calls.
		r, err := rpchelper.CreateUncachedStateReaderFromBlockNumber(ctx, tx, number, number == executed, -1, c.reader.TxnumReader())
		if err != nil {
			return err
		}
		for _, addr := range addrs {
			a, err := r.ReadAccountData(accounts.InternAddress(addr))
			if err != nil {
				return err
			}
			nonces[addr] = 0
			if a != nil {
				nonces[addr] = a.Nonce
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return nonces, nil
}

func (c *ExecChain) Storage(ctx context.Context, number uint64, addr common.Address, slot common.Hash) (value common.Hash, err error) {
	err = c.db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		executed, err := stages.GetStageProgress(tx, stages.Execution)
		if err != nil {
			return err
		}
		if number > executed {
			return fmt.Errorf("state after block %d: executed up to %d", number, executed)
		}
		// -1: before the next block's opening system calls.
		r, err := rpchelper.CreateUncachedStateReaderFromBlockNumber(ctx, tx, number, number == executed, -1, c.reader.TxnumReader())
		if err != nil {
			return err
		}
		v, _, err := r.ReadAccountStorage(accounts.InternAddress(addr), accounts.InternKey(slot))
		value = v.Bytes32()
		return err
	})
	return value, err
}

// ViewPreState runs read on what the child of parent, the executed head,
// executes on: parent's state, the chain's headers and its canonical
// hashes, for BLOCKHASH.
func (c *ExecChain) ViewPreState(ctx context.Context, parent *types.Header, read func(state.StateReader, rules.ChainHeaderReader, func(uint64) (common.Hash, error)) error) error {
	return c.db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		number := parent.Number.Uint64()
		executed, err := stages.GetStageProgress(tx, stages.Execution)
		if err != nil {
			return err
		}
		if number != executed {
			return fmt.Errorf("state after block %d: executed up to %d", number, executed)
		}
		hash, ok, err := c.reader.CanonicalHash(ctx, tx, number)
		if err != nil {
			return err
		}
		if !ok || hash != parent.Hash() {
			return fmt.Errorf("block %d (%x) is not the canonical head", number, parent.Hash())
		}
		r, err := rpchelper.CreateUncachedStateReaderFromBlockNumber(ctx, tx, number, true, -1, c.reader.TxnumReader())
		if err != nil {
			return err
		}
		blockHash := func(n uint64) (common.Hash, error) {
			h, _, err := c.reader.CanonicalHash(ctx, tx, n)
			return h, err
		}
		return read(r, consensuschain.NewReader(c.config, tx, c.reader, log.Root()), blockHash)
	})
}

func (c *ExecChain) Receipts(ctx context.Context, block *types.Block) (rs types.Receipts, err error) {
	err = c.db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		rs, err = c.receipts.GetReceipts(ctx, c.config, tx, block, eth.ReceiptsOpts{})
		return err
	})
	return rs, err
}

func (c *ExecChain) Extend(ctx context.Context, parent *types.Header, in HeaderInputs, txs []types.Transaction, safe, finalized common.Hash) (*types.BlockWithReceipts, error) {
	// The builder builds on the head only.
	head, err := c.Head(ctx)
	if err != nil {
		return nil, err
	}
	if head.Hash() != parent.Hash() {
		if err := c.ForkChoice(ctx, parent.Hash(), safe, finalized); err != nil {
			return nil, err
		}
	}
	built, err := c.Assemble(ctx, in, txs)
	if err != nil {
		return nil, err
	}
	if err := c.commit(ctx, in, built.Block, safe, finalized); err != nil {
		return nil, err
	}
	return built, nil
}

// Assemble builds the block of exactly txs with header inputs in on the
// head, with its receipts, without committing it.
func (c *ExecChain) Assemble(ctx context.Context, in HeaderInputs, txs []types.Transaction) (*types.BlockWithReceipts, error) {
	// Assembly binds the gas limit of a native transaction built at the cap
	// to its position, and refuses one built with another (BindTxGas).
	built, err := c.assemble(ctx, in.Number, c.parameters(in, &staticTxns{txs: txs}, true))
	if err != nil {
		return nil, err
	}
	if err := in.check(built.Block.Header()); err != nil {
		return nil, err
	}
	return built, nil
}

// check refuses header unless built from inputs in.
func (in HeaderInputs) check(header *types.Header) error {
	if !in.Matches(header) {
		return fmt.Errorf("%w: block %d: built header differs from its inputs", ErrRejected, in.Number)
	}
	return nil
}

// Budgeted is a transaction provider whose block takes its transactions
// within a budget.
type Budgeted interface {
	TxnsBudget() *exec.TxnsBudget
}

func (c *ExecChain) Build(ctx context.Context, in HeaderInputs, txs txnprovider.TxnProvider, safe, finalized common.Hash) (*types.BlockWithReceipts, error) {
	built, err := c.Propose(ctx, in, txs)
	if err != nil {
		return nil, err
	}
	if err := c.commit(ctx, in, built.Block, safe, finalized); err != nil {
		return nil, err
	}
	return built, nil
}

func (c *ExecChain) Propose(ctx context.Context, in HeaderInputs, txs txnprovider.TxnProvider) (*types.BlockWithReceipts, error) {
	head, err := c.Head(ctx)
	if err != nil {
		return nil, err
	}
	if head.Hash() != in.ParentHash {
		return nil, fmt.Errorf("build block %d on %x: the head is %x", in.Number, in.ParentHash, head.Hash())
	}
	// Bounded by gas, the provider and its budget: the sequencer, not the
	// build, answers to the slot's clock.
	params := c.parameters(in, txs, false)
	params.RunToCompletion = true
	if b, ok := txs.(Budgeted); ok {
		params.TxnsBudget = b.TxnsBudget()
	}
	built, err := c.assemble(ctx, in.Number, params)
	if err != nil {
		return nil, err
	}
	if err := in.check(built.Block.Header()); err != nil {
		return nil, err
	}
	return built, nil
}

// parameters returns the build of the block of inputs in from txs.
func (c *ExecChain) parameters(in HeaderInputs, txs txnprovider.TxnProvider, strict bool) *builder.Parameters {
	extra := in.Extra
	if extra == nil {
		// nil selects the builder's own extra data.
		extra = []byte{}
	}
	gasLimit := in.GasLimit
	params := &builder.Parameters{
		ParentHash:             in.ParentHash,
		Timestamp:              in.Time,
		SuggestedFeeRecipient:  in.Coinbase,
		PrevRandao:             in.MixDigest,
		TargetGasLimit:         &gasLimit,
		ExtraData:              extra,
		CustomTxnProvider:      txs,
		RequireAllTransactions: strict,
	}
	if c.config.IsShanghai(in.Time) {
		params.Withdrawals = []*types.Withdrawal{}
	}
	if c.config.IsCancun(in.Time) {
		params.ParentBeaconBlockRoot = &common.Hash{}
	}
	return params
}

// commit inserts block, built from inputs in and checked against them,
// validates it and makes it the head.
func (c *ExecChain) commit(ctx context.Context, in HeaderInputs, block *types.Block, safe, finalized common.Hash) error {
	status, err := retryBusy(ctx, func() (execmodule.ExecutionStatus, bool, error) {
		s, err := c.exec.InsertBlocks(ctx, []*types.Block{block})
		return s, s == execmodule.ExecutionStatusBusy, err
	})
	if err != nil {
		return fmt.Errorf("insert block %d: %w", in.Number, err)
	}
	if status != execmodule.ExecutionStatusSuccess {
		return fmt.Errorf("insert block %d: %s", in.Number, status)
	}
	v, err := retryBusy(ctx, func() (execmodule.ValidationResult, bool, error) {
		v, err := c.exec.ValidateChain(ctx, block)
		return v, v.ValidationStatus == execmodule.ExecutionStatusBusy, err
	})
	switch {
	case err != nil:
		return fmt.Errorf("validate block %d: %w", in.Number, err)
	case v.ValidationStatus == execmodule.ExecutionStatusBadBlock:
		return fmt.Errorf("%w: block %d: %s", ErrRejected, in.Number, v.ValidationError)
	case v.ValidationStatus != execmodule.ExecutionStatusSuccess:
		return fmt.Errorf("validate block %d: %s", in.Number, v.ValidationStatus)
	}
	return c.ForkChoice(ctx, block.Hash(), safe, finalized)
}

// buildTimeout bounds a build. The exec module would otherwise discard it
// past the budget of its slot, which neither a block L1 already holds nor a
// produced one has to meet; the bound only frees the caller from a stuck
// build.
const buildTimeout = time.Minute

func (c *ExecChain) assemble(ctx context.Context, number uint64, params *builder.Parameters) (*types.BlockWithReceipts, error) {
	// The exec module takes the budget of an explicit-list build or of one run
	// to completion from the deadline of its context and registers the build's
	// discard on it; a context of this call releases the discard on return.
	ctx, cancel := context.WithTimeout(ctx, buildTimeout)
	defer cancel()
	id, err := retryBusy(ctx, func() (uint64, bool, error) {
		r, err := c.exec.AssembleBlock(ctx, params)
		return r.PayloadID, r.Busy, err
	})
	if err != nil {
		return nil, fmt.Errorf("assemble block %d: %w", number, err)
	}
	built, err := retryBusy(ctx, func() (*types.BlockWithReceipts, bool, error) {
		r, err := c.exec.GetAssembledBlock(ctx, id)
		if err == nil && r.Unknown {
			err = errors.New("payload dropped")
		}
		return r.Block, r.Busy, err
	})
	switch {
	case errors.Is(err, exec.ErrTxnNotIncluded):
		return nil, fmt.Errorf("%w: block %d: %w", ErrRejected, number, err)
	case err != nil:
		return nil, fmt.Errorf("assemble block %d: %w", number, err)
	case built == nil:
		return nil, fmt.Errorf("assemble block %d: no block", number)
	}
	return built, nil
}

func (c *ExecChain) Insert(ctx context.Context, blocks []*types.Block) error {
	// The module keeps the state of a block it validated for the fork choice,
	// and inserting drops it.
	if len(blocks) == 1 && c.exec.IsValidated(blocks[0].Hash()) {
		if h, err := c.HeaderByHash(ctx, blocks[0].Hash()); err != nil || h != nil {
			return err
		}
	}
	status, err := retryBusy(ctx, func() (execmodule.ExecutionStatus, bool, error) {
		s, err := c.exec.InsertBlocks(ctx, blocks)
		return s, s == execmodule.ExecutionStatusBusy, err
	})
	if err != nil {
		return err
	}
	if status != execmodule.ExecutionStatusSuccess {
		return fmt.Errorf("insert %d blocks: %s", len(blocks), status)
	}
	return nil
}

// validateWait bounds the wait for an execution module busy with work of
// its own before a validation reports it busy.
const validateWait = time.Second

func (c *ExecChain) Import(ctx context.Context, block *types.Block, view execmodule.BlockStateView) error {
	if err := c.Insert(ctx, []*types.Block{block}); err != nil {
		return err
	}
	type validated struct {
		r    execmodule.ValidationResult
		view func() error
	}
	v, err := retryBusy(ctx, func() (validated, bool, error) {
		r, view, err := c.exec.ValidateChainAndView(ctx, block, validateWait, view)
		return validated{r, view}, r.ValidationStatus == execmodule.ExecutionStatusBusy, err
	})
	if err != nil {
		return fmt.Errorf("validate block %d: %w", block.NumberU64(), err)
	}
	switch v.r.ValidationStatus {
	case execmodule.ExecutionStatusSuccess:
	case execmodule.ExecutionStatusBadBlock:
		return fmt.Errorf("%w: block %d: %s", ErrRejected, block.NumberU64(), v.r.ValidationError)
	default:
		return fmt.Errorf("validate block %d: %s %s", block.NumberU64(), v.r.ValidationStatus, v.r.ValidationError)
	}
	if v.view == nil {
		return fmt.Errorf("validate block %d: no view of its state", block.NumberU64())
	}
	return v.view()
}

func (c *ExecChain) ForkChoice(ctx context.Context, head, safe, finalized common.Hash) error {
	h, err := c.HeaderByHash(ctx, head)
	if err != nil {
		return fmt.Errorf("fork choice %x: %w", head, err)
	}
	// Read while the blocks a successful fork choice drops are canonical.
	dropped, last, err := c.dropped(ctx, h)
	if err != nil {
		return fmt.Errorf("fork choice %x: %w", head, err)
	}
	// The module tells the pool of the blocks dropped before it answers. A
	// refused fork choice leaves them in the chain, where refusing their
	// transactions is harmless.
	c.refused.Refuse(dropped, last)
	r, err := retryBusy(ctx, func() (execmodule.ForkChoiceResult, bool, error) {
		r, err := c.exec.UpdateForkChoice(ctx, head, safe, finalized)
		return r, r.Status == execmodule.ExecutionStatusBusy, err
	})
	if err != nil {
		return fmt.Errorf("fork choice %x: %w", head, err)
	}
	switch r.Status {
	case execmodule.ExecutionStatusSuccess:
	case execmodule.ExecutionStatusBadBlock:
		return fmt.Errorf("%w: %w: fork choice %x: %s", ErrForkChoiceRefused, ErrBadBlock, head, r.ValidationError)
	case execmodule.ExecutionStatusReorgTooDeep:
		return fmt.Errorf("%w: %w: fork choice %x: %s", ErrForkChoiceRefused, ErrUnwindTooDeep, head, r.Status)
	default:
		return fmt.Errorf("%w: fork choice %x: %s %s", ErrForkChoiceRefused, head, r.Status, r.ValidationError)
	}
	if h != nil {
		c.refused.Advance(h.Number.Uint64())
	}
	// The module commits after it answers; reads go to the database.
	c.exec.WaitIdle(ctx)
	return ctx.Err()
}

// busyRetry is the pause before retrying an execution module that is busy
// with work of its own, such as pruning after a fork choice.
const busyRetry = 5 * time.Millisecond

func retryBusy[T any](ctx context.Context, f func() (T, bool, error)) (T, error) {
	for {
		r, busy, err := f()
		if err != nil || !busy {
			return r, err
		}
		select {
		case <-ctx.Done():
			return r, ctx.Err()
		case <-time.After(busyRetry):
		}
	}
}

// staticTxns yields its transactions once, in order, at most the amount each
// request asks for.
type staticTxns struct {
	txs  []types.Transaction
	next int
}

func (s *staticTxns) ProvideTxns(_ context.Context, opts ...txnprovider.ProvideOption) ([]types.Transaction, error) {
	n := min(max(txnprovider.ApplyProvideOptions(opts...).Amount, 0), len(s.txs)-s.next)
	txs := s.txs[s.next : s.next+n : s.next+n]
	s.next += n
	return txs, nil
}
