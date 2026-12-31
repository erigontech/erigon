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

package tools

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/follower"
	"github.com/erigontech/erigon/eez/internal/stateless"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/protocol"
	eezrules "github.com/erigontech/erigon/eez/rules"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/txnprovider"
)

// ErrTipMismatch reports a derived block that is not the reference's.
var ErrTipMismatch = errors.New("derived block differs from the reference's")

// Reference is the node of a network a tip check compares derivation with.
// It must serve debug_getRawBlock and debug_executionWitness.
type Reference struct{ client *rpc.Client }

// DialReference connects to the reference's JSON-RPC endpoint at url.
func DialReference(ctx context.Context, url string, logger log.Logger) (*Reference, error) {
	c, err := rpc.DialContext(ctx, url, logger)
	if err != nil {
		return nil, l1.RedactTransport(err)
	}
	return &Reference{client: c}, nil
}

// Close releases the connection.
func (r *Reference) Close() { r.client.Close() }

// call is CallContext with the endpoint's URL, which may carry a key,
// reduced to its scheme and host.
func (r *Reference) call(ctx context.Context, result any, method string, args ...any) error {
	return l1.RedactTransport(r.client.CallContext(ctx, result, method, args...))
}

// Block returns block number, nil when the reference does not serve it.
func (r *Reference) Block(ctx context.Context, number uint64) (*types.Block, error) {
	var raw hexutil.Bytes
	if err := r.call(ctx, &raw, "debug_getRawBlock", hexutil.Uint64(number)); err != nil {
		return nil, fmt.Errorf("reference block %d: %w", number, err)
	}
	if len(raw) == 0 {
		return nil, nil
	}
	b := new(types.Block)
	if err := rlp.DecodeBytes(raw, b); err != nil {
		return nil, fmt.Errorf("reference block %d: %w", number, err)
	}
	return b, nil
}

// Number returns the number of the reference's block with hash.
func (r *Reference) Number(ctx context.Context, hash common.Hash) (uint64, bool, error) {
	var h *struct {
		Number hexutil.Uint64 `json:"number"`
	}
	if err := r.call(ctx, &h, "eth_getBlockByHash", hash, false); err != nil {
		return 0, false, fmt.Errorf("reference block %x: %w", hash, err)
	}
	if h == nil {
		return 0, false, nil
	}
	return uint64(h.Number), true, nil
}

// Witness returns the witness of block number on its parent's state.
func (r *Reference) Witness(ctx context.Context, number uint64) (*stateless.Witness, error) {
	var w struct {
		State   []hexutil.Bytes `json:"state"`
		Codes   []hexutil.Bytes `json:"codes"`
		Headers []hexutil.Bytes `json:"headers"`
	}
	if err := r.call(ctx, &w, "debug_executionWitness", hexutil.Uint64(number)); err != nil {
		return nil, fmt.Errorf("reference witness of block %d: %w", number, err)
	}
	bs := func(in []hexutil.Bytes) [][]byte {
		out := make([][]byte, len(in))
		for i := range in {
			out[i] = in[i]
		}
		return out
	}
	return &stateless.Witness{State: bs(w.State), Codes: bs(w.Codes), Headers: bs(w.Headers)}, nil
}

// Storage returns slot of addr after block number.
func (r *Reference) Storage(ctx context.Context, number uint64, addr common.Address, slot common.Hash) (common.Hash, error) {
	var v common.Hash
	if err := r.call(ctx, &v, "eth_getStorageAt", addr, slot, hexutil.Uint64(number)); err != nil {
		return common.Hash{}, fmt.Errorf("reference storage at block %d: %w", number, err)
	}
	return v, nil
}

// Nonce returns the nonce of addr after block number.
func (r *Reference) Nonce(ctx context.Context, number uint64, addr common.Address) (uint64, error) {
	var n hexutil.Uint64
	if err := r.call(ctx, &n, "eth_getTransactionCount", addr, hexutil.Uint64(number)); err != nil {
		return 0, fmt.Errorf("reference nonce at block %d: %w", number, err)
	}
	return uint64(n), nil
}

// Receipts returns the receipts of block number.
func (r *Reference) Receipts(ctx context.Context, number uint64) (types.Receipts, error) {
	var rs types.Receipts
	if err := r.call(ctx, &rs, "eth_getBlockReceipts", hexutil.Uint64(number)); err != nil {
		return nil, fmt.Errorf("reference receipts of block %d: %w", number, err)
	}
	return rs, nil
}

// TipConfig is a tip check of one network.
type TipConfig struct {
	// Chain is the network's chain config, with its EEZ section.
	Chain     *chain.Config
	L1        l1.ChainReader
	Blobs     l1.BlobSource
	Reference *Reference
	// Settlements is the number of the newest settlements derived.
	Settlements int
	Logger      log.Logger
}

// TipResult is the range a tip check derived.
type TipResult struct {
	// Start is the settled block derivation started after.
	Start uint64
	// Head is the last block derived.
	Head     uint64
	HeadHash common.Hash
	// Interim reports a head with a prefix of the transactions of the
	// reference's block: a later settlement appends the rest.
	Interim bool
}

// Tip derives the newest settlements of a network with the follower, from
// the reference's block of the settlement before them, and checks every
// block it builds against the reference's: same parent, header inputs and
// transactions, and an execution on the reference's witness that reaches
// the reference's state root. A Sync block a later settlement appends to is
// built first from a prefix of the reference's transactions, on the same
// witness; derivation requires its hash to be the one L1 settled.
func Tip(ctx context.Context, cfg TipConfig) (*TipResult, error) {
	l2, ok := cfg.Chain.L2.(*config.L2Config)
	if !ok {
		return nil, fmt.Errorf("chain %s is not an EEZ network", cfg.Chain.ChainName)
	}
	if cfg.Settlements < 1 {
		return nil, errors.New("tip check of no settlement")
	}
	start, err := tipStart(ctx, cfg.L1, l2, cfg.Reference, cfg.Settlements)
	if err != nil {
		return nil, err
	}
	engine, err := eezrules.New(cfg.Chain)
	if err != nil {
		return nil, err
	}
	c := &refChain{ref: cfg.Reference, config: cfg.Chain, engine: engine, blocks: map[uint64]*types.Block{}, receipts: map[common.Hash]types.Receipts{}}
	head, err := c.ref.Block(ctx, start)
	if err != nil {
		return nil, err
	}
	if head == nil {
		return nil, fmt.Errorf("reference does not serve settled block %d", start)
	}
	c.blocks[start], c.head = head, head.Header()
	logger := cfg.Logger
	if logger == nil {
		logger = log.Root()
	}
	f, err := follower.New(cfg.L1, c, cfg.Chain, follower.Config{
		Poll:          time.Second,
		FinalityEvery: 1,
		ReorgDepth:    l1.DefaultReorgDepth,
		Retry:         time.Second,
		MaxRetry:      time.Second,
		BootAttempts:  1,
		Blobs:         cfg.Blobs,
	}, logger)
	if err != nil {
		return nil, err
	}
	if err := f.Boot(ctx); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.built == 0 {
		return nil, fmt.Errorf("no block derived after settled block %d", start)
	}
	return &TipResult{Start: start, Head: c.head.Number.Uint64(), HeadHash: c.head.Hash(), Interim: c.interim != nil}, nil
}

// tipStart returns the block the settlement before the newest n of the
// rollup settled. A settlement's last root is the block it settled; the
// interim roots before it are blocks no node keeps, and an anchor-only
// settlement logs its current root again, so each root the reference holds
// counts once.
func tipStart(ctx context.Context, reader l1.ChainReader, l2 *config.L2Config, ref *Reference, n int) (uint64, error) {
	head, err := reader.Head(ctx)
	if err != nil {
		return 0, err
	}
	skip := n
	counted := map[common.Hash]bool{}
	r, err := deriver.FindResumePoint(ctx, reader, l2.Registry, l2.RollupID, l2.RegistryDeployBlock, head.Number,
		func(ctx context.Context, root common.Hash) (uint64, bool, error) {
			if counted[root] {
				return 0, false, nil
			}
			number, ok, err := ref.Number(ctx, root)
			if err != nil || !ok {
				return 0, false, err
			}
			counted[root] = true
			if skip > 0 {
				skip--
				return 0, false, nil
			}
			return number, true, nil
		})
	if err != nil {
		return 0, err
	}
	if r == nil {
		return 0, fmt.Errorf("fewer than %d settlements of rollup %d whose block the reference holds", n+1, l2.RollupID)
	}
	return r.LastL2Block, nil
}

var errTipUnsupported = errors.New("not supported by a tip check")

// refChain is a deriver.Chain whose blocks are the reference's up to its
// head, which may be an interim block. Extend accepts only the reference's
// next block or a prefix of it.
type refChain struct {
	ref    *Reference
	config *chain.Config
	engine rules.Engine

	mu       sync.Mutex
	blocks   map[uint64]*types.Block
	receipts map[common.Hash]types.Receipts
	head     *types.Header
	final    common.Hash
	built    int
	// interim is the head when it holds a prefix of the reference's block;
	// a resumed settlement rebuilds it on its parent.
	interim *types.Block
}

var _ deriver.Chain = (*refChain)(nil)

// block returns the canonical block at number, nil above the head.
func (c *refChain) block(ctx context.Context, number uint64) (*types.Block, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if number > c.head.Number.Uint64() {
		return nil, nil
	}
	if b, ok := c.blocks[number]; ok {
		return b, nil
	}
	b, err := c.ref.Block(ctx, number)
	if err != nil {
		return nil, err
	}
	if b == nil {
		return nil, fmt.Errorf("reference does not serve block %d", number)
	}
	c.blocks[number] = b
	return b, nil
}

func (c *refChain) byHash(ctx context.Context, hash common.Hash) (*types.Block, error) {
	c.mu.Lock()
	interim := c.interim
	c.mu.Unlock()
	if interim != nil && interim.Hash() == hash {
		return interim, nil
	}
	number, ok, err := c.ref.Number(ctx, hash)
	if err != nil || !ok {
		return nil, err
	}
	b, err := c.block(ctx, number)
	if err != nil || b == nil || b.Hash() != hash {
		return nil, err
	}
	return b, nil
}

func (c *refChain) Head(context.Context) (*types.Header, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return types.CopyHeader(c.head), nil
}

func (c *refChain) HeaderByNumber(ctx context.Context, number uint64) (*types.Header, error) {
	b, err := c.block(ctx, number)
	if err != nil || b == nil {
		return nil, err
	}
	return b.Header(), nil
}

func (c *refChain) HeaderByHash(ctx context.Context, hash common.Hash) (*types.Header, error) {
	b, err := c.byHash(ctx, hash)
	if err != nil || b == nil {
		return nil, err
	}
	return b.Header(), nil
}

func (c *refChain) BlockByNumber(ctx context.Context, number uint64) (*types.Block, error) {
	return c.block(ctx, number)
}

func (c *refChain) CanonicalHash(ctx context.Context, number uint64) (common.Hash, bool, error) {
	// The finalized block is the parent of the settled start, which a
	// replay need not fetch.
	c.mu.Lock()
	child, ok := c.blocks[number+1]
	_, own := c.blocks[number]
	ok = ok && !own && number < c.head.Number.Uint64()
	c.mu.Unlock()
	if ok {
		return child.ParentHash(), true, nil
	}
	b, err := c.block(ctx, number)
	if err != nil || b == nil {
		return common.Hash{}, false, err
	}
	return b.Hash(), true, nil
}

func (c *refChain) CanonicalNumber(ctx context.Context, hash common.Hash) (uint64, bool, error) {
	b, err := c.byHash(ctx, hash)
	if err != nil || b == nil {
		return 0, false, err
	}
	return b.NumberU64(), true, nil
}

// below fails a state read above the head or after an interim block: every
// other block up to the head is the reference's, so the reference's state is
// the chain's.
func (c *refChain) below(number uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if number > c.head.Number.Uint64() {
		return fmt.Errorf("state after block %d, above the head %d", number, c.head.Number.Uint64())
	}
	if c.interim != nil && number == c.interim.NumberU64() {
		return fmt.Errorf("state after interim block %d, which the reference does not hold", number)
	}
	return nil
}

func (c *refChain) Nonce(ctx context.Context, number uint64, addr common.Address) (uint64, error) {
	if err := c.below(number); err != nil {
		return 0, err
	}
	return c.ref.Nonce(ctx, number, addr)
}

func (c *refChain) Storage(ctx context.Context, number uint64, addr common.Address, slot common.Hash) (common.Hash, error) {
	if err := c.below(number); err != nil {
		return common.Hash{}, err
	}
	return c.ref.Storage(ctx, number, addr, slot)
}

func (c *refChain) Receipts(ctx context.Context, block *types.Block) (types.Receipts, error) {
	c.mu.Lock()
	rs, ok := c.receipts[block.Hash()]
	c.mu.Unlock()
	if ok {
		return rs, nil
	}
	return c.ref.Receipts(ctx, block.NumberU64())
}

// Extend accepts the reference's block after the head when derivation built
// the same one: same parent, header inputs and transactions, and an
// execution of it on the reference's witness reaching its state root. A
// prefix of the reference's transactions builds an interim block on that
// witness, which a resumed settlement rebuilds on the same parent.
func (c *refChain) Extend(ctx context.Context, parent *types.Header, in deriver.HeaderInputs, txs []types.Transaction, _, finalized common.Hash) (*types.BlockWithReceipts, error) {
	c.mu.Lock()
	head, open := c.head, c.interim
	c.mu.Unlock()
	resumes := open != nil && in.Number == open.NumberU64() && parent.Hash() == open.ParentHash()
	if parent.Hash() != head.Hash() && !resumes {
		return nil, fmt.Errorf("%w: block %d built on %x, not on the head %d %x", ErrTipMismatch, in.Number, parent.Hash(), head.Number.Uint64(), head.Hash())
	}
	ref, err := c.ref.Block(ctx, in.Number)
	if err != nil {
		return nil, err
	}
	if ref == nil {
		return nil, fmt.Errorf("reference does not serve block %d", in.Number)
	}
	refTxs := ref.Transactions()
	if err := sameBlock(ref.HeaderNoCopy(), refTxs[:min(len(txs), len(refTxs))], in, txs); err != nil {
		return nil, fmt.Errorf("%w: block %d: %w", ErrTipMismatch, in.Number, err)
	}
	w, err := c.ref.Witness(ctx, in.Number)
	if err != nil {
		return nil, err
	}
	var interim *types.Block
	var res *stateless.Result
	if len(txs) < len(refTxs) {
		interim, res, err = stateless.Prefix(c.config, c.engine, ref, w, len(txs))
	} else {
		res, err = stateless.Verify(c.config, c.engine, ref, w)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: block %d: %w", ErrTipMismatch, in.Number, err)
	}
	block := cmp.Or(interim, ref)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.blocks[in.Number], c.receipts[block.Hash()] = block, res.Receipts
	c.head, c.final, c.interim = block.Header(), finalized, interim
	c.built++
	return &types.BlockWithReceipts{Block: block, Receipts: res.Receipts}, nil
}

// sameBlock names the header inputs of h and the transactions refTxs that
// are not in and txs.
func sameBlock(h *types.Header, refTxs []types.Transaction, in deriver.HeaderInputs, txs []types.Transaction) error {
	var diff []string
	if h.ParentHash != in.ParentHash {
		diff = append(diff, fmt.Sprintf("parent %x, reference %x", in.ParentHash, h.ParentHash))
	}
	if h.Time != in.Time {
		diff = append(diff, fmt.Sprintf("time %d, reference %d", in.Time, h.Time))
	}
	if h.Coinbase != in.Coinbase {
		diff = append(diff, fmt.Sprintf("coinbase %x, reference %x", in.Coinbase, h.Coinbase))
	}
	if !bytes.Equal(h.Extra, in.Extra) {
		diff = append(diff, fmt.Sprintf("extraData %x, reference %x", in.Extra, h.Extra))
	}
	if h.GasLimit != in.GasLimit {
		diff = append(diff, fmt.Sprintf("gas limit %d, reference %d", in.GasLimit, h.GasLimit))
	}
	if h.MixDigest != in.MixDigest {
		diff = append(diff, fmt.Sprintf("mixHash %x, reference %x", in.MixDigest, h.MixDigest))
	}
	if len(refTxs) != len(txs) {
		diff = append(diff, fmt.Sprintf("%d transactions, reference %d", len(txs), len(refTxs)))
	}
	for i := range min(len(txs), len(refTxs)) {
		same, err := sameTx(txs[i], refTxs[i])
		if err != nil {
			return fmt.Errorf("transaction %d: %w", i, err)
		}
		if !same {
			diff = append(diff, fmt.Sprintf("transaction %d %x, reference %x", i, txs[i].Hash(), refTxs[i].Hash()))
			break
		}
	}
	if len(diff) > 0 {
		return errors.New(strings.Join(diff, "; "))
	}
	return nil
}

// sameTx reports whether derived is ref. Derivation gives native
// transactions the cap; the block binds them to the gas left at their
// position, which execution on the witness checks.
func sameTx(derived, ref types.Transaction) (bool, error) {
	if derived.Hash() == ref.Hash() {
		return true, nil
	}
	var a, b bytes.Buffer
	if err := derived.MarshalBinary(&a); err != nil {
		return false, err
	}
	if err := ref.MarshalBinary(&b); err != nil {
		return false, err
	}
	return protocol.SameUpToNativeGas(a.Bytes(), b.Bytes())
}

func (c *refChain) ForkChoice(ctx context.Context, head, _, finalized common.Hash) error {
	b, err := c.byHash(ctx, head)
	if err != nil {
		return err
	}
	if b == nil {
		return fmt.Errorf("%w: fork choice of %x, not a block of the chain", ErrTipMismatch, head)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.head, c.final = b.Header(), finalized
	return nil
}

func (c *refChain) Finalized(context.Context) (common.Hash, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.final, nil
}

func (c *refChain) Assemble(context.Context, deriver.HeaderInputs, []types.Transaction) (*types.BlockWithReceipts, error) {
	return nil, errTipUnsupported
}

func (c *refChain) Build(context.Context, deriver.HeaderInputs, txnprovider.TxnProvider, common.Hash, common.Hash) (*types.BlockWithReceipts, error) {
	return nil, errTipUnsupported
}

func (c *refChain) Propose(context.Context, deriver.HeaderInputs, txnprovider.TxnProvider) (*types.BlockWithReceipts, error) {
	return nil, errTipUnsupported
}

func (c *refChain) Insert(context.Context, []*types.Block) error { return errTipUnsupported }

func (c *refChain) Import(context.Context, *types.Block, execmodule.BlockStateView) error {
	return errTipUnsupported
}
