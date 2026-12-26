package blockreplay

import (
	"context"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

// memBlockReader is a DB-free dbservices.FullBlockReader backed by a captured
// fixture. Only BlockWithSenders, Header, and FrozenBlocks are exercised at
// replay time; everything else is a zero-value stub.
type memBlockReader struct {
	blocks    map[uint64]*types.Block
	senders   map[uint64][]common.Address
	byHash    map[common.Hash]*types.Block
	lo, hi    uint64 // contiguous block range [lo..hi]
	parent    *types.Header
	parentN   uint64
	ancestors map[uint64]common.Hash // block number -> hash (BLOCKHASH range)
}

func NewMemBlockReader(fx *Fixture) (dbservices.FullBlockReader, error) {
	block, err := fx.Block()
	if err != nil {
		return nil, err
	}
	parent, err := fx.ParentHeader()
	if err != nil {
		return nil, err
	}
	ancestors := make(map[uint64]common.Hash, len(fx.Ancestors))
	for n, h := range fx.Ancestors {
		ancestors[n] = common.Hash(h)
	}
	return newMemBlockReader([]*types.Block{block}, [][]common.Address{fx.SendersList()}, parent, ancestors)
}

// NewMemBlockReaderRange serves a contiguous ascending run of blocks.
func NewMemBlockReaderRange(fx *RangeFixture) (dbservices.FullBlockReader, error) {
	blocks := make([]*types.Block, len(fx.Blocks))
	senders := make([][]common.Address, len(fx.Blocks))
	for i, b := range fx.Blocks {
		blk, err := b.Block()
		if err != nil {
			return nil, err
		}
		blocks[i] = blk
		senders[i] = b.SendersList()
	}
	parent, err := fx.Blocks[0].ParentHeader()
	if err != nil {
		return nil, err
	}
	ancestors := make(map[uint64]common.Hash, len(fx.Blocks[0].Ancestors))
	for _, b := range fx.Blocks {
		for n, h := range b.Ancestors {
			ancestors[n] = common.Hash(h)
		}
	}
	return newMemBlockReader(blocks, senders, parent, ancestors)
}

func newMemBlockReader(blocks []*types.Block, senders [][]common.Address, parent *types.Header, ancestors map[uint64]common.Hash) (dbservices.FullBlockReader, error) {
	r := &memBlockReader{
		blocks:    make(map[uint64]*types.Block, len(blocks)),
		senders:   make(map[uint64][]common.Address, len(blocks)),
		byHash:    make(map[common.Hash]*types.Block, len(blocks)),
		parent:    parent,
		parentN:   blocks[0].NumberU64() - 1,
		ancestors: ancestors,
	}
	r.lo, r.hi = blocks[0].NumberU64(), blocks[len(blocks)-1].NumberU64()
	for i, b := range blocks {
		n := b.NumberU64()
		r.blocks[n] = b
		r.senders[n] = senders[i]
		r.byHash[b.Hash()] = b
	}
	return r, nil
}

// headerAt serves headers the BLOCKHASH walk needs: a nil header for a number in
// the walk range fails the lookup. For ancestors at or below the parent it returns
// a synthetic header carrying the right Number and the captured parent-hash link.
func (r *memBlockReader) headerAt(number uint64) *types.Header {
	switch {
	case number >= r.lo && number <= r.hi:
		return r.blocks[number].HeaderNoCopy()
	case number == r.parentN:
		return r.parent
	case number < r.parentN:
		h := &types.Header{Number: *uint256.NewInt(number)}
		if prev, ok := r.ancestors[number-1]; ok {
			h.ParentHash = prev
		}
		return h
	default:
		return nil
	}
}

func (r *memBlockReader) has(number uint64) bool { return number >= r.lo && number <= r.hi }

// --- HeaderReader ---

func (r *memBlockReader) Header(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (*types.Header, error) {
	return r.headerAt(blockNum), nil
}

func (r *memBlockReader) HeaderByNumber(ctx context.Context, tx kv.Getter, blockNum uint64) (*types.Header, error) {
	return r.headerAt(blockNum), nil
}

func (r *memBlockReader) HeaderByHash(ctx context.Context, tx kv.Getter, hash common.Hash) (*types.Header, error) {
	if b, ok := r.byHash[hash]; ok {
		return b.HeaderNoCopy(), nil
	}
	if r.parent.Hash() == hash {
		return r.parent, nil
	}
	return nil, nil
}

func (r *memBlockReader) HeaderNumber(ctx context.Context, tx kv.Getter, hash common.Hash) (*uint64, error) {
	if b, ok := r.byHash[hash]; ok {
		n := b.NumberU64()
		return &n, nil
	}
	if r.parent.Hash() == hash {
		n := r.parentN
		return &n, nil
	}
	return nil, nil
}

func (r *memBlockReader) ReadAncestor(db kv.Getter, hash common.Hash, number, ancestor uint64, maxNonCanonical *uint64) (common.Hash, uint64) {
	return common.Hash{}, 0
}

func (r *memBlockReader) HeadersRange(ctx context.Context, walker func(header *types.Header) error) error {
	return nil
}
func (r *memBlockReader) Integrity(ctx context.Context, tx kv.Getter) error { return nil }

// --- BlockReader ---

func (r *memBlockReader) BlockWithSenders(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (*types.Block, []common.Address, error) {
	if r.has(blockNum) {
		return r.blocks[blockNum], r.senders[blockNum], nil
	}
	return nil, nil, nil
}

func (r *memBlockReader) BlockWithSendersAndTxnHashes(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (*types.Block, []common.Address, error) {
	return r.BlockWithSenders(ctx, tx, hash, blockNum)
}

func (r *memBlockReader) BlockTxnHashes(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (*types.Block, []common.Hash, uint64, error) {
	if !r.has(blockNum) {
		return nil, nil, 0, nil
	}
	block, txnHashes, size := types.SplitTxnHashes(r.blocks[blockNum])
	return block, txnHashes, size, nil
}

func (r *memBlockReader) BlockByNumber(ctx context.Context, db kv.Tx, number uint64) (*types.Block, error) {
	if r.has(number) {
		return r.blocks[number], nil
	}
	return nil, nil
}

func (r *memBlockReader) BlockByHash(ctx context.Context, db kv.Tx, hash common.Hash) (*types.Block, error) {
	if b, ok := r.byHash[hash]; ok {
		return b, nil
	}
	return nil, nil
}
func (r *memBlockReader) CurrentBlock(db kv.Tx) (*types.Block, error) { return r.blocks[r.hi], nil }
func (r *memBlockReader) IterateFrozenBodies(tx kv.Getter, f func(blockNum, baseTxNum, txCount uint64) error) error {
	return nil
}

func (r *memBlockReader) MinimumBlockAvailable(ctx context.Context, tx kv.Tx) (uint64, error) {
	return 0, nil
}

// --- BodyReader ---

func (r *memBlockReader) BodyWithTransactions(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (*types.Body, error) {
	if r.has(blockNum) {
		return r.blocks[blockNum].Body(), nil
	}
	return nil, nil
}

func (r *memBlockReader) BodyWithRawTransactions(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (*types.RawBody, error) {
	if r.has(blockNum) {
		return r.blocks[blockNum].Body().BinaryRawBody()
	}
	return nil, nil
}

func (r *memBlockReader) BodyRlp(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (rlp.RawValue, error) {
	return nil, nil
}

func (r *memBlockReader) Body(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (*types.Body, uint32, error) {
	if r.has(blockNum) {
		b := r.blocks[blockNum].Body()
		return b, uint32(len(b.Transactions)), nil
	}
	return nil, 0, nil
}

func (r *memBlockReader) CanonicalBodyForStorage(ctx context.Context, tx kv.Getter, blockNum uint64) (*types.BodyForStorage, error) {
	return nil, nil
}

func (r *memBlockReader) HasSenders(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (bool, error) {
	return r.has(blockNum), nil
}

func (r *memBlockReader) BlockForTxNum(ctx context.Context, tx kv.Tx, txNum uint64) (uint64, bool, error) {
	return 0, false, nil
}

// --- TxnReader ---

func (r *memBlockReader) TxnLookup(ctx context.Context, tx kv.Tx, txnHash common.Hash) (uint64, uint64, bool, error) {
	return 0, 0, false, nil
}

func (r *memBlockReader) TxnByIdxInBlock(ctx context.Context, tx kv.Getter, blockNum uint64, i int) (types.Transaction, bool, error) {
	if r.has(blockNum) && i >= 0 && i < len(r.blocks[blockNum].Transactions()) {
		return r.blocks[blockNum].Transactions()[i], true, nil
	}
	return nil, false, nil
}

func (r *memBlockReader) TxnHashByIdxInBlock(ctx context.Context, tx kv.Getter, blockNum, _ uint64, i int) (common.Hash, bool, error) {
	if r.has(blockNum) && i >= 0 && i < len(r.blocks[blockNum].Transactions()) {
		return r.blocks[blockNum].Transactions()[i].Hash(), true, nil
	}
	return common.Hash{}, false, nil
}

func (r *memBlockReader) RawTransactions(ctx context.Context, tx kv.Getter, fromBlock, toBlock uint64) ([][]byte, error) {
	return nil, nil
}
func (r *memBlockReader) FirstTxnNumNotInSnapshots(tx kv.Getter) uint64 { return 0 }

// --- CanonicalReader ---

func (r *memBlockReader) CanonicalHash(ctx context.Context, tx kv.Getter, blockNum uint64) (common.Hash, bool, error) {
	if r.has(blockNum) {
		return r.blocks[blockNum].Hash(), true, nil
	}
	if blockNum == r.parentN {
		return r.parent.Hash(), true, nil
	}
	return common.Hash{}, false, nil
}

func (r *memBlockReader) IsCanonical(ctx context.Context, tx kv.Getter, hash common.Hash, blockNum uint64) (bool, error) {
	return true, nil
}

func (r *memBlockReader) BadHeaderNumber(ctx context.Context, tx kv.Getter, hash common.Hash) (*uint64, error) {
	return nil, nil
}

// --- misc / freezing ---

func (r *memBlockReader) FrozenBlocks() uint64                { return 0 }
func (r *memBlockReader) FrozenBlocksInView(kv.Getter) uint64 { return 0 }

// HeadersRangeInView walks nothing: this reader serves from memory and holds no
// block files.
func (r *memBlockReader) HeadersRangeInView(kv.Getter, func(*types.Header) error) error { return nil }

func (r *memBlockReader) FrozenBlocksObserved() (uint64, bool)      { return 0, false }
func (r *memBlockReader) FrozenBorBlocks(align bool) uint64         { return 0 }
func (r *memBlockReader) FreezingCfg() ethconfig.BlocksFreezing     { return ethconfig.BlocksFreezing{} }
func (r *memBlockReader) CanPruneTo(currentBlockInDB uint64) uint64 { return 0 }
func (r *memBlockReader) Snapshots() dbservices.BlockSnapshots      { return nil }
func (r *memBlockReader) AllTypes() []snaptype.Type                 { return nil }
func (r *memBlockReader) TxnumReader() rawdbv3.TxNumsReader         { return rawdbv3.TxNums }

func (r *memBlockReader) IsFrozen(context.Context, uint64) (bool, error) { return false, nil }

func (r *memBlockReader) Ready(ctx context.Context) <-chan error {
	ch := make(chan error, 1)
	ch <- nil
	close(ch)
	return ch
}

var _ dbservices.FullBlockReader = (*memBlockReader)(nil)
