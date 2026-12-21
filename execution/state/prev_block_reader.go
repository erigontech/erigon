package state

import (
	"github.com/erigontech/erigon/common"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/execution/types/accounts"
)

// PrevBlockReader is a per-worker committed-base reader whose prev-block chain is
// swapped per task via SetBlock, so one long-lived reader serves every block: it
// holds a stable raw base and layers the finalized-but-not-yet-committed prior
// blocks in front of it for the task's block. The IBS holds one stable
// PrevBlockReader, so switching blocks never rebuilds it.
type PrevBlockReader struct {
	base  StateReader
	reg   *PrevBlockList
	chain StateReader
}

func NewPrevBlockReader(base StateReader, reg *PrevBlockList) *PrevBlockReader {
	return &PrevBlockReader{base: base, reg: reg, chain: base}
}

// HistoryReader is a reader of history at a set txNum. ReadsHistory marks it, so a latest-state reader that has
// SetTxNum and GetTxNum never matches.
type HistoryReader interface {
	HistoricalStateReader
	ReadsHistory()
}

// HistoryReaderOf returns r, or the base under a PrevBlockReader, when it reads history at a set txNum.
func HistoryReaderOf(r StateReader) (HistoryReader, bool) {
	if pr, ok := r.(*PrevBlockReader); ok {
		r = pr.base
	}
	h, ok := r.(HistoryReader)
	return h, ok
}

// PrevBlockBase wraps raw with the prev-block layers for a block known at
// construction — for readers built fresh per block rather than reused per worker.
// Returns raw unchanged when there are no prior blocks to layer.
func PrevBlockBase(raw StateReader, list *PrevBlockList, blockNum uint64) StateReader {
	if list == nil {
		return raw
	}
	return layerVersionMaps(raw, list.Before(blockNum))
}

// PrevBlockBaseTxNum is PrevBlockBase keyed by txNum: it layers every finished-
// but-uncommitted block whose block-end txNum is < txNum. Matches the per-tx
// apply, so a reader positioned at txNum needs no blockNum.
func PrevBlockBaseTxNum(raw StateReader, list *PrevBlockList, txNum uint64) StateReader {
	if list == nil {
		return raw
	}
	return layerVersionMaps(raw, list.BeforeTxNum(txNum))
}

// SetBlock re-layers the prev-block for the block a task belongs to: the finalized
// maps of blocks < blockNum in front of the raw base. Committed (dropped) blocks
// are already gone from the registry, so the chain is at most window-deep.
func (o *PrevBlockReader) SetBlock(blockNum uint64) {
	o.chain = layerVersionMaps(o.base, o.reg.Before(blockNum))
}

func (o *PrevBlockReader) ReadAccountByPlainAddr(address common.Address) (*accounts.Account, error) {
	return o.ReadAccountData(accounts.InternAddress(address))
}

func (o *PrevBlockReader) HasAccount(address common.Address) (bool, error) {
	acc, err := o.ReadAccountByPlainAddr(address)
	return acc != nil, err
}

func (o *PrevBlockReader) ReadAccountData(a accounts.Address) (*accounts.Account, error) {
	return o.chain.ReadAccountData(a)
}

func (o *PrevBlockReader) ReadAccountDataForDebug(a accounts.Address) (*accounts.Account, error) {
	return o.chain.ReadAccountDataForDebug(a)
}

func (o *PrevBlockReader) ReadAccountStorage(a accounts.Address, k accounts.StorageKey) (uint256.Int, bool, error) {
	return o.chain.ReadAccountStorage(a, k)
}

func (o *PrevBlockReader) ReadAccountStorageForWrite(a accounts.Address, k accounts.StorageKey) (uint256.Int, bool, error) {
	return readAccountStorageForWrite(o.chain, a, k)
}

// ReadAccountCodeSegmentTo reads a segment only when no prior block is layered over the base reader.
func (o *PrevBlockReader) ReadAccountCodeSegmentTo(a accounts.Address, from uint64, dst []byte) (bool, error) {
	if segmentReader, ok := o.chain.(codeSegmentReader); ok {
		return segmentReader.ReadAccountCodeSegmentTo(a, from, dst)
	}
	return false, nil
}

func (o *PrevBlockReader) ReadAccountCode(a accounts.Address) ([]byte, error) {
	return o.chain.ReadAccountCode(a)
}

func (o *PrevBlockReader) ReadAccountCodeSize(a accounts.Address) (int, error) {
	return o.chain.ReadAccountCodeSize(a)
}

func (o *PrevBlockReader) ReadAccountIncarnation(a accounts.Address) (uint64, error) {
	return o.chain.ReadAccountIncarnation(a)
}
func (o *PrevBlockReader) SetTrace(v bool, prefix string) { o.chain.SetTrace(v, prefix) }
func (o *PrevBlockReader) Trace() bool                    { return o.chain.Trace() }
func (o *PrevBlockReader) TracePrefix() string            { return o.chain.TracePrefix() }
