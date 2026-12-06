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

// Package snapread reads blocks, receipts and logs straight from the snapshot files of a datadir,
// with no node and no state.
package snapread

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	kv2 "github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

var logIndexIIs = []kv.InvertedIdx{kv.LogAddrIdx, kv.LogTopicIdx}

type Options struct {
	Dirs datadir.Dirs
	// Snap.ChainName is needed only when block 0 is the genesis of more than one known chain.
	Snap              ethconfig.BlocksFreezing
	DBReadConcurrency int
}

// Served is what the files cover without a gap, from block 0 on.
type Served struct {
	Head     *types.Header // the last block served
	Receipts bool          // receipts are served up to Head
	LogIndex bool          // the log index is served up to Head
}

// Reader holds a datadir's files open. Its DB serves what RPC reads from the database - block 0,
// the chain config, the head - from a throwaway in-memory database, and refuses every read that
// would need state.
type Reader struct {
	DB     *temporal.DB
	Blocks *freezeblocks.BlockReader
	Spec   chainspec.Spec

	snapshots *blocksnapshots.RoSnapshots
	txNums    rawdbv3.TxNumsReader
	mu        sync.RWMutex
	served    Served
	closeOnce sync.Once
	closers   []func()
}

// Served is what the files the reader has open cover.
func (r *Reader) Served() Served {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.served
}

// Reopen serves the files that arrived in the datadir since it was opened. A read already begun
// keeps the files and head it began with.
func (r *Reader) Reopen(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.snapshots.OpenFolder(); err != nil {
		return err
	}
	if err := r.DB.OpenStateSnapshots(ctx); err != nil {
		return err
	}
	return r.refresh(ctx)
}

// refresh serves what the open files cover: RPC reads the head from the database, and every
// state read beyond them is refused, as it would answer as if the state were empty.
func (r *Reader) refresh(ctx context.Context) error {
	served, err := servedRange(ctx, r.DB, r.Blocks)
	if err != nil {
		return err
	}
	err = r.DB.Update(ctx, func(tx kv.RwTx) error { return writeHead(tx, served.Head) })
	if err != nil {
		return err
	}
	readableIIs := []kv.InvertedIdx{kv.RCacheHistoryIdx}
	if served.LogIndex {
		readableIIs = append(readableIIs, logIndexIIs...)
	}
	r.DB.Restrict([]kv.Domain{kv.RCacheDomain}, readableIIs)
	r.served = served
	return nil
}

func (r *Reader) Close() {
	r.closeOnce.Do(func() {
		for _, closeFn := range slices.Backward(r.closers) {
			closeFn()
		}
	})
}

// Open locks the datadir, builds the block indexes it lacks and opens its block segments and,
// if present, its receipt cache and log indexes.
func Open(ctx context.Context, opts Options, logger log.Logger) (_ *Reader, err error) {
	r := &Reader{}
	defer func() {
		if err != nil {
			r.Close()
		}
	}()

	_, lock, err := opts.Dirs.MustFlock()
	if err != nil {
		return nil, err
	}
	r.closers = append(r.closers, func() { _ = lock.Close() })
	err = dbstate.CheckSnapshotsCompatibility(opts.Dirs)
	if err != nil {
		return nil, err
	}
	state, removeState, err := stateDirs(opts.Dirs, logger)
	if err != nil {
		return nil, err
	}
	r.closers = append(r.closers, removeState)

	// The block files are read before the chain is known; only the merge limits depend on its name.
	snapCfg := opts.Snap
	snapCfg.ProduceE2 = true // lets BuildMissedIndices build
	allSnapshots := blocksnapshots.NewRoSnapshots(snapCfg, opts.Dirs.Snap, logger)
	r.closers = append(r.closers, allSnapshots.Close)
	allSnapshots.DownloadComplete()
	err = allSnapshots.OpenFolder()
	if err != nil {
		return nil, err
	}
	err = buildBlockIndexes(ctx, allSnapshots, opts.Dirs, logger)
	if err != nil {
		return nil, err
	}
	r.snapshots = allSnapshots
	r.Blocks = freezeblocks.NewBlockReader(allSnapshots)
	r.txNums = newHeldTxNums(r.Blocks)
	view := allSnapshots.View()
	genesis, err := r.Blocks.HeaderFromView(view, 0)
	view.Close()
	if err != nil {
		return nil, err
	}
	switch {
	case genesis != nil:
		r.Spec, err = chainSpec(opts.Snap.ChainName, genesis.Hash())
	case opts.Snap.ChainName != "":
		// Segments of a block range: the chain is taken on trust and block 0 is never served.
		r.Spec, err = chainspec.ChainSpecByName(opts.Snap.ChainName)
	default:
		err = errors.New("block segments do not hold block 0, which identifies the chain: name it")
	}
	if err != nil {
		return nil, err
	}

	rawDB, err := kv2.New(dbcfg.ChainDB, logger).InMem("").RoTxsLimiter(semaphore.NewWeighted(int64(opts.DBReadConcurrency))).Open(ctx)
	if err != nil {
		return nil, err
	}
	r.closers = append(r.closers, rawDB.Close)
	if genesis != nil {
		err = rawDB.Update(ctx, func(tx kv.RwTx) error { return writeGenesis(tx, r.Spec, genesis) })
		if err != nil {
			return nil, err
		}
	}

	statecfg.EnableHistoricalRCache()
	erigonDBSettings, err := dbstate.ResolveErigonDBSettings(state, logger, true)
	if err != nil {
		return nil, err
	}
	agg, err := dbstate.New(state).Logger(logger).WithErigonDBSettings(erigonDBSettings).Open(ctx)
	if err != nil {
		return nil, fmt.Errorf("create aggregator: %w", err)
	}
	r.closers = append(r.closers, agg.Close)
	if r.DB, err = temporal.New(rawDB, agg, allSnapshots); err != nil {
		return nil, err
	}
	err = r.DB.OpenStateSnapshots(ctx)
	if err != nil {
		return nil, err
	}

	err = r.refresh(ctx)
	if err != nil {
		return nil, err
	}
	return r, nil
}

// buildBlockIndexes builds the indexes the block segments lack beside them, as a node does: peers
// share only the segments. The indexes do not depend on the chain, which is known only once block 0
// can be read through them.
func buildBlockIndexes(ctx context.Context, snapshots *blocksnapshots.RoSnapshots, dirs datadir.Dirs, logger log.Logger) error {
	if _, err := snaptype.LoadSalt(dirs.Snap, true, logger); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp("", "snapread-indexes-")
	if err != nil {
		return err
	}
	defer func() { _ = dir.RemoveAll(tmp) }()
	dirs.Tmp = tmp
	return snapshots.BuildMissedIndices(ctx, "[snapread]", nil, dirs, nil, logger)
}

// stateDirs is where the receipt cache and log indexes are read from: the ones imported from era1,
// else a node's own, else an empty directory removed on close, which serves blocks only.
// A directory counts once its state salt exists, as the files cannot be read without it, and then
// needs its settings too: a guessed step size would misplace every file.
func stateDirs(dirs datadir.Dirs, logger log.Logger) (datadir.Dirs, func(), error) {
	era := dirs.EraReceipts()
	for _, d := range []*datadir.Dirs{&era, &dirs} {
		salted, err := dir.FileExist(filepath.Join(d.Snap, "salt-state.txt"))
		if err != nil {
			return datadir.Dirs{}, nil, err
		}
		if !salted {
			continue
		}
		settings := filepath.Join(d.Snap, dbstate.ERIGONDB_SETTINGS_FILE)
		if ok, err := dir.FileExist(settings); err != nil || !ok {
			return datadir.Dirs{}, nil, errors.Join(err, fmt.Errorf("%s is missing: the state files' step size is unknown", settings))
		}
		return *d, func() {}, nil
	}
	tmp, err := os.MkdirTemp("", "snapread-state-")
	if err != nil {
		return datadir.Dirs{}, nil, err
	}
	empty := datadir.New(tmp)
	if _, err := dbstate.GetStateIndicesSalt(empty, true, logger); err != nil {
		_ = dir.RemoveAll(tmp)
		return datadir.Dirs{}, nil, err
	}
	return empty, func() { _ = dir.RemoveAll(tmp) }, nil
}

// chainSpec returns the chain the block files belong to: chainName checked against their block 0,
// or the one chain whose genesis that block is.
func chainSpec(chainName string, genesis common.Hash) (chainspec.Spec, error) {
	if chainName != "" {
		spec, err := chainspec.ChainSpecByName(chainName)
		if err != nil {
			return chainspec.Spec{}, err
		}
		if spec.GenesisHash != genesis {
			return chainspec.Spec{}, fmt.Errorf("block segments start at %x, not at the %s genesis %x", genesis, chainName, spec.GenesisHash)
		}
		return spec, nil
	}
	switch specs := chainspec.ChainSpecsByGenesisHash(genesis); len(specs) {
	case 0:
		return chainspec.Spec{}, fmt.Errorf("block 0 %x is not the genesis of a known chain", genesis)
	case 1:
		return specs[0], nil
	default:
		return chainspec.Spec{}, fmt.Errorf("block 0 %x is the genesis of %d known chains: pass --chain", genesis, len(specs))
	}
}

// writeGenesis writes block 0, taken from the segments so that no genesis state has to be computed.
// RPC reads block 0 from the database only.
func writeGenesis(tx kv.RwTx, spec chainspec.Spec, header *types.Header) error {
	_, withdrawals := genesiswrite.GenesisWithoutStateToBlock(spec.Genesis)
	return genesiswrite.WriteGenesisBesideState(types.NewBlock(header, nil, nil, nil, withdrawals, nil), tx, spec.Genesis)
}

// servedRange works out the last block to serve: the last frozen block, lowered to the last block
// rcache fully covers.
func servedRange(ctx context.Context, db *temporal.DB, br *freezeblocks.BlockReader) (served Served, err error) {
	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return served, err
	}
	defer tx.Rollback()

	lastBlock := br.FrozenBlocks()
	if lastBlock == 0 {
		return served, errors.New("no indexed block segments found")
	}
	txNums := br.TxnumReader()
	lastBlockEnd, err := txNums.Max(ctx, tx, lastBlock)
	if err != nil {
		return served, err
	}
	rcacheEnd, err := rcacheHistoryEnd(tx)
	if err != nil {
		return served, err
	}
	firstBlock, err := br.MinimumBlockAvailable(ctx, tx)
	if err != nil {
		return served, err
	}
	frontier, receipts, err := receiptsFrontier(firstBlock, lastBlock, lastBlockEnd, rcacheEnd, func(txNum uint64) (uint64, error) {
		block, ok, findErr := txNums.FindBlockNum(ctx, tx, txNum)
		if findErr == nil && !ok {
			// txNum is at most lastBlockEnd, so no block holding it means it precedes the segments.
			return firstBlock, nil
		}
		return block, findErr
	})
	if err != nil {
		return served, err
	}
	frontierEnd, err := txNums.Max(ctx, tx, frontier)
	if err != nil {
		return served, err
	}
	head, err := br.HeaderByNumber(ctx, tx, frontier)
	if err != nil {
		return served, err
	}
	if head == nil {
		return served, fmt.Errorf("header %d not found in block segments", frontier)
	}
	aggTx := tx.AggTx().(*dbstate.AggregatorRoTx)
	logIndex := true
	for _, ii := range logIndexIIs {
		// An index read finds nothing, rather than fails, before, between and after the files.
		from, to := contiguousRange(aggTx.DbgII(ii).Files())
		logIndex = logIndex && from == 0 && to > frontierEnd
	}
	return Served{Head: head, Receipts: receipts, LogIndex: logIndex}, nil
}

// writeHead records head as the execution progress and the head header, which is what RPC
// resolves "latest" and the current header against.
func writeHead(tx kv.RwTx, head *types.Header) error {
	if err := rawdb.WriteHeader(tx, head); err != nil {
		return err
	}
	if err := rawdb.WriteHeadHeaderHash(tx, head.Hash()); err != nil {
		return err
	}
	return stages.SaveStageProgress(tx, stages.Execution, head.Number.Uint64())
}

// contiguousRange returns the txNums [from, to) the files hold without a gap, from the first file on.
func contiguousRange(files kv.VisibleFiles) (from, to uint64) {
	if len(files) == 0 {
		return 0, 0
	}
	from, to = files[0].StartRootNum(), files[0].EndRootNum()
	for _, f := range files[1:] {
		if f.StartRootNum() != to {
			break
		}
		to = f.EndRootNum()
	}
	return from, to
}

// rcacheHistoryEnd returns the txNum below which receipts are served from rcache history.
// Receipts are read with HistorySeek(txNum+1), which needs a later write of the key, so the bound
// is the last recorded write rather than the end of the files: the domain holds a single key and
// its file usually spans the whole chain.
func rcacheHistoryEnd(tx kv.TemporalTx) (uint64, error) {
	files := tx.AggTx().(*dbstate.AggregatorRoTx).DbgHistoryII(kv.RCacheDomain).Files()
	_, end := contiguousRange(files)
	if end == 0 {
		return 0, nil
	}
	it, err := tx.IndexRange(kv.RCacheHistoryIdx, rawtemporaldb.ReceiptCacheKey, int(end-1), 0, order.Desc, 1)
	if err != nil {
		return 0, err
	}
	defer it.Close()
	if !it.HasNext() {
		return 0, nil
	}
	return it.Next()
}

// receiptsFrontier returns the last block whose receipts all lie below rcacheEnd, capped at
// lastBlock, of the segments [firstBlock, lastBlock]. A block's last txNum is its block-end system tx, which has no receipt, so the last
// covered block is the one before the block holding rcacheEnd+1. receipts is false when no block
// is covered; the frontier then stays at lastBlock and receipt reads fail.
func receiptsFrontier(firstBlock, lastBlock, lastBlockEnd, rcacheEnd uint64, blockOf func(txNum uint64) (uint64, error)) (frontier uint64, receipts bool, err error) {
	if rcacheEnd >= lastBlockEnd {
		return lastBlock, true, nil
	}
	firstUncovered, err := blockOf(rcacheEnd + 1)
	if err != nil {
		return 0, false, err
	}
	if firstUncovered <= firstBlock {
		return lastBlock, false, nil
	}
	return firstUncovered - 1, true, nil
}
