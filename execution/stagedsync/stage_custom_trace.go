// Copyright 2024 The Erigon Authors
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

package stagedsync

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/backup"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/execfinality"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

type CustomTraceCfg struct {
	db            kv.TemporalRwDB
	ExecArgs      *exec.ExecArgs
	maxReorgDepth uint64

	Produce Produce
	// Offline backfill writes metadata at block boundaries. Live execution
	// writes it only for real receipts, and startup preserves that layout.
	writeSystemReceiptMetadata bool
}
type Produce struct {
	ReceiptDomain bool
	RCacheDomain  bool
	LogAddr       bool
	LogTopic      bool
	TraceFrom     bool
	TraceTo       bool
}

func (p Produce) receiptDomains() []kv.Domain {
	var domains []kv.Domain
	if p.ReceiptDomain {
		domains = append(domains, kv.ReceiptDomain)
	}
	if p.RCacheDomain {
		domains = append(domains, kv.RCacheDomain)
	}
	return domains
}

func NewProduce(produceList []string) Produce {
	var produce Produce
	for _, p := range produceList {
		p = strings.TrimSpace(p)
		switch p {
		case kv.ReceiptDomain.String():
			produce.ReceiptDomain = true
		case kv.RCacheDomain.String():
			produce.RCacheDomain = true
		case kv.LogAddrIdx.String():
			produce.LogAddr = true
		case kv.LogTopicIdx.String():
			produce.LogTopic = true
		case kv.TracesFromIdx.String():
			produce.TraceFrom = true
		case kv.TracesToIdx.String():
			produce.TraceTo = true
		default:
			panic(fmt.Errorf("assert: unknown Produce %#v", p))
		}
	}
	return produce
}

func StageCustomTraceCfg(produce []string, db kv.TemporalRwDB, dirs datadir.Dirs, br dbservices.FullBlockReader,
	cc *chain.Config, engine rules.Engine,
	genesis *types.Genesis, syncCfg ethconfig.Sync,
) CustomTraceCfg {
	execArgs := &exec.ExecArgs{
		ChainDB:     db,
		BlockReader: br,
		ChainConfig: cc,
		Dirs:        dirs,
		Engine:      engine,
		Genesis:     genesis,
		Workers:     syncCfg.ExecWorkerCount,
	}
	return CustomTraceCfg{
		db:            db,
		ExecArgs:      execArgs,
		maxReorgDepth: syncCfg.MaxReorgDepth,
		Produce:       NewProduce(produce),
	}
}

func unalignProduced(agg *dbstate.Aggregator, produce Produce) (realign func()) {
	var undo []func()
	if produce.ReceiptDomain {
		undo = append(undo, agg.Unalign(kv.ReceiptDomain))
	}
	if produce.RCacheDomain {
		undo = append(undo, agg.Unalign(kv.RCacheDomain))
	}
	if produce.LogAddr {
		undo = append(undo, agg.UnalignIdx(kv.LogAddrIdx))
	}
	if produce.LogTopic {
		undo = append(undo, agg.UnalignIdx(kv.LogTopicIdx))
	}
	if produce.TraceFrom {
		undo = append(undo, agg.UnalignIdx(kv.TracesFromIdx))
	}
	if produce.TraceTo {
		undo = append(undo, agg.UnalignIdx(kv.TracesToIdx))
	}
	return func() {
		for _, f := range undo {
			f()
		}
	}
}

// RecoverReceiptHistory bridges legacy receipt data to live execution before the
// node accepts new blocks. Domains missing the same range share the block replay.
func (cfg CustomTraceCfg) RecoverReceiptHistory(ctx context.Context, logger log.Logger) error {
	domains := cfg.Produce.receiptDomains()
	if len(domains) == 0 {
		return nil
	}
	type gap struct{ from, end uint64 }
	jobs := make(map[gap][]string)
	if err := cfg.db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		head, err := stages.GetStageProgress(tx, stages.Execution)
		if err != nil || head == 0 {
			return err
		}
		last, ok, err := cfg.ExecArgs.BlockReader.TxnumReader().MaxExact(ctx, tx, nil, head)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("no transaction numbers for executed block %d", head)
		}
		for _, domain := range domains {
			from, end, err := dbstate.ReceiptReplayRange(tx, domain, last+1)
			if err != nil {
				return err
			}
			if from < end {
				r := gap{from, end}
				jobs[r] = append(jobs[r], domain.String())
			}
		}
		return nil
	}); err != nil {
		return err
	}
	var replayErr error
	for r, names := range jobs {
		cfg.Produce = NewProduce(names)
		logger.Info("Replaying receipt history after upgrade", "domains", names, "fromTxNum", r.from, "endTxNum", r.end)
		for {
			batch, err := customTraceBatchProduce(ctx, cfg, 0, r.end, logger)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				replayErr = errors.Join(replayErr, fmt.Errorf("%v: %w", names, err))
				break
			}
			if batch.end == batch.target {
				break
			}
		}
	}
	return replayErr
}

func SpawnCustomTrace(cfg CustomTraceCfg, ctx context.Context, logger log.Logger) error {
	cfg.writeSystemReceiptMetadata = true
	if cfg.Produce.RCacheDomain {
		if err := cfg.db.View(context.Background(), func(tx kv.Tx) error {
			return kvcfg.PersistReceipts.MustBeEnabled(tx, "you must enable `--prune.include-receipts` flag in db. remove chaindata and start erigon with this flag")
		}); err != nil {
			panic(err)
		}
		// rcache is off in the default schema, and a disabled domain discards writes.
		// Producing it is an explicit request, so turn it on for this run.
		cfg.db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator).EnableDomain(kv.RCacheDomain)
	}

	log.Info("[stage_custom_trace] start params", "produce", cfg.Produce)
	txNumsReader := cfg.ExecArgs.BlockReader.TxnumReader()

	// what this re-derives lags the state until it finishes, and must not clamp the files it
	// re-executes from
	defer unalignProduced(cfg.db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator), cfg.Produce)()

	defer cfg.ExecArgs.BlockReader.Snapshots().(*blocksnapshots.RoSnapshots).MadvNormal().DisableReadAhead()
	prune := func() error {
		return cfg.db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
			_, err := tx.PruneSmallBatches(ctx, 10*time.Hour)
			return err
		})
	}
	if err := prune(); err != nil {
		return err
	}
	target := uint64(math.MaxUint64)
	for indexCursor := uint64(0); ; {
		batch, err := customTraceBatchProduce(ctx, cfg, indexCursor, target, logger)
		if err != nil {
			return err
		}
		// Publication can still be pending when the last replay transaction already committed.
		if err := buildCustomTraceFiles(ctx, cfg, batch.end); err != nil {
			return err
		}
		if batch.from < batch.end {
			if err := prune(); err != nil {
				return err
			}
		}
		if batch.end == batch.target {
			break
		}
		target = min(target, batch.target)
		indexCursor = batch.end
	}

	logEvery := time.NewTicker(20 * time.Second)
	defer logEvery.Stop()
	chkEvery := time.NewTicker(3 * time.Second)
	defer chkEvery.Stop()

Loop:
	for {
		select {
		case <-ctx.Done():
			logger.Warn("[snapshots] user has interrupted process, waiting for build & merge files")
		case <-cfg.db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator).WaitForBuildAndMerge(context.Background()):
			break Loop // Here we don't quit due to ctx because it's not safe for files.
		case <-logEvery.C:
			alloc, sys := dbg.MemUsage()
			// TODO: log progress and list of domains/files
			logger.Info("[snapshots] Building files", "alloc", common.ByteCount(alloc), "sys", common.ByteCount(sys))
		}
	}

	tx, err := cfg.db.BeginTemporalRo(context.Background())
	if err != nil {
		return err
	}
	defer tx.Rollback()
	log.Info("SpawnCustomTrace finish",
		"accounts", tx.Debug().DomainProgress(kv.AccountsDomain),
		"receipts", tx.Debug().DomainProgress(kv.ReceiptDomain),
		"rcache", tx.Debug().DomainProgress(kv.RCacheDomain))

	if cfg.Produce.ReceiptDomain {
		if err := integrity.ValidateDomainProgress(ctx, cfg.db, kv.ReceiptDomain, txNumsReader); err != nil {
			return err
		}
	}
	if cfg.Produce.RCacheDomain {
		if err := integrity.ValidateDomainProgress(ctx, cfg.db, kv.RCacheDomain, txNumsReader); err != nil {
			return err
		}
	}

	return nil
}

type customTraceRange struct {
	from, end, target  uint64 // transaction numbers, end and target exclusive
	fromBlock, toBlock uint64 // whole blocks passed to map-reduce, toBlock exclusive
	indexFrom          uint64
	receipts           *dbstate.ReceiptBackfill
}

// Choose the range in the transaction that will replace it. In particular, only
// the current execution tip can end the last batch inside a step.
func (cfg CustomTraceCfg) prepareCustomTraceRange(ctx context.Context, tx kv.TemporalRwTx, indexCursor, requestedEnd uint64) (b customTraceRange, err error) {
	head, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return b, err
	}
	if head == 0 {
		return b, errors.New("stage_exec progress is 0. please run `integration stage_exec --batchSize=1m` for couple minutes")
	}
	reader := cfg.ExecArgs.BlockReader.TxnumReader()
	last, err := reader.Max(ctx, tx, head)
	if err != nil {
		return b, err
	}
	executionEnd := last + 1
	b.target = min(requestedEnd, executionEnd)
	domains := cfg.Produce.receiptDomains()
	size := cfg.db.StepSize()
	// Keep the original target if execution advances. Finish its partial step
	// so replacing that step also accounts for any newer live receipts in it.
	if rem := b.target % size; len(domains) > 0 && rem != 0 {
		b.target += min(size-rem, executionEnd-b.target)
	}
	b.receipts, err = dbstate.BeginReceiptBackfill(tx, domains, b.target)
	if err != nil {
		return b, err
	}
	b.indexFrom = indexCursor
	b.from = min(b.receipts.FirstTxNum(), max(indexCursor, progressOfIndexes(tx, cfg.Produce)))
	if b.from >= b.target {
		b.end = b.target
		return b, nil
	}
	blockAt := func(n uint64) (uint64, error) {
		block, ok, err := reader.FindBlockNum(ctx, tx, n)
		if err == nil && !ok {
			return 0, fmt.Errorf("no block contains backfill transaction %d", n)
		}
		return block, err
	}
	b.fromBlock, err = blockAt(b.from)
	if err != nil {
		return b, err
	}
	if b.receipts.FirstTxNum() < b.target {
		b.end = b.from + min(size-b.from%size, b.target-b.from)
	} else {
		lastBlock := min(head, b.fromBlock+50_000-1)
		last, err := reader.Max(ctx, tx, lastBlock)
		if err != nil {
			return b, err
		}
		b.end = min(last+1, b.target)
	}
	lastBlock, err := blockAt(b.end - 1)
	if err != nil {
		return b, err
	}
	b.toBlock = lastBlock + 1
	return b, b.receipts.Replace(ctx, b.end, executionEnd)
}

func customTraceBatchProduce(ctx context.Context, cfg CustomTraceCfg, indexCursor, requestedEnd uint64, logger log.Logger) (b customTraceRange, err error) {
	tx, err := cfg.db.BeginTemporalRw(ctx)
	if err != nil {
		return b, err
	}
	defer tx.Rollback()
	b, err = cfg.prepareCustomTraceRange(ctx, tx, indexCursor, requestedEnd)
	if err != nil {
		return b, err
	}
	if b.from == b.end {
		return b, tx.Commit()
	}

	doms, err := newCustomTraceSharedDomains(ctx, cfg.db, tx, logger)
	if err != nil {
		return b, err
	}
	defer doms.Close()
	if err := cfg.customTraceBatch(ctx, tx, doms, b, logger); err != nil {
		return b, err
	}
	return b, doms.Commit(ctx, tx, func(kv.RwTx) error {
		if err := b.receipts.Finish(ctx); err != nil {
			return err
		}
		if dbg.AssertEnabled && b.receipts.Contains(kv.ReceiptDomain, b.end-1) {
			last, err := cfg.ExecArgs.BlockReader.TxnumReader().Max(ctx, tx, b.toBlock-1)
			if err != nil {
				return err
			}
			to := b.toBlock
			if last >= b.end {
				to-- // The next batch completes this block.
			}
			return integrity.ReceiptsNoDupsRangeTx(ctx, b.fromBlock, to, tx, cfg.ExecArgs.BlockReader, true)
		}
		return nil
	})
}

func buildCustomTraceFiles(ctx context.Context, cfg CustomTraceCfg, endTxNum uint64) error {
	var fromStep kv.Step
	var collateToTxNum uint64
	if err := cfg.db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		fromStep = firstStepNotInFiles(tx, cfg.Produce)
		var err error
		collateToTxNum, err = execfinality.ResolveTxNum(ctx, tx, cfg.maxReorgDepth, false, cfg.ExecArgs.BlockReader.TxnumReader())
		return err
	}); err != nil {
		return err
	}
	toStep := kv.Step(endTxNum / cfg.db.StepSize())
	return cfg.db.BuildFiles2(ctx, fromStep, toStep, collateToTxNum, true)
}

func AssertReceipts(ctx context.Context, cfg *exec.ExecArgs, db kv.TemporalRoDB, fromBlock, toBlock uint64) (err error) {
	if !dbg.AssertEnabled {
		return
	}
	return integrity.ReceiptsNoDupsRange(ctx, fromBlock, toBlock, db, cfg.BlockReader, true)
}

// Replay runs whole blocks even when the receipt range ends mid-block. Check the
// receipts against the header before committing any part of that block.
func verifyReplayedReceipts(tx kv.TemporalTx, task *exec.TxTask, receipts types.Receipts) error {
	if task.BlockNumber() == 0 {
		return nil
	}
	if !task.Config.IsByzantium(task.BlockNumber()) {
		// Historical execution doesn't reconstruct the pre-Byzantium post-state
		// root in each receipt. Its state reads must come from retained history.
		if len(task.Txs) == 0 {
			return nil
		}
		return state.RequireStateHistory(tx.Debug(), task.TxNum-uint64(len(task.Txs))-1, task.TxNum+1)
	}
	for _, receipt := range receipts {
		receipt.Bloom = types.CreateBloom(types.Receipts{receipt})
	}
	if root := types.DeriveSha(receipts); root != task.Header.ReceiptHash {
		return fmt.Errorf("receipt root mismatch at block %d: replayed %x, header %x", task.BlockNumber(), root, task.Header.ReceiptHash)
	}
	return nil
}

func (cfg CustomTraceCfg) customTraceBatch(ctx context.Context, tx kv.TemporalRwTx, doms *execctx.SharedDomains, batch customTraceRange, logger log.Logger) error {
	const logPeriod = 5 * time.Second
	logEvery := time.NewTicker(logPeriod)
	defer logEvery.Stop()

	var cumulativeBlobGasUsedInBlock uint64
	// The reduce side runs on a single goroutine, so one writer serves the whole batch.
	var receipts rawtemporaldb.ReceiptWriter

	var putter kv.TemporalPutDel
	var prevTxNumLog uint64
	produce := cfg.Produce
	receiptStart := batch.receipts.FirstTxNum()
	storeFirstLogIndex := produce.ReceiptDomain && rawtemporaldb.ReceiptStoresFirstLogIdx(tx)
	return exec.CustomTraceMapReduce(ctx, batch.fromBlock, batch.toBlock, exec.TraceConsumerFunc(
		func(blockResult *exec.BlockResult, result *exec.TxResult, readTx kv.TemporalTx) error {
			if result.Err != nil {
				return result.Err
			}

			txTask := result.Task.(*exec.TxTask)
			if blockResult.Complete && receiptStart < batch.end && txTask.TxNum >= receiptStart {
				if err := verifyReplayedReceipts(readTx, txTask, blockResult.Receipts); err != nil {
					return err
				}
			}
			if txTask.TxNum >= batch.end {
				return nil
			}
			if txTask.Tx() != nil {
				cumulativeBlobGasUsedInBlock += txTask.Tx().GetBlobGas()
			}

			if putter == nil {
				putter = doms.AsPutDel(batch.receipts.Reader(readTx))
			}
			receipt := result.Receipt
			if batch.receipts.Contains(kv.ReceiptDomain, txTask.TxNum) && (receipt != nil || cfg.writeSystemReceiptMetadata) {
				var logIndex uint32
				var cumGasUsed uint64
				if receipt != nil {
					logIndex = receipt.FirstLogIndexWithinBlock
					if !storeFirstLogIndex {
						logIndex += uint32(len(receipt.Logs))
					}
					cumGasUsed = receipt.CumulativeGasUsed
				}
				if err := receipts.AppendMetadata(putter, logIndex, cumGasUsed, cumulativeBlobGasUsedInBlock, txTask.TxNum); err != nil {
					return err
				}
			}
			if txTask.IsBlockEnd() {
				cumulativeBlobGasUsedInBlock = 0
			}

			if batch.receipts.Contains(kv.RCacheDomain, txTask.TxNum) {
				if err := receipts.Append(putter, receipt, txTask.TxNum); err != nil {
					return err
				}
			}

			if txTask.TxNum < batch.indexFrom {
				return nil
			}
			if produce.LogAddr {
				for _, lg := range result.Logs {
					if err := doms.IndexAdd(kv.LogAddrIdx, lg.Address[:], txTask.TxNum); err != nil {
						return err
					}
				}
			}
			if produce.LogTopic {
				for _, lg := range result.Logs {
					for i := range lg.Topics {
						if err := doms.IndexAdd(kv.LogTopicIdx, lg.Topics[i][:], txTask.TxNum); err != nil {
							return err
						}
					}
				}
			}
			if produce.TraceFrom {
				for addr := range result.TraceFroms {
					addrValue := addr.Value()
					if err := doms.IndexAdd(kv.TracesFromIdx, addrValue[:], txTask.TxNum); err != nil {
						return err
					}
				}
			}
			if produce.TraceTo {
				for addr := range result.TraceTos {
					addrValue := addr.Value()
					if err := doms.IndexAdd(kv.TracesToIdx, addrValue[:], txTask.TxNum); err != nil {
						return err
					}
				}
			}

			select {
			case <-logEvery.C:
				if prevTxNumLog > 0 {
					alloc, sys := dbg.MemUsage()
					txsPerSec := (txTask.TxNum - prevTxNumLog) / uint64(logPeriod.Seconds())
					log.Info("[custom_trace] Scanned", "block", common.PrettyExact(txTask.BlockNumber()), "tx/s", common.PrettyCounter(txsPerSec), "alloc", common.ByteCount(alloc), "sys", common.ByteCount(sys))
				}
				prevTxNumLog = txTask.TxNum
			default:
			}
			return nil
		},
	), tx, cfg.ExecArgs, logger)
}

func progressOfIndexes(tx kv.TemporalTx, produce Produce) uint64 {
	// TODO: need better way to detect start point. What if domain/index is sparse (has rare events).
	dbg := tx.Debug()
	txNum := uint64(math.MaxUint64)
	if produce.LogAddr {
		txNum = min(txNum, dbg.IIProgress(kv.LogAddrIdx))
	}
	if produce.LogTopic {
		txNum = min(txNum, dbg.IIProgress(kv.LogTopicIdx))
	}
	if produce.TraceFrom {
		txNum = min(txNum, dbg.IIProgress(kv.TracesFromIdx))
	}
	if produce.TraceTo {
		txNum = min(txNum, dbg.IIProgress(kv.TracesToIdx))
	}
	return txNum
}

func firstStepNotInFiles(tx kv.TemporalTx, produce Produce) kv.Step {
	// TODO: need better way to detect start point. What if domain/index is sparse (has rare events).
	ac := dbstate.AggTx(tx)
	fromStep := kv.Step(math.MaxUint64)
	if produce.ReceiptDomain {
		fromStep = min(fromStep, kv.Step(ac.DbgDomain(kv.ReceiptDomain).FirstStepNotInFiles()))
	}
	if produce.RCacheDomain {
		fromStep = min(fromStep, kv.Step(ac.DbgDomain(kv.RCacheDomain).FirstStepNotInFiles()))
	}
	if produce.LogAddr {
		fromStep = min(fromStep, ac.DbgII(kv.LogAddrIdx).FirstStepNotInFiles())
	}
	if produce.LogTopic {
		fromStep = min(fromStep, ac.DbgII(kv.LogTopicIdx).FirstStepNotInFiles())
	}
	if produce.TraceFrom {
		fromStep = min(fromStep, ac.DbgII(kv.TracesFromIdx).FirstStepNotInFiles())
	}
	if produce.TraceTo {
		fromStep = min(fromStep, ac.DbgII(kv.TracesToIdx).FirstStepNotInFiles())
	}
	return fromStep
}

func StageCustomTraceReset(ctx context.Context, db kv.TemporalRwDB, produce Produce) error {
	tx, err := db.BeginTemporalRw(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var tables []string
	if produce.ReceiptDomain {
		tables = append(tables, db.Debug().DomainTables(kv.ReceiptDomain)...)
	}
	if produce.RCacheDomain {
		tables = append(tables, db.Debug().DomainTables(kv.RCacheDomain)...)
	}
	if produce.LogAddr {
		tables = append(tables, db.Debug().InvertedIdxTables(kv.LogAddrIdx)...)
	}
	if produce.LogTopic {
		tables = append(tables, db.Debug().InvertedIdxTables(kv.LogTopicIdx)...)
	}
	if produce.TraceFrom {
		tables = append(tables, db.Debug().InvertedIdxTables(kv.TracesFromIdx)...)
	}
	if produce.TraceTo {
		tables = append(tables, db.Debug().InvertedIdxTables(kv.TracesToIdx)...)
	}
	if err := backup.ClearTables(ctx, db, tx, tables...); err != nil {
		return err
	}
	// The rebuilt tables need a fresh snapshot start and fresh pruning bookmarks.
	for _, table := range tables {
		if err := dbstate.ResetSnapshotProgress(tx, table); err != nil {
			return err
		}
	}
	for _, domain := range produce.receiptDomains() {
		if err := dbstate.ResetReceiptBackfill(tx, domain); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func newCustomTraceSharedDomains(ctx context.Context, db kv.TemporalRwDB, tx kv.TemporalTx, logger log.Logger) (*execctx.SharedDomains, error) {
	doms, err := execctx.NewSharedDomains(ctx, tx, logger)
	if err != nil {
		return nil, err
	}
	doms.EnableParaTrieDB(db)
	return doms, nil
}
