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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/rawdbhelpers"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/shards"
)

const (
	logInterval = 30 * time.Second

	// stateStreamLimit - don't accumulate state changes if jump is bigger than this amount of blocks
	stateStreamLimit uint64 = 1_000
)

type ExecuteBlockCfg struct {
	db            kv.TemporalRwDB
	batchSize     datasize.ByteSize
	prune         prune.Mode
	chainConfig   *chain.Config
	notifications *shards.Notifications
	engine        rules.Engine
	vmConfig      *vm.Config
	badBlockHalt  bool
	stateStream   bool
	blockReader   dbservices.FullBlockReader
	author        accounts.Address
	// last valid number of the stage

	dirs      datadir.Dirs
	historyV3 bool
	syncCfg   ethconfig.Sync
	genesis   *types.Genesis

	readAheader *exec.BlockReadAheader
	// discardCommitment runs execution without computing/persisting commitment
	// (exec-only). Initialized from dbg.DiscardCommitment() at the stage boundary;
	// the ephemeral single-block replay harness sets it directly since the env is
	// read only at package init.
	discardCommitment bool

	cache *ExecWorkerCache
}

// ExecWorkerCache keeps one idle worker set and one 4 MB prefetch queue per node.
type ExecWorkerCache struct {
	workers    atomic.Pointer[[]*exec.WorkerContext]
	spareQueue chan chan prefetchItem
}

func NewExecWorkerCache() *ExecWorkerCache {
	return &ExecWorkerCache{spareQueue: make(chan chan prefetchItem, 1)}
}

// ShareWorkers shares idle workers and their prefetch queue; nil keeps cfg's own. A worker
// keeps the db, block reader, engine, chain config, genesis, dirs and logger it was
// built with, so configs that share c must have the same ones.
func (cfg ExecuteBlockCfg) ShareWorkers(c *ExecWorkerCache) ExecuteBlockCfg {
	if c != nil {
		cfg.cache = c
	}
	return cfg
}

func StageExecuteBlocksCfg(
	db kv.TemporalRwDB,
	pm prune.Mode,
	batchSize datasize.ByteSize,
	chainConfig *chain.Config,
	engine rules.Engine,
	vmConfig *vm.Config,
	notifications *shards.Notifications,
	stateStream bool,
	badBlockHalt bool,

	dirs datadir.Dirs,
	blockReader dbservices.FullBlockReader,
	genesis *types.Genesis,
	syncCfg ethconfig.Sync,
	readAheader *exec.BlockReadAheader,
) ExecuteBlockCfg {
	if dirs.SnapDomain == "" {
		panic("empty `dirs` variable")
	}

	return ExecuteBlockCfg{
		db:                db,
		prune:             pm,
		batchSize:         batchSize,
		chainConfig:       chainConfig,
		engine:            engine,
		vmConfig:          vmConfig,
		dirs:              dirs,
		notifications:     notifications,
		stateStream:       stateStream,
		badBlockHalt:      badBlockHalt,
		blockReader:       blockReader,
		genesis:           genesis,
		historyV3:         true,
		syncCfg:           syncCfg,
		readAheader:       readAheader,
		discardCommitment: dbg.DiscardCommitment(),
		cache:             NewExecWorkerCache(),
	}
}

// ChainConfig returns the chain configuration.
func (cfg ExecuteBlockCfg) ChainConfig() *chain.Config { return cfg.chainConfig }

// BlockReader returns the block reader.
func (cfg ExecuteBlockCfg) BlockReader() dbservices.FullBlockReader { return cfg.blockReader }

// DirsDataDir returns the data directory path.
func (cfg ExecuteBlockCfg) DirsDataDir() string { return cfg.dirs.DataDir }

// WithAuthor returns a copy of the config with the author set.
func (cfg ExecuteBlockCfg) WithAuthor(author accounts.Address) ExecuteBlockCfg {
	cfg.author = author
	return cfg
}

// ================ Erigon3 ================

var ErrTooDeepUnwind = errors.New("too deep unwind")

func checkUnwindConversionPoint(dirs datadir.Dirs, requested uint64, kind state.ConversionFloorKind) error {
	conversionBlock, conversionTxNum, ok, err := state.ReadErigonDBConversionPoint(dirs)
	if err != nil {
		return err
	}
	tooDeep := ok && ((kind == state.ConversionFloorTx && requested <= conversionTxNum) || (kind == state.ConversionFloorBlock && requested < conversionBlock))
	if tooDeep {
		return fmt.Errorf("%w: %w", ErrTooDeepUnwind, state.NewConversionFloorError(conversionBlock, conversionTxNum, requested, kind))
	}
	return nil
}

func stoppedHexShadowUnwindError(unwindPoint, activationBlock uint64) error {
	if unwindPoint >= activationBlock {
		return nil
	}
	return fmt.Errorf("%w: hex commitment shadow stopped at activation block %d", ErrTooDeepUnwind, activationBlock)
}

func checkStoppedHexShadowUnwind(ctx context.Context, tx kv.TemporalTx, br dbservices.FullBlockReader, config *chain.Config, currentBlock, unwindPoint uint64) error {
	if config == nil || config.BinaryTrieTime == nil || br == nil {
		return nil
	}
	stopped, err := rawdb.ReadCommitmentDomainStopped(tx, kv.CommitmentDomain)
	if err != nil {
		return err
	}
	if provider, ok := tx.AggTx().(interface{ CommitmentDomainStopped(kv.Domain) bool }); ok {
		stopped = stopped || provider.CommitmentDomainStopped(kv.CommitmentDomain)
	}
	if !stopped {
		return nil
	}
	head, err := br.HeaderByNumber(ctx, tx, currentBlock)
	if err != nil || head == nil || !config.IsBinaryTrie(head.Time) {
		return err
	}
	activationBlock, found, err := binaryTrieActivationBlock(ctx, tx, br, config, currentBlock)
	if err != nil || !found {
		return err
	}
	return stoppedHexShadowUnwindError(unwindPoint, activationBlock)
}

func binaryTrieActivationBlock(ctx context.Context, tx kv.TemporalTx, br dbservices.FullBlockReader, config *chain.Config, binaryBlock uint64) (uint64, bool, error) {
	low, high, found := uint64(0), binaryBlock, true
	for low < high {
		middle := low + (high-low)/2
		header, err := br.HeaderByNumber(ctx, tx, middle)
		if err != nil {
			return 0, false, err
		}
		if header == nil || config.IsBinaryTrie(header.Time) {
			high, found = middle, header != nil
		} else {
			low = middle + 1
		}
	}
	return low, found, nil
}

// topDiffsetHash returns the canonical hash at blockNum, or else the only hash with a
// diffset there.
func topDiffsetHash(ctx context.Context, rwTx kv.TemporalRwTx, br dbservices.FullBlockReader, doms *execctx.SharedDomains, blockNum uint64) (common.Hash, error) {
	canonical, ok, err := br.CanonicalHash(ctx, rwTx, blockNum)
	if err != nil {
		return common.Hash{}, err
	}
	if ok {
		return canonical, nil
	}
	hashes, err := doms.DiffsetHashes(rwTx, blockNum)
	if err != nil {
		return common.Hash{}, err
	}
	switch len(hashes) {
	case 0:
		return common.Hash{}, fmt.Errorf("no canonical hash and no diffset at block %d", blockNum)
	case 1:
		return hashes[0], nil
	}
	return common.Hash{}, fmt.Errorf("diffsets ambiguous for: %d, %d blocks have a diffset and none is canonical", blockNum, len(hashes))
}

func unwindExec3(u *UnwindState, s *StageState, doms *execctx.SharedDomains, rwTx kv.TemporalRwTx, ctx context.Context, cfg ExecuteBlockCfg, accumulator *shards.Accumulator, logger log.Logger) (err error) {
	dropStateFromBlockNum := u.UnwindPoint + 1
	br := cfg.blockReader

	t := time.Now()
	defer mxState3Unwind.ObserveDuration(t)

	var changeSet *[kv.DomainLen][]kv.DomainEntryDiff
	// Each executed block in the range needs a changeset, even if it is empty.
	// Skipping a missing record could leave state changes from an unwound block.
	executedHash, err := topDiffsetHash(ctx, rwTx, br, doms, u.CurrentBlockNumber)
	if err != nil {
		return err
	}
	for currentBlock := u.CurrentBlockNumber; currentBlock >= dropStateFromBlockNum; currentBlock-- {
		if currentBlock < u.CurrentBlockNumber {
			unwound, err := br.Header(ctx, rwTx, executedHash, currentBlock+1)
			if err != nil {
				return err
			}
			if unwound == nil {
				return fmt.Errorf("missing header of executed block %d (%s)", currentBlock+1, executedHash)
			}
			executedHash = unwound.ParentHash
		}
		currentKeys, found, err := doms.GetDiffset(rwTx, executedHash, currentBlock)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("missing diffset for executed block %d (%s)", currentBlock, executedHash)
		}
		if changeSet == nil {
			changeSet = &currentKeys
		} else {
			for i := range currentKeys {
				changeSet[i] = changeset.MergeDiffSets(changeSet[i], currentKeys[i])
			}
		}
	}

	dropFromTxNum, err := unwindDomsToBlock(ctx, rwTx, br, doms, u.UnwindPoint, changeSet)
	if err != nil {
		return err
	}
	if err := stateChangesStreamAtUnwind(ctx, doms.AsSnapshotGetter(rwTx), u.UnwindPoint, dropFromTxNum, accumulator, changeSet, logger); err != nil {
		return fmt.Errorf("stateChangesStreamAtUnwind(%d->%d): %w, took %s", s.BlockNumber, u.UnwindPoint, err, time.Since(t))
	}
	if err := rawdb.DeleteNewerEpochs(rwTx, dropStateFromBlockNum); err != nil {
		return fmt.Errorf("delete newer epochs: %w", err)
	}
	return nil
}

var mxState3Unwind = metrics.GetOrCreateSummary("state3_unwind")

// stateChangesStreamAtUnwind sending state changes to `accumulator`
func stateChangesStreamAtUnwind(ctx context.Context,
	state kv.TemporalGetter,
	blockUnwindTo, txUnwindTo uint64,
	accumulator *shards.Accumulator,
	changeset *[kv.DomainLen][]kv.DomainEntryDiff, logger log.Logger,
) error {
	var currentInc uint64
	codeChanged := make(map[common.Address]struct{})

	handle := func(k, v []byte, _ etl.CurrentTableReader, _ etl.LoadNextFunc) error {
		if len(k) == length.Addr {
			if accumulator == nil {
				return nil
			}
			// Diffs carry values from individual database steps, not necessarily the
			// unwind target. Read the restored account and code, including the uncommitted unwind.
			var err error
			v, _, err = state.GetLatest(kv.AccountsDomain, k, kv.GetLatestOptions{})
			if err != nil {
				return err
			}
			address := common.Address(k)
			if len(v) > 0 {
				var account accounts.Account
				if err := accounts.DeserialiseV3(&account, v); err != nil {
					return fmt.Errorf("%w, %x", err, v)
				}
				newV := accounts.SerialiseV3(&account)
				accumulator.ChangeAccount(address, account.Incarnation, newV)
				if _, changed := codeChanged[address]; changed {
					code, _, err := state.GetLatest(kv.CodeDomain, k, kv.GetLatestOptions{})
					if err != nil {
						return err
					}
					accumulator.ChangeCode(address, account.Incarnation, bytes.Clone(code))
				}
			} else {
				accumulator.DeleteAccount(address)
			}
			return nil
		}

		var address common.Address
		var location common.Hash
		copy(address[:], k[:length.Addr])
		copy(location[:], k[length.Addr:])
		if accumulator != nil {
			accumulator.ChangeStorage(address, currentInc, location, bytes.Clone(v))
		}
		if dbg.TraceUnwinds && dbg.TraceDomain(uint16(kv.StorageDomain)) {
			if v == nil {
				fmt.Printf("unwind (Block:%d,Tx:%d): storage [%x %x] => [empty]\n", blockUnwindTo, txUnwindTo, address, location)
			} else {
				fmt.Printf("unwind (Block:%d,Tx:%d): storage [%x %x] => [%x]\n", blockUnwindTo, txUnwindTo, address, location, v)
			}
		}
		return nil
	}

	stateChanges := etl.NewCollector("", "", etl.NewOldestEntryBuffer(etl.BufferOptimalSize), logger)
	defer stateChanges.Close()
	stateChanges.SortAndFlushInBackground(true)

	if changeset != nil {
		if accumulator != nil {
			for _, entry := range changeset[kv.CodeDomain] {
				address := common.Address([]byte(entry.Key)[:length.Addr])
				if _, seen := codeChanged[address]; seen {
					continue
				}
				codeChanged[address] = struct{}{}
				if err := stateChanges.Collect(address[:], nil); err != nil {
					return err
				}
			}
		}
		accountDiffs := changeset[kv.AccountsDomain]
		for _, entry := range accountDiffs {
			if dbg.TraceUnwinds && dbg.TraceDomain(uint16(kv.AccountsDomain)) {
				address := entry.Key[:len(entry.Key)-8]
				keyStep := ^binary.BigEndian.Uint64([]byte(entry.Key[len(entry.Key)-8:]))
				if len(entry.Value) > 0 { //nolint:gocritic
					var account accounts.Account
					if err := accounts.DeserialiseV3(&account, entry.Value); err == nil {
						fmt.Printf("unwind (Block:%d,Tx:%d): acc %x: {Balance: %d, Nonce: %d, Inc: %d, CodeHash: %x}, step: %d\n", blockUnwindTo, txUnwindTo, address, &account.Balance, account.Nonce, account.Incarnation, account.CodeHash, keyStep)
					}
				} else if entry.Value == nil {
					fmt.Printf("unwind (Block:%d,Tx:%d): acc %x: [different step], step: %d\n", blockUnwindTo, txUnwindTo, address, keyStep)
				} else {
					fmt.Printf("unwind (Block:%d,Tx:%d): del acc: %x, step: %d\n", blockUnwindTo, txUnwindTo, address, keyStep)
				}
			}
			if err := stateChanges.Collect(common.ToBytesZeroCopy(entry.Key)[:length.Addr], entry.Value); err != nil {
				return err
			}
		}
		storageDiffs := changeset[kv.StorageDomain]
		for _, kv := range storageDiffs {
			if err := stateChanges.Collect(common.ToBytesZeroCopy(kv.Key), kv.Value); err != nil {
				return err
			}
		}

		commitmentDiffs := changeset[kv.CommitmentDomain]

		if dbg.TraceUnwinds && dbg.TraceDomain(uint16(kv.CommitmentDomain)) {
			for _, entry := range commitmentDiffs {
				if entry.Value == nil {
					fmt.Printf("unwind (Block:%d,Tx:%d): commitment [%x] => [empty]\n", blockUnwindTo, txUnwindTo, entry.Key[:len(entry.Key)-8])
				} else {
					if entry.Key[:len(entry.Key)-8] == "state" {
						fmt.Printf("unwind (Block:%d,Tx:%d): commitment [%s] => [%x]\n", blockUnwindTo, txUnwindTo, entry.Key[:len(entry.Key)-8], entry.Value)
					} else {
						fmt.Printf("unwind (Block:%d,Tx:%d): commitment [%x] => [%x]\n", blockUnwindTo, txUnwindTo, entry.Key[:len(entry.Key)-8], entry.Value)
					}
				}
			}
		}

		if err := stateChanges.Load(nil, "", handle, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
			return err
		}

	}

	return nil
}

func stageProgress(tx kv.Tx, db kv.RoDB, stage stages.SyncStage) (prevStageProgress uint64, err error) {
	if tx != nil {
		prevStageProgress, err = stages.GetStageProgress(tx, stage)
		if err != nil {
			return prevStageProgress, err
		}
	} else {
		if err := db.View(context.Background(), func(tx kv.Tx) error {
			prevStageProgress, err = stages.GetStageProgress(tx, stage)
			if err != nil {
				return err
			}
			return nil
		}); err != nil {
			return prevStageProgress, err
		}
	}
	return prevStageProgress, nil
}

// ================ Erigon3 End ================

// resolveExecResumePoint picks where a resumed exec run restarts. The committed
// commitment boundary (SeekCommitment) is normally authoritative. Exec-only mode
// (discardCommitment) never advances KeyCommitmentState, so a resume would restart
// at the stale pre-run boundary and re-execute blocks whose flat state a prior
// size-limited batch already flushed. When Execution progress has moved past the
// commitment boundary, resume from Execution progress instead.
func resolveExecResumePoint(ctx context.Context, txNumReader rawdbv3.TxNumsReader, tx kv.Tx, discardCommitment bool, execProgress, seekTxNum, seekBlock uint64) (txNum, blockNum uint64, err error) {
	if !discardCommitment || execProgress <= seekBlock {
		return seekTxNum, seekBlock, nil
	}
	execTxNum, err := txNumReader.Max(ctx, tx, execProgress)
	if err != nil {
		return 0, 0, err
	}
	return execTxNum, execProgress, nil
}

func SpawnExecuteBlocksStage(s *StageState, u Unwinder, doms *execctx.SharedDomains, rwTx kv.TemporalRwTx, toBlock uint64, ctx context.Context, cfg ExecuteBlockCfg, logger log.Logger) (err error) {
	if dbg.StagesOnlyBlocks {
		return nil
	}

	prevStageProgress, err := stageProgress(rwTx, cfg.db, stages.Senders)
	if err != nil {
		return err
	}

	to := prevStageProgress
	if toBlock > 0 {
		to = min(prevStageProgress, toBlock)
	}
	if to < s.BlockNumber {
		return nil
	}
	// Stage coordination hoisted out of the exec core: resolve the start point
	// and exec window from committed domains + the txNum index before handing a
	// resolved execRange to ExecV3.
	initialTxNum, blockNum, err := doms.SeekCommitment(ctx, rwTx)
	if err != nil {
		return err
	}
	initialTxNum, blockNum, err = resolveExecResumePoint(ctx, cfg.blockReader.TxnumReader(), rwTx, cfg.discardCommitment, s.BlockNumber, initialTxNum, blockNum)
	if err != nil {
		return err
	}

	if s.SyncMode() == stages.ModeApplyingBlocks {
		agg := cfg.db.(state.HasAgg).Agg().(*state.Aggregator)
		if s.CurrentSyncCycle.IsInitialCycle {
			agg.PresetNonChainTipConcurrency()
		} else {
			agg.PresetChainTipConcurrency()
		}
	}

	if to < blockNum {
		return nil
	}

	inputTxNum, maxTxNum, offsetFromBlockBeginning, blockNum, err := restoreTxNum(ctx, &cfg, rwTx, initialTxNum, to)
	if err != nil {
		return err
	}

	if maxTxNum == 0 {
		// nothing to exec, make sure the stage is in sync with the sd
		if s.BlockNumber < blockNum {
			return s.Update(rwTx, blockNum)
		}
		return nil
	}

	rng := execRange{
		blockNum:                 blockNum,
		initialTxNum:             initialTxNum,
		inputTxNum:               inputTxNum,
		offsetFromBlockBeginning: offsetFromBlockBeginning,
		maxBlockNum:              to,
	}

	out, execErr := ExecV3(ctx, cfg, doms, rwTx, s.SyncMode(), s.CurrentSyncCycle.IsInitialCycle, s.LogPrefix(), rng, nil, logger)

	// Stage progress: target the SharedDomains overlay (not replaced during exec)
	// when present, else the live post-exec applyTx (parallel exec may have rolled
	// the passed-in rwTx via Flush/CommitAndBegin).
	if savesExecProgress(execErr, out) && out.applyTx != nil {
		if overlay := doms.BlockOverlay(); overlay != nil {
			if err := s.Update(overlay, out.lastCommittedBlockNum); err != nil {
				return err
			}
		} else if err := s.Update(out.applyTx, out.lastCommittedBlockNum); err != nil {
			return err
		}
	}

	return renderExecOutcome(execErr, out, cfg, s, u, logger)
}

// savesExecProgress reports whether a parallel-exec outcome may advance stage
// progress: a clean or purely-exhausted batch. An operational failure (execErr) or
// an invalid-block verdict (out.verdict) must not — progress would move past an
// unexecuted or bad block.
func savesExecProgress(execErr error, out execV3Outcome) bool {
	return execErr == nil && out.verdict == nil
}

// renderExecOutcome gives operational errors priority over block verdicts and
// block verdicts priority over a resumable batch boundary. Only a wrong trie
// root outside the initial cycle and fork validation can schedule a binary-search
// unwind to locate the bad block. For other verdicts, return a RejectedBlockError
// only when the hash identifies the block for recovery.
func renderExecOutcome(execErr error, out execV3Outcome, cfg ExecuteBlockCfg, s *StageState, u Unwinder, logger log.Logger) error {
	if execErr != nil {
		return execErr
	}

	if v := out.verdict; v != nil {
		if !s.CurrentSyncCycle.IsInitialCycle && errors.Is(v, ErrWrongTrieRoot) && !cfg.badBlockHalt && u != nil {
			return handleIncorrectRootHashError(v.Number, v.Hash, out.applyTx, s, logger, u)
		}
		if v.Hash == (common.Hash{}) {
			return v.Err
		}
		return v
	}

	if out.exhausted != nil {
		return out.exhausted
	}
	return nil
}

// unwindDomsToBlock drops in-mem state of blocks (unwindToBlock, ∞) and
// returns the boundary txNum it pruned from.
func unwindDomsToBlock(ctx context.Context, rwTx kv.TemporalRwTx, br dbservices.FullBlockReader, doms *execctx.SharedDomains, unwindToBlock uint64, changeset *[kv.DomainLen][]kv.DomainEntryDiff) (uint64, error) {
	dropStateFromBlockNum := unwindToBlock + 1
	txNum, err := br.TxnumReader().Min(ctx, rwTx, dropStateFromBlockNum)
	if err != nil {
		return 0, err
	}
	if err := checkUnwindConversionPoint(rwTx.Debug().Dirs(), txNum, state.ConversionFloorTx); err != nil {
		return 0, err
	}
	doms.Unwind(txNum, changeset) // drops [txNum, ∞)
	doms.SetTxNum(txNum)
	return txNum, nil
}

func UnwindExecutionStage(u *UnwindState, s *StageState, doms *execctx.SharedDomains, rwTx kv.TemporalRwTx, ctx context.Context, cfg ExecuteBlockCfg, logger log.Logger) (err error) {
	if err := checkStoppedHexShadowUnwind(ctx, rwTx, cfg.blockReader, cfg.chainConfig, s.BlockNumber, u.UnwindPoint); err != nil {
		return err
	}
	if u.UnwindPoint >= s.BlockNumber {
		// Disk holds nothing above s.BlockNumber, but the in-RAM overlay may.

		// Do not `u.Done()` here — disk state doesn't reach u.UnwindPoint - so re-execution resumes at s.BlockNumber+1
		// Do not `ResetPendingUpdates()` here. Unlike the disk-unwind path below (which discards then
		// rebuilds commitment state via unwindExec3 + SeekCommitment), this early return only rewinds the in-RAM overlay

		_, err = unwindDomsToBlock(ctx, rwTx, cfg.blockReader, doms, s.BlockNumber, nil)
		return err
	}

	if lvl := execLogLvl(s.SyncMode() == stages.ModeForkValidation, log.LvlInfo); logger.Enabled(ctx, lvl) {
		logger.Log(lvl, fmt.Sprintf("[%s] Unwind Execution", u.LogPrefix()), "from", s.BlockNumber, "to", u.UnwindPoint)
	}

	// Discard any pending deferred commitment updates from the previous
	// (failed) execution. If left in place, the next ComputeCommitment
	// would flush stale branch data that doesn't match the unwound state.
	doms.ResetPendingUpdates()

	unwindToLimit, ok, err := rawtemporaldb.CanUnwindBeforeBlockNum(u.UnwindPoint, rwTx)
	if err != nil {
		return err
	}
	if !ok {
		if err := checkUnwindConversionPoint(rwTx.Debug().Dirs(), u.UnwindPoint, state.ConversionFloorBlock); err != nil {
			return err
		}
		return fmt.Errorf("%w: %d < %d", ErrTooDeepUnwind, u.UnwindPoint, unwindToLimit)
	}

	var accumulator *shards.Accumulator
	// Fork choice announces the canonical unwind if the validated fork is adopted.
	notify := s.SyncMode() != stages.ModeForkValidation
	if notify && cfg.notifications != nil && cfg.notifications.Accumulator != nil {
		hash, ok, err := cfg.blockReader.CanonicalHash(ctx, rwTx, u.UnwindPoint)
		if err != nil {
			return fmt.Errorf("read canonical hash of unwind point: %w", err)
		}
		if !ok {
			return fmt.Errorf("canonical hash not found %d", u.UnwindPoint)
		}
		header, err := cfg.blockReader.HeaderByHash(ctx, rwTx, hash)
		if err != nil {
			return fmt.Errorf("read canonical header of unwind point: %w", err)
		}
		if header == nil {
			return fmt.Errorf("canonical header for unwind point not found: %s", hash)
		}
		var txs [][]byte
		if cfg.stateStream && s.BlockNumber-u.UnwindPoint < stateStreamLimit {
			accumulator = cfg.notifications.Accumulator
			// Transactions in the unwind target remain canonical.
			txs, err = cfg.blockReader.RawTransactions(ctx, rwTx, u.UnwindPoint+1, s.BlockNumber)
			if err != nil {
				return err
			}
		} else {
			cfg.notifications.Accumulator.MarkIncomplete()
		}
		// An omitted change set must still identify the final unwind target.
		cfg.notifications.Accumulator.StartChange(header, txs, true)
	}

	if err := unwindExec3(u, s, doms, rwTx, ctx, cfg, accumulator, logger); err != nil {
		return err
	}

	if err := u.Done(rwTx); err != nil {
		return err
	}

	// Restore doms' internal commitment state to the unwound tip; a failure here
	// leaves doms inconsistent for the next re-execution, so surface it.
	if _, _, err = doms.SeekCommitment(ctx, rwTx); err != nil {
		return fmt.Errorf("unwind: SeekCommitment after disk unwind: %w", err)
	}
	return nil
}

func PruneExecutionStage(ctx context.Context, s *PruneState, tx kv.TemporalRwTx, cfg ExecuteBlockCfg, timeout time.Duration, logger log.Logger) (err error) {
	if dbg.NoPrune() {
		// The prune is off, but blocks in state files can not be unwound, and a step goes into files only after its
		// blocks' changesets are gone.
		if cfg.blockReader != nil {
			end, err := keptChangesetsFrom(ctx, tx, cfg.blockReader, s.RetireToBlock)
			if err != nil {
				return err
			}
			if err := rawdb.PruneTable(tx, kv.ChangeSets3, end, ctx, 200_000, noPruneChangesetsTimeout, logger, s.LogPrefix()); err != nil {
				return err
			}
		}
		return s.Done(tx)
	}
	// on chain-tip:
	//  - can prune only between blocks (without blocking blocks processing)
	//  - need also leave some time to prune blocks
	//  - need keep "fsync" time of db fast
	// Means - the best is:
	//  - stop prune when `tx.SpaceDirty()` is big
	//  - and set ~500ms timeout
	// because on slow disks - prune is slower. but for now - let's tune for nvme first, and add `tx.SpaceDirty()` check later https://github.com/erigontech/erigon/issues/11635
	// Base budget is one-third of a slot, extended adaptively up to two-thirds when the prunable backlog is large.
	baseTimeout := time.Duration(cfg.chainConfig.SecondsPerSlot()*1000/3) * time.Millisecond
	maxTimeout := time.Duration(cfg.chainConfig.SecondsPerSlot()*2000/3) * time.Millisecond
	extra := time.Duration(cfg.db.MaxPrunableStepsBacklog()/100) * 200 * time.Millisecond
	stagePruneTimeout := min(baseTimeout+extra, maxTimeout)
	if timeout > 0 && timeout > stagePruneTimeout {
		stagePruneTimeout = timeout
	}

	pruneDiffsLimit := 200_000
	pruneBalLimit := 10_000
	if s.CurrentSyncCycle.IsInitialCycle {
		pruneDiffsLimit = math.MaxInt
		pruneBalLimit = math.MaxInt
		stagePruneTimeout = 12 * time.Hour
	}

	stagePruneStartTime := time.Now()
	remainingPruneTimeout := func() time.Duration {
		// Initial-cycle pruning is aggressive: there is no FCU to leave time for, so
		// each prune step gets the full long budget instead of sharing it. Sharing
		// here would let earlier steps eat into the budget and drop PruneSmallBatches
		// below the furious-prune threshold (>5h) or skip it entirely.
		if s.CurrentSyncCycle.IsInitialCycle {
			return stagePruneTimeout
		}
		remaining := stagePruneTimeout - time.Since(stagePruneStartTime)
		if remaining <= 0 {
			return 0
		}
		return remaining
	}

	blockPruneTo := s.RetireToBlock + 1 // the prune is exclusive
	// Blocks in state files can not be unwound, so their changesets go in every mode, also those an older build
	// left behind. AlwaysGenerateChangesets keeps changesets for unwinds deeper than MaxReorgDepth (debug /
	// integration tool / explicit --experimental.always-generate-changesets flag): only the steps about to be
	// collated lose theirs.
	var changesetsPruneTo uint64
	if cfg.syncCfg.AlwaysGenerateChangesets {
		changesetsPruneTo, err = keptChangesetsFrom(ctx, tx, cfg.blockReader, s.RetireToBlock)
	} else {
		changesetsPruneTo, err = blocksInFilesEnd(ctx, tx, cfg.blockReader)
		changesetsPruneTo = max(changesetsPruneTo, blockPruneTo)
	}
	if err != nil {
		return err
	}
	// (chunkLen is 8Kb) * (1_000 chunks) = 8mb
	// Some chains produce blocks with 400 chunks of diff = 3mb
	if pruneChangeSetsTimeout := remainingPruneTimeout(); pruneChangeSetsTimeout > 0 {
		pruneChangeSetsStartTime := time.Now()
		if err := rawdb.PruneTable(
			tx,
			kv.ChangeSets3,
			changesetsPruneTo,
			ctx,
			pruneDiffsLimit,
			pruneChangeSetsTimeout,
			logger,
			s.LogPrefix(),
		); err != nil {
			return err
		}
		if duration := time.Since(pruneChangeSetsStartTime); duration > pruneChangeSetsTimeout {
			logger.Debug(
				fmt.Sprintf("[%s] prune changesets timing", s.LogPrefix()),
				"duration", duration,
				"timeout", pruneChangeSetsTimeout,
				"initialCycle", s.CurrentSyncCycle.IsInitialCycle,
			)
		}
	}

	if pruneTimeout := remainingPruneTimeout(); pruneTimeout > 0 {
		if err := rawdb.PruneTable(
			tx,
			kv.BlockAccessList,
			blockPruneTo,
			ctx,
			pruneBalLimit,
			pruneTimeout,
			logger,
			s.LogPrefix(),
		); err != nil {
			return err
		}
	}

	mxExecStepsInDB.Set(rawdbhelpers.IdxStepsCountV3(tx, tx.Debug().StepSize()) * 100)

	cutoffs, err := historyRetireCutoffs(ctx, tx, cfg.blockReader, cfg.prune, s.ForwardProgress)
	if err != nil {
		return err
	}
	if !cutoffs.IsNoop() {
		if pruneTimeout := remainingPruneTimeout(); pruneTimeout > 0 {
			logger.Debug(fmt.Sprintf("[%s] history file retirement", s.LogPrefix()), "cutoffs", cutoffs.String(tx.Debug().StepSize()))
			if _, err := tx.Debug().Retire(ctx, cutoffs); err != nil {
				return err
			}
		}
	}

	if pruneTimeout := remainingPruneTimeout(); pruneTimeout > 0 {
		if _, err := tx.PruneSmallBatches(ctx, pruneTimeout); err != nil {
			return err
		}
	}
	if duration := time.Since(stagePruneStartTime); duration > stagePruneTimeout {
		logger.Debug(
			fmt.Sprintf("[%s] prune execution timing", s.LogPrefix()),
			"duration", duration,
			"timeout", stagePruneTimeout,
			"initialCycle", s.CurrentSyncCycle.IsInitialCycle,
		)
	}
	if err := s.Done(tx); err != nil {
		return err
	}
	return nil
}

func producesStateFiles(blockReader dbservices.FullBlockReader) bool {
	return blockReader.FreezingCfg().ProduceE3 && !dbg.NoBackgroundMaintenance()
}

// blocksInFilesEnd is the block after the last block in the visible state files.
func blocksInFilesEnd(ctx context.Context, tx kv.TemporalTx, blockReader dbservices.FullBlockReader) (uint64, error) {
	filesEnd := tx.Debug().TxNumsInFiles(kv.StateDomains(canonicalCommitmentDomain(tx))...)
	if filesEnd == 0 {
		return 0, nil
	}
	lastBlock, ok, err := blockReader.TxnumReader().FindBlockNum(ctx, tx, filesEnd-1)
	if err != nil || !ok {
		return 0, err
	}
	return lastBlock + 1, nil
}

// keptChangesetsFrom is the first block that keeps its changeset when changesets are kept for deep unwinds: the
// blocks in state files, and in the steps about to be collated, lose theirs.
func keptChangesetsFrom(ctx context.Context, tx kv.TemporalTx, blockReader dbservices.FullBlockReader, retireToBlock uint64) (uint64, error) {
	if !producesStateFiles(blockReader) {
		return blocksInFilesEnd(ctx, tx, blockReader)
	}
	return collatableStepsEnd(ctx, tx, blockReader, retireToBlock)
}

// collatableStepsEnd is the block after the visible state files and after the steps not yet in them whose
// blocks all reach no higher than retireToBlock.
func collatableStepsEnd(ctx context.Context, tx kv.TemporalTx, blockReader dbservices.FullBlockReader, retireToBlock uint64) (uint64, error) {
	end, err := blocksInFilesEnd(ctx, tx, blockReader)
	if err != nil {
		return 0, err
	}
	txNumsReader := blockReader.TxnumReader()
	collateToTxNum, ok, err := txNumsReader.MaxExact(ctx, tx, nil, retireToBlock)
	if err != nil || !ok {
		return end, err
	}
	stepSize := tx.Debug().StepSize()
	stepsEnd := (collateToTxNum + 1) / stepSize * stepSize
	if stepsEnd <= tx.Debug().TxNumsInFiles(kv.StateDomains(canonicalCommitmentDomain(tx))...) {
		return end, nil
	}
	lastBlock, ok, err := txNumsReader.FindBlockNum(ctx, tx, stepsEnd-1)
	if err != nil || !ok {
		return end, err
	}
	return lastBlock + 1, nil
}

// noPruneChangesetsTimeout bounds the changeset delete that collation still needs with the prune off.
const noPruneChangesetsTimeout = 100 * time.Millisecond

// historyRetireCutoffs maps the prune mode to per-domain retirement cutoffs, in
// txNum — the aggregator floors each to its file step. CommitmentDomain uses its
// own --prune.commitment-history.distance window; RCacheDomain follows the
// general history window by default, or its own --prune.receipts.distance
// window when set (keep-all retires nothing).
func historyRetireCutoffs(ctx context.Context, tx kv.Tx, blockReader dbservices.FullBlockReader, pm prune.Mode, forwardProgress uint64) (cutoffs kv.RetireCutoffs, err error) {
	historyTxNum, err := blockAmountRetireCutoffTxNum(ctx, tx, blockReader, pm.History, forwardProgress)
	if err != nil {
		return kv.RetireCutoffs{}, err
	}
	commitmentTxNum, err := blockAmountRetireCutoffTxNum(ctx, tx, blockReader, pm.CommitmentHistoryAmount(), forwardProgress)
	if err != nil {
		return kv.RetireCutoffs{}, err
	}
	rcacheTxNum := historyTxNum
	switch receipts := pm.ReceiptsAmount(); {
	case receipts == prune.KeepAllReceiptsPruneMode:
		rcacheTxNum = 0 // explicit keep-all overrides the follow-history default
	case receipts.Enabled():
		rcacheTxNum, err = blockAmountRetireCutoffTxNum(ctx, tx, blockReader, receipts, forwardProgress)
		if err != nil {
			return kv.RetireCutoffs{}, err
		}
	}
	return kv.RetireCutoffs{
		Default: historyTxNum,
		PerDomain: map[kv.Domain]uint64{
			kv.CommitmentDomain:    commitmentTxNum,
			kv.CommitmentBinDomain: commitmentTxNum,
			kv.RCacheDomain:        rcacheTxNum,
		},
	}, nil
}

// blockAmountRetireCutoffTxNum resolves a retention window to the txNum below
// which frozen files may be retired; 0 means retire nothing.
func blockAmountRetireCutoffTxNum(ctx context.Context, tx kv.Tx, blockReader dbservices.FullBlockReader, ba prune.BlockAmount, forwardProgress uint64) (uint64, error) {
	if ba == nil || !ba.Enabled() {
		return 0, nil
	}
	cutoffBlock := ba.PruneTo(forwardProgress)
	if cutoffBlock == 0 {
		return 0, nil
	}
	return blockReader.TxnumReader().Min(ctx, tx, cutoffBlock)
}
