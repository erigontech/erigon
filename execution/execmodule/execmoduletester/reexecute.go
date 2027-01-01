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

package execmoduletester

import (
	"context"
	"fmt"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/common/log/v3"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/vm"
)

func (emt *ExecModuleTester) ReExecuteTo(ctx context.Context, toBlock uint64) error {
	return emt.reExecuteTo(ctx, toBlock, setupOfflineExec(emt, emt.cfg.BatchSize, true), emt.Log)
}

func (emt *ExecModuleTester) reExecuteTo(ctx context.Context, toBlock uint64, cfg stagedsync.ExecuteBlockCfg, logger log.Logger) error {
	var previous uint64
	havePrevious := false
	for {
		progress, err := execOneBatch(ctx, emt, cfg, toBlock, logger)
		if err != nil {
			return err
		}
		if progress >= toBlock {
			return nil
		}
		if havePrevious && progress <= previous {
			return fmt.Errorf("re-execution made no progress at block %d", progress)
		}
		previous = progress
		havePrevious = true
	}
}

// setupOfflineExec rebuilds the exec-stage cfg directly (execmoduletester's own
// copy is buried in emt.Sync) and locks the offline-execution writers like the
// integration tool does, so periodic snapshot retiring doesn't fight the re-exec.
func setupOfflineExec(emt *ExecModuleTester, batchSize datasize.ByteSize, badBlockHalt bool) stagedsync.ExecuteBlockCfg {
	cfg := stagedsync.StageExecuteBlocksCfg(
		emt.DB,
		emt.cfg.Prune,
		batchSize,
		emt.ChainConfig,
		emt.Engine,
		&vm.Config{},
		emt.Notifications,
		emt.cfg.StateStream,
		badBlockHalt,
		emt.Dirs,
		emt.BlockReader,
		emt.cfg.Genesis,
		emt.cfg.Sync,
		exec.NewBlockReadAheader(),
	)
	if agg, ok := emt.DB.(dbstate.HasAgg); ok {
		if aggT, okT := agg.Agg().(*dbstate.Aggregator); okT {
			aggT.PresetOfflineExecution()
		}
	}
	return cfg
}

// execOneBatch runs a single batch in its own rwtx and its own SharedDomains
// (a fresh one per call avoids reusing a committed, spent one — same as the
// integration tool). doms.Commit commits the tx and refreshes the BranchCache.
// Returns the Execution stage progress after the batch.
func execOneBatch(ctx context.Context, emt *ExecModuleTester, cfg stagedsync.ExecuteBlockCfg, toBlock uint64, logger log.Logger) (uint64, error) {
	tx, err := emt.DB.BeginTemporalRw(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	doms, err := execctx.NewSharedDomains(ctx, tx, logger)
	if err != nil {
		return 0, err
	}
	defer doms.Close()
	doms.SetInMemHistoryReads(false)

	s, err := emt.Sync.StageState(stages.Execution, tx, true, false)
	if err != nil {
		return 0, err
	}

	err = stagedsync.SpawnExecuteBlocksStage(s, emt.Sync, doms, tx, toBlock, ctx, cfg, logger)
	if err != nil && !stagedsync.IsOnlyLoopExhausted(err) {
		return 0, err
	}

	progress, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return 0, err
	}
	if err := doms.Commit(ctx, tx); err != nil {
		return 0, err
	}
	return progress, nil
}
