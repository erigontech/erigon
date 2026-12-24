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

package integrity

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/genesisdb"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/checkpoint_sync"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
)

func CheckCaplinStateReplay(ctx context.Context, sc SamplerCfg, dirs datadir.Dirs, indexDB kv.RoDB, stateSnapshots *snapshotsync.CaplinStateSnapshots, beaconBlocks freezeblocks.BeaconSnapshotReader, beaconCfg *clparams.BeaconChainConfig, failFast bool, logger log.Logger) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if stateSnapshots == nil || beaconCfg == nil {
		return errors.New("CaplinStateReplay: caplin state snapshots are unavailable")
	}
	lastSlot := stateSnapshots.BlocksAvailable()
	if lastSlot == 0 {
		return fmt.Errorf("%w: no caplin state snapshots", ErrSkipped)
	}
	reader, err := newCaplinStateReplayReader(ctx, dirs, stateSnapshots, beaconBlocks, beaconCfg, logger)
	if err != nil {
		return fmt.Errorf("CaplinStateReplay: %w", err)
	}
	tx, err := indexDB.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var firstErr error
	report := caplinIntegrityReporter("CaplinStateReplay", logger, failFast, &firstErr)
	logEvery := time.NewTicker(20 * time.Second)
	defer logEvery.Stop()
	var checked uint64
	slots := func(yield func(uint64) bool) {
		for slot := range sc.NewSampler().BlockNums(0, lastSlot+1) {
			if !yield(slot) {
				return
			}
		}
		for back := uint64(0); back <= lastSlot && checked == 0 && firstErr == nil; back++ {
			if !yield(lastSlot - back) {
				return
			}
		}
	}
	for slot := range slots {
		hasBlock, slotErr := checkCaplinStateReplaySlot(ctx, tx, reader, beaconBlocks, slot)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return errors.Join(firstErr, ctxErr)
		}
		if hasBlock {
			checked++
		}
		if failure := report(slotErr); failure != nil {
			return failure
		}
		select {
		case <-logEvery.C:
			logger.Info("[integrity] CaplinStateReplay", "slot", slot, "lastSlot", lastSlot, "states", checked)
		default:
		}
	}
	if firstErr == nil && checked == 0 {
		return fmt.Errorf("CaplinStateReplay: compared no state: no slot up to %d has a block", lastSlot)
	}
	logger.Info("[integrity] CaplinStateReplay: compared state roots", "states", checked, "lastSlot", lastSlot)
	return firstErr
}

func newCaplinStateReplayReader(ctx context.Context, dirs datadir.Dirs, stateSnapshots *snapshotsync.CaplinStateSnapshots, beaconBlocks freezeblocks.BeaconSnapshotReader, beaconCfg *clparams.BeaconChainConfig, logger log.Logger) (reader *historical_states_reader.HistoricalStatesReader, err error) {
	defer recoverCaplinStateReplay(&err)
	genesisState, err := genesisdb.NewGenesisDB(beaconCfg, dirs.CaplinGenesis).ReadGenesisState()
	if err != nil {
		return nil, fmt.Errorf("read caplin genesis state: %w", err)
	}
	headState := synced_data.NewSyncedDataManager(beaconCfg, true)
	finalized, err := checkpoint_sync.ReadLocalFinalizedState(dirs, beaconCfg)
	switch {
	case errors.Is(err, os.ErrNotExist):
		logger.Warn("[integrity] CaplinStateReplay: no local finalized state, states with historical roots or summaries cannot be rebuilt", "dir", dirs.CaplinLatest)
	case err != nil:
		return nil, err
	default:
		if err := headState.OnHeadState(finalized); err != nil {
			return nil, fmt.Errorf("load local finalized state: %w", err)
		}
	}
	validators := state_accessors.NewStaticValidatorTable()
	if _, err := antiquary.FillStaticValidatorsTableIfNeeded(ctx, logger, stateSnapshots, validators); err != nil {
		return nil, fmt.Errorf("build the validator table from state events: %w", err)
	}
	return historical_states_reader.NewHistoricalStatesReader(beaconCfg, beaconBlocks, validators, genesisState, stateSnapshots, headState), nil
}

func checkCaplinStateReplaySlot(ctx context.Context, tx kv.Tx, reader *historical_states_reader.HistoricalStatesReader, beaconBlocks freezeblocks.BeaconSnapshotReader, slot uint64) (hasBlock bool, err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("CaplinStateReplay: slot %d: %w", slot, err)
		}
	}()
	defer recoverCaplinStateReplay(&err)
	block, err := beaconBlocks.ReadBeaconBlockBodyBySlot(ctx, tx, slot)
	if err != nil || block == nil {
		return false, err
	}
	rebuilt, err := reader.ReadHistoricalState(ctx, tx, slot)
	if err != nil {
		return true, fmt.Errorf("rebuild state: %w", err)
	}
	if rebuilt == nil {
		return true, errors.New("rebuild state: the reader returned no state")
	}
	root, err := rebuilt.HashSSZ()
	if err != nil {
		return true, fmt.Errorf("hash rebuilt state: %w", err)
	}
	if common.Hash(root) != block.Block.StateRoot {
		return true, fmt.Errorf("expected state root %s, got %s", block.Block.StateRoot.Hex(), common.Hash(root).Hex())
	}
	return true, nil
}

func recoverCaplinStateReplay(err *error) {
	if recovered := recover(); recovered != nil {
		*err = fmt.Errorf("panic while rebuilding state: %v, %s", recovered, dbg.Stack())
	}
}
