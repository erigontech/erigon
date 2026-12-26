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
	"path/filepath"
	"time"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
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

const CaplinStateReplaySampleDivisor = 10_000

var errNoFinalizedState = errors.New("no finalized state loaded")

func CheckCaplinStateReplay(ctx context.Context, sc SamplerCfg, dirs datadir.Dirs, indexDB kv.RoDB, stateSnapshots *snapshotsync.CaplinStateSnapshots, beaconBlocks freezeblocks.BeaconSnapshotReader, beaconCfg *clparams.BeaconChainConfig, failFast bool, logger log.Logger) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if stateSnapshots == nil || beaconCfg == nil {
		return errors.New("CaplinStateReplay: caplin state snapshots are unavailable")
	}
	lastSlot := stateSnapshots.BlocksAvailable()
	if lastSlot == 0 {
		return caplinStateReplayNoSlot(stateSnapshots)
	}
	if highest := stateSnapshots.SegmentsMax(); lastSlot < highest {
		logger.Warn("[integrity] CaplinStateReplay: a state table ends early, later slots are not sampled", "lastSlot", lastSlot, "highestTableEnd", highest)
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
	var checked, sampledWithoutBlock, withoutHistory, withoutBody, firstWithoutBody uint64
	var historyErr, bodyErr error
	sampling := true
	slots := func(yield func(uint64) bool) {
		for slot := range sc.NewSampler().BlockNums(0, lastSlot+1) {
			if !yield(slot) {
				return
			}
		}
		sampling = false
		for back, sampled := uint64(0), withoutBody; back <= lastSlot && checked == 0 && firstErr == nil && withoutHistory == 0 && withoutBody == sampled; back++ {
			if !yield(lastSlot - back) {
				return
			}
		}
	}
	for slot := range slots {
		compared, slotErr := checkCaplinStateReplaySlot(ctx, tx, reader, beaconBlocks, slot)
		switch {
		case errors.Is(slotErr, errNoFinalizedState):
			withoutHistory++
			historyErr, slotErr = slotErr, nil
		case errors.Is(slotErr, snapshot_format.ErrExecutionBodyNotFound):
			if withoutBody == 0 {
				firstWithoutBody, bodyErr = slot, slotErr
			}
			withoutBody++
			slotErr = nil
		case compared:
			checked++
		case sampling && slotErr == nil:
			sampledWithoutBlock++
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return errors.Join(firstErr, slotErr, ctxErr)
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
		if withoutHistory+withoutBody > 0 {
			return fmt.Errorf("%w: %w", ErrSkipped, errors.Join(historyErr, bodyErr))
		}
		return fmt.Errorf("CaplinStateReplay: compared no state: no slot up to %d has a block", lastSlot)
	}
	if withoutHistory > 0 {
		logger.Warn("[integrity] CaplinStateReplay: states that need history were not checked", "states", withoutHistory, "err", historyErr)
	}
	summary := []any{"states", checked, "lastSlot", lastSlot, "sampledWithoutBlock", sampledWithoutBlock, "withoutHistory", withoutHistory, "withoutBody", withoutBody}
	if withoutBody > 0 {
		summary = append(summary, "firstWithoutBody", firstWithoutBody)
	}
	logger.Info("[integrity] CaplinStateReplay: compared state roots", summary...)
	return firstErr
}

func caplinStateReplayNoSlot(stateSnapshots *snapshotsync.CaplinStateSnapshots) error {
	var hasSegments bool
	var hiddenTable string
	for _, table := range stateSnapshots.Types() {
		files, err := caplinSnapshotFiles(stateSnapshots.Dir(), table.Enum(), ".seg")
		if err != nil {
			return fmt.Errorf("CaplinStateReplay: %w", err)
		}
		hasSegments = hasSegments || len(files) > 0
		if hiddenTable == "" && stateSnapshots.VisibleSegmentsMaxTo(table.Enum()) == 0 {
			hiddenTable = table.Name()
		}
	}
	if !hasSegments {
		return fmt.Errorf("%w: no caplin state snapshots", ErrSkipped)
	}
	return fmt.Errorf("CaplinStateReplay: no slot can be replayed: state table %s has no visible segment", hiddenTable)
}

type replayHeadState struct {
	synced_data.SyncedData
	source  string
	loadErr error
}

func (h replayHeadState) HistoricalRootElementAtIndex(index int) (common.Hash, error) {
	if h.loadErr != nil {
		return common.Hash{}, h.loadErr
	}
	root, err := h.SyncedData.HistoricalRootElementAtIndex(index)
	if err != nil {
		err = fmt.Errorf("%s: %w", h.source, err)
	}
	return root, err
}

func (h replayHeadState) HistoricalSummaryElementAtIndex(index int) (*cltypes.HistoricalSummary, error) {
	if h.loadErr != nil {
		return nil, h.loadErr
	}
	summary, err := h.SyncedData.HistoricalSummaryElementAtIndex(index)
	if err != nil {
		err = fmt.Errorf("%s: %w", h.source, err)
	}
	return summary, err
}

func newCaplinStateReplayReader(ctx context.Context, dirs datadir.Dirs, stateSnapshots *snapshotsync.CaplinStateSnapshots, beaconBlocks freezeblocks.BeaconSnapshotReader, beaconCfg *clparams.BeaconChainConfig, logger log.Logger) (reader *historical_states_reader.HistoricalStatesReader, err error) {
	defer recoverCaplinStateReplay(&err)
	genesisState, err := genesisdb.NewGenesisDB(beaconCfg, dirs.CaplinGenesis).ReadGenesisState()
	if err != nil {
		return nil, fmt.Errorf("read caplin genesis state: %w", err)
	}
	headState := synced_data.NewSyncedDataManager(beaconCfg, true)
	history := replayHeadState{SyncedData: headState}
	finalizedPath := filepath.Join(dirs.CaplinLatest, clparams.LatestFinalizedStateFileName)
	finalized, err := checkpoint_sync.ReadLocalFinalizedState(dirs, beaconCfg, genesisState.GenesisValidatorsRoot())
	if err == nil {
		err = headState.OnHeadState(finalized)
	}
	switch {
	case errors.Is(err, os.ErrNotExist):
		history.loadErr = fmt.Errorf("%w from %s: %w", errNoFinalizedState, finalizedPath, err)
	case err != nil:
		history.loadErr = fmt.Errorf("no finalized state loaded from %s: %w", finalizedPath, err)
	default:
		history.source = fmt.Sprintf("finalized state %s at slot %d", finalizedPath, finalized.Slot())
		logger.Info("[integrity] CaplinStateReplay: loaded local finalized state", "file", finalizedPath, "slot", finalized.Slot())
	}
	if err != nil {
		logger.Warn("[integrity] CaplinStateReplay: no local finalized state loaded", "file", finalizedPath, "err", err)
	}
	validators := state_accessors.NewStaticValidatorTable()
	if _, err := antiquary.FillStaticValidatorsTableIfNeeded(ctx, logger, stateSnapshots, validators); err != nil {
		return nil, fmt.Errorf("build the validator table from state events: %w", err)
	}
	return historical_states_reader.NewHistoricalStatesReader(beaconCfg, beaconBlocks, validators, genesisState, stateSnapshots, history), nil
}

func checkCaplinStateReplaySlot(ctx context.Context, tx kv.Tx, reader *historical_states_reader.HistoricalStatesReader, beaconBlocks freezeblocks.BeaconSnapshotReader, slot uint64) (compared bool, err error) {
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
		return false, fmt.Errorf("rebuild state: %w", err)
	}
	if rebuilt == nil {
		return false, errors.New("rebuild state: the reader returned no state")
	}
	root, err := rebuilt.HashSSZ()
	if err != nil {
		return false, fmt.Errorf("hash rebuilt state: %w", err)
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
