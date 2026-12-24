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

package antiquary

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
)

func (s *Antiquary) loopStates(ctx context.Context) {
	// Execute this each second
	reqRetryTimer := time.NewTicker(100 * time.Millisecond)
	defer reqRetryTimer.Stop()

	if !initial_state.IsGenesisStateSupported(clparams.NetworkType(s.cfg.DepositNetworkID)) {
		s.logger.Warn("Genesis state is not supported for this network, no historical states data will be available")
		return
	}
	_, beforeFinalized, err := s.readHistoricalProcessingProgress(ctx)
	if err != nil {
		s.logger.Error("Failed to read historical processing progress", "err", err)
		return
	}

	for {
		select {
		// Check if we are behind finalized
		case <-reqRetryTimer.C:
			if !s.backfilled.Load() {
				continue
			}
			// Check if we are behind finalized
			_, finalized, err := s.readHistoricalProcessingProgress(ctx)
			if err != nil {
				s.logger.Error("Failed to read historical processing progress", "err", err)
				continue
			}
			if s.sn == nil || s.syncedData.Syncing() {
				continue
			}

			// We wait for updated finality.
			if finalized == beforeFinalized {
				continue
			}
			beforeFinalized = finalized

			if err := s.IncrementBeaconState(ctx, finalized+1); err != nil {
				if s.currentState != nil {
					s.logger.Warn("Could not to increment beacon state, trying again later", "err", err, "slot", s.currentState.Slot())
				} else {
					s.logger.Warn("Failed to increment beacon state", "err", err)
				}
				s.currentState = nil
				time.Sleep(5 * time.Second)
			}

		case <-ctx.Done():
			return
		}
	}
}

func (s *Antiquary) readHistoricalProcessingProgress(ctx context.Context) (progress, finalized uint64, err error) {
	var tx kv.Tx
	tx, err = s.mainDB.BeginRo(ctx)
	if err != nil {
		return
	}
	defer tx.Rollback()
	progress, err = state_accessors.GetStateProcessingProgress(tx)
	if err != nil {
		return
	}
	if s.stateSn != nil {
		progress = max(progress, s.stateSn.BlocksAvailable())
	}

	finalized, err = beacon_indicies.ReadHighestFinalized(tx)
	if err != nil {
		return
	}
	return
}

func FillStaticValidatorsTableIfNeeded(logger log.Logger, stateSn *snapshotsync.CaplinStateSnapshots, validatorsTable *state_accessors.StaticValidatorTable) (bool, error) {
	if stateSn == nil || validatorsTable.Slot() != 0 {
		return false, nil
	}
	if err := stateSn.OpenFolder(); err != nil {
		return false, err
	}
	throughSlot := stateSn.BlocksAvailable()
	if throughSlot == 0 {
		return false, nil
	}
	stateSnRoTx := stateSn.View()
	defer stateSnRoTx.Close()
	log.Info("[Caplin-Archive] filling validators table", "from", 0, "to", throughSlot)
	logTicker := time.NewTicker(10 * time.Second)
	defer logTicker.Stop()
	start := time.Now()
	for slot := uint64(0); slot <= throughSlot; slot++ {
		select {
		case <-logTicker.C:
			log.Info("[Caplin-Archive] Filled validators table", "progress", fmt.Sprintf("%d/%d", slot, throughSlot))
		default:
		}
		seg, ok := stateSnRoTx.VisibleSegment(slot, kv.StateEvents)
		if !ok {
			return false, fmt.Errorf("segment not found for slot %d", slot)
		}
		buf, err := seg.Get(slot)
		if err != nil {
			return false, err
		}
		if len(buf) == 0 {
			continue
		}
		event := state_accessors.NewStateEventsFromBytes(buf)
		if err := state_accessors.ReplayEvents(
			func(validatorIndex uint64, validator solid.ValidatorView) error {
				return validatorsTable.AddValidator(validator, validatorIndex, slot)
			},
			func(validatorIndex uint64, exitEpoch uint64) error {
				return validatorsTable.AddExitEpoch(validatorIndex, slot, exitEpoch)
			},
			func(validatorIndex uint64, withdrawableEpoch uint64) error {
				return validatorsTable.AddWithdrawableEpoch(validatorIndex, slot, withdrawableEpoch)
			},
			func(validatorIndex uint64, withdrawalCredentials common.Hash) error {
				return validatorsTable.AddWithdrawalCredentials(validatorIndex, slot, withdrawalCredentials)
			},
			func(validatorIndex uint64, activationEpoch uint64) error {
				return validatorsTable.AddActivationEpoch(validatorIndex, slot, activationEpoch)
			},
			func(validatorIndex uint64, activationEligibilityEpoch uint64) error {
				return validatorsTable.AddActivationEligibility(validatorIndex, slot, activationEligibilityEpoch)
			},
			func(validatorIndex uint64, slashed bool) error {
				return validatorsTable.AddSlashed(validatorIndex, slot, slashed)
			},
			event,
		); err != nil {
			return false, fmt.Errorf("replay validator events at slot %d: %w", slot, err)
		}
	}
	validatorsTable.SetSlot(throughSlot)
	logger.Info("[Antiquary] Filled static validators table", "slots", throughSlot, "elapsed", time.Since(start))
	return true, nil
}

const stateAntiquaryMaxSlotsPerCommit uint64 = 4 * clparams.SlotsPerDump

// seedPQRegistrations makes the lists of the state the baseline of the collector, so the first row does not repeat
// unchanged lists. It applies to a Heze lineage state, and to a state still before Heze whose scanned slot is past the
// fork slot: the row at the missed fork slot was written from this same state. The slot of the last row at or before
// the scanned slot, in the table or the snapshots, becomes the previous-row slot of the first new row.
func (s *Antiquary) seedPQRegistrations(tx kv.Tx, collector *beaconStatesCollector) error {
	scanned := max(s.currentState.Slot(), s.stateScannedThrough)
	if !s.currentState.Version().IsHezeLineage() && scanned/s.cfg.SlotsPerEpoch < s.cfg.HezeForkEpoch {
		return nil
	}
	view := s.stateSn.View()
	defer view.Close()
	lastRowSlot, err := lastPQRegistrationsRowSlot(state_accessors.GetValFnTxAndSnapshot(tx, view), scanned)
	if err != nil {
		return err
	}
	return collector.seedPQRegistrationsFromState(s.currentState, lastRowSlot)
}

// lastPQRegistrationsRowSlot returns the slot of the last row at or before the slot. Every dump slot from the fork
// slot has a row, so the search stops at the dump slot.
func lastPQRegistrationsRowSlot(getter state_accessors.GetValFn, slot uint64) (uint64, error) {
	for dumpSlot := slot - slot%clparams.SlotsPerDump; ; slot-- {
		row, err := getter(kv.PQRegistrations, base_encoding.Encode64ToBytes4(slot))
		if err != nil {
			return 0, err
		}
		if len(row) != 0 {
			return slot, nil
		}
		if slot == dumpSlot {
			return base_encoding.PQRegistrationsNoPreviousRow, nil
		}
	}
}

func (s *Antiquary) IncrementBeaconState(ctx context.Context, to uint64) error {
	// Check if you need to fill the static validators table
	refilledStaticValidators, err := FillStaticValidatorsTableIfNeeded(s.logger, s.stateSn, s.validatorsTable)
	if err != nil {
		return err
	}

	tx, err := s.mainDB.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// maps which validators changes
	changedValidators := &sync.Map{}

	if refilledStaticValidators {
		s.validatorsTable.ForEach(func(validatorIndex uint64, validator *state_accessors.StaticValidator) bool {
			changedValidators.Store(validatorIndex, struct{}{})
			return true
		})
	}

	stateAntiquaryCollector := newBeaconStatesCollector(s.cfg, s.dirs.Tmp, s.logger)
	defer stateAntiquaryCollector.close()

	freshState := s.currentState == nil
	if err := s.initializeStateAntiquaryIfNeeded(ctx, tx); err != nil {
		return err
	}
	if err := s.seedPQRegistrations(tx, stateAntiquaryCollector); err != nil {
		return err
	}
	if freshState {
		// A reconstruction resumed with backoff can re-flush rows the prune
		// marker already passed; floor the markers so those rows stay prunable.
		if err := s.floorStatePruneMarkers(ctx, s.currentState.Slot()); err != nil {
			return err
		}
	}
	if s.currentState.Slot() == s.genesisState.Slot() {
		// Collect genesis state if we are at genesis
		seededRowSlot := stateAntiquaryCollector.lastPQRowSlot
		stateAntiquaryCollector.lastPQRowSlot = base_encoding.PQRegistrationsNoPreviousRow
		if err := stateAntiquaryCollector.addGenesisState(s.currentState); err != nil {
			return err
		}
		if seededRowSlot != base_encoding.PQRegistrationsNoPreviousRow {
			stateAntiquaryCollector.lastPQRowSlot = seededRowSlot
		}
		// Mark all validators as touched because we just initizialized the whole state.
		var addErr error
		s.currentState.ForEachValidator(func(v solid.ValidatorView, index, total int) bool {
			changedValidators.Store(uint64(index), struct{}{})
			if addErr = s.validatorsTable.AddValidator(v, uint64(index), 0); addErr != nil {
				return false
			}
			return true
		})
		if addErr != nil {
			return fmt.Errorf("genesis validators table init: %w", addErr)
		}
	}
	s.validatorsTable.SetSlot(s.currentState.Slot())

	logLvl := log.LvlInfo
	if to-s.currentState.Slot() < 96 {
		logLvl = log.LvlDebug
	}
	start := time.Now()

	// Use this as the event slot (it will be incremented by 1 each time we process a block)
	slot := max(s.currentState.Slot(), s.stateScannedThrough) + 1

	events := state_accessors.NewStateEvents()
	slashingOccurred := false
	// setup the events handler for historical states replay.
	s.currentState.SetEvents(raw.Events{
		OnNewSlashingSegment: func(index int, segment uint64) error {
			slashingOccurred = true
			return nil
		},
		OnRandaoMixChange: func(index int, mix [32]byte) error {
			return stateAntiquaryCollector.collectIntraEpochRandaoMix(slot, mix)
		},
		OnNewValidator: func(index int, v solid.ValidatorView, balance uint64) error {
			changedValidators.Store(uint64(index), struct{}{})
			events.AddValidator(uint64(index), v)
			return s.validatorsTable.AddValidator(v, uint64(index), slot)
		},
		OnNewValidatorActivationEpoch: func(index int, epoch uint64) error {
			changedValidators.Store(uint64(index), struct{}{})
			events.ChangeActivationEpoch(uint64(index), epoch)
			return s.validatorsTable.AddActivationEpoch(uint64(index), slot, epoch)
		},
		OnNewValidatorExitEpoch: func(index int, epoch uint64) error {
			changedValidators.Store(uint64(index), struct{}{})
			events.ChangeExitEpoch(uint64(index), epoch)
			return s.validatorsTable.AddExitEpoch(uint64(index), slot, epoch)
		},
		OnNewValidatorWithdrawableEpoch: func(index int, epoch uint64) error {
			changedValidators.Store(uint64(index), struct{}{})
			events.ChangeWithdrawableEpoch(uint64(index), epoch)
			return s.validatorsTable.AddWithdrawableEpoch(uint64(index), slot, epoch)
		},
		OnNewValidatorSlashed: func(index int, newSlashed bool) error {
			changedValidators.Store(uint64(index), struct{}{})
			events.ChangeSlashed(uint64(index), newSlashed)
			return s.validatorsTable.AddSlashed(uint64(index), slot, newSlashed)
		},
		OnNewValidatorActivationEligibilityEpoch: func(index int, epoch uint64) error {
			changedValidators.Store(uint64(index), struct{}{})
			events.ChangeActivationEligibilityEpoch(uint64(index), epoch)
			return s.validatorsTable.AddActivationEligibility(uint64(index), slot, epoch)
		},
		OnNewValidatorWithdrawalCredentials: func(index int, wc []byte) error {
			changedValidators.Store(uint64(index), struct{}{})
			events.ChangeWithdrawalCredentials(uint64(index), common.BytesToHash(wc))
			return s.validatorsTable.AddWithdrawalCredentials(uint64(index), slot, common.BytesToHash(wc))
		},
		OnEpochBoundary: func(epoch uint64) error {
			if err := stateAntiquaryCollector.storeEpochData(s.currentState); err != nil {
				return err
			}
			if err := stateAntiquaryCollector.collectPtcWindowEpoch(s.currentState); err != nil {
				return err
			}
			var prevEpoch uint64
			if epoch > 0 {
				prevEpoch = epoch - 1
			}
			mix := s.currentState.GetRandaoMixes(prevEpoch)
			if err := stateAntiquaryCollector.collectEpochRandaoMix(prevEpoch, mix); err != nil {
				return err
			}
			// Write active validator indicies
			if err := stateAntiquaryCollector.collectActiveIndices(
				prevEpoch,
				s.currentState.GetActiveValidatorsIndices(prevEpoch),
			); err != nil {
				return err
			}
			if err := stateAntiquaryCollector.collectActiveIndices(
				epoch,
				s.currentState.GetActiveValidatorsIndices(epoch),
			); err != nil {
				return err
			}
			return nil
		},
		OnNewBlockRoot: func(index int, root common.Hash) error {
			return stateAntiquaryCollector.collectBlockRoot(s.currentState.Slot(), root)
		},
		OnNewStateRoot: func(index int, root common.Hash) error {
			return stateAntiquaryCollector.collectStateRoot(s.currentState.Slot(), root)
		},
		OnNewNextSyncCommittee: func(committee *solid.SyncCommittee) error {
			return stateAntiquaryCollector.collectNextSyncCommittee(slot, committee)
		},
		OnNewCurrentSyncCommittee: func(committee *solid.SyncCommittee) error {
			return stateAntiquaryCollector.collectCurrentSyncCommittee(slot, committee)
		},
		OnAppendEth1Data: func(data *cltypes.Eth1Data) error {
			return stateAntiquaryCollector.collectEth1DataVote(slot, data)
		},
	})
	log.Log(logLvl, "Starting state processing", "from", slot, "to", to)
	// Set up a timer to log progress
	progressTimer := time.NewTicker(1 * time.Minute)
	defer progressTimer.Stop()
	prevSlot := slot
	startSlot := slot
	first := false
	timeBeforeCommit := 30 * time.Minute
	blocksProcessed := 0

	startLoop := time.Now()

	commitBatch := func() error {
		rwTx, err := s.mainDB.BeginRw(ctx)
		if err != nil {
			return err
		}
		defer rwTx.Rollback()
		if err := stateAntiquaryCollector.flush(ctx, rwTx); err != nil {
			return err
		}
		if err := state_accessors.SetStateProcessingProgress(rwTx, s.currentState.Slot()); err != nil {
			return err
		}
		s.validatorsTable.SetSlot(s.currentState.Slot())
		buf := &bytes.Buffer{}
		var writeErr error
		s.validatorsTable.ForEach(func(validatorIndex uint64, validator *state_accessors.StaticValidator) bool {
			if _, ok := changedValidators.Load(validatorIndex); !ok {
				return true
			}
			buf.Reset()
			if writeErr = validator.Serialize(buf); writeErr != nil {
				return false
			}
			if writeErr = rwTx.Put(kv.StaticValidators, base_encoding.Encode64ToBytes4(validatorIndex), bytes.Clone(buf.Bytes())); writeErr != nil {
				return false
			}
			return true
		})
		if writeErr != nil {
			return writeErr
		}
		return rwTx.Commit()
	}
	lastCommitSlot := slot

	// A restored table shorter than the state it tracks is truncated; fail rather
	// than silently mis-handle validators past the cut.
	if got, want := s.validatorsTable.Length(), s.currentState.ValidatorLength(); got < want {
		return fmt.Errorf("static validators table has %d entries, state at slot %d has %d validators (truncated table)", got, s.currentState.Slot(), want)
	}

	var prevEffectiveBalances, newEffectiveBalances []byte
	for ; slot < to && startLoop.Add(timeBeforeCommit).After(time.Now()); slot++ {
		// Bound each mdbx commit: once maxSlotsPerCommit slots have accumulated,
		// flush + commit them and start a fresh collector, so no single commit
		// carries a huge retired-page list.
		if slot-lastCommitSlot >= s.maxSlotsPerCommit {
			if err := commitBatch(); err != nil {
				return err
			}
			last, lastRoots, lastRowSlot := stateAntiquaryCollector.lastPQRegistrations, stateAntiquaryCollector.lastPQRoots, stateAntiquaryCollector.lastPQRowSlot
			stateAntiquaryCollector.close()
			stateAntiquaryCollector = newBeaconStatesCollector(s.cfg, s.dirs.Tmp, s.logger)
			stateAntiquaryCollector.lastPQRegistrations, stateAntiquaryCollector.lastPQRoots, stateAntiquaryCollector.lastPQRowSlot = last, lastRoots, lastRowSlot
			changedValidators = &sync.Map{}
			lastCommitSlot = slot
			s.pruneFrozenStateTables(ctx, s.currentState.Slot())
		}
		slashingOccurred = false // Set this to false at the beginning of each slot.

		isDumpSlot := slot%clparams.SlotsPerDump == 0
		block, err := s.snReader.ReadBlockBySlot(ctx, tx, slot)
		if err != nil {
			return err
		}
		prevValidatorSetLength := s.currentState.ValidatorLength()
		prevEpoch := state.Epoch(s.currentState)

		// If we have a missed block, we just skip it.
		if block == nil {
			if isDumpSlot {
				if err := stateAntiquaryCollector.collectBalancesDump(slot, s.rawBalances()); err != nil {
					return err
				}
				if err := stateAntiquaryCollector.collectEffectiveBalancesDump(slot, s.currentState.ValidatorSet()); err != nil {
					return err
				}
				if s.currentState.Version() >= clparams.ElectraVersion {
					if err := stateAntiquaryCollector.collectPendingDepositsDump(slot, s.currentState.PendingDeposits()); err != nil {
						return err
					}
					if err := stateAntiquaryCollector.collectPendingConsolidationsDump(slot, s.currentState.PendingConsolidations()); err != nil {
						return err
					}
					if err := stateAntiquaryCollector.collectPendingWithdrawalsDump(slot, s.currentState.PendingPartialWithdrawals()); err != nil {
						return err
					}
				}
				if s.currentState.Version() >= clparams.GloasVersion {
					if err := stateAntiquaryCollector.collectBuildersDump(slot, s.currentState.GetBuilders()); err != nil {
						return err
					}
					if err := stateAntiquaryCollector.collectBuilderPendingWithdrawalsDump(slot, s.currentState.GetBuilderPendingWithdrawals()); err != nil {
						return err
					}
					if err := stateAntiquaryCollector.collectPayloadExpectedWithdrawalsDump(slot, s.currentState.GetPayloadExpectedWithdrawals()); err != nil {
						return err
					}
				}
			}
			if snapshotsync.PQRegistrationsRowRequired(s.cfg, slot) {
				if err := stateAntiquaryCollector.collectPQRegistrations(slot, s.currentState, true); err != nil {
					return err
				}
			}
			if slot%s.cfg.SlotsPerEpoch == 0 {
				if err := stateAntiquaryCollector.collectBalancesDiffs(slot, s.balances32, s.rawBalances()); err != nil {
					return err
				}
				s.balances32, s.rawBuf = s.rawBuf, s.balances32
			}
			continue
		}
		// snapshot before TransitionState mutates the validator buffer in place
		prevEffectiveBalances = base_encoding.AppendEffectiveBalances(prevEffectiveBalances[:0], s.currentState.ValidatorSet())

		fullValidation := slot%1000 == 0 || first
		blockRewardsCollector := &eth2.BlockRewardsCollector{}

		stateAntiquaryCollector.preStateTransitionHook(s.currentState)
		reachesGloasFork := s.currentState.Version() < clparams.GloasVersion && block.Block.Slot/s.cfg.SlotsPerEpoch >= s.cfg.GloasForkEpoch
		var forkSlot uint64
		if reachesGloasFork {
			forkSlot = s.cfg.GloasForkEpoch * s.cfg.SlotsPerEpoch
		}
		if reachesGloasFork && s.currentState.Slot() < forkSlot && block.Block.Slot > forkSlot {
			if err := transition.DefaultMachine.ProcessSlots(s.currentState, forkSlot); err != nil {
				return err
			}
			if err := stateAntiquaryCollector.collectPtcWindowEpoch(s.currentState); err != nil {
				return err
			}
		}
		// We sanity check the state every 1k slots or when we start.
		var transitionErr error
		if fullValidation {
			transitionErr = transition.TransitionState(s.currentState, block, blockRewardsCollector, true)
		} else {
			transitionErr = transition.TransitionStateForReplay(s.currentState, block, blockRewardsCollector)
		}
		if transitionErr != nil {
			return transitionErr
		}
		if reachesGloasFork && block.Block.Slot == forkSlot {
			if err := stateAntiquaryCollector.collectPtcWindowEpoch(s.currentState); err != nil {
				return err
			}
		}
		// if s.currentState.Slot() == 3751254 {
		// 	s.dumpFullBeaconState()
		// }
		blocksProcessed++

		first = false

		// dump the whole slashings vector, if the slashing actually occurred.
		if slashingOccurred {
			if err := stateAntiquaryCollector.collectSlashings(slot, s.currentState.RawSlashings()); err != nil {
				return err
			}
		}

		if err := stateAntiquaryCollector.storeSlotData(s.currentState, blockRewardsCollector); err != nil {
			return err
		}

		if err := stateAntiquaryCollector.collectStateEvents(slot, events); err != nil {
			return err
		}
		events.Reset()

		if isDumpSlot {
			if err := stateAntiquaryCollector.collectBalancesDump(slot, s.rawBalances()); err != nil {
				return err
			}
			if err := stateAntiquaryCollector.collectEffectiveBalancesDump(slot, s.currentState.ValidatorSet()); err != nil {
				return err
			}
			if s.currentState.Version() >= clparams.ElectraVersion {
				log.Debug("not-found dumping electra queues", "slot", slot, "pendingDeposits", s.currentState.PendingDeposits().Len(), "pendingConsolidations", s.currentState.PendingConsolidations().Len(), "pendingWithdrawals", s.currentState.PendingPartialWithdrawals().Len())
				if err := stateAntiquaryCollector.collectPendingDepositsDump(slot, s.currentState.PendingDeposits()); err != nil {
					return err
				}
				if err := stateAntiquaryCollector.collectPendingConsolidationsDump(slot, s.currentState.PendingConsolidations()); err != nil {
					return err
				}
				if err := stateAntiquaryCollector.collectPendingWithdrawalsDump(slot, s.currentState.PendingPartialWithdrawals()); err != nil {
					return err
				}
			}
			if s.currentState.Version() >= clparams.GloasVersion {
				if err := stateAntiquaryCollector.collectBuildersDump(slot, s.currentState.GetBuilders()); err != nil {
					return err
				}
				if err := stateAntiquaryCollector.collectBuilderPendingWithdrawalsDump(slot, s.currentState.GetBuilderPendingWithdrawals()); err != nil {
					return err
				}
				if err := stateAntiquaryCollector.collectPayloadExpectedWithdrawalsDump(slot, s.currentState.GetPayloadExpectedWithdrawals()); err != nil {
					return err
				}
			}
		}
		// collect current diffs.
		if err := stateAntiquaryCollector.collectBalancesDiffs(slot, s.balances32, s.rawBalances()); err != nil {
			return err
		}

		if s.currentState.Version() >= clparams.ElectraVersion {
			if err := stateAntiquaryCollector.collectElectraQueuesDiffs(slot, s.currentState.PendingDeposits(), s.currentState.PendingConsolidations(), s.currentState.PendingPartialWithdrawals()); err != nil {
				return err
			}
		}
		if s.currentState.Version() >= clparams.GloasVersion {
			if err := stateAntiquaryCollector.collectGloasQueuesDiffs(slot, s.currentState.GetBuilders(), s.currentState.GetBuilderPendingWithdrawals(), s.currentState.GetPayloadExpectedWithdrawals()); err != nil {
				return err
			}
			if err := stateAntiquaryCollector.collectExecutionPayloadAvailability(slot, s.currentState.GetExecutionPayloadAvailability()); err != nil {
				return err
			}
			if err := stateAntiquaryCollector.collectBuilderPendingPayments(slot, s.currentState.GetBuilderPendingPayments()); err != nil {
				return err
			}
			if err := stateAntiquaryCollector.collectLatestExecutionPayloadBid(slot, s.currentState.GetLatestExecutionPayloadBid()); err != nil {
				return err
			}
		}
		if s.currentState.Version().IsHezeLineage() {
			if err := stateAntiquaryCollector.collectPQRegistrations(slot, s.currentState, snapshotsync.PQRegistrationsRowRequired(s.cfg, slot)); err != nil {
				return err
			}
		}
		// If we find an epoch, we need to reset the diffs.
		if slot%s.cfg.SlotsPerEpoch == 0 {
			s.balances32, s.rawBuf = s.rawBuf, s.balances32
		}

		// antiquate diffs
		isEpochCrossed := prevEpoch != state.Epoch(s.currentState)

		if prevValidatorSetLength != s.currentState.ValidatorLength() || isEpochCrossed {
			newEffectiveBalances = base_encoding.AppendEffectiveBalances(newEffectiveBalances[:0], s.currentState.ValidatorSet())
			if err := stateAntiquaryCollector.collectEffectiveBalancesDiffs(slot, prevEffectiveBalances, newEffectiveBalances); err != nil {
				return err
			}
			if s.currentState.Version() >= clparams.AltairVersion {
				s.rawBuf = s.currentState.RawInactivityScores(s.rawBuf[:0])
				if err := stateAntiquaryCollector.collectInactivityScores(slot, s.rawBuf); err != nil {
					return err
				}
			}
		}
		// We now do some post-processing on the state.
		select {
		case <-progressTimer.C:
			slotsPerSec := float64(slot-prevSlot) / time.Minute.Seconds()
			progress := 0.0
			if to > startSlot {
				progress = float64(slot-startSlot) / float64(to-startSlot) * 100
			}
			log.Log(logLvl, "[Caplin-Archive] Historical States reconstruction",
				"slot", slot, "to", to,
				"slots/sec", fmt.Sprintf("%.2f", slotsPerSec),
				"progress", fmt.Sprintf("%.1f%%", progress),
				"eta", utils.ETA(to-slot, slotsPerSec))
			prevSlot = slot
		default:
		}
	}
	tx.Rollback()

	log.Debug("Finished beacon state iteration", "elapsed", time.Since(start))

	log.Log(logLvl, "Stopped Caplin to load states")
	start = time.Now()
	// Flush + commit the remaining slots since the last in-loop commit.
	if err := commitBatch(); err != nil {
		return err
	}
	s.stateScannedThrough = slot - 1
	endTime := time.Since(start)
	stateRoot, err := s.currentState.HashSSZ()
	if err != nil {
		return err
	}

	log.Info("[Caplin-Archive] Historical states antiquated", "slot", s.currentState.Slot(), "root", common.Hash(stateRoot), "latency", endTime)
	if s.stateSn != nil {
		if err := s.stateSn.OpenFolder(); err != nil {
			return err
		}
	}
	// At tip this is the only prune site that runs on every call: the in-loop
	// site needs a maxSlotsPerCommit batch and the snapgen site a fresh dump.
	s.pruneFrozenStateTables(ctx, s.currentState.Slot())

	dumpedTo, err := s.dumpCaplinStateIfDue(ctx)
	if err != nil {
		return err
	}

	s.removeStateOverlapsAndSeed(ctx, dumpedTo)
	s.mergeStateFiles(ctx)

	return nil
}

func (s *Antiquary) mergeStateFiles(ctx context.Context) {
	if !s.snapgen || s.stateSn == nil {
		return
	}
	var onMerge func([]string) error
	var onDelete func(context.Context, []string) error
	if s.downloader != nil {
		onMerge = func(l []string) error { return s.downloader.Seed(ctx, l) }
		onDelete = s.downloader.Delete
	}
	s.stateMerges.run = func() error { return s.stateSn.MergeCaplinState(ctx, onMerge, onDelete) }
	s.stateMerges.onError = func(err error) { s.logger.Warn("[Antiquary] Failed to merge state segments", "err", err) }
	s.stateMerges.attempt(func() bool { return ctx.Err() != nil })
}

// removeStateOverlapsAndSeed removes before seeding, so a subset the dump supersedes is not
// hashed and announced microseconds before it is unlinked.
func (s *Antiquary) removeStateOverlapsAndSeed(ctx context.Context, dumpedTo uint64) {
	if s.stateSn == nil {
		return
	}
	dropped := map[string]struct{}{}
	var onDelete func(l []string) error
	if s.downloader != nil {
		onDelete = func(l []string) error {
			for _, name := range l {
				dropped[filepath.Base(name)] = struct{}{}
			}
			return s.downloader.Delete(ctx, l)
		}
	}
	if err := s.stateSn.RemoveOverlaps(onDelete); err != nil {
		s.logger.Warn("[Antiquary] Failed to remove overlaps", "err", err)
	}
	if dumpedTo == 0 || s.downloader == nil {
		return
	}
	// A removal that failed part-way leaves superseded subsets in the dirty set, and
	// announcing one re-adds what Delete was just asked to drop.
	// From 0, not the dump's start: a per-type resume can dump a new type from genesis.
	all := s.stateSn.SegFileNames(0, dumpedTo)
	names := make([]string, 0, len(all))
	for _, name := range all {
		if _, ok := dropped[filepath.Base(name)]; ok {
			continue
		}
		names = append(names, name)
	}
	if len(names) == 0 {
		return
	}
	if err := s.downloader.Seed(ctx, names); err != nil {
		s.logger.Warn("[Antiquary] Failed to add items to bittorrent", "err", err)
	}
}

// dumpCaplinStateIfDue reports the slot dumped to, or 0 when nothing was due.
func (s *Antiquary) dumpCaplinStateIfDue(ctx context.Context) (uint64, error) {
	if !s.snapgen || s.stateSn == nil {
		return 0, nil
	}
	const blocksPerStatefulFile uint64 = 10_000
	from := s.stateSn.BlocksAvailable() + 1
	if from+blocksPerStatefulFile+safetyMargin > s.currentState.Slot() {
		return 0, nil
	}
	to := s.currentState.Slot()
	if to < (safetyMargin + blocksPerStatefulFile) {
		return 0, nil
	}
	to -= (safetyMargin + blocksPerStatefulFile)
	// planStateDump floors toSlot to a whole file; reporting the unaligned value re-seeds
	// on every finalized update until the next boundary.
	to = (to / blocksPerStatefulFile) * blocksPerStatefulFile
	if from >= to {
		return 0, nil
	}
	if err := s.stateSn.DumpCaplinState(
		ctx,
		to,
		blocksPerStatefulFile,
		s.sn.Salt,
		s.dirs,
		1,
		log.LvlInfo,
		s.logger,
	); err != nil {
		return 0, err
	}
	if err := s.stateSn.OpenFolder(); err != nil {
		return 0, err
	}
	// Prune only after OpenFolder: coverage must include the just-frozen range.
	s.pruneFrozenStateTables(ctx, s.currentState.Slot())
	return to, nil
}

func (s *Antiquary) initializeStateAntiquaryIfNeeded(ctx context.Context, tx kv.Tx) error {
	if s.currentState != nil {
		return nil
	}
	// Start by reading the state processing progress
	targetSlot, err := state_accessors.GetStateProcessingProgress(tx)
	if err != nil {
		return err
	}
	if s.stateSn != nil {
		targetSlot = max(targetSlot, s.stateSn.BlocksAvailable())
	}
	var snapshotView *snapshotsync.CaplinStateView
	if s.stateSn != nil {
		snapshotView = s.stateSn.View()
		defer snapshotView.Close()
	}
	getter := state_accessors.GetValFnTxAndSnapshot(tx, snapshotView)
	forcedAttempt, forceForkReplay, err := ptcWindowEpochReconstructionStart(tx, s.cfg, s.genesisState.Slot(), targetSlot, getter)
	if err != nil {
		return err
	}
	if forceForkReplay {
		s.logger.Warn("re-processing states from the Gloas fork because PtcWindowEpoch is missing", "slot", forcedAttempt)
		targetSlot = forcedAttempt
	}
	// We want to backoff by some slots until we get a correct state from DB.
	// we start from 10 * clparams.SlotsPerDump.
	backoffStrides := uint64(10)
	backoffStep := backoffStrides

	historicalReader := historical_states_reader.NewHistoricalStatesReader(s.cfg, s.snReader, s.validatorsTable, s.genesisState, s.stateSn, s.syncedData)

	for {
		var attempt uint64
		if forceForkReplay {
			attempt = forcedAttempt
			forceForkReplay = false
		} else {
			attempt, err = computeSlotToBeRequested(tx, s.cfg, s.genesisState.Slot(), targetSlot, backoffStep)
			if err != nil {
				return err
			}
		}
		// If we are attempting slot=0 then we are at genesis.
		if attempt == s.genesisState.Slot() {
			s.currentState, err = s.genesisState.Copy()
			if err != nil {
				return err
			}
			break
		}

		// progress not 0 ? we need to load the state from the DB
		s.currentState, err = historicalReader.ReadHistoricalState(ctx, tx, attempt)
		if err != nil {
			if shouldBackoffHistoricalStateRead(err) {
				log.Warn("historical snapshot data missing or corrupt, backing off to re-antiquate", "slot", attempt, "err", err)
				backoffStep += backoffStrides
				continue
			}
			return fmt.Errorf("failed to read historical state at slot %d: %w", attempt, err)
		}

		if s.currentState == nil {
			log.Warn("historical state not found, backoff more and try again", "slot", attempt)
			backoffStep += backoffStrides
			continue
		}

		computedBlockRoot, err := s.currentState.BlockRoot()
		if err != nil {
			return err
		}
		expectedBlockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, attempt)
		if err != nil {
			return err
		}
		if computedBlockRoot != expectedBlockRoot {
			log.Debug("Block root mismatch, trying again", "slot", attempt, "expected", expectedBlockRoot)
			// backoff more
			backoffStep += backoffStrides
			continue
		}
		break
	}

	s.balances32 = s.currentState.RawBalances(s.balances32[:0])
	s.stateScannedThrough = 0
	return s.currentState.InitBeaconState()
}

// rawBalances encodes the current balances into a buffer that the next call reuses.
func (s *Antiquary) rawBalances() []byte {
	s.rawBuf = s.currentState.RawBalances(s.rawBuf[:0])
	return s.rawBuf
}

func ptcWindowEpochReconstructionStart(tx kv.Tx, cfg *clparams.BeaconChainConfig, genesisSlot, targetSlot uint64, getter state_accessors.GetValFn) (uint64, bool, error) {
	if targetSlot <= genesisSlot {
		return targetSlot, false, nil
	}
	if targetSlot/cfg.SlotsPerEpoch < cfg.GloasForkEpoch {
		return targetSlot, false, nil
	}
	forkSlot := cfg.GloasForkEpoch * cfg.SlotsPerEpoch
	firstRowSlot := cfg.RoundSlotToEpoch(max(forkSlot, genesisSlot))
	row, err := getter(kv.PtcWindowEpochTable, base_encoding.Encode64ToBytes4(firstRowSlot))
	if err != nil {
		return 0, false, err
	}
	if len(row) != 0 {
		return targetSlot, false, nil
	}
	if forkSlot == 0 {
		return genesisSlot, true, nil
	}
	start, err := findNearestSlotBackwards(tx, cfg, forkSlot-1)
	if err != nil {
		return 0, false, err
	}
	return max(start, genesisSlot), true, nil
}

func shouldBackoffHistoricalStateRead(err error) bool {
	return errors.Is(err, state_accessors.ErrValidatorTableTruncated) ||
		errors.Is(err, historical_states_reader.ErrMissingGloasData) ||
		errors.Is(err, historical_states_reader.ErrMissingHistoryVectorData) ||
		errors.Is(err, historical_states_reader.ErrRandaoMixUnavailable) ||
		errors.Is(err, base_encoding.ErrCorruptQueueDiff) ||
		errors.Is(err, state_accessors.ErrHistoryRebuildRequired)
}

func computeSlotToBeRequested(tx kv.Tx, cfg *clparams.BeaconChainConfig, genesisSlot uint64, targetSlot uint64, backoffStep uint64) (uint64, error) {
	// We want to backoff by some slots until we get a correct state from DB.
	// we start from 2 * clparams.SlotsPerDump.
	if targetSlot > clparams.SlotsPerDump*backoffStep {
		return findNearestSlotBackwards(tx, cfg, targetSlot-clparams.SlotsPerDump*backoffStep)
	}
	return genesisSlot, nil
}
