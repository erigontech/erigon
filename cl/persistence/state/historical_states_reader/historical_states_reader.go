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

package historical_states_reader

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
)

type HistoricalStatesReader struct {
	cfg            *clparams.BeaconChainConfig
	validatorTable *state_accessors.StaticValidatorTable // We can save 80% of the I/O by caching the validator table
	blockReader    freezeblocks.BeaconSnapshotReader
	stateSn        *snapshotsync.CaplinStateSnapshots
	genesisState   *state.CachingBeaconState
	syncedData     synced_data.SyncedData

	shuffledIndiciesCache *lru.CacheWithTTL[uint64, []uint64]
}

func NewHistoricalStatesReader(
	cfg *clparams.BeaconChainConfig,
	blockReader freezeblocks.BeaconSnapshotReader,
	validatorTable *state_accessors.StaticValidatorTable,
	genesisState *state.CachingBeaconState, stateSn *snapshotsync.CaplinStateSnapshots,
	syncedData synced_data.SyncedData,
) *HistoricalStatesReader {
	shuffledIndiciesCache := lru.NewWithTTL[uint64, []uint64]("shuffledIndiciesCacheReader", 64, 2*time.Minute)

	return &HistoricalStatesReader{
		cfg:                   cfg,
		blockReader:           blockReader,
		genesisState:          genesisState,
		validatorTable:        validatorTable,
		stateSn:               stateSn,
		shuffledIndiciesCache: shuffledIndiciesCache,
		syncedData:            syncedData,
	}
}

func (r *HistoricalStatesReader) StateHistoryEnabled() bool {
	return r.validatorTable.ReplayEnabled()
}

func (r *HistoricalStatesReader) ReadHistoricalState(ctx context.Context, tx kv.Tx, slot uint64) (*state.CachingBeaconState, error) {
	var snapshotView *snapshotsync.CaplinStateView
	if r.stateSn != nil {
		snapshotView = r.stateSn.View()
		defer snapshotView.Close()
	}

	kvGetter := state_accessors.GetValFnTxAndSnapshot(tx, snapshotView)

	ret := state.New(r.cfg)
	latestProcessedState, err := state_accessors.GetStateProcessingProgress(tx)
	if err != nil {
		return nil, err
	}

	var blocksAvailableInSnapshots uint64
	if r.stateSn != nil {
		blocksAvailableInSnapshots = r.stateSn.BlocksAvailable()
	}
	latestProcessedState = max(latestProcessedState, blocksAvailableInSnapshots)

	// If this happens, we need to update our static tables
	if slot > latestProcessedState || slot > r.validatorTable.Slot() {
		log.Warn("slot is ahead of the latest processed state", "slot", slot, "latestProcessedState", latestProcessedState, "validatorTableSlot", r.validatorTable.Slot())
		return nil, nil
	}

	if slot == r.genesisState.Slot() {
		return r.genesisState.Copy()
	}
	// Read the current block (we need the block header) + other stuff
	blockHeader, payloadHeader, err := r.readBlockHeaders(ctx, tx, slot)
	if err != nil {
		return nil, err
	}
	if blockHeader == nil {
		log.Warn("block not found", "slot", slot)
		return nil, nil
	}
	blockHeader.Root = common.Hash{}
	// Read the epoch and per-slot data.
	slotData, err := state_accessors.ReadSlotData(kvGetter, slot)
	if err != nil {
		return nil, err
	}
	if slotData == nil {
		log.Warn("slot data not found", "slot", slot)
		return nil, nil
	}
	roundedSlot := r.cfg.RoundSlotToEpoch(slot)

	epochData, err := state_accessors.ReadEpochData(kvGetter, roundedSlot, r.cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to read epoch data: %w", err)
	}
	if epochData == nil {
		log.Warn("epoch data not found", "slot", slot, "roundedSlot", roundedSlot)
		return nil, nil
	}

	// Versioning
	if minVersion := r.cfg.GetCurrentStateVersion(slot / r.cfg.SlotsPerEpoch); slotData.Version < minVersion {
		return nil, fmt.Errorf("%w: slot %d has slot data of version %s, want %s", state_accessors.ErrHistoryRebuildRequired, slot, slotData.Version, minVersion)
	}
	ret.SetVersion(slotData.Version)
	ret.SetGenesisTime(r.genesisState.GenesisTime())
	ret.SetGenesisValidatorsRoot(r.genesisState.GenesisValidatorsRoot())
	if err := ret.SetSlot(slot); err != nil {
		return nil, fmt.Errorf("failed to set slot: %w", err)
	}
	ret.SetFork(slotData.Fork)
	// History
	stateRoots, blockRoots := solid.NewHashVector(int(r.cfg.SlotsPerHistoricalRoot)), solid.NewHashVector(int(r.cfg.SlotsPerHistoricalRoot))
	ret.SetLatestBlockHeader(blockHeader)

	if err := r.readHistoryHashVector(tx, kvGetter, r.genesisState.BlockRoots(), slot, r.cfg.SlotsPerHistoricalRoot, kv.BlockRoot, blockRoots); err != nil {
		return nil, fmt.Errorf("failed to read block roots: %w", err)
	}
	ret.SetBlockRoots(blockRoots)

	if err := r.readHistoryHashVector(tx, kvGetter, r.genesisState.StateRoots(), slot, r.cfg.SlotsPerHistoricalRoot, kv.StateRoot, stateRoots); err != nil {
		return nil, fmt.Errorf("failed to read state roots: %w", err)
	}
	ret.SetStateRoots(stateRoots)

	historicalRoots := solid.NewHashList(int(r.cfg.HistoricalRootsLimit))
	for i := 0; i < int(epochData.HistoricalRootsLength); i++ {
		historicalRoot, err := r.syncedData.HistoricalRootElementAtIndex(i)
		if err != nil {
			return nil, fmt.Errorf("failed to read historical root at index %d: %w", i, err)
		}
		historicalRoots.Append(historicalRoot)
	}

	ret.SetHistoricalRoots(historicalRoots)

	// Eth1
	eth1DataVotes := solid.NewStaticListSSZ[*cltypes.Eth1Data](int(r.cfg.Eth1DataVotesLength()), 72)
	if err := r.readEth1DataVotes(kvGetter, slotData.Eth1DataLength, slot, eth1DataVotes); err != nil {
		return nil, fmt.Errorf("failed to read eth1 data votes: %w", err)
	}
	ret.SetEth1DataVotes(eth1DataVotes)
	ret.SetEth1Data(slotData.Eth1Data)
	ret.SetEth1DepositIndex(slotData.Eth1DepositIndex)
	// Registry (Validators + Balances)
	balancesBytes, err := r.reconstructBalances(tx, kvGetter, slotData.ValidatorLength, slot, kv.ValidatorBalance, kv.BalancesDump)
	if err != nil {
		return nil, fmt.Errorf("failed to read validator balances: %w", err)
	}
	balances := solid.NewUint64ListSSZ(int(r.cfg.ValidatorRegistryLimit))
	ret.SetBalances(balances)
	if err := balances.DecodeSSZ(balancesBytes, 0); err != nil {
		return nil, fmt.Errorf("failed to decode validator balances: %w", err)
	}

	validatorSet, err := r.ReadValidatorsForHistoricalState(tx, kvGetter, slot)
	if err != nil {
		return nil, fmt.Errorf("failed to read validators: %w", err)
	}
	ret.SetValidators(validatorSet)
	// Randomness
	randaoMixes := solid.NewHashVector(int(r.cfg.EpochsPerHistoricalVector))
	if err := r.readRandaoMixes(kvGetter, slot, randaoMixes); err != nil {
		return nil, fmt.Errorf("failed to read randao mixes: %w", err)
	}
	ret.SetRandaoMixes(randaoMixes)
	slashingsVector := solid.NewUint64VectorSSZ(int(r.cfg.EpochsPerSlashingsVector))
	// Slashings
	err = r.ReconstructUint64ListDump(tx, kvGetter, slot, kv.ValidatorSlashings, int(r.cfg.EpochsPerSlashingsVector), slashingsVector)
	if err != nil {
		return nil, fmt.Errorf("failed to read slashings: %w", err)
	}
	ret.SetSlashings(slashingsVector)

	// Finality
	currentCheckpoint, previousCheckpoint, finalizedCheckpoint, ok, err := state_accessors.ReadCheckpoints(kvGetter, roundedSlot, r.cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to read checkpoints: %w", err)
	}
	if !ok {
		currentCheckpoint = r.genesisState.CurrentJustifiedCheckpoint()
		previousCheckpoint = r.genesisState.PreviousJustifiedCheckpoint()
		finalizedCheckpoint = r.genesisState.FinalizedCheckpoint()
	}

	ret.SetJustificationBits(*epochData.JustificationBits)
	ret.SetPreviousJustifiedCheckpoint(previousCheckpoint)
	ret.SetCurrentJustifiedCheckpoint(currentCheckpoint)
	ret.SetFinalizedCheckpoint(finalizedCheckpoint)
	// Participation
	if ret.Version() == clparams.Phase0Version {
		currentAtts, previousAtts, err := r.readPendingEpochs(tx, slot)
		if err != nil {
			return nil, fmt.Errorf("failed to read pending attestations: %w", err)
		}
		ret.SetCurrentEpochAttestations(currentAtts)
		ret.SetPreviousEpochAttestations(previousAtts)
	} else {
		currentIdxs, previousIdxs, err := r.ReadParticipations(tx, kvGetter, slot)
		if err != nil {
			return nil, fmt.Errorf("failed to read participations: %w", err)
		}
		if currentIdxs == nil {
			return nil, fmt.Errorf("%w for the epoch at slot %d", ErrActiveIndiciesUnavailable, slot)
		}
		if previousIdxs == nil {
			return nil, fmt.Errorf("%w for the epoch before slot %d", ErrActiveIndiciesUnavailable, slot)
		}
		ret.SetCurrentEpochParticipation(currentIdxs)
		ret.SetPreviousEpochParticipation(previousIdxs)
	}

	if ret.Version() < clparams.AltairVersion {
		return ret, nil
	}
	inactivityScores := solid.NewUint64ListSSZ(int(r.cfg.ValidatorRegistryLimit))
	ret.SetInactivityScoresRaw(inactivityScores)
	// Inactivity
	err = r.ReconstructUint64ListDump(tx, kvGetter, slot, kv.InactivityScores, int(slotData.ValidatorLength), inactivityScores)
	if err != nil {
		return nil, fmt.Errorf("failed to read inactivity scores: %w", err)
	}
	if ret.Version().HasSyncCommittee() {
		// Sync
		syncCommitteeSlot := r.cfg.RoundSlotToSyncCommitteePeriod(slot)
		currentSyncCommittee, err := state_accessors.ReadCurrentSyncCommittee(kvGetter, syncCommitteeSlot)
		if err != nil {
			return nil, fmt.Errorf("failed to read current sync committee: %w", err)
		}
		if currentSyncCommittee == nil {
			currentSyncCommittee = r.genesisState.CurrentSyncCommittee()
		}

		nextSyncCommittee, err := state_accessors.ReadNextSyncCommittee(kvGetter, syncCommitteeSlot)
		if err != nil {
			return nil, fmt.Errorf("failed to read next sync committee: %w", err)
		}
		if nextSyncCommittee == nil {
			nextSyncCommittee = r.genesisState.NextSyncCommittee()
		}
		if err := ret.SetCurrentSyncCommittee(currentSyncCommittee); err != nil {
			return nil, fmt.Errorf("failed to set current sync committee: %w", err)
		}
		if err := ret.SetNextSyncCommittee(nextSyncCommittee); err != nil {
			return nil, fmt.Errorf("failed to set next sync committee: %w", err)
		}
	}
	// Execution
	if ret.Version() < clparams.BellatrixVersion {
		return ret, nil
	}
	// [Modified in Gloas:EIP7732] In GLOAS, ExecutionPayload is nil in the beacon block body;
	// execution state is tracked via LatestExecutionPayloadBid instead.
	if ret.Version() < clparams.GloasVersion {
		ret.SetLatestExecutionPayloadHeader(payloadHeader)
	}
	if ret.Version() < clparams.CapellaVersion {
		return ret, nil
	}

	// Withdrawals
	ret.SetNextWithdrawalIndex(slotData.NextWithdrawalIndex)
	ret.SetNextWithdrawalValidatorIndex(slotData.NextWithdrawalValidatorIndex)
	// Deep history valid from Capella onwards
	historicalSummaries := solid.NewStaticListSSZ[*cltypes.HistoricalSummary](int(r.cfg.HistoricalRootsLimit), 64)

	for i := 0; i < int(epochData.HistoricalSummariesLength); i++ {
		historicalSummary, err := r.syncedData.HistoricalSummaryElementAtIndex(i)
		if err != nil {
			return nil, fmt.Errorf("failed to read historical summary at index %d: %w", i, err)
		}
		historicalSummaries.Append(historicalSummary)
	}
	ret.SetHistoricalSummaries(historicalSummaries)
	if ret.Version() < clparams.ElectraVersion {
		return ret, nil
	}
	ret.SetDepositRequestsStartIndex(slotData.DepositRequestsStartIndex)
	ret.SetDepositBalanceToConsume(slotData.DepositBalanceToConsume)
	ret.SetExitBalanceToConsume(slotData.ExitBalanceToConsume)
	ret.SetEarliestExitEpoch(slotData.EarliestExitEpoch)
	ret.SetConsolidationBalanceToConsume(slotData.ConsolidationBalanceToConsume)
	ret.SetEarlistConsolidationEpoch(slotData.EarliestConsolidationEpoch)

	var (
		pendingConsolidations = solid.NewPendingConsolidationList(r.cfg)
		pendingDeposits       = solid.NewPendingDepositList(r.cfg)
		pendingWithdrawals    = solid.NewPendingWithdrawalList(r.cfg)
	)

	if err := ReadQueueSSZ(kvGetter, slot, kv.PendingConsolidationsDump, kv.PendingConsolidations, pendingConsolidations); err != nil {
		return nil, fmt.Errorf("failed to read pending consolidations: %w", err)
	}

	if err := ReadQueueSSZ(kvGetter, slot, kv.PendingDepositsDump, kv.PendingDeposits, pendingDeposits); err != nil {
		return nil, fmt.Errorf("failed to read pending deposits: %w", err)
	}

	if err := ReadQueueSSZ(kvGetter, slot, kv.PendingPartialWithdrawalsDump, kv.PendingPartialWithdrawals, pendingWithdrawals); err != nil {
		return nil, fmt.Errorf("failed to read pending withdrawals: %w", err)
	}

	ret.SetPendingConsolidations(pendingConsolidations)
	ret.SetPendingDeposits(pendingDeposits)
	ret.SetPendingPartialWithdrawals(pendingWithdrawals)

	if ret.Version() < clparams.FuluVersion {
		return ret, nil
	}

	if epochData.ProposerLookahead == nil && state_accessors.IsPreUpgradeEpochBoundary(r.cfg, roundedSlot) {
		if err := r.initFuluProposerLookahead(ret); err != nil {
			return nil, fmt.Errorf("failed to derive proposer lookahead: %w", err)
		}
	} else {
		ret.SetProposerLookahead(epochData.ProposerLookahead)
	}

	if ret.Version() < clparams.GloasVersion {
		return ret, nil
	}
	// GLOAS (EIP-7732)
	ret.SetNextWithdrawalBuilderIndex(slotData.NextWithdrawalBuilderIndex)
	ret.SetLatestBlockHash(slotData.LatestBlockHash)

	// LatestExecutionPayloadBid: read from DB (compressed SSZ written by state antiquary).
	latestBid := new(cltypes.ExecutionPayloadBid)
	if err := readCompressedSSZ(kvGetter, slot, kv.LatestExecutionPayloadBidTable, latestBid, int(ret.Version())); err != nil {
		return nil, fmt.Errorf("failed to read latest execution payload bid: %w", err)
	}
	ret.SetLatestExecutionPayloadBid(latestBid)

	gloasForkSlot := r.cfg.GloasForkEpoch * r.cfg.SlotsPerEpoch
	builders := solid.NewStaticListSSZ[*cltypes.Builder](int(r.cfg.BuilderRegistryLimit), new(cltypes.Builder).EncodingSizeSSZ())
	if err := ReadBuildersSSZ(kvGetter, slot, gloasForkSlot, r.cfg.BuilderRegistryLimit, builders); err != nil {
		return nil, fmt.Errorf("failed to read builders: %w", err)
	}
	ret.SetBuilders(builders)

	builderPendingWithdrawals := solid.NewStaticListSSZ[*cltypes.BuilderPendingWithdrawal](int(r.cfg.BuilderPendingWithdrawalsLimit), new(cltypes.BuilderPendingWithdrawal).EncodingSizeSSZ())
	if err := ReadRequiredQueueSSZ(kvGetter, slot, gloasForkSlot, kv.BuilderPendingWithdrawalsDump, kv.BuilderPendingWithdrawals, builderPendingWithdrawals); err != nil {
		return nil, fmt.Errorf("failed to read builder pending withdrawals: %w", err)
	}
	ret.SetBuilderPendingWithdrawals(builderPendingWithdrawals)

	payloadExpectedWithdrawals := solid.NewStaticListSSZ[*cltypes.Withdrawal](int(r.cfg.MaxWithdrawalsPerPayload), new(cltypes.Withdrawal).EncodingSizeSSZ())
	if err := ReadRequiredQueueSSZ(kvGetter, slot, gloasForkSlot, kv.PayloadExpectedWithdrawalsDump, kv.PayloadExpectedWithdrawals, payloadExpectedWithdrawals); err != nil {
		return nil, fmt.Errorf("failed to read payload expected withdrawals: %w", err)
	}
	ret.SetPayloadExpectedWithdrawals(payloadExpectedWithdrawals)

	// Per-slot compressed fields: ExecutionPayloadAvailability, BuilderPendingPayments, PtcWindow
	executionPayloadAvailability := solid.NewBitVector(int(r.cfg.SlotsPerHistoricalRoot))
	if err := readCompressedSSZ(kvGetter, slot, kv.ExecutionPayloadAvailabilityTable, executionPayloadAvailability, int(ret.Version())); err != nil {
		return nil, fmt.Errorf("failed to read execution payload availability: %w", err)
	}
	ret.SetExecutionPayloadAvailabilityRaw(executionPayloadAvailability)

	builderPendingPayments := solid.NewVectorSSZ[*cltypes.BuilderPendingPayment](int(2 * r.cfg.SlotsPerEpoch))
	if err := readCompressedSSZ(kvGetter, slot, kv.BuilderPendingPaymentsTable, builderPendingPayments, int(ret.Version())); err != nil {
		return nil, fmt.Errorf("failed to read builder pending payments: %w", err)
	}
	ret.SetBuilderPendingPayments(builderPendingPayments)

	ptcWindow := solid.NewUint64VectorOfVectors(int((2+r.cfg.MinSeedLookahead)*r.cfg.SlotsPerEpoch), int(r.cfg.PtcSize))
	ptcWindowSlot := r.cfg.RoundSlotToEpoch(slot)
	if err := readCompressedSSZ(kvGetter, ptcWindowSlot, kv.PtcWindowEpochTable, ptcWindow, int(ret.Version())); err != nil {
		return nil, fmt.Errorf("failed to read ptc window: %w", err)
	}
	ret.SetPtcWindow(ptcWindow)

	if !ret.Version().IsHezeLineage() {
		return ret, nil
	}
	pqRegistrations := solid.NewPQRegistrations(r.cfg.ValidatorRegistryLimit, r.cfg.BuilderRegistryLimit)
	if err := ReadPQRegistrations(kvGetter, slot, pqRegistrations); err != nil {
		return nil, fmt.Errorf("failed to read PQ registrations: %w", err)
	}
	ret.SetValidatorPQRegistrations(pqRegistrations.Validators)
	ret.SetBuilderPQRegistrations(pqRegistrations.Builders)

	return ret, nil
}

func (r *HistoricalStatesReader) readBlockHeaders(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.BeaconBlockHeader, *cltypes.Eth1Header, error) {
	if r.cfg.GetCurrentStateVersion(slot/r.cfg.SlotsPerEpoch) >= clparams.GloasVersion {
		block, err := r.blockReader.ReadBeaconBlockBodyBySlot(ctx, tx, slot)
		if err != nil || block == nil {
			return nil, nil, err
		}
		return block.SignedBeaconBlockHeader().Header, nil, nil
	}
	block, err := r.blockReader.ReadBlindedBlockBySlot(ctx, tx, slot)
	if err != nil || block == nil {
		return nil, nil, err
	}
	payloadHeader := block.Block.Body.ExecutionPayload.Copy()
	if err := block.Block.Body.ExecutionPayload.SetPreMergeTransactionsRoot(); err != nil {
		return nil, nil, err
	}
	return block.SignedBeaconBlockHeader().Header, payloadHeader, nil
}

// initFuluProposerLookahead recomputes the lookahead UpgradeToFulu set for a state of the first
// Fulu epoch. Its inputs do not change within the epoch, and it follows the Fulu selection rule
// even when a later fork starts in the same epoch.
func (r *HistoricalStatesReader) initFuluProposerLookahead(s *state.CachingBeaconState) error {
	version := s.Version()
	s.SetVersion(clparams.FuluVersion)
	defer s.SetVersion(version)
	return s.InitProposerLookahead(r.cfg.FuluForkEpoch)
}

// ReadPQRegistrations loads the PQ registration lists at the slot: the last full row at or before the slot, searching
// back to its dump slot, with the diff rows after it applied in slot order. Each row must be the row that its
// successor names as its previous row. At a slot without a block the lists are the ones after the last block before
// it, without the epoch processing of the slots in between.
func ReadPQRegistrations(kvGetter state_accessors.GetValFn, slot uint64, out *solid.PQRegistrations) error {
	dumpSlot := slot - slot%clparams.SlotsPerDump
	var diffs []base_encoding.PQRegistrationsDiff
	var successorSlot, expectedSlot, lastRowSlot uint64
	// A missing word can be a lost row. The row after it shows if it is one, because it names its previous row.
	var missingWord error
	for currSlot := slot; ; currSlot-- {
		row, err := kvGetter(kv.PQRegistrations, base_encoding.Encode64ToBytes4(currSlot))
		if errors.Is(err, snapshotsync.ErrMissingWord) {
			if len(diffs) == 0 {
				missingWord = err
			} else if currSlot == expectedSlot {
				return err
			}
		} else if err != nil {
			return err
		}
		if len(row) != 0 {
			kind, previousSlot, _, err := base_encoding.ParsePQRegistrationsRow(row)
			if err != nil {
				return fmt.Errorf("%w: table %s slot %d: %w", state_accessors.ErrHistoryRebuildRequired, kv.PQRegistrations, currSlot, err)
			}
			if len(diffs) > 0 && currSlot != expectedSlot {
				return fmt.Errorf("%w: PQ registrations row at slot %d names slot %d as its previous row, found slot %d", state_accessors.ErrHistoryRebuildRequired, successorSlot, expectedSlot, currSlot)
			}
			if len(diffs) == 0 {
				lastRowSlot = currSlot
			}
			if kind == base_encoding.PQRegistrationsRowDiff {
				diffs = append(diffs, base_encoding.PQRegistrationsDiff{Slot: currSlot, Payload: row})
				successorSlot, expectedSlot = currSlot, previousSlot
			} else {
				sszEnc, err := base_encoding.DecompressPQRegistrationsRow(row)
				if err != nil {
					return fmt.Errorf("%w: full PQ registrations row at slot %d: %w", state_accessors.ErrHistoryRebuildRequired, currSlot, err)
				}
				slices.Reverse(diffs)
				if err := base_encoding.ApplyPQRegistrationsRows(sszEnc, diffs, out); err != nil {
					return fmt.Errorf("PQ registrations from the full row at slot %d: %w", currSlot, err)
				}
				return CheckNextPQRegistrationsRowLink(kvGetter, slot, lastRowSlot, missingWord)
			}
		}
		if currSlot == dumpSlot {
			break
		}
	}
	if missingWord != nil {
		return missingWord
	}
	return fmt.Errorf("%w: missing full row from table %s at slot %d", state_accessors.ErrHistoryRebuildRequired, kv.PQRegistrations, dumpSlot)
}

// CheckNextPQRegistrationsRowLink finds the first row after the slot, up to the next dump slot. A row that names a
// row at or before the slot other than lastRowSlot shows that the row at the slot, or after it, is lost. missingWord is
// the error of a missing word between lastRowSlot and the slot. It is returned unless the row names lastRowSlot.
func CheckNextPQRegistrationsRowLink(kvGetter state_accessors.GetValFn, slot, lastRowSlot uint64, missingWord error) error {
	nextDumpSlot := slot - slot%clparams.SlotsPerDump + clparams.SlotsPerDump
	for next := slot + 1; next <= nextDumpSlot; next++ {
		row, err := kvGetter(kv.PQRegistrations, base_encoding.Encode64ToBytes4(next))
		if err != nil && !errors.Is(err, snapshotsync.ErrMissingWord) {
			return err
		}
		if len(row) == 0 {
			continue
		}
		_, previousSlot, _, err := base_encoding.ParsePQRegistrationsRow(row)
		if err != nil {
			return fmt.Errorf("%w: table %s slot %d: %w", state_accessors.ErrHistoryRebuildRequired, kv.PQRegistrations, next, err)
		}
		if previousSlot == lastRowSlot {
			return nil
		}
		if previousSlot <= slot && missingWord == nil {
			return fmt.Errorf("%w: PQ registrations row at slot %d names slot %d as its previous row, the last row at or before slot %d is at slot %d", state_accessors.ErrHistoryRebuildRequired, next, previousSlot, slot, lastRowSlot)
		}
		break
	}
	return missingWord
}

func (r *HistoricalStatesReader) readHistoryHashVector(tx kv.Tx, kvGetter state_accessors.GetValFn, genesisVector solid.HashVectorSSZ, slot, size uint64, table string, out solid.HashVectorSSZ) (err error) {
	var needFromGenesis, inserted uint64
	if size > slot || slot-size <= r.genesisState.Slot() {
		needFromGenesis = size - (slot - r.genesisState.Slot())
	}

	needFromDB := size - needFromGenesis
	highestAvaiableSlot, err := r.highestSlotInSnapshotsAndDB(tx, table)
	if err != nil {
		return err
	}

	var currKeySlot uint64
	for i := slot - needFromDB; i <= highestAvaiableSlot; i++ {
		key := base_encoding.Encode64ToBytes4(i)
		v, err := kvGetter(table, key)
		if err != nil {
			return err
		}
		if len(v) != 32 {
			// An empty entry is a not-yet-reconstructed slot the antiquary can
			// re-antiquate past; a non-empty entry of the wrong length is
			// corruption and must surface as a hard error.
			if len(v) != 0 {
				return fmt.Errorf("table %s slot %d: corrupt root, %d bytes (want 32)", table, i, len(v))
			}
			return fmt.Errorf("%w: table %s slot %d", ErrMissingHistoryVectorData, table, i)
		}
		currKeySlot = i
		out.Set(int(currKeySlot%size), common.BytesToHash(v))
		inserted++
		if inserted == needFromDB {
			break
		}
	}

	// A short window means the tail slots are absent from both DB and snapshots;
	// leaving those vector entries zero would fabricate roots, so surface it.
	if inserted < needFromDB {
		return fmt.Errorf("%w: table %s slot %d", ErrMissingHistoryVectorData, table, slot-needFromDB+inserted)
	}

	for i := 0; i < int(needFromGenesis); i++ {
		currKeySlot++
		out.Set(int(currKeySlot%size), genesisVector.Get(int(currKeySlot%size)))
	}
	return nil
}

func (r *HistoricalStatesReader) readEth1DataVotes(kvGetter state_accessors.GetValFn, eth1DataVotesLength, slot uint64, out *solid.ListSSZ[*cltypes.Eth1Data]) error {
	initialSlot := r.cfg.RoundSlotToVotePeriod(slot)
	if initialSlot <= r.genesisState.Slot() {
		// We need to prepend the genesis votes
		for i := 0; i < r.genesisState.Eth1DataVotes().Len(); i++ {
			out.Append(r.genesisState.Eth1DataVotes().Get(i))
		}
	}

	endSlot := r.cfg.RoundSlotToVotePeriod(slot + r.cfg.SlotsPerEpoch*r.cfg.EpochsPerEth1VotingPeriod)

	for i := initialSlot; i < endSlot; i++ {
		if out.Len() >= int(eth1DataVotesLength) {
			break
		}
		key := base_encoding.Encode64ToBytes4(i)
		v, err := kvGetter(kv.Eth1DataVotes, key)
		if err != nil {
			return err
		}
		if len(v) == 0 {
			continue
		}
		eth1Data := &cltypes.Eth1Data{}
		if err := eth1Data.DecodeSSZ(v, 0); err != nil {
			return err
		}
		out.Append(eth1Data)
	}

	return nil
}

func (r *HistoricalStatesReader) highestSlotInSnapshotsAndDB(tx kv.Tx, tbl string) (uint64, error) {
	cursor, err := tx.Cursor(tbl)
	if err != nil {
		return 0, err
	}
	defer cursor.Close()
	k, _, err := cursor.Last()
	if err != nil {
		return 0, err
	}
	if k == nil {
		if r.stateSn != nil {
			return r.stateSn.BlocksAvailable(), nil
		}
		return 0, nil
	}
	avaiableInDB := base_encoding.Decode64FromBytes4(k)
	var availableInSnapshots uint64
	if r.stateSn != nil {
		availableInSnapshots = r.stateSn.BlocksAvailable()
	}
	return max(avaiableInDB, availableInSnapshots), nil
}

func (r *HistoricalStatesReader) readRandaoMixes(kvGetter state_accessors.GetValFn, slot uint64, out solid.HashVectorSSZ) error {
	for i := range r.cfg.EpochsPerHistoricalVector {
		mix, err := r.ReadRandaoMixBySlotAndIndex(kvGetter, slot, i)
		if err != nil {
			return err
		}
		out.Set(int(i), mix)
	}
	return nil
}

// readUint64ListDump reads the dump a list reconstruction starts from and
// reports whether the diffs on top of it run forward or backward.
func (r *HistoricalStatesReader) readUint64ListDump(tx kv.Tx, kvGetter state_accessors.GetValFn, validatorSetLength, slot uint64, dumpBucket string) (currentList []byte, forward bool, freshDumpSlot uint64, err error) {
	currentStageProgress, err := state_accessors.GetStateProcessingProgress(tx)
	if err != nil {
		return nil, false, 0, err
	}
	remainder := slot % clparams.SlotsPerDump
	freshDumpSlot = slot - remainder
	forward = remainder <= clparams.SlotsPerDump/2 || currentStageProgress <= freshDumpSlot+clparams.SlotsPerDump
	dumpSlot := freshDumpSlot
	if !forward {
		dumpSlot += clparams.SlotsPerDump
	}
	compressed, err := kvGetter(dumpBucket, base_encoding.Encode64ToBytes4(dumpSlot))
	if err != nil {
		return nil, false, 0, err
	}
	if len(compressed) == 0 {
		return nil, false, 0, fmt.Errorf("%w for slot %d", ErrDumpNotFound, freshDumpSlot)
	}
	dumpLength, err := r.validatorLengthAtDump(tx, kvGetter, dumpSlot)
	if err != nil {
		return nil, false, 0, err
	}
	if forward && dumpLength > validatorSetLength || !forward && dumpLength < validatorSetLength {
		return nil, false, 0, fmt.Errorf("%w: %s at slot %d has %d validators, slot %d has %d", state_accessors.ErrHistoryRebuildRequired, dumpBucket, dumpSlot, dumpLength, slot, validatorSetLength)
	}
	zstdReader, err := base_encoding.GetZstdReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, false, 0, err
	}
	defer base_encoding.PutZstdReader(zstdReader)
	currentList = make([]byte, dumpLength*8, max(dumpLength, validatorSetLength)*8)
	if _, err := io.ReadFull(zstdReader, currentList); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			return nil, false, 0, fmt.Errorf("%w: %s at slot %d: %w", state_accessors.ErrHistoryRebuildRequired, dumpBucket, dumpSlot, err)
		}
		return nil, false, 0, err
	}
	var extra [1]byte
	if _, err := io.ReadFull(zstdReader, extra[:]); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, false, 0, err
		}
		return nil, false, 0, fmt.Errorf("%w: %s at slot %d is longer than %d validators", state_accessors.ErrHistoryRebuildRequired, dumpBucket, dumpSlot, dumpLength)
	}
	if !forward {
		currentList = currentList[:validatorSetLength*8]
	}
	return currentList, forward, freshDumpSlot, nil
}

func (r *HistoricalStatesReader) validatorLengthAtDump(tx kv.Tx, kvGetter state_accessors.GetValFn, dumpSlot uint64) (uint64, error) {
	for slot := dumpSlot + 1; slot > r.genesisState.Slot(); slot-- {
		sd, err := blockSlotData(tx, kvGetter, slot-1)
		if err != nil {
			return 0, err
		}
		if sd != nil {
			return sd.ValidatorLength, nil
		}
	}
	return uint64(r.genesisState.ValidatorLength()), nil
}

// blockSlotData returns nil for a slot without a block. If the slot data of a block slot is lost, it returns
// ErrMissingWord when its segment does not have the word, and ErrHistoryRebuildRequired otherwise.
func blockSlotData(tx kv.Tx, kvGetter state_accessors.GetValFn, slot uint64) (*state_accessors.SlotData, error) {
	sd, err := state_accessors.ReadSlotData(kvGetter, slot)
	if err != nil || sd != nil {
		return sd, err
	}
	root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
	if err != nil {
		return nil, err
	}
	if root != (common.Hash{}) {
		return nil, fmt.Errorf("%w: slot %d has a block and no slot data", state_accessors.ErrHistoryRebuildRequired, slot)
	}
	return nil, nil
}

func replayedList(list []byte, exact bool, validatorSetLength, slot uint64) ([]byte, error) {
	want := validatorSetLength * 8
	if uint64(len(list)) < want || exact && uint64(len(list)) != want {
		return nil, fmt.Errorf("%w: replay to slot %d has %d values, want %d", state_accessors.ErrHistoryRebuildRequired, slot, len(list)/8, validatorSetLength)
	}
	return list[:want], nil
}

// requiredEffectiveBalanceDiffs returns the slots in (from, to] where snapshotsync.EffectiveBalanceDiffRequired
// holds, using the genesis state for the first block.
func (r *HistoricalStatesReader) requiredEffectiveBalanceDiffs(tx kv.Tx, kvGetter state_accessors.GetValFn, from, to uint64) (map[uint64]bool, error) {
	prevSlot, prevLength := r.genesisState.Slot(), uint64(r.genesisState.ValidatorLength())
	for s := from; s > r.genesisState.Slot(); s-- {
		sd, err := blockSlotData(tx, kvGetter, s)
		if err != nil {
			return nil, err
		}
		if sd != nil {
			prevSlot, prevLength = s, sd.ValidatorLength
			break
		}
	}
	required := map[uint64]bool{}
	for s := max(from, r.genesisState.Slot()) + 1; s <= to; s++ {
		sd, err := blockSlotData(tx, kvGetter, s)
		if err != nil {
			return nil, err
		}
		if sd == nil {
			continue
		}
		if prevSlot/r.cfg.SlotsPerEpoch != s/r.cfg.SlotsPerEpoch || prevLength != sd.ValidatorLength {
			required[s] = true
		}
		prevSlot, prevLength = s, sd.ValidatorLength
	}
	return required, nil
}

func (r *HistoricalStatesReader) reconstructEffectiveBalances(tx kv.Tx, kvGetter state_accessors.GetValFn, validatorSetLength, slot uint64) ([]byte, error) {
	currentList, forward, freshDumpSlot, err := r.readUint64ListDump(tx, kvGetter, validatorSetLength, slot, kv.EffectiveBalancesDump)
	if err != nil {
		return nil, err
	}
	from, to := freshDumpSlot, slot
	if !forward {
		from, to = slot, freshDumpSlot+clparams.SlotsPerDump
	}
	required, err := r.requiredEffectiveBalanceDiffs(tx, kvGetter, from, to)
	if err != nil {
		return nil, err
	}

	if forward {
		for currSlot := freshDumpSlot + 1; currSlot <= slot; currSlot++ {
			key := base_encoding.Encode64ToBytes4(currSlot)
			v, err := kvGetter(kv.ValidatorEffectiveBalance, key)
			if err != nil && (required[currSlot] || !errors.Is(err, snapshotsync.ErrMissingWord)) {
				return nil, err
			}
			if len(v) == 0 {
				if required[currSlot] {
					return nil, fmt.Errorf("%w: %s row missing at slot %d", state_accessors.ErrHistoryRebuildRequired, kv.ValidatorEffectiveBalance, currSlot)
				}
				continue
			}
			currentList, err = base_encoding.ApplyCompressedSerializedUint64ListDiff(currentList, currentList, v, false)
			if err != nil {
				return nil, err
			}
		}
	} else {
		for currSlot := freshDumpSlot + clparams.SlotsPerDump; currSlot > slot && currSlot > r.genesisState.Slot(); currSlot-- {
			key := base_encoding.Encode64ToBytes4(currSlot)
			v, err := kvGetter(kv.ValidatorEffectiveBalance, key)
			if err != nil && (required[currSlot] || !errors.Is(err, snapshotsync.ErrMissingWord)) {
				return nil, err
			}
			if len(v) == 0 {
				if required[currSlot] {
					return nil, fmt.Errorf("%w: %s row missing at slot %d", state_accessors.ErrHistoryRebuildRequired, kv.ValidatorEffectiveBalance, currSlot)
				}
				continue
			}
			currentList, err = base_encoding.ApplyCompressedSerializedUint64ListDiff(currentList, currentList, v, true)
			if err != nil {
				return nil, err
			}
		}
	}
	return replayedList(currentList, forward, validatorSetLength, slot)
}

func (r *HistoricalStatesReader) reconstructBalances(tx kv.Tx, kvGetter state_accessors.GetValFn, validatorSetLength, slot uint64, diffBucket, dumpBucket string) ([]byte, error) {
	currentList, forward, freshDumpSlot, err := r.readUint64ListDump(tx, kvGetter, validatorSetLength, slot, dumpBucket)
	if err != nil {
		return nil, err
	}

	roundedSlot := r.cfg.RoundSlotToEpoch(slot)

	if forward {
		for i := freshDumpSlot; i <= roundedSlot; i += r.cfg.SlotsPerEpoch {
			if i == freshDumpSlot {
				continue
			}
			diff, err := kvGetter(diffBucket, base_encoding.Encode64ToBytes4(i))
			if err != nil {
				return nil, err
			}
			if len(diff) == 0 {
				continue
			}
			currentList, err = base_encoding.ApplyCompressedSerializedUint64ListDiff(currentList, currentList, diff, false)
			if err != nil {
				return nil, err
			}
		}
	} else {
		for i := freshDumpSlot + clparams.SlotsPerDump; i > roundedSlot; i -= r.cfg.SlotsPerEpoch {
			diff, err := kvGetter(diffBucket, base_encoding.Encode64ToBytes4(i))
			if err != nil {
				return nil, err
			}
			if len(diff) == 0 {
				continue
			}
			currentList, err = base_encoding.ApplyCompressedSerializedUint64ListDiff(currentList, currentList, diff, true)
			if err != nil {
				return nil, err
			}
		}
	}

	if slot%r.cfg.SlotsPerEpoch == 0 {
		return replayedList(currentList, forward, validatorSetLength, slot)
	}

	slotDiff, err := kvGetter(diffBucket, base_encoding.Encode64ToBytes4(slot))
	if err != nil {
		return nil, err
	}
	if slotDiff == nil {
		return nil, fmt.Errorf("slot diff not found for slot %d", slot)
	}
	if !forward {
		if currentList, err = replayedList(currentList, false, validatorSetLength, slot); err != nil {
			return nil, err
		}
	}
	if currentList, err = base_encoding.ApplyCompressedSerializedUint64ListDiff(currentList, currentList, slotDiff, false); err != nil {
		return nil, err
	}
	return replayedList(currentList, true, validatorSetLength, slot)
}

// hasUint64ListRow reports whether the antiquary writes a row of the table for the block of the slot. The scores have a
// row at the same slots as the effective balances. The slashings have one at the first block of an epoch and at a block
// that slashes a validator, which always gives the proposer a reward.
func (r *HistoricalStatesReader) hasUint64ListRow(tx kv.Tx, kvGetter state_accessors.GetValFn, slot uint64, bkt string) (bool, error) {
	if bkt == kv.InactivityScores {
		required, err := r.requiredEffectiveBalanceDiffs(tx, kvGetter, slot-1, slot)
		return required[slot], err
	}
	sd, err := blockSlotData(tx, kvGetter, slot)
	if err != nil || sd == nil {
		return false, err
	}
	if sd.ProposerSlashings != 0 || sd.AttesterSlashings != 0 {
		return true, nil
	}
	for s := slot; s > r.cfg.RoundSlotToEpoch(slot); s-- {
		previous, err := blockSlotData(tx, kvGetter, s-1)
		if err != nil || previous != nil {
			return false, err
		}
	}
	return true, nil
}

func (r *HistoricalStatesReader) ReconstructUint64ListDump(tx kv.Tx, kvGetter state_accessors.GetValFn, slot uint64, bkt string, size int, out solid.Uint64ListSSZ) error {
	var (
		v   []byte
		err error
	)
	// The antiquary writes the genesis row first, so no row exists below it. The slashings row is
	// always written; the inactivity row only when the genesis state is Altair or later.
	lowestSlot := r.genesisState.Slot()
	genesisRowWritten := bkt == kv.InactivityScores && r.genesisState.Version() >= clparams.AltairVersion
	if bkt == kv.ValidatorSlashings {
		lowestSlot -= lowestSlot % clparams.SlotsPerDump
		genesisRowWritten = true
	}
	if genesisRowWritten {
		genesisRow, err := kvGetter(bkt, base_encoding.Encode64ToBytes4(lowestSlot))
		if err != nil {
			return err
		}
		if len(genesisRow) == 0 {
			return fmt.Errorf("%w: no %s row at slot %d", state_accessors.ErrHistoryRebuildRequired, bkt, lowestSlot)
		}
	}
	// Try seeking <= to slot
	for i := slot + 1; len(v) == 0 && i > lowestSlot; i-- {
		v, err = kvGetter(bkt, base_encoding.Encode64ToBytes4(i-1))
		if i-1 > lowestSlot && errors.Is(err, snapshotsync.ErrMissingWord) {
			hasRow, rowErr := r.hasUint64ListRow(tx, kvGetter, i-1, bkt)
			if rowErr != nil {
				return rowErr
			}
			if !hasRow {
				continue
			}
		}
		if err != nil {
			return err
		}
	}
	if len(v) == 0 {
		return fmt.Errorf("%w: no %s row at or below slot %d", state_accessors.ErrHistoryRebuildRequired, bkt, slot)
	}

	var b bytes.Buffer
	if _, err := b.Write(v); err != nil {
		return err
	}
	// Read the diff file
	zstdReader, err := base_encoding.GetZstdReader(&b)
	if err != nil {
		return err
	}
	currentList := make([]byte, size*8)
	_, err = io.ReadFull(zstdReader, currentList)
	base_encoding.PutZstdReader(zstdReader)
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("failed to read dump: %w, len: %d", err, len(v))
	}

	return out.DecodeSSZ(currentList, 0)
}

func (r *HistoricalStatesReader) ValidatorTableCovers(slot uint64) bool {
	return slot <= r.validatorTable.Slot()
}

func (r *HistoricalStatesReader) ReadValidatorsForHistoricalState(tx kv.Tx, kvGetter state_accessors.GetValFn, slot uint64) (*solid.ValidatorSet, error) {
	// Read the minimal beacon state which have the small fields.
	sd, err := state_accessors.ReadSlotData(kvGetter, slot)
	if err != nil {
		return nil, err
	}
	// State not found
	if sd == nil {
		return nil, nil
	}
	validatorSetLength := sd.ValidatorLength

	// Read the static validator field which are hot in memory (this is > 70% of the whole beacon state)
	out, err := r.validatorTable.CopyValidatorsAtSlot(slot, validatorSetLength, int(r.cfg.ValidatorRegistryLimit), sd.Version >= clparams.GloasVersion)
	if err != nil {
		return nil, err
	}
	// Read the balances

	bytesEffectiveBalances, err := r.reconstructEffectiveBalances(tx, kvGetter, validatorSetLength, slot)
	if err != nil {
		return nil, err
	}
	for i := 0; i < int(validatorSetLength); i++ {
		out.SetEffectiveBalanceForValidatorAtIndex(i, binary.LittleEndian.Uint64(bytesEffectiveBalances[i*8:]))
	}
	return out, nil
}

func (r *HistoricalStatesReader) readPendingEpochs(tx kv.Tx, slot uint64) (*solid.ListSSZ[*solid.PendingAttestation], *solid.ListSSZ[*solid.PendingAttestation], error) {
	if slot == r.cfg.GenesisSlot {
		return r.genesisState.CurrentEpochAttestations(), r.genesisState.PreviousEpochAttestations(), nil
	}
	epoch, prevEpoch := r.computeRelevantEpochs(slot)
	previousEpochAttestations := solid.NewDynamicListSSZ[*solid.PendingAttestation](int(r.cfg.PreviousEpochAttestationsLength()))
	currentEpochAttestations := solid.NewDynamicListSSZ[*solid.PendingAttestation](int(r.cfg.CurrentEpochAttestationsLength()))
	beginSlot := prevEpoch * r.cfg.SlotsPerEpoch

	for i := beginSlot; i <= slot; i++ {
		// Read the block
		block, err := r.blockReader.ReadBeaconBlockBodyBySlot(context.Background(), tx, i)
		if err != nil {
			return nil, nil, err
		}
		if block == nil {
			continue
		}
		currentEpoch := i / r.cfg.SlotsPerEpoch
		isPreviousPendingAttestations := currentEpoch == prevEpoch

		// Read the participation flags
		block.Block.Body.Attestations.Range(func(index int, attestation *solid.Attestation, length int) bool {
			data := attestation.Data
			isCurrentEpoch := data.Target.Epoch == currentEpoch
			// skip if it is too far behind
			if !isCurrentEpoch && isPreviousPendingAttestations {
				return true
			}

			pendingAttestation := &solid.PendingAttestation{
				AggregationBits: attestation.AggregationBits,
				Data:            data,
				InclusionDelay:  i - data.Slot,
				ProposerIndex:   block.Block.ProposerIndex,
			}

			if data.Target.Epoch == epoch {
				currentEpochAttestations.Append(pendingAttestation)
			} else {
				previousEpochAttestations.Append(pendingAttestation)
			}
			return true
		})
	}
	return currentEpochAttestations, previousEpochAttestations, nil
}

func (r *HistoricalStatesReader) ReadPreviousMatchingAttesters(tx kv.Tx, kvGetter state_accessors.GetValFn, slot uint64, validatorLength int) (*solid.ParticipationBitList, []uint64, error) {
	_, previousAttestations, err := r.readPendingEpochs(tx, slot)
	if err != nil {
		return nil, nil, err
	}
	_, prevEpoch := r.computeRelevantEpochs(slot)
	activeIndicies, err := state_accessors.ReadActiveIndicies(kvGetter, prevEpoch*r.cfg.SlotsPerEpoch)
	if err != nil {
		return nil, nil, err
	}
	targetRoot, err := r.readHistoricalBlockRoot(kvGetter, slot, (prevEpoch*r.cfg.SlotsPerEpoch)%r.cfg.SlotsPerHistoricalRoot)
	if err != nil {
		return nil, nil, err
	}
	mixPosition := (prevEpoch + r.cfg.EpochsPerHistoricalVector - r.cfg.MinSeedLookahead - 1) % r.cfg.EpochsPerHistoricalVector
	mix, err := r.ReadRandaoMixBySlotAndIndex(kvGetter, prevEpoch*r.cfg.SlotsPerEpoch, mixPosition)
	if err != nil {
		return nil, nil, err
	}

	matching := solid.NewParticipationBitList(validatorLength, int(r.cfg.ValidatorRegistryLimit))
	minInclusionDelays := make([]uint64, validatorLength)
	headRoots := make([]common.Hash, r.cfg.SlotsPerEpoch)
	if err := solid.RangeErr[*solid.PendingAttestation](previousAttestations, func(_ int, pa *solid.PendingAttestation, _ int) error {
		headRoot := &headRoots[pa.Data.Slot%r.cfg.SlotsPerEpoch]
		if *headRoot == (common.Hash{}) {
			var err error
			if *headRoot, err = r.readHistoricalBlockRoot(kvGetter, slot, pa.Data.Slot%r.cfg.SlotsPerHistoricalRoot); err != nil {
				return err
			}
		}
		attesters, err := r.attestingIndicies(&solid.Attestation{AggregationBits: pa.AggregationBits, Data: pa.Data}, true, mix, activeIndicies)
		if err != nil {
			return err
		}
		flags := cltypes.ParticipationFlags(0).Add(int(r.cfg.TimelySourceFlagIndex))
		if pa.Data.Target.Root == targetRoot {
			flags = flags.Add(int(r.cfg.TimelyTargetFlagIndex))
			if pa.Data.BeaconBlockRoot == *headRoot {
				flags = flags.Add(int(r.cfg.TimelyHeadFlagIndex))
			}
		}
		for _, idx := range attesters {
			matching.Set(int(idx), matching.Get(int(idx))|byte(flags))
			if minInclusionDelays[idx] == 0 || pa.InclusionDelay < minInclusionDelays[idx] {
				minInclusionDelays[idx] = pa.InclusionDelay
			}
		}
		return nil
	}); err != nil {
		return nil, nil, err
	}
	return matching, minInclusionDelays, nil
}

// ReadParticipations shuffles active indicies and returns the participation flags of the epoch of the slot and of the
// epoch before it.
func (r *HistoricalStatesReader) ReadParticipations(tx kv.Tx, kvGetter state_accessors.GetValFn, slot uint64) (*solid.ParticipationBitList, *solid.ParticipationBitList, error) {
	return r.readParticipations(tx, kvGetter, slot, true, true)
}

// ReadCurrentParticipation is ReadParticipations for only the epoch of the slot. It does not read the blocks or the
// active indicies of the epoch before it.
func (r *HistoricalStatesReader) ReadCurrentParticipation(tx kv.Tx, kvGetter state_accessors.GetValFn, slot uint64) (*solid.ParticipationBitList, error) {
	current, _, err := r.readParticipations(tx, kvGetter, slot, true, false)
	return current, err
}

// ReadPreviousParticipation is ReadParticipations for only the epoch before the epoch of the slot. It does not read the
// active indicies of the epoch of the slot.
func (r *HistoricalStatesReader) ReadPreviousParticipation(tx kv.Tx, kvGetter state_accessors.GetValFn, slot uint64) (*solid.ParticipationBitList, error) {
	_, previous, err := r.readParticipations(tx, kvGetter, slot, false, true)
	return previous, err
}

func (r *HistoricalStatesReader) readParticipations(tx kv.Tx, kvGetter state_accessors.GetValFn, slot uint64, needCurrent, needPrevious bool) (*solid.ParticipationBitList, *solid.ParticipationBitList, error) {
	epoch, prevEpoch := r.computeRelevantEpochs(slot)
	beginSlot := prevEpoch * r.cfg.SlotsPerEpoch
	if !needPrevious { // a block cannot have attestations for a later epoch
		beginSlot = epoch * r.cfg.SlotsPerEpoch
	}

	// A missing word is an error only if an attestation needs the indicies.
	readActiveIndicies := func(epoch uint64, needed bool) (indicies []uint64, missingWord, err error) {
		if !needed {
			return nil, nil, nil
		}
		indicies, err = state_accessors.ReadActiveIndicies(kvGetter, epoch*r.cfg.SlotsPerEpoch)
		if errors.Is(err, snapshotsync.ErrMissingWord) {
			return nil, err, nil
		}
		return indicies, nil, err
	}
	currentActiveIndicies, currentMissingWord, err := readActiveIndicies(epoch, needCurrent)
	if err != nil {
		return nil, nil, err
	}
	previousActiveIndicies, previousMissingWord := currentActiveIndicies, currentMissingWord
	if epoch > 0 {
		previousActiveIndicies, previousMissingWord, err = readActiveIndicies(epoch-1, needPrevious)
		if err != nil {
			return nil, nil, err
		}
	}

	// Read the minimal beacon state which have the small fields.
	sd, err := state_accessors.ReadSlotData(kvGetter, slot)
	if err != nil {
		return nil, nil, err
	}
	// State not found
	if sd == nil {
		return nil, nil, nil
	}
	validatorLength := sd.ValidatorLength

	currentIdxs := solid.NewParticipationBitList(int(validatorLength), int(r.cfg.ValidatorRegistryLimit))
	previousIdxs := solid.NewParticipationBitList(int(validatorLength), int(r.cfg.ValidatorRegistryLimit))

	// Read the previous idxs
	for i := beginSlot; i <= slot; i++ {
		// Read the block
		block, err := r.blockReader.ReadBeaconBlockBodyBySlot(context.Background(), tx, i)
		if err != nil {
			return nil, nil, err
		}
		if block == nil {
			continue
		}
		var parentPayloadAvailable bool
		if block.Version() >= clparams.GloasVersion && block.Block.Body.Attestations.Len() > 0 {
			parentSlot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, block.Block.ParentRoot)
			if err != nil {
				return nil, nil, err
			}
			if parentSlot == nil {
				genesisSlot := r.genesisState.Slot()
				genesisRoot, err := kvGetter(kv.BlockRoot, base_encoding.Encode64ToBytes4(genesisSlot))
				if err != nil {
					return nil, nil, err
				}
				if len(genesisRoot) != 32 || block.Block.ParentRoot != common.BytesToHash(genesisRoot) {
					return nil, nil, fmt.Errorf("parent block root %x not found", block.Block.ParentRoot)
				}
				genesisParentSlot := r.genesisState.LatestBlockHeader().Slot
				parentSlot = &genesisParentSlot
			}

			availability := solid.NewBitVector(int(r.cfg.SlotsPerHistoricalRoot))
			if err := readCompressedSSZ(kvGetter, i, kv.ExecutionPayloadAvailabilityTable, availability, int(block.Version())); err != nil {
				return nil, nil, err
			}
			parentPayloadAvailable = availability.GetBitAt(int(*parentSlot % r.cfg.SlotsPerHistoricalRoot))
		}
		currentEpoch := i / r.cfg.SlotsPerEpoch

		// Read the participation flags
		for index := 0; index < block.Block.Body.Attestations.Len(); index++ {
			attestation := block.Block.Body.Attestations.Get(index)
			data := attestation.Data
			isCurrentEpoch := data.Target.Epoch == currentEpoch
			var activeIndicies []uint64
			// This looks horrible
			if isCurrentEpoch {
				if currentEpoch == prevEpoch {
					activeIndicies = previousActiveIndicies
				} else {
					activeIndicies = currentActiveIndicies
				}
			} else {
				if currentEpoch == prevEpoch {
					continue
				}
				activeIndicies = previousActiveIndicies
			}

			if len(activeIndicies) == 0 {
				missingWord := previousMissingWord
				if data.Target.Epoch == epoch {
					missingWord = currentMissingWord
					currentIdxs = nil
				} else {
					previousIdxs = nil
				}
				if missingWord != nil {
					return nil, nil, missingWord
				}
				continue
			}

			attestationEpoch := data.Slot / r.cfg.SlotsPerEpoch

			mixPosition := (attestationEpoch + r.cfg.EpochsPerHistoricalVector - r.cfg.MinSeedLookahead - 1) % r.cfg.EpochsPerHistoricalVector
			mix, err := r.ReadRandaoMixBySlotAndIndex(kvGetter, data.Slot, mixPosition)
			if err != nil {
				return nil, nil, err
			}

			attestingIndicies, err := r.attestingIndicies(attestation, true, mix, activeIndicies)
			if err != nil {
				return nil, nil, err
			}
			participationFlagsIndicies, err := r.getAttestationParticipationFlagIndicies(kvGetter, block.Version(), i, *data, i-data.Slot, parentPayloadAvailable, true)
			if err != nil {
				return nil, nil, err
			}
			participation := previousIdxs
			if data.Target.Epoch == epoch {
				participation = currentIdxs
			}
			// apply the flags
			for _, idx := range attestingIndicies {
				for _, flagIndex := range participationFlagsIndicies {
					flagParticipation := cltypes.ParticipationFlags(participation.Get(int(idx)))
					if flagParticipation.HasFlag(int(flagIndex)) {
						continue
					}
					participation.Set(int(idx), byte(flagParticipation.Add(int(flagIndex))))
				}
			}
		}
	}
	return currentIdxs, previousIdxs, nil
}

func (r *HistoricalStatesReader) computeRelevantEpochs(slot uint64) (uint64, uint64) {
	epoch := slot / r.cfg.SlotsPerEpoch
	if epoch == r.cfg.GenesisEpoch {
		return epoch, epoch
	}
	return epoch, epoch - 1
}

func (r *HistoricalStatesReader) ReadValidatorsBalances(tx kv.Tx, kvGetter state_accessors.GetValFn, slot uint64) (solid.Uint64ListSSZ, error) {
	sd, err := state_accessors.ReadSlotData(kvGetter, slot)
	if err != nil {
		return nil, err
	}
	// State not found
	if sd == nil {
		return nil, nil
	}

	balances, err := r.reconstructBalances(tx, kvGetter, sd.ValidatorLength, slot, kv.ValidatorBalance, kv.BalancesDump)
	if err != nil {
		return nil, err
	}
	balancesList := solid.NewUint64ListSSZ(int(r.cfg.ValidatorRegistryLimit))

	return balancesList, balancesList.DecodeSSZ(balances, 0)
}

func (r *HistoricalStatesReader) ReadRandaoMixBySlotAndIndex(kvGetter state_accessors.GetValFn, slot, index uint64) (common.Hash, error) {
	epoch := slot / r.cfg.SlotsPerEpoch
	epochSubIndex := epoch % r.cfg.EpochsPerHistoricalVector
	if index == epochSubIndex {
		intraRandaoMix, err := kvGetter(kv.IntraRandaoMixes, base_encoding.Encode64ToBytes4(slot))
		if err != nil {
			return common.Hash{}, err
		}
		if len(intraRandaoMix) == 0 {
			return common.Hash{}, fmt.Errorf("%w at slot %d", ErrRandaoMixUnavailable, slot)
		}
		if len(intraRandaoMix) != 32 {
			return common.Hash{}, fmt.Errorf("invalid intra randao mix length %d at slot %d", len(intraRandaoMix), slot)
		}
		return common.BytesToHash(intraRandaoMix), nil
	}
	distance := (epochSubIndex + r.cfg.EpochsPerHistoricalVector - index) % r.cfg.EpochsPerHistoricalVector
	if distance > epoch || epoch-distance < r.genesisState.Slot()/r.cfg.SlotsPerEpoch {
		return r.genesisState.GetRandaoMix(int(index)), nil
	}
	epochLookup := epoch - distance
	mixBytes, err := kvGetter(kv.RandaoMixes, base_encoding.Encode64ToBytes4(epochLookup*r.cfg.SlotsPerEpoch))
	if err != nil {
		return common.Hash{}, err
	}
	if len(mixBytes) == 0 {
		return common.Hash{}, fmt.Errorf("%w at epoch %d", ErrRandaoMixUnavailable, epochLookup)
	}
	if len(mixBytes) != 32 {
		return common.Hash{}, fmt.Errorf("invalid mix length %d at epoch %d", len(mixBytes), epochLookup)
	}
	return common.BytesToHash(mixBytes), nil
}

var ErrRandaoMixUnavailable = errors.New("randao mix unavailable")

var ErrActiveIndiciesUnavailable = fmt.Errorf("%w: active validator indices unavailable", state_accessors.ErrHistoryRebuildRequired)

var ErrDumpNotFound = errors.New("dump not found")

func ReadQueueSSZ[T solid.EncodableHashableSSZ](kvGetter state_accessors.GetValFn, slot uint64, dumpTable, diffsTable string, out *solid.ListSSZ[T]) error {
	remainder := slot % clparams.SlotsPerDump
	freshDumpSlot := slot - remainder

	compressed, err := kvGetter(dumpTable, base_encoding.Encode64ToBytes4(freshDumpSlot))
	if err != nil {
		return err
	}

	if len(compressed) != 0 {
		sszEnc, err := base_encoding.DecompressZstd(compressed)
		if err != nil {
			return err
		}

		if err := out.DecodeSSZ(sszEnc, 0); err != nil {
			return err
		}
	}

	for currSlot := freshDumpSlot + 1; currSlot <= slot; currSlot++ {
		key := base_encoding.Encode64ToBytes4(currSlot)
		v, err := kvGetter(diffsTable, key)
		if err != nil {
			return err
		}
		if len(v) == 0 {
			continue
		}

		if err := base_encoding.ApplySSZQueueDiff(bytes.NewReader(v), out, 0); err != nil {
			return fmt.Errorf("apply queue diff from table %s at slot %d: %w", diffsTable, currSlot, err)
		}
	}
	return nil
}

// ReadRequiredQueueSSZ is like ReadQueueSSZ but returns ErrMissingGloasData when
// the dump is missing and its slot is after forkSlot. A missing dump at or before
// forkSlot is read as an empty list, because the first Gloas diff holds the full
// list, and the replay starts at forkSlot. A missing segment word of such a dump counts
// as a missing dump, unless Gloas starts at genesis.
func ReadRequiredQueueSSZ[T solid.EncodableHashableSSZ](kvGetter state_accessors.GetValFn, slot, forkSlot uint64, dumpTable, diffsTable string, out *solid.ListSSZ[T]) error {
	firstDiffSlot, err := readRequiredDump(kvGetter, slot, forkSlot, dumpTable, out)
	if err != nil {
		return err
	}

	for currSlot := firstDiffSlot; currSlot <= slot; currSlot++ {
		key := base_encoding.Encode64ToBytes4(currSlot)
		v, err := kvGetter(diffsTable, key)
		if err != nil {
			return err
		}
		if len(v) == 0 {
			continue
		}
		if err := base_encoding.ApplySSZQueueDiff(bytes.NewReader(v), out, 0); err != nil {
			return fmt.Errorf("apply queue diff from table %s at slot %d: %w", diffsTable, currSlot, err)
		}
	}
	return nil
}

func readRequiredDump[T solid.EncodableHashableSSZ](kvGetter state_accessors.GetValFn, slot, forkSlot uint64, dumpTable string, out *solid.ListSSZ[T]) (uint64, error) {
	freshDumpSlot := slot - slot%clparams.SlotsPerDump
	compressed, err := kvGetter(dumpTable, base_encoding.Encode64ToBytes4(freshDumpSlot))
	if errors.Is(err, snapshotsync.ErrMissingWord) && forkSlot > 0 && freshDumpSlot <= forkSlot {
		err = nil // same as a missing dump; with Gloas from genesis, only the dump has the full list
	}
	if err != nil {
		return 0, err
	}

	firstDiffSlot := freshDumpSlot + 1
	if len(compressed) == 0 {
		if freshDumpSlot > forkSlot {
			return 0, fmt.Errorf("%w: table %s, slot %d", ErrMissingGloasData, dumpTable, slot)
		}
		firstDiffSlot = forkSlot
	} else {
		sszEnc, err := base_encoding.DecompressZstd(compressed)
		if err != nil {
			return 0, err
		}
		if err := out.DecodeSSZ(sszEnc, 0); err != nil {
			return 0, err
		}
	}
	return firstDiffSlot, nil
}

func ReadBuildersSSZ(kvGetter state_accessors.GetValFn, slot, forkSlot, registryLimit uint64, out *solid.ListSSZ[*cltypes.Builder]) error {
	firstDiffSlot, err := readRequiredDump(kvGetter, slot, forkSlot, kv.BuildersDump, out)
	if err != nil {
		return err
	}

	for currSlot := max(slot-slot%clparams.SlotsPerDump, forkSlot); currSlot <= slot; currSlot++ {
		key := base_encoding.Encode64ToBytes4(currSlot)
		row, err := kvGetter(kv.Builders, key)
		if err != nil {
			return err
		}
		if len(row) != 0 {
			// A loaded dump already includes its own slot's row; checking that row still detects legacy history at dump slots.
			if currSlot < firstDiffSlot {
				err = state_accessors.CheckBuildersDiffRow(row)
			} else {
				err = state_accessors.ApplyBuildersDiff(row, out, registryLimit)
			}
			if err != nil {
				return fmt.Errorf("read builders diff from table %s at slot %d: %w", kv.Builders, currSlot, err)
			}
			continue
		}
		slotData, err := kvGetter(kv.SlotData, key)
		if err != nil {
			return err
		}
		if len(slotData) != 0 {
			return fmt.Errorf("%w: missing row from table %s at slot %d", state_accessors.ErrHistoryRebuildRequired, kv.Builders, currSlot)
		}
	}
	return nil
}

// ErrMissingGloasData is returned when a GLOAS-era slot has no data in a
// required snapshot table. This typically means the DB was upgraded to schema
// version 7 (which creates empty GLOAS tables) but the state antiquary has not
// yet re-indexed the affected slots. The caller should trigger re-antiquation
// rather than proceeding with zero-valued fields.
var ErrMissingGloasData = errors.New("missing GLOAS snapshot data (re-antiquation required)")

// ErrMissingHistoryVectorData is returned when a dense block_roots/state_roots
// history slot has a missing (empty) snapshot entry. Per process_slot these
// vectors are filled every slot (never empty), so an empty entry is a frozen
// data gap, not valid state — the caller must re-antiquate past it rather than
// fabricate a root. A non-empty entry of the wrong length is corruption and
// surfaces as a hard error instead.
var ErrMissingHistoryVectorData = errors.New("missing block/state root history (re-antiquation required)")

// readCompressedSSZ reads a zstd-compressed SSZ value from the given table at the given slot,
// decompresses it and decodes it into `out`. Used for per-slot GLOAS fields.
//
// Returns ErrMissingGloasData if the table contains no entry for the requested
// slot, which prevents callers from silently operating on zero-valued state.
func readCompressedSSZ[T interface {
	DecodeSSZ(buf []byte, version int) error
	EncodingSizeSSZ() int
}](kvGetter state_accessors.GetValFn, slot uint64, table string, out T, version int) error {
	compressed, err := kvGetter(table, base_encoding.Encode64ToBytes4(slot))
	if err != nil {
		return err
	}
	if len(compressed) == 0 {
		return fmt.Errorf("%w: table %s, slot %d", ErrMissingGloasData, table, slot)
	}

	sszEnc, err := base_encoding.DecompressZstd(compressed)
	if err != nil {
		return err
	}
	if table == kv.PtcWindowEpochTable {
		if expected := out.EncodingSizeSSZ(); len(sszEnc) != expected {
			return fmt.Errorf("table %s slot %d: corrupt SSZ length %d, expected %d", table, slot, len(sszEnc), expected)
		}
	}
	return out.DecodeSSZ(sszEnc, version)
}
