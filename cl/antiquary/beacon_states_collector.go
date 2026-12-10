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
	"io"

	"github.com/klauspost/compress/zstd"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
)

// RATIONALE: MDBX locks the entire database when writing to it, so we need to minimize the time spent in the write lock.
// so instead of writing the historical states on write transactions, we accumulate them in memory and write them in a single  write transaction.

// beaconStatesCollector is a collector that collects some of the beacon states fields in sub-collectors.
// these collectors then flush the data to the database.
type beaconStatesCollector struct {
	effectiveBalanceCollector        *etl.Collector
	balancesCollector                *etl.Collector
	randaoMixesCollector             *etl.Collector
	intraRandaoMixesCollector        *etl.Collector
	slashingsCollector               *etl.Collector
	blockRootsCollector              *etl.Collector
	stateRootsCollector              *etl.Collector
	slotDataCollector                *etl.Collector
	epochDataCollector               *etl.Collector
	inactivityScoresCollector        *etl.Collector
	nextSyncCommitteeCollector       *etl.Collector
	currentSyncCommitteeCollector    *etl.Collector
	eth1DataVotesCollector           *etl.Collector
	stateEventsCollector             *etl.Collector
	activeValidatorIndiciesCollector *etl.Collector
	balancesDumpsCollector           *etl.Collector
	effectiveBalancesDumpCollector   *etl.Collector
	// electra -- collectors
	pendingDepositsCollector           *etl.Collector
	pendingConsolidationsCollector     *etl.Collector
	pendingWithdrawalsCollector        *etl.Collector
	pendingDepositsCollectorDump       *etl.Collector
	pendingConsolidationsCollectorDump *etl.Collector
	pendingWithdrawalsCollectorDump    *etl.Collector
	// electra -- diffs data structures
	pendingDepositsWriter       *base_encoding.SSZQueueEncoder[*solid.PendingDeposit]
	pendingConsolidationsWriter *base_encoding.SSZQueueEncoder[*solid.PendingConsolidation]
	pendingWithdrawalsWriter    *base_encoding.SSZQueueEncoder[*solid.PendingPartialWithdrawal]
	// gloas -- collectors
	buildersCollector                       *etl.Collector
	buildersCollectorDump                   *etl.Collector
	builderPendingWithdrawalsCollector      *etl.Collector
	builderPendingWithdrawalsCollectorDump  *etl.Collector
	payloadExpectedWithdrawalsCollector     *etl.Collector
	payloadExpectedWithdrawalsCollectorDump *etl.Collector
	executionPayloadAvailabilityCollector   *etl.Collector
	builderPendingPaymentsCollector         *etl.Collector
	ptcWindowEpochCollector                 *etl.Collector
	latestExecutionPayloadBidCollector      *etl.Collector
	// heze -- collectors
	pqRegistrationsCollector *etl.Collector
	lastPQRegistrations      *storedPQRegistrations
	// gloas -- diffs data structures
	buildersWriter                   *state_accessors.BuildersDiffWriter
	builderPendingWithdrawalsWriter  *base_encoding.SSZQueueEncoder[*cltypes.BuilderPendingWithdrawal]
	payloadExpectedWithdrawalsWriter *base_encoding.SSZQueueEncoder[*cltypes.Withdrawal]

	buf           *bytes.Buffer
	compressor    *zstd.Encoder
	effBalScratch []byte

	beaconCfg *clparams.BeaconChainConfig
	logger    log.Logger
}

func newBeaconStatesCollector(beaconCfg *clparams.BeaconChainConfig, tmpdir string, logger log.Logger) *beaconStatesCollector {
	buf := &bytes.Buffer{}
	compressor, err := zstd.NewWriter(buf)
	if err != nil {
		panic(err)
	}

	// 18 collectors * 256mb / 8 = 512mb in worst case
	return &beaconStatesCollector{
		effectiveBalanceCollector:        etl.NewCollectorWithAllocator(kv.ValidatorEffectiveBalance, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		balancesCollector:                etl.NewCollectorWithAllocator(kv.ValidatorBalance, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		randaoMixesCollector:             etl.NewCollectorWithAllocator(kv.RandaoMixes, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		intraRandaoMixesCollector:        etl.NewCollectorWithAllocator(kv.IntraRandaoMixes, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		slashingsCollector:               etl.NewCollectorWithAllocator(kv.ValidatorSlashings, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		blockRootsCollector:              etl.NewCollectorWithAllocator(kv.BlockRoot, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		stateRootsCollector:              etl.NewCollectorWithAllocator(kv.StateRoot, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		slotDataCollector:                etl.NewCollectorWithAllocator(kv.SlotData, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		epochDataCollector:               etl.NewCollectorWithAllocator(kv.EpochData, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		inactivityScoresCollector:        etl.NewCollectorWithAllocator(kv.InactivityScores, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		nextSyncCommitteeCollector:       etl.NewCollectorWithAllocator(kv.NextSyncCommittee, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		currentSyncCommitteeCollector:    etl.NewCollectorWithAllocator(kv.CurrentSyncCommittee, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		eth1DataVotesCollector:           etl.NewCollectorWithAllocator(kv.Eth1DataVotes, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		stateEventsCollector:             etl.NewCollectorWithAllocator(kv.StateEvents, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		activeValidatorIndiciesCollector: etl.NewCollectorWithAllocator(kv.ActiveValidatorIndicies, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		balancesDumpsCollector:           etl.NewCollectorWithAllocator(kv.BalancesDump, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		effectiveBalancesDumpCollector:   etl.NewCollectorWithAllocator(kv.EffectiveBalancesDump, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlTrace),
		// electra
		pendingDepositsCollector:           etl.NewCollectorWithAllocator(kv.PendingDeposits, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		pendingConsolidationsCollector:     etl.NewCollectorWithAllocator(kv.PendingConsolidations, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		pendingWithdrawalsCollector:        etl.NewCollectorWithAllocator(kv.PendingPartialWithdrawals, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		pendingDepositsCollectorDump:       etl.NewCollectorWithAllocator(kv.PendingDepositsDump, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		pendingConsolidationsCollectorDump: etl.NewCollectorWithAllocator(kv.PendingConsolidationsDump, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		pendingWithdrawalsCollectorDump:    etl.NewCollectorWithAllocator(kv.PendingPartialWithdrawalsDump, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),

		pendingDepositsWriter:       base_encoding.NewSSZQueueEncoder[*solid.PendingDeposit](func(a, b *solid.PendingDeposit) bool { return *a == *b }),
		pendingConsolidationsWriter: base_encoding.NewSSZQueueEncoder[*solid.PendingConsolidation](func(a, b *solid.PendingConsolidation) bool { return *a == *b }),
		pendingWithdrawalsWriter:    base_encoding.NewSSZQueueEncoder[*solid.PendingPartialWithdrawal](func(a, b *solid.PendingPartialWithdrawal) bool { return *a == *b }),
		// gloas
		buildersCollector:                       etl.NewCollectorWithAllocator(kv.Builders, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		buildersCollectorDump:                   etl.NewCollectorWithAllocator(kv.BuildersDump, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		builderPendingWithdrawalsCollector:      etl.NewCollectorWithAllocator(kv.BuilderPendingWithdrawals, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		builderPendingWithdrawalsCollectorDump:  etl.NewCollectorWithAllocator(kv.BuilderPendingWithdrawalsDump, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		payloadExpectedWithdrawalsCollector:     etl.NewCollectorWithAllocator(kv.PayloadExpectedWithdrawals, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		payloadExpectedWithdrawalsCollectorDump: etl.NewCollectorWithAllocator(kv.PayloadExpectedWithdrawalsDump, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		executionPayloadAvailabilityCollector:   etl.NewCollectorWithAllocator(kv.ExecutionPayloadAvailabilityTable, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		builderPendingPaymentsCollector:         etl.NewCollectorWithAllocator(kv.BuilderPendingPaymentsTable, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		ptcWindowEpochCollector:                 etl.NewCollectorWithAllocator(kv.PtcWindowEpochTable, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		latestExecutionPayloadBidCollector:      etl.NewCollectorWithAllocator(kv.LatestExecutionPayloadBidTable, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),
		pqRegistrationsCollector:                etl.NewCollectorWithAllocator(kv.PQRegistrations, tmpdir, etl.SmallSortableBuffers, logger).LogLvl(log.LvlInfo),

		buildersWriter:                   new(state_accessors.BuildersDiffWriter),
		builderPendingWithdrawalsWriter:  base_encoding.NewSSZQueueEncoder[*cltypes.BuilderPendingWithdrawal](func(a, b *cltypes.BuilderPendingWithdrawal) bool { return *a == *b }),
		payloadExpectedWithdrawalsWriter: base_encoding.NewSSZQueueEncoder[*cltypes.Withdrawal](func(a, b *cltypes.Withdrawal) bool { return *a == *b }),

		logger:    logger,
		beaconCfg: beaconCfg,

		buf:        buf,
		compressor: compressor,
	}
}

func (i *beaconStatesCollector) addGenesisState(state *state.CachingBeaconState) error {
	i.buf.Reset()
	i.compressor.Reset(i.buf)

	slot := state.Slot()

	events := state_accessors.NewStateEvents()

	state.ForEachValidator(func(v solid.ValidatorView, index, total int) bool {
		events.AddValidator(uint64(index), v)
		return true
	})
	roundedSlotToDump := slot - (slot % clparams.SlotsPerDump)

	if err := antiquateField(roundedSlotToDump, state.RawBalances(nil), i.buf, i.compressor, i.balancesDumpsCollector); err != nil {
		return err
	}

	if err := i.collectEffectiveBalancesDump(slot, state.ValidatorSet()); err != nil {
		return err
	}
	if err := antiquateFullUint64List(i.slashingsCollector, roundedSlotToDump, state.RawSlashings(), i.buf, i.compressor); err != nil {
		return err
	}

	if err := i.storeEpochData(state); err != nil {
		return err
	}
	epoch := slot / i.beaconCfg.SlotsPerEpoch
	if err := i.collectActiveIndices(epoch, state.GetActiveValidatorsIndices(epoch)); err != nil {
		return err
	}

	if state.Version() >= clparams.AltairVersion {
		// dump inactivity scores
		if err := antiquateFullUint64List(i.inactivityScoresCollector, slot, state.RawInactivityScores(nil), i.buf, i.compressor); err != nil {
			return err
		}
		committeeSlot := i.beaconCfg.RoundSlotToSyncCommitteePeriod(slot)
		committee := *state.CurrentSyncCommittee()
		if err := i.currentSyncCommitteeCollector.Collect(base_encoding.Encode64ToBytes4(committeeSlot), committee.Bytes()); err != nil {
			return err
		}

		committee = *state.NextSyncCommittee()
		if err := i.nextSyncCommitteeCollector.Collect(base_encoding.Encode64ToBytes4(committeeSlot), committee.Bytes()); err != nil {
			return err
		}
	}
	if state.Version() >= clparams.ElectraVersion {
		if err := antiquateListSSZ(slot, state.PendingDeposits(), i.buf, i.compressor, i.pendingDepositsCollectorDump); err != nil {
			return err
		}
		if err := antiquateListSSZ(slot, state.PendingConsolidations(), i.buf, i.compressor, i.pendingConsolidationsCollectorDump); err != nil {
			return err
		}
		if err := antiquateListSSZ(slot, state.PendingPartialWithdrawals(), i.buf, i.compressor, i.pendingWithdrawalsCollectorDump); err != nil {
			return err
		}
	}
	if state.Version() >= clparams.GloasVersion {
		if err := antiquateListSSZ(slot, state.GetBuilders(), i.buf, i.compressor, i.buildersCollectorDump); err != nil {
			return err
		}
		i.buildersWriter.Initialize(state.GetBuilders())
		i.buf.Reset()
		if err := i.buildersWriter.WriteDiff(i.buf, state.GetBuilders()); err != nil {
			return err
		}
		if err := i.buildersCollector.Collect(base_encoding.Encode64ToBytes4(slot), i.buf.Bytes()); err != nil {
			return err
		}
		if err := antiquateListSSZ(slot, state.GetBuilderPendingWithdrawals(), i.buf, i.compressor, i.builderPendingWithdrawalsCollectorDump); err != nil {
			return err
		}
		if err := antiquateListSSZ(slot, state.GetPayloadExpectedWithdrawals(), i.buf, i.compressor, i.payloadExpectedWithdrawalsCollectorDump); err != nil {
			return err
		}
		if err := i.collectExecutionPayloadAvailability(slot, state.GetExecutionPayloadAvailability()); err != nil {
			return err
		}
		if err := i.collectBuilderPendingPayments(slot, state.GetBuilderPendingPayments()); err != nil {
			return err
		}
		if err := i.collectPtcWindowEpoch(state); err != nil {
			return err
		}
		if err := i.collectLatestExecutionPayloadBid(slot, state.GetLatestExecutionPayloadBid()); err != nil {
			return err
		}
	}
	if state.Version() >= clparams.HezeVersion {
		if err := i.collectPQRegistrations(slot, state, true); err != nil {
			return err
		}
	}

	if err := i.storeSlotData(state, nil); err != nil {
		return err
	}

	return i.stateEventsCollector.Collect(base_encoding.Encode64ToBytes4(slot), events.CopyBytes())
}

func (i *beaconStatesCollector) storeEpochData(st *state.CachingBeaconState) error {
	i.buf.Reset()
	epochData := state_accessors.EpochDataFromBeaconState(st)

	if err := epochData.Serialize(i.buf); err != nil {
		return err
	}
	roundedSlot := i.beaconCfg.RoundSlotToEpoch(st.Slot())
	return i.epochDataCollector.Collect(base_encoding.Encode64ToBytes4(roundedSlot), i.buf.Bytes())
}

func (i *beaconStatesCollector) storeSlotData(st *state.CachingBeaconState, rewardsCollector *eth2.BlockRewardsCollector) error {
	i.buf.Reset()
	slotData := state_accessors.SlotDataFromBeaconState(st)
	if rewardsCollector != nil {
		slotData.AttestationsRewards = rewardsCollector.Attestations
		slotData.SyncAggregateRewards = rewardsCollector.SyncAggregate
		slotData.AttesterSlashings = rewardsCollector.AttesterSlashings
		slotData.ProposerSlashings = rewardsCollector.ProposerSlashings
	}
	if err := slotData.Serialize(i.buf); err != nil {
		return err
	}
	return i.slotDataCollector.Collect(base_encoding.Encode64ToBytes4(st.Slot()), i.buf.Bytes())
}

func (i *beaconStatesCollector) collectEffectiveBalancesDump(slot uint64, validators *solid.ValidatorSet) error {
	i.buf.Reset()
	i.compressor.Reset(i.buf)

	i.effBalScratch = base_encoding.AppendEffectiveBalances(i.effBalScratch[:0], validators)
	if _, err := i.compressor.Write(i.effBalScratch); err != nil {
		return err
	}

	if err := i.compressor.Close(); err != nil {
		return err
	}
	roundedSlot := slot - (slot % clparams.SlotsPerDump)
	return i.effectiveBalancesDumpCollector.Collect(base_encoding.Encode64ToBytes4(roundedSlot), i.buf.Bytes())
}

func (i *beaconStatesCollector) collectBalancesDump(slot uint64, uncompressed []byte) error {
	i.buf.Reset()
	i.compressor.Reset(i.buf)
	return antiquateField(slot, uncompressed, i.buf, i.compressor, i.balancesDumpsCollector)
}

func (i *beaconStatesCollector) collectPendingDepositsDump(slot uint64, pendingDeposits *solid.ListSSZ[*solid.PendingDeposit]) error {
	i.buf.Reset()
	i.compressor.Reset(i.buf)
	return antiquateListSSZ(slot, pendingDeposits, i.buf, i.compressor, i.pendingDepositsCollectorDump)
}

func (i *beaconStatesCollector) preStateTransitionHook(preState *state.CachingBeaconState) {
	if preState.Version() >= clparams.ElectraVersion {
		i.pendingDepositsWriter.Initialize(preState.PendingDeposits())
		i.pendingConsolidationsWriter.Initialize(preState.PendingConsolidations())
		i.pendingWithdrawalsWriter.Initialize(preState.PendingPartialWithdrawals())
	}
	if preState.Version() >= clparams.GloasVersion {
		i.buildersWriter.Initialize(preState.GetBuilders())
		i.builderPendingWithdrawalsWriter.Initialize(preState.GetBuilderPendingWithdrawals())
		i.payloadExpectedWithdrawalsWriter.Initialize(preState.GetPayloadExpectedWithdrawals())
	}
}

func (i *beaconStatesCollector) collectElectraQueuesDiffs(slot uint64, pendingDeposits *solid.ListSSZ[*solid.PendingDeposit], pendingConsolidations *solid.ListSSZ[*solid.PendingConsolidation], pendingWithdrawals *solid.ListSSZ[*solid.PendingPartialWithdrawal]) error {
	i.buf.Reset()
	if err := i.pendingDepositsWriter.WriteDiff(i.buf, pendingDeposits); err != nil {
		return err
	}
	if err := i.pendingDepositsCollector.Collect(base_encoding.Encode64ToBytes4(slot), i.buf.Bytes()); err != nil {
		return err
	}
	i.buf.Reset()

	if err := i.pendingConsolidationsWriter.WriteDiff(i.buf, pendingConsolidations); err != nil {
		return err
	}
	if err := i.pendingConsolidationsCollector.Collect(base_encoding.Encode64ToBytes4(slot), i.buf.Bytes()); err != nil {
		return err
	}
	i.buf.Reset()

	if err := i.pendingWithdrawalsWriter.WriteDiff(i.buf, pendingWithdrawals); err != nil {
		return err
	}
	return i.pendingWithdrawalsCollector.Collect(base_encoding.Encode64ToBytes4(slot), i.buf.Bytes())
}

func (i *beaconStatesCollector) collectPendingConsolidationsDump(slot uint64, pendingConsolidations *solid.ListSSZ[*solid.PendingConsolidation]) error {
	i.buf.Reset()
	i.compressor.Reset(i.buf)
	return antiquateListSSZ(slot, pendingConsolidations, i.buf, i.compressor, i.pendingConsolidationsCollectorDump)
}

func (i *beaconStatesCollector) collectPendingWithdrawalsDump(slot uint64, pendingWithdrawals *solid.ListSSZ[*solid.PendingPartialWithdrawal]) error {
	i.buf.Reset()
	i.compressor.Reset(i.buf)
	return antiquateListSSZ(slot, pendingWithdrawals, i.buf, i.compressor, i.pendingWithdrawalsCollectorDump)
}

// -- gloas queue diffs --

func (i *beaconStatesCollector) collectGloasQueuesDiffs(
	slot uint64,
	builders *solid.ListSSZ[*cltypes.Builder],
	builderPendingWithdrawals *solid.ListSSZ[*cltypes.BuilderPendingWithdrawal],
	payloadExpectedWithdrawals *solid.ListSSZ[*cltypes.Withdrawal],
) error {
	i.buf.Reset()
	if err := i.buildersWriter.WriteDiff(i.buf, builders); err != nil {
		return err
	}
	if err := i.buildersCollector.Collect(base_encoding.Encode64ToBytes4(slot), i.buf.Bytes()); err != nil {
		return err
	}
	i.buf.Reset()

	if err := i.builderPendingWithdrawalsWriter.WriteDiff(i.buf, builderPendingWithdrawals); err != nil {
		return err
	}
	if err := i.builderPendingWithdrawalsCollector.Collect(base_encoding.Encode64ToBytes4(slot), i.buf.Bytes()); err != nil {
		return err
	}
	i.buf.Reset()

	if err := i.payloadExpectedWithdrawalsWriter.WriteDiff(i.buf, payloadExpectedWithdrawals); err != nil {
		return err
	}
	return i.payloadExpectedWithdrawalsCollector.Collect(base_encoding.Encode64ToBytes4(slot), i.buf.Bytes())
}

// -- gloas dumps (SlotsPerDump boundary) --

func (i *beaconStatesCollector) collectBuildersDump(slot uint64, builders *solid.ListSSZ[*cltypes.Builder]) error {
	i.buf.Reset()
	i.compressor.Reset(i.buf)
	return antiquateListSSZ(slot, builders, i.buf, i.compressor, i.buildersCollectorDump)
}

func (i *beaconStatesCollector) collectBuilderPendingWithdrawalsDump(slot uint64, bpw *solid.ListSSZ[*cltypes.BuilderPendingWithdrawal]) error {
	i.buf.Reset()
	i.compressor.Reset(i.buf)
	return antiquateListSSZ(slot, bpw, i.buf, i.compressor, i.builderPendingWithdrawalsCollectorDump)
}

func (i *beaconStatesCollector) collectPayloadExpectedWithdrawalsDump(slot uint64, pew *solid.ListSSZ[*cltypes.Withdrawal]) error {
	i.buf.Reset()
	i.compressor.Reset(i.buf)
	return antiquateListSSZ(slot, pew, i.buf, i.compressor, i.payloadExpectedWithdrawalsCollectorDump)
}

// -- gloas per-slot fields --

func (i *beaconStatesCollector) collectExecutionPayloadAvailability(slot uint64, bv *solid.BitVector) error {
	encoded, err := bv.EncodeSSZ(nil)
	if err != nil {
		return err
	}
	i.buf.Reset()
	i.compressor.Reset(i.buf)
	if _, err := i.compressor.Write(encoded); err != nil {
		return err
	}
	if err := i.compressor.Close(); err != nil {
		return err
	}
	return i.executionPayloadAvailabilityCollector.Collect(base_encoding.Encode64ToBytes4(slot), i.buf.Bytes())
}

func (i *beaconStatesCollector) collectBuilderPendingPayments(slot uint64, bpp *solid.VectorSSZ[*cltypes.BuilderPendingPayment]) error {
	encoded, err := bpp.EncodeSSZ(nil)
	if err != nil {
		return err
	}
	i.buf.Reset()
	i.compressor.Reset(i.buf)
	if _, err := i.compressor.Write(encoded); err != nil {
		return err
	}
	if err := i.compressor.Close(); err != nil {
		return err
	}
	return i.builderPendingPaymentsCollector.Collect(base_encoding.Encode64ToBytes4(slot), i.buf.Bytes())
}

func (i *beaconStatesCollector) collectPtcWindowEpoch(st *state.CachingBeaconState) error {
	if st.Version() < clparams.GloasVersion {
		return nil
	}
	encoded, err := st.GetPtcWindow().EncodeSSZ(nil)
	if err != nil {
		return err
	}
	i.buf.Reset()
	i.compressor.Reset(i.buf)
	if _, err := i.compressor.Write(encoded); err != nil {
		return err
	}
	if err := i.compressor.Close(); err != nil {
		return err
	}
	slot := i.beaconCfg.RoundSlotToEpoch(st.Slot())
	return i.ptcWindowEpochCollector.Collect(base_encoding.Encode64ToBytes4(slot), i.buf.Bytes())
}

func (i *beaconStatesCollector) collectLatestExecutionPayloadBid(slot uint64, bid *cltypes.ExecutionPayloadBid) error {
	encoded, err := bid.EncodeSSZ(nil)
	if err != nil {
		return err
	}
	i.buf.Reset()
	i.compressor.Reset(i.buf)
	if _, err := i.compressor.Write(encoded); err != nil {
		return err
	}
	if err := i.compressor.Close(); err != nil {
		return err
	}
	return i.latestExecutionPayloadBidCollector.Collect(base_encoding.Encode64ToBytes4(slot), i.buf.Bytes())
}

// storedPQRegistrations is the roots and SSZ of the lists in the last written row.
type storedPQRegistrations struct {
	roots [2]common.Hash
	ssz   []byte
}

// collectPQRegistrations writes a row for the PQ registration lists at required slots and whenever they differ from the
// last written row, so the lists at any slot are the last full row at or before it with the later diff rows applied.
// Required slots and slots without a baseline get a full row; the other slots get a diff against the last written
// lists, or a full row when a diff cannot reproduce them.
func (i *beaconStatesCollector) collectPQRegistrations(slot uint64, st *state.CachingBeaconState, dump bool) error {
	return i.collectPQRegistrationsLists(slot, &solid.PQRegistrations{Validators: st.GetValidatorPQRegistrations(), Builders: st.GetBuilderPQRegistrations()}, dump)
}

func pqRegistrationsRoots(lists *solid.PQRegistrations) ([2]common.Hash, error) {
	validatorsRoot, err := lists.Validators.HashSSZ()
	if err != nil {
		return [2]common.Hash{}, err
	}
	buildersRoot, err := lists.Builders.HashSSZ()
	if err != nil {
		return [2]common.Hash{}, err
	}
	return [2]common.Hash{validatorsRoot, buildersRoot}, nil
}

// seedPQRegistrations makes the lists of st the baseline of the next diff, so a collector that replaces one whose rows
// are already committed does not repeat a full row for unchanged lists.
func (i *beaconStatesCollector) seedPQRegistrations(st *state.CachingBeaconState) error {
	if st == nil || st.Version() < clparams.HezeVersion {
		return nil
	}
	lists := &solid.PQRegistrations{Validators: st.GetValidatorPQRegistrations(), Builders: st.GetBuilderPQRegistrations()}
	roots, err := pqRegistrationsRoots(lists)
	if err != nil {
		return err
	}
	ssz, err := lists.EncodeSSZ(nil)
	if err != nil {
		return err
	}
	i.lastPQRegistrations = &storedPQRegistrations{roots: roots, ssz: ssz}
	return nil
}

func (i *beaconStatesCollector) collectPQRegistrationsLists(slot uint64, lists *solid.PQRegistrations, dump bool) error {
	roots, err := pqRegistrationsRoots(lists)
	if err != nil {
		return err
	}
	last := i.lastPQRegistrations
	if !dump && last != nil && roots == last.roots {
		return nil
	}
	postSSZ, err := lists.EncodeSSZ(nil)
	if err != nil {
		return err
	}
	kind, payload := solid.PQRegistrationsRowFull, postSSZ
	if !dump && last != nil {
		if diff, ok, err := state_accessors.EncodePQRegistrationsDiff(last.ssz, postSSZ); err != nil {
			return err
		} else if ok {
			kind, payload = solid.PQRegistrationsRowDiff, diff
		}
	}
	i.buf.Reset()
	i.buf.WriteByte(kind)
	i.compressor.Reset(i.buf)
	if _, err := i.compressor.Write(payload); err != nil {
		return err
	}
	if err := i.compressor.Close(); err != nil {
		return err
	}
	i.lastPQRegistrations = &storedPQRegistrations{roots: roots, ssz: postSSZ}
	return i.pqRegistrationsCollector.Collect(base_encoding.Encode64ToBytes4(slot), i.buf.Bytes())
}

func (i *beaconStatesCollector) collectIntraEpochRandaoMix(slot uint64, randao common.Hash) error {
	return i.intraRandaoMixesCollector.Collect(base_encoding.Encode64ToBytes4(slot), randao[:])
}

func (i *beaconStatesCollector) collectEpochRandaoMix(epoch uint64, randao common.Hash) error {
	slot := epoch * i.beaconCfg.SlotsPerEpoch
	return i.randaoMixesCollector.Collect(base_encoding.Encode64ToBytes4(slot), randao[:])
}

func (i *beaconStatesCollector) collectStateRoot(slot uint64, stateRoot common.Hash) error {
	return i.stateRootsCollector.Collect(base_encoding.Encode64ToBytes4(slot), stateRoot[:])
}

func (i *beaconStatesCollector) collectBlockRoot(slot uint64, blockRoot common.Hash) error {
	return i.blockRootsCollector.Collect(base_encoding.Encode64ToBytes4(slot), blockRoot[:])
}

func (i *beaconStatesCollector) collectActiveIndices(epoch uint64, activeIndices []uint32) error {
	i.buf.Reset()
	if err := base_encoding.WriteRabbits(activeIndices, i.buf); err != nil {
		return err
	}
	slot := epoch * i.beaconCfg.SlotsPerEpoch
	return i.activeValidatorIndiciesCollector.Collect(base_encoding.Encode64ToBytes4(slot), i.buf.Bytes())
}

func (i *beaconStatesCollector) collectCurrentSyncCommittee(slot uint64, committee *solid.SyncCommittee) error {
	roundedSlot := i.beaconCfg.RoundSlotToSyncCommitteePeriod(slot)
	return i.currentSyncCommitteeCollector.Collect(base_encoding.Encode64ToBytes4(roundedSlot), committee.Bytes())
}

func (i *beaconStatesCollector) collectNextSyncCommittee(slot uint64, committee *solid.SyncCommittee) error {
	roundedSlot := i.beaconCfg.RoundSlotToSyncCommitteePeriod(slot)
	return i.nextSyncCommitteeCollector.Collect(base_encoding.Encode64ToBytes4(roundedSlot), committee.Bytes())
}

func (i *beaconStatesCollector) collectEth1DataVote(slot uint64, eth1Data *cltypes.Eth1Data) error {
	vote, err := eth1Data.EncodeSSZ(nil)
	if err != nil {
		return err
	}
	return i.eth1DataVotesCollector.Collect(base_encoding.Encode64ToBytes4(slot), vote)
}

func (i *beaconStatesCollector) collectSlashings(slot uint64, rawSlashings []byte) error {
	i.buf.Reset()
	i.compressor.Reset(i.buf)
	return antiquateFullUint64List(i.slashingsCollector, slot, rawSlashings, i.buf, i.compressor)
}

func (i *beaconStatesCollector) collectStateEvents(slot uint64, events *state_accessors.StateEvents) error {
	return i.stateEventsCollector.Collect(base_encoding.Encode64ToBytes4(slot), events.CopyBytes())
}

func (i *beaconStatesCollector) collectBalancesDiffs(slot uint64, oldVal, newVal []byte) error {
	return antiquateBytesListDiff(base_encoding.Encode64ToBytes4(slot), oldVal, newVal, i.buf, i.balancesCollector, base_encoding.ComputeCompressedSerializedUint64ListDiff)
}

func (i *beaconStatesCollector) collectEffectiveBalancesDiffs(slot uint64, oldEffectiveBalances, newEffectiveBalances []byte) error {
	return antiquateBytesListDiff(base_encoding.Encode64ToBytes4(slot), oldEffectiveBalances, newEffectiveBalances, i.buf, i.effectiveBalanceCollector, base_encoding.ComputeCompressedSerializedUint64ListDiff)
}

func (i *beaconStatesCollector) collectInactivityScores(slot uint64, inactivityScores []byte) error {
	return antiquateFullUint64List(i.inactivityScoresCollector, slot, inactivityScores, i.buf, i.compressor)
}

func (i *beaconStatesCollector) flush(ctx context.Context, tx kv.RwTx) error {
	loadfunc := etl.IdentityLoadFunc

	if err := i.effectiveBalanceCollector.Load(tx, kv.ValidatorEffectiveBalance, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.randaoMixesCollector.Load(tx, kv.RandaoMixes, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.balancesCollector.Load(tx, kv.ValidatorBalance, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}

	if err := i.slashingsCollector.Load(tx, kv.ValidatorSlashings, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.blockRootsCollector.Load(tx, kv.BlockRoot, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.stateRootsCollector.Load(tx, kv.StateRoot, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.activeValidatorIndiciesCollector.Load(tx, kv.ActiveValidatorIndicies, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.slotDataCollector.Load(tx, kv.SlotData, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.inactivityScoresCollector.Load(tx, kv.InactivityScores, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.intraRandaoMixesCollector.Load(tx, kv.IntraRandaoMixes, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.epochDataCollector.Load(tx, kv.EpochData, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.nextSyncCommitteeCollector.Load(tx, kv.NextSyncCommittee, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.currentSyncCommitteeCollector.Load(tx, kv.CurrentSyncCommittee, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.eth1DataVotesCollector.Load(tx, kv.Eth1DataVotes, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.stateEventsCollector.Load(tx, kv.StateEvents, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.effectiveBalancesDumpCollector.Load(tx, kv.EffectiveBalancesDump, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.pendingDepositsCollector.Load(tx, kv.PendingDeposits, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.pendingConsolidationsCollector.Load(tx, kv.PendingConsolidations, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.pendingWithdrawalsCollector.Load(tx, kv.PendingPartialWithdrawals, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.pendingDepositsCollectorDump.Load(tx, kv.PendingDepositsDump, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.pendingConsolidationsCollectorDump.Load(tx, kv.PendingConsolidationsDump, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.pendingWithdrawalsCollectorDump.Load(tx, kv.PendingPartialWithdrawalsDump, loadfunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	// gloas
	if err := i.buildersCollector.Load(tx, kv.Builders, etl.IdentityLoadFunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.buildersCollectorDump.Load(tx, kv.BuildersDump, etl.IdentityLoadFunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.builderPendingWithdrawalsCollector.Load(tx, kv.BuilderPendingWithdrawals, etl.IdentityLoadFunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.builderPendingWithdrawalsCollectorDump.Load(tx, kv.BuilderPendingWithdrawalsDump, etl.IdentityLoadFunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.payloadExpectedWithdrawalsCollector.Load(tx, kv.PayloadExpectedWithdrawals, etl.IdentityLoadFunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.payloadExpectedWithdrawalsCollectorDump.Load(tx, kv.PayloadExpectedWithdrawalsDump, etl.IdentityLoadFunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.executionPayloadAvailabilityCollector.Load(tx, kv.ExecutionPayloadAvailabilityTable, etl.IdentityLoadFunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.builderPendingPaymentsCollector.Load(tx, kv.BuilderPendingPaymentsTable, etl.IdentityLoadFunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.ptcWindowEpochCollector.Load(tx, kv.PtcWindowEpochTable, etl.IdentityLoadFunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.latestExecutionPayloadBidCollector.Load(tx, kv.LatestExecutionPayloadBidTable, etl.IdentityLoadFunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	if err := i.pqRegistrationsCollector.Load(tx, kv.PQRegistrations, etl.IdentityLoadFunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}

	return i.balancesDumpsCollector.Load(tx, kv.BalancesDump, loadfunc, etl.TransformArgs{Quit: ctx.Done()})
}

func (i *beaconStatesCollector) close() {
	i.effectiveBalanceCollector.Close()
	i.balancesCollector.Close()
	i.randaoMixesCollector.Close()
	i.intraRandaoMixesCollector.Close()
	i.slashingsCollector.Close()
	i.blockRootsCollector.Close()
	i.stateRootsCollector.Close()
	i.slotDataCollector.Close()
	i.epochDataCollector.Close()
	i.inactivityScoresCollector.Close()
	i.nextSyncCommitteeCollector.Close()
	i.currentSyncCommitteeCollector.Close()
	i.eth1DataVotesCollector.Close()
	i.stateEventsCollector.Close()
	i.activeValidatorIndiciesCollector.Close()
	i.balancesDumpsCollector.Close()
	i.effectiveBalancesDumpCollector.Close()
	i.pendingDepositsCollector.Close()
	i.pendingConsolidationsCollector.Close()
	i.pendingWithdrawalsCollector.Close()
	i.pendingConsolidationsCollectorDump.Close()
	i.pendingDepositsCollectorDump.Close()
	i.pendingWithdrawalsCollectorDump.Close()
	// gloas
	i.buildersCollector.Close()
	i.buildersCollectorDump.Close()
	i.builderPendingWithdrawalsCollector.Close()
	i.builderPendingWithdrawalsCollectorDump.Close()
	i.payloadExpectedWithdrawalsCollector.Close()
	i.payloadExpectedWithdrawalsCollectorDump.Close()
	i.executionPayloadAvailabilityCollector.Close()
	i.builderPendingPaymentsCollector.Close()
	i.ptcWindowEpochCollector.Close()
	i.latestExecutionPayloadBidCollector.Close()
	i.pqRegistrationsCollector.Close()
}

// antiquateFullUint64List goes on mdbx as it is full of common repeated patter always and thus fits with 16KB pages.
func antiquateFullUint64List(collector *etl.Collector, slot uint64, raw []byte, buffer *bytes.Buffer, compressor *zstd.Encoder) error {
	buffer.Reset()
	compressor.Reset(buffer)
	if _, err := compressor.Write(raw); err != nil {
		return err
	}
	if err := compressor.Close(); err != nil {
		return err
	}
	return collector.Collect(base_encoding.Encode64ToBytes4(slot), buffer.Bytes())
}

func antiquateField(slot uint64, uncompressed []byte, buffer *bytes.Buffer, compressor *zstd.Encoder, collector *etl.Collector) error {
	buffer.Reset()
	compressor.Reset(buffer)

	if _, err := compressor.Write(uncompressed); err != nil {
		return err
	}
	if err := compressor.Close(); err != nil {
		return err
	}
	roundedSlot := slot - (slot % clparams.SlotsPerDump)
	return collector.Collect(base_encoding.Encode64ToBytes4(roundedSlot), buffer.Bytes())
}

func antiquateListSSZ[T solid.EncodableHashableSSZ](slot uint64, l *solid.ListSSZ[T], buffer *bytes.Buffer, compressor *zstd.Encoder, collector *etl.Collector) error {
	buffer.Reset()
	compressor.Reset(buffer)

	uncompressed, err := l.EncodeSSZ(nil)
	if err != nil {
		return err
	}
	if _, err := compressor.Write(uncompressed); err != nil {
		return err
	}
	if err := compressor.Close(); err != nil {
		return err
	}
	roundedSlot := slot - (slot % clparams.SlotsPerDump)
	return collector.Collect(base_encoding.Encode64ToBytes4(roundedSlot), buffer.Bytes())
}

func antiquateBytesListDiff(key, oldVal, newVal []byte, buffer *bytes.Buffer, collector *etl.Collector, diffFn func(w io.Writer, oldVal, newVal []byte) error) error {
	buffer.Reset()

	// create a diff
	if err := diffFn(buffer, oldVal, newVal); err != nil {
		return err
	}

	return collector.Collect(key, buffer.Bytes())
}
