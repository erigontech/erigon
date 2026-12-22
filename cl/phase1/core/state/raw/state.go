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

package raw

import (
	"encoding/json"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
)

const (
	// These legacy constants are kept for reference but are NOT used in state
	// initialization — New() reads all vector sizes from the BeaconChainConfig
	// so that minimal and mainnet presets work correctly.
	BlockRootsLength = 8192
	StateRootsLength = 8192
	RandoMixesLength = 65536

	// slot offset in the state = genesis time + genesis validators root
	SlotOffsetSSZ = 8 + length.Hash
)

type BeaconState struct {
	// State fields
	genesisTime                uint64
	genesisValidatorsRoot      common.Hash
	slot                       uint64
	fork                       *cltypes.Fork
	latestBlockHeader          *cltypes.BeaconBlockHeader
	blockRoots                 solid.HashVectorSSZ
	stateRoots                 solid.HashVectorSSZ
	historicalRoots            solid.HashListSSZ
	eth1Data                   *cltypes.Eth1Data
	eth1DataVotes              *solid.ListSSZ[*cltypes.Eth1Data]
	eth1DepositIndex           uint64
	validators                 *solid.ValidatorSet
	balances                   solid.Uint64ListSSZ
	randaoMixes                solid.HashVectorSSZ
	slashings                  solid.Uint64VectorSSZ
	previousEpochParticipation *solid.ParticipationBitList
	currentEpochParticipation  *solid.ParticipationBitList
	justificationBits          cltypes.JustificationBits
	// Altair
	previousJustifiedCheckpoint solid.Checkpoint
	currentJustifiedCheckpoint  solid.Checkpoint
	finalizedCheckpoint         solid.Checkpoint
	inactivityScores            solid.Uint64ListSSZ
	currentSyncCommittee        *solid.SyncCommittee
	nextSyncCommittee           *solid.SyncCommittee
	// Bellatrix
	latestExecutionPayloadHeader *cltypes.Eth1Header          // will be removed and replaced by latestExecutionPayloadBid after Gloas fork
	latestExecutionPayloadBid    *cltypes.ExecutionPayloadBid // New in EIP7732 after Gloas fork
	// Capella
	nextWithdrawalIndex          uint64
	nextWithdrawalValidatorIndex uint64
	historicalSummaries          *solid.ListSSZ[*cltypes.HistoricalSummary]
	// Phase0: genesis fork. these 2 fields replace participation bits.
	previousEpochAttestations *solid.ListSSZ[*solid.PendingAttestation]
	currentEpochAttestations  *solid.ListSSZ[*solid.PendingAttestation]

	// Electra
	depositRequestsStartIndex     uint64
	depositBalanceToConsume       uint64
	exitBalanceToConsume          uint64
	earliestExitEpoch             uint64
	consolidationBalanceToConsume uint64
	earliestConsolidationEpoch    uint64
	pendingDeposits               *solid.ListSSZ[*solid.PendingDeposit]
	pendingPartialWithdrawals     *solid.ListSSZ[*solid.PendingPartialWithdrawal]
	pendingConsolidations         *solid.ListSSZ[*solid.PendingConsolidation]

	// Fulu
	proposerLookahead solid.Uint64VectorSSZ // Vector[ValidatorIndex, (MIN_SEED_LOOKAHEAD + 1) * SLOTS_PER_EPOCH]

	// Gloas [New in EIP7732]
	builders                     *solid.ListSSZ[*cltypes.Builder]                  // List[Builder, BUILDER_REGISTRY_LIMIT]
	nextWithdrawalBuilderIndex   uint64                                            // next_withdrawal_builder_index
	executionPayloadAvailability *solid.BitVector                                  // Bitvector[SLOTS_PER_HISTORICAL_ROOT]
	builderPendingPayments       *solid.VectorSSZ[*cltypes.BuilderPendingPayment]  // Vector[BuilderPendingPayment, 2 * SLOTS_PER_EPOCH]
	builderPendingWithdrawals    *solid.ListSSZ[*cltypes.BuilderPendingWithdrawal] // List[BuilderPendingWithdrawal, BUILDER_PENDING_WITHDRAWALS_LIMIT]
	latestBlockHash              common.Hash                                       // latest_block_hash
	payloadExpectedWithdrawals   *solid.ListSSZ[*cltypes.Withdrawal]               // List[Withdrawal, MAX_WITHDRAWALS_PER_PAYLOAD]
	ptcWindow                    *solid.VectorSSZ[solid.Uint64VectorSSZ]           // Vector[Vector[uint64, PTC_SIZE], (2 + MIN_SEED_LOOKAHEAD) * SLOTS_PER_EPOCH]

	// Heze
	validatorPQRegistrations *solid.ListSSZ[*solid.ValidatorPQRegistration] // ProgressiveList[ValidatorPQRegistration]
	builderPQRegistrations   *solid.ListSSZ[*solid.BuilderPQRegistration]   // ProgressiveList[BuilderPQRegistration]

	// Position of each validator in validatorPQRegistrations (-1 if absent); nil until the second
	// removal, because the first one scans the list. Every change of the list other than
	// RemoveValidatorPQRegistration must be followed by SetValidatorPQRegistrations, which drops
	// the index.
	validatorPQPositions []int32
	validatorPQRemoved   bool // a removal has already scanned the list

	// PQ
	validatorPreregistrations  *solid.ListSSZ[*solid.ValidatorPreregistration]
	builderPreregistrations    *solid.ListSSZ[*solid.BuilderPreregistration]
	aggregationCommitteeWindow *solid.VectorSSZ[*solid.AggregationCommittees] // Vector[AggregationCommittees, (MIN_SEED_LOOKAHEAD + 2) * SLOTS_PER_EPOCH]

	//  leaves for computing hashes
	leaves        []byte          // Pre-computed leaves.
	touchedLeaves []atomic.Uint32 // Maps each leaf to whether they were touched or not.

	// cl version
	version        clparams.StateVersion // State version
	targetBalances targetBalanceCache
	beaconConfig   *clparams.BeaconChainConfig
	events         Events

	mu sync.RWMutex
}

func New(cfg *clparams.BeaconChainConfig) *BeaconState {
	state := &BeaconState{
		beaconConfig:                 cfg,
		fork:                         &cltypes.Fork{},
		latestBlockHeader:            &cltypes.BeaconBlockHeader{},
		eth1Data:                     &cltypes.Eth1Data{},
		eth1DataVotes:                solid.NewStaticListSSZ[*cltypes.Eth1Data](int(cfg.EpochsPerEth1VotingPeriod)*int(cfg.SlotsPerEpoch), 72),
		historicalSummaries:          solid.NewStaticListSSZ[*cltypes.HistoricalSummary](int(cfg.HistoricalRootsLimit), 64),
		currentSyncCommittee:         solid.NewSyncCommitteeWithSize(int(cfg.SyncCommitteeSize)),
		nextSyncCommittee:            solid.NewSyncCommitteeWithSize(int(cfg.SyncCommitteeSize)),
		latestExecutionPayloadHeader: cltypes.NewEth1Header(clparams.Phase0Version),
		inactivityScores:             solid.NewUint64ListSSZ(int(cfg.ValidatorRegistryLimit)),
		balances:                     solid.NewUint64ListSSZ(int(cfg.ValidatorRegistryLimit)),
		previousEpochParticipation:   solid.NewParticipationBitList(0, int(cfg.ValidatorRegistryLimit)),
		currentEpochParticipation:    solid.NewParticipationBitList(0, int(cfg.ValidatorRegistryLimit)),
		slashings:                    solid.NewUint64VectorSSZ(int(cfg.EpochsPerSlashingsVector)),
		currentEpochAttestations:     solid.NewDynamicListSSZ[*solid.PendingAttestation](int(cfg.CurrentEpochAttestationsLength())),
		previousEpochAttestations:    solid.NewDynamicListSSZ[*solid.PendingAttestation](int(cfg.PreviousEpochAttestationsLength())),
		historicalRoots:              solid.NewHashList(int(cfg.HistoricalRootsLimit)),
		blockRoots:                   solid.NewHashVector(int(cfg.SlotsPerHistoricalRoot)),
		stateRoots:                   solid.NewHashVector(int(cfg.SlotsPerHistoricalRoot)),
		randaoMixes:                  solid.NewHashVector(int(cfg.EpochsPerHistoricalVector)),
		validators:                   solid.NewValidatorSet(int(cfg.ValidatorRegistryLimit)),
		leaves:                       make([]byte, StateLeafSizeLatest*32),
		pendingDeposits:              solid.NewPendingDepositList(cfg),
		pendingPartialWithdrawals:    solid.NewPendingWithdrawalList(cfg),
		pendingConsolidations:        solid.NewPendingConsolidationList(cfg),
		proposerLookahead:            solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch)),
		// gloas
		latestExecutionPayloadBid:    &cltypes.ExecutionPayloadBid{},
		builders:                     solid.NewStaticListSSZ[*cltypes.Builder](int(cfg.BuilderRegistryLimit), new(cltypes.Builder).EncodingSizeSSZ()),
		nextWithdrawalBuilderIndex:   0,
		executionPayloadAvailability: solid.NewBitVector(int(cfg.SlotsPerHistoricalRoot)),
		builderPendingPayments:       solid.NewVectorSSZ[*cltypes.BuilderPendingPayment](int(2 * cfg.SlotsPerEpoch)),
		builderPendingWithdrawals:    solid.NewStaticListSSZ[*cltypes.BuilderPendingWithdrawal](int(cfg.BuilderPendingWithdrawalsLimit), new(cltypes.BuilderPendingWithdrawal).EncodingSizeSSZ()),
		latestBlockHash:              common.Hash{},
		payloadExpectedWithdrawals:   solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), new(cltypes.Withdrawal).EncodingSizeSSZ()),
		// heze
		validatorPQRegistrations: solid.NewValidatorPQRegistrationList(cfg.ValidatorRegistryLimit),
		builderPQRegistrations:   solid.NewBuilderPQRegistrationList(cfg.BuilderRegistryLimit),
	}
	state.ptcWindow = state.newPtcWindow(state.version)
	state.allocatePQFields()
	state.init()
	return state
}

func (b *BeaconState) newPtcWindow(version clparams.StateVersion) *solid.VectorSSZ[solid.Uint64VectorSSZ] {
	cfg := b.beaconConfig
	return solid.NewUint64VectorOfVectors(int((2+cfg.MinSeedLookahead)*cfg.SlotsPerEpoch), int(cfg.PtcSizeForVersion(version)))
}

func (b *BeaconState) allocatePQFields() {
	b.validatorPreregistrations = solid.NewStaticProgressiveListSSZ[*solid.ValidatorPreregistration](clparams.PreregistrationsLimit, new(solid.ValidatorPreregistration).EncodingSizeSSZ())
	b.builderPreregistrations = solid.NewStaticProgressiveListSSZ[*solid.BuilderPreregistration](clparams.PreregistrationsLimit, new(solid.BuilderPreregistration).EncodingSizeSSZ())
	b.aggregationCommitteeWindow = solid.NewAggregationCommitteeWindow(int((b.beaconConfig.MinSeedLookahead + 2) * b.beaconConfig.SlotsPerEpoch))
}

func (b *BeaconState) SetValidatorSet(validatorSet *solid.ValidatorSet) {
	validatorSet.SetProgressiveHashing(b.version >= clparams.GloasVersion)
	b.validators = validatorSet
	b.invalidateTargetBalances()
}

func (b *BeaconState) init() {
	clear(b.leaves)
	b.touchedLeaves = make([]atomic.Uint32, StateLeafSizeLatest)
}

func (b *BeaconState) MarshalJSON() ([]byte, error) {
	obj := map[string]any{
		"genesis_time":                  strconv.FormatInt(int64(b.genesisTime), 10),
		"genesis_validators_root":       b.genesisValidatorsRoot,
		"slot":                          strconv.FormatInt(int64(b.slot), 10),
		"fork":                          b.fork,
		"latest_block_header":           b.latestBlockHeader,
		"block_roots":                   b.blockRoots,
		"state_roots":                   b.stateRoots,
		"historical_roots":              b.historicalRoots,
		"eth1_data":                     b.eth1Data,
		"eth1_data_votes":               b.eth1DataVotes,
		"eth1_deposit_index":            strconv.FormatInt(int64(b.eth1DepositIndex), 10),
		"validators":                    b.validators,
		"balances":                      b.balances,
		"randao_mixes":                  b.randaoMixes,
		"slashings":                     b.slashings,
		"previous_epoch_participation":  b.previousEpochParticipation,
		"current_epoch_participation":   b.currentEpochParticipation,
		"justification_bits":            b.justificationBits,
		"previous_justified_checkpoint": b.previousJustifiedCheckpoint,
		"current_justified_checkpoint":  b.currentJustifiedCheckpoint,
		"finalized_checkpoint":          b.finalizedCheckpoint,
	}
	if b.version == clparams.Phase0Version {
		obj["previous_epoch_attestations"] = b.previousEpochAttestations
		obj["current_epoch_attestations"] = b.currentEpochAttestations
	}

	if b.version >= clparams.AltairVersion {
		obj["inactivity_scores"] = b.inactivityScores
		if b.version.HasSyncCommittee() {
			obj["current_sync_committee"] = b.currentSyncCommittee
			obj["next_sync_committee"] = b.nextSyncCommittee
		}
	}
	if b.version >= clparams.BellatrixVersion {
		obj["latest_execution_payload_header"] = b.latestExecutionPayloadHeader
	}
	if b.version >= clparams.CapellaVersion {
		obj["next_withdrawal_index"] = strconv.FormatInt(int64(b.nextWithdrawalIndex), 10)
		obj["next_withdrawal_validator_index"] = strconv.FormatInt(int64(b.nextWithdrawalValidatorIndex), 10)
		obj["historical_summaries"] = b.historicalSummaries
	}
	if b.version >= clparams.ElectraVersion {
		obj["deposit_requests_start_index"] = strconv.FormatInt(int64(b.depositRequestsStartIndex), 10)
		obj["deposit_balance_to_consume"] = strconv.FormatInt(int64(b.depositBalanceToConsume), 10)
		obj["exit_balance_to_consume"] = strconv.FormatInt(int64(b.exitBalanceToConsume), 10)
		obj["earliest_exit_epoch"] = strconv.FormatInt(int64(b.earliestExitEpoch), 10)
		obj["consolidation_balance_to_consume"] = strconv.FormatInt(int64(b.consolidationBalanceToConsume), 10)
		obj["earliest_consolidation_epoch"] = strconv.FormatInt(int64(b.earliestConsolidationEpoch), 10)
		obj["pending_deposits"] = b.pendingDeposits
		obj["pending_partial_withdrawals"] = b.pendingPartialWithdrawals
		obj["pending_consolidations"] = b.pendingConsolidations
	}
	if b.version >= clparams.FuluVersion {
		obj["proposer_lookahead"] = b.proposerLookahead
	}
	if b.version >= clparams.GloasVersion {
		delete(obj, "latest_execution_payload_header")
		obj["latest_execution_payload_bid"] = b.latestExecutionPayloadBid
		obj["builders"] = b.builders
		obj["next_withdrawal_builder_index"] = strconv.FormatInt(int64(b.nextWithdrawalBuilderIndex), 10)
		obj["execution_payload_availability"] = b.executionPayloadAvailability
		obj["builder_pending_payments"] = b.builderPendingPayments
		obj["builder_pending_withdrawals"] = b.builderPendingWithdrawals
		obj["latest_block_hash"] = b.latestBlockHash
		obj["payload_expected_withdrawals"] = b.payloadExpectedWithdrawals
		obj["ptc_window"] = b.ptcWindow
	}
	if b.version >= clparams.PQVersion {
		delete(obj, "current_sync_committee")
		delete(obj, "next_sync_committee")
		obj["validator_preregistrations"] = b.validatorPreregistrations
		obj["builder_preregistrations"] = b.builderPreregistrations
		obj["aggregation_committee_window"] = b.aggregationCommitteeWindow
	}
	if b.version.IsHezeLineage() {
		for _, removed := range []string{"eth1_data", "eth1_data_votes", "eth1_deposit_index", "deposit_requests_start_index"} {
			delete(obj, removed)
		}
	}
	if b.version == clparams.HezeVersion {
		obj["validator_pq_registrations"] = b.validatorPQRegistrations
		obj["builder_pq_registrations"] = b.builderPQRegistrations
	}
	return json.Marshal(obj)
}

// Get validators field
func (b *BeaconState) Validators() *solid.ValidatorSet {
	return b.validators
}

func (b *BeaconState) SetEvents(events Events) {
	b.events = events
}

func (b *BeaconState) HistoricalSummariesLength() uint64 {
	return uint64(b.historicalSummaries.Len())
}

func (b *BeaconState) HistoricalRootsLength() uint64 {
	return uint64(b.historicalRoots.Length())
}

// RawInactivityScores appends the SSZ encoding of the inactivity scores to dst.
func (b *BeaconState) RawInactivityScores(dst []byte) []byte {
	out, _ := b.inactivityScores.EncodeSSZ(dst)
	return out
}

// RawBalances appends the SSZ encoding of the balances to dst.
func (b *BeaconState) RawBalances(dst []byte) []byte {
	out, _ := b.balances.EncodeSSZ(dst)
	return out
}

func (b *BeaconState) RawPreviousEpochParticipation() []byte {
	return b.previousEpochParticipation.Bytes()
}

func (b *BeaconState) RawCurrentEpochParticipation() []byte {
	return b.currentEpochParticipation.Bytes()
}

func (b *BeaconState) HistoricalRoot(index int) common.Hash {
	return b.historicalRoots.Get(index)
}

func (b *BeaconState) HistoricalSummary(index int) *cltypes.HistoricalSummary {
	return b.historicalSummaries.Get(index)
}

func (b *BeaconState) RawSlashings() []byte {
	return b.slashings.Bytes()
}
