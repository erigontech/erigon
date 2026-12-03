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

package handler

import (
	"bytes"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/aggregation"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	clgossip "github.com/erigontech/erigon/cl/gossip"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	gossip_mock "github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/phase1/network/subnets"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

func TestGetAttesterDutiesAdvancesThroughStall(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.ElectraVersion, clparams.FuluVersion} {
		t.Run(version.String(), func(t *testing.T) {
			h, store, headState, headRoot := newRealAttesterDutiesHandler(t, version)
			headEpoch := state.Epoch(headState)
			targetEpoch := headEpoch + 3
			setDutiesClockEpoch(h, targetEpoch)
			store.MarkStallObserved(h.ethClock.GetCurrentSlot(), store.HighestSeen())

			path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(targetEpoch, 10)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`["0","1","2"]`))
			req.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			h.mux.ServeHTTP(recorder, req)
			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

			var response struct {
				Data          []attesterDutyResponse `json:"data"`
				DependentRoot common.Hash            `json:"dependent_root"`
			}
			require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
			require.Equal(t, headRoot, response.DependentRoot)

			expectedState, err := headState.Copy()
			require.NoError(t, err)
			targetSlot := targetEpoch * h.beaconChainCfg.SlotsPerEpoch
			require.NoError(t, transition.DefaultMachine.ProcessSlots(expectedState, targetSlot))
			expected := make(map[[2]uint64]attesterDutyResponse)
			for slot := targetSlot; slot < targetSlot+h.beaconChainCfg.SlotsPerEpoch; slot++ {
				committeeCount := expectedState.CommitteeCount(targetEpoch)
				for committeeIndex := range committeeCount {
					committee, err := expectedState.GetBeaconCommitee(slot, committeeIndex)
					require.NoError(t, err)
					for position, validatorIndex := range committee {
						if validatorIndex > 2 {
							continue
						}
						pubkey, err := expectedState.ValidatorPublicKey(int(validatorIndex))
						require.NoError(t, err)
						expected[[2]uint64{slot, uint64(validatorIndex)}] = attesterDutyResponse{
							Pubkey:                  pubkey,
							ValidatorIndex:          uint64(validatorIndex),
							CommitteeIndex:          committeeIndex,
							CommitteeLength:         uint64(len(committee)),
							ValidatorCommitteeIndex: uint64(position),
							CommitteesAtSlot:        committeeCount,
							Slot:                    slot,
						}
					}
				}
			}
			require.Len(t, response.Data, len(expected))
			for _, duty := range response.Data {
				require.Equal(t, expected[[2]uint64{duty.Slot, duty.ValidatorIndex}], duty)
			}
		})
	}
}

func newRealAttesterDutiesHandler(t *testing.T, version clparams.StateVersion) (*ApiHandler, *forkchoice.ForkChoiceStore, *state.CachingBeaconState, common.Hash) {
	return newRealAttesterDutiesHandlerWithSetup(t, version, nil)
}

func newRealAttesterDutiesHandlerWithSetup(
	t *testing.T,
	version clparams.StateVersion,
	setup func(*state.CachingBeaconState, *clparams.BeaconChainConfig),
) (*ApiHandler, *forkchoice.ForkChoiceStore, *state.CachingBeaconState, common.Hash) {
	t.Helper()
	_, _, _, _, headState, handler, _, syncedValue, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	manager, ok := syncedValue.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	if version == clparams.FuluVersion {
		handler.beaconChainCfg.FuluForkEpoch = state.Epoch(headState) + 1
		handler.beaconChainCfg.InitializeForkSchedule()
		fuluHead, err := headState.Copy()
		require.NoError(t, err)
		require.NoError(t, fuluHead.UpgradeToFulu())
		headState = fuluHead
		require.NoError(t, manager.OnHeadState(headState))
	}
	if setup != nil {
		setup(headState, handler.beaconChainCfg)
	}
	headRoot := manager.HeadRoot()
	if setup != nil {
		var err error
		headRoot, err = headState.BlockRoot()
		require.NoError(t, err)
		require.NoError(t, manager.OnHeadStateWithBlockRoot(headState, headRoot))
	}
	graph, err := fork_graph.NewForkGraphDisk(headState, manager, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(
		handler.ethClock,
		headState,
		nil,
		handler.operationsPool,
		graph,
		beaconevents.NewEventEmitter(),
		manager,
		nil,
		public_keys_registry.NewInMemoryPublicKeysRegistry(),
		handler.validatorParams,
		false,
		nil,
	)
	require.NoError(t, err)
	store.SetSynced(true)
	handler.forkchoiceStore = store
	return handler, store, headState, headRoot
}

func TestGetAttesterDutiesStallHorizon(t *testing.T) {
	for _, warm := range []bool{false, true} {
		t.Run(map[bool]string{false: "cold", true: "warm"}[warm], func(t *testing.T) {
			h, store, headState, headRoot := newRealAttesterDutiesHandler(t, clparams.ElectraVersion)
			horizon := forkchoice.StallHorizonEpoch(headState.Slot(), h.beaconChainCfg)
			setDutiesClockEpoch(h, horizon+1)
			store.MarkStallObserved(h.ethClock.GetCurrentSlot(), store.HighestSeen())
			if warm {
				_, _, err := store.TargetBeaconCommittee(solid.Checkpoint{Epoch: horizon, Root: headRoot}, horizon*h.beaconChainCfg.SlotsPerEpoch, 0, nil)
				require.NoError(t, err)
			}

			path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(horizon+1, 10)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`["0"]`))
			req.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			h.mux.ServeHTTP(recorder, req)
			require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
		})
	}
}

func TestGetAttesterDutiesEmptyValidatorListUsesStallGate(t *testing.T) {
	h, store, headState, _ := newRealAttesterDutiesHandler(t, clparams.ElectraVersion)
	targetEpoch := state.Epoch(headState) + 3
	setDutiesClockEpoch(h, targetEpoch)

	path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(targetEpoch, 10)
	request := func() *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`[]`))
		req.Header.Set("Content-Type", "application/json")
		recorder := httptest.NewRecorder()
		h.mux.ServeHTTP(recorder, req)
		return recorder
	}

	recorder := request()
	require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
	store.MarkStallObserved(h.ethClock.GetCurrentSlot(), store.HighestSeen())
	recorder = request()
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestGetAttesterDutiesStallDoesNotDeadlockWithHeadPublication(t *testing.T) {
	h, store, headState, _ := newRealAttesterDutiesHandler(t, clparams.ElectraVersion)
	targetEpoch := state.Epoch(headState) + 3
	setDutiesClockEpoch(h, targetEpoch)
	store.MarkStallObserved(h.ethClock.GetCurrentSlot(), store.HighestSeen())
	nextState, err := headState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(nextState, headState.Slot()+1))

	requestDone := make(chan int, 1)
	go func() {
		path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(targetEpoch, 10)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`["0"]`))
		req.Header.Set("Content-Type", "application/json")
		recorder := httptest.NewRecorder()
		h.mux.ServeHTTP(recorder, req)
		requestDone <- recorder.Code
	}()

	publishDone := make(chan error, 1)
	go func() { publishDone <- h.syncedData.OnHeadState(nextState) }()

	select {
	case <-time.After(5 * time.Second):
		t.Fatal("attester duties request did not complete")
	case <-requestDone:
	}
	require.NoError(t, <-publishDone)
}

func TestGetAttesterDutiesHeadSeedBounds(t *testing.T) {
	_, blocks, _, _, headState, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = headState.Slot()
	headEpoch := headState.Slot() / h.beaconChainCfg.SlotsPerEpoch
	horizon := forkchoice.StallHorizonEpoch(headState.Slot(), h.beaconChainCfg)
	fcu.TargetBeaconCommitteeFn = func(target solid.Checkpoint, _, _ uint64, _ func() bool) ([]uint32, uint64, error) {
		if target.Epoch > horizon {
			return nil, 0, errors.New("target checkpoint block is too old")
		}
		return []uint32{0}, 1, nil
	}
	require.NotEqual(t, headState.GetRandaoMixes(headEpoch), headState.GetRandaoMixes(headEpoch+1))

	const validators = `["0","1","2"]`

	for _, tc := range []struct {
		name              string
		clockLead         uint64
		epochLead         uint64
		body              string
		code              int
		stallObserved     bool
		highestSeenOffset uint64
	}{
		{name: "clock_0_request_0", clockLead: 0, epochLead: 0, body: validators, code: http.StatusOK},
		{name: "clock_0_request_1", clockLead: 0, epochLead: 1, body: validators, code: http.StatusOK},
		{name: "clock_0_request_2", clockLead: 0, epochLead: 2, body: validators, code: http.StatusBadRequest},
		{name: "clock_1_request_1", clockLead: 1, epochLead: 1, body: validators, code: http.StatusOK},
		{name: "clock_1_request_2", clockLead: 1, epochLead: 2, body: validators, code: http.StatusOK},
		{name: "clock_1_request_3", clockLead: 1, epochLead: 3, body: validators, code: http.StatusBadRequest},
		{name: "clock_2_request_2", clockLead: 2, epochLead: 2, body: validators, code: http.StatusOK},
		{name: "clock_2_request_3", clockLead: 2, epochLead: 3, body: validators, code: http.StatusServiceUnavailable},
		{name: "clock_2_request_3_stall", clockLead: 2, epochLead: 3, body: `[]`, code: http.StatusOK, stallObserved: true},
		{name: "clock_2_request_3_seen_newer", clockLead: 2, epochLead: 3, body: `[]`, code: http.StatusServiceUnavailable, stallObserved: true, highestSeenOffset: 1},
		{name: "clock_2_request_4", clockLead: 2, epochLead: 4, body: validators, code: http.StatusBadRequest},
		{name: "beyond_old_head_cap", clockLead: 32, epochLead: 33, body: `["0"]`, code: http.StatusServiceUnavailable},
		{name: "beyond_old_head_cap_stall", clockLead: 32, epochLead: 33, body: `[]`, code: http.StatusServiceUnavailable, stallObserved: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clockEpoch := headEpoch + tc.clockLead
			setDutiesClockEpoch(h, clockEpoch)
			fcu.StallObservedVal = tc.stallObserved
			fcu.HighestSeenVal = headState.Slot() + tc.highestSeenOffset
			require.Equal(t, clockEpoch, h.ethClock.GetCurrentEpoch())
			path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(headEpoch+tc.epochLead, 10)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			h.mux.ServeHTTP(recorder, req)
			require.Equal(t, tc.code, recorder.Code, recorder.Body.String())
		})
	}
}

func TestGetAttesterDutiesUsesCurrentEpochAtCheckpointFloor(t *testing.T) {
	db, _, _, _, anchor, h, _, manager, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return state_accessors.SetStateProcessingProgress(tx, 0)
	}))

	const epoch = 2
	cfg := h.beaconChainCfg
	epochSlot := uint64(epoch) * cfg.SlotsPerEpoch
	floor := epochSlot + 1
	fcu.LowestAvailableSlotVal = &floor
	require.NoError(t, anchor.SetSlot(floor))
	dependentRoot := common.Hash{0x42}
	require.NoError(t, anchor.SetBlockRootAt(int(cfg.SlotsPerEpoch-1), dependentRoot))
	require.NoError(t, manager.OnHeadStateWithBlockRoot(anchor, common.Hash{0x43}))
	setDutiesClockEpoch(h, epoch)

	path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(epoch, 10)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`["0"]`))
	recorder := httptest.NewRecorder()
	h.mux.ServeHTTP(recorder, req)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var response struct {
		Data          []attesterDutyResponse `json:"data"`
		DependentRoot common.Hash            `json:"dependent_root"`
	}
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
	require.Equal(t, dependentRoot, response.DependentRoot)
	require.Len(t, response.Data, 1)
	require.Zero(t, response.Data[0].ValidatorIndex)
	require.GreaterOrEqual(t, response.Data[0].Slot, epochSlot)
	require.Less(t, response.Data[0].Slot, epochSlot+cfg.SlotsPerEpoch)
}

func setDutiesClockEpoch(h *ApiHandler, epoch uint64) {
	cfg := h.beaconChainCfg
	h.ethClock = eth_clock.NewEthereumClockWithNow(0, common.Hash{}, cfg, func() time.Time {
		return time.Unix(int64(epoch*cfg.SlotsPerEpoch*cfg.SecondsPerSlot), 0)
	})
}

func TestGetAttesterDutiesStallUnknownIndex(t *testing.T) {
	h, store, head, _ := newRealAttesterDutiesHandler(t, clparams.ElectraVersion)
	headEpoch := state.Epoch(head)
	setDutiesClockEpoch(h, headEpoch+3)
	store.MarkStallObserved(h.ethClock.GetCurrentSlot(), store.HighestSeen())

	active := head.GetActiveValidatorsIndices(headEpoch + 2)
	require.NotEmpty(t, active)
	known := uint64(active[0])
	body := `["` + strconv.FormatUint(known, 10) + `","` + strconv.Itoa(head.ValidatorLength()) + `"]`
	for _, epoch := range []uint64{headEpoch + 2, headEpoch + 3} {
		path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(epoch, 10)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("epoch %d, indices %s: want 200 with the known duty, got %d %s", epoch, body, rec.Code, rec.Body)
		}
		var response struct {
			Data []attesterDutyResponse `json:"data"`
		}
		require.NoError(t, json.NewDecoder(rec.Body).Decode(&response))
		require.Len(t, response.Data, 1)
		require.Equal(t, known, response.Data[0].ValidatorIndex)
	}
}

func TestAttesterDutiesAndPoolGossipUseTargetCommittee(t *testing.T) {
	h, store, headState, headRoot := newRealAttesterDutiesHandlerWithSetup(t, clparams.ElectraVersion, func(head *state.CachingBeaconState, cfg *clparams.BeaconChainConfig) {
		stateConfig := head.BeaconConfig()
		previousTargetCommitteeSize := stateConfig.TargetCommitteeSize
		previousMaxSeedLookahead := stateConfig.MaxSeedLookahead
		t.Cleanup(func() {
			stateConfig.TargetCommitteeSize = previousTargetCommitteeSize
			stateConfig.MaxSeedLookahead = previousMaxSeedLookahead
		})
		stateConfig.TargetCommitteeSize = 1
		stateConfig.MaxSeedLookahead = 1
		cfg.TargetCommitteeSize = 1
		cfg.MaxSeedLookahead = 1
		for range 12 {
			index := head.ValidatorLength()
			keyBytes := new(big.Int).SetUint64(uint64(index + 1)).FillBytes(make([]byte, 32))
			key, err := bls.NewPrivateKeyFromBytes(keyBytes)
			require.NoError(t, err)
			validator := solid.NewValidatorFromParameters(
				common.Bytes48(bls.CompressPublicKey(key.PublicKey())),
				common.Hash{}, stateConfig.MaxEffectiveBalance, false, 0, stateConfig.FarFutureEpoch,
				stateConfig.FarFutureEpoch, stateConfig.FarFutureEpoch,
			)
			require.NoError(t, head.AddValidator(validator, stateConfig.MaxEffectiveBalance))
		}
	})
	headEpoch := state.Epoch(headState)
	targetEpoch := headEpoch + 3
	targetSlot := targetEpoch * h.beaconChainCfg.SlotsPerEpoch
	currentSlot := targetSlot + h.beaconChainCfg.SlotsPerEpoch - 1
	genesisTime, genesisRoot := testGenesisClock()
	h.ethClock = eth_clock.NewEthereumClockWithNow(genesisTime, genesisRoot, h.beaconChainCfg, func() time.Time {
		return time.Unix(int64(genesisTime+currentSlot*h.beaconChainCfg.SecondsPerSlot), 0)
	})
	store.MarkStallObserved(h.ethClock.GetCurrentSlot(), store.HighestSeen())

	attestationSlot := targetSlot + 1
	advanced, err := headState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(advanced, targetSlot))
	committee, err := advanced.GetBeaconCommitee(attestationSlot, 0)
	require.NoError(t, err)
	require.NotEmpty(t, committee)
	validatorIndex := uint64(committee[0])
	requestBody := `["` + strconv.FormatUint(validatorIndex, 10) + `"]`
	path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(targetEpoch, 10)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(requestBody))
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	h.mux.ServeHTTP(recorder, req)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

	var duties struct {
		Data []attesterDutyResponse `json:"data"`
	}
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&duties))
	require.Len(t, duties.Data, 1, recorder.Body.String())
	duty := duties.Data[0]
	require.Equal(t, validatorIndex, duty.ValidatorIndex)

	committeeCount := advanced.CommitteeCount(targetEpoch)
	require.NotEqual(t, headState.CommitteeCount(targetEpoch), committeeCount)
	require.Equal(t, attestationSlot, duty.Slot)
	require.Zero(t, duty.CommitteeIndex)
	require.Zero(t, duty.ValidatorCommitteeIndex)
	require.Equal(t, uint64(len(committee)), duty.CommitteeLength)
	require.Equal(t, committeeCount, duty.CommitteesAtSlot)

	attestation := &solid.SingleAttestation{
		CommitteeIndex: duty.CommitteeIndex,
		AttesterIndex:  duty.ValidatorIndex,
		Data: &solid.AttestationData{
			Slot:            duty.Slot,
			CommitteeIndex:  duty.CommitteeIndex,
			BeaconBlockRoot: headRoot,
			Source:          store.FinalizedCheckpoint(),
			Target:          solid.Checkpoint{Epoch: targetEpoch, Root: headRoot},
		},
	}
	domain, err := fork.ComputeDomainAtEpoch(h.beaconChainCfg, h.beaconChainCfg.DomainBeaconAttester, targetEpoch, headState.GenesisValidatorsRoot())
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(attestation.Data, domain)
	require.NoError(t, err)
	keyBytes := new(big.Int).SetUint64(validatorIndex + 1).FillBytes(make([]byte, 32))
	key, err := bls.NewPrivateKeyFromBytes(keyBytes)
	require.NoError(t, err)
	require.Equal(t, duty.Pubkey, common.Bytes48(bls.CompressPublicKey(key.PublicKey())))
	copy(attestation.Signature[:], key.Sign(signingRoot[:]).Bytes())

	netCfg := clparams.NetworkConfigs[chainspec.MainnetChainID]
	h.netConfig = &netCfg
	aggregationPool := aggregation.NewAggregationPool(t.Context(), h.beaconChainCfg, &netCfg, h.ethClock)
	h.attestationService = services.NewAttestationService(
		t.Context(), store, aggregationPool, h.ethClock, h.syncedData, h.beaconChainCfg,
		&netCfg, beaconevents.NewEventEmitter(), services.NewBatchSignatureVerifier(t.Context(), nil),
	)
	expectedSubnet := subnets.ComputeSubnetForAttestation(
		committeeCount, duty.Slot, duty.CommitteeIndex, h.beaconChainCfg.SlotsPerEpoch, netCfg.AttestationSubnetCount,
	)
	ctrl := gomock.NewController(t)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), clgossip.TopicNameBeaconAttestation(expectedSubnet), gomock.Any()).Return(nil).Times(1)
	h.gossipManager = gossipManager

	body, err := json.Marshal([]*solid.SingleAttestation{attestation})
	require.NoError(t, err)
	req = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/pool/attestations", bytes.NewReader(body))
	req.Header.Set("Eth-Consensus-Version", clparams.ElectraVersion.String())
	recorder = httptest.NewRecorder()
	h.PostEthV2BeaconPoolAttestations(recorder, req)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Empty(t, recorder.Body.String())
}
