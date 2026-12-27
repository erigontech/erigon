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
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"math/big"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goethkzg "github.com/crate-crypto/go-eth-kzg"
	"github.com/go-chi/chi/v5"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	blst "github.com/supranational/blst/bindings/go"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	builder_mock "github.com/erigontech/erigon/cl/beacon/builder/mock_services"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	sync_mock_services "github.com/erigontech/erigon/cl/beacon/synced_data/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/devgenesis"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	peerdasutils "github.com/erigontech/erigon/cl/das/utils"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	blob_storage_mock "github.com/erigontech/erigon/cl/persistence/blob_storage/mock_services"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	forkchoice_mock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	gossip_mock "github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	mock_services "github.com/erigontech/erigon/cl/phase1/network/services/mock_services"
	"github.com/erigontech/erigon/cl/pool"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
)

func TestGetPayloadAttestationDataAcceptsCanonicalSlotQuery(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 2, 2, 2, 2, 2
	fcu.HeadSlotVal = 64
	fcu.HeadVal = common.HexToHash("0x1234")

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/validator/payload_attestation_data?slot=64", http.NoBody)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Equal(t, "gloas", recorder.Header().Get("Eth-Consensus-Version"))
	require.Contains(t, recorder.Body.String(), `"slot":"64"`)
}

func TestPayloadAttestationResponsesUseForkOfSlot(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := *handler.beaconChainCfg
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0, 0, 0, 0
	cfg.GloasForkEpoch = 1
	cfg.HezeForkEpoch = 2
	handler.beaconChainCfg = &cfg
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetSlotTime(gomock.Any()).Return(time.Now()).AnyTimes()
	clock.EXPECT().GetCurrentEpoch().Return(uint64(2)).AnyTimes()
	handler.ethClock = clock

	get := func(path string) string {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody))
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		var body struct {
			Version string `json:"version"`
		}
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
		require.Equal(t, recorder.Header().Get("Eth-Consensus-Version"), body.Version)
		return body.Version
	}
	for slot, want := range map[uint64]string{cfg.SlotsPerEpoch*2 - 1: "gloas", cfg.SlotsPerEpoch * 2: "heze"} {
		fcu.HeadSlotVal = slot
		require.Equal(t, want, get(fmt.Sprintf("/eth/v1/validator/payload_attestation_data?slot=%d", slot)))
	}

	const poolPath = "/eth/v1/beacon/pool/payload_attestations"
	for _, epbsPool := range []*pool.EpbsPool{nil, pool.NewEpbsPool()} {
		handler.epbsPool = epbsPool
		require.Equal(t, "heze", get(poolPath))
		require.Equal(t, "gloas", get(fmt.Sprintf("%s?slot=%d", poolPath, cfg.SlotsPerEpoch*2-1)))
		require.Equal(t, "gloas", get(poolPath+"?slot=0"))
	}
}

func TestPayloadAttestationPoolResponseUsesHezeForkOfAggregatedSlot(t *testing.T) {
	_, _, _, _, postState, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	previousPostStateForkEpoch := postState.BeaconConfig().GloasForkEpoch
	t.Cleanup(func() { postState.BeaconConfig().GloasForkEpoch = previousPostStateForkEpoch })
	postState.BeaconConfig().GloasForkEpoch = 0
	postState.SetVersion(clparams.GloasVersion)
	slotsPerEpoch := handler.beaconChainCfg.SlotsPerEpoch
	ptcWindow := solid.NewUint64VectorOfVectors(
		int((2+handler.beaconChainCfg.MinSeedLookahead)*slotsPerEpoch),
		int(handler.beaconChainCfg.PtcSize),
	)
	ptcWindow.Get(int(slotsPerEpoch)).Set(0, 3)
	postState.SetPtcWindow(ptcWindow)
	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(postState, common.Hash{0x42}))

	epoch := state.Epoch(postState)
	cfg := *handler.beaconChainCfg
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0, 0, 0, 0
	cfg.GloasForkEpoch = 0
	cfg.HezeForkEpoch = epoch
	handler.beaconChainCfg = &cfg
	handler.epbsPool = pool.NewEpbsPool()
	slot := epoch * slotsPerEpoch
	vote := newTestPayloadAttestationMessage(t, 3, common.Hash{0x01})
	vote.Data.Slot = slot
	handler.epbsPool.PayloadAttestations.Add(pool.PayloadAttestationKey{Slot: slot, ValidatorIndex: 3}, vote)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		fmt.Sprintf("/eth/v1/beacon/pool/payload_attestations?slot=%d", slot), http.NoBody))

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var body struct {
		Version string            `json:"version"`
		Data    []json.RawMessage `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
	require.Equal(t, "heze", body.Version)
	require.Len(t, body.Data, 1)
}

func TestPayloadAttestationPoolIsEmptyAtIzar(t *testing.T) {
	_, _, _, _, postState, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	previousPostStateForkEpoch := postState.BeaconConfig().GloasForkEpoch
	t.Cleanup(func() { postState.BeaconConfig().GloasForkEpoch = previousPostStateForkEpoch })
	postState.BeaconConfig().GloasForkEpoch = 0
	postState.SetVersion(clparams.GloasVersion)
	slotsPerEpoch := handler.beaconChainCfg.SlotsPerEpoch
	ptcWindow := solid.NewUint64VectorOfVectors(
		int((2+handler.beaconChainCfg.MinSeedLookahead)*slotsPerEpoch),
		int(handler.beaconChainCfg.PtcSize),
	)
	ptcWindow.Get(int(slotsPerEpoch)).Set(0, 3)
	postState.SetPtcWindow(ptcWindow)
	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(postState, common.Hash{0x42}))

	epoch := state.Epoch(postState)
	cfg := *handler.beaconChainCfg
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0, 0, 0, 0
	cfg.GloasForkEpoch, cfg.HezeForkEpoch = 0, 0
	cfg.IzarForkEpoch = epoch
	handler.beaconChainCfg = &cfg
	handler.epbsPool = pool.NewEpbsPool()
	slot := epoch * slotsPerEpoch
	vote := newTestPayloadAttestationMessage(t, 3, common.Hash{0x01})
	vote.Data.Slot = slot
	handler.epbsPool.PayloadAttestations.Add(pool.PayloadAttestationKey{Slot: slot, ValidatorIndex: 3}, vote)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		fmt.Sprintf("/eth/v1/beacon/pool/payload_attestations?slot=%d", slot), http.NoBody))

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var body struct {
		Version string            `json:"version"`
		Data    []json.RawMessage `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
	require.Equal(t, "izar", body.Version)
	require.Empty(t, body.Data)
}

func TestPostGloasRequestsAcceptLaterConsensusVersion(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.epbsPool = pool.NewEpbsPool()
	handler.builderClient = builder_mock.NewMockBuilderClient(gomock.NewController(t))
	preferences := fmt.Sprintf(`[{"message":{"proposal_slot":"%d"}}]`, handler.ethClock.GetCurrentSlot()+4)
	for path, body := range map[string]string{
		"/eth/v1/beacon/pool/payload_attestations": `[]`,
		"/eth/v1/validator/proposer_preferences":   preferences,
		"/eth/v1/validator/builder_preferences":    `[]`,
	} {
		for version, want := range map[string]int{
			"": http.StatusBadRequest, "fulu": http.StatusBadRequest, "unknown": http.StatusBadRequest,
			"gloas": http.StatusOK, "heze": http.StatusOK,
		} {
			t.Run(path+"/"+version, func(t *testing.T) {
				request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set("Eth-Consensus-Version", version)
				recorder := httptest.NewRecorder()
				handler.ServeHTTP(recorder, request)
				require.Equal(t, want, recorder.Code, recorder.Body.String())
			})
		}
	}
}

func TestPostPtcDutiesDeduplicatesRepeatedCommitteeSeats(t *testing.T) {
	_, _, _, _, postState, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0
	previousPostStateForkEpoch := postState.BeaconConfig().GloasForkEpoch
	t.Cleanup(func() { postState.BeaconConfig().GloasForkEpoch = previousPostStateForkEpoch })
	postState.BeaconConfig().GloasForkEpoch = 0
	postState.SetVersion(clparams.GloasVersion)

	slotsPerEpoch := handler.beaconChainCfg.SlotsPerEpoch
	ptcWindow := solid.NewUint64VectorOfVectors(
		int((2+handler.beaconChainCfg.MinSeedLookahead)*slotsPerEpoch),
		int(handler.beaconChainCfg.PtcSize),
	)
	ptcWindow.Get(int(slotsPerEpoch)).Set(0, 3)
	secondSlotPTC := ptcWindow.Get(int(slotsPerEpoch + 1))
	for i := 0; i < secondSlotPTC.Length(); i++ {
		secondSlotPTC.Set(i, 1)
	}
	postState.SetPtcWindow(ptcWindow)

	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(postState, common.Hash{0x42}))

	epoch := state.Epoch(postState)
	request := httptest.NewRequestWithContext(
		t.Context(),
		http.MethodPost,
		fmt.Sprintf("/eth/v1/validator/duties/ptc/%d", epoch),
		strings.NewReader(`["0","2","3"]`),
	)
	recorder := httptest.NewRecorder()
	handler.mux.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var response struct {
		Data []ptcDutyResponse `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))

	startSlot := epoch * slotsPerEpoch
	expected := make(map[[2]uint64]struct{}, slotsPerEpoch)
	for slotOffset := range slotsPerEpoch {
		if slotOffset != 1 {
			expected[[2]uint64{0, startSlot + slotOffset}] = struct{}{}
		}
	}
	expected[[2]uint64{3, startSlot}] = struct{}{}
	require.Len(t, response.Data, len(expected))

	seen := make(map[[2]uint64]struct{}, len(response.Data))
	for _, duty := range response.Data {
		key := [2]uint64{duty.ValidatorIndex, duty.Slot}
		require.Contains(t, expected, key)
		require.NotContains(t, seen, key)
		seen[key] = struct{}{}
	}
	require.Equal(t, expected, seen)
}

func postPtcDutiesDependentRoot(t *testing.T, handler *ApiHandler, epoch uint64) common.Hash {
	t.Helper()
	request := httptest.NewRequestWithContext(
		t.Context(),
		http.MethodPost,
		fmt.Sprintf("/eth/v1/validator/duties/ptc/%d", epoch),
		strings.NewReader(`["1"]`),
	)
	recorder := httptest.NewRecorder()
	handler.mux.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var response struct {
		DependentRoot common.Hash `json:"dependent_root"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	return response.DependentRoot
}

func newPtcDutiesHeadState(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64) *state.CachingBeaconState {
	t.Helper()
	headState := state.New(cfg)
	headState.SetVersion(clparams.GloasVersion)
	require.NoError(t, headState.SetSlot(slot))
	headState.SetPtcWindow(solid.NewUint64VectorOfVectors(
		int((2+cfg.MinSeedLookahead)*cfg.SlotsPerEpoch),
		int(cfg.PtcSize),
	))
	return headState
}

func publishPtcDutiesHead(t *testing.T, syncedData synced_data.SyncedData, headState *state.CachingBeaconState, headRoot common.Hash) {
	t.Helper()
	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(headState, headRoot))
}

func TestPostPtcDutiesDependentRootAtGloasGenesis(t *testing.T) {
	_, _, _, _, _, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0

	headState := newPtcDutiesHeadState(t, handler.beaconChainCfg, 0)
	headRoot := common.Hash{0x42}
	publishPtcDutiesHead(t, syncedData, headState, headRoot)

	for _, epoch := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("epoch_%d", epoch), func(t *testing.T) {
			require.Equal(t, headRoot, postPtcDutiesDependentRoot(t, handler, epoch))
		})
	}
}

func TestPostPtcDutiesDependentRootAtEpochOne(t *testing.T) {
	_, _, _, _, _, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0

	slotsPerEpoch := handler.beaconChainCfg.SlotsPerEpoch
	headSlot := slotsPerEpoch + 1
	headState := newPtcDutiesHeadState(t, handler.beaconChainCfg, headSlot)
	genesisRoot := common.Hash{0x51}
	nextRoot := common.Hash{0x52}
	require.NoError(t, headState.SetBlockRootAt(0, genesisRoot))
	require.NoError(t, headState.SetBlockRootAt(int(slotsPerEpoch-1), nextRoot))

	headRoot := common.Hash{0x53}
	publishPtcDutiesHead(t, syncedData, headState, headRoot)
	headEvent, err := beaconevents.BuildHeadV2Data(
		handler.beaconChainCfg,
		headState,
		headSlot,
		headRoot,
		common.Hash{0x54},
		"full",
		false,
	)
	require.NoError(t, err)
	require.Equal(t, genesisRoot, headEvent.Data.CurrentEpochDependentRoot)
	require.Equal(t, nextRoot, headEvent.Data.NextEpochDependentRoot)
	require.Equal(t, headEvent.Data.CurrentEpochDependentRoot, postPtcDutiesDependentRoot(t, handler, 1))
	require.Equal(t, headEvent.Data.NextEpochDependentRoot, postPtcDutiesDependentRoot(t, handler, 2))
}

func TestPostPtcDutiesDependentRootAtGloasForkEpochOne(t *testing.T) {
	// A Gloas head inside the fork epoch serves the fork epoch from the head state.
	_, _, _, _, _, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 1

	slotsPerEpoch := handler.beaconChainCfg.SlotsPerEpoch
	headSlot := slotsPerEpoch + 1
	headState := newPtcDutiesHeadState(t, handler.beaconChainCfg, headSlot)
	genesisRoot := common.Hash{0x61}
	lastPreForkRoot := common.Hash{0x62}
	require.NoError(t, headState.SetBlockRootAt(0, genesisRoot))
	require.NoError(t, headState.SetBlockRootAt(int(slotsPerEpoch-1), lastPreForkRoot))

	headRoot := common.Hash{0x63}
	publishPtcDutiesHead(t, syncedData, headState, headRoot)
	headEvent, err := beaconevents.BuildHeadV2Data(
		handler.beaconChainCfg,
		headState,
		headSlot,
		headRoot,
		common.Hash{0x64},
		"full",
		false,
	)
	require.NoError(t, err)
	require.Equal(t, lastPreForkRoot, headEvent.Data.NextEpochDependentRoot)
	require.Equal(t, headEvent.Data.NextEpochDependentRoot, postPtcDutiesDependentRoot(t, handler, 1))
}

func TestPostPtcDutiesDependentRootMatchesHeadV2(t *testing.T) {
	_, _, _, _, _, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0

	slotsPerEpoch := handler.beaconChainCfg.SlotsPerEpoch
	headEpoch := uint64(2)
	headSlot := headEpoch*slotsPerEpoch + 1
	headState := newPtcDutiesHeadState(t, handler.beaconChainCfg, headSlot)
	currentRoot := common.Hash{0x41}
	nextRoot := common.Hash{0x42}
	currentRootSlot := (headEpoch-1)*slotsPerEpoch - 1
	nextRootSlot := headEpoch*slotsPerEpoch - 1
	require.NoError(t, headState.SetBlockRootAt(int(currentRootSlot), currentRoot))
	require.NoError(t, headState.SetBlockRootAt(int(nextRootSlot), nextRoot))
	currentStateRoot, err := headState.GetBlockRootAtSlot(currentRootSlot)
	require.NoError(t, err)
	nextStateRoot, err := headState.GetBlockRootAtSlot(nextRootSlot)
	require.NoError(t, err)

	headRoot := common.Hash{0x43}
	publishPtcDutiesHead(t, syncedData, headState, headRoot)

	headEvent, err := beaconevents.BuildHeadV2Data(
		handler.beaconChainCfg,
		headState,
		headSlot,
		headRoot,
		common.Hash{0x44},
		"full",
		false,
	)
	require.NoError(t, err)
	require.Equal(t, currentStateRoot, headEvent.Data.CurrentEpochDependentRoot)
	require.Equal(t, nextStateRoot, headEvent.Data.NextEpochDependentRoot)

	tests := []struct {
		epoch uint64
		want  common.Hash
	}{
		{epoch: headEpoch, want: headEvent.Data.CurrentEpochDependentRoot},
		{epoch: headEpoch + 1, want: headEvent.Data.NextEpochDependentRoot},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("epoch_%d", test.epoch), func(t *testing.T) {
			require.Equal(t, test.want, postPtcDutiesDependentRoot(t, handler, test.epoch))
		})
	}
}

func TestPostPtcDutiesDependentRootUnchangedWithinEpoch(t *testing.T) {
	_, _, _, _, _, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0

	slotsPerEpoch := handler.beaconChainCfg.SlotsPerEpoch
	headEpoch := uint64(2)
	firstHeadState := newPtcDutiesHeadState(t, handler.beaconChainCfg, headEpoch*slotsPerEpoch+1)
	currentRoot := common.Hash{0x61}
	nextRoot := common.Hash{0x62}
	require.NoError(t, firstHeadState.SetBlockRootAt(int((headEpoch-1)*slotsPerEpoch-1), currentRoot))
	require.NoError(t, firstHeadState.SetBlockRootAt(int(headEpoch*slotsPerEpoch-1), nextRoot))
	publishPtcDutiesHead(t, syncedData, firstHeadState, common.Hash{0x63})

	currentBefore := postPtcDutiesDependentRoot(t, handler, headEpoch)
	nextBefore := postPtcDutiesDependentRoot(t, handler, headEpoch+1)
	require.Equal(t, currentRoot, currentBefore)
	require.Equal(t, nextRoot, nextBefore)

	secondHeadState, err := firstHeadState.Copy()
	require.NoError(t, err)
	require.NoError(t, secondHeadState.SetSlot(headEpoch*slotsPerEpoch+5))
	publishPtcDutiesHead(t, syncedData, secondHeadState, common.Hash{0x64})

	require.Equal(t, currentBefore, postPtcDutiesDependentRoot(t, handler, headEpoch))
	require.Equal(t, nextBefore, postPtcDutiesDependentRoot(t, handler, headEpoch+1))
}

type ptcForkEpochDutiesFixture struct {
	handler          *ApiHandler
	syncedData       *synced_data.SyncedDataManager
	forkEpoch        uint64
	headRoot         common.Hash
	lastPreForkRoot  common.Hash
	predictedPtc     []uint64
	advancedPtc      []uint64
	wantDuties       map[[2]uint64]struct{}
	validatorRequest string
}

func newPtcForkEpochDutiesFixture(t *testing.T, clockEpoch uint64) ptcForkEpochDutiesFixture {
	t.Helper()
	return newPtcForkEpochDutiesFixtureAt(t, clockEpoch, 1)
}

// newPtcForkEpochDutiesFixtureAt puts the head headDistance slots before the Gloas fork.
func newPtcForkEpochDutiesFixtureAt(t *testing.T, clockEpoch, headDistance uint64) ptcForkEpochDutiesFixture {
	t.Helper()
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 2
	cfg.InitializeForkSchedule()

	headState, _, err := devgenesis.BuildGenesisState("ptc-fork-epoch-duties", 64, &cfg, 1, common.Hash{0x80})
	require.NoError(t, err)
	require.Equal(t, clparams.FuluVersion, headState.Version())

	forkEpoch := cfg.GloasForkEpoch
	headSlot := forkEpoch*cfg.SlotsPerEpoch - headDistance
	require.NoError(t, transition.DefaultMachine.ProcessSlots(headState, headSlot))
	// The attester rule would read the block root at this slot.
	attesterRootSlot := forkEpoch*cfg.SlotsPerEpoch - cfg.SlotsPerEpoch - 1
	require.NoError(t, headState.SetBlockRootAt(int(attesterRootSlot), common.Hash{0x81}))

	predictedPtc, err := headState.ComputePTC(forkEpoch * cfg.SlotsPerEpoch)
	require.NoError(t, err)
	uniquePredicted := make(map[uint64]struct{})
	for _, validatorIndex := range predictedPtc {
		uniquePredicted[validatorIndex] = struct{}{}
	}
	require.Greater(t, len(uniquePredicted), 1)
	keptOne := false
	for validatorIndex := range uniquePredicted {
		if !keptOne {
			keptOne = true
			continue
		}
		require.NoError(t, headState.SetValidatorBalance(int(validatorIndex), 0))
	}
	predictedPtc, err = headState.ComputePTC(forkEpoch * cfg.SlotsPerEpoch)
	require.NoError(t, err)

	advancedState, err := headState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(advancedState, forkEpoch*cfg.SlotsPerEpoch))
	require.Equal(t, clparams.GloasVersion, advancedState.Version())
	advancedPtc, err := advancedState.GetPTC(forkEpoch * cfg.SlotsPerEpoch)
	require.NoError(t, err)
	lastPreForkRoot, err := advancedState.GetBlockRootAtSlot(forkEpoch*cfg.SlotsPerEpoch - 1)
	require.NoError(t, err)

	wantDuties := make(map[[2]uint64]struct{})
	for slot := forkEpoch * cfg.SlotsPerEpoch; slot < (forkEpoch+1)*cfg.SlotsPerEpoch; slot++ {
		ptc, err := advancedState.GetPTC(slot)
		require.NoError(t, err)
		for _, validatorIndex := range ptc {
			wantDuties[[2]uint64{validatorIndex, slot}] = struct{}{}
		}
	}
	indices := make([]string, 0, headState.ValidatorLength())
	for validatorIndex := range headState.ValidatorLength() {
		indices = append(indices, fmt.Sprintf(`"%d"`, validatorIndex))
	}

	headRoot := common.Hash{0x82}
	syncedData := synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, syncedData.OnHeadStateWithBlockRoot(headState, headRoot))
	handler.beaconChainCfg = &cfg
	handler.syncedData = syncedData
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentEpoch().Return(clockEpoch).AnyTimes()
	handler.ethClock = clock

	return ptcForkEpochDutiesFixture{
		handler:          handler,
		syncedData:       syncedData,
		forkEpoch:        forkEpoch,
		headRoot:         headRoot,
		lastPreForkRoot:  lastPreForkRoot,
		predictedPtc:     predictedPtc,
		advancedPtc:      advancedPtc,
		wantDuties:       wantDuties,
		validatorRequest: "[" + strings.Join(indices, ",") + "]",
	}
}

func (f ptcForkEpochDutiesFixture) post(t *testing.T) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
		fmt.Sprintf("/eth/v1/validator/duties/ptc/%d", f.forkEpoch), strings.NewReader(f.validatorRequest))
	recorder := httptest.NewRecorder()
	f.handler.mux.ServeHTTP(recorder, request)
	return recorder
}

func TestPostPtcDutiesForkEpochUsesAdvancedFuluState(t *testing.T) {
	fixture := newPtcForkEpochDutiesFixture(t, 2)
	require.NotEqual(t, fixture.predictedPtc, fixture.advancedPtc)

	recorder := fixture.post(t)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var response struct {
		DependentRoot common.Hash       `json:"dependent_root"`
		Data          []ptcDutyResponse `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	require.Equal(t, fixture.headRoot, response.DependentRoot)
	gotDuties := make(map[[2]uint64]struct{}, len(response.Data))
	for _, duty := range response.Data {
		gotDuties[[2]uint64{duty.ValidatorIndex, duty.Slot}] = struct{}{}
	}
	require.Equal(t, fixture.wantDuties, gotDuties)
}

func TestPostPtcDutiesForkEpochDependsOnEmptyLastPreForkSlot(t *testing.T) {
	// The last Fulu slot is empty, so the dependent root is the block root that the state holds for it.
	fixture := newPtcForkEpochDutiesFixtureAt(t, 2, 2)
	require.NotEqual(t, common.Hash{0x81}, fixture.lastPreForkRoot)
	require.Equal(t, fixture.lastPreForkRoot, postPtcDutiesDependentRoot(t, fixture.handler, fixture.forkEpoch))
}

func TestPostPtcDutiesForkEpochUnavailableBeforeClockReachesFork(t *testing.T) {
	fixture := newPtcForkEpochDutiesFixture(t, 1)

	recorder := fixture.post(t)

	require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "not available until the head reaches the Gloas fork")
}

func TestPostPtcDutiesForkEpochDoesNotMutatePublishedHead(t *testing.T) {
	fixture := newPtcForkEpochDutiesFixture(t, 2)
	var beforeRoot common.Hash
	require.NoError(t, fixture.syncedData.ViewHeadState(func(headState *state.CachingBeaconState) error {
		root, err := headState.HashSSZ()
		beforeRoot = common.Hash(root)
		return err
	}))

	recorder := fixture.post(t)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.NoError(t, fixture.syncedData.ViewHeadStateWithIdentity(func(headState *state.CachingBeaconState, headRoot common.Hash, headSlot uint64) error {
		require.Equal(t, clparams.FuluVersion, headState.Version())
		require.Equal(t, fixture.forkEpoch*headState.BeaconConfig().SlotsPerEpoch-1, headSlot)
		require.Equal(t, fixture.headRoot, headRoot)
		root, err := headState.HashSSZ()
		require.Equal(t, beforeRoot, common.Hash(root))
		return err
	}))
}

func TestGetPayloadAttestationDataUsesEnvelopeReceiptDeadline(t *testing.T) {
	const slot = uint64(64)
	slotStart := time.Unix(1_700_000_000, 0)
	payloadDue := 6 * time.Second

	tests := []struct {
		name          string
		payloadDueBps uint64
		received      time.Time
		persisted     bool
		want          bool
	}{
		{name: "accepted before data availability", received: slotStart.Add(payloadDue - time.Millisecond), want: true},
		{name: "persisted after deadline", received: slotStart.Add(payloadDue + time.Millisecond), persisted: true},
		{name: "persisted at deadline", received: slotStart.Add(payloadDue), persisted: true},
		{name: "uses configured payload due BPS", payloadDueBps: 4000, received: slotStart.Add(5 * time.Second)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			handler.beaconChainCfg.GloasForkEpoch = 0
			if test.payloadDueBps != 0 {
				handler.beaconChainCfg.PayloadDueBps = test.payloadDueBps
			}
			root := common.HexToHash("0x1234")
			fcu.HeadSlotVal = slot
			fcu.HeadVal = root
			fcu.ExecutionPayloadReceivedAt = map[common.Hash]time.Time{root: test.received}
			if test.persisted {
				fcu.Envelopes[root] = &cltypes.SignedExecutionPayloadEnvelope{}
			}

			ctrl := gomock.NewController(t)
			clock := eth_clock.NewMockEthereumClock(ctrl)
			clock.EXPECT().GetSlotTime(slot).Return(slotStart).AnyTimes()
			handler.ethClock = clock

			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/validator/payload_attestation_data?slot=64", http.NoBody)
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)

			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			var response struct {
				Data cltypes.PayloadAttestationData `json:"data"`
			}
			require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
			require.Equal(t, test.want, response.Data.PayloadPresent)
		})
	}
}

type oneBlockForkGraph struct {
	fork_graph.ForkGraph
	root  common.Hash
	block *cltypes.SignedBeaconBlock
}

func (g oneBlockForkGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	if root == g.root {
		return g.block, true
	}
	return g.ForkGraph.GetBlock(root)
}

type storeBlobDataForkchoice struct {
	*forkchoice_mock.ForkChoiceStorageMock
	store *forkchoice.ForkChoiceStore
}

func (f storeBlobDataForkchoice) IsBlobDataAvailable(slot uint64, root common.Hash) bool {
	return f.store.IsBlobDataAvailable(slot, root)
}

func TestGetPayloadAttestationDataReportsColumnsWithoutEnvelope(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	cfg.GloasForkEpoch = 0
	const slot = uint64(64)

	block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	block.Block.Slot = slot
	block.Block.Body.GetSignedExecutionPayloadBid().Message.BlobKzgCommitments.Append(new(cltypes.KZGCommitment))
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)

	columns := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), cfg, beaconevents.NewEventEmitter())
	peerDas := (&publishedColumnsFixture{handler: handler, columns: &hookedColumnStorage{DataColumnStorage: columns}}).newPeerDas(t, clparams.CaplinConfig{})

	anchor := state.New(cfg)
	anchor.SetVersion(clparams.GloasVersion)
	require.NoError(t, anchor.SetSlot(1))
	graph, err := fork_graph.NewForkGraphDisk(anchor, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(nil, anchor, nil, pool.NewOperationsPool(cfg), oneBlockForkGraph{ForkGraph: graph, root: root, block: block},
		beaconevents.NewEventEmitter(), nil, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	store.InitPeerDas(peerDas)
	handler.forkchoiceStore = storeBlobDataForkchoice{ForkChoiceStorageMock: fcu, store: store}
	fcu.HeadSlotVal = slot
	fcu.HeadVal = root

	get := func() cltypes.PayloadAttestationData {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/validator/payload_attestation_data/64", http.NoBody))
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		var response struct {
			Data cltypes.PayloadAttestationData `json:"data"`
		}
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
		return response.Data
	}
	storeColumn := func(column uint64) {
		sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion)
		sidecar.Slot, sidecar.Index, sidecar.BeaconBlockRoot = slot, column, root
		require.NoError(t, columns.WriteColumnSidecars(t.Context(), root, int64(column), sidecar))
	}

	custody, err := peerDas.StateReader().GetMyCustodyColumns()
	require.NoError(t, err)
	missing := slices.Collect(maps.Keys(custody))
	for _, column := range missing[1:] {
		storeColumn(column)
	}
	data := get()
	require.False(t, data.PayloadPresent)
	require.False(t, data.BlobDataAvailable)

	storeColumn(missing[0])
	data = get()
	require.False(t, data.PayloadPresent)
	require.True(t, data.BlobDataAvailable)
}

func TestGetPayloadAttestationDataSupportsSSZ(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 2, 2, 2, 2, 2
	fcu.HeadSlotVal = 64
	fcu.HeadVal = common.HexToHash("0x1234")

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/validator/payload_attestation_data?slot=64", http.NoBody)
	request.Header.Set("Accept", "application/octet-stream")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Equal(t, "application/octet-stream", recorder.Header().Get("Content-Type"))
	require.Equal(t, "gloas", recorder.Header().Get("Eth-Consensus-Version"))
	data := new(cltypes.PayloadAttestationData)
	require.NoError(t, data.DecodeSSZStrict(recorder.Body.Bytes(), int(clparams.GloasVersion)))
	require.Equal(t, uint64(64), data.Slot)
	require.Equal(t, fcu.HeadVal, data.BeaconBlockRoot)
}

func TestGetPayloadAttestationDataRejectsPreGloasSlot(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 2
	fcu.HeadSlotVal = 63

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/validator/payload_attestation_data?slot=63", http.NoBody)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestGetPayloadAttestationDataRejectsUnsupportedResponseType(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0
	fcu.HeadSlotVal = 64

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/validator/payload_attestation_data?slot=64", http.NoBody)
	request.Header.Set("Accept", "text/plain")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusNotAcceptable, recorder.Code, recorder.Body.String())
}

func TestGetPayloadAttestationDataReturnsNoContentWithoutSlotBlock(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0
	fcu.HeadSlotVal = 63

	for _, accept := range []string{"application/json", "application/octet-stream"} {
		t.Run(accept, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/validator/payload_attestation_data?slot=64", http.NoBody)
			request.Header.Set("Accept", accept)
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)

			require.Equal(t, http.StatusNoContent, recorder.Code, recorder.Body.String())
			require.Empty(t, recorder.Body.String())
		})
	}
}

func TestGetPayloadAttestationDataReportsSyncing(t *testing.T) {
	for _, path := range []string{
		"/eth/v1/validator/payload_attestation_data?slot=64",
		"/eth/v1/validator/payload_attestation_data?slot=invalid",
		"/eth/v1/validator/payload_attestation_data",
	} {
		t.Run(path, func(t *testing.T) {
			_, _, _, _, _, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
			handler.beaconChainCfg.GloasForkEpoch = 0
			syncedData.(*sync_mock_services.MockSyncedData).EXPECT().StateHead().Return(common.Hash{}, uint64(0), false)

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody))

			require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
		})
	}
}

// The stale-head gate answers before a gated endpoint reads the head, so the selected-head
// lookup keeps its own test for a missing head state.
func TestGetSelectedHeadReportsAMissingHeadStateAsUnavailable(t *testing.T) {
	_, _, _, _, _, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	handler.enableMemoizedHeadState = true
	syncedData.(*sync_mock_services.MockSyncedData).EXPECT().StateHead().Return(common.Hash{}, uint64(0), false)

	_, _, statusCode, err := handler.getSelectedHead()

	require.Error(t, err)
	require.Equal(t, http.StatusServiceUnavailable, statusCode)
}

func TestGetPayloadAttestationDataRejectsInvalidCanonicalSlotQuery(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0

	for _, path := range []string{
		"/eth/v1/validator/payload_attestation_data",
		"/eth/v1/validator/payload_attestation_data?slot=",
		"/eth/v1/validator/payload_attestation_data?slot=64&slot=64",
		"/eth/v1/validator/payload_attestation_data?slot=invalid",
		"/eth/v1/validator/payload_attestation_data?slot=18446744073709551616",
	} {
		t.Run(path, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody))
			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
		})
	}
}

func TestGetPayloadAttestationDataPreservesLegacyPathAlias(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0
	fcu.HeadSlotVal = 64

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/validator/payload_attestation_data/64", http.NoBody)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestGetPayloadAttestationDataAcceptsMaximumSlot(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0
	fcu.HeadSlotVal = ^uint64(0)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/validator/payload_attestation_data?slot=18446744073709551615", http.NoBody)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

type nonNilSentinelClient struct {
	sentinelproto.SentinelClient
}

func TestPostPayloadAttestationsReportsMissingData(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", strings.NewReader(`[{}]`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconPoolPayloadAttestations(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Equal(t, "application/json", recorder.Header().Get("Content-Type"))
	require.Contains(t, recorder.Body.String(), "missing payload attestation message data")
}

func TestPostPayloadAttestationsRejectsOversizedSSZ(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	msgSize := (&cltypes.PayloadAttestationMessage{Data: new(cltypes.PayloadAttestationData)}).EncodingSizeSSZ()
	maxSize := int(handler.beaconChainCfg.PtcSize) * msgSize

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", strings.NewReader(strings.Repeat("\x00", maxSize+1)))
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconPoolPayloadAttestations(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestPostPayloadAttestationsAcceptsEmptySSZ(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", http.NoBody)
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconPoolPayloadAttestations(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestPostPayloadAttestationsAcceptsMoreThanBlockAggregateLimitSSZ(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	attestationService := mock_services.NewMockPayloadAttestationService(ctrl)
	handler.payloadAttestationService = attestationService
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	handler.gossipManager = gossipManager
	msg := &cltypes.PayloadAttestationMessage{
		Data: new(cltypes.PayloadAttestationData),
	}
	encoded, err := msg.EncodeSSZ(nil)
	require.NoError(t, err)
	body := strings.Repeat(string(encoded), int(handler.beaconChainCfg.MaxPayloadAttestations)+1)
	count := int(handler.beaconChainCfg.MaxPayloadAttestations) + 1
	attestationService.EXPECT().ProcessRESTMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *cltypes.PayloadAttestationMessage, publish func() error) error {
			return publish()
		},
	).Times(count)
	gossipManager.EXPECT().Publish(gomock.Any(), gossip.TopicNamePayloadAttestation, gomock.Any()).Return(nil).Times(count)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconPoolPayloadAttestations(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestPostPayloadAttestationsAcceptsSSZContentTypeParameters(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	attestationService := mock_services.NewMockPayloadAttestationService(ctrl)
	attestationService.EXPECT().ProcessRESTMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *cltypes.PayloadAttestationMessage, publish func() error) error {
			return publish()
		},
	)
	handler.payloadAttestationService = attestationService
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	gossipManager.EXPECT().Publish(gomock.Any(), gossip.TopicNamePayloadAttestation, gomock.Any()).Return(nil)
	handler.gossipManager = gossipManager
	msg := &cltypes.PayloadAttestationMessage{
		Data: new(cltypes.PayloadAttestationData),
	}
	body, err := msg.EncodeSSZ(nil)
	require.NoError(t, err)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/octet-stream; charset=utf-8")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconPoolPayloadAttestations(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestPostPayloadAttestationsRejectsNonCanonicalSSZAndTrailingJSON(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	message := &cltypes.PayloadAttestationMessage{Data: new(cltypes.PayloadAttestationData)}
	validSSZ, err := message.EncodeSSZ(nil)
	require.NoError(t, err)
	sszBody := append([]byte(nil), validSSZ...)
	sszBody[8+32+8] = 2
	jsonBody, err := json.Marshal([]*cltypes.PayloadAttestationMessage{message})
	require.NoError(t, err)

	for _, tc := range []struct {
		name        string
		contentType string
		body        []byte
	}{
		{name: "invalid boolean", contentType: "application/octet-stream", body: sszBody},
		{name: "trailing SSZ", contentType: "application/octet-stream", body: append(append([]byte(nil), validSSZ...), 0)},
		{name: "trailing JSON", contentType: "application/json", body: append(jsonBody, []byte(`{}`)...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", bytes.NewReader(tc.body))
			request.Header.Set("Content-Type", tc.contentType)
			request.Header.Set("Eth-Consensus-Version", "gloas")
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
		})
	}
}

func TestPostPayloadAttestationsCapsIzarJSONCardinality(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	izarMax := int(handler.beaconChainCfg.PtcSizeIzar)
	for _, count := range []int{izarMax, izarMax + 1} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			body := "[" + strings.TrimSuffix(strings.Repeat("{},", count), ",") + "]"
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", strings.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Eth-Consensus-Version", clparams.IzarVersion.String())
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			require.Equal(t, count > izarMax, strings.Contains(recorder.Body.String(), "exceeds"), recorder.Body.String())
		})
	}
}

func TestPostPayloadAttestationsCapsJSONCardinality(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	maxItems := int(handler.beaconChainCfg.PtcSize)
	for _, tc := range []struct {
		name        string
		count       int
		wantIndexed bool
	}{
		{name: "maximum", count: maxItems, wantIndexed: true},
		{name: "maximum plus one", count: maxItems + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := "[" + strings.TrimSuffix(strings.Repeat("{},", tc.count), ",") + "]"
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", strings.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Eth-Consensus-Version", "gloas")
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			if tc.wantIndexed {
				require.Contains(t, recorder.Body.String(), `"failures"`)
			} else {
				require.NotContains(t, recorder.Body.String(), `"failures"`)
				require.Contains(t, recorder.Body.String(), "exceeds")
			}
		})
	}
}

func TestPostPayloadAttestationsRejectsQueuedWithoutPooling(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	msg := newTestPayloadAttestationMessage(t, 12, common.HexToHash("0x1234"))
	attestationService := mock_services.NewMockPayloadAttestationService(ctrl)
	attestationService.EXPECT().ProcessRESTMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(fmt.Errorf("%w: %w", services.ErrIgnore, services.ErrAttestationQueued))
	handler.payloadAttestationService = attestationService
	handler.epbsPool = pool.NewEpbsPool()

	body, err := json.Marshal([]*cltypes.PayloadAttestationMessage{msg})
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconPoolPayloadAttestations(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	_, found := handler.epbsPool.PayloadAttestations.Get(pool.PayloadAttestationKey{Slot: msg.Data.Slot, ValidatorIndex: msg.ValidatorIndex})
	require.False(t, found)
}

func TestPostPayloadAttestationsAcceptsDuplicateWithoutPooling(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	msg := newTestPayloadAttestationMessage(t, 12, common.HexToHash("0x1234"))
	attestationService := mock_services.NewMockPayloadAttestationService(ctrl)
	attestationService.EXPECT().ProcessRESTMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(fmt.Errorf("%w: %w", services.ErrIgnore, services.ErrAttestationDuplicate))
	handler.payloadAttestationService = attestationService
	handler.epbsPool = pool.NewEpbsPool()
	body, err := json.Marshal([]*cltypes.PayloadAttestationMessage{msg})
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconPoolPayloadAttestations(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	_, found := handler.epbsPool.PayloadAttestations.Get(pool.PayloadAttestationKey{Slot: msg.Data.Slot, ValidatorIndex: msg.ValidatorIndex})
	require.False(t, found)
}

func TestPostPayloadAttestationsReturnsPublishFailure(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	msg := newTestPayloadAttestationMessage(t, 12, common.HexToHash("0x1234"))
	attestationService := mock_services.NewMockPayloadAttestationService(ctrl)
	attestationService.EXPECT().ProcessRESTMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *cltypes.PayloadAttestationMessage, publish func() error) error {
			return publish()
		},
	)
	handler.payloadAttestationService = attestationService
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	gossipManager.EXPECT().Publish(gomock.Any(), gossip.TopicNamePayloadAttestation, gomock.Any()).Return(errors.New("gossip unavailable"))
	handler.gossipManager = gossipManager
	body, err := json.Marshal([]*cltypes.PayloadAttestationMessage{msg})
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconPoolPayloadAttestations(recorder, request)

	require.Equal(t, http.StatusInternalServerError, recorder.Code, recorder.Body.String())
}

func TestPostPayloadAttestationsRejectsRetryableValidation(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	msg := newTestPayloadAttestationMessage(t, 12, common.HexToHash("0x1234"))
	attestationService := mock_services.NewMockPayloadAttestationService(ctrl)
	attestationService.EXPECT().ProcessRESTMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(fmt.Errorf("%w: %w", services.ErrIgnore, services.ErrAttestationRetryable))
	handler.payloadAttestationService = attestationService
	body, err := json.Marshal([]*cltypes.PayloadAttestationMessage{msg})
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconPoolPayloadAttestations(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestPostPayloadAttestationsRejectsMalformedContentType(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", strings.NewReader(`[]`))
	request.Header.Set("Content-Type", "application/octet-stream; bad")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconPoolPayloadAttestations(recorder, request)

	require.Equal(t, http.StatusUnsupportedMediaType, recorder.Code, recorder.Body.String())
}

func TestPostPayloadAttestationsRejectsUnsupportedContentType(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/payload_attestations", strings.NewReader(`[]`))
	request.Header.Set("Content-Type", "text/plain")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconPoolPayloadAttestations(recorder, request)

	require.Equal(t, http.StatusUnsupportedMediaType, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadEnvelopeAcceptsGossipIntegrationError(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	fcu.OnExecutionPayloadErr = errors.New("invalid execution payload")
	handler.emitters = beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 1)
	subscription := handler.emitters.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	fcu.Blocks[common.Hash{}] = &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: 12, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}}

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(validTestExecutionPayloadEnvelopeBody(t, handler.beaconChainCfg)))
	request.Header.Set("Content-Type", "application/json; charset=utf-8")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	request.Header.Set("Eth-Blob-Data-Included", "false")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusAccepted, recorder.Code, recorder.Body.String())
	require.Equal(t, beaconevents.OpExecutionPayloadGossip, (<-events).Event)
}

func TestPostExecutionPayloadEnvelopeRejectsDuplicateAfterBroadcast(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	handler.gossipManager = gossip_mock.NewMockGossip(ctrl)
	handler.sentinel = &nonNilSentinelClient{}
	fcu.OnExecutionPayloadErr = errors.New("integration unavailable")
	handler.gossipManager.(*gossip_mock.MockGossip).EXPECT().PublishToForkDigest(
		gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any(),
	).Return(nil)

	post := func() *httptest.ResponseRecorder {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(validTestExecutionPayloadEnvelopeBody(t, handler.beaconChainCfg)))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
		request.Header.Set("Eth-Blob-Data-Included", "false")
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
		return recorder
	}

	first := post()
	require.Equal(t, http.StatusAccepted, first.Code, first.Body.String())
	second := post()
	require.Equal(t, http.StatusBadRequest, second.Code, second.Body.String())
	require.Contains(t, second.Body.String(), "already seen")
}

func TestPostExecutionPayloadEnvelopeRejectsIncompleteEnvelopeBeforeDuplicateCheck(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	handler.gossipManager = gossip_mock.NewMockGossip(ctrl)
	handler.sentinel = &nonNilSentinelClient{}
	fcu.OnExecutionPayloadErr = errors.New("integration unavailable")
	handler.gossipManager.(*gossip_mock.MockGossip).EXPECT().PublishToForkDigest(
		gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any(),
	).Return(nil)

	post := func(body string) *httptest.ResponseRecorder {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", strings.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
		request.Header.Set("Eth-Blob-Data-Included", "false")
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
		return recorder
	}

	first := post(string(validTestExecutionPayloadEnvelopeBody(t, handler.beaconChainCfg)))
	require.Equal(t, http.StatusAccepted, first.Code, first.Body.String())
	second := post(`{"message":{"payload":null}}`)
	require.Equal(t, http.StatusBadRequest, second.Code, second.Body.String())
	require.Contains(t, second.Body.String(), "execution payload envelope has nil payload")
	require.NotContains(t, second.Body.String(), "already seen")
}

func TestPostExecutionPayloadEnvelopeRejectsMatchingAnchorEnvelopeAlreadyStoredByP2P(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	handler.gossipManager = gossip_mock.NewMockGossip(ctrl)
	handler.sentinel = &nonNilSentinelClient{}
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	envelope.Message.BeaconBlockRoot = common.HexToHash("0x1234")
	fcu.AnchorRootVal = envelope.Message.BeaconBlockRoot
	fcu.AnchorExecutionPayloadBuilderIndexVal = envelope.Message.BuilderIndex
	fcu.AnchorExecutionPayloadBuilderIndexOK = true
	fcu.SetEnvelope(envelope.Message.BeaconBlockRoot, envelope)
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
	request.Header.Set("Eth-Blob-Data-Included", "false")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "already seen")
	require.False(t, fcu.OnExecutionPayloadCalled)
}

func TestPostExecutionPayloadEnvelopeRejectsMismatchedBuilderBeforePersistedRead(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	root := common.HexToHash("0x1234")
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	block.Block.Body.GetSignedExecutionPayloadBid().Message.BuilderIndex = 1
	fcu.Blocks[root] = block
	persisted := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	persisted.Message.BeaconBlockRoot = root
	persisted.Message.BuilderIndex = 1
	fcu.SetEnvelope(root, persisted)
	var reads atomic.Int32
	fcu.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
		reads.Add(1)
		return persisted, nil
	}
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	envelope.Message.BeaconBlockRoot = root
	envelope.Message.BuilderIndex = 2
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
	request.Header.Set("Eth-Blob-Data-Included", "false")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "does not match bid builder index")
	require.Zero(t, reads.Load())
}

func TestPostExecutionPayloadEnvelopeRejectsAnchorBuilderMismatchBeforeAdmission(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	root := common.HexToHash("0x1234")
	fcu.AnchorRootVal = root
	fcu.AnchorExecutionPayloadBuilderIndexVal = 1
	fcu.AnchorExecutionPayloadBuilderIndexOK = true
	persisted := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	persisted.Message.BeaconBlockRoot = root
	persisted.Message.BuilderIndex = 1
	fcu.SetEnvelope(root, persisted)
	var reads atomic.Int32
	fcu.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
		reads.Add(1)
		return persisted, nil
	}
	var claims atomic.Int32
	fcu.ClaimExecutionPayloadEnvelopeForGossipFunc = func(context.Context, common.Hash, uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
		claims.Add(1)
		return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, errors.New("unexpected admission")
	}
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	envelope.Message.BeaconBlockRoot = root
	envelope.Message.BuilderIndex = 2
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	for range 3 {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
		request.Header.Set("Eth-Blob-Data-Included", "false")
		recorder := httptest.NewRecorder()

		handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

		require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
		require.Contains(t, recorder.Body.String(), "builder index")
	}
	require.Zero(t, reads.Load())
	require.Zero(t, claims.Load())
	token, err := fcu.EnvelopeGossipAdmissions.TryClaim(root, envelope.Message.BuilderIndex)
	require.NoError(t, err)
	fcu.EnvelopeGossipAdmissions.Finish(token, false)
}

func TestPostExecutionPayloadEnvelopePreservesConcurrentStoredDuplicateResponses(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	handler.gossipManager = gossip_mock.NewMockGossip(ctrl)
	handler.sentinel = &nonNilSentinelClient{}
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	envelope.Message.BeaconBlockRoot = common.HexToHash("0x1234")
	fcu.SetEnvelope(envelope.Message.BeaconBlockRoot, envelope)
	const requests = 16
	storeEntered := make(chan struct{})
	releaseStore := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-releaseStore:
		default:
			close(releaseStore)
		}
	})
	var storeCalls atomic.Int32
	fcu.HasEnvelopeFunc = func(common.Hash) bool {
		if storeCalls.Add(1) == 1 {
			close(storeEntered)
			<-releaseStore
		}
		return true
	}
	var reads atomic.Int32
	fcu.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
		reads.Add(1)
		return envelope, nil
	}
	body, err := json.Marshal(envelope)
	require.NoError(t, err)

	responses := make(chan int, requests)
	post := func() {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
		request.Header.Set("Eth-Blob-Data-Included", "false")
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
		responses <- recorder.Code
	}
	go post()
	<-storeEntered
	for range requests - 1 {
		go func() {
			post()
		}()
	}
	for range requests - 2 {
		require.Equal(t, http.StatusServiceUnavailable, <-responses)
	}
	close(releaseStore)
	badRequest, unavailable := 0, 0
	for range 2 {
		switch <-responses {
		case http.StatusBadRequest:
			badRequest++
		case http.StatusServiceUnavailable:
			unavailable++
		}
	}
	require.Equal(t, 2, badRequest)
	require.Zero(t, unavailable)
	require.Equal(t, int32(1), storeCalls.Load())
	require.Equal(t, int32(1), reads.Load())
	_, err = fcu.EnvelopeGossipAdmissions.TryClaim(envelope.Message.BeaconBlockRoot, envelope.Message.BuilderIndex)
	require.ErrorIs(t, err, forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen)
}

type unavailablePersistedEnvelopeCase struct {
	name      string
	persisted func(*cltypes.SignedExecutionPayloadEnvelope) *cltypes.SignedExecutionPayloadEnvelope
	err       error
}

func unavailablePersistedEnvelopeCases() []unavailablePersistedEnvelopeCase {
	return []unavailablePersistedEnvelopeCase{
		{name: "non-nil with error", persisted: func(envelope *cltypes.SignedExecutionPayloadEnvelope) *cltypes.SignedExecutionPayloadEnvelope {
			return envelope
		}, err: errors.New("persisted envelope unavailable")},
		{name: "nil without error"},
		{name: "nil message", persisted: func(*cltypes.SignedExecutionPayloadEnvelope) *cltypes.SignedExecutionPayloadEnvelope {
			return new(cltypes.SignedExecutionPayloadEnvelope)
		}},
	}
}

func TestPostExecutionPayloadEnvelopeUnavailablePersistedLookupDoesNotPoisonAdmission(t *testing.T) {
	for _, admission := range []struct {
		name             string
		plainAlreadySeen bool
	}{
		{name: "lookup required marker"},
		{name: "plain already seen retry", plainAlreadySeen: true},
	} {
		t.Run(admission.name, func(t *testing.T) {
			for _, tc := range unavailablePersistedEnvelopeCases() {
				t.Run(tc.name, func(t *testing.T) {
					_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
					envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
					envelope.Message.BeaconBlockRoot = common.HexToHash("0x1234")
					if admission.plainAlreadySeen {
						token, err := fcu.ClaimExecutionPayloadEnvelopeForGossip(t.Context(), envelope.Message.BeaconBlockRoot, envelope.Message.BuilderIndex)
						require.NoError(t, err)
						fcu.FinishExecutionPayloadEnvelopeForGossip(token, true)
						envelopeRoot, err := envelope.HashSSZ()
						require.NoError(t, err)
						handler.recordExecutionPayloadEnvelopeRetry(executionPayloadEnvelopeGossipKey{
							BeaconBlockRoot: envelope.Message.BeaconBlockRoot,
							BuilderIndex:    envelope.Message.BuilderIndex,
						}, executionPayloadEnvelopeRetry{EnvelopeRoot: envelopeRoot})
					}
					otherRoot := common.HexToHash("0x5678")
					other, err := fcu.EnvelopeGossipAdmissions.TryClaim(otherRoot, 99)
					require.NoError(t, err)
					fcu.EnvelopeGossipAdmissions.Finish(other, true)
					var staleMarker atomic.Bool
					staleMarker.Store(true)
					fcu.HasEnvelopeFunc = func(common.Hash) bool { return staleMarker.Load() }
					var reads atomic.Int32
					fcu.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
						reads.Add(1)
						staleMarker.Store(false)
						if tc.persisted == nil {
							return nil, tc.err
						}
						return tc.persisted(envelope), tc.err
					}
					body, err := json.Marshal(envelope)
					require.NoError(t, err)
					request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
					request.Header.Set("Content-Type", "application/json")
					request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
					request.Header.Set("Eth-Blob-Data-Included", "false")
					recorder := httptest.NewRecorder()

					handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

					require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
					require.Equal(t, int32(1), reads.Load())
					token, err := fcu.ClaimExecutionPayloadEnvelopeForGossip(t.Context(), envelope.Message.BeaconBlockRoot, envelope.Message.BuilderIndex)
					require.NoError(t, err)
					fcu.FinishExecutionPayloadEnvelopeForGossip(token, false)
					token, err = fcu.TryClaimExecutionPayloadEnvelopeForGossip(envelope.Message.BeaconBlockRoot, envelope.Message.BuilderIndex)
					require.NoError(t, err)
					fcu.FinishExecutionPayloadEnvelopeForGossip(token, false)
					_, err = fcu.EnvelopeGossipAdmissions.TryClaim(otherRoot, 99)
					require.ErrorIs(t, err, forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen)
				})
			}
		})
	}
}

func TestExecutionPayloadEnvelopeP2PStaleMarkerRecoversWithoutREST(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(handler.beaconChainCfg)}
	envelope.Message.BeaconBlockRoot = common.HexToHash("0x1234")
	envelope.Message.Payload.Extra = solid.NewExtraData()
	envelope.Message.Payload.Transactions = &solid.TransactionsSSZ{}
	envelope.Message.Payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(handler.beaconChainCfg.MaxWithdrawalsPerPayload), 44)
	envelope.Message.Payload.BlockAccessList = solid.NewByteListSSZ(handler.beaconChainCfg.MaxBytesPerTransaction)
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	block.Block.Body.GetSignedExecutionPayloadBid().Message.BuilderIndex = envelope.Message.BuilderIndex
	fcu.Blocks[envelope.Message.BeaconBlockRoot] = block
	var staleMarker atomic.Bool
	staleMarker.Store(true)
	fcu.HasEnvelopeFunc = func(common.Hash) bool { return staleMarker.Load() }
	var reads atomic.Int32
	fcu.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
		reads.Add(1)
		staleMarker.Store(false)
		return nil, errors.New("persisted envelope unavailable")
	}
	serviceCtx, cancelService := context.WithCancel(t.Context())
	cancelService()
	p2pService := services.NewExecutionPayloadService(serviceCtx, handler.syncedData, fcu, eth_clock.NewEthereumClockWithNow(0, common.Hash{}, handler.beaconChainCfg, time.Now), handler.beaconChainCfg, beaconevents.NewEventEmitter(), nil)

	err := p2pService.ProcessMessage(t.Context(), nil, envelope)
	require.NoError(t, err)
	require.Equal(t, int32(1), reads.Load())
	claimCtx, cancelClaim := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelClaim()
	_, claimErr := fcu.ClaimExecutionPayloadEnvelopeForGossip(claimCtx, envelope.Message.BeaconBlockRoot, envelope.Message.BuilderIndex)
	require.ErrorIs(t, claimErr, forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen)
}

func TestPostExecutionPayloadEnvelopeRetriesAfterBroadcastFailure(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	handler.gossipManager = gossip_mock.NewMockGossip(ctrl)
	handler.sentinel = &nonNilSentinelClient{}
	injected := errors.New("gossip unavailable")
	gomock.InOrder(
		handler.gossipManager.(*gossip_mock.MockGossip).EXPECT().PublishToForkDigest(
			gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any(),
		).Return(injected),
		handler.gossipManager.(*gossip_mock.MockGossip).EXPECT().PublishToForkDigest(
			gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any(),
		).Return(nil),
	)
	var integrations atomic.Int32
	fcu.OnExecutionPayloadFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error {
		integrations.Add(1)
		return nil
	}

	post := func() *httptest.ResponseRecorder {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(validTestExecutionPayloadEnvelopeBody(t, handler.beaconChainCfg)))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
		request.Header.Set("Eth-Blob-Data-Included", "false")
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
		return recorder
	}

	first := post()
	require.Equal(t, http.StatusInternalServerError, first.Code, first.Body.String())
	second := post()
	require.Equal(t, http.StatusOK, second.Code, second.Body.String())
	require.EqualValues(t, 2, integrations.Load())
}

// A retried POST whose validation is interrupted keeps the retry record, so the client can retry the
// persisted envelope again.
func TestPostExecutionPayloadEnvelopeKeepsTheRetryRecordWhenARetryIsInterrupted(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.gossipManager = gossip_mock.NewMockGossip(gomock.NewController(t))
	handler.sentinel = &nonNilSentinelClient{}
	gomock.InOrder(
		handler.gossipManager.(*gossip_mock.MockGossip).EXPECT().PublishToForkDigest(
			gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any(),
		).Return(errors.New("gossip unavailable")),
		handler.gossipManager.(*gossip_mock.MockGossip).EXPECT().PublishToForkDigest(
			gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any(),
		).Return(nil).AnyTimes(),
	)
	var validationErr error
	fcu.OnExecutionPayloadFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error {
		return validationErr
	}
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	post := func() *httptest.ResponseRecorder {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
		request.Header.Set("Eth-Blob-Data-Included", "false")
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
		return recorder
	}

	first := post()
	require.Equal(t, http.StatusInternalServerError, first.Code, first.Body.String())
	fcu.Envelopes[common.Hash{}] = envelope
	validationErr = fmt.Errorf("%w: %w", forkchoice.ErrPayloadValidationInterrupted, context.DeadlineExceeded)
	interrupted := post()
	require.Equal(t, http.StatusAccepted, interrupted.Code, interrupted.Body.String())
	validationErr = nil
	last := post()
	require.Equal(t, http.StatusOK, last.Code, last.Body.String())
}

func TestPostExecutionPayloadEnvelopeBroadcastFailureDoesNotAuthorizeDifferentEnvelope(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.gossipManager = gossip_mock.NewMockGossip(gomock.NewController(t))
	handler.sentinel = &nonNilSentinelClient{}
	handler.gossipManager.(*gossip_mock.MockGossip).EXPECT().PublishToForkDigest(
		gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any(),
	).Return(errors.New("gossip unavailable"))

	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	post := func(payload []byte) *httptest.ResponseRecorder {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(payload))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
		request.Header.Set("Eth-Blob-Data-Included", "false")
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
		return recorder
	}

	first := post(body)
	require.Equal(t, http.StatusInternalServerError, first.Code, first.Body.String())
	fcu.Envelopes[common.Hash{}] = envelope
	different := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	different.Signature[0] = 1
	differentBody, err := json.Marshal(different)
	require.NoError(t, err)
	second := post(differentBody)
	require.Equal(t, http.StatusServiceUnavailable, second.Code, second.Body.String())
}

func TestPostExecutionPayloadEnvelopeAllowsOnlyOneRetryInFlight(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.sentinel = &nonNilSentinelClient{}
	gossipManager := gossip_mock.NewMockGossip(gomock.NewController(t))
	retryEntered := make(chan struct{})
	releaseRetry := make(chan struct{})
	gomock.InOrder(
		gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any()).Return(errors.New("gossip unavailable")),
		gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any()).DoAndReturn(
			func(context.Context, common.Bytes4, string, []byte) error {
				close(retryEntered)
				<-releaseRetry
				return nil
			},
		),
	)
	handler.gossipManager = gossipManager
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	post := func() *httptest.ResponseRecorder {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
		request.Header.Set("Eth-Blob-Data-Included", "false")
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
		return recorder
	}

	first := post()
	require.Equal(t, http.StatusInternalServerError, first.Code, first.Body.String())
	fcu.Envelopes[common.Hash{}] = envelope
	retryResult := make(chan *httptest.ResponseRecorder, 1)
	go func() { retryResult <- post() }()
	<-retryEntered
	concurrent := post()
	require.Equal(t, http.StatusServiceUnavailable, concurrent.Code, concurrent.Body.String())
	close(releaseRetry)
	require.Equal(t, http.StatusOK, (<-retryResult).Code)
}

func TestExecutionPayloadEnvelopeAdmissionsCoalesceConcurrentClaims(t *testing.T) {
	var admissions forkchoice.ExecutionPayloadEnvelopeAdmissions
	root := common.HexToHash("0x1234")
	token, err := admissions.Claim(t.Context(), root, 42)
	require.NoError(t, err)

	const contenders = 1
	type admissionResult struct {
		token forkchoice.ExecutionPayloadEnvelopeAdmissionToken
		err   error
	}
	results := make(chan admissionResult, contenders)
	var ready sync.WaitGroup
	ready.Add(contenders)
	start := make(chan struct{})
	for range contenders {
		go func() {
			ready.Done()
			<-start
			token, err := admissions.Claim(t.Context(), root, 42)
			results <- admissionResult{token: token, err: err}
		}()
	}
	ready.Wait()
	close(start)
	admissions.Finish(token, false)
	retry := <-results
	require.NoError(t, retry.err)
	admissions.Finish(retry.token, true)
	_, err = admissions.Claim(t.Context(), root, 42)
	require.ErrorContains(t, err, "already seen")
}

func TestPostExecutionPayloadEnvelopeClaimsBeforeConcurrentValidation(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	handler.gossipManager = gossip_mock.NewMockGossip(ctrl)
	handler.sentinel = &nonNilSentinelClient{}
	handler.gossipManager.(*gossip_mock.MockGossip).EXPECT().PublishToForkDigest(
		gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any(),
	).Return(nil)

	validationEntered := make(chan struct{})
	releaseValidation := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseValidation) }) }
	defer release()
	var validations atomic.Int32
	fcu.ValidateExecutionPayloadEnvelopeForGossipFunc = func(*cltypes.SignedExecutionPayloadEnvelope) error {
		if validations.Add(1) == 1 {
			close(validationEntered)
		}
		<-releaseValidation
		return nil
	}

	const requests = 16
	body := validTestExecutionPayloadEnvelopeBody(t, handler.beaconChainCfg)
	start := make(chan struct{})
	responses := make(chan int, requests)
	for range requests {
		go func() {
			<-start
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
			request.Header.Set("Eth-Blob-Data-Included", "false")
			recorder := httptest.NewRecorder()
			handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
			responses <- recorder.Code
		}()
	}
	close(start)
	<-validationEntered
	require.Never(t, func() bool { return validations.Load() > 1 }, 100*time.Millisecond, 10*time.Millisecond)
	require.EqualValues(t, 1, validations.Load())
	release()
	ok, badRequest, unavailable := 0, 0, 0
	for range requests {
		switch <-responses {
		case http.StatusOK:
			ok++
		case http.StatusBadRequest:
			badRequest++
		case http.StatusServiceUnavailable:
			unavailable++
		}
	}
	require.Equal(t, 1, ok)
	require.Equal(t, 1, badRequest)
	require.Equal(t, requests-2, unavailable)
}

func TestPostExecutionPayloadEnvelopeConcurrentWaiterRetriesRejectedOwner(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	handler.gossipManager = gossip_mock.NewMockGossip(ctrl)
	handler.sentinel = &nonNilSentinelClient{}
	handler.gossipManager.(*gossip_mock.MockGossip).EXPECT().PublishToForkDigest(
		gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any(),
	).Return(nil)

	firstValidationEntered := make(chan struct{})
	releaseFirstValidation := make(chan struct{})
	var validations atomic.Int32
	fcu.ValidateExecutionPayloadEnvelopeForGossipFunc = func(*cltypes.SignedExecutionPayloadEnvelope) error {
		if validations.Add(1) == 1 {
			close(firstValidationEntered)
			<-releaseFirstValidation
			return errors.New("invalid envelope")
		}
		return nil
	}
	body := validTestExecutionPayloadEnvelopeBody(t, handler.beaconChainCfg)
	post := func(responses chan<- int) {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
		request.Header.Set("Eth-Blob-Data-Included", "false")
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
		responses <- recorder.Code
	}
	responses := make(chan int, 2)
	go post(responses)
	<-firstValidationEntered
	go post(responses)
	close(releaseFirstValidation)

	statuses := []int{<-responses, <-responses}
	require.ElementsMatch(t, []int{http.StatusBadRequest, http.StatusOK}, statuses)
	require.EqualValues(t, 2, validations.Load())
}

func TestPostExecutionPayloadEnvelopesRequiresBlobDataHeader(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", strings.NewReader(`{}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "Eth-Blob-Data-Included")
}

func TestPostExecutionPayloadEnvelopesRejectsMalformedContents(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", strings.NewReader(`{}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Blob-Data-Included", "true")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadEnvelopesRejectsNullEnvelope(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes",
		strings.NewReader(`{"signed_execution_payload_envelope":null,"kzg_proofs":[],"blobs":[]}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Blob-Data-Included", "true")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	require.NotPanics(t, func() { handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request) })
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadEnvelopeAttachesPendingLocalBlobData(t *testing.T) {
	t.Run("canonical", func(t *testing.T) { testPostExecutionPayloadEnvelopeAttachesPendingLocalBlobData(t, true) })
	t.Run("legacy", func(t *testing.T) { testPostExecutionPayloadEnvelopeAttachesPendingLocalBlobData(t, false) })
}

func testPostExecutionPayloadEnvelopeAttachesPendingLocalBlobData(t *testing.T, canonical bool) {
	ctrl := gomock.NewController(t)
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	currentSlot := handler.ethClock.GetCurrentSlot()
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().Return(currentSlot).AnyTimes()
	clock.EXPECT().ComputeForkDigest(gomock.Any()).Return(common.Bytes4{}, nil).AnyTimes()
	handler.ethClock = clock
	handler.beaconChainCfg.GloasForkEpoch = 0

	blob := goethkzg.Blob{}
	commitment, err := kzg.Ctx().BlobToKZGCommitment(&blob, 0)
	require.NoError(t, err)
	_, proofs, err := peerdasutils.ComputeCellsAndKZGProofs(blob[:])
	require.NoError(t, err)
	require.Len(t, proofs, int(handler.beaconChainCfg.NumberOfColumns))
	bundleProofs := make([]common.Bytes48, len(proofs))
	for i := range proofs {
		bundleProofs[i] = common.Bytes48(proofs[i])
	}

	executionRequests := cltypes.NewExecutionRequestsWithVersion(handler.beaconChainCfg, clparams.GloasVersion)
	executionRequestsRoot, err := executionRequests.HashSSZ()
	require.NoError(t, err)
	payload := cltypes.NewEth1Block(clparams.GloasVersion, handler.beaconChainCfg)
	payload.BlockHash = common.HexToHash("0x1234")
	payload.SlotNumber = currentSlot
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(handler.beaconChainCfg.MaxWithdrawalsPerPayload), 44)
	payload.BlockAccessList = solid.NewByteListSSZ(handler.beaconChainCfg.MaxBytesPerTransaction)

	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	block.Block.Slot = currentSlot
	bid := block.Block.Body.GetSignedExecutionPayloadBid().Message
	bid.BuilderIndex = 3
	bid.Slot = currentSlot
	bid.BlockHash = payload.BlockHash
	bid.ExecutionRequestsRoot = common.Hash(executionRequestsRoot)
	bid.BlobKzgCommitments.Append((*cltypes.KZGCommitment)(&commitment))
	_, ok := handler.pendingBuilderPayloads.Add(currentSlot, bid, &selfBuildPayload{
		Payload: payload, ExecutionRequests: executionRequests, BlobBundles: []BlobBundle{{
			Commitment: common.Bytes48(commitment), Blob: (*cltypes.Blob)(&blob), KzgProofs: bundleProofs,
		}},
	})
	require.True(t, ok)
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Blocks[common.Hash(blockRoot)] = block

	var columnsWritten atomic.Int32
	columnStorage := blob_storage_mock.NewMockDataColumnStorage(ctrl)
	columnStorage.EXPECT().WriteColumnSidecarsBatch(gomock.Any(), common.Hash(blockRoot), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ common.Hash, sidecars []*cltypes.DataColumnSidecar) error {
			columnsWritten.Add(int32(len(sidecars)))
			return nil
		})
	handler.columnStorage = columnStorage
	fcu.OnExecutionPayloadFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error {
		if columnsWritten.Load() != int32(handler.beaconChainCfg.NumberOfColumns) {
			return forkchoice.ErrEIP7594ColumnDataNotAvailable
		}
		return nil
	}

	signedEnvelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
		Payload: payload, ExecutionRequests: executionRequests, BuilderIndex: bid.BuilderIndex,
		BeaconBlockRoot: common.Hash(blockRoot), ParentBeaconBlockRoot: block.Block.ParentRoot,
	}}
	body, err := json.Marshal(signedEnvelope)
	require.NoError(t, err)
	path := "/eth/v1/beacon/execution_payload_envelope"
	if canonical {
		path = "/eth/v1/beacon/execution_payload_envelopes"
	}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	if canonical {
		request.Header.Set("Eth-Blob-Data-Included", "false")
		request.Header.Set("Eth-Consensus-Version", "gloas")
		handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
	} else {
		handler.postEthV1BeaconExecutionPayloadEnvelopeLegacy(recorder, request)
	}

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Equal(t, int32(handler.beaconChainCfg.NumberOfColumns), columnsWritten.Load())
	require.True(t, fcu.OnExecutionPayloadCheckBlobData)
}

func TestPostExecutionPayloadEnvelopesSSZDecodesReferencedScheduleCapacity(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	currentSlot := handler.ethClock.GetCurrentSlot()
	referencedSlot := currentSlot - 1
	handler.beaconChainCfg.SlotsPerEpoch = 1
	handler.beaconChainCfg.NumberOfColumns = 1
	handler.beaconChainCfg.MaxBlobsPerBlock = 1
	handler.beaconChainCfg.MaxBlobsPerBlockElectra = 1
	handler.beaconChainCfg.BlobSchedule = []clparams.BlobParameters{
		{Epoch: referencedSlot, MaxBlobsPerBlock: 2},
		{Epoch: currentSlot, MaxBlobsPerBlock: 1},
	}

	contents := cltypes.NewSignedExecutionPayloadEnvelopeContents(handler.beaconChainCfg, referencedSlot)
	root := common.Hash{0x42}
	contents.SignedExecutionPayloadEnvelope.Message.BeaconBlockRoot = root
	for i := byte(1); i <= 2; i++ {
		contents.Blobs.Append(&cltypes.Blob{i})
		contents.KZGProofs.Append(&cltypes.KZGProof{i})
	}
	body, err := contents.EncodeSSZ(nil)
	require.NoError(t, err)

	validationErr := errors.New("decoded contents reached validation")
	fcu.ValidateExecutionPayloadEnvelopeErr = validationErr
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("Eth-Blob-Data-Included", "true")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), validationErr.Error())
}

func TestPostExecutionPayloadEnvelopesUsesReferencedBlockForExactBlobCount(t *testing.T) {
	for _, contentType := range []string{"application/json", "application/octet-stream"} {
		t.Run(contentType, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			currentSlot := handler.ethClock.GetCurrentSlot()
			referencedSlot := currentSlot - 1
			handler.beaconChainCfg.SlotsPerEpoch = 1
			handler.beaconChainCfg.NumberOfColumns = 1
			handler.beaconChainCfg.MaxBlobsPerBlock = 1
			handler.beaconChainCfg.MaxBlobsPerBlockElectra = 1
			handler.beaconChainCfg.BlobSchedule = []clparams.BlobParameters{
				{Epoch: referencedSlot, MaxBlobsPerBlock: 1},
				{Epoch: currentSlot, MaxBlobsPerBlock: 2},
			}

			root := common.Hash{0x43}
			block := &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{
				Slot: referencedSlot,
				Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion),
			}}
			block.Block.Body.GetSignedExecutionPayloadBid().Message.BlobKzgCommitments.Append(&cltypes.KZGCommitment{1})
			fcu.Blocks[root] = block

			contents := cltypes.NewSignedExecutionPayloadEnvelopeContents(handler.beaconChainCfg, currentSlot)
			contents.SignedExecutionPayloadEnvelope.Message.BeaconBlockRoot = root
			payload := contents.SignedExecutionPayloadEnvelope.Message.Payload
			payload.Extra = solid.NewExtraData()
			payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
			payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(handler.beaconChainCfg.MaxWithdrawalsPerPayload), 44)
			payload.BlockAccessList = solid.NewByteListSSZ(handler.beaconChainCfg.MaxBytesPerTransaction)
			for i := byte(1); i <= 2; i++ {
				contents.Blobs.Append(&cltypes.Blob{i})
				contents.KZGProofs.Append(&cltypes.KZGProof{i})
			}
			var body []byte
			var err error
			if contentType == "application/json" {
				body, err = json.Marshal(contents)
			} else {
				body, err = contents.EncodeSSZ(nil)
			}
			require.NoError(t, err)

			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", bytes.NewReader(body))
			request.Header.Set("Content-Type", contentType)
			request.Header.Set("Eth-Blob-Data-Included", "true")
			request.Header.Set("Eth-Consensus-Version", "gloas")
			recorder := httptest.NewRecorder()
			handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			require.Contains(t, recorder.Body.String(), "counts do not match")
		})
	}
}

func TestPostExecutionPayloadEnvelopesRejectsTrailingJSON(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", strings.NewReader(string(body)+`{}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Blob-Data-Included", "false")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestValidateExecutionPayloadEnvelopeContentsRejectsUnpersistableEnvelope(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	contents := cltypes.NewSignedExecutionPayloadEnvelopeContents(handler.beaconChainCfg, 64)
	payload := contents.SignedExecutionPayloadEnvelope.Message.Payload
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewProgressiveTransactionsSSZ()
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(handler.beaconChainCfg.MaxWithdrawalsPerPayload), 44)
	payload.BlockAccessList = solid.NewByteListSSZ(handler.beaconChainCfg.MaxBytesPerTransaction)
	require.NoError(t, payload.BlockAccessList.DecodeSSZ(
		make([]byte, int(clparams.MaxChunkSize)+1024),
		int(clparams.GloasVersion),
	))

	_, err := handler.validateExecutionPayloadEnvelopeContents(t.Context(), contents)

	require.ErrorContains(t, err, "encoding size")
}

func TestPostExecutionPayloadEnvelopesEmitsImportedAndAvailableEvents(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.emitters = beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 3)
	subscription := handler.emitters.Operation().Subscribe(events)
	defer subscription.Unsubscribe()

	root := common.Hash{1}
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	envelope.Message.BeaconBlockRoot = root
	envelope.Message.BuilderIndex = 3
	fcu.Blocks = map[common.Hash]*cltypes.SignedBeaconBlock{
		root: {Block: &cltypes.BeaconBlock{Slot: 12, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}},
	}
	fcu.Blocks[root].Block.Body.GetSignedExecutionPayloadBid().Message.BuilderIndex = envelope.Message.BuilderIndex
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Blob-Data-Included", "false")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Equal(t, beaconevents.OpExecutionPayloadGossip, (<-events).Event)
	require.Equal(t, beaconevents.OpExecutionPayload, (<-events).Event)
	select {
	case event := <-events:
		require.Equal(t, beaconevents.OpExecutionPayloadAvailable, event.Event)
	case <-time.After(time.Second):
		t.Fatal("execution_payload_available event was not emitted")
	}
}

func TestPostExecutionPayloadEnvelopeRecordsPayloadOnlyAfterGossipValidation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		validation error
	}{
		{name: "valid"},
		{name: "invalid", validation: errors.New("gossip validation failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			gossipManager := gossip_mock.NewMockGossip(gomock.NewController(t))
			if tc.validation == nil {
				gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any()).Return(nil).Times(1)
			}
			handler.gossipManager = gossipManager
			handler.sentinel = &nonNilSentinelClient{}
			handler.emitters = beaconevents.NewEventEmitter()
			fcu.ValidateExecutionPayloadEnvelopeForGossipErr = tc.validation

			root := common.Hash{2}
			envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
			envelope.Message.BeaconBlockRoot = root
			envelope.Message.BuilderIndex = 4
			envelope.Message.Payload.BlockHash = common.HexToHash("0xb10c")
			envelope.Message.Payload.GasLimit = 31_000_000
			fcu.Blocks = map[common.Hash]*cltypes.SignedBeaconBlock{
				root: {Block: &cltypes.BeaconBlock{Slot: 13, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}},
			}
			fcu.Blocks[root].Block.Body.GetSignedExecutionPayloadBid().Message.BuilderIndex = envelope.Message.BuilderIndex
			body, err := json.Marshal(envelope)
			require.NoError(t, err)
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", bytes.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Eth-Blob-Data-Included", "false")
			request.Header.Set("Eth-Consensus-Version", "gloas")
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, request)

			if tc.validation == nil {
				require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
				require.Equal(t, map[common.Hash]uint64{envelope.Message.Payload.BlockHash: 31_000_000}, fcu.GossipExecutionPayloadGasLimitMap)
			} else {
				require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
				require.Empty(t, fcu.GossipExecutionPayloadGasLimitMap)
			}
		})
	}
}

func TestPostExecutionPayloadEnvelopesRejectsStatefulEnvelopeWhenColumnsAreMissing(t *testing.T) {
	for _, path := range []string{
		"/eth/v1/beacon/execution_payload_envelopes",
		"/eth/v1/beacon/execution_payload_envelope",
	} {
		t.Run(path, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			gossipManager := gossip_mock.NewMockGossip(gomock.NewController(t))
			gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any()).Return(nil).Times(1)
			handler.gossipManager = gossipManager
			handler.sentinel = &nonNilSentinelClient{}
			handler.emitters = beaconevents.NewEventEmitter()
			events := make(chan *beaconevents.EventStream, 2)
			subscription := handler.emitters.Operation().Subscribe(events)
			defer subscription.Unsubscribe()

			root := common.Hash{2}
			envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
			envelope.Message.BeaconBlockRoot = root
			envelope.Message.BuilderIndex = 4
			fcu.Blocks = map[common.Hash]*cltypes.SignedBeaconBlock{
				root: {Block: &cltypes.BeaconBlock{Slot: 13, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}},
			}
			fcu.Blocks[root].Block.Body.GetSignedExecutionPayloadBid().Message.BuilderIndex = envelope.Message.BuilderIndex
			columnsErr := forkchoice.ErrEIP7594ColumnDataNotAvailable
			fcu.OnExecutionPayloadFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error {
				return columnsErr
			}
			body, err := json.Marshal(envelope)
			require.NoError(t, err)
			post := func() *httptest.ResponseRecorder {
				request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, bytes.NewReader(body))
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set("Eth-Blob-Data-Included", "false")
				request.Header.Set("Eth-Consensus-Version", "gloas")
				recorder := httptest.NewRecorder()
				handler.ServeHTTP(recorder, request)
				return recorder
			}

			first := post()
			require.Equal(t, http.StatusBadRequest, first.Code, first.Body.String())
			require.Contains(t, first.Body.String(), forkchoice.ErrEIP7594ColumnDataNotAvailable.Error())
			select {
			case event := <-events:
				t.Fatalf("unexpected event %s", event.Event)
			default:
			}
			columnsErr = nil
			second := post()
			require.Equal(t, http.StatusOK, second.Code, second.Body.String())
		})
	}
}

func TestPostExecutionPayloadEnvelopesRejectsInvalidBroadcastValidation(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes?broadcast_validation=fast", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Blob-Data-Included", "false")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadEnvelopeConsensusFailureIsNotBroadcast(t *testing.T) {
	for _, validation := range []string{"consensus", "consensus_and_equivocation"} {
		t.Run(validation, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			handler.gossipManager = gossip_mock.NewMockGossip(gomock.NewController(t))
			handler.sentinel = &nonNilSentinelClient{}
			fcu.ValidateExecutionPayloadEnvelopeForConsensusErr = errors.New("consensus validation failed")
			root := common.Hash{1}
			fcu.Blocks[root] = &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: 12, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}}
			envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
			envelope.Message.BeaconBlockRoot = root
			body, err := json.Marshal(envelope)
			require.NoError(t, err)
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes?broadcast_validation="+validation, bytes.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Eth-Consensus-Version", "gloas")
			request.Header.Set("Eth-Blob-Data-Included", "false")
			recorder := httptest.NewRecorder()

			handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			require.True(t, fcu.ValidateExecutionPayloadEnvelopeForGossipCalled)
			require.True(t, fcu.ValidateExecutionPayloadEnvelopeForConsensusCalled)
			require.False(t, fcu.OnExecutionPayloadCalled)
			require.Empty(t, fcu.GossipExecutionPayloadGasLimitMap)
		})
	}
}

func TestPostExecutionPayloadEnvelopesRejectsEquivocatingBlockBeforeGossip(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	handler.gossipManager = gossip_mock.NewMockGossip(ctrl)
	root := common.Hash{1}
	fcu.Blocks = map[common.Hash]*cltypes.SignedBeaconBlock{
		root: {Block: &cltypes.BeaconBlock{Slot: 12, ProposerIndex: 3, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}},
		{2}:  {Block: &cltypes.BeaconBlock{Slot: 12, ProposerIndex: 3, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}},
	}
	fcu.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{
		root: {Slot: 12, ProposerIndex: 3},
		{2}:  {Slot: 12, ProposerIndex: 3},
	}
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	envelope.Message.BeaconBlockRoot = root
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes?broadcast_validation=consensus_and_equivocation", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Blob-Data-Included", "false")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "equivocation")
	require.Empty(t, fcu.GossipExecutionPayloadGasLimitMap)
}

func TestPostExecutionPayloadEnvelopesReturnsErrorWhenGossipPublishFails(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.emitters = beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 4)
	subscription := handler.emitters.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	ctrl := gomock.NewController(t)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	gomock.InOrder(
		gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any()).Return(errors.New("gossip unavailable")),
		gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any()).Return(nil),
	)
	handler.gossipManager = gossipManager
	root := common.Hash{1}
	fcu.Blocks = map[common.Hash]*cltypes.SignedBeaconBlock{
		root: {Block: &cltypes.BeaconBlock{Slot: 12, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}},
	}
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	envelope.Message.BeaconBlockRoot = root
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Blob-Data-Included", "false")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusInternalServerError, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "gossip unavailable")
	require.Empty(t, fcu.GossipExecutionPayloadGasLimitMap)
	for range 3 {
		<-events
	}
	fcu.Envelopes[root] = envelope
	fcu.OnExecutionPayloadErr = forkchoice.ErrIgnore
	request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Blob-Data-Included", "false")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder = httptest.NewRecorder()
	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Len(t, fcu.GossipExecutionPayloadGasLimitMap, 1)
	select {
	case event := <-events:
		t.Fatalf("retry emitted duplicate event %s", event.Event)
	default:
	}
}

func TestPostExecutionPayloadEnvelopeDuplicateDoesNotRepublishOrEmit(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.gossipManager = gossip_mock.NewMockGossip(gomock.NewController(t))
	handler.emitters = beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 1)
	subscription := handler.emitters.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	fcu.OnExecutionPayloadErr = forkchoice.ErrIgnore
	persisted := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	fcu.Envelopes[common.Hash{}] = persisted
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	envelope.Signature[0] = 1
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	request.Header.Set("Eth-Blob-Data-Included", "false")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
	_, err = fcu.EnvelopeGossipAdmissions.TryClaim(common.Hash{}, envelope.Message.BuilderIndex)
	require.ErrorIs(t, err, forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen)
	select {
	case event := <-events:
		t.Fatalf("unexpected event %s", event.Event)
	default:
	}
}

func TestPostExecutionPayloadEnvelopeConcurrentIdenticalImportDoesNotRepublish(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.emitters = beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 4)
	subscription := handler.emitters.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	gossipManager := gossip_mock.NewMockGossip(gomock.NewController(t))
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any()).Return(nil)
	handler.gossipManager = gossipManager
	root := common.Hash{7}
	fcu.Blocks[root] = &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: 12, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}}
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	envelope.Message.BeaconBlockRoot = root
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	firstPersisted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var calls atomic.Int32
	fcu.OnExecutionPayloadFn = func(_ context.Context, imported *cltypes.SignedExecutionPayloadEnvelope, _, _ bool) error {
		if calls.Add(1) == 1 {
			fcu.Envelopes[root] = imported
			close(firstPersisted)
			<-releaseFirst
			return nil
		}
		return forkchoice.ErrIgnore
	}
	post := func(payload []byte) *httptest.ResponseRecorder {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", bytes.NewReader(payload))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Eth-Consensus-Version", "gloas")
		request.Header.Set("Eth-Blob-Data-Included", "false")
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
		return recorder
	}
	firstResult := make(chan *httptest.ResponseRecorder, 1)
	go func() { firstResult <- post(body) }()
	<-firstPersisted
	secondResult := make(chan *httptest.ResponseRecorder, 1)
	go func() { secondResult <- post(body) }()
	close(releaseFirst)
	first := <-firstResult
	second := <-secondResult
	require.Equal(t, http.StatusOK, first.Code)
	require.Equal(t, http.StatusBadRequest, second.Code)
	eventCounts := map[beaconevents.EventTopic]int{}
	for range 3 {
		eventCounts[(<-events).Event]++
	}
	require.Equal(t, 1, eventCounts[beaconevents.OpExecutionPayloadGossip])
	require.Equal(t, 1, eventCounts[beaconevents.OpExecutionPayload])
	require.Equal(t, 1, eventCounts[beaconevents.OpExecutionPayloadAvailable])
	select {
	case event := <-events:
		t.Fatalf("duplicate import emitted event %s", event.Event)
	default:
	}

	forgedEnvelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	forgedEnvelope.Message.BeaconBlockRoot = root
	forgedEnvelope.Signature[0] = 1
	forged, err := json.Marshal(forgedEnvelope)
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, post(forged).Code)
}

func TestPostExecutionPayloadEnvelopeMissingBlockRequiresRetry(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	handler.gossipManager = gossipManager
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	post := func() *httptest.ResponseRecorder {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", bytes.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Eth-Consensus-Version", "gloas")
		request.Header.Set("Eth-Blob-Data-Included", "false")
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
		return recorder
	}
	fcu.OnExecutionPayloadErr = forkchoice.ErrIgnore
	require.Equal(t, http.StatusServiceUnavailable, post().Code)
	fcu.OnExecutionPayloadErr = nil
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any()).Return(nil)
	require.Equal(t, http.StatusOK, post().Code)
}

type invalidatingFullHeadStore struct {
	*forkchoice_mock.ForkChoiceStorageMock
	reads           int
	invalidateAfter int
}

func (s *invalidatingFullHeadStore) readHead() (forkchoice.ForkChoiceNode, uint64, error) {
	s.reads++
	s.HeadPayloadStatusVal = cltypes.PayloadStatusFull
	head := forkchoice.ForkChoiceNode{Root: s.HeadVal, PayloadStatus: s.HeadPayloadStatusVal}
	if s.reads == s.invalidateAfter {
		s.HeadPayloadStatusVal = cltypes.PayloadStatusPending
	}
	return head, s.HeadSlotVal, nil
}

func (s *invalidatingFullHeadStore) GetHead(*state.CachingBeaconState) (common.Hash, uint64, error) {
	head, slot, err := s.readHead()
	return head.Root, slot, err
}

func (s *invalidatingFullHeadStore) GetHeadNode() (forkchoice.ForkChoiceNode, uint64, error) {
	return s.readHead()
}

func TestEmitFullHeadV2KeepsPayloadStatusWithHeadSnapshot(t *testing.T) {
	for _, test := range []struct {
		name            string
		invalidateAfter int
	}{
		{name: "initial snapshot", invalidateAfter: 1},
		{name: "publication recheck", invalidateAfter: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			store := &invalidatingFullHeadStore{ForkChoiceStorageMock: fcu, invalidateAfter: test.invalidateAfter}
			handler.forkchoiceStore = store
			handler.emitters = beaconevents.NewEventEmitter()
			events := make(chan *beaconevents.EventStream, 1)
			subscription := handler.emitters.State().Subscribe(events)
			defer subscription.Unsubscribe()
			root := common.Hash{2}
			block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
			block.Block.Slot = 1
			headState := state.New(handler.beaconChainCfg)
			headState.SetVersion(clparams.GloasVersion)
			require.NoError(t, headState.SetSlot(1))
			require.NoError(t, headState.SetBlockRootAt(0, common.Hash{1}))
			fcu.HeadVal, fcu.HeadSlotVal = root, 1
			fcu.StateAtBlockRootVal[root] = headState

			handler.emitFullHeadV2(block, root)

			require.Len(t, events, 1, "cache invalidation must not drop a matching FULL head event")
			require.Equal(t, 2, store.reads)
			event := <-events
			require.Equal(t, beaconevents.StateHeadV2, event.Event)
			require.Equal(t, "full", event.Data.(*beaconevents.HeadV2Data).Data.PayloadStatus)
		})
	}
}

func TestEmitFullHeadV2SharesHeadCacheWithStage(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	root := common.Hash{2}
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	block.Block.Slot = 1
	headState := state.New(handler.beaconChainCfg)
	headState.SetVersion(clparams.GloasVersion)
	require.NoError(t, headState.SetSlot(1))
	require.NoError(t, headState.SetBlockRootAt(0, common.Hash{1}))
	fcu.HeadVal, fcu.HeadSlotVal = root, 1
	fcu.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty
	fcu.StateAtBlockRootVal[root] = headState
	handler.emitters = beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 4)
	subscription := handler.emitters.State().SubscribeHeadV2(events)
	defer subscription.Unsubscribe()

	stageEvent, err := beaconevents.BuildHeadV2Data(handler.beaconChainCfg, headState, 1, root, block.Block.StateRoot, "empty", false)
	require.NoError(t, err)
	require.True(t, handler.emitters.EmitHeadEventsIfCurrent(&beaconevents.HeadData{Slot: 1, Block: root}, stageEvent, func() bool {
		head, slot, err := fcu.GetHeadNode()
		return err == nil && head.Root == root && slot == 1 && beaconevents.PayloadStatusName(head.PayloadStatus) == "empty"
	}))
	fcu.HeadPayloadStatusVal = cltypes.PayloadStatusFull

	handler.emitFullHeadV2(block, root)
	fullStageEvent, err := beaconevents.BuildHeadV2Data(handler.beaconChainCfg, headState, 1, root, block.Block.StateRoot, "full", false)
	require.NoError(t, err)
	require.True(t, handler.emitters.EmitHeadEventsIfCurrent(&beaconevents.HeadData{Slot: 1, Block: root}, fullStageEvent, func() bool {
		head, slot, err := fcu.GetHeadNode()
		return err == nil && head.Root == root && slot == 1 && beaconevents.PayloadStatusName(head.PayloadStatus) == "full"
	}))

	var statuses []string
	for len(events) > 0 {
		statuses = append(statuses, (<-events).Data.(*beaconevents.HeadV2Data).Data.PayloadStatus)
	}
	require.Equal(t, []string{"empty", "full"}, statuses, "handler and stage must share the head_v2 root and payload-status cache")
}

func TestEmitFullHeadV2DoesNotCopyState(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.emitters = beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 1)
	subscription := handler.emitters.State().Subscribe(events)
	defer subscription.Unsubscribe()
	root := common.HexToHash("0x1234")
	block := &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: 1, StateRoot: common.Hash{2}, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}}
	headState := state.New(handler.beaconChainCfg)
	headState.SetVersion(clparams.GloasVersion)
	require.NoError(t, headState.SetSlot(1))
	require.NoError(t, headState.SetBlockRootAt(0, common.Hash{1}))
	fcu.HeadVal = root
	fcu.HeadSlotVal = 1
	fcu.HeadPayloadStatusVal = cltypes.PayloadStatusFull
	fcu.StateAtBlockRootVal[root] = headState
	var stateCopies atomic.Int32
	fcu.GetStateAtBlockRootFn = func(common.Hash) (*state.CachingBeaconState, error) {
		stateCopies.Add(1)
		return headState, nil
	}
	fcu.ViewStateAtBlockRootFn = func(_ common.Hash, fn func(*state.CachingBeaconState) error) error {
		return fn(headState)
	}

	handler.emitFullHeadV2(block, root)

	require.Equal(t, beaconevents.StateHeadV2, (<-events).Event)
	require.Zero(t, stateCopies.Load())
}

func TestEmitFullHeadV2DropsChangedPayloadSnapshot(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.emitters = beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 1)
	subscription := handler.emitters.State().Subscribe(events)
	defer subscription.Unsubscribe()
	root := common.HexToHash("0x1234")
	block := &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: 1, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}}
	fcu.HeadVal = root
	fcu.HeadSlotVal = 1
	fcu.HeadPayloadStatusVal = cltypes.PayloadStatusFull
	headState := state.New(handler.beaconChainCfg)
	headState.SetVersion(clparams.GloasVersion)
	require.NoError(t, headState.SetSlot(1))
	require.NoError(t, headState.SetBlockRootAt(0, common.Hash{1}))
	fcu.ViewStateAtBlockRootFn = func(_ common.Hash, fn func(*state.CachingBeaconState) error) error {
		err := fn(headState)
		fcu.HeadPayloadStatusVal = cltypes.PayloadStatusPending
		return err
	}

	handler.emitFullHeadV2(block, root)

	select {
	case event := <-events:
		t.Fatalf("unexpected event %s", event.Event)
	default:
	}
}

func TestEmitFullHeadV2DropsChangedOptimismSnapshot(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.emitters = beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 1)
	subscription := handler.emitters.State().Subscribe(events)
	defer subscription.Unsubscribe()
	root := common.HexToHash("0x1234")
	block := &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: 1, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}}
	fcu.HeadVal = root
	fcu.HeadSlotVal = 1
	fcu.HeadPayloadStatusVal = cltypes.PayloadStatusFull
	headState := state.New(handler.beaconChainCfg)
	headState.SetVersion(clparams.GloasVersion)
	require.NoError(t, headState.SetSlot(1))
	require.NoError(t, headState.SetBlockRootAt(0, common.Hash{1}))
	fcu.ViewStateAtBlockRootFn = func(_ common.Hash, fn func(*state.CachingBeaconState) error) error {
		err := fn(headState)
		fcu.IsRootOptimisticVal = true
		return err
	}

	handler.emitFullHeadV2(block, root)

	select {
	case event := <-events:
		t.Fatalf("unexpected event %s", event.Event)
	default:
	}
}

func TestGetExecutionPayloadEnvelopeDoesNotFinalizeSameSlotSideBranch(t *testing.T) {
	db, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	root := common.HexToHash("0x1234")
	slot := uint64(12)
	fcu.Envelopes[root] = &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(handler.beaconChainCfg)}
	fcu.Blocks[root] = &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: slot, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}}
	fcu.FinalizedSlotVal = slot
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 2, Root: common.HexToHash("0xbeef")}
	fcu.Ancestors[slot] = forkchoice.ForkChoiceNode{Root: common.HexToHash("0xbeef")}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, slot, common.HexToHash("0xbeef"))
	}))
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/execution_payload_envelope/"+root.Hex(), http.NoBody)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), `"finalized":false`)
}

func TestGetExecutionPayloadEnvelopeFinalizesCheckpointRootOnly(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	root := common.HexToHash("0x1234")
	slot := uint64(64)
	fcu.Envelopes[root] = &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(handler.beaconChainCfg)}
	fcu.Blocks[root] = &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: slot, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}}
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 2, Root: root}
	fcu.Ancestors[slot] = forkchoice.ForkChoiceNode{Root: root}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/execution_payload_envelope/"+root.Hex(), http.NoBody)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), `"finalized":true`)
}

func TestGetExecutionPayloadEnvelopeFinalityBoundaryMatrix(t *testing.T) {
	for _, test := range []struct {
		name      string
		slot      uint64
		ancestor  bool
		finalized bool
	}{
		{name: "earlier canonical ancestor", slot: 63, ancestor: true, finalized: true},
		{name: "descendant", slot: 65, ancestor: true, finalized: false},
		{name: "earlier side branch", slot: 63, ancestor: false, finalized: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			root := common.HexToHash("0x1234")
			finalizedRoot := common.HexToHash("0xbeef")
			fcu.Envelopes[root] = &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(handler.beaconChainCfg)}
			fcu.Blocks[root] = &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: test.slot, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}}
			fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 2, Root: finalizedRoot}
			if test.ancestor {
				fcu.Ancestors[test.slot] = forkchoice.ForkChoiceNode{Root: root}
			} else {
				fcu.Ancestors[test.slot] = forkchoice.ForkChoiceNode{Root: common.HexToHash("0xdead")}
			}
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/execution_payload_envelope/"+root.Hex(), http.NoBody)
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, request)

			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			require.Contains(t, recorder.Body.String(), fmt.Sprintf(`"finalized":%t`, test.finalized))
		})
	}
}

func TestGetExecutionPayloadEnvelopeRejectsZeroSlotsPerEpoch(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	root := common.HexToHash("0x1234")
	fcu.Envelopes[root] = &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(handler.beaconChainCfg)}
	fcu.Blocks[root] = &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: 64, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}}
	handler.beaconChainCfg.SlotsPerEpoch = 0
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/execution_payload_envelope/"+root.Hex(), http.NoBody)
	recorder := httptest.NewRecorder()

	require.NotPanics(t, func() { handler.ServeHTTP(recorder, request) })
	require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadEnvelopesClassifiesIntegrationFailureByValidationMode(t *testing.T) {
	for _, test := range []struct {
		validation string
		status     int
	}{
		{validation: "gossip", status: http.StatusAccepted},
		{validation: "consensus", status: http.StatusBadRequest},
	} {
		t.Run(test.validation, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			root := common.Hash{1}
			fcu.Blocks = map[common.Hash]*cltypes.SignedBeaconBlock{
				root: {Block: &cltypes.BeaconBlock{Slot: 12, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}},
			}
			fcu.OnExecutionPayloadErr = errors.New("integration failed")
			envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
			envelope.Message.BeaconBlockRoot = root
			body, err := json.Marshal(envelope)
			require.NoError(t, err)
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes?broadcast_validation="+test.validation, strings.NewReader(string(body)))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Eth-Blob-Data-Included", "false")
			request.Header.Set("Eth-Consensus-Version", "gloas")
			recorder := httptest.NewRecorder()

			handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)
			require.Equal(t, test.status, recorder.Code, recorder.Body.String())
		})
	}
}

// A client that gives up while the EL validates must not stop the publication, whether the
// validation was interrupted or completed.
func TestPostExecutionPayloadEnvelopePublishesAfterTheClientGaveUp(t *testing.T) {
	for _, outcome := range []struct {
		name   string
		err    error
		status int
	}{
		{name: "interrupted", err: fmt.Errorf("%w: %w", forkchoice.ErrPayloadValidationInterrupted, context.Canceled), status: http.StatusAccepted},
		{name: "validated", status: http.StatusOK},
	} {
		for _, path := range []string{
			"/eth/v1/beacon/execution_payload_envelope",
			"/eth/v1/beacon/execution_payload_envelopes?broadcast_validation=gossip",
			"/eth/v1/beacon/execution_payload_envelopes?broadcast_validation=consensus",
		} {
			t.Run(outcome.name+" "+path, func(t *testing.T) {
				_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
				gossipManager := gossip_mock.NewMockGossip(gomock.NewController(t))
				// A topic publish gives up on a done context, as the request's is here, and may
				// otherwise block for as long as its context allows.
				gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any()).
					DoAndReturn(func(ctx context.Context, _ common.Bytes4, _ string, _ []byte) error {
						if _, bounded := ctx.Deadline(); !bounded {
							return errors.New("publish without a deadline")
						}
						return ctx.Err()
					})
				handler.gossipManager = gossipManager
				handler.sentinel = &nonNilSentinelClient{}
				requestCtx, cancelRequest := context.WithCancel(t.Context())
				fcu.OnExecutionPayloadFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error {
					cancelRequest()
					return outcome.err
				}
				handler.emitters = beaconevents.NewEventEmitter()
				events := make(chan *beaconevents.EventStream, 4)
				subscription := handler.emitters.Operation().Subscribe(events)
				defer subscription.Unsubscribe()
				root := common.Hash{1}
				fcu.Blocks[root] = &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: 12, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}}
				envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
				envelope.Message.BeaconBlockRoot = root
				body, err := json.Marshal(envelope)
				require.NoError(t, err)
				request := httptest.NewRequestWithContext(requestCtx, http.MethodPost, path, bytes.NewReader(body))
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set("Eth-Consensus-Version", "gloas")
				request.Header.Set("Eth-Blob-Data-Included", "false")
				recorder := httptest.NewRecorder()

				handler.ServeHTTP(recorder, request)

				require.Equal(t, outcome.status, recorder.Code, recorder.Body.String())
				select {
				case event := <-events:
					require.Equal(t, beaconevents.OpExecutionPayloadGossip, event.Event)
				case <-time.After(time.Second):
					t.Fatal("no execution payload gossip event")
				}
			})
		}
	}
}

// The envelope can be broadcast while import is pending. Marking it as seen at that
// point would reject a retry after the EL recovers.
func TestPostExecutionPayloadEnvelopePublishesAndAllowsRetryWithoutELVerdict(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"interrupted", fmt.Errorf("%w: %w", forkchoice.ErrPayloadValidationInterrupted, context.DeadlineExceeded)},
		{"no status", fmt.Errorf("%w: %w", forkchoice.ErrIgnore, forkchoice.ErrNewPayloadNoStatus)},
	} {
		for _, path := range []string{
			"/eth/v1/beacon/execution_payload_envelope",
			"/eth/v1/beacon/execution_payload_envelopes?broadcast_validation=gossip",
			"/eth/v1/beacon/execution_payload_envelopes?broadcast_validation=consensus",
			"/eth/v1/beacon/execution_payload_envelopes?broadcast_validation=consensus_and_equivocation",
		} {
			t.Run(tc.name+" "+path, func(t *testing.T) {
				_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
				gossipManager := gossip_mock.NewMockGossip(gomock.NewController(t))
				var publishes int
				gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any()).
					DoAndReturn(func(context.Context, common.Bytes4, string, []byte) error {
						publishes++
						return nil
					}).AnyTimes()
				handler.gossipManager = gossipManager
				handler.sentinel = &nonNilSentinelClient{}
				root := common.Hash{1}
				fcu.Blocks[root] = &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: 12, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}}
				envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
				envelope.Message.BeaconBlockRoot = root
				body, err := json.Marshal(envelope)
				require.NoError(t, err)
				post := func() *httptest.ResponseRecorder {
					request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, bytes.NewReader(body))
					request.Header.Set("Content-Type", "application/json")
					request.Header.Set("Eth-Consensus-Version", "gloas")
					request.Header.Set("Eth-Blob-Data-Included", "false")
					recorder := httptest.NewRecorder()
					handler.ServeHTTP(recorder, request)
					return recorder
				}

				fcu.OnExecutionPayloadErr = tc.err
				first := post()
				require.Equal(t, http.StatusAccepted, first.Code, first.Body.String())
				require.Equal(t, 1, publishes)
				require.False(t, fcu.HasEnvelope(root))

				fcu.OnExecutionPayloadErr = nil
				second := post()
				require.Equal(t, http.StatusOK, second.Code, second.Body.String())
				require.True(t, fcu.HasEnvelope(root))
			})
		}
	}
}

// The publish window starts when publishing starts: a validation slower than a slot must not use
// it up.
func TestPostExecutionPayloadEnvelopePublishesAfterASlowValidation(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	slot := time.Duration(handler.beaconChainCfg.SecondsPerSlot) * time.Second
	const validation = 100 * time.Millisecond
	gossipManager := gossip_mock.NewMockGossip(gomock.NewController(t))
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any()).
		DoAndReturn(func(ctx context.Context, _ common.Bytes4, _ string, _ []byte) error {
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.Greater(t, time.Until(deadline), slot-validation/2, "the window must not include the validation")
			return nil
		})
	handler.gossipManager = gossipManager
	handler.sentinel = &nonNilSentinelClient{}
	fcu.OnExecutionPayloadFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error {
		time.Sleep(validation)
		return nil
	}
	root := common.Hash{1}
	fcu.Blocks[root] = &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: 12, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}}
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	envelope.Message.BeaconBlockRoot = root
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	request.Header.Set("Eth-Blob-Data-Included", "false")
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadEnvelopeGossipsPersistenceFailureBeforeReturningError(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	handler.gossipManager = gossip_mock.NewMockGossip(ctrl)
	handler.sentinel = &nonNilSentinelClient{}
	fcu.OnExecutionPayloadErr = fmt.Errorf("disk unavailable: %w", forkchoice.ErrExecutionPayloadEnvelopePersistenceFailed)

	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	handler.gossipManager.(*gossip_mock.MockGossip).EXPECT().PublishToForkDigest(
		gomock.Any(),
		gomock.Any(),
		gossip.TopicNameExecutionPayload,
		gomock.Any(),
	).DoAndReturn(func(context.Context, common.Bytes4, string, []byte) error {
		require.Empty(t, recorder.Body.String())
		return nil
	})
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/json")

	handler.postEthV1BeaconExecutionPayloadEnvelopeLegacy(recorder, request)

	require.Equal(t, http.StatusInternalServerError, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "disk unavailable")
}

func TestPostExecutionPayloadEnvelopeRejectsPreGloasVersion(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	envelope := &cltypes.SignedExecutionPayloadEnvelope{
		Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig),
	}
	body, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("Eth-Consensus-Version", clparams.FuluVersion.String())
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "Eth-Consensus-Version")
}

func TestPostExecutionPayloadEnvelopeAppliesConfiguredJSONTransactionLimit(t *testing.T) {
	for _, tc := range []struct {
		name           string
		transactions   [][]byte
		wantStatus     int
		wantForkchoice bool
	}{
		{"over limit", [][]byte{{1}, {2}, {3}}, http.StatusBadRequest, false},
		{"at limit", [][]byte{{1}, {2}}, http.StatusAccepted, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			handler.beaconChainCfg.MaxTransactionsPerPayload = 2
			fcu.OnExecutionPayloadErr = errors.New("reached forkchoice")
			envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
			envelope.Message.BeaconBlockRoot = common.HexToHash("0x1234")
			envelope.Message.Payload.Transactions = solid.NewTransactionsSSZFromTransactions(tc.transactions)
			body, err := json.Marshal(envelope)
			require.NoError(t, err)
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", strings.NewReader(string(body)))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
			request.Header.Set("Eth-Blob-Data-Included", "false")
			recorder := httptest.NewRecorder()

			handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

			require.Equal(t, tc.wantStatus, recorder.Code, recorder.Body.String())
			require.Equal(t, tc.wantForkchoice, fcu.OnExecutionPayloadCalled)
		})
	}
}

func TestPostExecutionPayloadEnvelopeRejectsSecondJSONValueBeforeForkchoice(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	envelope.Message.BeaconBlockRoot = common.HexToHash("0x5678")
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", strings.NewReader(string(body)+`{}`))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.False(t, fcu.HasEnvelope(envelope.Message.BeaconBlockRoot))
}

func TestPostExecutionPayloadEnvelopeAcceptsTrailingJSONWhitespace(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	envelope.Message.BeaconBlockRoot = common.HexToHash("0x9abc")
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", strings.NewReader(string(body)+" \n\t"))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
	request.Header.Set("Eth-Blob-Data-Included", "false")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.True(t, fcu.HasEnvelope(envelope.Message.BeaconBlockRoot))
}

func TestPostExecutionPayloadEnvelopeSuppressesPreparationDuringExecutionWork(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	executed := false
	fcu.OnExecutionPayloadFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error {
		executed = true
		finishPreparation, started := handler.payloadPreparationGate.tryBeginPreparation(0, 0)
		if started {
			finishPreparation()
		}
		require.False(t, started, "payload preparation must not overlap local envelope execution")
		return nil
	}

	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
	request.Header.Set("Eth-Blob-Data-Included", "false")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.True(t, executed)
}

func TestPostPtcDutiesDoesNotCapValidatorCount(t *testing.T) {
	_, _, _, _, headState, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0
	previousHeadForkEpoch := headState.BeaconConfig().GloasForkEpoch
	t.Cleanup(func() { headState.BeaconConfig().GloasForkEpoch = previousHeadForkEpoch })
	headState.BeaconConfig().GloasForkEpoch = 0
	headState.SetVersion(clparams.GloasVersion)
	publishPtcDutiesHead(t, syncedData, headState, common.Hash{})
	indices := make([]string, 2049)
	for i := range indices {
		indices[i] = `"1"`
	}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/duties/ptc/5", strings.NewReader("["+strings.Join(indices, ",")+"]"))
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("epoch", "5")
	request = request.WithContext(context.WithValue(request.Context(), chi.RouteCtxKey, rctx))

	_, err := handler.PostEthV1ValidatorDutiesPtc(httptest.NewRecorder(), request)
	require.NoError(t, err)
}

func TestPostPtcDutiesCountsTrailingBytesAgainstLimit(t *testing.T) {
	_, _, _, _, headState, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0
	previousHeadForkEpoch := headState.BeaconConfig().GloasForkEpoch
	t.Cleanup(func() { headState.BeaconConfig().GloasForkEpoch = previousHeadForkEpoch })
	headState.BeaconConfig().GloasForkEpoch = 0
	headState.SetVersion(clparams.GloasVersion)
	publishPtcDutiesHead(t, syncedData, headState, common.Hash{})
	postBody := func(body string) error {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/duties/ptc/5", strings.NewReader(body))
		rctx := chi.NewRouteContext()
		rctx.URLParams.Add("epoch", "5")
		request = request.WithContext(context.WithValue(request.Context(), chi.RouteCtxKey, rctx))
		_, err := handler.PostEthV1ValidatorDutiesPtc(httptest.NewRecorder(), request)
		return err
	}
	post := func(size int) error {
		const value = `["1"]`
		return postBody(value + strings.Repeat(" ", size-len(value)))
	}

	require.NoError(t, post(maxEpbsJSONSize))

	err := post(maxEpbsJSONSize + 1)
	var endpointErr *beaconhttp.EndpointError
	require.ErrorAs(t, err, &endpointErr)
	require.Equal(t, http.StatusBadRequest, endpointErr.Code)
	require.ErrorContains(t, err, "request body too large")

	err = postBody(`["1"] x`)
	require.ErrorAs(t, err, &endpointErr)
	require.Equal(t, http.StatusBadRequest, endpointErr.Code)
	require.ErrorContains(t, err, "after top-level value")
}

func scheduleForksThroughGloas(cfg *clparams.BeaconChainConfig) {
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0
	cfg.InitializeForkSchedule()
}

func TestPostExecutionPayloadBidAcceptsSSZ(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	scheduleForksThroughGloas(handler.beaconChainCfg)
	bid := &cltypes.SignedExecutionPayloadBid{
		Message: newTestExecutionPayloadBid(12, 3, 1000),
	}
	body, err := bid.EncodeSSZ(nil)
	require.NoError(t, err)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_bid", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadBid(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadBidCanonicalPluralRequiresVersionButSingularAliasDoesNot(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	scheduleForksThroughGloas(handler.beaconChainCfg)
	bid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(12, 3, 1000)}
	body, err := json.Marshal(bid)
	require.NoError(t, err)

	canonical := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_bids", bytes.NewReader(body))
	canonical.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, canonical)
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())

	legacy := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_bid", bytes.NewReader(body))
	legacy.Header.Set("Content-Type", "application/json")
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, legacy)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadEnvelopesCanonicalPluralRequiresHeadersAndValidation(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
	body, err := json.Marshal(envelope)
	require.NoError(t, err)

	for _, tc := range []struct {
		name       string
		version    string
		blobHeader string
		query      string
		message    string
	}{
		{name: "missing version", message: "Eth-Consensus-Version"},
		{name: "missing blob header", version: "gloas", message: "Eth-Blob-Data-Included"},
		{name: "invalid broadcast validation", version: "gloas", blobHeader: "false", query: "?broadcast_validation=fast", message: "broadcast_validation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes"+tc.query, bytes.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			if tc.version != "" {
				request.Header.Set("Eth-Consensus-Version", tc.version)
			}
			if tc.blobHeader != "" {
				request.Header.Set("Eth-Blob-Data-Included", tc.blobHeader)
			}
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			require.Contains(t, recorder.Body.String(), tc.message)
		})
	}
}

func TestPostExecutionPayloadBidsRejectsTrailingJSON(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	bid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(12, 3, 1000)}
	body, err := json.Marshal(bid)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_bids", strings.NewReader(string(body)+`{}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadBid(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "trailing data")
}

func TestPostExecutionPayloadBidRejectsIgnoredBid(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	scheduleForksThroughGloas(handler.beaconChainCfg)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bidService := mock_services.NewMockExecutionPayloadBidService(ctrl)
	bidService.EXPECT().ProcessMessage(gomock.Any(), gomock.Nil(), gomock.Any()).Return(fmt.Errorf("%w: proposer preferences unavailable", services.ErrIgnore))
	handler.executionPayloadBidService = bidService

	bid := &cltypes.SignedExecutionPayloadBid{
		Message: newTestExecutionPayloadBid(12, 3, 1000),
	}
	body, err := bid.EncodeSSZ(nil)
	require.NoError(t, err)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_bid", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadBid(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadBidRejectsHardIgnore(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	scheduleForksThroughGloas(handler.beaconChainCfg)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bidService := mock_services.NewMockExecutionPayloadBidService(ctrl)
	bidService.EXPECT().ProcessMessage(gomock.Any(), gomock.Nil(), gomock.Any()).Return(services.ErrIgnore)
	handler.executionPayloadBidService = bidService

	bid := &cltypes.SignedExecutionPayloadBid{
		Message: newTestExecutionPayloadBid(12, 3, 1000),
	}
	body, err := bid.EncodeSSZ(nil)
	require.NoError(t, err)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_bid", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadBid(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadBidRejectsOversizedSSZ(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_bid", strings.NewReader(strings.Repeat("\x00", int(maxSignedExecutionPayloadBidSSZSize())+1)))
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadBid(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadBidRejectsNonCanonicalSSZBeforeProcessingOrPublishing(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	handler.executionPayloadBidService = mock_services.NewMockExecutionPayloadBidService(ctrl)
	handler.gossipManager = gossip_mock.NewMockGossip(ctrl)
	handler.sentinel = &nonNilSentinelClient{}

	bid := &cltypes.SignedExecutionPayloadBid{
		Message: newTestExecutionPayloadBid(12, 3, 1000),
	}
	body, err := bid.EncodeSSZ(nil)
	require.NoError(t, err)

	const signedBidFixedSize = 4 + 96
	binary.LittleEndian.PutUint32(body, signedBidFixedSize+1)
	body = append(body, 0)
	copy(body[signedBidFixedSize+1:], body[signedBidFixedSize:])
	body[signedBidFixedSize] = 0

	var lax cltypes.SignedExecutionPayloadBid
	require.NoError(t, lax.DecodeSSZ(body, int(clparams.GloasVersion)))

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_bid", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/octet-stream")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadBid(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadBidRejectsMissingMessage(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_bid", strings.NewReader(`{}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadBid(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "missing message")
}

func TestPostExecutionPayloadBidRejectsNullCommitmentBeforeProcessingOrPublishing(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	handler.executionPayloadBidService = mock_services.NewMockExecutionPayloadBidService(ctrl)
	handler.gossipManager = gossip_mock.NewMockGossip(ctrl)
	handler.sentinel = &nonNilSentinelClient{}

	body, err := json.Marshal(&cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(12, 3, 1000)})
	require.NoError(t, err)
	const emptyCommitments = `"blob_kzg_commitments":[]`
	require.Contains(t, string(body), emptyCommitments)
	body = []byte(strings.Replace(string(body), emptyCommitments, `"blob_kzg_commitments":[null]`, 1))

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_bid", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadBid(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadBidRejectsMalformedContentType(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_bid", strings.NewReader(`{}`))
	request.Header.Set("Content-Type", "application/octet-stream; bad")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadBid(recorder, request)

	require.Equal(t, http.StatusUnsupportedMediaType, recorder.Code, recorder.Body.String())
}

func setupExecutionPayloadBidTest(t *testing.T, ctrl *gomock.Controller) (*ApiHandler, *forkchoice_mock.ForkChoiceStorageMock, *cltypes.Eth1Block) {
	t.Helper()
	return setupExecutionPayloadBidTestAt(t, ctrl, clparams.GloasVersion)
}

func setupExecutionPayloadBidTestAt(t *testing.T, ctrl *gomock.Controller, version clparams.StateVersion) (*ApiHandler, *forkchoice_mock.ForkChoiceStorageMock, *cltypes.Eth1Block) {
	t.Helper()
	_, _, _, _, postState, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	handler.beaconChainCfg.FuluForkEpoch = 0
	handler.beaconChainCfg.GloasForkEpoch = 0
	if version >= clparams.HezeVersion {
		handler.beaconChainCfg.HezeForkEpoch = 0
	}
	handler.beaconChainCfg.InitializeForkSchedule()
	copyUpgradedFixture(t, gloasPreparationState, postState)
	if version >= clparams.HezeVersion {
		require.NoError(t, postState.UpgradeToHeze())
	}
	postState.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 1})
	for range 4 {
		postState.GetBuilders().Append(&cltypes.Builder{
			Version:           handler.beaconChainCfg.PayloadBuilderVersion,
			Balance:           handler.beaconChainCfg.MinDepositAmount + 10,
			WithdrawableEpoch: handler.beaconChainCfg.FarFutureEpoch,
		})
	}
	handler.epbsPool = pool.NewEpbsPool()
	slot := postState.Slot() + 1
	proposerIndex, err := postState.GetBeaconProposerIndexForSlot(slot)
	require.NoError(t, err)
	dependentRoot, err := state.GetProposerDependentRoot(postState, state.GetEpochAtSlot(handler.beaconChainCfg, slot))
	require.NoError(t, err)
	feeRecipient := common.Address{0x42}
	handler.epbsPool.ProposerPreferences.Add(
		pool.ProposerPreferencesKey{Slot: slot, DependentRoot: dependentRoot},
		&cltypes.SignedProposerPreferences{Message: &cltypes.ProposerPreferences{
			ProposalSlot: slot, ValidatorIndex: proposerIndex, FeeRecipient: feeRecipient,
			TargetGasLimit: 30_000_000, DependentRoot: dependentRoot,
		}},
	)
	parentBid := postState.GetLatestExecutionPayloadBid()
	require.NotNil(t, parentBid)
	parentBid.ParentBlockHash = common.HexToHash("0xaaaa")
	parentBid.BlockHash = common.HexToHash("0xbbbb")
	postState.SetLatestBlockHash(parentBid.ParentBlockHash)
	require.NoError(t, handler.syncedData.OnHeadState(postState))
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().Return(slot).AnyTimes()
	clock.EXPECT().GetSlotTime(slot).Return(time.Now().Add(-time.Duration(handler.beaconChainCfg.SecondsPerSlot) * time.Second)).AnyTimes()
	handler.ethClock = clock

	baseRoot, err := postState.BlockRoot()
	require.NoError(t, err)
	forkchoiceStore.HeadVal = baseRoot
	forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty
	payload := cltypes.NewEth1Block(version, handler.beaconChainCfg)
	payload.ParentHash = parentBid.ParentBlockHash
	payload.BlockHash = common.HexToHash("0x1234")
	payload.SlotNumber = slot
	payload.FeeRecipient = feeRecipient
	payload.GasLimit = 30_000_000
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(handler.beaconChainCfg.MaxWithdrawalsPerPayload), 44)
	return handler, forkchoiceStore, payload
}

func TestGetValidatorExecutionPayloadBidLabelsTheSlotFork(t *testing.T) {
	ctrl := gomock.NewController(t)
	handler, _, payload := setupExecutionPayloadBidTestAt(t, ctrl, clparams.HezeVersion)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return([]byte{1}, nil).AnyTimes()
	engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, gomock.Any()).
		DoAndReturn(func(context.Context, []byte, clparams.StateVersion) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
			built := *payload
			return &built, &engine_types.BlobsBundle{}, nil, big.NewInt(2_000_000_000), nil
		}).AnyTimes()
	handler.engine = engine

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		fmt.Sprintf("/eth/v1/validator/execution_payload_bids/%d/3", payload.SlotNumber), http.NoBody)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Equal(t, "heze", recorder.Header().Get("Eth-Consensus-Version"))
	require.Contains(t, recorder.Body.String(), `"version":"heze"`)
}

func TestGetValidatorExecutionPayloadBidBuildsUnsignedBidWithoutGossip(t *testing.T) {
	ctrl := gomock.NewController(t)
	handler, forkchoiceStore, payload := setupExecutionPayloadBidTest(t, ctrl)
	logs := captureAllProductionLogs(t)
	slot := payload.SlotNumber
	engine := execution_client.NewMockExecutionEngine(ctrl)
	var gotFeeRecipient common.Address
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), clparams.GloasVersion).
		DoAndReturn(func(_ context.Context, _, _, _ common.Hash, attrs *engine_types.PayloadAttributes, _ clparams.StateVersion) ([]byte, error) {
			require.False(t, handler.payloadPreparationGate.idle())
			gotFeeRecipient = attrs.SuggestedFeeRecipient
			return []byte{1}, nil
		}).Times(6)
	var assembled atomic.Uint32
	engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.GloasVersion).
		DoAndReturn(func(context.Context, []byte, clparams.StateVersion) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
			built := *payload
			if call := assembled.Add(1); call > 1 {
				built.BlockHash = common.Hash{31: byte(call)}
			}
			return &built, &engine_types.BlobsBundle{}, nil, big.NewInt(2_000_000_000), nil
		}).Times(6)
	handler.engine = engine

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/v1/validator/execution_payload_bids/%d/3", slot), http.NoBody)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Equal(t, payload.FeeRecipient, gotFeeRecipient)
	require.Contains(t, recorder.Body.String(), `"builder_index":"3"`)
	require.Contains(t, recorder.Body.String(), `"block_hash":"0x0000000000000000000000000000000000000000000000000000000000001234"`)
	require.Contains(t, recorder.Body.String(), `"value":"0"`)
	require.Contains(t, recorder.Body.String(), `"execution_payment":"2"`)
	require.Contains(t, recorder.Body.String(), `"fee_recipient":"0x4200000000000000000000000000000000000000"`)
	require.NotContains(t, recorder.Body.String(), `"signature"`)
	require.NotContains(t, recorder.Body.String(), `"message"`)
	for range 4 {
		recorder = httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		require.Contains(t, recorder.Body.String(), `"block_hash":"0x0000000000000000000000000000000000000000000000000000000000001234"`)
	}

	baseRoot := forkchoiceStore.HeadVal
	forkchoiceStore.SetEnvelope(baseRoot, &cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{
			ExecutionRequests: cltypes.NewExecutionRequestsWithVersion(handler.beaconChainCfg, clparams.GloasVersion),
		},
	})
	var headSnapshots atomic.Int32
	forkchoiceStore.GetHeadNodeFn = func() (forkchoice.ForkChoiceNode, uint64, error) {
		status := cltypes.PayloadStatusEmpty
		if headSnapshots.Add(1) > 1 {
			status = cltypes.PayloadStatusFull
		}
		return forkchoice.ForkChoiceNode{Root: baseRoot, PayloadStatus: status}, forkchoiceStore.HeadSlotVal, nil
	}
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "execution parent changed")

	for _, path := range []string{
		"/eth/v1/validator/execution_payload_bid/0/3",
		"/eth/v1/validator/execution_payload_bid/18446744073709551615/3",
		fmt.Sprintf("/eth/v1/validator/execution_payload_bid/%d/4", slot),
	} {
		recorder = httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody))
		require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	}
	require.NotContains(t, logs(), "no fee recipient")
}

func TestGetValidatorExecutionPayloadBidRejectsChangedHeadBeforeBuilding(t *testing.T) {
	ctrl := gomock.NewController(t)
	handler, forkchoiceStore, payload := setupExecutionPayloadBidTest(t, ctrl)
	forkchoiceStore.HeadVal = common.Hash{0x42}
	handler.engine = execution_client.NewMockExecutionEngine(ctrl)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		fmt.Sprintf("/eth/v1/validator/execution_payload_bids/%d/3", payload.SlotNumber), http.NoBody)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "head changed")
	require.Empty(t, handler.pendingBuilderPayloads.entries)
}

func TestGetValidatorExecutionPayloadBidRevalidatesOneHeadSnapshot(t *testing.T) {
	ctrl := gomock.NewController(t)
	handler, forkchoiceStore, payload := setupExecutionPayloadBidTest(t, ctrl)
	baseRoot := forkchoiceStore.HeadVal
	forkchoiceStore.SetEnvelope(baseRoot, &cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{
			ExecutionRequests: cltypes.NewExecutionRequestsWithVersion(handler.beaconChainCfg, clparams.GloasVersion),
		},
	})
	// Model an EMPTY decision followed by a FULL snapshot of the same root.
	// Revalidation must derive the execution parent from the snapshot it checks.
	headReads := 0
	forkchoiceStore.GetHeadNodeFn = func() (forkchoice.ForkChoiceNode, uint64, error) {
		headReads++
		status := cltypes.PayloadStatusEmpty
		if headReads > 1 {
			status = cltypes.PayloadStatusFull
		}
		return forkchoice.ForkChoiceNode{Root: baseRoot, PayloadStatus: status}, forkchoiceStore.HeadSlotVal, nil
	}
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), payload.ParentHash, gomock.Any(), clparams.GloasVersion).
		Return([]byte{1}, nil)
	engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.GloasVersion).
		Return(payload, &engine_types.BlobsBundle{}, nil, big.NewInt(2_000_000_000), nil)
	handler.engine = engine
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		fmt.Sprintf("/eth/v1/validator/execution_payload_bids/%d/3", payload.SlotNumber), http.NoBody)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), "execution parent changed")
	require.Empty(t, handler.pendingBuilderPayloads.entries)
}

func TestGetValidatorExecutionPayloadBidRechecksPtcDecisionWithEnvelopeCache(t *testing.T) {
	for _, test := range []struct {
		name          string
		evictRequests bool
		buildOnFull   bool
		wantStatus    int
	}{
		{name: "cached FULL path", buildOnFull: true, wantStatus: http.StatusOK},
		{name: "cached requests with new EMPTY decision", wantStatus: http.StatusNotFound},
		{name: "unchanged FULL path after eviction", evictRequests: true, buildOnFull: true, wantStatus: http.StatusOK},
		{name: "PTC decision changes during envelope reread", evictRequests: true, wantStatus: http.StatusNotFound},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			handler, forkchoiceStore, payload := setupExecutionPayloadBidTest(t, ctrl)
			slot := payload.SlotNumber
			clock := eth_clock.NewMockEthereumClock(ctrl)
			clock.EXPECT().GetCurrentSlot().Return(slot - 1).AnyTimes()
			clock.EXPECT().GetSlotTime(slot).Return(time.Now().Add(-time.Minute)).AnyTimes()
			handler.ethClock = clock
			require.NoError(t, handler.syncedData.ViewHeadStateWithIdentity(func(head *state.CachingBeaconState, _ common.Hash, _ uint64) error {
				require.Equal(t, slot-1, head.LatestBlockHeader().Slot)
				payload.ParentHash = head.GetLatestExecutionPayloadBid().BlockHash
				return nil
			}))
			baseRoot := forkchoiceStore.HeadVal
			forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusFull
			buildOnFull := true
			forkchoiceStore.ShouldBuildOnFullVal = &buildOnFull
			envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
				ExecutionRequests: cltypes.NewExecutionRequestsWithVersion(handler.beaconChainCfg, clparams.GloasVersion),
			}}
			forkchoiceStore.SetEnvelope(baseRoot, envelope)
			var envelopeReads atomic.Int32
			forkchoiceStore.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
				if envelopeReads.Add(1) == 2 {
					buildOnFull = test.buildOnFull
				}
				return envelope, nil
			}
			engine := execution_client.NewMockExecutionEngine(ctrl)
			engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), payload.ParentHash, gomock.Any(), clparams.GloasVersion).
				Return([]byte{1}, nil)
			engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.GloasVersion).
				DoAndReturn(func(context.Context, []byte, clparams.StateVersion) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
					if test.evictRequests {
						handler.parentExecutionRequests.Remove(baseRoot)
					} else {
						buildOnFull = test.buildOnFull
					}
					return payload, &engine_types.BlobsBundle{}, nil, big.NewInt(2_000_000_000), nil
				})
			handler.engine = engine
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
				fmt.Sprintf("/eth/v1/validator/execution_payload_bids/%d/3", slot), http.NoBody)
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, request)

			wantReads := 1
			if test.evictRequests {
				wantReads = 2
			}
			require.EqualValues(t, wantReads, envelopeReads.Load())
			require.Equal(t, baseRoot, forkchoiceStore.HeadVal)
			require.Equal(t, cltypes.PayloadStatusFull, forkchoiceStore.HeadPayloadStatusVal)
			require.Equal(t, test.wantStatus, recorder.Code, recorder.Body.String())
			if test.wantStatus == http.StatusNotFound {
				require.Contains(t, recorder.Body.String(), "execution parent changed")
				require.Empty(t, handler.pendingBuilderPayloads.entries)
				return
			}
			require.Len(t, handler.pendingBuilderPayloads.entries, 1)
		})
	}
}

func TestGetValidatorExecutionPayloadBidRevalidatesEmptyFallback(t *testing.T) {
	for _, test := range []struct {
		name                       string
		recoverEnvelope            bool
		changeHead                 bool
		changeHeadDuringResolution bool
		duringEnvelopeRead         func(*forkchoice_mock.ForkChoiceStorageMock)
		wantStatus                 int
		wantError                  string
	}{
		{name: "unreadable FULL envelope", wantStatus: http.StatusOK},
		{name: "FULL envelope becomes readable", recoverEnvelope: true, wantStatus: http.StatusNotFound, wantError: "execution parent changed"},
		{name: "beacon head changes", changeHead: true, wantStatus: http.StatusNotFound, wantError: "head changed"},
		{name: "beacon head changes during head resolution", changeHeadDuringResolution: true, wantStatus: http.StatusNotFound, wantError: "head changed"},
		{
			name: "beacon head changes during envelope read",
			duringEnvelopeRead: func(store *forkchoice_mock.ForkChoiceStorageMock) {
				store.HeadVal = common.Hash{0x99}
			},
			wantStatus: http.StatusNotFound, wantError: "head changed",
		},
		{
			name: "payload status changes during envelope read",
			duringEnvelopeRead: func(store *forkchoice_mock.ForkChoiceStorageMock) {
				store.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty
			},
			wantStatus: http.StatusNotFound, wantError: "head changed",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			handler, forkchoiceStore, payload := setupExecutionPayloadBidTest(t, ctrl)
			baseRoot := forkchoiceStore.HeadVal
			forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusFull
			forkchoiceStore.SetEnvelope(baseRoot, &cltypes.SignedExecutionPayloadEnvelope{
				Message: &cltypes.ExecutionPayloadEnvelope{
					ExecutionRequests: cltypes.NewExecutionRequestsWithVersion(handler.beaconChainCfg, clparams.GloasVersion),
				},
			})
			// A transient read error keeps HasEnvelope true. Production must still
			// be allowed to return its EMPTY-parent fallback while that error persists.
			envelopeReadErr := errors.New("envelope storage unavailable")
			forkchoiceStore.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
				return nil, envelopeReadErr
			}
			engine := execution_client.NewMockExecutionEngine(ctrl)
			engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), payload.ParentHash, gomock.Any(), clparams.GloasVersion).
				Return([]byte{1}, nil)
			engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.GloasVersion).
				DoAndReturn(func(context.Context, []byte, clparams.StateVersion) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
					if test.recoverEnvelope {
						forkchoiceStore.ReadEnvelopeFromDiskFunc = nil
					}
					if test.changeHead {
						forkchoiceStore.HeadVal = common.Hash{0x99}
					}
					if test.changeHeadDuringResolution {
						forkchoiceStore.GetHeadNodeFn = func() (forkchoice.ForkChoiceNode, uint64, error) {
							forkchoiceStore.HeadVal = common.Hash{0x99}
							return forkchoice.ForkChoiceNode{Root: forkchoiceStore.HeadVal, PayloadStatus: cltypes.PayloadStatusPending}, forkchoiceStore.HeadSlotVal, nil
						}
					}
					if test.duringEnvelopeRead != nil {
						// Apply the change during revalidation's disk read, after its head snapshot.
						forkchoiceStore.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
							test.duringEnvelopeRead(forkchoiceStore)
							return nil, envelopeReadErr
						}
					}
					return payload, &engine_types.BlobsBundle{}, nil, big.NewInt(2_000_000_000), nil
				})
			handler.engine = engine
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
				fmt.Sprintf("/eth/v1/validator/execution_payload_bids/%d/3", payload.SlotNumber), http.NoBody)
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, request)

			require.Equal(t, test.wantStatus, recorder.Code, recorder.Body.String())
			if test.wantError != "" {
				require.Contains(t, recorder.Body.String(), test.wantError)
				require.Empty(t, handler.pendingBuilderPayloads.entries)
				return
			}
			var response struct {
				Data *cltypes.ExecutionPayloadBid `json:"data"`
			}
			require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
			require.NotNil(t, response.Data)
			require.Equal(t, payload.ParentHash, response.Data.ParentBlockHash)
			require.Equal(t, payload.BlockHash, response.Data.BlockHash)
		})
	}
}

func TestGetValidatorExecutionPayloadBidRejectsInactiveBuilder(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, _, _, _, postState, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	handler.beaconChainCfg.FuluForkEpoch = 0
	handler.beaconChainCfg.GloasForkEpoch = 0
	handler.beaconChainCfg.InitializeForkSchedule()
	require.NoError(t, postState.UpgradeToFulu())
	require.NoError(t, postState.UpgradeToGloas())
	postState.GetBuilders().Append(&cltypes.Builder{})
	require.NoError(t, handler.syncedData.OnHeadState(postState))
	slot := postState.Slot() + 1
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().Return(slot).AnyTimes()
	clock.EXPECT().GetSlotTime(slot).Return(time.Now()).AnyTimes()
	handler.ethClock = clock
	baseRoot, err := postState.BlockRoot()
	require.NoError(t, err)
	forkchoiceStore.HeadVal = baseRoot
	forkchoiceStore.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty
	payload := cltypes.NewEth1Block(clparams.GloasVersion, handler.beaconChainCfg)
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(handler.beaconChainCfg.MaxWithdrawalsPerPayload), 44)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), clparams.GloasVersion).
		Return([]byte{1}, nil).AnyTimes()
	engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.GloasVersion).
		Return(payload, &engine_types.BlobsBundle{}, nil, big.NewInt(1), nil).AnyTimes()
	handler.engine = engine

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		fmt.Sprintf("/eth/v1/validator/execution_payload_bids/%d/0", slot), http.NoBody)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestGetValidatorExecutionPayloadEnvelopeBuildsFromSelectedLocalBid(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, _, _, _, _, handler, _, _, forkchoiceStore, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0
	slot := uint64(3)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().Return(slot).AnyTimes()
	handler.ethClock = clock

	payloadHash := common.HexToHash("0x1234")
	payload := cltypes.NewEth1Block(clparams.GloasVersion, handler.beaconChainCfg)
	payload.BlockHash = payloadHash
	payload.SlotNumber = slot
	executionRequests := cltypes.NewExecutionRequestsWithVersion(handler.beaconChainCfg, clparams.GloasVersion)
	pending := &selfBuildPayload{
		Payload:           payload,
		ExecutionRequests: executionRequests,
	}
	for i := byte(1); i <= 4; i++ {
		handler.selfBuildPayloads.Add(common.Hash{i}, &selfBuildPayload{Payload: cltypes.NewEth1Block(clparams.GloasVersion, handler.beaconChainCfg)})
	}
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	block.Block.Slot = slot
	block.Block.ParentRoot = common.HexToHash("0xabcd")
	block.Block.Body.SignedExecutionPayloadBid.Message.BuilderIndex = 3
	block.Block.Body.SignedExecutionPayloadBid.Message.Slot = slot
	block.Block.Body.SignedExecutionPayloadBid.Message.BlockHash = payloadHash
	executionRequestsRoot, err := executionRequests.HashSSZ()
	require.NoError(t, err)
	block.Block.Body.SignedExecutionPayloadBid.Message.ExecutionRequestsRoot = common.Hash(executionRequestsRoot)
	_, ok := handler.pendingBuilderPayloads.Add(slot, block.Block.Body.SignedExecutionPayloadBid.Message, pending)
	require.True(t, ok)
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	forkchoiceStore.Blocks[common.Hash(blockRoot)] = block

	forkchoiceStore.HeadVal = common.HexToHash("0xffff")
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		fmt.Sprintf("/eth/v1/validator/execution_payload_envelopes/%d/%s", slot, common.Hash(blockRoot)), http.NoBody)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())

	forkchoiceStore.HeadVal = common.Hash(blockRoot)
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), `"builder_index":"3"`)
	require.Contains(t, recorder.Body.String(), `"block_hash":"0x0000000000000000000000000000000000000000000000000000000000001234"`)

	forkchoiceStore.HeadVal = common.HexToHash("0xeeee")
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
}

func TestPendingBuilderPayloadStoreRefusesEvictionUntilSlotExpires(t *testing.T) {
	store := newPendingBuilderPayloadStore(1)
	firstHash := common.HexToHash("0x01")
	secondHash := common.HexToHash("0x02")
	first := &selfBuildPayload{}
	second := &selfBuildPayload{}

	firstBid := newTestExecutionPayloadBid(3, 1, 0)
	firstBid.BlockHash = firstHash
	secondBid := newTestExecutionPayloadBid(3, 1, 0)
	secondBid.BlockHash = secondHash
	_, ok := store.Add(3, firstBid, first)
	require.True(t, ok)
	coalesced, ok := store.Add(3, secondBid, second)
	require.True(t, ok)
	require.Equal(t, firstHash, coalesced.BlockHash)
	got, ok := store.Get(3, firstBid)
	require.True(t, ok)
	require.Same(t, first, got)
	_, ok = store.Get(3, secondBid)
	require.False(t, ok)
	thirdBid := newTestExecutionPayloadBid(3, 2, 0)
	thirdBid.BlockHash = secondHash
	coalescedForOtherBuilder, ok := store.Add(3, thirdBid, second)
	require.True(t, ok)
	require.Equal(t, uint64(2), coalescedForOtherBuilder.BuilderIndex)
	require.Equal(t, firstHash, coalescedForOtherBuilder.BlockHash)
	got, ok = store.Get(3, coalescedForOtherBuilder)
	require.True(t, ok)
	require.Same(t, first, got)
	require.Len(t, store.entries, 1)
	fourthBid := newTestExecutionPayloadBid(4, 2, 0)
	fourthBid.BlockHash = secondHash
	_, ok = store.Add(4, fourthBid, second)
	require.True(t, ok)
	_, ok = store.Get(4, firstBid)
	require.False(t, ok)

	headAwareStore := newPendingBuilderPayloadStore(2)
	firstBid.ParentBlockRoot = common.Hash{1}
	secondBid.ParentBlockRoot = common.Hash{2}
	_, ok = headAwareStore.Add(3, firstBid, first)
	require.True(t, ok)
	differentHead, ok := headAwareStore.Add(3, secondBid, second)
	require.True(t, ok)
	require.Equal(t, common.Hash{2}, differentHead.ParentBlockRoot)
	_, firstStillAvailable := headAwareStore.Get(3, firstBid)
	require.True(t, firstStillAvailable)
}

func TestAggregatePayloadAttestationMessagesFiltersAndLimits(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.PtcSize = 5
	cfg.MaxPayloadAttestations = 2
	ptc := fixedPTCProvider{ptc: map[uint64][]uint64{12: {10, 11, 12, 13, 14}}}

	first := common.HexToHash("0x1111")
	second := common.HexToHash("0x2222")
	third := common.HexToHash("0x3333")
	messages := []*cltypes.PayloadAttestationMessage{
		newTestPayloadAttestationMessage(t, 10, first),
		newTestPayloadAttestationMessage(t, 10, first),
		newTestPayloadAttestationMessage(t, 11, first),
		newTestPayloadAttestationMessage(t, 12, first),
		newTestPayloadAttestationMessage(t, 12, second),
		newTestPayloadAttestationMessage(t, 99, second),
		newTestPayloadAttestationMessage(t, 14, third),
	}

	attestations, err := aggregatePayloadAttestationMessages(&cfg, clparams.GloasVersion, ptc, messages)

	require.NoError(t, err)
	require.Equal(t, 2, attestations.Len())
	require.Equal(t, first, attestations.Get(0).Data.BeaconBlockRoot)
	require.Equal(t, []int{0, 1, 2}, attestations.Get(0).AggregationBits.GetOnIndices())
	require.Equal(t, second, attestations.Get(1).Data.BeaconBlockRoot)
	require.Equal(t, []int{2}, attestations.Get(1).AggregationBits.GetOnIndices())
}

func TestAggregatePayloadAttestationMessagesUsesIzarPtcSize(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.PtcSizeIzar = 3
	ptc := fixedPTCProvider{ptc: map[uint64][]uint64{12: {10, 11, 12}}}

	attestations, err := aggregatePayloadAttestationMessages(&cfg, clparams.IzarVersion, ptc, []*cltypes.PayloadAttestationMessage{
		newTestPayloadAttestationMessage(t, 11, common.HexToHash("0x1111")),
	})

	require.NoError(t, err)
	require.Equal(t, 1, attestations.Len())
	require.Equal(t, 3, attestations.Get(0).AggregationBits.BitCap())
	require.Equal(t, []int{1}, attestations.Get(0).AggregationBits.GetOnIndices())
}

func TestAggregatePoolPayloadAttestationMessagesSizesBitsByMessageSlot(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = 0, 0, 0, 0, 1
	hezeSlot, izarSlot := cfg.SlotsPerEpoch-1, cfg.SlotsPerEpoch
	hezePTC := make([]uint64, cfg.PtcSize)
	for i := range hezePTC {
		hezePTC[i] = uint64(1000 + i)
	}
	hezePTC[40] = 140
	izarPTC := make([]uint64, cfg.PtcSizeIzar)
	for i := range izarPTC {
		izarPTC[i] = uint64(2000 + i)
	}
	izarPTC[3] = 7
	ptc := fixedPTCProvider{ptc: map[uint64][]uint64{hezeSlot: hezePTC, izarSlot: izarPTC}}
	hezeMessage := newTestPayloadAttestationMessage(t, 140, common.HexToHash("0x1111"))
	hezeMessage.Data.Slot = hezeSlot
	izarMessage := newTestPayloadAttestationMessage(t, 7, common.HexToHash("0x2222"))
	izarMessage.Data.Slot = izarSlot

	attestations, err := aggregatePoolPayloadAttestationMessages(&cfg, clparams.IzarVersion, ptc, []*cltypes.PayloadAttestationMessage{hezeMessage, izarMessage})

	require.NoError(t, err)
	require.Equal(t, 2, attestations.Len())
	bySlot := map[uint64]*cltypes.PayloadAttestation{}
	for i := range attestations.Len() {
		bySlot[attestations.Get(i).Data.Slot] = attestations.Get(i)
	}
	require.Equal(t, int(cfg.PtcSize), bySlot[hezeSlot].AggregationBits.BitCap())
	require.Equal(t, []int{40}, bySlot[hezeSlot].AggregationBits.GetOnIndices())
	require.Equal(t, int(cfg.PtcSizeIzar), bySlot[izarSlot].AggregationBits.BitCap())
	require.Equal(t, []int{3}, bySlot[izarSlot].AggregationBits.GetOnIndices())

	// A block of the fork epoch carries the previous slot's attestations with its own size: the upgrade cuts that PTC.
	ptc.ptc[hezeSlot] = hezePTC[:cfg.PtcSizeIzar]
	hezeMessage = newTestPayloadAttestationMessage(t, 1003, common.HexToHash("0x1111"))
	hezeMessage.Data.Slot = hezeSlot
	attestations, err = aggregatePayloadAttestationMessages(&cfg, clparams.IzarVersion, ptc, []*cltypes.PayloadAttestationMessage{hezeMessage})
	require.NoError(t, err)
	require.Equal(t, 1, attestations.Len())
	require.Equal(t, int(cfg.PtcSizeIzar), attestations.Get(0).AggregationBits.BitCap())
	require.Equal(t, []int{3}, attestations.Get(0).AggregationBits.GetOnIndices())
}

func TestAggregatePayloadAttestationMessagesIncludesDuplicatePTCPositions(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.PtcSize = 3
	cfg.MaxPayloadAttestations = 1
	ptc := fixedPTCProvider{ptc: map[uint64][]uint64{12: {10, 10, 11}}}
	root := common.HexToHash("0x1111")

	attestations, err := aggregatePayloadAttestationMessages(&cfg, clparams.GloasVersion, ptc, []*cltypes.PayloadAttestationMessage{
		newTestPayloadAttestationMessage(t, 10, root),
		newTestPayloadAttestationMessage(t, 11, root),
	})

	require.NoError(t, err)
	require.Equal(t, 1, attestations.Len())
	require.Equal(t, []int{0, 1, 2}, attestations.Get(0).AggregationBits.GetOnIndices())
}

func TestAggregatePayloadAttestationMessagesSkipsMalformedSignatureGroup(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.PtcSize = 2
	cfg.MaxPayloadAttestations = 2
	ptc := fixedPTCProvider{ptc: map[uint64][]uint64{12: {10, 11}}}
	badRoot := common.HexToHash("0x1111")
	goodRoot := common.HexToHash("0x2222")
	bad := newTestPayloadAttestationMessage(t, 10, badRoot)
	bad.Signature = common.Bytes96{0x01}

	attestations, err := aggregatePayloadAttestationMessages(&cfg, clparams.GloasVersion, ptc, []*cltypes.PayloadAttestationMessage{
		bad,
		newTestPayloadAttestationMessage(t, 11, goodRoot),
	})

	require.NoError(t, err)
	require.Equal(t, 1, attestations.Len())
	require.Equal(t, goodRoot, attestations.Get(0).Data.BeaconBlockRoot)
	require.Equal(t, []int{1}, attestations.Get(0).AggregationBits.GetOnIndices())
}

func TestAggregatePayloadAttestationMessagesSkipsInfiniteAggregate(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.PtcSize = 3
	cfg.MaxPayloadAttestations = 2
	ptc := fixedPTCProvider{ptc: map[uint64][]uint64{12: {10, 11, 12}}}
	root := common.HexToHash("0x1111")
	first := newTestPayloadAttestationMessage(t, 10, root)
	second := newTestPayloadAttestationMessage(t, 11, root)
	affine := new(blst.P2Affine).Uncompress(first.Signature[:])
	require.NotNil(t, affine)
	second.Signature = common.Bytes96(new(blst.P2).Sub(affine).ToAffine().Compress())
	surviving := newTestPayloadAttestationMessage(t, 12, root)
	surviving.Data.PayloadPresent = !first.Data.PayloadPresent

	attestations, err := aggregatePayloadAttestationMessages(&cfg, clparams.GloasVersion, ptc, []*cltypes.PayloadAttestationMessage{
		first,
		second,
		surviving,
	})

	require.NoError(t, err)
	require.Equal(t, 1, attestations.Len())
	require.Equal(t, root, attestations.Get(0).Data.BeaconBlockRoot)
	require.Equal(t, surviving.Data.PayloadPresent, attestations.Get(0).Data.PayloadPresent)
	require.Equal(t, []int{2}, attestations.Get(0).AggregationBits.GetOnIndices())
}

func TestAggregatePayloadAttestationMessagesSkipsUnavailablePTC(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.PtcSize = 2
	cfg.MaxPayloadAttestations = 2
	ptc := fixedPTCProvider{
		ptc: map[uint64][]uint64{12: {10, 11}},
		err: map[uint64]error{13: errors.New("ptc unavailable")},
	}
	goodRoot := common.HexToHash("0x1111")
	skipped := newTestPayloadAttestationMessage(t, 10, common.HexToHash("0x2222"))
	skipped.Data.Slot = 13

	attestations, err := aggregatePayloadAttestationMessages(&cfg, clparams.GloasVersion, ptc, []*cltypes.PayloadAttestationMessage{
		skipped,
		newTestPayloadAttestationMessage(t, 10, goodRoot),
	})

	require.NoError(t, err)
	require.Equal(t, 1, attestations.Len())
	require.Equal(t, goodRoot, attestations.Get(0).Data.BeaconBlockRoot)
}

func TestSnapshotPayloadAttestationPTCsCopiesMessageSlots(t *testing.T) {
	source := []uint64{10, 11}
	provider := fixedPTCProvider{
		ptc: map[uint64][]uint64{
			12: source,
			13: {20, 21},
		},
	}
	msg := newTestPayloadAttestationMessage(t, 10, common.Hash{})

	snapshot := snapshotPayloadAttestationPTCs(provider, []*cltypes.PayloadAttestationMessage{
		nil,
		{Data: nil},
		msg,
	})

	source[0] = 99
	ptc, err := snapshot.GetPTC(12)
	require.NoError(t, err)
	require.Equal(t, []uint64{10, 11}, ptc)
	_, err = snapshot.GetPTC(13)
	require.Error(t, err)
}

type fixedPTCProvider struct {
	ptc map[uint64][]uint64
	err map[uint64]error
}

func (p fixedPTCProvider) GetPTC(slot uint64) ([]uint64, error) {
	if err := p.err[slot]; err != nil {
		return nil, err
	}
	return p.ptc[slot], nil
}

func newTestPayloadAttestationMessage(t *testing.T, validatorIndex uint64, beaconBlockRoot common.Hash) *cltypes.PayloadAttestationMessage {
	t.Helper()
	privateKey, err := bls.GenerateKey()
	require.NoError(t, err)
	var signingMessage [32]byte
	signingMessage[0] = byte(validatorIndex)
	signature := privateKey.Sign(signingMessage[:])
	var signatureBytes common.Bytes96
	copy(signatureBytes[:], signature.Bytes())
	return &cltypes.PayloadAttestationMessage{
		ValidatorIndex: validatorIndex,
		Data: &cltypes.PayloadAttestationData{
			BeaconBlockRoot:   beaconBlockRoot,
			Slot:              12,
			PayloadPresent:    true,
			BlobDataAvailable: true,
		},
		Signature: signatureBytes,
	}
}

func TestPostValidatorProposerPreferencesAcceptsBatchJSON(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.epbsPool = pool.NewEpbsPool()
	proposalSlot := handler.ethClock.GetCurrentSlot() + 4
	body, err := json.Marshal([]*cltypes.SignedProposerPreferences{
		{
			Message: &cltypes.ProposerPreferences{
				DependentRoot:  common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111"),
				ProposalSlot:   proposalSlot,
				ValidatorIndex: 1,
				FeeRecipient:   common.HexToAddress("0x2222222222222222222222222222222222222222"),
				TargetGasLimit: 30_000_000,
			},
		},
		{
			Message: &cltypes.ProposerPreferences{
				DependentRoot:  common.HexToHash("0x3333333333333333333333333333333333333333333333333333333333333333"),
				ProposalSlot:   proposalSlot + 1,
				ValidatorIndex: 2,
				FeeRecipient:   common.HexToAddress("0x4444444444444444444444444444444444444444"),
				TargetGasLimit: 30_000_001,
			},
		},
	})
	require.NoError(t, err)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/proposer_preferences", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	_, ok := handler.epbsPool.ProposerPreferences.Get(pool.ProposerPreferencesKey{
		Slot:          proposalSlot,
		DependentRoot: common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111"),
	})
	require.True(t, ok)
	_, ok = handler.epbsPool.ProposerPreferences.Get(pool.ProposerPreferencesKey{
		Slot:          proposalSlot + 1,
		DependentRoot: common.HexToHash("0x3333333333333333333333333333333333333333333333333333333333333333"),
	})
	require.True(t, ok)
}

func TestPostProposerPreferencesStoresValidatedPreferenceOnce(t *testing.T) {
	ctrl := gomock.NewController(t)
	epbsPool := pool.NewEpbsPool()
	preference := &cltypes.SignedProposerPreferences{
		Message: &cltypes.ProposerPreferences{
			DependentRoot: common.Hash{0x11},
			ProposalSlot:  32,
		},
	}
	service := mock_services.NewMockProposerPreferencesService(ctrl)
	service.EXPECT().ProcessMessage(gomock.Any(), nil, preference).DoAndReturn(
		func(_ context.Context, _ *uint64, msg *cltypes.SignedProposerPreferences) error {
			epbsPool.ProposerPreferences.Add(pool.ProposerPreferencesKey{
				Slot:          msg.Message.ProposalSlot,
				DependentRoot: msg.Message.DependentRoot,
			}, msg)
			return nil
		},
	)
	handler := &ApiHandler{
		epbsPool:                   epbsPool,
		proposerPreferencesService: service,
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/proposer_preferences", http.NoBody)

	handler.postProposerPreferences(recorder, request, []*cltypes.SignedProposerPreferences{preference})

	require.Equal(t, http.StatusOK, recorder.Code)
	stored, ok := epbsPool.GetPreference(preference.Message.ProposalSlot, preference.Message.DependentRoot)
	require.True(t, ok)
	require.Same(t, preference, stored)
}

func TestPostProposerPreferencesPublishResultsAndDigest(t *testing.T) {
	publishErr := errors.New("publish failed")
	digestErr := errors.New("digest failed")
	for _, test := range []struct {
		name            string
		proposalEpoch   uint64
		computeErr      error
		publishErr      error
		wantStatus      int
		wantDigestEpoch uint64
		wantFailures    []poolingFailure
	}{
		{
			name:            "publish error",
			proposalEpoch:   3,
			publishErr:      publishErr,
			wantStatus:      http.StatusBadRequest,
			wantDigestEpoch: 3,
			wantFailures:    []poolingFailure{{Index: 0, Message: publishErr.Error()}},
		},
		{
			name:            "fork digest error",
			proposalEpoch:   3,
			computeErr:      digestErr,
			wantStatus:      http.StatusInternalServerError,
			wantDigestEpoch: 3,
		},
		{
			name:            "current Gloas digest before next epoch BPO",
			proposalEpoch:   4,
			wantStatus:      http.StatusOK,
			wantDigestEpoch: 3,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			cfg := clparams.MainnetBeaconConfig
			cfg.AltairForkEpoch = 0
			cfg.BellatrixForkEpoch = 0
			cfg.CapellaForkEpoch = 0
			cfg.DenebForkEpoch = 0
			cfg.ElectraForkEpoch = 0
			cfg.FuluForkEpoch = 0
			cfg.GloasForkEpoch = 3
			clock := eth_clock.NewMockEthereumClock(ctrl)
			clock.EXPECT().GetCurrentEpoch().Return(uint64(3)).AnyTimes()
			var computedEpochs []uint64
			clock.EXPECT().ComputeForkDigest(gomock.Any()).DoAndReturn(func(epoch uint64) (common.Bytes4, error) {
				computedEpochs = append(computedEpochs, epoch)
				if test.computeErr != nil {
					return common.Bytes4{}, test.computeErr
				}
				return common.Bytes4{byte(epoch)}, nil
			})

			preference := &cltypes.SignedProposerPreferences{Message: &cltypes.ProposerPreferences{
				ProposalSlot: test.proposalEpoch * cfg.SlotsPerEpoch,
			}}
			service := mock_services.NewMockProposerPreferencesService(ctrl)
			service.EXPECT().ProcessMessage(gomock.Any(), gomock.Nil(), preference).Return(nil)
			gossipManager := gossip_mock.NewMockGossip(ctrl)
			var publishedDigests []common.Bytes4
			if test.computeErr == nil {
				gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameProposerPreferences, gomock.Any()).
					DoAndReturn(func(_ context.Context, digest common.Bytes4, _ string, _ []byte) error {
						publishedDigests = append(publishedDigests, digest)
						return test.publishErr
					})
			}
			handler := &ApiHandler{
				beaconChainCfg:             &cfg,
				ethClock:                   clock,
				gossipManager:              gossipManager,
				logger:                     log.Root(),
				proposerPreferencesService: service,
				sentinel:                   &nonNilSentinelClient{},
			}
			recorder := httptest.NewRecorder()
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/proposer_preferences", http.NoBody)

			handler.postProposerPreferences(recorder, request, []*cltypes.SignedProposerPreferences{preference})

			require.Equal(t, test.wantStatus, recorder.Code, recorder.Body.String())
			require.Equal(t, []uint64{test.wantDigestEpoch}, computedEpochs)
			if test.computeErr == nil {
				require.Equal(t, []common.Bytes4{{byte(test.wantDigestEpoch)}}, publishedDigests)
			}
			if test.wantFailures != nil {
				var response poolingError
				require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
				require.Equal(t, test.wantFailures, response.Failures)
			}
		})
	}
}

func TestPostProposerPreferencesAcknowledgesOnlyIdenticalRetries(t *testing.T) {
	for _, test := range []struct {
		name       string
		change     func(*cltypes.SignedProposerPreferences)
		wantStatus int
	}{
		{name: "identical retry", wantStatus: http.StatusOK},
		{name: "different fee recipient", change: func(p *cltypes.SignedProposerPreferences) { p.Message.FeeRecipient[0]++ }, wantStatus: http.StatusBadRequest},
		{name: "different gas limit", change: func(p *cltypes.SignedProposerPreferences) { p.Message.TargetGasLimit++ }, wantStatus: http.StatusBadRequest},
		{name: "different validator", change: func(p *cltypes.SignedProposerPreferences) { p.Message.ValidatorIndex++ }, wantStatus: http.StatusBadRequest},
		{name: "different signature", change: func(p *cltypes.SignedProposerPreferences) { p.Signature[0]++ }, wantStatus: http.StatusBadRequest},
		{name: "different XMSS signature", change: func(p *cltypes.SignedProposerPreferences) { p.XMSSSignature[0]++ }, wantStatus: http.StatusBadRequest},
	} {
		for _, withService := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/service=%t", test.name, withService), func(t *testing.T) {
				ctrl := gomock.NewController(t)
				config := clparams.MainnetBeaconConfig
				config.GloasForkEpoch = 3
				// Keep the request well inside the valid time window without sleeping.
				config.SecondsPerSlot = uint64(time.Hour / time.Second)
				stored := &cltypes.SignedProposerPreferences{
					Message: &cltypes.ProposerPreferences{
						ProposalSlot: 96, ValidatorIndex: 42, DependentRoot: common.Hash{0x11},
						FeeRecipient: common.Address{0x22}, TargetGasLimit: 30_000_000,
					},
					Signature:     common.Bytes96{0x33},
					XMSSSignature: pqXMSSSignature(),
				}
				epbsPool := pool.NewEpbsPool()
				epbsPool.ProposerPreferences.Add(pool.ProposerPreferencesKey{
					Slot:          stored.Message.ProposalSlot,
					DependentRoot: stored.Message.DependentRoot,
				}, stored)
				clock := eth_clock.NewMockEthereumClock(ctrl)
				genesisTime := uint64(time.Now().Unix()) - (stored.Message.ProposalSlot-1)*config.SecondsPerSlot
				clock.EXPECT().Now().DoAndReturn(time.Now).AnyTimes()
				clock.EXPECT().GenesisTime().Return(genesisTime).AnyTimes()
				clock.EXPECT().GetCurrentSlot().Return(stored.Message.ProposalSlot - 1).AnyTimes()
				clock.EXPECT().GetCurrentEpoch().Return((stored.Message.ProposalSlot - 1) / config.SlotsPerEpoch).AnyTimes()
				gossipManager := gossip_mock.NewMockGossip(ctrl)
				handler := &ApiHandler{
					epbsPool:       epbsPool,
					beaconChainCfg: &config,
					ethClock:       clock,
					gossipManager:  gossipManager,
					sentinel:       &nonNilSentinelClient{},
				}
				if withService {
					handler.proposerPreferencesService = services.NewProposerPreferencesService(nil, nil, clock, &config, epbsPool, nil)
					forkDigest := common.Bytes4{0xaa, 0xbb, 0xcc, 0xdd}
					publishCount := 1
					if test.change == nil {
						publishCount = 2
					}
					clock.EXPECT().ComputeForkDigest(uint64(3)).Return(forkDigest, nil).Times(publishCount)
					gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), forkDigest, gossip.TopicNameProposerPreferences, gomock.Any()).Return(nil).Times(publishCount)
				}
				retry := stored.Clone().(*cltypes.SignedProposerPreferences)
				submitted := stored.Clone().(*cltypes.SignedProposerPreferences)
				if test.change != nil {
					test.change(submitted)
				}
				recorder := httptest.NewRecorder()
				request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/proposer_preferences", http.NoBody)

				handler.postProposerPreferences(recorder, request, []*cltypes.SignedProposerPreferences{retry, submitted})

				require.Equal(t, test.wantStatus, recorder.Code, recorder.Body.String())
				if test.wantStatus != http.StatusOK {
					var response poolingError
					require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
					require.Len(t, response.Failures, 1)
					require.Equal(t, 1, response.Failures[0].Index)
				}
				retained, ok := epbsPool.GetPreference(stored.Message.ProposalSlot, stored.Message.DependentRoot)
				require.True(t, ok)
				require.Same(t, stored, retained)
				require.Equal(t, retry, retained)
			})
		}
	}
}

func TestPostProposerPreferencesWithoutServiceConcurrentRequests(t *testing.T) {
	for _, conflicting := range []bool{false, true} {
		t.Run(fmt.Sprintf("conflicting=%t", conflicting), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			config := clparams.MainnetBeaconConfig
			clock := eth_clock.NewMockEthereumClock(ctrl)
			forkDigest := common.Bytes4{0xaa, 0xbb, 0xcc, 0xdd}
			clock.EXPECT().GetCurrentSlot().Return(uint64(95)).AnyTimes()
			clock.EXPECT().GetCurrentEpoch().Return(uint64(2)).AnyTimes()
			clock.EXPECT().ComputeForkDigest(uint64(3)).Return(forkDigest, nil)
			epbsPool := pool.NewEpbsPool()
			gossipManager := gossip_mock.NewMockGossip(ctrl)
			var gossipCalls atomic.Uint32
			gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), forkDigest, gossip.TopicNameProposerPreferences, gomock.Any()).
				DoAndReturn(func(context.Context, common.Bytes4, string, []byte) error {
					gossipCalls.Add(1)
					return nil
				}).AnyTimes()
			handler := &ApiHandler{
				epbsPool:       epbsPool,
				beaconChainCfg: &config,
				ethClock:       clock,
				gossipManager:  gossipManager,
				sentinel:       &nonNilSentinelClient{},
			}
			const requests = 16
			preferences := make([]*cltypes.SignedProposerPreferences, requests)
			recorders := make([]*httptest.ResponseRecorder, requests)
			start := make(chan struct{})
			var wg sync.WaitGroup
			for i := range requests {
				preference := &cltypes.SignedProposerPreferences{
					Message: &cltypes.ProposerPreferences{
						ProposalSlot: 96, ValidatorIndex: 42, DependentRoot: common.Hash{0x11},
						FeeRecipient: common.Address{0x22}, TargetGasLimit: 30_000_000,
					},
					Signature: common.Bytes96{0x33},
				}
				if conflicting {
					preference.Message.TargetGasLimit += uint64(i)
				}
				preferences[i] = preference
				recorders[i] = httptest.NewRecorder()
				request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/proposer_preferences", http.NoBody)
				wg.Go(func() {
					<-start
					handler.postProposerPreferences(recorders[i], request, []*cltypes.SignedProposerPreferences{preference})
				})
			}
			close(start)
			wg.Wait()

			stored, ok := epbsPool.GetPreference(96, common.Hash{0x11})
			require.True(t, ok)
			for i, preference := range preferences {
				wantStatus := http.StatusOK
				if preference.Message.TargetGasLimit != stored.Message.TargetGasLimit {
					wantStatus = http.StatusBadRequest
				}
				require.Equal(t, wantStatus, recorders[i].Code, recorders[i].Body.String())
			}
			require.Len(t, epbsPool.GetPreferencesForSlot(96), 1)
			require.Equal(t, uint32(1), gossipCalls.Load())
		})
	}
}

func TestPostValidatorProposerPreferencesGloasForkBoundary(t *testing.T) {
	for _, contentType := range []string{"application/json", "application/octet-stream"} {
		t.Run(contentType, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, fc, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			gossipManager := gossip_mock.NewMockGossip(gomock.NewController(t))
			handler.gossipManager = gossipManager
			handler.sentinel = &nonNilSentinelClient{}
			cfg := handler.beaconChainCfg
			cfg.CapellaForkEpoch = 1
			cfg.DenebForkEpoch = 1
			cfg.ElectraForkEpoch = 1
			cfg.FuluForkEpoch = 2
			cfg.GloasForkEpoch = 3
			cfg.InitializeForkSchedule()
			root := common.Hash{1}
			depState := state.New(cfg)
			depState.SetVersion(clparams.FuluVersion)
			require.NoError(t, depState.SetSlot(64))
			key, err := bls.GenerateKey()
			require.NoError(t, err)
			pubkey := common.Bytes48(bls.CompressPublicKey(key.PublicKey()))
			balance := cfg.MaxEffectiveBalanceForVersion(depState.Version())
			require.NoError(t, depState.AddValidator(solid.NewValidatorFromParameters(pubkey, common.Hash{}, balance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch), balance))
			depState.SetProposerLookahead(solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch)))
			fc.StateAtBlockRootVal[root] = depState
			fc.Headers[root] = &cltypes.BeaconBlockHeader{Slot: 63}
			fc.HeadVal = root
			handler.epbsPool = pool.NewEpbsPool()
			clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix())-64*cfg.SecondsPerSlot, common.Hash{}, cfg)
			proposalForkDigest, err := clock.ComputeForkDigest(3)
			require.NoError(t, err)
			currentForkDigest, err := clock.CurrentForkDigest()
			require.NoError(t, err)
			require.NotEqual(t, currentForkDigest, proposalForkDigest)
			gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), proposalForkDigest, gossip.TopicNameProposerPreferences, gomock.Any()).Return(nil).Times(2)
			gossipManager.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
			handler.ethClock = clock
			handler.proposerPreferencesService = services.NewProposerPreferencesService(nil, fc, clock, cfg, handler.epbsPool, nil)
			preferences := make([]*cltypes.SignedProposerPreferences, 0, 3)
			for _, slot := range []uint64{95, 96, 100} {
				preference := &cltypes.SignedProposerPreferences{Message: &cltypes.ProposerPreferences{ProposalSlot: slot, DependentRoot: root}}
				forkVersion := cfg.GetForkVersionByVersion(cfg.GetCurrentStateVersion(slot / cfg.SlotsPerEpoch))
				domain, err := fork.ComputeDomain(cfg.DomainProposerPreferences[:], utils.Uint32ToBytes4(forkVersion), depState.GenesisValidatorsRoot())
				require.NoError(t, err)
				signingRoot, err := fork.ComputeSigningRoot(preference.Message, domain)
				require.NoError(t, err)
				copy(preference.Signature[:], key.Sign(signingRoot[:]).Bytes())
				preferences = append(preferences, preference)
			}
			var body []byte
			if contentType == "application/json" {
				body, err = json.Marshal(preferences)
				require.NoError(t, err)
			} else {
				for _, preference := range preferences {
					body, err = preference.EncodeSSZ(body)
					require.NoError(t, err)
				}
			}
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/proposer_preferences", bytes.NewReader(body))
			request.Header.Set("Content-Type", contentType)
			request.Header.Set("Eth-Consensus-Version", "gloas")
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			require.Contains(t, recorder.Body.String(), "pre-Gloas")
			var response struct {
				Failures []struct {
					Index int `json:"index"`
				} `json:"failures"`
			}
			require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
			require.Len(t, response.Failures, 1)
			require.Zero(t, response.Failures[0].Index)
			_, ok := handler.epbsPool.GetPreference(95, root)
			require.False(t, ok)
			for _, slot := range []uint64{96, 100} {
				_, ok := handler.epbsPool.GetPreference(slot, root)
				require.True(t, ok)
			}
		})
	}
}

func TestPostProposerPreferencesRejectsTransientIgnore(t *testing.T) {
	ctrl := gomock.NewController(t)
	preference := &cltypes.SignedProposerPreferences{
		Message: &cltypes.ProposerPreferences{ProposalSlot: 32},
	}
	service := mock_services.NewMockProposerPreferencesService(ctrl)
	service.EXPECT().ProcessMessage(gomock.Any(), nil, preference).
		Return(fmt.Errorf("%w: dependent state unavailable", services.ErrIgnore))
	handler := &ApiHandler{proposerPreferencesService: service}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/proposer_preferences", http.NoBody)

	handler.postProposerPreferences(recorder, request, []*cltypes.SignedProposerPreferences{preference})

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
}

func TestPostProposerPreferencesRecordsFeeRecipientFromValidPastPreference(t *testing.T) {
	for _, test := range []struct {
		name           string
		path           string
		gloasForkEpoch uint64
		validatorIndex uint64
		headAvailable  bool
		invalidKey     bool
		want           common.Address
		wantFound      bool
	}{
		{name: "valid signature", validatorIndex: 7, headAvailable: true, want: common.Address{0x42}, wantFound: true},
		{name: "invalid signature", validatorIndex: 7, headAvailable: true, invalidKey: true},
		{name: "head unavailable", validatorIndex: 7},
		{name: "validator outside head state", validatorIndex: 8, headAvailable: true},
		{name: "beacon pool route", path: "/eth/v1/beacon/pool/proposer_preferences", validatorIndex: 7, headAvailable: true},
		{name: "before Gloas", gloasForkEpoch: clparams.MainnetBeaconConfig.FarFutureEpoch, validatorIndex: 7, headAvailable: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, _, validatorParams := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			cfg := handler.beaconChainCfg
			cfg.GloasForkEpoch = test.gloasForkEpoch
			cfg.InitializeForkSchedule()

			key, err := bls.GenerateKey()
			require.NoError(t, err)
			pubkey := common.Bytes48(bls.CompressPublicKey(key.PublicKey()))
			genesisValidatorsRoot := common.Hash{0x91}
			headState := state.New(cfg)
			headState.SetGenesisValidatorsRoot(genesisValidatorsRoot)
			for i := range 8 {
				validatorPubkey := common.Bytes48{}
				if i == 7 {
					validatorPubkey = pubkey
				}
				require.NoError(t, headState.AddValidator(solid.NewValidatorFromParameters(
					validatorPubkey, common.Hash{}, 0, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch,
				), 0))
			}
			manager := synced_data.NewSyncedDataManager(cfg, true)
			if test.headAvailable {
				require.NoError(t, manager.OnHeadStateWithBlockRoot(headState, common.Hash{0x11}))
			}
			handler.syncedData = manager
			handler.epbsPool = nil

			preference := &cltypes.SignedProposerPreferences{Message: &cltypes.ProposerPreferences{
				ProposalSlot:   32,
				ValidatorIndex: test.validatorIndex,
				FeeRecipient:   common.Address{0x42},
			}}
			domain, err := fork.ComputeDomainAtEpoch(cfg, cfg.DomainProposerPreferences, 1, genesisValidatorsRoot)
			require.NoError(t, err)
			signingRoot, err := fork.ComputeSigningRoot(preference.Message, domain)
			require.NoError(t, err)
			signingKey := key
			if test.invalidKey {
				signingKey, err = bls.GenerateKey()
				require.NoError(t, err)
			}
			copy(preference.Signature[:], signingKey.Sign(signingRoot[:]).Bytes())

			service := mock_services.NewMockProposerPreferencesService(gomock.NewController(t))
			service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).Return(fmt.Errorf("%w: proposal slot already passed", services.ErrIgnore))
			handler.proposerPreferencesService = service
			path := test.path
			if path == "" {
				path = "/eth/v1/validator/proposer_preferences"
			}
			body, err := json.Marshal([]*cltypes.SignedProposerPreferences{preference})
			require.NoError(t, err)
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, bytes.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Eth-Consensus-Version", "gloas")
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, request)

			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			require.Equal(t, test.want, handler.feeRecipientForProposal(nil, 64, test.validatorIndex, clparams.GloasVersion))
			_, found := validatorParams.GetFeeRecipient(test.validatorIndex)
			require.Equal(t, test.wantFound, found)
		})
	}
}

func TestPostProposerPreferencesRejectsFarFutureSlotWithoutService(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.epbsPool = pool.NewEpbsPool()
	preference := &cltypes.SignedProposerPreferences{Message: &cltypes.ProposerPreferences{
		DependentRoot: common.Hash{0x11},
		ProposalSlot:  1 << 60,
	}}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/proposer_preferences", http.NoBody)

	handler.postProposerPreferences(recorder, request, []*cltypes.SignedProposerPreferences{preference})

	require.Equal(t, http.StatusBadRequest, recorder.Code)
	require.Empty(t, handler.epbsPool.GetPreferencesForSlot(preference.Message.ProposalSlot))
}

func TestPostValidatorProposerPreferencesRequiresVersionAndReportsIndexedFailures(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.epbsPool = pool.NewEpbsPool()
	preferences := []*cltypes.SignedProposerPreferences{
		{Message: &cltypes.ProposerPreferences{ProposalSlot: 32, DependentRoot: common.Hash{1}}},
		{Message: &cltypes.ProposerPreferences{ProposalSlot: 33, DependentRoot: common.Hash{2}}},
	}
	body, err := json.Marshal(preferences)
	require.NoError(t, err)

	missingVersion := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/proposer_preferences", bytes.NewReader(body))
	missingVersion.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, missingVersion)
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())

	ctrl := gomock.NewController(t)
	service := mock_services.NewMockProposerPreferencesService(ctrl)
	service.EXPECT().ProcessMessage(gomock.Any(), gomock.Nil(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *uint64, preference *cltypes.SignedProposerPreferences) error {
			if preference.Message.ProposalSlot == 32 {
				return errors.New("invalid first preference")
			}
			handler.epbsPool.ProposerPreferences.Add(pool.ProposerPreferencesKey{
				Slot:          preference.Message.ProposalSlot,
				DependentRoot: preference.Message.DependentRoot,
			}, preference)
			return nil
		},
	).Times(2)
	handler.proposerPreferencesService = service
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/proposer_preferences", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	var response poolingError
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	require.Equal(t, []poolingFailure{{Index: 0, Message: "invalid first preference"}}, response.Failures)
	_, found := handler.epbsPool.ProposerPreferences.Get(pool.ProposerPreferencesKey{Slot: 33, DependentRoot: common.Hash{2}})
	require.True(t, found)
}

func TestPostValidatorProposerPreferencesAcceptsBatchSSZ(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
	clock.EXPECT().GetCurrentSlot().Return(uint64(31)).AnyTimes()
	handler.ethClock = clock
	handler.epbsPool = pool.NewEpbsPool()
	preferences := []*cltypes.SignedProposerPreferences{
		{Message: &cltypes.ProposerPreferences{ProposalSlot: 32, DependentRoot: common.Hash{1}}},
		{Message: &cltypes.ProposerPreferences{ProposalSlot: 33, DependentRoot: common.Hash{2}}},
	}
	body := make([]byte, 0)
	for _, preference := range preferences {
		var err error
		body, err = preference.EncodeSSZ(body)
		require.NoError(t, err)
	}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/proposer_preferences", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestPostValidatorProposerPreferencesRequiresJSONArrayButPoolRetainsSingletonCompatibility(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
	clock.EXPECT().GetCurrentSlot().Return(uint64(31)).AnyTimes()
	handler.ethClock = clock
	handler.epbsPool = pool.NewEpbsPool()
	preference := &cltypes.SignedProposerPreferences{Message: &cltypes.ProposerPreferences{ProposalSlot: 32, DependentRoot: common.Hash{1}}}
	body, err := json.Marshal(preference)
	require.NoError(t, err)

	validatorRequest := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/proposer_preferences", bytes.NewReader(body))
	validatorRequest.Header.Set("Content-Type", "application/json")
	validatorRequest.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, validatorRequest)
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())

	poolRequest := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/proposer_preferences", bytes.NewReader(body))
	poolRequest.Header.Set("Content-Type", "application/json")
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, poolRequest)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestPostValidatorProposerPreferencesCapsJSONCardinality(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	for _, tc := range []struct {
		name        string
		count       int
		wantIndexed bool
	}{
		{name: "maximum", count: maxProposerPreferencesRequestItems, wantIndexed: true},
		{name: "maximum plus one", count: maxProposerPreferencesRequestItems + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := "[" + strings.TrimSuffix(strings.Repeat("{},", tc.count), ",") + "]"
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/proposer_preferences", strings.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Eth-Consensus-Version", "gloas")
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			if tc.wantIndexed {
				require.Contains(t, recorder.Body.String(), `"failures"`)
			} else {
				require.NotContains(t, recorder.Body.String(), `"failures"`)
				require.Contains(t, recorder.Body.String(), "exceeds")
			}
		})
	}
}

func TestPostBeaconPoolProposerPreferencesAcceptsBatchJSON(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.epbsPool = pool.NewEpbsPool()
	proposalSlot := handler.ethClock.GetCurrentSlot() + 4
	body, err := json.Marshal([]*cltypes.SignedProposerPreferences{
		{
			Message: &cltypes.ProposerPreferences{
				DependentRoot:  common.HexToHash("0x5555555555555555555555555555555555555555555555555555555555555555"),
				ProposalSlot:   proposalSlot,
				ValidatorIndex: 3,
				FeeRecipient:   common.HexToAddress("0x6666666666666666666666666666666666666666"),
				TargetGasLimit: 30_000_002,
			},
		},
	})
	require.NoError(t, err)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/proposer_preferences", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	_, ok := handler.epbsPool.ProposerPreferences.Get(pool.ProposerPreferencesKey{
		Slot:          proposalSlot,
		DependentRoot: common.HexToHash("0x5555555555555555555555555555555555555555555555555555555555555555"),
	})
	require.True(t, ok)
}

func TestGetValidatorExecutionPayloadEnvelopesBySlot(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0
	slot := uint64(3)
	envelope := cltypes.NewExecutionPayloadEnvelope(handler.beaconChainCfg)
	envelope.BuilderIndex = 7
	handler.selfBuildEnvelopes.Add(selfBuildEnvelopeKey{Slot: slot, BeaconBlockRoot: envelope.BeaconBlockRoot}, envelope)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/validator/execution_payload_envelopes/3", http.NoBody)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), `"builder_index":"7"`)
}

func TestGetValidatorExecutionPayloadEnvelopeByBlockRoot(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0
	slot := uint64(64)
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentSlot().Return(slot).AnyTimes()
	handler.ethClock = clock
	root := common.HexToHash("0x1234")
	fcu.HeadVal = root
	envelope := cltypes.NewExecutionPayloadEnvelope(handler.beaconChainCfg)
	envelope.BeaconBlockRoot = root
	handler.selfBuildEnvelopes.Add(selfBuildEnvelopeKey{Slot: slot, BeaconBlockRoot: root}, envelope)
	otherRoot := common.HexToHash("0x5678")
	otherEnvelope := cltypes.NewExecutionPayloadEnvelope(handler.beaconChainCfg)
	otherEnvelope.BeaconBlockRoot = otherRoot
	handler.selfBuildEnvelopes.Add(selfBuildEnvelopeKey{Slot: slot, BeaconBlockRoot: otherRoot}, otherEnvelope)

	tests := []struct {
		name string
		slot uint64
		root common.Hash
		want int
	}{
		{name: "matching current slot and root", slot: slot, root: root, want: http.StatusOK},
		{name: "same slot alternate root", slot: slot, root: otherRoot, want: http.StatusNotFound},
		{name: "wrong root", slot: slot, root: common.HexToHash("0x9999"), want: http.StatusNotFound},
		{name: "old slot", slot: slot - 1, root: root, want: http.StatusNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
				fmt.Sprintf("/eth/v1/validator/execution_payload_envelopes/%d/%s", tt.slot, tt.root), http.NoBody)
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			require.Equal(t, tt.want, recorder.Code, recorder.Body.String())
		})
	}
}

func TestGetValidatorExecutionPayloadEnvelopeByBlockRootVersion(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0
	handler.beaconChainCfg.AltairForkEpoch = 0
	handler.beaconChainCfg.BellatrixForkEpoch = 0
	handler.beaconChainCfg.CapellaForkEpoch = 0
	handler.beaconChainCfg.DenebForkEpoch = 0
	handler.beaconChainCfg.ElectraForkEpoch = 0
	handler.beaconChainCfg.FuluForkEpoch = 0
	handler.beaconChainCfg.HezeForkEpoch = 2
	slotsPerEpoch := handler.beaconChainCfg.SlotsPerEpoch
	for _, tt := range []struct {
		slot uint64
		want string
	}{
		{slot: slotsPerEpoch, want: "gloas"},
		{slot: 2 * slotsPerEpoch, want: "heze"},
	} {
		t.Run(tt.want, func(t *testing.T) {
			clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
			clock.EXPECT().GetCurrentSlot().Return(tt.slot).AnyTimes()
			handler.ethClock = clock
			root := common.HexToHash("0x1234")
			fcu.HeadVal = root
			envelope := cltypes.NewExecutionPayloadEnvelope(handler.beaconChainCfg)
			envelope.BeaconBlockRoot = root
			handler.selfBuildEnvelopes.Add(selfBuildEnvelopeKey{Slot: tt.slot, BeaconBlockRoot: root}, envelope)

			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
				fmt.Sprintf("/eth/v1/validator/execution_payload_envelopes/%d/%s", tt.slot, root), http.NoBody)
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			require.Equal(t, tt.want, recorder.Header().Get("Eth-Consensus-Version"))
		})
	}
}

func newTestExecutionPayloadBid(slot, builderIndex, value uint64) *cltypes.ExecutionPayloadBid {
	return &cltypes.ExecutionPayloadBid{
		ParentBlockHash:    common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111"),
		ParentBlockRoot:    common.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222"),
		BlockHash:          common.HexToHash("0x3333333333333333333333333333333333333333333333333333333333333333"),
		PrevRandao:         common.HexToHash("0x4444444444444444444444444444444444444444444444444444444444444444"),
		FeeRecipient:       common.HexToAddress("0x5555555555555555555555555555555555555555"),
		GasLimit:           30_000_000,
		BuilderIndex:       builderIndex,
		Slot:               slot,
		Value:              value,
		ExecutionPayment:   0,
		BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
	}
}

func TestPostPtcDutiesNextEpochWhileHeadIsInPreviousEpoch(t *testing.T) {
	fixture := newPtcNextEpochFixture(t)
	slotsPerEpoch := fixture.handler.beaconChainCfg.SlotsPerEpoch
	advanced := advancedCopy(t, fixture.head, fixture.headEpoch+1)
	want := map[[2]uint64]struct{}{}
	for slot := fixture.requested * slotsPerEpoch; slot < (fixture.requested+1)*slotsPerEpoch; slot++ {
		ptc, err := advanced.GetPTC(slot)
		require.NoError(t, err)
		for _, idx := range ptc {
			want[[2]uint64{idx, slot}] = struct{}{}
		}
	}
	require.NotEmpty(t, want)

	got := fixture.post(t)
	require.Equal(t, fixture.headRoot, got.DependentRoot)
	require.Equal(t, want, ptcDutySet(got.Data))
}

func TestPostPtcDutiesUnavailableWhileHeadLagsMoreThanOneEpoch(t *testing.T) {
	_, _, _, _, _, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.beaconChainCfg.GloasForkEpoch = 0
	headEpoch := uint64(2)
	publishPtcDutiesHead(t, syncedData, newPtcDutiesHeadState(t, handler.beaconChainCfg, (headEpoch+1)*handler.beaconChainCfg.SlotsPerEpoch-1), common.Hash{0x52})
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentEpoch().Return(headEpoch + 2).AnyTimes()
	handler.ethClock = clock

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
		fmt.Sprintf("/eth/v1/validator/duties/ptc/%d", headEpoch+3), strings.NewReader(`["0"]`))
	recorder := httptest.NewRecorder()
	handler.mux.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
}

func TestGetExecutionPayloadEnvelopeBySlotOfHeadBlock(t *testing.T) {
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	head := blocks[len(blocks)-1]
	root, err := head.Block.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, postState.Slot(), head.Block.Slot)
	fcu.Envelopes[root] = &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(handler.beaconChainCfg)}
	fcu.Blocks[root] = head
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/v1/beacon/execution_payload_envelope/%d", head.Block.Slot), http.NoBody)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

// A skipped slot has no canonical block root, while the head state's block_roots ring repeats the parent root there.
func TestGetExecutionPayloadEnvelopeBySkippedSlotIsNotFound(t *testing.T) {
	db, blocks, _, _, postState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	parent := blocks[len(blocks)-3]
	parentRoot, err := parent.Block.HashSSZ()
	require.NoError(t, err)
	skippedSlot := blocks[len(blocks)-2].Block.Slot
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.CanonicalBlockRoots, base_encoding.Encode64ToBytes4(skippedSlot))
	}))
	require.NoError(t, postState.SetBlockRootAt(int(skippedSlot%handler.beaconChainCfg.SlotsPerHistoricalRoot), parentRoot))
	require.NoError(t, syncedData.OnHeadState(postState))
	fcu.Envelopes[parentRoot] = &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(handler.beaconChainCfg)}
	fcu.Blocks[parentRoot] = parent
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/v1/beacon/execution_payload_envelope/%d", skippedSlot), http.NoBody)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
}

func TestGetExecutionPayloadEnvelopeBySlotBeyondUint32IsNotFound(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	head := blocks[len(blocks)-1]
	root, err := head.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Envelopes[root] = &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(handler.beaconChainCfg)}
	fcu.Blocks[root] = head
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("/eth/v1/beacon/execution_payload_envelope/%d", uint64(1)<<32+head.Block.Slot), http.NoBody)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadEnvelopesAcceptsBloblessStatelessContents(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	root := common.Hash{3}
	block := &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: 12, Body: cltypes.NewBeaconBody(handler.beaconChainCfg, clparams.GloasVersion)}}
	block.Block.Body.GetSignedExecutionPayloadBid().Message.BuilderIndex = 3
	fcu.Blocks = map[common.Hash]*cltypes.SignedBeaconBlock{root: block}

	contents := cltypes.NewSignedExecutionPayloadEnvelopeContents(handler.beaconChainCfg, block.Block.Slot)
	contents.SignedExecutionPayloadEnvelope.Message.BeaconBlockRoot = root
	contents.SignedExecutionPayloadEnvelope.Message.BuilderIndex = 3
	payload := contents.SignedExecutionPayloadEnvelope.Message.Payload
	payload.Extra = solid.NewExtraData()
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(handler.beaconChainCfg.MaxWithdrawalsPerPayload), 44)
	payload.BlockAccessList = solid.NewByteListSSZ(handler.beaconChainCfg.MaxBytesPerTransaction)
	body, err := json.Marshal(contents)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Blob-Data-Included", "true")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.True(t, fcu.OnExecutionPayloadCalled)
	require.True(t, fcu.OnExecutionPayloadCheckBlobData)
}

func TestPostExecutionPayloadEnvelopeRejectsTooManyWithdrawalsBeforeAdmission(t *testing.T) {
	for contentType, wantMessage := range map[string]string{
		"application/json":         "exceeds decoder resource limit",
		"application/octet-stream": "list too big",
	} {
		t.Run(contentType, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			fcu.ClaimExecutionPayloadEnvelopeForGossipFunc = func(context.Context, common.Hash, uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
				t.Fatal("over-limit envelope reached gossip admission")
				return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, nil
			}
			envelope := validTestSignedExecutionPayloadEnvelope(handler.beaconChainCfg)
			count := int(handler.beaconChainCfg.MaxWithdrawalsPerPayload) + 1
			envelope.Message.Payload.Withdrawals = solid.NewStaticProgressiveListSSZWithDecodeLimit[*cltypes.Withdrawal](count, 44)
			for i := range count {
				envelope.Message.Payload.Withdrawals.Append(&cltypes.Withdrawal{Index: uint64(i)})
			}
			var body []byte
			var err error
			if contentType == "application/json" {
				body, err = json.Marshal(envelope)
			} else {
				body, err = envelope.EncodeSSZ(nil)
			}
			require.NoError(t, err)

			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", bytes.NewReader(body))
			request.Header.Set("Content-Type", contentType)
			request.Header.Set("Eth-Blob-Data-Included", "false")
			request.Header.Set("Eth-Consensus-Version", "gloas")
			recorder := httptest.NewRecorder()
			handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			require.Contains(t, recorder.Body.String(), wantMessage)
			require.False(t, fcu.ValidateExecutionPayloadEnvelopeForGossipCalled)
		})
	}
}

func TestPostExecutionPayloadEnvelopeRejectsOversizedEncodingBeforeAdmission(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	envelope := validTestSignedExecutionPayloadEnvelope(&cfg)
	jsonBody, err := json.Marshal(envelope)
	require.NoError(t, err)
	depositCount := int(clparams.MaxChunkSize) / solid.SizeDepositRequest
	deposits := envelope.Message.ExecutionRequests.Deposits
	for range depositCount {
		deposits.Append(&solid.DepositRequest{})
	}
	require.NoError(t, envelope.ValidateForConfig(&cfg))
	sszBody, err := ssz2.MarshalSSZ(nil, envelope.Message, envelope.Signature[:])
	require.NoError(t, err)
	require.Greater(t, uint64(len(sszBody)), clparams.MaxChunkSize)

	// Fully marshalled, the JSON exceeds the request body cap, so the zero deposits are written as {}.
	emptyDeposits := []byte(`"deposits":[]`)
	require.Equal(t, 1, bytes.Count(jsonBody, emptyDeposits))
	compactDeposits := `"deposits":[` + strings.Repeat("{},", depositCount-1) + `{}]`
	jsonBody = bytes.Replace(jsonBody, emptyDeposits, []byte(compactDeposits), 1)

	for _, tc := range []struct {
		contentType string
		body        []byte
	}{
		{"application/json", jsonBody},
		{"application/octet-stream", sszBody},
	} {
		for _, canonical := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/canonical=%t", tc.contentType, canonical), func(t *testing.T) {
				_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
				fcu.ClaimExecutionPayloadEnvelopeForGossipFunc = func(context.Context, common.Hash, uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
					t.Fatal("oversized envelope reached gossip admission")
					return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, nil
				}
				request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", bytes.NewReader(tc.body))
				request.Header.Set("Content-Type", tc.contentType)
				request.Header.Set("Eth-Blob-Data-Included", "false")
				request.Header.Set("Eth-Consensus-Version", "gloas")
				recorder := httptest.NewRecorder()
				handler.postEthV1BeaconExecutionPayloadEnvelope(recorder, request, canonical)

				require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
				require.Contains(t, recorder.Body.String(), "execution payload envelope encoding size")
				require.False(t, fcu.ValidateExecutionPayloadEnvelopeForGossipCalled)
			})
		}
	}
}

func TestPostExecutionPayloadEnvelopeBoundsEncodingByGossipLimit(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	envelope := validTestSignedExecutionPayloadEnvelope(&cfg)
	jsonBody, err := json.Marshal(envelope)
	require.NoError(t, err)
	sszBody, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)
	size := uint64(len(sszBody))
	require.LessOrEqual(t, size, clparams.MaxChunkSize)

	contents := cltypes.NewSignedExecutionPayloadEnvelopeContents(&cfg, 0)
	contents.SignedExecutionPayloadEnvelope = envelope
	contentsJSONBody, err := json.Marshal(contents)
	require.NoError(t, err)
	contentsSSZBody, err := contents.EncodeSSZ(nil)
	require.NoError(t, err)

	for _, tc := range []struct {
		contentType      string
		body             []byte
		blobDataIncluded string
		canonical        bool
	}{
		{"application/json", jsonBody, "false", true},
		{"application/json", jsonBody, "false", false},
		{"application/octet-stream", sszBody, "false", true},
		{"application/octet-stream", sszBody, "false", false},
		{"application/json", contentsJSONBody, "true", true},
		{"application/octet-stream", contentsSSZBody, "true", true},
	} {
		for _, gossipMaxSize := range []uint64{size - 1, size} {
			name := fmt.Sprintf("%s/blobDataIncluded=%s/canonical=%t/gossipMaxSize=%d", tc.contentType, tc.blobDataIncluded, tc.canonical, gossipMaxSize)
			t.Run(name, func(t *testing.T) {
				_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
				handler.netConfig = &clparams.NetworkConfig{GossipMaxSize: gossipMaxSize}
				require.Equal(t, gossipMaxSize, gossip.MaxUncompressedSize(gossip.TopicNameExecutionPayload, handler.beaconChainCfg, handler.netConfig))
				var claims atomic.Int32
				fcu.ClaimExecutionPayloadEnvelopeForGossipFunc = func(context.Context, common.Hash, uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
					claims.Add(1)
					return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, errors.New("admission reached")
				}
				request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", bytes.NewReader(tc.body))
				request.Header.Set("Content-Type", tc.contentType)
				request.Header.Set("Eth-Blob-Data-Included", tc.blobDataIncluded)
				request.Header.Set("Eth-Consensus-Version", "gloas")
				recorder := httptest.NewRecorder()
				handler.postEthV1BeaconExecutionPayloadEnvelope(recorder, request, tc.canonical)

				if gossipMaxSize < size {
					require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
					require.Contains(t, recorder.Body.String(), "exceeds gossip max")
					require.Zero(t, claims.Load())
				} else {
					require.NotContains(t, recorder.Body.String(), "exceeds gossip max")
					require.Equal(t, int32(1), claims.Load())
				}
				require.False(t, fcu.ValidateExecutionPayloadEnvelopeForGossipCalled)
			})
		}
	}
}

func validTestSignedExecutionPayloadEnvelope(cfg *clparams.BeaconChainConfig) *cltypes.SignedExecutionPayloadEnvelope {
	message := cltypes.NewExecutionPayloadEnvelope(cfg)
	message.Payload.Extra = solid.NewExtraData()
	message.Payload.Transactions = solid.NewProgressiveTransactionsSSZ()
	message.Payload.Withdrawals = solid.NewStaticProgressiveListSSZWithDecodeLimit[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	return &cltypes.SignedExecutionPayloadEnvelope{Message: message}
}

func validTestExecutionPayloadEnvelopeBody(t *testing.T, cfg *clparams.BeaconChainConfig) []byte {
	t.Helper()
	body, err := json.Marshal(validTestSignedExecutionPayloadEnvelope(cfg))
	require.NoError(t, err)
	return body
}

func TestPostExecutionPayloadBidPublishesOnTheBidSlotFork(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch = 0, 0, 0, 1
	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	hezeDigest := common.Bytes4{0x48}
	clock.EXPECT().ComputeForkDigest(uint64(1)).Return(hezeDigest, nil)
	handler := &ApiHandler{beaconChainCfg: &cfg, ethClock: clock, logger: log.Root()}

	gossipManager := gossip_mock.NewMockGossip(ctrl)
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), hezeDigest, gossip.TopicNameExecutionPayloadBid, gomock.Any()).Return(nil)
	handler.gossipManager = gossipManager
	handler.sentinel = &nonNilSentinelClient{}

	bid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(cfg.SlotsPerEpoch, 3, 1000)}
	body, err := json.Marshal(bid)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_bid", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()

	handler.postEthV1BeaconExecutionPayloadBidLegacy(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadBidTakesTheForkFromTheHeader(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch = 0, 0, 1, 2
	handler := &ApiHandler{beaconChainCfg: &cfg}
	fuluBid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(1, 3, 1000)}
	gloasBid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(cfg.SlotsPerEpoch, 3, 1000)}
	hezeBid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(2*cfg.SlotsPerEpoch, 3, 1000)}
	hezeBid.Message.BlobKzgCommitments.Append(&cltypes.KZGCommitment{})

	for name, tc := range map[string]struct {
		bid      *cltypes.SignedExecutionPayloadBid
		ssz      bool
		legacy   bool
		header   string
		wantCode int
		wantErr  string
	}{
		"LegacyFuluSlotSSZ":           {bid: fuluBid, ssz: true, legacy: true, wantCode: http.StatusBadRequest, wantErr: "not available before Gloas"},
		"LegacyHezeSSZWithoutHeader":  {bid: hezeBid, ssz: true, legacy: true, wantCode: http.StatusOK},
		"LegacyGloasSSZWithoutHeader": {bid: gloasBid, ssz: true, legacy: true, wantCode: http.StatusOK},
		"LegacyHezeJSONWithoutHeader": {bid: hezeBid, legacy: true, wantCode: http.StatusOK},
		"FuluSlotWithGloasHeader":     {bid: fuluBid, header: "gloas", wantCode: http.StatusBadRequest},
		"LegacyFuluSlotWithoutHeader": {bid: fuluBid, legacy: true, wantCode: http.StatusBadRequest},
		"HezeSSZWithHezeHeader":       {bid: hezeBid, ssz: true, header: "heze", wantCode: http.StatusOK},
		"HezeJSONWithHezeHeader":      {bid: hezeBid, header: "heze", wantCode: http.StatusOK},
		"HezeSSZWithGloasHeader":      {bid: hezeBid, ssz: true, header: "gloas", wantCode: http.StatusBadRequest},
		"HezeJSONWithGloasHeader":     {bid: hezeBid, header: "gloas", wantCode: http.StatusBadRequest},
		"GloasJSONWithGloasHeader":    {bid: gloasBid, header: "gloas", wantCode: http.StatusOK},
		"GloasSSZWithHezeHeader":      {bid: gloasBid, ssz: true, header: "heze", wantCode: http.StatusBadRequest},
		"FuluHeader":                  {bid: gloasBid, header: "fulu", wantCode: http.StatusBadRequest},
	} {
		t.Run(name, func(t *testing.T) {
			var body []byte
			var err error
			contentType := "application/json"
			if tc.ssz {
				body, err = tc.bid.EncodeSSZ(nil)
				contentType = "application/octet-stream"
			} else {
				body, err = json.Marshal(tc.bid)
			}
			require.NoError(t, err)
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_bids", bytes.NewReader(body))
			request.Header.Set("Content-Type", contentType)
			if tc.header != "" {
				request.Header.Set("Eth-Consensus-Version", tc.header)
			}
			recorder := httptest.NewRecorder()

			if tc.legacy {
				handler.postEthV1BeaconExecutionPayloadBidLegacy(recorder, request)
			} else {
				handler.PostEthV1BeaconExecutionPayloadBid(recorder, request)
			}

			require.Equal(t, tc.wantCode, recorder.Code, recorder.Body.String())
			if tc.wantErr != "" {
				require.Contains(t, recorder.Body.String(), tc.wantErr)
			}
		})
	}
}

func TestDecodeExecutionPayloadEnvelopeRequestUsesTheRequestVersion(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch = 0, 0, 0, 0
	clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix()), common.Hash{}, &cfg)
	handler := &ApiHandler{beaconChainCfg: &cfg, ethClock: clock, logger: log.Root()}

	build := func(version clparams.StateVersion) *cltypes.SignedExecutionPayloadEnvelope {
		message := cltypes.NewExecutionPayloadEnvelopeWithVersion(&cfg, version)
		message.Payload.Extra = solid.NewExtraData()
		message.Payload.Transactions = solid.NewProgressiveTransactionsSSZ()
		message.Payload.Withdrawals = solid.NewStaticProgressiveListSSZWithDecodeLimit[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
		if version >= clparams.HezeVersion {
			request := &solid.ValidatorPQRegistrationRequest{SourceAddress: common.Address{1}}
			request.PQData[0] = 2
			message.ExecutionRequests.ValidatorPQRegistrations.Append(request)
		}
		return &cltypes.SignedExecutionPayloadEnvelope{Message: message}
	}

	for _, version := range []clparams.StateVersion{clparams.GloasVersion, clparams.HezeVersion} {
		for _, contentType := range []string{"application/json", "application/octet-stream"} {
			for _, blobData := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/blobs=%t", version, contentType, blobData), func(t *testing.T) {
					want := build(version)
					var payload interface{ EncodeSSZ([]byte) ([]byte, error) } = want
					if blobData {
						contents := newSignedExecutionPayloadEnvelopeContentsForDecoding(&cfg, 0, version)
						contents.SignedExecutionPayloadEnvelope = want
						payload = contents
					}
					body := encodeEnvelope(t, contentType, payload)

					got, _, err := handler.decodeExecutionPayloadEnvelopeRequest(contentType, body, blobData, version)
					require.NoError(t, err)

					require.Equal(t, version, got.Message.ExecutionRequests.Version())
					wantRoot, err := want.Message.ExecutionRequests.HashSSZ()
					require.NoError(t, err)
					gotRoot, err := got.Message.ExecutionRequests.HashSSZ()
					require.NoError(t, err)
					require.Equal(t, wantRoot, gotRoot)
				})
			}
		}
	}

	t.Run("legacy without header uses the current slot fork", func(t *testing.T) {
		require.Equal(t, clparams.HezeVersion, handler.unversionedEnvelopeVersion("application/json", nil))
	})
}

func newFirstHezeEpochHandler(t *testing.T) *ApiHandler {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch = 0, 0, 0, 1
	handler.ethClock = eth_clock.NewEthereumClock(uint64(time.Now().Unix())-10*cfg.SlotsPerEpoch*cfg.SecondsPerSlot, common.Hash{}, cfg)
	return handler
}

func envelopeAtSlot(cfg *clparams.BeaconChainConfig, version clparams.StateVersion, slot uint64) *cltypes.SignedExecutionPayloadEnvelope {
	message := cltypes.NewExecutionPayloadEnvelopeWithVersion(cfg, version)
	message.Payload.Extra = solid.NewExtraData()
	message.Payload.Transactions = solid.NewProgressiveTransactionsSSZ()
	message.Payload.Withdrawals = solid.NewStaticProgressiveListSSZWithDecodeLimit[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	message.Payload.SlotNumber = slot
	message.BeaconBlockRoot = common.Hash{3}
	return &cltypes.SignedExecutionPayloadEnvelope{Message: message}
}

func encodeEnvelope(t *testing.T, contentType string, envelope interface{ EncodeSSZ([]byte) ([]byte, error) }) []byte {
	t.Helper()
	var body []byte
	var err error
	if contentType == "application/json" {
		body, err = json.Marshal(envelope)
	} else {
		body, err = envelope.EncodeSSZ(nil)
	}
	require.NoError(t, err)
	return body
}

func TestLegacyEnvelopeRequestUsesTheForkOfItsSlot(t *testing.T) {
	handler := newFirstHezeEpochHandler(t)
	cfg := handler.beaconChainCfg
	lastGloasSlot := cfg.SlotsPerEpoch - 1

	for _, tc := range []struct {
		name     string
		envelope *cltypes.SignedExecutionPayloadEnvelope
		want     clparams.StateVersion
	}{
		{"last Gloas slot", envelopeAtSlot(cfg, clparams.GloasVersion, lastGloasSlot), clparams.GloasVersion},
		{"Heze slot", envelopeAtSlot(cfg, clparams.HezeVersion, lastGloasSlot+1), clparams.HezeVersion},
	} {
		for _, contentType := range []string{"application/json", "application/octet-stream"} {
			t.Run(tc.name+" "+contentType, func(t *testing.T) {
				body := encodeEnvelope(t, contentType, tc.envelope)

				version := handler.unversionedEnvelopeVersion(contentType, body)
				require.Equal(t, tc.want, version)
				got, _, err := handler.decodeExecutionPayloadEnvelopeRequest(contentType, body, false, version)
				require.NoError(t, err)
				require.Equal(t, tc.envelope.Message.BeaconBlockRoot, got.Message.BeaconBlockRoot)
			})
		}
	}
}

func TestLegacyEnvelopeRequestFallsBackToTheClockWhenTheSlotIsUnreadable(t *testing.T) {
	handler := newFirstHezeEpochHandler(t)
	cfg := handler.beaconChainCfg
	ssz := encodeEnvelope(t, "application/octet-stream", envelopeAtSlot(cfg, clparams.GloasVersion, 1))
	hugeOffset := bytes.Clone(ssz)
	binary.LittleEndian.PutUint32(hugeOffset[:4], math.MaxUint32)
	hugePayloadOffset := bytes.Clone(ssz)
	binary.LittleEndian.PutUint32(hugePayloadOffset[binary.LittleEndian.Uint32(ssz[:4]):], math.MaxUint32)

	for name, body := range map[string][]byte{
		"empty":               nil,
		"truncated offsets":   ssz[:3],
		"truncated payload":   ssz[:len(ssz)/2],
		"huge message offset": hugeOffset,
		"huge payload offset": hugePayloadOffset,
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, clparams.HezeVersion, handler.unversionedEnvelopeVersion("application/octet-stream", body))
		})
	}
	for name, body := range map[string][]byte{
		"empty":    nil,
		"not json": []byte("{"),
		"no slot":  []byte(`{"message":{"payload":{}}}`),
		"bad slot": []byte(`{"message":{"payload":{"slot_number":"x"}}}`),
		"negative": []byte(`{"message":{"payload":{"slot_number":"-1"}}}`),
	} {
		t.Run("json "+name, func(t *testing.T) {
			require.Equal(t, clparams.HezeVersion, handler.unversionedEnvelopeVersion("application/json", body))
		})
	}
}

func TestLegacyEnvelopeRequestForAnUnknownGloasBlockGetsPastDecoding(t *testing.T) {
	handler := newFirstHezeEpochHandler(t)
	cfg := handler.beaconChainCfg
	body := encodeEnvelope(t, "application/octet-stream", envelopeAtSlot(cfg, clparams.GloasVersion, cfg.SlotsPerEpoch-1))
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/octet-stream")
	recorder := httptest.NewRecorder()

	handler.postEthV1BeaconExecutionPayloadEnvelopeLegacy(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestLegacyEnvelopeRequestRejectsOversizedBody(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	body := make([]byte, maxExecutionPayloadEnvelopeRequestSize+1)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/octet-stream")

	recorder := httptest.NewRecorder()
	handler.postEthV1BeaconExecutionPayloadEnvelopeLegacy(recorder, request)
	require.Equal(t, http.StatusBadRequest, recorder.Code)
	require.Contains(t, recorder.Body.String(), "request body too large")
}

func TestPostExecutionPayloadEnvelopePublishesOnTheEnvelopeSlotFork(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	lastGloasSlot := cfg.SlotsPerEpoch - 1
	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	gloasDigest := common.Bytes4{0x47}
	clock.EXPECT().ComputeForkDigest(uint64(0)).Return(gloasDigest, nil).AnyTimes()
	clock.EXPECT().GetCurrentSlot().Return(cfg.SlotsPerEpoch).AnyTimes()
	handler.ethClock = clock
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gloasDigest, gossip.TopicNameExecutionPayload, gomock.Any()).Return(nil)
	handler.gossipManager = gossipManager
	handler.sentinel = &nonNilSentinelClient{}
	root := common.Hash{1}
	fcu.Blocks[root] = &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: lastGloasSlot, Body: cltypes.NewBeaconBody(cfg, clparams.GloasVersion)}}
	envelope := validTestSignedExecutionPayloadEnvelope(cfg)
	envelope.Message.BeaconBlockRoot = root
	envelope.Message.Payload.SlotNumber = lastGloasSlot
	body, err := json.Marshal(envelope)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	request.Header.Set("Eth-Blob-Data-Included", "false")
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestPostExecutionPayloadEnvelopeDecodesTheRequestFork(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch = 0, 0, 0, 1
	handler.ethClock = eth_clock.NewEthereumClock(uint64(time.Now().Unix()), common.Hash{}, cfg)
	gossipManager := gossip_mock.NewMockGossip(gomock.NewController(t))
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gossip.TopicNameExecutionPayload, gomock.Any()).Return(nil).AnyTimes()
	handler.gossipManager = gossipManager
	handler.sentinel = &nonNilSentinelClient{}

	for _, tc := range []struct {
		name      string
		blockSlot uint64
		header    string
	}{
		{"no header uses the block fork", cfg.SlotsPerEpoch, ""},
		{"header wins over the block fork", cfg.SlotsPerEpoch - 1, "heze"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := common.Hash{byte(tc.blockSlot)}
			fcu.Blocks[root] = &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: tc.blockSlot, Body: cltypes.NewBeaconBody(cfg, clparams.GloasVersion)}}
			message := cltypes.NewExecutionPayloadEnvelopeWithVersion(cfg, clparams.HezeVersion)
			message.Payload = validTestSignedExecutionPayloadEnvelope(cfg).Message.Payload
			message.Payload.SlotNumber = tc.blockSlot
			message.BeaconBlockRoot = root
			message.ExecutionRequests.ValidatorPQRegistrations.Append(&solid.ValidatorPQRegistrationRequest{})
			body, err := (&cltypes.SignedExecutionPayloadEnvelope{Message: message}).EncodeSSZ(nil)
			require.NoError(t, err)
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelope", bytes.NewReader(body))
			request.Header.Set("Content-Type", "application/octet-stream")
			if tc.header != "" {
				request.Header.Set("Eth-Consensus-Version", tc.header)
			}
			recorder := httptest.NewRecorder()

			handler.postEthV1BeaconExecutionPayloadEnvelopeLegacy(recorder, request)

			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		})
	}
}

type readFailsBody struct{ t *testing.T }

func (b readFailsBody) Read([]byte) (int, error) {
	b.t.Error("request body was read")
	return 0, io.EOF
}

func TestPostExecutionPayloadEnvelopeChecksHeadersBeforeReadingBody(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	for _, tc := range []struct {
		name    string
		query   string
		headers map[string]string
		want    string
	}{
		{"missing blob data header", "", nil, "Eth-Blob-Data-Included header is required"},
		{"invalid blob data header", "", map[string]string{"Eth-Blob-Data-Included": "maybe"}, "invalid Eth-Blob-Data-Included"},
		{"invalid broadcast validation", "?broadcast_validation=bogus", map[string]string{"Eth-Blob-Data-Included": "false"}, "broadcast_validation"},
		{"invalid version header", "", map[string]string{"Eth-Blob-Data-Included": "false", "Eth-Consensus-Version": "bogus"}, "invalid Eth-Consensus-Version"},
		{"version header before Gloas", "", map[string]string{"Eth-Consensus-Version": "fulu"}, "predates Gloas"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes"+tc.query, readFailsBody{t})
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Eth-Consensus-Version", "gloas")
			for k, v := range tc.headers {
				request.Header.Set(k, v)
			}
			recorder := httptest.NewRecorder()

			handler.PostEthV1BeaconExecutionPayloadEnvelope(recorder, request)

			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			require.Contains(t, recorder.Body.String(), tc.want)
		})
	}
}
