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

package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	builder_mock "github.com/erigontech/erigon/cl/beacon/builder/mock_services"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	sync_mock_services "github.com/erigontech/erigon/cl/beacon/synced_data/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	clgossip "github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	mock_services2 "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/phase1/network/gossip"
	gossip_mock "github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	services_mock "github.com/erigontech/erigon/cl/phase1/network/services/mock_services"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

type attesterSlashingStore struct {
	forkchoice.ForkChoiceStorage
	onAttesterSlashing func(*cltypes.AttesterSlashing, bool) error
}

func (s *attesterSlashingStore) OnAttesterSlashing(slashing *cltypes.AttesterSlashing, test, validateKnown bool) error {
	return s.onAttesterSlashing(slashing, test)
}

func TestPoolAttesterSlashingPublication(t *testing.T) {
	for _, tc := range []struct {
		name         string
		err          error
		status       int
		publishCalls int
		pooled       bool
		tampered     bool
	}{
		{name: "validated", status: http.StatusOK, publishCalls: 1},
		{name: "ignored", err: forkchoice.ErrIgnore, status: http.StatusOK},
		{name: "wrapped ignore", err: fmt.Errorf("already seen: %w", forkchoice.ErrIgnore), status: http.StatusOK},
		{name: "invalid", err: errors.New("invalid attester slashing"), status: http.StatusBadRequest},
		{name: "pooled ignore", err: forkchoice.ErrIgnore, status: http.StatusOK, publishCalls: 1, pooled: true},
		{name: "pooled wrapped ignore", err: fmt.Errorf("already seen: %w", forkchoice.ErrIgnore), status: http.StatusOK, publishCalls: 1, pooled: true},
		{name: "tampered pooled request", err: forkchoice.ErrIgnore, status: http.StatusOK, publishCalls: 1, pooled: true, tampered: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			clock := eth_clock.NewMockEthereumClock(ctrl)
			clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).Times(1)
			slashing := cltypes.NewAttesterSlashing(clparams.Phase0Version)
			opPool := pool.NewOperationsPool(&clparams.MainnetBeaconConfig)
			if tc.pooled {
				opPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(slashing), slashing)
			}
			encoded, err := slashing.EncodeSSZ(nil)
			require.NoError(t, err)
			if tc.tampered {
				slashing = cltypes.NewAttesterSlashing(clparams.Phase0Version)
				slashing.Attestation_1.Data.Slot = 123
				tamperedSSZ, err := slashing.EncodeSSZ(nil)
				require.NoError(t, err)
				require.NotEqual(t, encoded, tamperedSSZ)
			}
			body, err := json.Marshal(slashing)
			require.NoError(t, err)
			publisher := gossip_mock.NewMockGossip(ctrl)
			publisher.EXPECT().Publish(gomock.Any(), clgossip.TopicNameAttesterSlashing, encoded).Return(nil).Times(tc.publishCalls)
			calls := 0
			store := &attesterSlashingStore{onAttesterSlashing: func(req *cltypes.AttesterSlashing, test bool) error {
				calls++
				require.Equal(t, slashing, req)
				require.False(t, test)
				return tc.err
			}}
			handler := &ApiHandler{
				logger:          log.Root(),
				beaconChainCfg:  &clparams.MainnetBeaconConfig,
				ethClock:        clock,
				forkchoiceStore: store,
				operationsPool:  opPool,
				sentinel:        &nonNilSentinelClient{},
				gossipManager:   publisher,
			}
			recorder := httptest.NewRecorder()
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/attester_slashings", bytes.NewReader(body))
			handler.PostEthV1BeaconPoolAttesterSlashings(recorder, request)
			require.Equal(t, tc.status, recorder.Code)
			require.Equal(t, 1, calls)
		})
	}
}

func TestPoolAttesterSlashingRetriesFailedPublication(t *testing.T) {
	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).Times(2)
	opPool := pool.NewOperationsPool(&clparams.MainnetBeaconConfig)
	slashing := cltypes.NewAttesterSlashing(clparams.Phase0Version)
	body, err := json.Marshal(slashing)
	require.NoError(t, err)
	encoded, err := slashing.EncodeSSZ(nil)
	require.NoError(t, err)
	calls := 0
	store := &attesterSlashingStore{onAttesterSlashing: func(req *cltypes.AttesterSlashing, test bool) error {
		calls++
		require.False(t, test)
		key := pool.ComputeKeyForAttesterSlashing(req)
		if opPool.AttesterSlashingsPool.Has(key) {
			return forkchoice.ErrIgnore
		}
		opPool.AttesterSlashingsPool.Insert(key, req)
		return nil
	}}
	publisher := gossip_mock.NewMockGossip(ctrl)
	gomock.InOrder(
		publisher.EXPECT().Publish(gomock.Any(), clgossip.TopicNameAttesterSlashing, encoded).Return(errors.New("topic not found")),
		publisher.EXPECT().Publish(gomock.Any(), clgossip.TopicNameAttesterSlashing, encoded).Return(nil),
	)
	handler := &ApiHandler{
		logger:          log.Root(),
		beaconChainCfg:  &clparams.MainnetBeaconConfig,
		ethClock:        clock,
		forkchoiceStore: store,
		operationsPool:  opPool,
		sentinel:        &nonNilSentinelClient{},
		gossipManager:   publisher,
	}
	for _, want := range []int{http.StatusInternalServerError, http.StatusOK} {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/attester_slashings", bytes.NewReader(body))
		handler.PostEthV1BeaconPoolAttesterSlashings(recorder, request)
		require.Equal(t, want, recorder.Code)
	}
	require.Equal(t, 2, calls)
}

func TestPoolSubmissionsReportFailedPublication(t *testing.T) {
	publishErr := errors.New("topic not found")
	for _, tc := range []struct {
		name        string
		topic       string
		status      int
		failedIndex int
		post        func(t *testing.T, ctrl *gomock.Controller, gossipManager *gossip_mock.MockGossip) *httptest.ResponseRecorder
	}{
		{
			name:   "voluntary exit",
			topic:  clgossip.TopicNameVoluntaryExit,
			status: http.StatusInternalServerError,
			post: func(t *testing.T, ctrl *gomock.Controller, gossipManager *gossip_mock.MockGossip) *httptest.ResponseRecorder {
				service := services_mock.NewMockVoluntaryExitService(ctrl)
				service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).Return(nil)
				handler := &ApiHandler{logger: log.Root(), voluntaryExitService: service, gossipManager: gossipManager}
				body, err := json.Marshal(&cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{ValidatorIndex: 7}})
				require.NoError(t, err)
				recorder := httptest.NewRecorder()
				handler.PostEthV1BeaconPoolVoluntaryExits(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/voluntary_exits", bytes.NewReader(body)))
				return recorder
			},
		},
		{
			name:        "bls to execution change",
			topic:       clgossip.TopicNameBlsToExecutionChange,
			status:      http.StatusBadRequest,
			failedIndex: 1,
			post: func(t *testing.T, ctrl *gomock.Controller, gossipManager *gossip_mock.MockGossip) *httptest.ResponseRecorder {
				service := services_mock.NewMockBLSToExecutionChangeService(ctrl)
				service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).Return(nil).Times(2)
				handler := &ApiHandler{logger: log.Root(), blsToExecutionChangeService: service, gossipManager: gossipManager}
				body, err := json.Marshal([]*cltypes.SignedBLSToExecutionChange{
					{Message: &cltypes.BLSToExecutionChange{ValidatorIndex: 7}},
					{Message: &cltypes.BLSToExecutionChange{ValidatorIndex: 8}},
				})
				require.NoError(t, err)
				recorder := httptest.NewRecorder()
				handler.PostEthV1BeaconPoolBlsToExecutionChanges(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/bls_to_execution_changes", bytes.NewReader(body)))
				return recorder
			},
		},
		{
			name:        "sync committee contribution",
			topic:       clgossip.TopicNameSyncCommitteeContributionAndProof,
			status:      http.StatusBadRequest,
			failedIndex: 1,
			post: func(t *testing.T, ctrl *gomock.Controller, gossipManager *gossip_mock.MockGossip) *httptest.ResponseRecorder {
				service := services_mock.NewMockSyncContributionService(ctrl)
				service.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).Times(2)
				handler := &ApiHandler{logger: log.Root(), beaconChainCfg: &clparams.MainnetBeaconConfig, syncContributionAndProofsService: service, gossipManager: gossipManager}
				setDutiesClockEpoch(handler, handler.beaconChainCfg.BellatrixForkEpoch)
				aggregationBits := make([]byte, cltypes.DefaultSyncCommitteeAggregationBitsSize)
				aggregationBits[0] = 1
				body, err := json.Marshal([]*cltypes.SignedContributionAndProof{
					{Message: &cltypes.ContributionAndProof{Contribution: &cltypes.Contribution{Slot: 1, AggregationBits: aggregationBits}}},
					{Message: &cltypes.ContributionAndProof{Contribution: &cltypes.Contribution{Slot: 2, AggregationBits: aggregationBits}}},
				})
				require.NoError(t, err)
				recorder := httptest.NewRecorder()
				request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/contribution_and_proofs", bytes.NewReader(body))
				request.Header.Set("Content-Type", "application/json")
				handler.PostEthV1ValidatorContributionsAndProofs(recorder, request)
				return recorder
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			gossipManager := gossip_mock.NewMockGossip(ctrl)
			published := gossipManager.EXPECT().Publish(gomock.Any(), tc.topic, gomock.Any()).Return(nil).Times(tc.failedIndex)
			gossipManager.EXPECT().Publish(gomock.Any(), tc.topic, gomock.Any()).Return(publishErr).After(published)
			recorder := tc.post(t, ctrl, gossipManager)
			require.Equal(t, tc.status, recorder.Code, recorder.Body.String())
			if tc.status == http.StatusBadRequest {
				var resp poolingError
				require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &resp))
				require.Equal(t, []poolingFailure{{Index: tc.failedIndex, Message: publishErr.Error()}}, resp.Failures)
			}
		})
	}
}

func TestPoolAttesterSlashingRejectsDisjointIndices(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.ElectraVersion} {
		for _, route := range []string{"v1", "v2"} {
			for _, pooled := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/pooled=%t", version, route, pooled), func(t *testing.T) {
					ctrl := gomock.NewController(t)
					cfg := clparams.MainnetBeaconConfig
					epoch := uint64(0)
					if version == clparams.ElectraVersion {
						epoch = cfg.ElectraForkEpoch
					}
					clock := eth_clock.NewMockEthereumClock(ctrl)
					if route == "v1" {
						clock.EXPECT().GetCurrentEpoch().Return(epoch)
					}
					anchor := state.New(&cfg)
					anchor.SetVersion(version)
					synced := synced_data.NewSyncedDataManager(&cfg, true)
					opPool := pool.NewOperationsPool(&cfg)
					store, err := forkchoice.NewForkChoiceStore(clock, anchor, nil, opPool, nil, nil, synced, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
					require.NoError(t, err)
					anchorRoot, err := anchor.BlockRoot()
					require.NoError(t, err)
					require.NoError(t, synced.OnHeadStateWithBlockRoot(anchor, anchorRoot))
					publisher := gossip_mock.NewMockGossip(ctrl)
					publisher.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
					handler := &ApiHandler{
						logger:          log.Root(),
						beaconChainCfg:  &cfg,
						ethClock:        clock,
						forkchoiceStore: store,
						operationsPool:  opPool,
						sentinel:        &nonNilSentinelClient{},
						gossipManager:   publisher,
						routerCfg:       &beacon_router_configuration.RouterConfiguration{Beacon: true},
					}
					handler.init()
					slashing := cltypes.NewAttesterSlashing(version)
					slashing.Attestation_1.AttestingIndices.Append(1)
					slashing.Attestation_2.AttestingIndices.Append(2)
					slashing.Attestation_1.Data.BeaconBlockRoot = common.Hash{1}
					slashing.Attestation_2.Data.BeaconBlockRoot = common.Hash{2}
					if pooled {
						// The pool key covers only the signatures, which this slashing shares.
						opPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(slashing), cltypes.NewAttesterSlashing(version))
					}
					poolSize := len(opPool.AttesterSlashingsPool.Raw())
					body, err := json.Marshal(slashing)
					require.NoError(t, err)
					request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/"+route+"/beacon/pool/attester_slashings", bytes.NewReader(body))
					if route == "v2" {
						request.Header.Set("Eth-Consensus-Version", version.String())
					}
					recorder := httptest.NewRecorder()
					handler.mux.ServeHTTP(recorder, request)
					require.Equal(t, http.StatusBadRequest, recorder.Code)
					require.Contains(t, recorder.Body.String(), "attester slashing has an empty attesting indices intersection")
					require.Len(t, opPool.AttesterSlashingsPool.Raw(), poolSize)
				})
			}
		}
	}
}

func TestPoolAttesterSlashingValidatesKnownSlashings(t *testing.T) {
	signed := func(t *testing.T, s *state.CachingBeaconState, key *bls.PrivateKey, data *solid.AttestationData) common.Bytes96 {
		t.Helper()
		domain, err := s.GetDomain(s.BeaconConfig().DomainBeaconAttester, data.Target.Epoch)
		require.NoError(t, err)
		root, err := fork.ComputeSigningRoot(data, domain)
		require.NoError(t, err)
		return common.Bytes96(key.Sign(root[:]).Bytes())
	}
	newSlashing := func(t *testing.T, s *state.CachingBeaconState, key *bls.PrivateKey, root1, root2 common.Hash) *cltypes.AttesterSlashing {
		t.Helper()
		slashing := cltypes.NewAttesterSlashing(clparams.Phase0Version)
		for _, att := range []struct {
			attestation *cltypes.IndexedAttestation
			root        common.Hash
		}{{slashing.Attestation_1, root1}, {slashing.Attestation_2, root2}} {
			att.attestation.AttestingIndices.Append(0)
			att.attestation.Data.BeaconBlockRoot = att.root
			att.attestation.Signature = signed(t, s, key, att.attestation.Data)
		}
		return slashing
	}

	for _, tc := range []struct {
		name           string
		request        func(t *testing.T, s *state.CachingBeaconState, key *bls.PrivateKey, pooled *cltypes.AttesterSlashing) *cltypes.AttesterSlashing
		status         int
		publish        bool
		slashValidator bool
	}{
		{
			name: "pooled duplicate",
			request: func(t *testing.T, s *state.CachingBeaconState, key *bls.PrivateKey, pooled *cltypes.AttesterSlashing) *cltypes.AttesterSlashing {
				return pooled
			},
			status:  http.StatusOK,
			publish: true,
		},
		{
			name: "pooled signatures with null data",
			request: func(t *testing.T, s *state.CachingBeaconState, key *bls.PrivateKey, pooled *cltypes.AttesterSlashing) *cltypes.AttesterSlashing {
				req := newSlashing(t, s, key, common.Hash{1}, common.Hash{2})
				req.Attestation_1.Data = nil
				return req
			},
			status: http.StatusBadRequest,
		},
		{
			name: "pooled signatures with tampered data",
			request: func(t *testing.T, s *state.CachingBeaconState, key *bls.PrivateKey, pooled *cltypes.AttesterSlashing) *cltypes.AttesterSlashing {
				req := newSlashing(t, s, key, common.Hash{1}, common.Hash{2})
				req.Attestation_1.Data.Slot = 5
				return req
			},
			status: http.StatusBadRequest,
		},
		{
			name: "seen indices with valid signatures",
			request: func(t *testing.T, s *state.CachingBeaconState, key *bls.PrivateKey, pooled *cltypes.AttesterSlashing) *cltypes.AttesterSlashing {
				return newSlashing(t, s, key, common.Hash{3}, common.Hash{4})
			},
			status: http.StatusOK,
		},
		{
			name: "seen indices with invalid signature",
			request: func(t *testing.T, s *state.CachingBeaconState, key *bls.PrivateKey, pooled *cltypes.AttesterSlashing) *cltypes.AttesterSlashing {
				req := newSlashing(t, s, key, common.Hash{3}, common.Hash{4})
				req.Attestation_2.Signature = pooled.Attestation_2.Signature
				return req
			},
			status: http.StatusBadRequest,
		},
		{
			name: "seen indices with no slashable validator",
			request: func(t *testing.T, s *state.CachingBeaconState, key *bls.PrivateKey, pooled *cltypes.AttesterSlashing) *cltypes.AttesterSlashing {
				return newSlashing(t, s, key, common.Hash{3}, common.Hash{4})
			},
			status:         http.StatusBadRequest,
			slashValidator: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			cfg := clparams.MainnetBeaconConfig
			clock := eth_clock.NewMockEthereumClock(ctrl)
			clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
			key, err := bls.NewPrivateKeyFromIKM(make([]byte, 32))
			require.NoError(t, err)
			var pubKey common.Bytes48
			copy(pubKey[:], bls.CompressPublicKey(key.PublicKey()))
			anchor := state.New(&cfg)
			require.NoError(t, anchor.AddValidator(solid.NewValidatorFromParameters(pubKey, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch), cfg.MaxEffectiveBalance))
			synced := synced_data.NewSyncedDataManager(&cfg, true)
			opPool := pool.NewOperationsPool(&cfg)
			store, err := forkchoice.NewForkChoiceStore(clock, anchor, nil, opPool, nil, beaconevents.NewEventEmitter(), synced, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
			require.NoError(t, err)
			anchorRoot, err := anchor.BlockRoot()
			require.NoError(t, err)
			require.NoError(t, synced.OnHeadStateWithBlockRoot(anchor, anchorRoot))
			var published [][]byte
			publisher := gossip_mock.NewMockGossip(ctrl)
			publisher.EXPECT().Publish(gomock.Any(), clgossip.TopicNameAttesterSlashing, gomock.Any()).DoAndReturn(func(_ context.Context, _ string, data []byte) error {
				published = append(published, data)
				return nil
			}).AnyTimes()
			handler := &ApiHandler{
				logger:          log.Root(),
				beaconChainCfg:  &cfg,
				ethClock:        clock,
				forkchoiceStore: store,
				operationsPool:  opPool,
				sentinel:        &nonNilSentinelClient{},
				gossipManager:   publisher,
			}
			submit := func(slashing *cltypes.AttesterSlashing) int {
				body, err := json.Marshal(slashing)
				require.NoError(t, err)
				recorder := httptest.NewRecorder()
				request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/attester_slashings", bytes.NewReader(body))
				handler.PostEthV1BeaconPoolAttesterSlashings(recorder, request)
				return recorder.Code
			}

			pooled := newSlashing(t, anchor, key, common.Hash{1}, common.Hash{2})
			require.Equal(t, http.StatusOK, submit(pooled))
			require.Len(t, opPool.AttesterSlashingsPool.Raw(), 1)
			pooledSSZ, err := pooled.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Equal(t, [][]byte{pooledSSZ}, published)
			published = nil

			if tc.slashValidator {
				require.NoError(t, anchor.SetValidatorSlashed(0, true))
				require.NoError(t, synced.OnHeadState(anchor))
			}
			require.Equal(t, tc.status, submit(tc.request(t, anchor, key, pooled)))
			require.Len(t, opPool.AttesterSlashingsPool.Raw(), 1)
			if tc.publish {
				require.Equal(t, [][]byte{pooledSSZ}, published)
			} else {
				require.Empty(t, published)
			}
		})
	}
}

func TestPoolAttesterSlashings(t *testing.T) {
	attesterSlashing := cltypes.NewAttesterSlashing(clparams.DenebVersion)
	attesterSlashing.Attestation_1.AttestingIndices = solid.NewRawUint64List(2048, []uint64{2, 3, 4, 5, 6})
	attesterSlashing.Attestation_2.AttestingIndices = solid.NewRawUint64List(2048, []uint64{2, 3, 4, 1, 6})
	// find server
	_, _, _, _, _, handler, _, syncedDataMgr, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	mockBeaconState := &state.CachingBeaconState{BeaconState: raw.New(&clparams.BeaconChainConfig{})}
	mockBeaconState.SetVersion(clparams.DenebVersion)
	syncedDataMgr.(*sync_mock_services.MockSyncedData).EXPECT().ViewHeadState(gomock.Any()).DoAndReturn(func(vhsf synced_data.ViewHeadStateFn) error {
		return vhsf(mockBeaconState)
	}).AnyTimes()

	server := httptest.NewServer(handler.mux)
	defer server.Close()
	// json
	req, err := json.Marshal(attesterSlashing)
	require.NoError(t, err)
	// post attester slashing
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/attester_slashings", bytes.NewBuffer(req))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, 200, resp.StatusCode)
	// get attester slashings
	getReq, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/pool/attester_slashings", nil)
	require.NoError(t, err)
	resp, err = server.Client().Do(getReq)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, 200, resp.StatusCode)
	out := struct {
		Data []*cltypes.AttesterSlashing `json:"data"`
	}{
		Data: []*cltypes.AttesterSlashing{
			cltypes.NewAttesterSlashing(clparams.DenebVersion),
		},
	}

	err = json.NewDecoder(resp.Body).Decode(&out)
	require.NoError(t, err)

	require.Len(t, out.Data, 1)
	require.Equal(t, attesterSlashing, out.Data[0])
}

func TestPostPoolAttesterSlashingBodyLimit(t *testing.T) {
	const bodyLimit = attesterSlashingJSONOverhead + attesterSlashingJSONBytesPerIndexPair
	for _, tc := range []struct {
		name   string
		size   int
		status int
	}{
		{name: "at limit", size: bodyLimit, status: http.StatusOK},
		{name: "over limit", size: bodyLimit + 1, status: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cfg.MaxValidatorsPerCommittee = 1
			handler, store := newAttesterSlashingTestHandler(t, &cfg, 0)

			slashing := cltypes.NewAttesterSlashing(clparams.Phase0Version)
			slashing.Attestation_1.AttestingIndices.Append(1)
			slashing.Attestation_2.AttestingIndices.Append(1)
			body, err := json.Marshal(slashing)
			require.NoError(t, err)
			body = append(body, bytes.Repeat([]byte(" "), tc.size-len(body))...)

			resp := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/attester_slashings", bytes.NewReader(body))
			handler.PostEthV1BeaconPoolAttesterSlashings(resp, req)
			require.Equal(t, tc.status, resp.Code, resp.Body.String())
			if tc.status == http.StatusOK {
				require.Equal(t, 1, store.Pool.AttesterSlashingsPool.Len())
			} else {
				require.Zero(t, store.Pool.AttesterSlashingsPool.Len())
			}
		})
	}
}

func TestPostPoolAttesterSlashingFullLists(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	for _, tc := range []struct {
		name  string
		epoch uint64
	}{
		{name: "pre-Electra", epoch: 0},
		{name: "Electra", epoch: cfg.ElectraForkEpoch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			version := cfg.GetCurrentStateVersion(tc.epoch)
			limit := int(state.MaxIndexedAttestationIndices(&cfg, version))
			handler, store := newAttesterSlashingTestHandler(t, &cfg, tc.epoch)

			slashing := cltypes.NewAttesterSlashing(version)
			for i := range limit {
				// 20-digit values, the widest decimal uint64 strings.
				slashing.Attestation_1.AttestingIndices.Append(math.MaxUint64 - uint64(i))
				slashing.Attestation_2.AttestingIndices.Append(math.MaxUint64 - uint64(i))
			}
			body, err := json.Marshal(slashing)
			require.NoError(t, err)
			require.Less(t, len(body), attesterSlashingJSONOverhead+limit*attesterSlashingJSONBytesPerIndexPair)

			resp := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/attester_slashings", bytes.NewReader(body))
			handler.PostEthV1BeaconPoolAttesterSlashings(resp, req)
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
			stored := store.Pool.AttesterSlashingsPool.Raw()
			require.Len(t, stored, 1)
			require.Equal(t, limit, stored[0].Attestation_1.AttestingIndices.Length())
			require.Equal(t, limit, stored[0].Attestation_2.AttestingIndices.Length())
		})
	}
}

func TestPostPoolAttesterSlashingIndexLimit(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxValidatorsPerCommittee = 1
	cfg.MaxCommitteesPerSlot = 2
	for _, tc := range []struct {
		name           string
		epoch          uint64
		limit          int
		count          int
		first          bool
		duplicateField string
		status         int
	}{
		{name: "pre-Electra at limit", epoch: 0, limit: 1, count: 1, status: http.StatusOK},
		{name: "pre-Electra over limit", epoch: 0, limit: 1, count: 2, status: http.StatusBadRequest},
		{name: "Electra at limit", epoch: cfg.ElectraForkEpoch, limit: 2, count: 2, status: http.StatusOK},
		{name: "Electra over limit", epoch: cfg.ElectraForkEpoch, limit: 2, count: 3, status: http.StatusBadRequest},
		{name: "Electra first attestation over limit", epoch: cfg.ElectraForkEpoch, limit: 2, count: 3, first: true, status: http.StatusBadRequest},
		{name: "Electra repeated first attestation at limit", epoch: cfg.ElectraForkEpoch, limit: 2, count: 2, first: true, duplicateField: "attestation_1", status: http.StatusOK},
		{name: "Electra repeated second attestation at limit", epoch: cfg.ElectraForkEpoch, limit: 2, count: 2, duplicateField: "attestation_2", status: http.StatusOK},
		{name: "Electra repeated first attestation over limit", epoch: cfg.ElectraForkEpoch, limit: 2, count: 3, first: true, duplicateField: "attestation_1", status: http.StatusBadRequest},
		{name: "Electra repeated second attestation over limit", epoch: cfg.ElectraForkEpoch, limit: 2, count: 3, duplicateField: "attestation_2", status: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler, store := newAttesterSlashingTestHandler(t, &cfg, tc.epoch)
			slashing := cltypes.NewAttesterSlashing(cfg.GetCurrentStateVersion(tc.epoch))
			slashing.Attestation_1.AttestingIndices.Append(1)
			for i := range tc.count {
				slashing.Attestation_2.AttestingIndices.Append(uint64(i + 1))
			}
			if tc.first {
				slashing.Attestation_1, slashing.Attestation_2 = slashing.Attestation_2, slashing.Attestation_1
			}
			body, err := json.Marshal(slashing)
			require.NoError(t, err)
			if tc.duplicateField != "" {
				body = fmt.Appendf(nil, `{"%s":null,%s`, tc.duplicateField, body[1:])
			}

			resp := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/attester_slashings", bytes.NewReader(body))
			handler.PostEthV1BeaconPoolAttesterSlashings(resp, req)
			require.Equal(t, tc.status, resp.Code, resp.Body.String())
			if tc.status == http.StatusOK {
				stored := store.Pool.AttesterSlashingsPool.Raw()
				require.Len(t, stored, 1)
				require.Equal(t, tc.limit, stored[0].Attestation_1.AttestingIndices.Cap())
				require.Equal(t, tc.limit, stored[0].Attestation_2.AttestingIndices.Cap())
			} else {
				require.Contains(t, resp.Body.String(), "attesting indices exceed limit")
				if tc.first {
					require.Contains(t, resp.Body.String(), "attestation_1:")
				} else {
					require.Contains(t, resp.Body.String(), "attestation_2:")
				}
				require.Zero(t, store.Pool.AttesterSlashingsPool.Len())
			}
		})
	}
}

func TestPostPoolAttesterSlashingRequiresBothAttestations(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	attestation := cltypes.NewIndexedAttestation(clparams.Phase0Version)
	attestation.AttestingIndices.Append(1)

	for _, tc := range []struct {
		name string
		body map[string]*cltypes.IndexedAttestation
	}{
		{name: "missing first", body: map[string]*cltypes.IndexedAttestation{"attestation_2": attestation}},
		{name: "missing second", body: map[string]*cltypes.IndexedAttestation{"attestation_1": attestation}},
		{name: "null first", body: map[string]*cltypes.IndexedAttestation{"attestation_1": nil, "attestation_2": attestation}},
		{name: "null second", body: map[string]*cltypes.IndexedAttestation{"attestation_1": attestation, "attestation_2": nil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler, store := newAttesterSlashingTestHandler(t, &cfg, 0)
			body, err := json.Marshal(tc.body)
			require.NoError(t, err)

			resp := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/attester_slashings", bytes.NewReader(body))
			handler.PostEthV1BeaconPoolAttesterSlashings(resp, req)
			require.Equal(t, http.StatusBadRequest, resp.Code, resp.Body.String())
			require.Zero(t, store.Pool.AttesterSlashingsPool.Len())
		})
	}
}

func newAttesterSlashingTestHandler(t *testing.T, cfg *clparams.BeaconChainConfig, epoch uint64) (*ApiHandler, *mock_services2.ForkChoiceStorageMock) {
	t.Helper()
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentEpoch().Return(epoch)
	store := mock_services2.NewForkChoiceStorageMock(t)
	store.Pool = pool.NewOperationsPool(cfg)
	return &ApiHandler{beaconChainCfg: cfg, ethClock: clock, forkchoiceStore: store}, store
}

func poolBodyLimit(t *testing.T, maxElements, elementBytes uint64) int64 {
	t.Helper()
	limit, err := maxPoolJSONSize(maxElements, elementBytes)
	require.NoError(t, err)
	return limit
}

func TestPostPoolBodyLimits(t *testing.T) {
	// Distinct committees and validators per committee, both above one, so a limit that drops either factor
	// does not match the body size the test expects.
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxCommitteesPerSlot = 2
	cfg.MaxValidatorsPerCommittee = 3
	committeeSeats := cfg.MaxCommitteesPerSlot * cfg.MaxValidatorsPerCommittee
	ctrl := gomock.NewController(t)
	exitService := services_mock.NewMockVoluntaryExitService(ctrl)
	exitService.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).Return(services.ErrIgnore).AnyTimes()
	slashingService := services_mock.NewMockProposerSlashingService(ctrl)
	slashingService.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).Return(services.ErrIgnore).AnyTimes()
	handler := &ApiHandler{
		beaconChainCfg:          &cfg,
		operationsPool:          pool.NewOperationsPool(&cfg),
		voluntaryExitService:    exitService,
		proposerSlashingService: slashingService,
	}
	setDutiesClockEpoch(handler, cfg.AltairForkEpoch)
	exit, err := json.Marshal(&cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{}})
	require.NoError(t, err)
	slashing, err := json.Marshal(&cltypes.ProposerSlashing{
		Header1: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}},
		Header2: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}},
	})
	require.NoError(t, err)
	emptyList := []byte("[]")

	for _, tc := range []struct {
		name    string
		post    http.HandlerFunc
		version string
		body    []byte
		limit   int64
	}{
		{
			name: "v1 attestations", post: handler.PostEthV1BeaconPoolAttestations, body: emptyList,
			limit: poolBodyLimit(t, committeeSeats, attestationJSONBytes+hexBitlistJSONBytes(cfg.MaxValidatorsPerCommittee)),
		},
		{
			name: "v2 attestations", post: handler.PostEthV2BeaconPoolAttestations, version: "electra", body: emptyList,
			limit: poolBodyLimit(t, committeeSeats, singleAttestationJSONBytes),
		},
		{
			name: "voluntary exit", post: handler.PostEthV1BeaconPoolVoluntaryExits, body: exit,
			limit: poolBodyLimit(t, 1, voluntaryExitJSONBytes),
		},
		{
			name: "proposer slashing", post: handler.PostEthV1BeaconPoolProposerSlashings, body: slashing,
			limit: poolBodyLimit(t, 1, proposerSlashingJSONBytes),
		},
		{
			name: "bls to execution changes", post: handler.PostEthV1BeaconPoolBlsToExecutionChanges, body: emptyList,
			limit: poolBodyLimit(t, maxBLSToExecutionChangesPerRequest, blsToExecutionChangeJSONBytes),
		},
		{
			name: "aggregates and proofs", post: handler.PostEthV1ValidatorAggregatesAndProof, body: emptyList,
			limit: poolBodyLimit(t, cfg.MaxCommitteesPerSlot*cfg.TargetAggregatorsPerCommittee, aggregateAndProofJSONBytes+hexBitlistJSONBytes(committeeSeats)),
		},
		{
			name: "sync committee messages", post: handler.PostEthV1BeaconPoolSyncCommittees, body: emptyList,
			limit: poolBodyLimit(t, cfg.SyncCommitteeSize, syncCommitteeMessageJSONBytes),
		},
		{
			name: "contributions and proofs", post: handler.PostEthV1ValidatorContributionsAndProofs, body: emptyList,
			limit: poolBodyLimit(t, cfg.SyncCommitteeSize, contributionAndProofJSONBytes+2*uint64(cfg.SyncCommitteeAggregationBitsSize())),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pad := func(size int64) []byte { return bytes.Repeat([]byte(" "), int(size)-len(tc.body)) }
			post := func(body []byte) *httptest.ResponseRecorder {
				resp := httptest.NewRecorder()
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
				req.Header.Set("Eth-Consensus-Version", tc.version)
				tc.post(resp, req)
				return resp
			}
			for _, padding := range []struct {
				name string
				body func(size int64) []byte
			}{
				{name: "leading", body: func(size int64) []byte { return slices.Concat(pad(size), tc.body) }},
				{name: "trailing", body: func(size int64) []byte { return slices.Concat(tc.body, pad(size)) }},
			} {
				t.Run(padding.name, func(t *testing.T) {
					resp := post(padding.body(tc.limit))
					require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
					resp = post(padding.body(tc.limit + 1))
					require.Equal(t, http.StatusBadRequest, resp.Code)
					require.Contains(t, resp.Body.String(), "request body too large")
				})
			}
			t.Run("data after the value", func(t *testing.T) {
				resp := post(slices.Concat(tc.body, []byte("x")))
				require.Equal(t, http.StatusBadRequest, resp.Code, resp.Body.String())
				require.Contains(t, resp.Body.String(), "after top-level value")
			})
		})
	}
}

// A config that overflows the attestation byte limit past int64 must answer 500: http.MaxBytesReader reads a
// non-positive limit as zero, which would reject even an empty list.
func TestPostPoolAttestationsRejectsUnsupportedLimit(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxCommitteesPerSlot = 32
	cfg.MaxValidatorsPerCommittee = 1 << 30
	handler := &ApiHandler{beaconChainCfg: &cfg}

	resp := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/attestations", strings.NewReader("[]"))
	handler.PostEthV1BeaconPoolAttestations(resp, req)

	require.Equal(t, http.StatusInternalServerError, resp.Code)
	require.Contains(t, resp.Body.String(), "request body limit exceeds supported range")
}

func TestAggregatesOfSmallCommittees(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	const committeeSize = 31
	data := &solid.AttestationData{
		Slot:   cfg.ElectraForkEpoch * cfg.SlotsPerEpoch,
		Target: solid.Checkpoint{Epoch: cfg.ElectraForkEpoch},
	}
	var batch []*cltypes.SignedAggregateAndProof
	for index := range cfg.MaxCommitteesPerSlot * committeeSize {
		proof := common.Bytes96{byte(index)}
		require.True(t, state.IsAggregator(&cfg, committeeSize, proof))
		single := solid.SingleAttestation{CommitteeIndex: index / committeeSize, AttesterIndex: index, Data: data}
		aggregate, err := single.ToAttestation(int(index%committeeSize), committeeSize, int(cfg.MaxCommitteesPerSlot), &cfg)
		require.NoError(t, err)
		batch = append(batch, &cltypes.SignedAggregateAndProof{
			Message: &cltypes.AggregateAndProof{AggregatorIndex: index, Aggregate: aggregate, SelectionProof: proof},
		})
	}

	body, err := json.Marshal(batch)
	require.NoError(t, err)
	handler := &ApiHandler{beaconChainCfg: &cfg}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader(body))
	items, err := handler.decodeSignedAggregatesAndProofs(httptest.NewRecorder(), req)
	require.NoError(t, err)
	require.Len(t, items, 124)
}

func TestAggregateJSONListCount(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxCommitteesPerSlot = 2
	cfg.TargetAggregatorsPerCommittee = 3
	handler := &ApiHandler{beaconChainCfg: &cfg}
	const item = `{"message":{"aggregator_index":"1"}}`
	const maxItems = 12
	atLimit := "[" + strings.Repeat(item+",", maxItems-1) + item

	for _, tc := range []struct {
		name, suffix, wantError string
	}{
		{"at limit", "]", ""},
		{"one more", "," + item + "]", "at most 12"},
		{"count checked before decoding next item", `,{"signature":"invalid"}]`, "at most 12"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(atLimit+tc.suffix))
			items, err := handler.decodeSignedAggregatesAndProofs(httptest.NewRecorder(), req)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Nil(t, items)
				return
			}
			require.NoError(t, err)
			require.Len(t, items, maxItems)
		})
	}
}

func TestPostPoolBatchItemLimits(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxCommitteesPerSlot = 2
	cfg.MaxValidatorsPerCommittee = 3
	cfg.SyncCommitteeSize = 32
	handler := &ApiHandler{beaconChainCfg: &cfg}
	setDutiesClockEpoch(handler, cfg.AltairForkEpoch)

	attestation := &solid.Attestation{
		AggregationBits: solid.BitlistFromBytes([]byte{0x03}, int(cfg.MaxValidatorsPerCommittee)),
		Data:            &solid.AttestationData{},
	}
	single := &solid.SingleAttestation{Data: &solid.AttestationData{}}
	change := &cltypes.SignedBLSToExecutionChange{Message: &cltypes.BLSToExecutionChange{}}
	contribution := &cltypes.SignedContributionAndProof{Message: &cltypes.ContributionAndProof{
		Contribution: &cltypes.Contribution{AggregationBits: make([]byte, cfg.SyncCommitteeAggregationBitsSize())},
	}}

	for _, tc := range []struct {
		name, version string
		item          any
		maxItems      int
		post          http.HandlerFunc
	}{
		{"v1 attestations", "", attestation, 6, handler.PostEthV1BeaconPoolAttestations},
		{"v2 attestations", "electra", single, 6, handler.PostEthV2BeaconPoolAttestations},
		{"bls to execution changes", "", change, maxBLSToExecutionChangesPerRequest, handler.PostEthV1BeaconPoolBlsToExecutionChanges},
		{"sync committee messages", "", &cltypes.SyncCommitteeMessage{}, 32, handler.PostEthV1BeaconPoolSyncCommittees},
		{"contributions and proofs", "", contribution, 32, handler.PostEthV1ValidatorContributionsAndProofs},
	} {
		t.Run(tc.name, func(t *testing.T) {
			item, err := json.Marshal(tc.item)
			require.NoError(t, err)
			// The decoder must check the count before parsing the malformed extra item.
			body := "[" + strings.Repeat(string(item)+",", tc.maxItems) + "{]"
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
			req.Header.Set("Eth-Consensus-Version", tc.version)
			resp := httptest.NewRecorder()
			tc.post(resp, req)
			require.Contains(t, requireIndexedRequestError(t, resp), fmt.Sprintf("request allows at most %d items", tc.maxItems))
		})
	}
}

func TestDecodeJSONListFraming(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		want       bool
	}{
		{"null list", "null", true},
		{"empty list", "[]", true},
		{"trailing whitespace", "[1]\t\r\n ", true},
		{"missing end", "[1", false},
		{"wrong end", "[1}", false},
		{"trailing comma at item cap", "[1,2, ]", false},
		{"missing comma at item cap", "[1,2 3]", false},
		{"second value", "[]{}", false},
		{"incomplete trailing value", `[]"`, false},
		{"non-JSON whitespace", "[]\u00a0", false},
		{"top-level scalar", "1", false},
		{"top-level object", "{}", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(tc.body))
			items, err := decodeJSONList[int](httptest.NewRecorder(), req, 16, 2)
			if !tc.want {
				require.Error(t, err)
				require.NotContains(t, err.Error(), "request allows at most")
				require.Nil(t, items)
				return
			}
			require.NoError(t, err)
			encoded, err := json.Marshal(items)
			require.NoError(t, err)
			require.JSONEq(t, tc.body, string(encoded))
		})
	}
}

func TestDecodeJSONListErrors(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"empty body", "", "unexpected end of JSON input"},
		{"whitespace only", " \t\r\n", "unexpected end of JSON input"},
		{"byte limit before first token", strings.Repeat(" ", 17), "request body too large"},
		{"byte limit at item cap", "[1,2" + strings.Repeat(" ", 16) + "]", "request body too large"},
		{"byte limit after separator", "[1,2," + strings.Repeat(" ", 16) + "3]", "request body too large"},
		{"extra item", `[1,2,"`, "request allows at most 2 items"},
		{"truncated at item cap", "[1,2", "unexpected end of JSON input"},
		{"null item", "[1,null]", "element at index 1 is null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(tc.body))
			items, err := decodeJSONList[int](httptest.NewRecorder(), req, 16, 2)
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, items)
		})
	}
}

func TestPostValidatorAggregatesAndProofsRejectsOverflowingLimit(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxCommitteesPerSlot = 64
	cfg.TargetAggregatorsPerCommittee = (1 << 58) + 1
	handler := &ApiHandler{beaconChainCfg: &cfg}

	resp := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/aggregate_and_proofs", strings.NewReader("[]"))
	req.Header.Set("Content-Type", "application/json")
	handler.PostEthV1ValidatorAggregatesAndProof(resp, req)

	require.Equal(t, http.StatusInternalServerError, resp.Code, resp.Body.String())
	require.Contains(t, resp.Body.String(), "request body limit exceeds supported range")
}

func TestPoolJSONElementBudgets(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	const widest = math.MaxUint64
	data := &solid.AttestationData{Slot: widest, CommitteeIndex: widest, Source: solid.Checkpoint{Epoch: widest}, Target: solid.Checkpoint{Epoch: widest}}
	attestation := func(maxBits uint64) *solid.Attestation {
		return &solid.Attestation{
			AggregationBits: solid.NewBitList(int(maxBits/8+1), int(maxBits)),
			Data:            data,
			CommitteeBits:   solid.NewBitVector(int(cfg.MaxCommitteesPerSlot)),
		}
	}
	header := func() *cltypes.SignedBeaconBlockHeader {
		return &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: widest, ProposerIndex: widest}}
	}
	for _, tc := range []struct {
		name    string
		element any
		budget  uint64
	}{
		{
			name: "attestation", element: attestation(cfg.MaxValidatorsPerCommittee),
			budget: attestationJSONBytes + hexBitlistJSONBytes(cfg.MaxValidatorsPerCommittee),
		},
		{
			name: "single attestation", element: &solid.SingleAttestation{CommitteeIndex: widest, AttesterIndex: widest, Data: data},
			budget: singleAttestationJSONBytes,
		},
		{
			name: "voluntary exit", element: &cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{Epoch: widest, ValidatorIndex: widest}},
			budget: voluntaryExitJSONBytes,
		},
		{
			name: "proposer slashing", element: &cltypes.ProposerSlashing{Header1: header(), Header2: header()},
			budget: proposerSlashingJSONBytes,
		},
		{
			name: "bls to execution change", element: &cltypes.SignedBLSToExecutionChange{Message: &cltypes.BLSToExecutionChange{ValidatorIndex: widest}},
			budget: blsToExecutionChangeJSONBytes,
		},
		{
			name:    "aggregate and proof",
			element: &cltypes.SignedAggregateAndProof{Message: &cltypes.AggregateAndProof{AggregatorIndex: widest, Aggregate: attestation(maxAttestationsPerSlot(&cfg))}},
			budget:  aggregateAndProofJSONBytes + hexBitlistJSONBytes(maxAttestationsPerSlot(&cfg)),
		},
		{
			name: "sync committee message", element: &cltypes.SyncCommitteeMessage{Slot: widest, ValidatorIndex: widest},
			budget: syncCommitteeMessageJSONBytes,
		},
		{
			name: "contribution and proof",
			element: &cltypes.SignedContributionAndProof{Message: &cltypes.ContributionAndProof{
				AggregatorIndex: widest,
				Contribution:    &cltypes.Contribution{Slot: widest, SubcommitteeIndex: widest, AggregationBits: make([]byte, cfg.SyncCommitteeAggregationBitsSize())},
			}},
			budget: contributionAndProofJSONBytes + 2*uint64(cfg.SyncCommitteeAggregationBitsSize()),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Indented as an element of an indented array.
			encoded, err := json.MarshalIndent(tc.element, "    ", "    ")
			require.NoError(t, err)
			require.LessOrEqual(t, uint64(len(encoded)), tc.budget)
		})
	}
}

// Mainnet batches of attestations or BLS-to-execution changes must fit at their item caps in compact JSON.
// Use independent item counts so a missing factor in the handler cannot also lower the expected size.
func TestPoolBodyLimitElementCounts(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	perSlot := cfg.MaxCommitteesPerSlot * cfg.MaxValidatorsPerCommittee
	data := &solid.AttestationData{Slot: math.MaxUint64, CommitteeIndex: math.MaxUint64, Source: solid.Checkpoint{Epoch: math.MaxUint64}, Target: solid.Checkpoint{Epoch: math.MaxUint64}}
	single, err := json.Marshal(&solid.SingleAttestation{CommitteeIndex: math.MaxUint64, AttesterIndex: math.MaxUint64, Data: data})
	require.NoError(t, err)
	attestation, err := json.Marshal(&solid.Attestation{
		AggregationBits: solid.NewBitList(int(cfg.MaxValidatorsPerCommittee/8+1), int(cfg.MaxValidatorsPerCommittee)),
		Data:            data,
		CommitteeBits:   solid.NewBitVector(int(cfg.MaxCommitteesPerSlot)),
	})
	require.NoError(t, err)

	for _, tc := range []struct {
		name    string
		limit   int64
		element []byte
	}{
		{
			name:    "v1 attestations",
			limit:   poolBodyLimit(t, maxAttestationsPerSlot(&cfg), attestationJSONBytes+hexBitlistJSONBytes(cfg.MaxValidatorsPerCommittee)),
			element: attestation,
		},
		{
			name:    "v2 attestations",
			limit:   poolBodyLimit(t, maxAttestationsPerSlot(&cfg), singleAttestationJSONBytes),
			element: single,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.GreaterOrEqual(t, tc.limit, int64(perSlot)*int64(len(tc.element)),
				"the limit must hold one attestation per committee seat of a slot at its compact JSON size")
		})
	}

	change, err := json.Marshal(&cltypes.SignedBLSToExecutionChange{Message: &cltypes.BLSToExecutionChange{ValidatorIndex: math.MaxUint64}})
	require.NoError(t, err)
	require.Equal(t, 16384, maxBLSToExecutionChangesPerRequest,
		"the BLS-to-execution-change limit is chosen, not derived from a protocol maximum")
	require.GreaterOrEqual(t, poolBodyLimit(t, maxBLSToExecutionChangesPerRequest, blsToExecutionChangeJSONBytes), int64(16384)*int64(len(change)),
		"16384 changes must fit at their compact JSON size")
}

func TestPoolProposerSlashings(t *testing.T) {
	proposerSlashing := &cltypes.ProposerSlashing{
		Header1: &cltypes.SignedBeaconBlockHeader{
			Header: &cltypes.BeaconBlockHeader{
				Slot:          1,
				ProposerIndex: 3,
			},
		},
		Header2: &cltypes.SignedBeaconBlockHeader{
			Header: &cltypes.BeaconBlockHeader{
				Slot:          2,
				ProposerIndex: 4,
			},
		},
	}
	// find server
	_, _, _, _, _, handler, _, syncedDataMgr, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	mockBeaconState := &state.CachingBeaconState{BeaconState: raw.New(&clparams.BeaconChainConfig{})}
	mockBeaconState.SetVersion(clparams.DenebVersion)
	syncedDataMgr.(*sync_mock_services.MockSyncedData).EXPECT().ViewHeadState(gomock.Any()).DoAndReturn(func(vhsf synced_data.ViewHeadStateFn) error {
		return vhsf(mockBeaconState)
	}).AnyTimes()
	server := httptest.NewServer(handler.mux)
	defer server.Close()
	// json
	req, err := json.Marshal(proposerSlashing)
	require.NoError(t, err)

	// post attester slashing
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/proposer_slashings", bytes.NewBuffer(req))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, 200, resp.StatusCode)
	// get proposer slashings
	getReq, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/pool/proposer_slashings", nil)
	require.NoError(t, err)
	resp, err = server.Client().Do(getReq)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, 200, resp.StatusCode)
	out := struct {
		Data []*cltypes.ProposerSlashing `json:"data"`
	}{
		Data: []*cltypes.ProposerSlashing{},
	}

	err = json.NewDecoder(resp.Body).Decode(&out)
	require.NoError(t, err)

	require.Len(t, out.Data, 1)
	require.Equal(t, proposerSlashing, out.Data[0])
}

func TestPoolProposerSlashingRejectsNullHeadersDuringDecode(t *testing.T) {
	signedHeader := &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}}
	nullMessage := &cltypes.SignedBeaconBlockHeader{}
	handler := &ApiHandler{}

	for _, tc := range []struct {
		name    string
		header1 *cltypes.SignedBeaconBlockHeader
		header2 *cltypes.SignedBeaconBlockHeader
		field   string
	}{
		{name: "null second header", header1: signedHeader, field: "signed_header_2"},
		{name: "null second message", header1: signedHeader, header2: nullMessage, field: "signed_header_2"},
		{name: "null first header", header2: signedHeader, field: "signed_header_1"},
		{name: "null first message", header1: nullMessage, header2: signedHeader, field: "signed_header_1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := json.Marshal(&cltypes.ProposerSlashing{Header1: tc.header1, Header2: tc.header2})
			require.NoError(t, err)
			recorder := httptest.NewRecorder()
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/proposer_slashings", bytes.NewReader(body))

			require.NotPanics(t, func() { handler.PostEthV1BeaconPoolProposerSlashings(recorder, request) })
			require.Equal(t, http.StatusBadRequest, recorder.Code)
			require.Contains(t, recorder.Body.String(), tc.field)
		})
	}
}

func TestPoolProposerSlashingDoesNotPublishIgnored(t *testing.T) {
	ctrl := gomock.NewController(t)
	service := services_mock.NewMockProposerSlashingService(ctrl)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	proposerSlashing := &cltypes.ProposerSlashing{
		Header1: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}},
		Header2: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}},
	}
	requestBody, err := json.Marshal(proposerSlashing)
	require.NoError(t, err)
	service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).Return(services.ErrIgnore).Times(1)
	gossipManager.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	opPool := pool.NewOperationsPool(&clparams.MainnetBeaconConfig)
	otherProposer := &cltypes.ProposerSlashing{
		Header1: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{ProposerIndex: 1}},
		Header2: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{ProposerIndex: 1}},
	}
	opPool.ProposerSlashingsPool.Insert(pool.ComputeKeyForProposerSlashing(otherProposer), otherProposer)
	handler := &ApiHandler{
		logger:                  log.Root(),
		sentinel:                &nonNilSentinelClient{},
		operationsPool:          opPool,
		proposerSlashingService: service,
		gossipManager:           gossipManager,
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/proposer_slashings", bytes.NewReader(requestBody))

	handler.PostEthV1BeaconPoolProposerSlashings(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code)
}

func TestPoolProposerSlashingRetryOfSameProposerRepublishesPooled(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	_, st, _ := tests.GetBellatrixRandom()
	key, err := bls.GenerateKey()
	require.NoError(t, err)
	var pubkey common.Bytes48
	copy(pubkey[:], bls.CompressPublicKey(key.PublicKey()))
	st.SetValidatorAtIndex(0, solid.NewValidatorFromParameters(pubkey, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch))
	domain, err := st.GetDomain(cfg.DomainBeaconProposer, state.Epoch(st))
	require.NoError(t, err)
	sign := func(root common.Hash) *cltypes.SignedBeaconBlockHeader {
		header := &cltypes.BeaconBlockHeader{Slot: st.Slot(), ProposerIndex: 0, BodyRoot: root}
		signingRoot, err := fork.ComputeSigningRoot(header, domain)
		require.NoError(t, err)
		return &cltypes.SignedBeaconBlockHeader{Header: header, Signature: common.Bytes96(key.Sign(signingRoot[:]).Bytes())}
	}
	h1, h2, h3 := sign(common.Hash{1}), sign(common.Hash{2}), sign(common.Hash{3})
	pooled := &cltypes.ProposerSlashing{Header1: h1, Header2: h2}
	pooledSSZ, err := pooled.EncodeSSZ(nil)
	require.NoError(t, err)

	syncedData := synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, syncedData.OnHeadState(st))
	opPool := pool.NewOperationsPool(&cfg)
	var published [][]byte
	gossipManager := gossip_mock.NewMockGossip(gomock.NewController(t))
	gossipManager.EXPECT().Publish(gomock.Any(), clgossip.TopicNameProposerSlashing, gomock.Any()).DoAndReturn(func(_ context.Context, _ string, data []byte) error {
		published = append(published, data)
		if len(published) == 1 {
			return errors.New("topic not found")
		}
		return nil
	}).AnyTimes()
	handler := &ApiHandler{
		logger:                  log.Root(),
		sentinel:                &nonNilSentinelClient{},
		operationsPool:          opPool,
		proposerSlashingService: services.NewProposerSlashingService(opPool, syncedData, &cfg, nil, beaconevents.NewEventEmitter()),
		gossipManager:           gossipManager,
	}
	for _, tc := range []struct {
		slashing *cltypes.ProposerSlashing
		want     int
	}{
		{slashing: pooled, want: http.StatusInternalServerError},
		{slashing: &cltypes.ProposerSlashing{Header1: h2, Header2: h1}, want: http.StatusOK},
		{slashing: &cltypes.ProposerSlashing{Header1: h1, Header2: h3}, want: http.StatusOK},
		{slashing: pooled, want: http.StatusOK},
	} {
		body, err := json.Marshal(tc.slashing)
		require.NoError(t, err)
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconPoolProposerSlashings(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/proposer_slashings", bytes.NewReader(body)))
		require.Equal(t, tc.want, recorder.Code, recorder.Body.String())
	}
	require.Equal(t, [][]byte{pooledSSZ, pooledSSZ, pooledSSZ, pooledSSZ}, published)
}

func TestPoolOperationsReportUnavailableWithoutState(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	notSynced := fmt.Errorf("%w: no state accessible", synced_data.ErrNotSynced)

	t.Run("attester slashing", func(t *testing.T) {
		handler := &ApiHandler{forkchoiceStore: &attesterSlashingStore{
			onAttesterSlashing: func(*cltypes.AttesterSlashing, bool) error { return notSynced },
		}}
		recorder := httptest.NewRecorder()
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/attester_slashings", nil)

		handler.submitAttesterSlashing(recorder, request, cltypes.NewAttesterSlashing(clparams.Phase0Version))

		require.Equal(t, http.StatusServiceUnavailable, recorder.Code)
	})

	t.Run("proposer slashing", func(t *testing.T) {
		handler := &ApiHandler{proposerSlashingService: services.NewProposerSlashingService(
			pool.OperationsPool{}, synced_data.NewSyncedDataManager(&cfg, true), &cfg, nil, nil,
		)}
		body, err := json.Marshal(&cltypes.ProposerSlashing{
			Header1: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: 1, Root: common.Hash{1}}},
			Header2: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: 1, Root: common.Hash{2}}},
		})
		require.NoError(t, err)
		recorder := httptest.NewRecorder()
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/proposer_slashings", bytes.NewReader(body))

		handler.PostEthV1BeaconPoolProposerSlashings(recorder, request)

		require.Equal(t, http.StatusServiceUnavailable, recorder.Code)
	})

	t.Run("voluntary exit", func(t *testing.T) {
		service := services_mock.NewMockVoluntaryExitService(gomock.NewController(t))
		service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).Return(notSynced).Times(1)
		handler := &ApiHandler{voluntaryExitService: service}
		body, err := json.Marshal(&cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{}})
		require.NoError(t, err)
		recorder := httptest.NewRecorder()
		request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/voluntary_exits", bytes.NewReader(body))

		handler.PostEthV1BeaconPoolVoluntaryExits(recorder, request)

		require.Equal(t, http.StatusServiceUnavailable, recorder.Code)
	})
}

func TestPoolVoluntaryExitDoesNotPublishIgnored(t *testing.T) {
	ctrl := gomock.NewController(t)
	service := services_mock.NewMockVoluntaryExitService(ctrl)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	requestBody, err := json.Marshal(&cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{}})
	require.NoError(t, err)
	service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).Return(services.ErrIgnore).Times(1)
	gossipManager.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	handler := &ApiHandler{
		logger:               log.Root(),
		operationsPool:       pool.NewOperationsPool(&clparams.MainnetBeaconConfig),
		voluntaryExitService: service,
		gossipManager:        gossipManager,
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/voluntary_exits", bytes.NewReader(requestBody))

	handler.PostEthV1BeaconPoolVoluntaryExits(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code)
}

func TestPoolVoluntaryExitRepublishesPooledExitWhenIgnored(t *testing.T) {
	ctrl := gomock.NewController(t)
	service := services_mock.NewMockVoluntaryExitService(ctrl)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	opPool := pool.NewOperationsPool(&clparams.MainnetBeaconConfig)
	pooled := &cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{ValidatorIndex: 7}, Signature: common.Bytes96{1}}
	opPool.VoluntaryExitsPool.Insert(7, pooled)
	pooledSSZ, err := pooled.EncodeSSZ(nil)
	require.NoError(t, err)
	requestBody, err := json.Marshal(&cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{ValidatorIndex: 7}, Signature: common.Bytes96{2}})
	require.NoError(t, err)
	service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).Return(services.ErrIgnore).Times(1)
	gossipManager.EXPECT().Publish(gomock.Any(), clgossip.TopicNameVoluntaryExit, pooledSSZ).Return(nil).Times(1)
	handler := &ApiHandler{
		logger:               log.Root(),
		operationsPool:       opPool,
		voluntaryExitService: service,
		gossipManager:        gossipManager,
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/voluntary_exits", bytes.NewReader(requestBody))

	handler.PostEthV1BeaconPoolVoluntaryExits(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code)
}

func TestPoolVoluntaryExitRepublishesAfterPoolEviction(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.ShardCommitteePeriod = 0
	_, st, _ := tests.GetBellatrixRandom()
	key, err := bls.GenerateKey()
	require.NoError(t, err)
	var pubkey common.Bytes48
	copy(pubkey[:], bls.CompressPublicKey(key.PublicKey()))
	validator := solid.NewValidatorFromParameters(pubkey, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
	st.ValidatorSet().Set(0, validator)
	require.NoError(t, st.SetSlot(100*cfg.SlotsPerEpoch))

	domain, err := st.GetDomain(cfg.DomainVoluntaryExit, 1)
	require.NoError(t, err)
	exit := &cltypes.VoluntaryExit{Epoch: 1, ValidatorIndex: 0}
	root, err := fork.ComputeSigningRoot(exit, domain)
	require.NoError(t, err)
	signed := &cltypes.SignedVoluntaryExit{VoluntaryExit: exit, Signature: common.Bytes96(key.Sign(root[:]).Bytes())}
	body, err := json.Marshal(signed)
	require.NoError(t, err)

	syncedData := synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, syncedData.OnHeadState(st))
	opPool := &pool.OperationsPool{
		VoluntaryExitsPool: pool.NewOperationPool[uint64, *cltypes.SignedVoluntaryExit](1, "voluntaryExitsPool"),
	}
	verifier := services.NewBatchSignatureVerifier(t.Context(), nil)
	service := services.NewVoluntaryExitService(
		*opPool,
		beaconevents.NewEventEmitter(),
		syncedData,
		&cfg,
		eth_clock.NewEthereumClockWithNow(0, st.GenesisValidatorsRoot(), &cfg, func() time.Time {
			return time.Unix(int64(100*cfg.SlotsPerEpoch*cfg.SecondsPerSlot), 0)
		}),
		verifier,
	)
	ctrl := gomock.NewController(t)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	encoded, err := signed.EncodeSSZ(nil)
	require.NoError(t, err)
	gossipManager.EXPECT().Publish(gomock.Any(), clgossip.TopicNameVoluntaryExit, encoded).Return(nil).Times(2)
	handler := &ApiHandler{
		logger:               log.Root(),
		operationsPool:       *opPool,
		voluntaryExitService: service,
		gossipManager:        gossipManager,
	}
	post := func() int {
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconPoolVoluntaryExits(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/voluntary_exits", bytes.NewReader(body)))
		return recorder.Code
	}

	require.Equal(t, http.StatusOK, post())
	require.True(t, opPool.VoluntaryExitsPool.Has(0))
	require.True(t, opPool.VoluntaryExitsPool.Insert(1, &cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{ValidatorIndex: 1}}))
	require.False(t, opPool.VoluntaryExitsPool.Has(0))

	require.Equal(t, http.StatusOK, post())
	require.True(t, opPool.VoluntaryExitsPool.Has(0))
	require.True(t, opPool.VoluntaryExitsPool.Insert(2, &cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{ValidatorIndex: 2}}))
	require.False(t, opPool.VoluntaryExitsPool.Has(0))
	gossipMsg := &services.SignedVoluntaryExitForGossip{SignedVoluntaryExit: signed}
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, gossipMsg), services.ErrIgnore)
}

func TestPoolVoluntaryExits(t *testing.T) {
	voluntaryExit := &cltypes.SignedVoluntaryExit{
		VoluntaryExit: &cltypes.VoluntaryExit{
			Epoch:          1,
			ValidatorIndex: 3,
		},
	}
	// find server
	_, _, _, _, _, handler, _, syncedDataMgr, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	mockBeaconState := &state.CachingBeaconState{BeaconState: raw.New(&clparams.BeaconChainConfig{})}
	mockBeaconState.SetVersion(clparams.DenebVersion)
	syncedDataMgr.(*sync_mock_services.MockSyncedData).EXPECT().ViewHeadState(gomock.Any()).DoAndReturn(func(vhsf synced_data.ViewHeadStateFn) error {
		return vhsf(mockBeaconState)
	}).AnyTimes()
	server := httptest.NewServer(handler.mux)
	defer server.Close()
	// json
	req, err := json.Marshal(voluntaryExit)
	require.NoError(t, err)
	// post attester slashing
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/voluntary_exits", bytes.NewBuffer(req))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, 200, resp.StatusCode)
	// get voluntary exits
	getReq, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/pool/voluntary_exits", nil)
	require.NoError(t, err)
	resp, err = server.Client().Do(getReq)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, 200, resp.StatusCode)
	out := struct {
		Data []*cltypes.SignedVoluntaryExit `json:"data"`
	}{
		Data: []*cltypes.SignedVoluntaryExit{},
	}

	err = json.NewDecoder(resp.Body).Decode(&out)
	require.NoError(t, err)

	require.Len(t, out.Data, 1)
	require.Equal(t, voluntaryExit, out.Data[0])
}

func TestPoolBlsToExecutionChainges(t *testing.T) {
	msg := []*cltypes.SignedBLSToExecutionChange{
		{
			Message: &cltypes.BLSToExecutionChange{
				ValidatorIndex: 45,
			},
			Signature: common.Bytes96{2},
		},
		{
			Message: &cltypes.BLSToExecutionChange{
				ValidatorIndex: 46,
			},
		},
	}
	// find server
	_, _, _, _, _, handler, _, syncedDataMgr, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	mockBeaconState := &state.CachingBeaconState{BeaconState: raw.New(&clparams.BeaconChainConfig{})}
	mockBeaconState.SetVersion(clparams.DenebVersion)
	syncedDataMgr.(*sync_mock_services.MockSyncedData).EXPECT().ViewHeadState(gomock.Any()).DoAndReturn(func(vhsf synced_data.ViewHeadStateFn) error {
		return vhsf(mockBeaconState)
	}).AnyTimes()

	server := httptest.NewServer(handler.mux)
	defer server.Close()
	// json
	req, err := json.Marshal(msg)
	require.NoError(t, err)
	// post attester slashing
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/bls_to_execution_changes", bytes.NewBuffer(req))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, 200, resp.StatusCode)
	// get bls to execution changes
	getReq, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/pool/bls_to_execution_changes", nil)
	require.NoError(t, err)
	resp, err = server.Client().Do(getReq)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, 200, resp.StatusCode)
	out := struct {
		Data []*cltypes.SignedBLSToExecutionChange `json:"data"`
	}{
		Data: []*cltypes.SignedBLSToExecutionChange{},
	}

	err = json.NewDecoder(resp.Body).Decode(&out)
	require.NoError(t, err)

	require.Len(t, out.Data, 2)
	require.Equal(t, msg[0], out.Data[0])
	require.Equal(t, msg[1], out.Data[1])
}

func TestPoolBlsToExecutionChangesValidatesKnownChanges(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	_, st, _ := tests.GetCapellaRandom()
	keys := make([]*bls.PrivateKey, 2)
	pubkeys := make([]common.Bytes48, len(keys))
	for i := range keys {
		var err error
		keys[i], err = bls.GenerateKey()
		require.NoError(t, err)
		copy(pubkeys[i][:], bls.CompressPublicKey(keys[i].PublicKey()))
		hashed := crypto.Sha256(pubkeys[i][:])
		credentials := common.Hash{byte(cfg.BLSWithdrawalPrefixByte)}
		copy(credentials[1:], hashed[1:])
		st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(i, credentials)
	}
	domain, err := fork.ComputeDomain(cfg.DomainBLSToExecutionChange[:], utils.Uint32ToBytes4(uint32(cfg.GenesisForkVersion)), st.GenesisValidatorsRoot())
	require.NoError(t, err)
	sign := func(key *bls.PrivateKey, change *cltypes.BLSToExecutionChange) common.Bytes96 {
		root, err := fork.ComputeSigningRoot(change, domain)
		require.NoError(t, err)
		return common.Bytes96(key.Sign(root[:]).Bytes())
	}
	message := &cltypes.BLSToExecutionChange{ValidatorIndex: 0, From: pubkeys[0], To: common.Address{0xab}}
	pooled := &cltypes.SignedBLSToExecutionChange{Message: message, Signature: sign(keys[0], message)}
	pooledSSZ, err := pooled.EncodeSSZ(nil)
	require.NoError(t, err)
	otherAddress := &cltypes.BLSToExecutionChange{ValidatorIndex: 0, From: pubkeys[0], To: common.Address{0xcd}}
	post := func(t *testing.T, handler *ApiHandler, change *cltypes.SignedBLSToExecutionChange) int {
		body, err := json.Marshal([]*cltypes.SignedBLSToExecutionChange{change})
		require.NoError(t, err)
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconPoolBlsToExecutionChanges(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/bls_to_execution_changes", bytes.NewReader(body)))
		return recorder.Code
	}

	for _, tc := range []struct {
		name          string
		submission    *cltypes.SignedBLSToExecutionChange
		wantStatus    int
		wantPublished [][]byte
	}{
		{
			name:          "valid duplicate",
			submission:    pooled,
			wantStatus:    http.StatusOK,
			wantPublished: [][]byte{pooledSSZ},
		},
		{
			name:       "second valid change for a pooled validator",
			submission: &cltypes.SignedBLSToExecutionChange{Message: otherAddress, Signature: sign(keys[0], otherAddress)},
			wantStatus: http.StatusOK,
		},
		{
			name:       "wrong signature for a seen validator",
			submission: &cltypes.SignedBLSToExecutionChange{Message: message, Signature: sign(keys[1], message)},
			wantStatus: http.StatusBadRequest,
		},
		{
			name: "pooled signature on another validator's change",
			submission: &cltypes.SignedBLSToExecutionChange{
				Message:   &cltypes.BLSToExecutionChange{ValidatorIndex: 1, From: pubkeys[1], To: message.To},
				Signature: pooled.Signature,
			},
			wantStatus: http.StatusBadRequest,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			syncedData := synced_data.NewSyncedDataManager(&cfg, true)
			require.NoError(t, syncedData.OnHeadState(st))
			verifier := services.NewBatchSignatureVerifier(t.Context(), nil)
			opPool := pool.NewOperationsPool(&cfg)
			var published [][]byte
			ctrl := gomock.NewController(t)
			clock := eth_clock.NewMockEthereumClock(ctrl)
			clock.EXPECT().GetCurrentEpoch().Return(cfg.CapellaForkEpoch).AnyTimes()
			gossipManager := gossip_mock.NewMockGossip(ctrl)
			gossipManager.EXPECT().Publish(gomock.Any(), clgossip.TopicNameBlsToExecutionChange, gomock.Any()).DoAndReturn(func(_ context.Context, _ string, data []byte) error {
				published = append(published, data)
				return nil
			}).AnyTimes()
			handler := &ApiHandler{
				operationsPool:              opPool,
				blsToExecutionChangeService: services.NewBLSToExecutionChangeService(opPool, beaconevents.NewEventEmitter(), syncedData, &cfg, clock, verifier),
				gossipManager:               gossipManager,
			}
			require.Equal(t, http.StatusOK, post(t, handler, pooled))
			require.Equal(t, [][]byte{pooledSSZ}, published)
			published = nil

			require.Equal(t, tc.wantStatus, post(t, handler, tc.submission))
			require.Equal(t, tc.wantPublished, published)
			require.Equal(t, []*cltypes.SignedBLSToExecutionChange{pooled}, opPool.BLSToExecutionChangesPool.Raw())
		})
	}
}

func TestPoolBlsToExecutionChangesRepublishesAfterPoolEviction(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	_, st, _ := tests.GetCapellaRandom()
	key, err := bls.GenerateKey()
	require.NoError(t, err)
	var pubkey common.Bytes48
	copy(pubkey[:], bls.CompressPublicKey(key.PublicKey()))
	hashed := crypto.Sha256(pubkey[:])
	credentials := common.Hash{byte(cfg.BLSWithdrawalPrefixByte)}
	copy(credentials[1:], hashed[1:])
	st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(0, credentials)
	domain, err := fork.ComputeDomain(cfg.DomainBLSToExecutionChange[:], utils.Uint32ToBytes4(uint32(cfg.GenesisForkVersion)), st.GenesisValidatorsRoot())
	require.NoError(t, err)
	message := &cltypes.BLSToExecutionChange{ValidatorIndex: 0, From: pubkey, To: common.Address{0xab}}
	root, err := fork.ComputeSigningRoot(message, domain)
	require.NoError(t, err)
	change := &cltypes.SignedBLSToExecutionChange{Message: message, Signature: common.Bytes96(key.Sign(root[:]).Bytes())}
	body, err := json.Marshal([]*cltypes.SignedBLSToExecutionChange{change})
	require.NoError(t, err)

	syncedData := synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, syncedData.OnHeadState(st))
	opPool := &pool.OperationsPool{
		BLSToExecutionChangesPool: pool.NewOperationPool[common.Bytes96, *cltypes.SignedBLSToExecutionChange](1, "blsToExecutionChangesPool"),
	}
	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentEpoch().Return(cfg.CapellaForkEpoch).AnyTimes()
	verifier := services.NewBatchSignatureVerifier(t.Context(), nil)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	encoded, err := change.EncodeSSZ(nil)
	require.NoError(t, err)
	gossipManager.EXPECT().Publish(gomock.Any(), clgossip.TopicNameBlsToExecutionChange, encoded).Return(nil).Times(2)
	service := services.NewBLSToExecutionChangeService(*opPool, beaconevents.NewEventEmitter(), syncedData, &cfg, clock, verifier)
	handler := &ApiHandler{
		operationsPool:              *opPool,
		blsToExecutionChangeService: service,
		gossipManager:               gossipManager,
	}
	post := func() int {
		recorder := httptest.NewRecorder()
		handler.PostEthV1BeaconPoolBlsToExecutionChanges(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/bls_to_execution_changes", bytes.NewReader(body)))
		return recorder.Code
	}

	require.Equal(t, http.StatusOK, post())
	require.True(t, opPool.BLSToExecutionChangesPool.Has(change.Signature))
	otherKey := common.Bytes96{99}
	require.True(t, opPool.BLSToExecutionChangesPool.Insert(otherKey, &cltypes.SignedBLSToExecutionChange{Signature: otherKey}))
	require.False(t, opPool.BLSToExecutionChangesPool.Has(change.Signature))

	require.Equal(t, http.StatusOK, post())
	require.True(t, opPool.BLSToExecutionChangesPool.Has(change.Signature))
	thirdKey := common.Bytes96{100}
	require.True(t, opPool.BLSToExecutionChangesPool.Insert(thirdKey, &cltypes.SignedBLSToExecutionChange{Signature: thirdKey}))
	require.False(t, opPool.BLSToExecutionChangesPool.Has(change.Signature))
	gossipMsg := &services.SignedBLSToExecutionChangeForGossip{SignedBLSToExecutionChange: change}
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, gossipMsg), services.ErrIgnore)
}

func TestPoolBlsToExecutionChangesWithBellatrixHead(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	_, st, _ := tests.GetBellatrixRandom()
	key, err := bls.GenerateKey()
	require.NoError(t, err)
	var pubkey common.Bytes48
	copy(pubkey[:], bls.CompressPublicKey(key.PublicKey()))
	hashed := crypto.Sha256(pubkey[:])
	credentials := common.Hash{byte(cfg.BLSWithdrawalPrefixByte)}
	copy(credentials[1:], hashed[1:])
	st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(0, credentials)

	domain, err := fork.ComputeDomain(cfg.DomainBLSToExecutionChange[:], utils.Uint32ToBytes4(uint32(cfg.GenesisForkVersion)), st.GenesisValidatorsRoot())
	require.NoError(t, err)
	message := &cltypes.BLSToExecutionChange{ValidatorIndex: 0, From: pubkey, To: common.Address{0xab}}
	root, err := fork.ComputeSigningRoot(message, domain)
	require.NoError(t, err)
	change := &cltypes.SignedBLSToExecutionChange{Message: message, Signature: common.Bytes96(key.Sign(root[:]).Bytes())}
	encoded, err := change.EncodeSSZ(nil)
	require.NoError(t, err)
	invalid := *change
	invalid.Signature = common.Bytes96{}

	syncedData := synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, syncedData.OnHeadState(st))

	for _, tc := range []struct {
		name       string
		epoch      uint64
		submission *cltypes.SignedBLSToExecutionChange
		wantStatus int
	}{
		{name: "before Capella", epoch: cfg.CapellaForkEpoch - 1, submission: change, wantStatus: http.StatusBadRequest},
		{name: "at Capella", epoch: cfg.CapellaForkEpoch, submission: change, wantStatus: http.StatusOK},
		{name: "invalid signature at Capella", epoch: cfg.CapellaForkEpoch, submission: &invalid, wantStatus: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			clock := eth_clock.NewMockEthereumClock(ctrl)
			clock.EXPECT().GetCurrentEpoch().Return(tc.epoch)
			gossipManager := gossip_mock.NewMockGossip(ctrl)
			var wantChanges []*cltypes.SignedBLSToExecutionChange
			if tc.wantStatus == http.StatusOK {
				gossipManager.EXPECT().Publish(gomock.Any(), clgossip.TopicNameBlsToExecutionChange, encoded).Return(nil)
				wantChanges = []*cltypes.SignedBLSToExecutionChange{change}
			}
			opPool := pool.NewOperationsPool(&cfg)
			verifier := services.NewBatchSignatureVerifier(t.Context(), nil)
			handler := &ApiHandler{
				operationsPool:              opPool,
				blsToExecutionChangeService: services.NewBLSToExecutionChangeService(opPool, beaconevents.NewEventEmitter(), syncedData, &cfg, clock, verifier),
				gossipManager:               gossipManager,
			}

			body, err := json.Marshal([]*cltypes.SignedBLSToExecutionChange{tc.submission})
			require.NoError(t, err)
			recorder := httptest.NewRecorder()
			handler.PostEthV1BeaconPoolBlsToExecutionChanges(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/bls_to_execution_changes", bytes.NewReader(body)))
			require.Equal(t, tc.wantStatus, recorder.Code)
			require.ElementsMatch(t, wantChanges, opPool.BLSToExecutionChangesPool.Raw())
		})
	}
}

func TestPoolBlsToExecutionChangesStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	change := &cltypes.SignedBLSToExecutionChange{Message: &cltypes.BLSToExecutionChange{}}
	body, err := json.Marshal([]*cltypes.SignedBLSToExecutionChange{change, change})
	require.NoError(t, err)

	service := services_mock.NewMockBLSToExecutionChangeService(gomock.NewController(t))
	service.EXPECT().ProcessMessage(ctx, nil, &services.SignedBLSToExecutionChangeForGossip{
		SignedBLSToExecutionChange: change,
		ImmediateVerification:      true,
	}).DoAndReturn(func(context.Context, *uint64, *services.SignedBLSToExecutionChangeForGossip) error {
		cancel()
		return services.ErrInvalidBlsSignature
	}).Times(1)
	handler := &ApiHandler{blsToExecutionChangeService: service}
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/eth/v1/beacon/pool/bls_to_execution_changes", bytes.NewReader(body))
	handler.PostEthV1BeaconPoolBlsToExecutionChanges(httptest.NewRecorder(), request)
}

func TestPoolAggregatesAndProofs(t *testing.T) {
	msg := []*cltypes.SignedAggregateAndProof{
		{
			Message: &cltypes.AggregateAndProof{
				Aggregate: &solid.Attestation{
					AggregationBits: solid.BitlistFromBytes([]byte{1, 2}, 2048),
					Data:            &solid.AttestationData{},
					Signature:       common.Bytes96{3, 45, 6},
				},
			},
			Signature: common.Bytes96{2},
		},
		{
			Message: &cltypes.AggregateAndProof{
				// Aggregate: solid.NewAttestionFromParameters([]byte{1, 2, 5, 6}, solid.NewAttestationData(), common.Bytes96{3, 0, 6}),
				Aggregate: &solid.Attestation{
					AggregationBits: solid.BitlistFromBytes([]byte{1, 2, 5, 6}, 2048),
					Data:            &solid.AttestationData{},
					Signature:       common.Bytes96{3, 0, 6},
				},
			},
			Signature: common.Bytes96{2, 3, 5},
		},
	}
	// find server
	_, _, _, _, _, handler, _, syncedDataMgr, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	mockBeaconState := &state.CachingBeaconState{BeaconState: raw.New(&clparams.BeaconChainConfig{})}
	mockBeaconState.SetVersion(clparams.DenebVersion)
	syncedDataMgr.(*sync_mock_services.MockSyncedData).EXPECT().ViewHeadState(gomock.Any()).DoAndReturn(func(vhsf synced_data.ViewHeadStateFn) error {
		return vhsf(mockBeaconState)
	}).AnyTimes()

	server := httptest.NewServer(handler.mux)
	defer server.Close()
	// json
	req, err := json.Marshal(msg)
	require.NoError(t, err)
	// post attester slashing
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/validator/aggregate_and_proofs", bytes.NewBuffer(req))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, 200, resp.StatusCode)
	// get attestations
	getReq, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/pool/attestations", nil)
	require.NoError(t, err)
	resp, err = server.Client().Do(getReq)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, 200, resp.StatusCode)
	out := struct {
		Data []*solid.Attestation `json:"data"`
	}{
		Data: []*solid.Attestation{},
	}

	err = json.NewDecoder(resp.Body).Decode(&out)
	require.NoError(t, err)

	require.Len(t, out.Data, 2)
	require.Equal(t, msg[0].Message.Aggregate, out.Data[0])
	require.Equal(t, msg[1].Message.Aggregate, out.Data[1])
}

func TestPoolV1AttestationsPublishesOnMessageEpochForkDigest(t *testing.T) {
	ctrl := gomock.NewController(t)
	service := services_mock.NewMockAttestationService(ctrl)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	syncedData := sync_mock_services.NewMockSyncedData(ctrl)
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 2

	messageEpoch := cfg.ElectraForkEpoch - 1
	messageSlot := cfg.ElectraForkEpoch*cfg.SlotsPerEpoch - 1
	messageClock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	messageDigest, err := messageClock.ComputeForkDigest(messageEpoch)
	require.NoError(t, err)
	clock.EXPECT().ComputeForkDigest(messageEpoch).Return(messageDigest, nil).Times(1)
	syncedData.EXPECT().Syncing().Return(false).Times(1)

	requestBody, err := json.Marshal([]*solid.Attestation{{
		AggregationBits: solid.BitlistFromBytes([]byte{1}, int(cfg.MaxValidatorsPerCommittee)),
		Data: &solid.AttestationData{
			Slot:   messageSlot,
			Target: solid.Checkpoint{Epoch: messageEpoch},
		},
	}})
	require.NoError(t, err)

	service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *uint64, msg *services.AttestationForGossip) error {
			require.NotNil(t, msg.TopicForkDigest)
			require.Equal(t, messageDigest, *msg.TopicForkDigest)
			msg.SubnetID = 7
			return nil
		},
	).Times(1)
	gossipManager.EXPECT().PublishToForkDigest(
		gomock.Any(),
		messageDigest,
		clgossip.TopicNameBeaconAttestation(7),
		gomock.Any(),
	).Return(nil).Times(1)
	handler := &ApiHandler{
		logger:             log.Root(),
		netConfig:          &clparams.NetworkConfig{AttestationSubnetCount: 64},
		ethClock:           clock,
		beaconChainCfg:     &cfg,
		syncedData:         syncedData,
		attestationService: service,
		gossipManager:      gossipManager,
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/attestations", bytes.NewReader(requestBody))

	handler.PostEthV1BeaconPoolAttestations(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code)
}

func TestPoolV2AttestationsPublishesOnMessageEpochForkDigest(t *testing.T) {
	ctrl := gomock.NewController(t)
	service := services_mock.NewMockAttestationService(ctrl)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	syncedData := sync_mock_services.NewMockSyncedData(ctrl)
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 2

	messageEpoch := cfg.GloasForkEpoch - 1
	messageSlot := cfg.GloasForkEpoch*cfg.SlotsPerEpoch - 1
	messageClock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	messageDigest, err := messageClock.ComputeForkDigest(messageEpoch)
	require.NoError(t, err)
	clock.EXPECT().ComputeForkDigest(messageEpoch).Return(messageDigest, nil).Times(1)
	syncedData.EXPECT().Syncing().Return(false).Times(1)

	requestBody, err := json.Marshal([]*solid.SingleAttestation{{
		Data: &solid.AttestationData{
			Slot:   messageSlot,
			Target: solid.Checkpoint{Epoch: messageEpoch},
		},
	}})
	require.NoError(t, err)

	service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *uint64, msg *services.AttestationForGossip) error {
			require.NotNil(t, msg.TopicForkDigest)
			require.Equal(t, messageDigest, *msg.TopicForkDigest)
			msg.SubnetID = 7
			return nil
		},
	).Times(1)
	publishErr := errors.New("publish failed")
	gossipManager.EXPECT().PublishToForkDigest(
		gomock.Any(),
		messageDigest,
		clgossip.TopicNameBeaconAttestation(7),
		gomock.Any(),
	).Return(publishErr).Times(1)
	handler := &ApiHandler{
		logger:             log.Root(),
		netConfig:          &clparams.NetworkConfig{AttestationSubnetCount: 64},
		ethClock:           clock,
		beaconChainCfg:     &cfg,
		syncedData:         syncedData,
		attestationService: service,
		gossipManager:      gossipManager,
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/pool/attestations", bytes.NewReader(requestBody))
	request.Header.Set("Eth-Consensus-Version", clparams.FuluVersion.String())

	handler.PostEthV2BeaconPoolAttestations(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
	var response poolingError
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
	require.Equal(t, []poolingFailure{{Index: 0, Message: publishErr.Error()}}, response.Failures)
}

func TestPoolAggregatesAndProofsDoesNotPublishIgnoredAggregate(t *testing.T) {
	ctrl := gomock.NewController(t)
	service := services_mock.NewMockAggregateAndProofService(ctrl)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	topicDigest, err := clock.ComputeForkDigest(0)
	require.NoError(t, err)

	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
	require.NoError(t, committeeBits.SetBitAt(0, true))
	requestBody, err := json.Marshal([]*cltypes.SignedAggregateAndProof{{
		Message: &cltypes.AggregateAndProof{
			Aggregate: &solid.Attestation{
				AggregationBits: solid.BitlistFromBytes([]byte{1}, int(cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlot)),
				Data:            &solid.AttestationData{},
				CommitteeBits:   committeeBits,
			},
		},
	}})
	require.NoError(t, err)

	service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).DoAndReturn(
		func(ctx context.Context, subnetID *uint64, msg *services.SignedAggregateAndProofForGossip) error {
			require.NotNil(t, msg.TopicForkDigest)
			require.Equal(t, topicDigest, *msg.TopicForkDigest)
			return services.ErrIgnore
		},
	).Times(1)
	handler := &ApiHandler{
		logger:                    log.Root(),
		ethClock:                  clock,
		beaconChainCfg:            &cfg,
		aggregateAndProofsService: service,
		gossipManager:             gossipManager,
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/aggregate_and_proofs", bytes.NewReader(requestBody))

	handler.PostEthV1ValidatorAggregatesAndProof(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
	var response poolingError
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
	require.Equal(t, []poolingFailure{{Index: 0, Message: services.ErrIgnore.Error()}}, response.Failures)
}

func TestPoolAggregatesAndProofsDoesNotPublishKnownAggregate(t *testing.T) {
	for _, known := range []error{services.ErrAggregatorAlreadyKnown, services.ErrAggregateAlreadyCovered} {
		t.Run(known.Error(), func(t *testing.T) {
			testPoolAggregatesAndProofsDoesNotPublishKnownAggregate(t, known)
		})
	}
}

func testPoolAggregatesAndProofsDoesNotPublishKnownAggregate(t *testing.T, known error) {
	ctrl := gomock.NewController(t)
	service := services_mock.NewMockAggregateAndProofService(ctrl)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
	require.NoError(t, committeeBits.SetBitAt(0, true))
	requestBody, err := json.Marshal([]*cltypes.SignedAggregateAndProof{{
		Message: &cltypes.AggregateAndProof{
			Aggregate: &solid.Attestation{
				AggregationBits: solid.BitlistFromBytes([]byte{1}, int(cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlot)),
				Data:            &solid.AttestationData{},
				CommitteeBits:   committeeBits,
			},
		},
	}})
	require.NoError(t, err)

	service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).Return(
		fmt.Errorf("%w: %w", services.ErrIgnore, known),
	)
	handler := &ApiHandler{
		logger:                    log.Root(),
		ethClock:                  clock,
		beaconChainCfg:            &cfg,
		aggregateAndProofsService: service,
		gossipManager:             gossipManager,
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/aggregate_and_proofs", bytes.NewReader(requestBody))

	handler.PostEthV1ValidatorAggregatesAndProof(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code)
}

func TestPoolAggregatesAndProofsPublishesOnMessageEpochForkDigest(t *testing.T) {
	ctrl := gomock.NewController(t)
	service := services_mock.NewMockAggregateAndProofService(ctrl)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 2

	messageEpoch := cfg.GloasForkEpoch - 1
	messageSlot := cfg.GloasForkEpoch*cfg.SlotsPerEpoch - 1
	messageClock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	messageDigest, err := messageClock.ComputeForkDigest(messageEpoch)
	require.NoError(t, err)
	clock.EXPECT().ComputeForkDigest(messageEpoch).Return(messageDigest, nil).Times(1)
	clock.EXPECT().GetCurrentEpoch().Return(cfg.GloasForkEpoch).AnyTimes()

	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
	require.NoError(t, committeeBits.SetBitAt(0, true))
	requestBody, err := json.Marshal([]*cltypes.SignedAggregateAndProof{{
		Message: &cltypes.AggregateAndProof{
			Aggregate: &solid.Attestation{
				AggregationBits: solid.BitlistFromBytes([]byte{1}, int(cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlot)),
				Data: &solid.AttestationData{
					Slot:   messageSlot,
					Target: solid.Checkpoint{Epoch: messageEpoch},
				},
				CommitteeBits: committeeBits,
			},
		},
	}})
	require.NoError(t, err)

	service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).DoAndReturn(
		func(ctx context.Context, subnetID *uint64, msg *services.SignedAggregateAndProofForGossip) error {
			require.NotNil(t, msg.TopicForkDigest)
			require.Equal(t, messageDigest, *msg.TopicForkDigest)
			return nil
		},
	).Times(1)
	gossipManager.EXPECT().PublishToForkDigest(
		gomock.Any(),
		messageDigest,
		clgossip.TopicNameBeaconAggregateAndProof,
		gomock.Any(),
	).Return(nil).Times(1)
	handler := &ApiHandler{
		logger:                    log.Root(),
		ethClock:                  clock,
		beaconChainCfg:            &cfg,
		aggregateAndProofsService: service,
		gossipManager:             gossipManager,
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/aggregate_and_proofs", bytes.NewReader(requestBody))

	handler.PostEthV1ValidatorAggregatesAndProof(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code)
}

func TestPoolAggregatesAndProofsRetriesAfterPublishFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	service := services_mock.NewMockAggregateAndProofService(ctrl)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	topicDigest, err := clock.ComputeForkDigest(0)
	require.NoError(t, err)

	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
	require.NoError(t, committeeBits.SetBitAt(0, true))
	requestBody, err := json.Marshal([]*cltypes.SignedAggregateAndProof{{
		Message: &cltypes.AggregateAndProof{
			Aggregate: &solid.Attestation{
				AggregationBits: solid.BitlistFromBytes([]byte{1}, int(cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlot)),
				Data:            &solid.AttestationData{},
				CommitteeBits:   committeeBits,
			},
		},
	}})
	require.NoError(t, err)

	publishErr := errors.New("publish failed")
	gomock.InOrder(
		service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).Return(nil),
		gossipManager.EXPECT().PublishToForkDigest(
			gomock.Any(),
			topicDigest,
			clgossip.TopicNameBeaconAggregateAndProof,
			gomock.Any(),
		).Return(publishErr),
		service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).Return(
			fmt.Errorf("%w: %w", services.ErrIgnore, services.ErrAggregatorAlreadySeen),
		),
		gossipManager.EXPECT().PublishToForkDigest(
			gomock.Any(),
			topicDigest,
			clgossip.TopicNameBeaconAggregateAndProof,
			gomock.Any(),
		).Return(nil),
	)
	handler := &ApiHandler{
		logger:                    log.Root(),
		ethClock:                  clock,
		beaconChainCfg:            &cfg,
		aggregateAndProofsService: service,
		gossipManager:             gossipManager,
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/aggregate_and_proofs", bytes.NewReader(requestBody))

	handler.PostEthV1ValidatorAggregatesAndProof(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
	var response poolingError
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
	require.Equal(t, []poolingFailure{{Index: 0, Message: publishErr.Error()}}, response.Failures)

	recorder = httptest.NewRecorder()
	request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/aggregate_and_proofs", bytes.NewReader(requestBody))

	handler.PostEthV1ValidatorAggregatesAndProof(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code)
}

func TestPoolAggregatesAndProofsReportsRequestIndex(t *testing.T) {
	msg := []*cltypes.SignedAggregateAndProof{
		{
			Message: &cltypes.AggregateAndProof{
				Aggregate: &solid.Attestation{
					AggregationBits: solid.BitlistFromBytes([]byte{1, 2}, 2048),
					Data:            &solid.AttestationData{},
					Signature:       common.Bytes96{3, 45, 6},
				},
			},
			Signature: common.Bytes96{2},
		},
		{},
	}
	_, _, _, _, _, handler, _, syncedDataMgr, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	mockBeaconState := &state.CachingBeaconState{BeaconState: raw.New(&clparams.BeaconChainConfig{})}
	mockBeaconState.SetVersion(clparams.DenebVersion)
	syncedDataMgr.(*sync_mock_services.MockSyncedData).EXPECT().ViewHeadState(gomock.Any()).DoAndReturn(func(vhsf synced_data.ViewHeadStateFn) error {
		return vhsf(mockBeaconState)
	}).AnyTimes()
	server := httptest.NewServer(handler.mux)
	defer server.Close()
	requestBody, err := json.Marshal(msg)
	require.NoError(t, err)

	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/validator/aggregate_and_proofs", bytes.NewBuffer(requestBody))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, 400, resp.StatusCode)
	var response poolingError
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&response))
	require.Equal(t, []poolingFailure{{Index: 1, Message: "invalid aggregate and proof"}}, response.Failures)
}

func TestPoolSyncCommittees(t *testing.T) {
	msgs := []*cltypes.SyncCommitteeMessage{
		{
			Slot:            1,
			BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
			ValidatorIndex:  3,
		},
	}
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	require.NoError(t, sd.OnHeadState(s))
	server := httptest.NewServer(handler.mux)
	defer server.Close()
	// json
	req, err := json.Marshal(msgs)
	require.NoError(t, err)
	// post attester slashing
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/sync_committees", bytes.NewBuffer(req))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, 200, resp.StatusCode)

	getReq, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/validator/sync_committee_contribution?slot=1&subcommittee_index=0&beacon_block_root=0x0102030405060708000000000000000000000000000000000000000000000000", nil)
	require.NoError(t, err)
	resp, err = server.Client().Do(getReq)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, 200, resp.StatusCode)
	out := struct {
		Data *cltypes.Contribution `json:"data"`
	}{}

	err = json.NewDecoder(resp.Body).Decode(&out)
	require.NoError(t, err)

	require.Equal(t, &cltypes.Contribution{
		Slot:              1,
		BeaconBlockRoot:   common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
		SubcommitteeIndex: 0,
		AggregationBits:   make([]byte, cltypes.DefaultSyncCommitteeAggregationBitsSize),
	}, out.Data)
}

// TestPoolSyncCommitteesPublishesInBackground proves the handler queues the
// gossip publish rather than awaiting it inline: it must call
// PublishBackground, never the blocking Publish, and must not depend on the
// publish completing before writing the HTTP response.
func TestPoolSyncCommitteesPublishesInBackground(t *testing.T) {
	msgs := []*cltypes.SyncCommitteeMessage{
		{
			Slot:            1,
			BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
			ValidatorIndex:  3,
		},
	}
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))

	ctrl := gomock.NewController(t)
	mockGossip := gossip_mock.NewMockGossip(ctrl)
	published := make(chan struct{}, 1)
	mockGossip.EXPECT().PublishBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(name string, data []byte, expiry time.Time, logCtx ...any) error {
			select {
			case published <- struct{}{}:
			default:
			}
			return nil
		},
	).MinTimes(1)
	handler.gossipManager = mockGossip

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	body, err := json.Marshal(msgs)
	require.NoError(t, err)
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/sync_committees", bytes.NewBuffer(body))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")

	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)

	select {
	case <-published:
	case <-time.After(2 * time.Second):
		t.Fatal("expected PostEthV1BeaconPoolSyncCommittees to call PublishBackground")
	}
}

// A validator outside the sync committee has no subnet, so its message is neither validated nor published, and the
// Beacon API requires a 400 with the failing index.
func TestPoolSyncCommitteesRejectsValidatorOutsideCommittee(t *testing.T) {
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	// Every fixture validator sits in the committee, so fill both committees with validator 0 alone.
	member, err := s.ValidatorPublicKey(0)
	require.NoError(t, err)
	committee := s.CurrentSyncCommittee().Copy()
	keys := committee.GetCommittee()
	for i := range keys {
		keys[i] = member
	}
	committee.SetCommittee(keys)
	require.NoError(t, s.SetCurrentSyncCommittee(committee))
	require.NoError(t, s.SetNextSyncCommittee(committee.Copy()))
	require.NoError(t, sd.OnHeadState(s))
	const outsider = 1

	ctrl := gomock.NewController(t)
	mockGossip := gossip_mock.NewMockGossip(ctrl)
	// Validator 0 fills every committee position, so each of its messages goes to every subnet.
	mockGossip.EXPECT().PublishBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).Times(2 * int(handler.beaconChainCfg.SyncCommitteeSubnetCount))
	handler.gossipManager = mockGossip

	msgs := []*cltypes.SyncCommitteeMessage{
		{Slot: s.Slot(), BeaconBlockRoot: common.Hash{1}, ValidatorIndex: 0},
		{Slot: s.Slot(), BeaconBlockRoot: common.Hash{1}, ValidatorIndex: outsider},
		{Slot: s.Slot(), BeaconBlockRoot: common.Hash{1}, ValidatorIndex: 0},
	}
	body, err := json.Marshal(msgs)
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/sync_committees", bytes.NewReader(body))
	handler.mux.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	var response poolingError
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	require.Len(t, response.Failures, 1)
	require.Equal(t, 1, response.Failures[0].Index)
	require.Contains(t, response.Failures[0].Message, "not in the sync committee")
}

// A head state from before Altair has zero-filled sync committees, so the failure must name the head, not the validator.
func TestPoolSyncCommitteesReportsPreAltairHead(t *testing.T) {
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))
	ctrl := gomock.NewController(t)
	mockGossip := gossip_mock.NewMockGossip(ctrl)
	mockGossip.EXPECT().PublishBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	handler.gossipManager = mockGossip

	body, err := json.Marshal([]*cltypes.SyncCommitteeMessage{{Slot: s.Slot(), BeaconBlockRoot: common.Hash{1}, ValidatorIndex: 0}})
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/sync_committees", bytes.NewReader(body))
	handler.mux.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	var response poolingError
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	require.Len(t, response.Failures, 1)
	require.Contains(t, response.Failures[0].Message, "before Altair")
}

func TestPoolSyncCommitteesIsUnavailableWhileSyncing(t *testing.T) {
	msgs := []*cltypes.SyncCommitteeMessage{
		{
			Slot:            1,
			BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
			ValidatorIndex:  3,
		},
	}
	_, _, _, _, _, handler, _, syncedDataMgr, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	syncedDataMgr.(*sync_mock_services.MockSyncedData).EXPECT().ViewHeadState(gomock.Any()).Return(synced_data.ErrNotSynced)

	body, err := json.Marshal(msgs)
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/pool/sync_committees", bytes.NewReader(body))
	handler.mux.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusServiceUnavailable, recorder.Code)
}

// TestPoolSyncCommitteesReturns500OnAdmissionFailure proves a known
// admission failure (queue full, in this case) is surfaced as a 500 for an
// otherwise-valid batch, rather than hidden behind a 200 the way a
// fire-and-forget PublishBackground would.
func TestPoolSyncCommitteesReturns500OnAdmissionFailure(t *testing.T) {
	msgs := []*cltypes.SyncCommitteeMessage{
		{
			Slot:            1,
			BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
			ValidatorIndex:  3,
		},
	}
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))

	ctrl := gomock.NewController(t)
	mockGossip := gossip_mock.NewMockGossip(ctrl)
	mockGossip.EXPECT().PublishBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(gossip.ErrPublishQueueFull).AnyTimes()
	handler.gossipManager = mockGossip

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	body, err := json.Marshal(msgs)
	require.NoError(t, err)
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/sync_committees", bytes.NewBuffer(body))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")

	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode,
		"a known admission failure must not be hidden behind a 200")
}

// TestPoolSyncCommitteesLogsAdmissionFailuresOncePerRequest proves a batch
// with several admission failures produces one aggregate Warn log with a
// count, not one Warn per failed message - which under queue congestion
// (up to a full sync-committee burst) could otherwise be hundreds of lines
// for a single request.
func TestPoolSyncCommitteesLogsAdmissionFailuresOncePerRequest(t *testing.T) {
	msgs := []*cltypes.SyncCommitteeMessage{
		{Slot: 1, BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8}, ValidatorIndex: 3},
		{Slot: 1, BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8}, ValidatorIndex: 3},
	}
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))

	ctrl := gomock.NewController(t)
	mockGossip := gossip_mock.NewMockGossip(ctrl)
	var publishAttempts atomic.Int32
	mockGossip.EXPECT().PublishBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(name string, data []byte, expiry time.Time, logCtx ...any) error {
			publishAttempts.Add(1)
			return gossip.ErrPublishQueueFull
		},
	).AnyTimes()
	handler.gossipManager = mockGossip

	records := make(chan *log.Record, 64)
	prevHandler := log.Root().GetHandler()
	log.Root().SetHandler(log.ChannelHandler(records))
	defer log.Root().SetHandler(prevHandler)

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	body, err := json.Marshal(msgs)
	require.NoError(t, err)
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/sync_committees", bytes.NewBuffer(body))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")

	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode)

	var summaries []*log.Record
	for {
		select {
		case r := <-records:
			if r.Msg == "[Beacon REST] sync-committee publish admission failed" {
				summaries = append(summaries, r)
			}
			continue
		default:
		}
		break
	}
	require.Len(t, summaries, 1, "must log the admission-failure summary exactly once per request, not once per message")
	require.Contains(t, summaries[0].Ctx, "count")
	require.Contains(t, summaries[0].Ctx, int(publishAttempts.Load()))
}

// TestPoolSyncCommitteesDoesNotSurface500ForExpiredAdmission proves an
// already-expired message is not treated as a server-side admission
// failure the way queue-full/shutdown/fork-digest failures are: a message
// whose useful window has already closed is expected, ordinary behavior,
// not a fault worth a 500 - covering the residual case where a message
// passed ProcessMessage (so it wasn't ErrIgnore'd) but its own deadline
// passed by the time PublishBackground was reached.
func TestPoolSyncCommitteesDoesNotSurface500ForExpiredAdmission(t *testing.T) {
	msgs := []*cltypes.SyncCommitteeMessage{
		{
			Slot:            1,
			BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
			ValidatorIndex:  3,
		},
	}
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))

	ctrl := gomock.NewController(t)
	mockGossip := gossip_mock.NewMockGossip(ctrl)
	mockGossip.EXPECT().PublishBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(gossip.ErrPublishJobExpired).AnyTimes()
	handler.gossipManager = mockGossip

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	body, err := json.Marshal(msgs)
	require.NoError(t, err)
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/sync_committees", bytes.NewBuffer(body))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")

	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode,
		"an already-expired message must not be surfaced as a 500 - it's ordinary, not a fault")
}

// TestPoolSyncCommitteesSkipsPublishForIgnoredMessage proves an
// ErrIgnore'd message never reaches PublishBackground at all - not merely
// that its eventual admission outcome is excluded from the 500 path. This
// matters because PublishBackground can fail for reasons unrelated to the
// message's own staleness (queue full, shutdown, fork-digest resolution);
// those must not surface as a 500 either when ProcessMessage already said
// there is nothing to do for this message.
func TestPoolSyncCommitteesSkipsPublishForIgnoredMessage(t *testing.T) {
	msgs := []*cltypes.SyncCommitteeMessage{
		{
			Slot:            1,
			BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
			ValidatorIndex:  3,
		},
	}
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))

	ctrl := gomock.NewController(t)
	mockSyncCommittee := services_mock.NewMockSyncCommitteeMessagesService(ctrl)
	mockSyncCommittee.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(services.ErrIgnore).AnyTimes()
	handler.syncCommitteeMessagesService = mockSyncCommittee

	mockGossip := gossip_mock.NewMockGossip(ctrl)
	mockGossip.EXPECT().PublishBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	handler.gossipManager = mockGossip

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	body, err := json.Marshal(msgs)
	require.NoError(t, err)
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/sync_committees", bytes.NewBuffer(body))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")

	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)
}

// TestPoolSyncCommitteesSkipsPublishForRealServiceIgnoredSlot proves the
// ErrIgnore-skip against the real syncCommitteeMessagesService, not just a
// mock told to return the sentinel: a message for slot 1 is catastrophically
// stale relative to the real ethClock's wall-clock-derived current slot, so
// IsSlotCurrentSlotWithMaximumClockDisparity genuinely rejects it and
// ProcessMessage genuinely returns ErrIgnore, independent of the handler's
// own control flow.
func TestPoolSyncCommitteesSkipsPublishForRealServiceIgnoredSlot(t *testing.T) {
	msgs := []*cltypes.SyncCommitteeMessage{
		{
			Slot:            1,
			BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
			ValidatorIndex:  3,
		},
	}
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))

	realSyncedData, ok := sd.(*synced_data.SyncedDataManager)
	require.True(t, ok, "test requires the real SyncedDataManager, not a mock, to exercise the real service")
	handler.syncCommitteeMessagesService = services.NewSyncCommitteeMessagesService(
		handler.beaconChainCfg, handler.ethClock, realSyncedData, nil, nil, false)

	ctrl := gomock.NewController(t)
	mockGossip := gossip_mock.NewMockGossip(ctrl)
	mockGossip.EXPECT().PublishBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	handler.gossipManager = mockGossip

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	body, err := json.Marshal(msgs)
	require.NoError(t, err)
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/sync_committees", bytes.NewBuffer(body))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")

	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)
}

// TestPoolSyncCommitteesValidationFailurePrecedesAdmissionFailure proves the
// response precedence when a batch has both a validation failure (an
// out-of-range validator index, which pool.go already reports as an
// indexed 400 via the existing ComputeSubnetsForSyncCommittee error path)
// and, independently, an admission failure for the other, valid message:
// the 400 takes precedence, since it carries more actionable detail, but
// does not silently discard the admission failure - PublishBackground's own
// logging/counting for it still happens regardless of which response is
// written.
func TestPoolSyncCommitteesValidationFailurePrecedesAdmissionFailure(t *testing.T) {
	msgs := []*cltypes.SyncCommitteeMessage{
		{
			Slot:            1,
			BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
			ValidatorIndex:  3,
		},
		{
			Slot:            1,
			BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
			ValidatorIndex:  999_999_999, // out of range: fails ComputeSubnetsForSyncCommittee
		},
	}
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))

	ctrl := gomock.NewController(t)
	mockGossip := gossip_mock.NewMockGossip(ctrl)
	mockGossip.EXPECT().PublishBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(gossip.ErrPublishQueueFull).AnyTimes()
	handler.gossipManager = mockGossip

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	body, err := json.Marshal(msgs)
	require.NoError(t, err)
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/sync_committees", bytes.NewBuffer(body))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")

	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode,
		"a validation failure must take precedence over an admission failure in the response")
}

// TestSyncCommitteeMessageExpiry pins the formula directly: slot end (the
// start of the next slot) plus the network config's maximum gossip clock
// disparity. Every existing handler test that exercises PublishBackground
// matches the expiry argument with gomock.Any(), so an off-by-one on
// slot+1 or a wrong disparity conversion would not be caught anywhere else.
func TestSyncCommitteeMessageExpiry(t *testing.T) {
	bcfg := clparams.MainnetBeaconConfig
	bcfg.InitializeForkSchedule()
	genesis, err := initial_state.GetGenesisState(t.Context(), chainspec.MainnetChainID)
	require.NoError(t, err)
	ethClock := eth_clock.NewEthereumClock(genesis.GenesisTime(), genesis.GenesisValidatorsRoot(), &bcfg)
	netCfg := &clparams.NetworkConfig{MaximumGossipClockDisparity: clparams.ConfigDurationMSec(500 * time.Millisecond)}

	const slot = 12345
	got := syncCommitteeMessageExpiry(ethClock, netCfg, slot)
	want := ethClock.GetSlotTime(slot + 1).Add(500 * time.Millisecond)
	require.Equal(t, want, got)
	require.NotEqual(t, ethClock.GetSlotTime(slot).Add(500*time.Millisecond), got,
		"sanity: must be keyed off slot+1 (slot end), not slot (slot start)")
}

// TestSyncCommitteeMessageExpiryDoesNotWrapAtMaxSlot proves an
// out-of-range slot is treated as already expired outright, rather than
// handed to GetSlotTime where slot+1 (or GetSlotTime's own internal
// multiplication) can silently overflow uint64 and alias to an arbitrary
// timestamp - including one that is not obviously in the past, which a
// weaker "not equal to genesis" assertion would not rule out.
func TestSyncCommitteeMessageExpiryDoesNotWrapAtMaxSlot(t *testing.T) {
	bcfg := clparams.MainnetBeaconConfig
	bcfg.InitializeForkSchedule()
	genesis, err := initial_state.GetGenesisState(t.Context(), chainspec.MainnetChainID)
	require.NoError(t, err)
	ethClock := eth_clock.NewEthereumClock(genesis.GenesisTime(), genesis.GenesisValidatorsRoot(), &bcfg)
	netCfg := &clparams.NetworkConfig{MaximumGossipClockDisparity: clparams.ConfigDurationMSec(500 * time.Millisecond)}

	got := syncCommitteeMessageExpiry(ethClock, netCfg, math.MaxUint64)
	require.True(t, got.Before(time.Now()), "an out-of-range slot must produce an expiry that is actually in the past")
}

// TestSyncCommitteeMessageExpiryDoesNotAliasToFutureForHugeSlot proves the
// out-of-range guard catches slots the naive slot+1-then-GetSlotTime
// arithmetic would otherwise alias to a plausible, not-obviously-bogus
// future timestamp (2030-01-01 here) rather than something clearly
// invalid - the failure mode a bound targeting only slot == MaxUint64
// would miss.
func TestSyncCommitteeMessageExpiryDoesNotAliasToFutureForHugeSlot(t *testing.T) {
	bcfg := clparams.MainnetBeaconConfig
	bcfg.InitializeForkSchedule()
	genesis, err := initial_state.GetGenesisState(t.Context(), chainspec.MainnetChainID)
	require.NoError(t, err)
	ethClock := eth_clock.NewEthereumClock(genesis.GenesisTime(), genesis.GenesisValidatorsRoot(), &bcfg)
	netCfg := &clparams.NetworkConfig{MaximumGossipClockDisparity: clparams.ConfigDurationMSec(500 * time.Millisecond)}

	const aliasingSlot = 3074457345642144600
	naiveAliased := ethClock.GetSlotTime(aliasingSlot + 1)
	require.True(t, naiveAliased.After(time.Now()),
		"sanity: this slot must actually demonstrate the aliasing failure mode, not merely be large")

	got := syncCommitteeMessageExpiry(ethClock, netCfg, aliasingSlot)
	require.True(t, got.Before(time.Now()),
		"the bound must catch this slot even though the naive formula aliases to a plausible future date")
}

// TestPoolSyncCommitteesUsesCalculatedExpiry proves the handler actually
// wires syncCommitteeMessageExpiry's result into PublishBackground for the
// message's own slot, not just that it calls PublishBackground at all.
func TestPoolSyncCommitteesUsesCalculatedExpiry(t *testing.T) {
	const msgSlot = 1
	msgs := []*cltypes.SyncCommitteeMessage{
		{
			Slot:            msgSlot,
			BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
			ValidatorIndex:  3,
		},
	}
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))

	wantExpiry := syncCommitteeMessageExpiry(handler.ethClock, handler.netConfig, msgSlot)

	ctrl := gomock.NewController(t)
	mockGossip := gossip_mock.NewMockGossip(ctrl)
	gotExpiry := make(chan time.Time, 1)
	mockGossip.EXPECT().PublishBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(name string, data []byte, expiry time.Time, logCtx ...any) error {
			select {
			case gotExpiry <- expiry:
			default:
			}
			return nil
		},
	).MinTimes(1)
	handler.gossipManager = mockGossip

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	body, err := json.Marshal(msgs)
	require.NoError(t, err)
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/sync_committees", bytes.NewBuffer(body))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)

	select {
	case got := <-gotExpiry:
		require.Equal(t, wantExpiry, got)
	case <-time.After(2 * time.Second):
		t.Fatal("PublishBackground was never called")
	}
}

// TestPoolSyncCommitteesMarksMessagePublishedOnSuccessfulAdmission proves
// the handler reports a successful PublishBackground admission back to the
// sync-committee service, with the message's own content, so a later
// duplicate submission can be recognized as already published.
func TestPoolSyncCommitteesMarksMessagePublishedOnSuccessfulAdmission(t *testing.T) {
	msg := &cltypes.SyncCommitteeMessage{
		Slot:            1,
		BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
		ValidatorIndex:  3,
		Signature:       common.Bytes96{9},
	}
	msgs := []*cltypes.SyncCommitteeMessage{msg}
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))

	ctrl := gomock.NewController(t)
	mockSyncCommittee := services_mock.NewMockSyncCommitteeMessagesService(ctrl)
	mockSyncCommittee.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	markPublishedCalled := make(chan struct{}, 1)
	mockSyncCommittee.EXPECT().MarkPublished(gomock.Any(), msg.Slot, msg.ValidatorIndex, msg.BeaconBlockRoot, msg.Signature).DoAndReturn(
		func(subnet, slot, validatorIndex uint64, root common.Hash, signature common.Bytes96) {
			select {
			case markPublishedCalled <- struct{}{}:
			default:
			}
		},
	).AnyTimes()
	handler.syncCommitteeMessagesService = mockSyncCommittee

	mockGossip := gossip_mock.NewMockGossip(ctrl)
	mockGossip.EXPECT().PublishBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	handler.gossipManager = mockGossip

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	body, err := json.Marshal(msgs)
	require.NoError(t, err)
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/sync_committees", bytes.NewBuffer(body))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)

	select {
	case <-markPublishedCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("MarkPublished was never called after a successful admission")
	}
}

// TestPoolSyncCommitteesDoesNotMarkPublishedOnAdmissionFailure proves the
// handler does not report a message as published when PublishBackground
// itself failed, so a retry of the same content still gets a real chance to
// publish instead of being ignored as already-done.
func TestPoolSyncCommitteesDoesNotMarkPublishedOnAdmissionFailure(t *testing.T) {
	msgs := []*cltypes.SyncCommitteeMessage{
		{
			Slot:            1,
			BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
			ValidatorIndex:  3,
		},
	}
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))

	ctrl := gomock.NewController(t)
	mockSyncCommittee := services_mock.NewMockSyncCommitteeMessagesService(ctrl)
	mockSyncCommittee.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockSyncCommittee.EXPECT().MarkPublished(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	handler.syncCommitteeMessagesService = mockSyncCommittee

	mockGossip := gossip_mock.NewMockGossip(ctrl)
	mockGossip.EXPECT().PublishBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(gossip.ErrPublishQueueFull).AnyTimes()
	handler.gossipManager = mockGossip

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	body, err := json.Marshal(msgs)
	require.NoError(t, err)
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/sync_committees", bytes.NewBuffer(body))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}

func TestPoolSyncContributionAndProofs(t *testing.T) {
	aggrBits := make([]byte, cltypes.DefaultSyncCommitteeAggregationBitsSize)
	aggrBits[0] = 1
	msgs := []*cltypes.SignedContributionAndProof{
		{
			Message: &cltypes.ContributionAndProof{
				Contribution: &cltypes.Contribution{
					Slot:            1,
					BeaconBlockRoot: common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
					AggregationBits: aggrBits,
				},
			},
		},
	}
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	require.NoError(t, sd.OnHeadState(s))
	server := httptest.NewServer(handler.mux)
	defer server.Close()
	// json
	req, err := json.Marshal(msgs)
	require.NoError(t, err)
	// post attester slashing
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/validator/contribution_and_proofs", bytes.NewBuffer(req))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, 200, resp.StatusCode)

	getReq, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/validator/sync_committee_contribution?slot=1&subcommittee_index=0&beacon_block_root=0x0102030405060708000000000000000000000000000000000000000000000000", nil)
	require.NoError(t, err)
	resp, err = server.Client().Do(getReq)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, 200, resp.StatusCode)
	out := struct {
		Data *cltypes.Contribution `json:"data"`
	}{}

	err = json.NewDecoder(resp.Body).Decode(&out)
	require.NoError(t, err)

	require.Equal(t, &cltypes.Contribution{
		Slot:              1,
		BeaconBlockRoot:   common.Hash{1, 2, 3, 4, 5, 6, 7, 8},
		SubcommitteeIndex: 0,
		AggregationBits:   aggrBits,
	}, out.Data)
}

// An ignored submission is not published because gossip accepts self-published messages without validating them
// again. An already-seen attestation succeeds without publishing because the seen check runs before signature
// validation, so the submitted attestation itself was not validated.
type poolAttestationRequest struct {
	name    string
	path    string
	version string
	body    string
}

// poolAttestationRequests returns v1 and v2 submissions of count attestations that vote for the zero block root.
func poolAttestationRequests(t *testing.T, count int) []poolAttestationRequest {
	data, err := json.Marshal(&solid.AttestationData{})
	require.NoError(t, err)
	v1 := make([]string, count)
	singles := make([]*solid.SingleAttestation, count)
	for i := range count {
		v1[i] = fmt.Sprintf(`{"aggregation_bits":"0x01","data":%s,"signature":"0x%s"}`, data, strings.Repeat("00", 96))
		singles[i] = &solid.SingleAttestation{Data: &solid.AttestationData{}}
	}
	v2, err := json.Marshal(singles)
	require.NoError(t, err)
	return []poolAttestationRequest{
		{name: "v1", path: "/eth/v1/beacon/pool/attestations", body: "[" + strings.Join(v1, ",") + "]"},
		{name: "v2", path: "/eth/v2/beacon/pool/attestations", version: "electra", body: string(v2)},
	}
}

func servePoolAttestations(t *testing.T, handler *ApiHandler, tt poolAttestationRequest) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tt.path, strings.NewReader(tt.body))
	req.Header.Set("Content-Type", "application/json")
	if tt.version != "" {
		req.Header.Set("Eth-Consensus-Version", tt.version)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	return recorder
}

func TestPoolAttestationsDoNotPublishIgnored(t *testing.T) {
	requests := poolAttestationRequests(t, 1)
	outcomes := []struct {
		name   string
		err    error
		status int
	}{
		{name: "already seen", err: fmt.Errorf("%w: %w", services.ErrIgnore, services.ErrAttestationAlreadySeen), status: http.StatusOK},
		{name: "stale head", err: fmt.Errorf("head epoch 0 too far from attestation epoch 2: %w", services.ErrIgnore), status: http.StatusBadRequest},
		{name: "invalid signature", err: errors.New("invalid signature"), status: http.StatusBadRequest},
	}
	for _, tt := range requests {
		for _, outcome := range outcomes {
			t.Run(tt.name+" "+outcome.name, func(t *testing.T) {
				_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
				require.NoError(t, sd.OnHeadState(s))
				netCfg := clparams.NetworkConfigs[chainspec.MainnetChainID]
				handler.netConfig = &netCfg

				ctrl := gomock.NewController(t)
				attestationService := services_mock.NewMockAttestationService(ctrl)
				attestationService.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(outcome.err).Times(1)
				handler.attestationService = attestationService
				mockGossip := gossip_mock.NewMockGossip(ctrl)
				mockGossip.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
				handler.gossipManager = mockGossip

				recorder := servePoolAttestations(t, handler, tt)
				require.Equal(t, outcome.status, recorder.Code, recorder.Body.String())
				if outcome.status == http.StatusBadRequest {
					require.Equal(t, "application/json", recorder.Header().Get("Content-Type"))
					var response poolingError
					require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
					require.Equal(t, []poolingFailure{{Index: 0, Message: outcome.err.Error()}}, response.Failures)
				}
			})
		}
	}
}

// arrivingHeaderStore reports every block as seen once arrived is set.
type arrivingHeaderStore struct {
	*mock_services2.ForkChoiceStorageMock
	arrived atomic.Bool
}

func (s *arrivingHeaderStore) GetHeader(common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	return &cltypes.BeaconBlockHeader{}, s.arrived.Load()
}

// A validator client may attest before the node imports the block it votes for, e.g. while blob data is still
// awaited. The submission waits for the block, then is processed again and published.
func TestPoolAttestationsWaitForUnseenBlock(t *testing.T) {
	blockNotSeen := fmt.Errorf("%w: %w: %v", services.ErrIgnore, services.ErrBlockNotSeen, common.Hash{})
	for _, tt := range poolAttestationRequests(t, 1) {
		t.Run(tt.name, func(t *testing.T) {
			_, _, _, s, _, handler, _, sd, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			require.NoError(t, sd.OnHeadState(s))
			netCfg := clparams.NetworkConfigs[chainspec.MainnetChainID]
			handler.netConfig = &netCfg
			store := &arrivingHeaderStore{ForkChoiceStorageMock: fcu}
			handler.forkchoiceStore = store

			ctrl := gomock.NewController(t)
			attestationService := services_mock.NewMockAttestationService(ctrl)
			gomock.InOrder(
				attestationService.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).DoAndReturn(
					func(context.Context, *uint64, *services.AttestationForGossip) error {
						time.AfterFunc(100*time.Millisecond, func() { store.arrived.Store(true) })
						return blockNotSeen
					}),
				attestationService.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).DoAndReturn(
					func(_ context.Context, _ *uint64, msg *services.AttestationForGossip) error {
						msg.SubnetID = 4
						return nil
					}),
			)
			handler.attestationService = attestationService
			mockGossip := gossip_mock.NewMockGossip(ctrl)
			mockGossip.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), clgossip.TopicNameBeaconAttestation(4), gomock.Any()).Return(nil).Times(1)
			handler.gossipManager = mockGossip

			recorder := servePoolAttestations(t, handler, tt)
			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		})
	}
}

// The wait is bounded by one slot for the whole request, not per attestation.
func TestPoolAttestationsFailWhenBlockDoesNotArrive(t *testing.T) {
	blockNotSeen := fmt.Errorf("%w: %w: %v", services.ErrIgnore, services.ErrBlockNotSeen, common.Hash{})
	for _, tt := range poolAttestationRequests(t, 3) {
		t.Run(tt.name, func(t *testing.T) {
			_, _, _, s, _, handler, _, sd, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			require.NoError(t, sd.OnHeadState(s))
			netCfg := clparams.NetworkConfigs[chainspec.MainnetChainID]
			handler.netConfig = &netCfg
			cfg := *handler.beaconChainCfg
			cfg.SecondsPerSlot = 1
			handler.beaconChainCfg = &cfg
			handler.forkchoiceStore = &arrivingHeaderStore{ForkChoiceStorageMock: fcu}

			ctrl := gomock.NewController(t)
			attestationService := services_mock.NewMockAttestationService(ctrl)
			attestationService.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(blockNotSeen).Times(3)
			handler.attestationService = attestationService
			mockGossip := gossip_mock.NewMockGossip(ctrl)
			mockGossip.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
			handler.gossipManager = mockGossip

			start := time.Now()
			recorder := servePoolAttestations(t, handler, tt)
			elapsed := time.Since(start)
			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			require.GreaterOrEqual(t, elapsed, 900*time.Millisecond)
			require.Less(t, elapsed, 1900*time.Millisecond)
			var response poolingError
			require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
			require.Len(t, response.Failures, 3)
			for i, failure := range response.Failures {
				require.Equal(t, poolingFailure{Index: i, Message: blockNotSeen.Error()}, failure)
			}
		})
	}
}

func TestWritePoolingFailuresDeclaresJSON(t *testing.T) {
	rec := httptest.NewRecorder()
	(&ApiHandler{}).writePoolingFailures(rec, []poolingFailure{{Index: 0, Message: "invalid"}})
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
}

func TestPoolAggregatesAndProofsAcceptsSSZ(t *testing.T) {
	ctrl := gomock.NewController(t)
	service := services_mock.NewMockAggregateAndProofService(ctrl)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	digest, err := clock.ComputeForkDigest(3)
	require.NoError(t, err)

	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
	require.NoError(t, committeeBits.SetBitAt(0, true))
	aggregate := &cltypes.SignedAggregateAndProof{
		Message: &cltypes.AggregateAndProof{
			AggregatorIndex: 7,
			Aggregate: &solid.Attestation{
				AggregationBits: solid.BitlistFromBytes([]byte{0b101}, int(cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlot)),
				Data:            &solid.AttestationData{Slot: 3*cfg.SlotsPerEpoch + 1, Target: solid.Checkpoint{Epoch: 3}},
				CommitteeBits:   committeeBits,
				Signature:       common.Bytes96{1},
			},
			SelectionProof: common.Bytes96{2},
		},
		Signature: common.Bytes96{3},
	}
	aggregate.SetVersion(clparams.FuluVersion)
	encodedAggregate, err := aggregate.EncodeSSZ(nil)
	require.NoError(t, err)
	list := solid.NewDynamicListSSZ[*cltypes.SignedAggregateAndProof](int(cfg.MaxCommitteesPerSlot * cfg.TargetAggregatorsPerCommittee))
	list.Append(aggregate)
	requestBody, err := list.EncodeSSZ(nil)
	require.NoError(t, err)

	service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).DoAndReturn(
		func(ctx context.Context, subnetID *uint64, msg *services.SignedAggregateAndProofForGossip) error {
			require.Equal(t, uint64(7), msg.SignedAggregateAndProof.Message.AggregatorIndex)
			require.Equal(t, common.Bytes96{3}, msg.SignedAggregateAndProof.Signature)
			return nil
		},
	).Times(1)
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), digest, clgossip.TopicNameBeaconAggregateAndProof, encodedAggregate).Return(nil).Times(1)
	handler := &ApiHandler{
		logger:                    log.Root(),
		ethClock:                  clock,
		beaconChainCfg:            &cfg,
		aggregateAndProofsService: service,
		gossipManager:             gossipManager,
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/validator/aggregate_and_proofs", bytes.NewReader(requestBody))
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("Eth-Consensus-Version", clparams.FuluVersion.String())

	handler.PostEthV1ValidatorAggregatesAndProof(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

// The service ignores a contribution before verifying it, for example one outside the current slot
// or one whose committee the head state does not hold, so the handler must report it instead of
// publishing it.
func TestPoolContributionsAndProofsReportsIgnoredContributions(t *testing.T) {
	for _, ignored := range []error{
		services.ErrIgnore,
		fmt.Errorf("%w: %w", services.ErrIgnore, state.ErrSyncCommitteeNotInState),
	} {
		t.Run(ignored.Error(), func(t *testing.T) { testPoolContributionIsReported(t, ignored) })
	}
}

func testPoolContributionIsReported(t *testing.T, ignored error) {
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))
	ctrl := gomock.NewController(t)
	service := services_mock.NewMockSyncContributionService(ctrl)
	service.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(ignored)
	handler.syncContributionAndProofsService = service
	mockGossip := gossip_mock.NewMockGossip(ctrl)
	mockGossip.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	handler.gossipManager = mockGossip

	aggregationBits := make([]byte, cltypes.DefaultSyncCommitteeAggregationBitsSize)
	aggregationBits[0] = 1
	body, err := json.Marshal([]*cltypes.SignedContributionAndProof{{
		Message: &cltypes.ContributionAndProof{
			Contribution: &cltypes.Contribution{Slot: 1, AggregationBits: aggregationBits},
		},
	}})
	require.NoError(t, err)
	server := httptest.NewServer(handler.mux)
	defer server.Close()
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/validator/contribution_and_proofs", bytes.NewBuffer(body))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestPoolContributionsAndProofsChecksEachContribution(t *testing.T) {
	zeroBits := func(length int) string {
		return fmt.Sprintf(`[{"message":{"contribution":{"aggregation_bits":"0x%x"}}}]`, make([]byte, length))
	}
	for _, test := range []struct {
		name      string
		body      string
		processed int
		status    int
	}{
		{name: "null", body: `[null]`, status: http.StatusBadRequest},
		{name: "no message", body: `[{}]`, status: http.StatusBadRequest},
		{name: "no contribution", body: `[{"message":{}}]`, status: http.StatusBadRequest},
		{name: "empty", body: zeroBits(cltypes.DefaultSyncCommitteeAggregationBitsSize), status: http.StatusOK},
		{name: "empty of the wrong length", body: zeroBits(1), processed: 1, status: http.StatusBadRequest},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			require.NoError(t, sd.OnHeadState(s))
			ctrl := gomock.NewController(t)
			service := services_mock.NewMockSyncContributionService(ctrl)
			service.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(errors.New("wrong length")).Times(test.processed)
			handler.syncContributionAndProofsService = service
			mockGossip := gossip_mock.NewMockGossip(ctrl)
			mockGossip.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
			handler.gossipManager = mockGossip

			recorder := httptest.NewRecorder()
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/contribution_and_proofs", strings.NewReader(test.body))
			request.Header.Set("Content-Type", "application/json")
			require.NotPanics(t, func() { handler.PostEthV1ValidatorContributionsAndProofs(recorder, request) })
			require.Equal(t, test.status, recorder.Code, recorder.Body.String())
		})
	}
}

// The next committee signs for the last slot of a period, so a message for that slot goes to the
// validator's subnet in the next committee even while the head is one slot behind.
func TestPoolSyncCommitteesPublishesTheLastSlotOfAPeriodOnTheNextCommitteeSubnet(t *testing.T) {
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := s.BeaconConfig()
	nextPeriod := cfg.RoundSlotToSyncCommitteePeriod(s.Slot()) + cfg.SlotsPerEpoch*cfg.EpochsPerSyncCommitteePeriod
	require.NoError(t, s.SetSlot(nextPeriod-2))
	const validatorIndex = 3
	publicKey, err := s.ValidatorPublicKey(validatorIndex)
	require.NoError(t, err)
	without := func(committee *solid.SyncCommittee) []common.Bytes48 {
		keys := committee.GetCommittee()
		for i := range keys {
			if keys[i] == publicKey {
				keys[i] = common.Bytes48{}
			}
		}
		return keys
	}
	current, next := s.CurrentSyncCommittee().Copy(), s.NextSyncCommittee().Copy()
	current.SetCommittee(without(current))
	nextKeys := without(next)
	nextKeys[cfg.SyncCommitteeSize/cfg.SyncCommitteeSubnetCount] = publicKey // first member of subnet 1
	next.SetCommittee(nextKeys)
	require.NoError(t, s.SetCurrentSyncCommittee(current))
	require.NoError(t, s.SetNextSyncCommittee(next))
	require.NoError(t, sd.OnHeadState(s))

	ctrl := gomock.NewController(t)
	service := services_mock.NewMockSyncCommitteeMessagesService(ctrl)
	service.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	service.EXPECT().MarkPublished(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes()
	handler.syncCommitteeMessagesService = service
	mockGossip := gossip_mock.NewMockGossip(ctrl)
	var topics []string
	mockGossip.EXPECT().PublishBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(name string, _ []byte, _ time.Time, _ ...any) error {
			topics = append(topics, name)
			return nil
		},
	).AnyTimes()
	handler.gossipManager = mockGossip

	body, err := json.Marshal([]*cltypes.SyncCommitteeMessage{{Slot: nextPeriod - 1, ValidatorIndex: validatorIndex}})
	require.NoError(t, err)
	server := httptest.NewServer(handler.mux)
	defer server.Close()
	postReq, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/beacon/pool/sync_committees", bytes.NewBuffer(body))
	require.NoError(t, err)
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(postReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, []string{clgossip.TopicNameSyncCommittee(1)}, topics)
}

func TestPostRejectsNullListElement(t *testing.T) {
	for _, tc := range []struct {
		name, path, version string
	}{
		{name: "attestations v1", path: "/eth/v1/beacon/pool/attestations"},
		{name: "attestations v2", path: "/eth/v2/beacon/pool/attestations", version: clparams.ElectraVersion.String()},
		{name: "bls to execution changes", path: "/eth/v1/beacon/pool/bls_to_execution_changes"},
		{name: "sync committees", path: "/eth/v1/beacon/pool/sync_committees"},
		{name: "contributions and proofs", path: "/eth/v1/validator/contribution_and_proofs"},
		{name: "beacon committee subscriptions", path: "/eth/v1/validator/beacon_committee_subscriptions"},
		{name: "aggregates and proofs", path: "/eth/v1/validator/aggregate_and_proofs"},
		{name: "payload attestations", path: "/eth/v1/beacon/pool/payload_attestations", version: clparams.GloasVersion.String()},
		{name: "pool proposer preferences", path: "/eth/v1/beacon/pool/proposer_preferences"},
		{name: "validator proposer preferences", path: "/eth/v1/validator/proposer_preferences", version: clparams.GloasVersion.String()},
		{name: "prepare beacon proposer", path: "/eth/v1/validator/prepare_beacon_proposer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			require.NoError(t, sd.OnHeadState(s))
			recorder := httptest.NewRecorder()
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, strings.NewReader("[null]"))
			request.Header.Set("Content-Type", "application/json")
			if tc.version != "" {
				request.Header.Set("Eth-Consensus-Version", tc.version)
			}

			require.NotPanics(t, func() { handler.mux.ServeHTTP(recorder, request) })

			require.Equal(t, http.StatusBadRequest, recorder.Code)
			require.Contains(t, recorder.Body.String(), "element at index 0 is null")
		})
	}
}

func requireIndexedRequestError(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	require.Equal(t, "application/json", recorder.Header().Get("Content-Type"))
	var response struct {
		Code     int               `json:"code"`
		Message  string            `json:"message"`
		Failures *[]poolingFailure `json:"failures"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	require.Equal(t, http.StatusBadRequest, response.Code)
	require.NotEmpty(t, response.Message)
	require.NotNil(t, response.Failures, "failures is required: %s", recorder.Body.String())
	require.Empty(t, *response.Failures)
	return response.Message
}

func TestBatchPostRequestErrorsAreIndexed(t *testing.T) {
	const (
		jsonType = "application/json"
		sszType  = "application/octet-stream"
	)
	electra, gloas := clparams.ElectraVersion.String(), clparams.GloasVersion.String()
	type request struct{ name, version, contentType, body string }
	malformed := func(version string) []request {
		return []request{
			{"malformed JSON", version, jsonType, "["},
			{"empty body", version, jsonType, ""},
			{"null element", version, jsonType, "[null]"},
			{"trailing data", version, jsonType, "[] []"},
		}
	}
	gloasRequests := append(malformed(gloas),
		request{"missing version", "", jsonType, "[]"},
		request{"unknown version", "unknown", jsonType, "[]"},
		request{"version before gloas", electra, jsonType, "[]"},
		request{"malformed SSZ", gloas, sszType, "x"},
	)
	for _, endpoint := range []struct {
		path     string
		requests []request
	}{
		{"/eth/v1/beacon/pool/attestations", malformed("")},
		{"/eth/v2/beacon/pool/attestations", append(malformed(electra),
			request{"missing version", "", jsonType, "[]"},
			request{"unknown version", "unknown", jsonType, "[]"},
			request{"malformed JSON before electra", clparams.DenebVersion.String(), jsonType, "["},
		)},
		{"/eth/v1/beacon/pool/sync_committees", malformed("")},
		{"/eth/v1/beacon/pool/bls_to_execution_changes", malformed("")},
		{"/eth/v1/validator/contribution_and_proofs", malformed("")},
		{"/eth/v1/validator/aggregate_and_proofs", malformed("")},
		{"/eth/v2/validator/aggregate_and_proofs", append(malformed(electra),
			request{"SSZ without version", "", sszType, "x"},
			request{"malformed SSZ", electra, sszType, "x"},
		)},
		{"/eth/v1/beacon/pool/payload_attestations", gloasRequests},
		{"/eth/v1/beacon/pool/proposer_preferences", append(malformed(""),
			request{"empty list", "", jsonType, "[]"},
			request{"malformed SSZ", "", sszType, "x"},
		)},
		{"/eth/v1/validator/proposer_preferences", append(slices.Clip(gloasRequests),
			request{"empty list", gloas, jsonType, "[]"},
			request{"not a list", gloas, jsonType, "{}"},
		)},
		{"/eth/v1/validator/builder_preferences", append(slices.Clip(gloasRequests),
			request{"null body", gloas, jsonType, "null"},
			request{"list closed by a brace", gloas, jsonType, "[}"},
			request{"not a list", gloas, jsonType, "{}"},
		)},
	} {
		_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
		require.NoError(t, sd.OnHeadState(s))
		handler.builderClient = builder_mock.NewMockBuilderClient(gomock.NewController(t))
		for _, tc := range endpoint.requests {
			t.Run(endpoint.path+"/"+tc.name, func(t *testing.T) {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, endpoint.path, strings.NewReader(tc.body))
				req.Header.Set("Content-Type", tc.contentType)
				req.Header.Set("Eth-Consensus-Version", tc.version)
				recorder := httptest.NewRecorder()
				handler.mux.ServeHTTP(recorder, req)
				requireIndexedRequestError(t, recorder)
			})
		}
	}
}

func TestBatchPostUnsupportedMediaTypeIsNotIndexed(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.builderClient = builder_mock.NewMockBuilderClient(gomock.NewController(t))
	for _, path := range []string{
		"/eth/v1/beacon/pool/payload_attestations",
		"/eth/v1/beacon/pool/proposer_preferences",
		"/eth/v1/validator/proposer_preferences",
		"/eth/v1/validator/builder_preferences",
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader("[]"))
		req.Header.Set("Content-Type", "text/plain")
		req.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
		recorder := httptest.NewRecorder()
		handler.mux.ServeHTTP(recorder, req)
		require.Equal(t, http.StatusUnsupportedMediaType, recorder.Code, path)
		require.NotContains(t, recorder.Body.String(), `"failures"`, path)
	}
}

func TestBatchPostSSZItemErrorsAreIndexed(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	messageSize := (&cltypes.PayloadAttestationMessage{Data: &cltypes.PayloadAttestationData{}}).EncodingSizeSSZ()
	badBool := bytes.Repeat([]byte{0xff}, messageSize)
	for _, tc := range []struct {
		name, path, message string
		body                []byte
	}{
		{"payload attestation with an invalid bool", "/eth/v1/beacon/pool/payload_attestations", "at index 0", badBool},
		{"payload attestation body over the limit", "/eth/v1/beacon/pool/payload_attestations", "", make([]byte, messageSize*int(handler.beaconChainCfg.PtcSize+1)*16)},
		{"builder preferences with an invalid offset", "/eth/v1/validator/builder_preferences", "", []byte{0xff, 0xff, 0xff, 0xff}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler.builderClient = builder_mock.NewMockBuilderClient(gomock.NewController(t))
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, bytes.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/octet-stream")
			req.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
			recorder := httptest.NewRecorder()
			handler.mux.ServeHTTP(recorder, req)
			require.Contains(t, requireIndexedRequestError(t, recorder), tc.message)
		})
	}
}

func TestBatchPostBodyReadErrorsAreIndexed(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.builderClient = builder_mock.NewMockBuilderClient(gomock.NewController(t))
	for _, path := range []string{
		"/eth/v1/beacon/pool/payload_attestations",
		"/eth/v1/beacon/pool/proposer_preferences",
		"/eth/v1/validator/proposer_preferences",
		"/eth/v1/validator/builder_preferences",
	} {
		for _, contentType := range []string{"application/json", "application/octet-stream"} {
			t.Run(path+"/"+contentType, func(t *testing.T) {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, iotest.ErrReader(errors.New("read failed")))
				req.Header.Set("Content-Type", contentType)
				req.Header.Set("Eth-Consensus-Version", clparams.GloasVersion.String())
				recorder := httptest.NewRecorder()
				handler.mux.ServeHTTP(recorder, req)
				require.Contains(t, requireIndexedRequestError(t, recorder), "read failed")
			})
		}
	}
}

func TestWriteBatchRequestErrorOnClosedConnection(t *testing.T) {
	writes := 0
	writer := failingResponseWriter{discardResponseWriter: discardResponseWriter{header: http.Header{}}, onWrite: func() { writes++ }}
	writeBatchRequestError(writer, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("invalid")))
	require.Equal(t, 1, writes, "a failed write must not be repeated")
}

func TestWriteBatchRequestErrorKeepsOtherStatuses(t *testing.T) {
	for _, err := range []error{
		beaconhttp.NewEndpointError(http.StatusUnsupportedMediaType, errors.New("unsupported")),
		beaconhttp.NewEndpointError(http.StatusInternalServerError, errors.New("internal")),
		synced_data.ErrNotSynced,
	} {
		want, got := httptest.NewRecorder(), httptest.NewRecorder()
		beaconhttp.WrapEndpointError(err).WriteTo(want)
		writeBatchRequestError(got, err)
		require.Equal(t, want.Code, got.Code)
		require.Equal(t, want.Body.String(), got.Body.String())
	}
}

func TestPostRejectsListElementWithMissingFields(t *testing.T) {
	for _, tc := range []struct {
		name, path, version, body, message string
	}{
		{name: "attestations v2 without data", path: "/eth/v2/beacon/pool/attestations", version: clparams.ElectraVersion.String(), body: `[{}]`, message: "attestation is missing data"},
		{name: "attestations v2 with null data", path: "/eth/v2/beacon/pool/attestations", version: clparams.ElectraVersion.String(), body: `[{"data":null}]`, message: "attestation is missing data"},
		{name: "proposer preparation without fields", path: "/eth/v1/validator/prepare_beacon_proposer", body: `[{}]`, message: "missing validator_index"},
		{name: "proposer preparation without fee recipient", path: "/eth/v1/validator/prepare_beacon_proposer", body: `[{"validator_index":"1"}]`, message: "missing fee_recipient"},
		{name: "proposer preparation with null fee recipient", path: "/eth/v1/validator/prepare_beacon_proposer", body: `[{"validator_index":"1","fee_recipient":null}]`, message: "missing fee_recipient"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, s, _, handler, _, sd, _, validatorParams := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			require.NoError(t, sd.OnHeadState(s))
			recorder := httptest.NewRecorder()
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, strings.NewReader(tc.body))
			request.Header.Set("Content-Type", "application/json")
			if tc.version != "" {
				request.Header.Set("Eth-Consensus-Version", tc.version)
			}

			require.NotPanics(t, func() { handler.mux.ServeHTTP(recorder, request) })

			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			require.Contains(t, recorder.Body.String(), tc.message)
			_, found := validatorParams.GetFeeRecipient(0)
			require.False(t, found)
			_, found = validatorParams.GetFeeRecipient(1)
			require.False(t, found)
		})
	}
}
