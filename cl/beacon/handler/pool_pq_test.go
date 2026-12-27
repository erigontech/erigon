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
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	sync_mock_services "github.com/erigontech/erigon/cl/beacon/synced_data/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	gossip_mock "github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	services_mock "github.com/erigontech/erigon/cl/phase1/network/services/mock_services"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
)

// pqAttestationDataJSON is the beacon API JSON of pqAttestationData.
const pqAttestationDataJSON = `{"slot":"3","index":"0","beacon_block_root":"0x1111111111111111111111111111111111111111111111111111111111111111",` +
	`"source":{"epoch":"0","root":"0x0000000000000000000000000000000000000000000000000000000000000000"},` +
	`"target":{"epoch":"0","root":"0x2222222222222222222222222222222222222222222222222222222222222222"}}`

func pqAttestationData() *solid.AttestationData {
	return &solid.AttestationData{
		Slot:            3,
		BeaconBlockRoot: common.BytesToHash(bytes.Repeat([]byte{0x11}, 32)),
		Target:          solid.Checkpoint{Root: common.BytesToHash(bytes.Repeat([]byte{0x22}, 32))},
	}
}

func pqXMSSSignature() []byte {
	return bytes.Repeat([]byte{0x77}, clparams.XMSSSignatureSize)
}

func postVersioned(t *testing.T, h http.HandlerFunc, path string, version clparams.StateVersion, body string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", version.String())
	recorder := httptest.NewRecorder()
	h(recorder, request)
	return recorder
}

func TestPoolAttestationsPQ(t *testing.T) {
	cfg := pqConfig()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
	digest, err := clock.ComputeForkDigest(0)
	require.NoError(t, err)
	want := &solid.SingleAttestation{CommitteeIndex: 1, AttesterIndex: 8, Data: pqAttestationData(), XMSSSignature: pqXMSSSignature()}
	want.SetVersion(clparams.IzarVersion)
	wantSSZ, err := want.EncodeSSZ(nil)
	require.NoError(t, err)

	ctrl := gomock.NewController(t)
	service := services_mock.NewMockAttestationService(ctrl)
	service.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *uint64, msg *services.AttestationForGossip) error {
			require.Equal(t, want.XMSSSignature, msg.SingleAttestation.XMSSSignature)
			return nil
		})
	syncedData := sync_mock_services.NewMockSyncedData(ctrl)
	syncedData.EXPECT().Syncing().Return(false)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), digest, gomock.Any(), wantSSZ).Return(nil)
	h := &ApiHandler{
		logger:             log.Root(),
		netConfig:          &clparams.NetworkConfig{AttestationSubnetCount: 64},
		ethClock:           clock,
		beaconChainCfg:     cfg,
		syncedData:         syncedData,
		attestationService: service,
		gossipManager:      gossipManager,
	}

	body := fmt.Sprintf(`[{"committee_index":"1","attester_index":"8","data":%s,"signature":%q}]`,
		pqAttestationDataJSON, hexutil.Encode(want.XMSSSignature))
	recorder := postVersioned(t, h.PostEthV2BeaconPoolAttestations, "/eth/v2/beacon/pool/attestations", clparams.IzarVersion, body)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestAggregationEndpointsDisabledAtIzar(t *testing.T) {
	cfg := pqConfig()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
	h := &ApiHandler{
		logger:         log.Root(),
		netConfig:      &clparams.NetworkConfig{AttestationSubnetCount: 64, AttestationSubnetCountIzar: 1},
		ethClock:       clock,
		beaconChainCfg: cfg,
	}

	t.Run("post aggregate and proofs rejects izar header", func(t *testing.T) {
		recorder := postVersioned(t, h.PostEthV1ValidatorAggregatesAndProof, "/eth/v1/validator/aggregate_and_proofs", clparams.IzarVersion, `[]`)
		require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	})

	t.Run("get v1 aggregate attestation rejects izar slot", func(t *testing.T) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
			"/eth/v1/validator/aggregate_attestation?attestation_data_root="+common.Hash{1}.String()+"&slot=3", nil)
		_, err := h.GetEthV1ValidatorAggregateAttestation(httptest.NewRecorder(), req)
		require.Error(t, err)
		require.ErrorContains(t, err, "Izar")
	})

	t.Run("get v2 aggregate attestation rejects izar slot", func(t *testing.T) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
			"/eth/v2/validator/aggregate_attestation?attestation_data_root="+common.Hash{1}.String()+"&slot=3&committee_index=0", nil)
		_, err := h.GetEthV2ValidatorAggregateAttestation(httptest.NewRecorder(), req)
		require.Error(t, err)
		require.ErrorContains(t, err, "Izar")
	})
}

func getPoolAttestations(t *testing.T, h *ApiHandler, version int, query string) *httptest.ResponseRecorder {
	t.Helper()
	handle := h.GetEthV1BeaconPoolAttestations
	if version == 2 {
		handle = h.GetEthV2BeaconPoolAttestations
	}
	recorder := httptest.NewRecorder()
	beaconhttp.HandleEndpointFunc(handle)(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		fmt.Sprintf("/eth/v%d/beacon/pool/attestations%s", version, query), nil))
	return recorder
}

func pqVote(cfg *clparams.BeaconChainConfig, slot, committeeIndex, attesterIndex uint64) *solid.SingleAttestation {
	data := pqAttestationData()
	data.Slot, data.Target.Epoch = slot, slot/cfg.SlotsPerEpoch
	vote := &solid.SingleAttestation{CommitteeIndex: committeeIndex, AttesterIndex: attesterIndex, Data: data, XMSSSignature: pqXMSSSignature()}
	vote.SetVersion(clparams.IzarVersion)
	return vote
}

func poolAttesters(t *testing.T, recorder *httptest.ResponseRecorder) []string {
	t.Helper()
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var response struct {
		Data []struct {
			AttesterIndex string `json:"attester_index"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	attesters := []string{}
	for _, att := range response.Data {
		attesters = append(attesters, att.AttesterIndex)
	}
	return attesters
}

func TestGetPoolAttestationsAtIzar(t *testing.T) {
	cfg := pqConfig()
	h := &ApiHandler{
		logger:         log.Root(),
		beaconChainCfg: cfg,
		ethClock:       eth_clock.NewEthereumClock(0, common.Hash{}, cfg),
		operationsPool: pool.NewOperationsPool(cfg),
	}

	require.True(t, h.operationsPool.PQAttestations.AddSingle(pqVote(cfg, 3, 1, 8)))
	entry := fmt.Sprintf(`{"committee_index":"1","attester_index":"8","data":%s,"signature":%q}`,
		pqAttestationDataJSON, hexutil.Encode(pqXMSSSignature()))
	require.JSONEq(t, `{"data":[`+entry+`]}`, getPoolAttestations(t, h, 1, "").Body.String())
	require.JSONEq(t, `{"data":[`+entry+`],"version":"izar"}`, getPoolAttestations(t, h, 2, "").Body.String())

	h.operationsPool = pool.NewOperationsPool(cfg)
	for _, query := range []string{"", "?slot=3&committee_index=0"} {
		v1 := getPoolAttestations(t, h, 1, query)
		require.JSONEq(t, `{"data":[]}`, v1.Body.String())
		v2 := getPoolAttestations(t, h, 2, query)
		require.JSONEq(t, `{"data":[],"version":"izar"}`, v2.Body.String())
		require.Equal(t, "izar", v2.Header().Get("Eth-Consensus-Version"))
	}

	for _, vote := range []*solid.SingleAttestation{
		pqVote(cfg, 3, 1, 9), pqVote(cfg, 3, 0, 5), pqVote(cfg, 4, 0, 1), pqVote(cfg, 3, 1, 2), pqVote(cfg, cfg.SlotsPerEpoch, 1, 0),
	} {
		require.True(t, h.operationsPool.PQAttestations.AddSingle(vote))
	}
	for _, version := range []int{1, 2} {
		for query, want := range map[string][]string{
			"":                          {"2", "5", "9", "1", "0"},
			"?slot=3":                   {"2", "5", "9"},
			"?committee_index=1":        {"2", "9", "0"},
			"?slot=3&committee_index=0": {"5"},
			"?slot=5":                   {},
			"?committee_index=7":        {},
		} {
			require.Equal(t, want, poolAttesters(t, getPoolAttestations(t, h, version, query)), "v%d %s", version, query)
		}
		for _, query := range []string{"?slot=x", "?committee_index=x"} {
			require.Equal(t, http.StatusBadRequest, getPoolAttestations(t, h, version, query).Code, "v%d %s", version, query)
		}
	}
}

func TestGetPoolAttestationsBeforeIzar(t *testing.T) {
	cfg := pqConfig()
	cfg.IzarForkEpoch = 5
	cfg.InitializeForkSchedule()
	firstIzarSlot := cfg.IzarForkEpoch * cfg.SlotsPerEpoch
	h := &ApiHandler{
		logger:         log.Root(),
		beaconChainCfg: cfg,
		ethClock:       eth_clock.NewEthereumClock(uint64(time.Now().Unix()), common.Hash{}, cfg),
		operationsPool: pool.NewOperationsPool(cfg),
	}
	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
	require.NoError(t, committeeBits.SetBitAt(1, true))
	old := &solid.Attestation{AggregationBits: solid.BitlistFromBytes([]byte{3}, 2048), Data: pqAttestationData(), CommitteeBits: committeeBits}
	h.operationsPool.AttestationsPool.Insert(common.Bytes96{1}, old)
	require.True(t, h.operationsPool.PQAttestations.AddSingle(pqVote(cfg, firstIzarSlot, 1, 8)))
	oldJSON, err := json.Marshal(old)
	require.NoError(t, err)

	for _, version := range []int{1, 2} {
		for _, query := range []string{"", "?slot=3"} {
			recorder := getPoolAttestations(t, h, version, query)
			require.JSONEq(t, fmt.Sprintf(`{"data":[%s]}`, oldJSON), recorder.Body.String(), "v%d %s", version, query)
			require.Empty(t, recorder.Header().Get("Eth-Consensus-Version"), "v%d %s", version, query)
		}
		izar := getPoolAttestations(t, h, version, fmt.Sprintf("?slot=%d", firstIzarSlot))
		require.Equal(t, []string{"8"}, poolAttesters(t, izar), "v%d", version)
	}
}
