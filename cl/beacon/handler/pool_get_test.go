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
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

type poolGetServer struct {
	server *httptest.Server
	pool   pool.OperationsPool
	epoch  uint64
}

func newPoolGetServer(t *testing.T) *poolGetServer {
	t.Helper()
	_, _, _, _, _, h, opPool, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
	cfg := h.beaconChainCfg
	cfg.AltairForkEpoch = 1
	cfg.BellatrixForkEpoch = 1
	cfg.CapellaForkEpoch = 1
	cfg.DenebForkEpoch = 1
	cfg.ElectraForkEpoch = 10
	cfg.FuluForkEpoch = 20
	cfg.GloasForkEpoch = 30
	s := &poolGetServer{pool: opPool}
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentEpoch().DoAndReturn(func() uint64 { return s.epoch }).AnyTimes()
	h.ethClock = clock
	s.server = httptest.NewServer(h.mux)
	t.Cleanup(s.server.Close)
	return s
}

func (s *poolGetServer) get(t *testing.T, path, accept string) (int, http.Header, map[string]json.RawMessage) {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.server.URL+path, http.NoBody)
	require.NoError(t, err)
	if accept != "" {
		request.Header.Set("Accept", accept)
	}
	response, err := s.server.Client().Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	var body map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &body), "body: %s", raw)
	return response.StatusCode, response.Header, body
}

func (s *poolGetServer) requireVersioned(t *testing.T, path, version string, data any) {
	t.Helper()
	status, header, body := s.get(t, path, "")
	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, version, header.Get("Eth-Consensus-Version"), "Eth-Consensus-Version of %s", path)
	assert.Equal(t, `"`+version+`"`, string(body["version"]), "version of %s", path)
	want, err := json.Marshal(data)
	require.NoError(t, err)
	assert.JSONEq(t, string(want), string(body["data"]), "data of %s", path)
}

func (s *poolGetServer) requireUnversioned(t *testing.T, path string, data any) {
	t.Helper()
	status, header, body := s.get(t, path, "")
	require.Equal(t, http.StatusOK, status)
	require.Empty(t, header.Get("Eth-Consensus-Version"))
	require.NotContains(t, body, "version")
	want, err := json.Marshal(data)
	require.NoError(t, err)
	require.JSONEq(t, string(want), string(body["data"]))
}

func TestGetPoolAttestationsV2ReportsForkOfReturnedData(t *testing.T) {
	s := newPoolGetServer(t)
	slotsPerEpoch := clparams.MainnetBeaconConfig.SlotsPerEpoch
	preElectra := &solid.Attestation{
		AggregationBits: solid.BitlistFromBytes([]byte{3}, 2048),
		Data:            &solid.AttestationData{Slot: 5 * slotsPerEpoch, CommitteeIndex: 3},
		Signature:       common.Bytes96{1},
	}
	committeeBits := solid.NewBitVector(64)
	require.NoError(t, committeeBits.SetBitAt(3, true))
	electra := &solid.Attestation{
		AggregationBits: solid.BitlistFromBytes([]byte{3}, 2048),
		Data:            &solid.AttestationData{Slot: 15 * slotsPerEpoch},
		Signature:       common.Bytes96{2},
		CommitteeBits:   committeeBits,
	}
	none := []*solid.Attestation{}

	for _, test := range []struct {
		name    string
		epoch   uint64
		path    string
		version string
		want    []*solid.Attestation
	}{
		{name: "empty pre-electra", epoch: 5, version: "deneb", want: none},
		{name: "empty electra", epoch: 15, version: "electra", want: none},
		{name: "empty filtered", epoch: 25, path: "?slot=480&committee_index=3", version: "electra", want: none},
	} {
		t.Run(test.name, func(t *testing.T) {
			s.epoch = test.epoch
			s.requireVersioned(t, "/eth/v2/beacon/pool/attestations"+test.path, test.version, test.want)
		})
	}

	s.pool.AttestationsPool.Insert(preElectra.Signature, preElectra)
	s.pool.AttestationsPool.Insert(electra.Signature, electra)

	for _, test := range []struct {
		name    string
		epoch   uint64
		path    string
		version string
		want    []*solid.Attestation
	}{
		{name: "pre-electra", epoch: 5, version: "deneb", want: []*solid.Attestation{preElectra}},
		{name: "electra", epoch: 15, version: "electra", want: []*solid.Attestation{electra}},
		{name: "fulu", epoch: 25, version: "fulu", want: []*solid.Attestation{electra}},
		{name: "gloas", epoch: 35, version: "gloas", want: []*solid.Attestation{electra}},
		{name: "slot of an earlier fork", epoch: 25, path: "?slot=480", version: "electra", want: []*solid.Attestation{electra}},
		{name: "slot before electra", epoch: 15, path: "?slot=160", version: "deneb", want: []*solid.Attestation{preElectra}},
		{name: "committee before electra", epoch: 5, path: "?committee_index=3", version: "deneb", want: []*solid.Attestation{preElectra}},
		{name: "slot and committee before electra", epoch: 15, path: "?slot=160&committee_index=3", version: "deneb", want: []*solid.Attestation{preElectra}},
		{name: "other committee before electra", epoch: 5, path: "?committee_index=9", version: "deneb", want: none},
		{name: "committee after electra", epoch: 15, path: "?committee_index=3", version: "electra", want: []*solid.Attestation{electra}},
		{name: "other committee after electra", epoch: 15, path: "?committee_index=9", version: "electra", want: none},
		{name: "other slot", epoch: 15, path: "?slot=481", version: "electra", want: none},
	} {
		t.Run(test.name, func(t *testing.T) {
			s.epoch = test.epoch
			s.requireVersioned(t, "/eth/v2/beacon/pool/attestations"+test.path, test.version, test.want)
		})
	}

	t.Run("v1 is unversioned and unfiltered by fork", func(t *testing.T) {
		s.epoch = 15
		s.requireUnversioned(t, "/eth/v1/beacon/pool/attestations", []*solid.Attestation{preElectra, electra})
	})

	t.Run("errors", func(t *testing.T) {
		for _, request := range []struct{ query, accept string }{
			{query: "?slot=head"},
			{query: "?committee_index=-1"},
			{accept: "application/octet-stream"},
		} {
			status, _, body := s.get(t, "/eth/v2/beacon/pool/attestations"+request.query, request.accept)
			require.Equal(t, http.StatusBadRequest, status, request)
			require.NotContains(t, body, "version", request)
		}
	})
}

func TestGetPoolAttesterSlashingsV2ReportsCurrentFork(t *testing.T) {
	s := newPoolGetServer(t)
	none := []*cltypes.AttesterSlashing{}

	t.Run("empty", func(t *testing.T) {
		s.epoch = 15
		s.requireVersioned(t, "/eth/v2/beacon/pool/attester_slashings", "electra", none)
	})

	slashing := cltypes.NewAttesterSlashing(clparams.ElectraVersion)
	for i, attestation := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		attestation.AttestingIndices.Append(7)
		attestation.Data = &solid.AttestationData{Slot: uint64(i)}
		attestation.Signature = common.Bytes96{byte(i + 1)}
	}
	s.pool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(slashing), slashing)

	for _, test := range []struct {
		epoch   uint64
		version string
	}{
		{epoch: 5, version: "deneb"},
		{epoch: 15, version: "electra"},
		{epoch: 25, version: "fulu"},
		{epoch: 35, version: "gloas"},
	} {
		t.Run(test.version, func(t *testing.T) {
			s.epoch = test.epoch
			s.requireVersioned(t, "/eth/v2/beacon/pool/attester_slashings", test.version, []*cltypes.AttesterSlashing{slashing})
		})
	}

	t.Run("v1 is unversioned", func(t *testing.T) {
		s.requireUnversioned(t, "/eth/v1/beacon/pool/attester_slashings", []*cltypes.AttesterSlashing{slashing})
	})
}
