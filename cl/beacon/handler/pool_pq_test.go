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
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	sync_mock_services "github.com/erigontech/erigon/cl/beacon/synced_data/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/gossip"
	gossip_mock "github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	services_mock "github.com/erigontech/erigon/cl/phase1/network/services/mock_services"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/telemetry"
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
	want.SetVersion(clparams.PQVersion)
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
	syncedData.EXPECT().CommitteeCount(uint64(0)).Return(uint64(2))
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
	recorder := postVersioned(t, h.PostEthV2BeaconPoolAttestations, "/eth/v2/beacon/pool/attestations", clparams.PQVersion, body)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestPoolAggregatesAndProofsPQ(t *testing.T) {
	cfg := pqConfig()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
	digest, err := clock.ComputeForkDigest(0)
	require.NoError(t, err)
	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlotPQ))
	require.NoError(t, committeeBits.SetBitAt(1, true))
	proof := solid.NewByteListSSZ(cfg.MaxStarkProofSize)
	require.NoError(t, proof.SetBytes(bytes.Repeat([]byte{0x33}, 300)))
	want := &cltypes.SignedAggregateAndProof{
		Message: &cltypes.AggregateAndProof{
			AggregatorIndex: 5,
			Aggregate: &solid.Attestation{
				AggregationBits: solid.BitlistFromBytes([]byte{0x0b}, int(cfg.MaxCommitteesPerSlotPQ*cfg.MaxValidatorsPerCommittee)),
				Data:            pqAttestationData(),
				CommitteeBits:   committeeBits,
			},
			Proof: proof,
		},
		XMSSSignature: pqXMSSSignature(),
	}
	want.SetVersion(clparams.PQVersion)
	wantSSZ, err := want.EncodeSSZ(nil)
	require.NoError(t, err)

	ctrl := gomock.NewController(t)
	service := services_mock.NewMockAggregateAndProofService(ctrl)
	processed := []error{nil, services.ErrAggregateCovered, errors.New("invalid proof")}
	service.EXPECT().ProcessMessage(gomock.Any(), nil, gomock.Any()).Times(len(processed)).DoAndReturn(
		func(_ context.Context, _ *uint64, msg *services.SignedAggregateAndProofForGossip) error {
			require.Equal(t, want.XMSSSignature, msg.SignedAggregateAndProof.XMSSSignature)
			require.Equal(t, proof.Bytes(), msg.SignedAggregateAndProof.Message.Proof.Bytes())
			err := processed[0]
			processed = processed[1:]
			return err
		})
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), digest, gossip.TopicNameBeaconAggregateAndProof, wantSSZ).DoAndReturn(
		func(ctx context.Context, _ common.Bytes4, name string, _ []byte) error {
			return gossipPublish(ctx, name, nil)
		})
	pq, take := newTestPQTelemetry(t)
	source := &fakePQAggregates{}
	h := &ApiHandler{
		logger:                    log.Root(),
		ethClock:                  clock,
		beaconChainCfg:            cfg,
		aggregateAndProofsService: service,
		gossipManager:             gossipManager,
		pqAggregates:              source,
	}
	h.SetPQTelemetry(pq)

	body := fmt.Sprintf(`[{"message":{"aggregator_index":"5","aggregate":{"aggregation_bits":"0x0b","data":%s,"committee_bits":"0x0200"},"proof":%q},"signature":%q}]`,
		pqAttestationDataJSON, hexutil.Encode(proof.Bytes()), hexutil.Encode(want.XMSSSignature))
	// The publication closes the duty of the aggregator, a covered aggregate closes it without one, and a rejected one
	// leaves it open.
	for _, wantRecords := range [][]string{{"pq/accepted", "duty/published"}, {"duty/suppressed"}, nil} {
		schedule := telemetry.CommitteeSchedule{Slot: 3, CommitteeIndex: 1, Members: 4, CommitteesPerSlot: 2}
		source.link, source.aggregator = telemetry.DutyLink{Duty: pq.ScheduleCommittee(schedule), Operation: "pq-prove-1"}, 0
		recorder := postVersioned(t, h.PostEthV1ValidatorAggregatesAndProof, "/eth/v2/validator/aggregate_and_proofs", clparams.PQVersion, body)
		require.Equal(t, wantRecords, take())
		if wantRecords == nil {
			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
		} else {
			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			require.Equal(t, uint64(5), source.aggregator)
		}
	}
	source.link = telemetry.DutyLink{}

	// A BLS aggregate for a PQ slot is a failure of that aggregate, not a server error.
	body = fmt.Sprintf(`[{"message":{"aggregator_index":"5","aggregate":{"aggregation_bits":"0x0b","data":%s,"committee_bits":"0x0200"},"selection_proof":%q},"signature":%q}]`,
		pqAttestationDataJSON, hexutil.Encode(make([]byte, 96)), hexutil.Encode(make([]byte, 96)))
	recorder := postVersioned(t, h.PostEthV1ValidatorAggregatesAndProof, "/eth/v2/validator/aggregate_and_proofs", clparams.FuluVersion, body)
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
	var response poolingError
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	require.Len(t, response.Failures, 1)
}

type fakePQAggregates struct {
	aggregate            *pool.PQAggregate
	slot, committeeIndex uint64
	dataRoot             common.Hash
	link                 telemetry.DutyLink
	aggregator           uint64
}

func (f *fakePQAggregates) Link(aggregatorIndex uint64, _ *solid.Attestation) telemetry.DutyLink {
	f.aggregator = aggregatorIndex
	return f.link
}

func (f *fakePQAggregates) Aggregate(_ context.Context, slot, committeeIndex uint64, dataRoot common.Hash) (*pool.PQAggregate, error) {
	f.slot, f.committeeIndex, f.dataRoot = slot, committeeIndex, dataRoot
	return f.aggregate, nil
}

// At PQ the aggregate comes from the node's prover with its proof, in the Prysm `AggregatePQ` shape.
func TestAggregateAttestationPQ(t *testing.T) {
	cfg := pqConfig()
	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlotPQ))
	require.NoError(t, committeeBits.SetBitAt(1, true))
	aggregate := &solid.Attestation{
		AggregationBits: solid.BitlistFromBytes([]byte{0x0b}, int(cfg.MaxCommitteesPerSlotPQ*cfg.MaxValidatorsPerCommittee)),
		Data:            pqAttestationData(),
		CommitteeBits:   committeeBits,
	}
	aggregate.SetVersion(clparams.PQVersion)
	source := &fakePQAggregates{aggregate: &pool.PQAggregate{Attestation: aggregate, Proof: []byte{0x33, 0x44}}}
	h := &ApiHandler{
		logger:         log.Root(),
		ethClock:       eth_clock.NewEthereumClock(0, common.Hash{}, cfg),
		beaconChainCfg: cfg,
		pqAggregates:   source,
	}
	dataRoot := common.Hash{0xab}
	get := func(committeeIndex uint64) *httptest.ResponseRecorder {
		path := fmt.Sprintf("/eth/v2/validator/aggregate_attestation?slot=3&committee_index=%d&attestation_data_root=%s", committeeIndex, dataRoot.Hex())
		recorder := httptest.NewRecorder()
		beaconhttp.HandleEndpointFunc(h.GetEthV2ValidatorAggregateAttestation)(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		return recorder
	}

	recorder := get(cfg.XMaxCommitteeCountPerSlot)
	require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())

	recorder = get(1)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Equal(t, uint64(3), source.slot)
	require.Equal(t, uint64(1), source.committeeIndex)
	require.Equal(t, dataRoot, source.dataRoot)
	var response struct {
		Version string `json:"version"`
		Data    struct {
			Aggregate map[string]json.RawMessage `json:"aggregate"`
			Proof     string                     `json:"proof"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	require.Equal(t, "pq", response.Version)
	require.Equal(t, "0x3344", response.Data.Proof)
	require.Len(t, response.Data.Aggregate, 3)
	require.JSONEq(t, `"0x0b"`, string(response.Data.Aggregate["aggregation_bits"]))
	require.JSONEq(t, `"0x0200"`, string(response.Data.Aggregate["committee_bits"]))
	require.JSONEq(t, pqAttestationDataJSON, string(response.Data.Aggregate["data"]))

	source.aggregate = nil
	require.Equal(t, http.StatusNotFound, get(1).Code)
}
