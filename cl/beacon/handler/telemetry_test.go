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
	"context"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/cl/validator/attestation_producer"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

// publicationRecorder keeps "kind/role/outcome" of each cl publication record, "pq/outcome" of each pq one and
// "duty/outcome" of each closed duty.
type publicationRecorder struct {
	mu           sync.Mutex
	publications []string
}

func (p *publicationRecorder) Export(_ context.Context, records []sdklog.Record) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range records {
		var kind, role, outcome string
		switch records[i].EventName() {
		case "eth.cl.object_publication":
		case "pq.aggregate_publication":
			kind = "pq"
		case "pq.duty_completed":
			kind = "duty"
		default:
			continue
		}
		records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
			switch kv.Key {
			case "eth.cl.object_kind":
				kind = kv.Value.AsString()
			case "eth.cl.role":
				role = kv.Value.AsString() + "/"
			case "pq.outcome":
				outcome = kv.Value.AsString()
			case "eth.cl.result", "pq.result":
				for _, field := range kv.Value.AsMap() {
					if field.Key == "outcome" {
						outcome = field.Value.AsString()
					}
				}
			}
			return true
		})
		p.publications = append(p.publications, kind+"/"+role+outcome)
	}
	return nil
}

func (*publicationRecorder) Shutdown(context.Context) error   { return nil }
func (*publicationRecorder) ForceFlush(context.Context) error { return nil }

func newTestTelemetry(t *testing.T) (*telemetry.CL, func() []string) {
	t.Helper()
	em, take := newTestEmitter(t, telemetry.FamilyCL)
	return telemetry.NewCL(em, telemetry.Chain{SlotDuration: 12 * time.Second}), take
}

func newTestPQTelemetry(t *testing.T) (*telemetry.PQ, func() []string) {
	t.Helper()
	em, take := newTestEmitter(t, telemetry.FamilyPQ)
	return telemetry.NewPQ(em, telemetry.PQContext{Chain: telemetry.Chain{SlotDuration: 12 * time.Second}}), take
}

func newTestEmitter(t *testing.T, families string) (*telemetry.Emitter, func() []string) {
	t.Helper()
	for _, name := range []string{"PROTOCOL", "ENDPOINT", "CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY"} {
		t.Setenv("OTEL_EXPORTER_OTLP_LOGS_"+name, "")
		t.Setenv("OTEL_EXPORTER_OTLP_"+name, "")
	}
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	recorder := &publicationRecorder{}
	em, err := telemetry.New(context.Background(), telemetry.Config{Events: families, Exporter: recorder})
	require.NoError(t, err)
	t.Cleanup(func() { _ = em.Shutdown(context.Background()) })
	take := func() []string {
		require.NoError(t, em.Flush(context.Background()))
		recorder.mu.Lock()
		defer recorder.mu.Unlock()
		publications := recorder.publications
		recorder.publications = nil
		return publications
	}
	return em, take
}

// gossipPublish is the telemetry part of the gossip manager publish call.
func gossipPublish(ctx context.Context, name string, err error) error {
	publication := telemetry.Invoke(ctx, name, "/eth2/00000000/"+name+"/ssz_snappy", 1)
	if err == nil {
		publication.Validated("\x01")
	}
	publication.Returned(ctx, err, func() string { return "\x02" })
	return err
}

func TestBroadcastBlockRecordsItsPublication(t *testing.T) {
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	em, take := newTestEmitter(t, telemetry.FamilyCL+","+telemetry.FamilyPQ)
	chain := telemetry.Chain{SlotDuration: 12 * time.Second}
	cl, pq := telemetry.NewCL(em, chain), telemetry.NewPQ(em, telemetry.PQContext{Chain: chain})
	handler.SetTelemetry(cl)
	handler.SetPQTelemetry(pq)
	block := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.GloasVersion)
	block.Block.Slot = blocks[1].Block.Slot
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	fcu.Headers[root] = block.SignedBeaconBlockHeader().Header
	fcu.Blocks[root] = block
	fcu.StateAtBlockRootVal[root] = postState
	fcu.HeadVal = root
	fcu.HeadSlotVal = block.Block.Slot
	fcu.OnTickFn = func(uint64) {}
	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	handler.engine = engine
	handler.attestationProducer = attestation_producer.New(handler.beaconChainCfg)
	gossipManager := mock_services.NewMockGossip(ctrl)
	gossipManager.EXPECT().Publish(gomock.Any(), gossip.TopicNameBeaconBlock, gomock.Any()).DoAndReturn(
		func(ctx context.Context, name string, _ []byte) error { return gossipPublish(ctx, name, nil) }).Times(3)
	handler.gossipManager = gossipManager

	require.NoError(t, handler.broadcastBlock(t.Context(), block, BlockPublishingValidationConsensus))
	require.Equal(t, []string{"beacon_block/api_submission/accepted"}, take())

	cl.Built(block.Block.Slot, root)
	require.NoError(t, handler.broadcastBlock(t.Context(), block, BlockPublishingValidationConsensus))
	require.Equal(t, []string{"beacon_block/originator/accepted"}, take())

	// The publish call of a local proposal closes its duty, also with the cl family off.
	handler.SetTelemetry(nil)
	pq.ScheduleProposal(block.Block.Slot, time.Now()).Select(telemetry.Selection{ParentRoot: block.Block.ParentRoot})
	require.NoError(t, handler.broadcastBlock(t.Context(), block, BlockPublishingValidationConsensus))
	require.Equal(t, []string{"duty/published"}, take())
}

func TestProducedSelfBuildBlockIsBuiltForTelemetry(t *testing.T) {
	fixture := newGloasBidSelectionFixture(t, gloasBidSelectionOptions{slotOffset: 1})
	handler, _ := newGloasProductionHandler(t, &fixture, 2, big.NewInt(1))
	cl, take := newTestTelemetry(t)
	handler.SetTelemetry(cl)
	produce := func() (*cltypes.BeaconBlock, common.Hash) {
		request := postV4BlockRequest(t.Context(), fixture.block.Slot, false, "", v4RequestBody(0, 100))
		response, err := handler.PostEthV4ValidatorBlock(httptest.NewRecorder(), request)
		require.NoError(t, err)
		block, ok := response.Data.(*cltypes.BeaconBlock)
		require.True(t, ok)
		root, err := block.HashSSZ()
		require.NoError(t, err)
		return block, root
	}
	submit := func(block *cltypes.BeaconBlock, root common.Hash) {
		_, publication := cl.SubmitBlock(t.Context(), block, root)
		publication.Abandon()
		envelope := &cltypes.ExecutionPayloadEnvelope{
			Payload:         cltypes.NewEth1Block(clparams.GloasVersion, handler.beaconChainCfg),
			BuilderIndex:    clparams.BuilderIndexSelfBuild,
			BeaconBlockRoot: root,
		}
		envelope.Payload.SlotNumber = block.Slot
		_, publication = cl.SubmitEnvelope(t.Context(), envelope)
		publication.Abandon()
	}

	submit(produce())
	require.Equal(t, []string{"beacon_block/originator/failed", "execution_payload_envelope/originator/failed"}, take())

	handler.epbsPool.StoreHighestBid(fixture.bidKey, fixture.externalBid)
	submit(produce())
	require.Equal(t, []string{"beacon_block/api_submission/failed", "execution_payload_envelope/api_submission/failed"}, take())
}

func TestPostEnvelopeRecordsItsPublication(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query string
	}{
		{name: "published before the import"},
		{name: "published after the import", query: "?broadcast_validation=consensus"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newEnvelopeContentsFixture(t, 0, 2)
			cl, take := newTestTelemetry(t)
			f.handler.SetTelemetry(cl)
			recorder := f.postAllBlobs(false, tc.query)
			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			require.Len(t, f.eventsOf(eventEnvelopePublish), 1)
			require.Equal(t, []string{"execution_payload_envelope/api_submission/accepted"}, take())
		})
	}
}
