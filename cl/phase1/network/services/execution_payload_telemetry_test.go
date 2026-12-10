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

package services

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/common"
)

type attemptRecorder struct {
	mu       sync.Mutex
	attempts map[string][]string
}

func (a *attemptRecorder) Export(_ context.Context, records []sdklog.Record) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for i := range records {
		event := records[i].EventName()
		records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
			if kv.Key == "eth.cl.attempt" || kv.Key == "eth.cl.related_attempt" {
				a.attempts[event] = append(a.attempts[event], kv.Value.String())
			}
			return true
		})
	}
	return nil
}

func (*attemptRecorder) Shutdown(context.Context) error   { return nil }
func (*attemptRecorder) ForceFlush(context.Context) error { return nil }

func TestExecutionPayloadServiceImportKeepsTheGossipAttempt(t *testing.T) {
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	recorder := &attemptRecorder{attempts: map[string][]string{}}
	em, err := telemetry.New(t.Context(), telemetry.Config{Events: telemetry.FamilyCL, Exporter: recorder})
	require.NoError(t, err)
	defer func() { _ = em.Shutdown(context.Background()) }()
	cl := telemetry.NewCL(em, telemetry.Chain{SlotDuration: 12 * time.Second})

	fcu := mock_services.NewForkChoiceStorageMock(t)
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), fcu, newTestEnvelopeClock(1_000_000), &clparams.MainnetBeaconConfig, beaconevents.NewEventEmitter(), nil)
	blockRoot := common.HexToHash("0x1234")
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	imported := make(chan struct{})
	fcu.OnExecutionPayloadAtFn = func(ctx context.Context, envelope *cltypes.SignedExecutionPayloadEnvelope, _, _ bool, _ time.Time) error {
		cl.EnvelopeStage(ctx, telemetry.StageImport, envelope.Message, "success", "none")
		close(imported)
		return nil
	}

	attempt := cl.Receive(gossip.TopicNameExecutionPayload, "/eth2/e0770090/execution_payload/ssz_snappy", "id")
	require.NoError(t, service.ProcessMessage(attempt.Linked(t.Context()), nil, newTestSignedEnvelope(100, blockRoot, 1)))
	attempt.End(telemetry.Accepted)
	select {
	case <-imported:
	case <-time.After(5 * time.Second):
		t.Fatal("payload import did not run")
	}

	require.NoError(t, em.Flush(t.Context()))
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	require.Len(t, recorder.attempts["eth.cl.object_processed"], 1)
	require.Equal(t, recorder.attempts["eth.cl.object_processed"], recorder.attempts["eth.cl.object_stage"])
}
