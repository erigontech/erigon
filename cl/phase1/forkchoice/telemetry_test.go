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

package forkchoice

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

type stageRecorder struct {
	mu      sync.Mutex
	records []sdklog.Record
}

func (r *stageRecorder) Export(_ context.Context, records []sdklog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, records...)
	return nil
}

func (*stageRecorder) Shutdown(context.Context) error   { return nil }
func (*stageRecorder) ForceFlush(context.Context) error { return nil }

// withStageTelemetry gives f the cl family and returns the stage results recorded since the last call, as
// "kind stage outcome reason".
func withStageTelemetry(t *testing.T, f *ForkChoiceStore) func() []string {
	t.Helper()
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	recorder := &stageRecorder{}
	e, err := telemetry.New(context.Background(), telemetry.Config{Events: telemetry.FamilyCL, Exporter: recorder})
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.Shutdown(context.Background()) })
	f.SetTelemetry(telemetry.NewCL(e, telemetry.Chain{SlotDuration: 12 * time.Second}))
	return func() []string {
		require.NoError(t, e.Flush(context.Background()))
		recorder.mu.Lock()
		defer recorder.mu.Unlock()
		var stages []string
		for i := range recorder.records {
			if recorder.records[i].EventName() != "eth.cl.object_stage" {
				continue
			}
			fields := map[string]string{}
			recorder.records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
				fields[string(kv.Key)] = kv.Value.String()
				return true
			})
			stages = append(stages, fields["eth.cl.object_kind"]+" "+fields["eth.cl.stage"]+" "+fields["eth.cl.outcome"]+" "+fields["eth.cl.reason"])
		}
		recorder.records = nil
		return stages
	}
}

func TestBlockImportStage(t *testing.T) {
	store, anchorRoot, child := prepareEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, []uint64{42}, []int{0}, false, nil)
	stages := withStageTelemetry(t, store)

	require.NoError(t, store.OnBlock(t.Context(), child, false, false, false))
	require.Equal(t, []string{"beacon_block import success none"}, stages())

	require.NoError(t, store.OnBlock(t.Context(), child, false, false, false))
	require.Empty(t, stages(), "a known block is no import")

	early := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
	early.Block.Slot = store.Slot() + 1
	early.Block.ParentRoot = anchorRoot
	require.ErrorIs(t, store.OnBlock(t.Context(), early, false, false, false), ErrBlockTooEarly)
	require.Empty(t, stages(), "a block that waits for its slot is no result")

	invalid := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
	invalid.Block.Slot = child.Block.Slot
	invalid.Block.ParentRoot = anchorRoot
	invalid.Block.ProposerIndex = child.Block.ProposerIndex + 1
	store.forkGraph = invalidSegmentForkGraph{store.forkGraph.(*embeddedPtcVoteForkGraph)}
	require.ErrorIs(t, store.OnBlock(t.Context(), invalid, false, true, false), ErrBlockInvalid)
	require.Equal(t, []string{"beacon_block import error invalid_object"}, stages())
}

type invalidSegmentForkGraph struct {
	*embeddedPtcVoteForkGraph
}

func (invalidSegmentForkGraph) AddChainSegment(*cltypes.SignedBeaconBlock, bool) (*state.CachingBeaconState, fork_graph.ChainSegmentInsertionResult, error) {
	return nil, fork_graph.InvalidBlock, errors.New("state root mismatch")
}

func TestEnvelopeStagesWhenColumnsArriveLate(t *testing.T) {
	graph := &persistedEnvelopeForkGraph{}
	f, block, available, _ := newColumnWaitingEnvelopeStore(t, func(g dataAvailabilityForkGraph) fork_graph.ForkGraph {
		graph.dataAvailabilityForkGraph = g
		return graph
	})
	stages := withStageTelemetry(t, f)
	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), block.Block.Slot)
	require.Empty(t, stages(), "a wait for columns is no decision")

	*available = true
	f.dataAvailableEnvelopeRetryAt.Remove(common.Hash(f.pendingEnvelopes.Keys()[0]))
	f.RetryDataAvailablePendingExecutionPayloadEnvelopes(t.Context(), block.Block.Slot)
	require.Equal(t, []string{
		"execution_payload_envelope data_availability success none",
		"execution_payload_envelope import success none",
	}, stages())
}

func TestValidatePayloadWithELRecordsTheExecutionStage(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	body := cltypes.NewBeaconBody(cfg, clparams.GloasVersion)
	body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{
		BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](0, 48),
	}}
	block := &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Body: body}}
	envelope := cltypes.NewExecutionPayloadEnvelope(cfg)
	envelope.BeaconBlockRoot = common.HexToHash("0x1234")
	envelope.Payload.Transactions = solid.NewProgressiveTransactionsSSZ()

	for _, tc := range []struct {
		name   string
		answer string
		status execution_client.PayloadStatus
		stage  string
	}{
		{name: "engine api", answer: "ACCEPTED", status: execution_client.PayloadStatusNotValidated, stage: "execution_payload_envelope execution accepted none"},
		{name: "direct", status: execution_client.PayloadStatusValidated, stage: "execution_payload_envelope execution valid none"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
			engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(ctx context.Context, _ *cltypes.Eth1Block, _ *common.Hash, _ []common.Hash, _ []hexutil.Bytes) (execution_client.PayloadStatus, error) {
					if tc.answer != "" {
						telemetry.EngineAnswered(ctx, tc.answer)
					}
					return tc.status, nil
				})
			f := &ForkChoiceStore{beaconCfg: cfg, engine: engine}
			stages := withStageTelemetry(t, f)
			f.mu.Lock()
			_, err := f.validatePayloadWithEL(t.Context(), envelope, block, envelope.BeaconBlockRoot)
			f.mu.Unlock()
			require.NoError(t, err)
			require.Equal(t, []string{tc.stage}, stages())
		})
	}
}
