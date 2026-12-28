package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/builder"
	builder_mock "github.com/erigontech/erigon/cl/beacon/builder/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
)

func summaryCount(t *testing.T, s metrics.Summary) uint64 {
	t.Helper()
	m := &dto.Metric{}
	require.NoError(t, s.Write(m))
	return m.GetSummary().GetSampleCount()
}

func summarySum(t *testing.T, s metrics.Summary) float64 {
	t.Helper()
	m := &dto.Metric{}
	require.NoError(t, s.Write(m))
	return m.GetSummary().GetSampleSum()
}

func collectedSummary(window string) metrics.Summary {
	return metrics.GetOrCreateSummary(`caplin_block_production_payload_collected_seconds{window="` + window + `"}`)
}

type slotStartClock struct {
	eth_clock.EthereumClock
	slot  uint64
	start time.Time
}

func (c slotStartClock) GetSlotTime(slot uint64) time.Time {
	if slot == c.slot {
		return c.start
	}
	return c.EthereumClock.GetSlotTime(slot)
}

type capellaProduction struct {
	h         *ApiHandler
	engine    *execution_client.MockExecutionEngine
	baseBlock *cltypes.BeaconBlock
	baseRoot  common.Hash
	postState *state.CachingBeaconState
	payload   *cltypes.Eth1Block
}

func newCapellaProduction(t *testing.T) *capellaProduction {
	t.Helper()
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return([]byte{1}, true, nil)
	return newCapellaProductionOn(t, engine)
}

func newCapellaProductionOn(t *testing.T, engine *execution_client.MockExecutionEngine) *capellaProduction {
	t.Helper()
	_, blocks, _, _, postState, h, _, _, _, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), true)
	h.engine = engine
	baseBlock := blocks[len(blocks)-1].Block
	baseRoot, err := baseBlock.HashSSZ()
	require.NoError(t, err)
	return &capellaProduction{
		h:         h,
		engine:    engine,
		baseBlock: baseBlock,
		baseRoot:  baseRoot,
		postState: postState,
		payload:   cltypes.NewEth1BlockFromExecutionHeader(postState.LatestExecutionPayloadHeader(), clparams.CapellaVersion, h.beaconChainCfg),
	}
}

func (p *capellaProduction) targetSlot() uint64 {
	return p.baseBlock.Slot + 1
}

func (p *capellaProduction) poll(payload *cltypes.Eth1Block, err error) *execution_client.MockExecutionEngineGetAssembledBlockCall {
	return p.engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.CapellaVersion).Return(payload, nil, nil, nil, err)
}

func (p *capellaProduction) prepare() {
	p.h.preparedPayload.set(p.targetSlot(), []byte{1}, p.baseRoot, time.Now().Add(-time.Second))
}

func (p *capellaProduction) prepareWithPollingOpenFor(left time.Duration) {
	p.prepare()
	due := attestationDue(p.h.beaconChainCfg, clparams.CapellaVersion)
	start := time.Now().Add(-preparedGrabOffset(due)).Add(left)
	p.h.ethClock = slotStartClock{EthereumClock: p.h.ethClock, slot: p.targetSlot(), start: start}
}

func (p *capellaProduction) produce(ctx context.Context) error {
	_, _, err := p.h.produceBeaconBody(ctx, p.baseBlock.Slot, p.baseRoot, p.postState, p.targetSlot(), common.Bytes96{0xc0}, common.Hash{})
	return err
}

func requireCollectedOnce(t *testing.T, prepared bool, window, otherWindow string) {
	t.Helper()
	collected, other := collectedSummary(window), collectedSummary(otherWindow)
	count, sum, otherCount := summaryCount(t, collected), summarySum(t, collected), summaryCount(t, other)
	p := newCapellaProduction(t)
	p.poll(p.payload, nil)
	if prepared {
		p.prepare()
	}
	slotStart := p.h.ethClock.GetSlotTime(p.targetSlot())
	sinceSlotBefore := time.Since(slotStart).Seconds()
	require.NoError(t, p.produce(t.Context()))
	sinceSlotAfter := time.Since(slotStart).Seconds()
	require.Equal(t, count+1, summaryCount(t, collected))
	require.Equal(t, otherCount, summaryCount(t, other))
	observed := summarySum(t, collected) - sum
	// The test slot started years ago, so the float64 sum keeps no sub-microsecond precision.
	const tolerance = 1e-3
	require.GreaterOrEqual(t, observed, sinceSlotBefore-tolerance, "the collection time is the seconds since the slot start")
	require.LessOrEqual(t, observed, sinceSlotAfter+tolerance, "the collection time is the seconds since the slot start")
}

func TestProduceBeaconBodyRecordsWhenTheUnpreparedPayloadWasCollected(t *testing.T) {
	requireCollectedOnce(t, false, "unprepared", "prepared")
}

func TestProduceBeaconBodyRecordsWhenThePreparedPayloadWasCollected(t *testing.T) {
	requireCollectedOnce(t, true, "prepared", "unprepared")
}

func TestProduceBeaconBodyCountsABusyPollBeforeTheCollectedPayload(t *testing.T) {
	busy := payloadPollFailures.WithLabelValues("busy")
	before, collected := busy.GetValue(), summaryCount(t, collectedSummary("prepared"))
	p := newCapellaProduction(t)
	p.prepareWithPollingOpenFor(time.Second)
	gomock.InOrder(p.poll(nil, chainreader.ErrExecutionBusy), p.poll(p.payload, nil))
	require.NoError(t, p.produce(t.Context()))
	require.Equal(t, before+1, busy.GetValue())
	require.Equal(t, collected+1, summaryCount(t, collectedSummary("prepared")))
}

func TestProduceBeaconBodyFailedProductionRecordsNoCollectionTime(t *testing.T) {
	collected := summaryCount(t, collectedSummary("unprepared"))
	p := newCapellaProduction(t)
	p.poll(nil, chainreader.ErrExecutionBusy).AnyTimes()
	require.Error(t, p.produce(t.Context()))
	require.Equal(t, collected, summaryCount(t, collectedSummary("unprepared")))
}

func TestProduceBeaconBodyForABidRequestRecordsNoProductionMetrics(t *testing.T) {
	busy := payloadPollFailures.WithLabelValues("busy")
	before, collected := busy.GetValue(), summaryCount(t, collectedSummary("prepared"))
	p := newCapellaProduction(t)
	p.prepareWithPollingOpenFor(time.Second)
	gomock.InOrder(p.poll(nil, chainreader.ErrExecutionBusy), p.poll(p.payload, nil))
	ctx := context.WithValue(t.Context(), gloasBlockProductionOptionsKey{}, &gloasBlockProductionOptions{bidRequest: true})
	require.NoError(t, p.produce(ctx))
	require.Equal(t, before, busy.GetValue())
	require.Equal(t, collected, summaryCount(t, collectedSummary("prepared")))
}

func TestPayloadPollFailureReason(t *testing.T) {
	require.Equal(t, "busy", payloadPollFailureReason(chainreader.ErrExecutionBusy))
	require.Equal(t, "other", payloadPollFailureReason(execution_client.ErrInvalidGetPayloadResponse))
}

// The minimum build time of an unprepared payload counts from the forkchoice update that starts the
// builder: a slow update must not use it up.
func TestUnpreparedPayloadBuildTimeStartsAfterTheForkchoiceUpdate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
		p := newCapellaProductionOn(t, engine)
		const updateTime = 400 * time.Millisecond
		var updatedAt, collectedAt time.Time
		engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(context.Context, common.Hash, common.Hash, common.Hash, *engine_types.PayloadAttributes, clparams.StateVersion) ([]byte, bool, error) {
				time.Sleep(updateTime)
				updatedAt = time.Now()
				return []byte{1}, true, nil
			})
		engine.EXPECT().GetAssembledBlock(gomock.Any(), []byte{1}, clparams.CapellaVersion).
			DoAndReturn(func(context.Context, []byte, clparams.StateVersion) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
				collectedAt = time.Now()
				return p.payload, nil, nil, nil, nil
			})
		// The unprepared collection deadline passes while the forkchoice update runs.
		due := attestationDue(p.h.beaconChainCfg, clparams.CapellaVersion)
		start := time.Now().Add(-due / unpreparedPayloadCollectionDivisor).Add(updateTime / 2)
		p.h.ethClock = slotStartClock{EthereumClock: p.h.ethClock, slot: p.targetSlot(), start: start}

		require.NoError(t, p.produce(t.Context()))

		require.GreaterOrEqual(t, collectedAt.Sub(updatedAt), minimumPayloadBuildTime-minPayloadPollingWindow)
	})
}

func TestBlockProductionSelectionMetrics(t *testing.T) {
	selections := metrics.GetOrCreateCounterVec("caplin_block_production_selections_total", []string{"source", "reason"})
	type selection struct{ source, reason string }
	counts := func() map[selection]float64 {
		m := make(map[selection]float64)
		for _, key := range []selection{
			{"local", "higher_value"},
			{"local", "tie"},
			{"local", "boost_factor"},
			{"local", "builder_disabled"},
			{"local", "no_bid"},
			{"local", "builder_error"},
			{"local", "invalid_bid"},
			{"builder", "higher_value"},
			{"builder", "boost_factor"},
			{"builder", "local_unavailable"},
		} {
			m[key] = selections.WithLabelValues(key.source, key.reason).GetValue()
		}
		return m
	}
	// The local fixture returns 7 wei.
	for _, tc := range []struct {
		name  string
		bid   string
		boost uint64
		want  selection
	}{
		{"local wins tie", "7", 100, selection{"local", "tie"}},
		{"local higher", "6", 100, selection{"local", "higher_value"}},
		{"tie broken by boost", "7", 101, selection{"builder", "boost_factor"}},
		{"builder still higher after discount", "20", 50, selection{"builder", "higher_value"}},
		{"higher bid declined", "1000000", 0, selection{"local", "boost_factor"}},
		{"lower bid boosted", "5", 200, selection{"builder", "boost_factor"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := counts()
			want[tc.want]++
			r := produceBlockWithBuilderAt(t, 10*time.Second, 0, tc.boost, relayHeaderForTest(t, nil, tc.bid, false))
			require.Equal(t, tc.want.source == "builder", r.block.IsBlinded())
			require.Equal(t, want, counts())
		})
	}

	for _, tc := range []struct {
		reason string
		err    error
	}{
		{"builder_disabled", nil},
		{"no_bid", builder.ErrNoContent},
		{"builder_error", context.DeadlineExceeded},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			want := counts()
			want[selection{"local", tc.reason}]++
			requireProductionUsesLocalPayload(t, func(ctrl *gomock.Controller, h *ApiHandler, _ *state.CachingBeaconState, _ uint64, _ common.Hash) {
				if tc.err != nil {
					client := relayClient(ctrl)
					client.EXPECT().GetHeader(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, tc.err)
					h.builderClient = client
				}
			})
			require.Equal(t, want, counts())
		})
	}

	invalid := relayHeaderForTest(t, nil, "999", true)
	want := counts()
	want[selection{"local", "invalid_bid"}]++
	requireProductionUsesLocalPayload(t, invalid)
	require.Equal(t, want, counts())

	busy := func(engine *execution_client.MockExecutionEngine, _ []byte, _ *cltypes.Eth1Block) {
		engine.EXPECT().ForkChoiceUpdate(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, false, chainreader.ErrExecutionBusy)
	}
	r, err := produceBlockWithBuilderAndLocalResult(t, t.Context(), 0, 100, busy, relayHeaderForTest(t, nil, "1", false))
	require.NoError(t, err)
	require.True(t, r.block.IsBlinded())
	want[selection{"builder", "local_unavailable"}]++
	require.Equal(t, want, counts())

	_, err = produceBlockWithBuilderAndLocalResult(t, t.Context(), 0, 100, busy, invalid)
	require.ErrorIs(t, err, chainreader.ErrExecutionBusy)
	require.Equal(t, want, counts())
}

func TestBlockProductionBlindedPublishMetrics(t *testing.T) {
	results := metrics.GetOrCreateCounterVec("caplin_block_production_blinded_submissions_total", []string{"result"})
	ok, failed := results.WithLabelValues("success"), results.WithLabelValues("error")
	beforeOK, beforeFailed := ok.GetValue(), failed.GetValue()
	client := builder_mock.NewMockBuilderClient(gomock.NewController(t))
	h := &ApiHandler{beaconChainCfg: &clparams.MainnetBeaconConfig, builderClient: client}
	publish := func(version clparams.StateVersion) error {
		t.Helper()
		body, err := json.Marshal(cltypes.NewSignedBlindedBeaconBlock(h.beaconChainCfg, version))
		require.NoError(t, err)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v2/beacon/blinded_blocks", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Eth-Consensus-Version", version.String())
		_, err = h.publishBlindedBlocks(req, 2)
		return err
	}

	require.Error(t, publish(clparams.AltairVersion))
	require.Equal(t, beforeOK, ok.GetValue())
	require.Equal(t, beforeFailed, failed.GetValue())

	client.EXPECT().SubmitBlindedBlocks(gomock.Any(), gomock.Any()).Return(nil, nil, nil, errors.New("relay unavailable"))
	require.ErrorContains(t, publish(clparams.FuluVersion), "relay unavailable")
	require.Equal(t, beforeFailed+1, failed.GetValue())
	require.Equal(t, beforeOK, ok.GetValue())

	// A successful call can still fail payload validation after submission.
	client.EXPECT().SubmitBlindedBlocks(gomock.Any(), gomock.Any()).Return(nil, nil, nil, nil)
	require.ErrorContains(t, publish(clparams.ElectraVersion), "builder returned nil execution payload")
	require.Equal(t, beforeOK+1, ok.GetValue())
	require.Equal(t, beforeFailed+1, failed.GetValue())
}
