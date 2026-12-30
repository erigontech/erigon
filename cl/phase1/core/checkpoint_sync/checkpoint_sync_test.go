package checkpoint_sync

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/db/datadir"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

// newMockHttpServer creates a mock HTTP server that encodes and returns the expected state
func newMockHttpServer(expectedState *state.CachingBeaconState, sent *bool) *httptest.Server {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enc, err := expectedState.EncodeSSZ(nil)
		if err != nil {
			http.Error(w, fmt.Sprintf("could not encode state: %s", err), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, err = w.Write(enc)
		if err != nil {
			http.Error(w, fmt.Sprintf("could not write encoded state: %s", err), http.StatusInternalServerError)
			return
		}
		*sent = true
	}))
	return mockServer
}

func TestRemoteCheckpointSyncChecksStateVersion(t *testing.T) {
	fixture := tests.GetGloasFixture("empty_epoch_transition", false, 0)
	encoded, err := fixture.PreState.EncodeSSZ(nil)
	require.NoError(t, err)
	for _, tc := range []struct {
		name   string
		header string
		pq     bool
	}{
		{name: "no header", pq: true},
		{name: "gloas header at PQ", header: "gloas", pq: true},
		{name: "glamsterdam header at PQ", header: "glamsterdam", pq: true},
		{name: "gloas", header: "gloas"},
		{name: "glamsterdam", header: "glamsterdam"},
		{name: "pq", header: "pq"},
		{name: "PQ", header: "PQ"},
		{name: "eip8483", header: "eip8483"},
		{name: "unknown-fork", header: "unknown-fork"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc(beaconStatePath, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/octet-stream")
				if tc.header != "" {
					w.Header().Set("Eth-Consensus-Version", tc.header)
				}
				_, _ = w.Write(encoded)
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			setCheckpointURLs(t, server.URL)

			cfg := *fixture.Config
			if tc.pq {
				cfg.HezeForkEpoch, cfg.PQForkEpoch = 0, 0
				require.Equal(t, clparams.PQVersion, cfg.GetCurrentStateVersion(fixture.PreState.Slot()/cfg.SlotsPerEpoch))
			}
			syncer := NewRemoteCheckpointSync(&cfg, chainspec.MainnetChainID, fixture.PreState.GenesisValidatorsRoot())
			got, err := syncer.GetLatestBeaconState(t.Context())
			switch {
			case tc.pq:
				require.EqualError(t, err, fmt.Sprintf("checkpoint sync decode failed unknown state version %d", clparams.PQVersion))
				require.Nil(t, got)
			case tc.header == "gloas" || tc.header == "glamsterdam":
				require.NoError(t, err)
				assertSameRoot(t, fixture.PreState, got)
			default:
				require.ErrorContains(t, err, "unsupported fork version")
				require.Nil(t, got)
			}
		})
	}
}

func TestCheckpointEnvelopeRejectsConfiguredRequestLimit(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxBuilderDepositRequestsPerPayload = 1
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&cfg)}
	envelope.Message.ExecutionRequests.BuilderDeposits.Append(&solid.BuilderDepositRequest{})
	envelope.Message.ExecutionRequests.BuilderDeposits.Append(&solid.BuilderDepositRequest{})
	encoded, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(encoded)
	}))
	defer server.Close()

	syncer := &RemoteCheckpointSync{beaconConfig: &cfg, net: chainspec.MainnetChainID, timeout: CheckpointHttpTimeout}
	_, err = syncer.fetchEnvelope(context.Background(), server.URL+"/eth/v2/debug/beacon/states/finalized", common.Hash{1})
	require.ErrorContains(t, err, "list too big")
}

// newMockFailingHttpServer creates a mock HTTP server that always fails with 500 so remote
// checkpoint sync returns a non-cancel error and the resume logic falls back to disk.
func newMockFailingHttpServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
}

// setCheckpointURLs points remote checkpoint sync at urls and restores the previous value when the
// test finishes, so tests mutating this package-level global do not leak into each other.
func setCheckpointURLs(t *testing.T, urls ...string) {
	t.Helper()
	prev := clparams.ConfigurableCheckpointsURLs
	t.Cleanup(func() { clparams.ConfigurableCheckpointsURLs = prev })
	clparams.ConfigurableCheckpointsURLs = urls
}

func TestRemoteCheckpointSyncEnabled(t *testing.T) {
	tests := []struct {
		name   string
		config clparams.CaplinConfig
		urls   []string
		want   bool
	}{
		{name: "mainnet defaults", want: true},
		{name: "disabled", config: clparams.CaplinConfig{DisabledCheckpointSync: true}, want: false},
		{name: "devnet without custom URL", config: clparams.CaplinConfig{CustomConfigPath: "devnet.yaml"}, want: false},
		{name: "devnet with custom URL", config: clparams.CaplinConfig{CustomConfigPath: "devnet.yaml"}, urls: []string{"https://checkpoint.example"}, want: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			setCheckpointURLs(t, test.urls...)
			require.Equal(t, test.want, RemoteCheckpointSyncEnabled(test.config))
		})
	}
}

// newMockSlowHttpServer creates a mock HTTP server that never responds and exits gracefully when context is cancelled
func newMockSlowHttpServer(ctx context.Context) *httptest.Server {
	mockSlowServer := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		<-ctx.Done()
	}))
	return mockSlowServer
}

func TestRemoteCheckpointSync(t *testing.T) {
	// Create a mock HTTP server always returning the passed expected state
	_, expectedState, _ := tests.GetPhase0Random()
	rec := false
	mockServer := newMockHttpServer(expectedState, &rec)
	defer mockServer.Close()

	// Only 1 OK HTTP server, so we must get the expected state
	setCheckpointURLs(t, mockServer.URL)
	syncer := NewRemoteCheckpointSync(&clparams.MainnetBeaconConfig, chainspec.MainnetChainID, expectedState.GenesisValidatorsRoot())
	actualState, err := syncer.GetLatestBeaconState(context.Background())
	assert.True(t, rec)
	require.NoError(t, err)
	require.NotNil(t, actualState)

	// Compare the roots of the states
	expectedRoot, err := expectedState.HashSSZ()
	require.NoError(t, err)
	actualRoot, err := actualState.HashSSZ()
	require.NoError(t, err)
	assert.Equal(t, expectedRoot, actualRoot)
}

func TestRemoteCheckpointSyncTimeout(t *testing.T) {
	// Create a mock for very slow HTTP server
	ctx, cancel := context.WithCancel(context.Background())
	mockSlowServer := newMockSlowHttpServer(ctx)
	defer mockSlowServer.Close()
	defer cancel()

	// Only slow HTTP servers, so we must get a timeout
	setCheckpointURLs(t, mockSlowServer.URL, mockSlowServer.URL, mockSlowServer.URL)
	syncer := &RemoteCheckpointSync{beaconConfig: &clparams.MainnetBeaconConfig, net: chainspec.MainnetChainID, timeout: 50 * time.Millisecond}
	currentState, err := syncer.GetLatestBeaconState(ctx)
	require.Nil(t, currentState)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestRemoteCheckpointSyncCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	setCheckpointURLs(t, "http://127.0.0.1:1")
	syncer := NewRemoteCheckpointSync(&clparams.MainnetBeaconConfig, chainspec.MainnetChainID, common.Hash{})
	currentState, err := syncer.GetLatestBeaconState(ctx)

	require.Nil(t, currentState)
	require.ErrorIs(t, err, context.Canceled)
}

func TestRemoteCheckpointSyncPossiblyAfterTimeout(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	// Create a mock for very slow HTTP server
	ctx, cancel := context.WithCancel(context.Background())
	mockSlowServer := newMockSlowHttpServer(ctx)
	defer mockSlowServer.Close()
	defer cancel()

	// Create a mock HTTP server always returning the passed expected state
	_, expectedState, _ := tests.GetPhase0Random()
	rec := false
	mockServer := newMockHttpServer(expectedState, &rec)
	defer mockServer.Close()

	// 3 slow + 1 OK HTTP servers, so we may get some timeout(s) with probability 0.75 but will eventually succeed
	setCheckpointURLs(t, mockSlowServer.URL, mockSlowServer.URL, mockSlowServer.URL, mockServer.URL)
	syncer := &RemoteCheckpointSync{beaconConfig: &clparams.MainnetBeaconConfig, net: chainspec.MainnetChainID, timeout: time.Second, expectedRoot: expectedState.GenesisValidatorsRoot()}
	actualState, err := syncer.GetLatestBeaconState(ctx)
	assert.True(t, rec)
	require.NoError(t, err)
	require.NotNil(t, actualState)

	// Compare the roots of the states
	expectedRoot, err := expectedState.HashSSZ()
	require.NoError(t, err)
	actualRoot, err := actualState.HashSSZ()
	require.NoError(t, err)
	assert.Equal(t, expectedRoot, actualRoot)
}

// A fresh datadir has no local finalized state to fall back on, so one
// transient failure on the only configured endpoint must not be the end of
// checkpoint sync.
func TestRemoteCheckpointSyncRetriesTransientFailure(t *testing.T) {
	_, expectedState, _ := tests.GetPhase0Random()
	enc, err := expectedState.EncodeSSZ(nil)
	require.NoError(t, err)

	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(enc)
	}))
	defer server.Close()

	setCheckpointURLs(t, server.URL)
	syncer := NewRemoteCheckpointSync(&clparams.MainnetBeaconConfig, chainspec.MainnetChainID, expectedState.GenesisValidatorsRoot())
	actualState, err := syncer.GetLatestBeaconState(context.Background())
	require.NoError(t, err)
	require.NotNil(t, actualState)
	require.Equal(t, int32(2), calls.Load())
}

// A checkpoint state is hundreds of megabytes, so a transfer that keeps
// delivering bytes must not be cut off for outlasting a single bound. Only a
// stall is a failure.
func TestRemoteCheckpointSyncAcceptsSlowButSteadyTransfer(t *testing.T) {
	_, expectedState, _ := tests.GetPhase0Random()
	enc, err := expectedState.EncodeSSZ(nil)
	require.NoError(t, err)

	const chunks = 10
	const chunkGap = 60 * time.Millisecond
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		chunkSize := (len(enc) + chunks - 1) / chunks
		for off := 0; off < len(enc); off += chunkSize {
			if _, err := w.Write(enc[off:min(off+chunkSize, len(enc))]); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			time.Sleep(chunkGap)
		}
	}))
	defer server.Close()

	setCheckpointURLs(t, server.URL)
	// Every gap is well inside the bound, but the transfer as a whole outlasts
	// it several times over.
	syncer := &RemoteCheckpointSync{
		beaconConfig: &clparams.MainnetBeaconConfig,
		net:          chainspec.MainnetChainID,
		timeout:      200 * time.Millisecond,
		retryBackoff: time.Millisecond,
		expectedRoot: expectedState.GenesisValidatorsRoot(),
	}
	actualState, err := syncer.GetLatestBeaconState(context.Background())
	require.NoError(t, err)
	require.NotNil(t, actualState)
}

func newCheckpointEndpoint(t *testing.T, finalityBody string, stateHandler http.HandlerFunc) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc(beaconStatePath, stateHandler)
	if finalityBody != "" {
		mux.HandleFunc("/eth/v1/beacon/states/finalized/finality_checkpoints", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, finalityBody)
		})
	}
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server.URL + beaconStatePath
}

func finalizedAt(epoch uint64) string {
	return fmt.Sprintf(`{"data":{"finalized":{"epoch":"%d","root":"0x00"}}}`, epoch)
}

func TestRemoteCheckpointSyncTriesEndpointsFreshestFirst(t *testing.T) {
	var mu sync.Mutex
	var tried []string
	failState := func(name string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			tried = append(tried, name)
			mu.Unlock()
			http.Error(w, "boom", http.StatusInternalServerError)
		}
	}
	setCheckpointURLs(t,
		newCheckpointEndpoint(t, "", failState("failed")),
		newCheckpointEndpoint(t, finalizedAt(10), failState("stale")),
		newCheckpointEndpoint(t, finalizedAt(20), failState("fresh")),
	)

	syncer := &RemoteCheckpointSync{
		beaconConfig: &clparams.MainnetBeaconConfig,
		net:          chainspec.MainnetChainID,
		timeout:      CheckpointHttpTimeout,
		retryBackoff: time.Millisecond,
	}
	var want []string
	for range checkpointSyncAttempts {
		want = append(want, "fresh", "stale", "failed")
	}
	for range 8 {
		tried = nil
		_, err := syncer.GetLatestBeaconState(t.Context())
		require.ErrorContains(t, err, "bad status code 500")
		require.Equal(t, want, tried, "every pass walks the list freshest first")
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCheckpointProbeTimeout(t *testing.T) {
	transport := http.DefaultClient.Transport
	t.Cleanup(func() { http.DefaultClient.Transport = transport })
	http.DefaultClient.Transport = roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	})
	for _, tc := range []struct{ timeout, want time.Duration }{
		{CheckpointHttpTimeout, 10 * time.Second},
		{time.Second, time.Second},
	} {
		synctest.Test(t, func(t *testing.T) {
			syncer := &RemoteCheckpointSync{beaconConfig: &clparams.MainnetBeaconConfig, timeout: tc.timeout}
			start := time.Now()
			_, err := syncer.fetchFinalizedEpoch(t.Context(), "http://checkpoint.example")
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Equal(t, tc.want, time.Since(start))
		})
	}
}

func TestRemoteCheckpointSyncChecksServedEpoch(t *testing.T) {
	_, st, _ := tests.GetPhase0Random()
	st.ResetCurrentEpochAttestations()
	st.ResetPreviousEpochAttestations()
	cfg := st.BeaconConfig()
	for _, tc := range []struct {
		name         string
		firstEpoch   uint64
		secondProbe  string
		secondEpoch  uint64
		wantEpoch    uint64
		wantRequests int32
	}{
		{"stale first", 5, finalizedAt(10), 10, 10, 2},
		{"equal to probe", 20, finalizedAt(10), 10, 20, 1},
		{"above probe", 22, finalizedAt(10), 10, 22, 1},
		{"failed second probe", 5, "", 10, 10, 2},
		{"both stale", 5, finalizedAt(10), 8, 8, 2},
		{"first stale but newer", 15, finalizedAt(10), 10, 15, 2},
		{"both stale and first newer", 15, finalizedAt(10), 8, 15, 2},
		{"first in the future", 1 << 40, finalizedAt(10), 10, 10, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			endpoint := func(probe string, epoch uint64) string {
				require.NoError(t, st.SetSlot(epoch*cfg.SlotsPerEpoch))
				body, err := st.EncodeSSZ(nil)
				require.NoError(t, err)
				return newCheckpointEndpoint(t, probe, func(w http.ResponseWriter, _ *http.Request) {
					requests.Add(1)
					w.Header().Set("Content-Type", "application/octet-stream")
					w.Header().Set("Eth-Consensus-Version", st.Version().String())
					_, _ = w.Write(body)
				})
			}
			setCheckpointURLs(t, endpoint(finalizedAt(20), tc.firstEpoch), endpoint(tc.secondProbe, tc.secondEpoch))
			syncer := NewRemoteCheckpointSync(cfg, chainspec.MainnetChainID, st.GenesisValidatorsRoot())
			got, err := syncer.GetLatestBeaconState(t.Context())
			require.NoError(t, err)
			require.Equal(t, tc.wantEpoch, got.Slot()/cfg.SlotsPerEpoch)
			require.Equal(t, tc.wantRequests, requests.Load())
		})
	}
}

func TestRemoteCheckpointSyncAcceptsStateAtCurrentSlot(t *testing.T) {
	_, st, _ := tests.GetPhase0Random()
	st.SetGenesisTime(uint64(time.Now().Unix()) - st.Slot()*st.BeaconConfig().SecondsPerSlot)
	var sent bool
	server := newMockHttpServer(st, &sent)
	defer server.Close()
	setCheckpointURLs(t, server.URL)
	got, err := NewRemoteCheckpointSync(st.BeaconConfig(), chainspec.MainnetChainID, st.GenesisValidatorsRoot()).GetLatestBeaconState(t.Context())
	require.NoError(t, err)
	require.Equal(t, st.Slot(), got.Slot())
}

func TestRemoteCheckpointSyncProbeKeepsURLQuery(t *testing.T) {
	for _, tc := range []struct{ prefix, suffix string }{{"", ""}, {"/eth/hoodi", ""}, {"", "/"}} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != tc.prefix+"/eth/v1/beacon/states/finalized/finality_checkpoints" || r.URL.Query().Get("key") != "x" {
				http.NotFound(w, r)
				return
			}
			_, _ = io.WriteString(w, finalizedAt(7))
		}))
		t.Cleanup(server.Close)

		syncer := &RemoteCheckpointSync{beaconConfig: &clparams.MainnetBeaconConfig, timeout: time.Second}
		epoch, err := syncer.fetchFinalizedEpoch(t.Context(), server.URL+tc.prefix+beaconStatePath+tc.suffix+"?key=x")
		require.NoError(t, err)
		require.Equal(t, uint64(7), epoch)
	}
}

func TestRemoteCheckpointSyncEnvelopeKeepsURLQuery(t *testing.T) {
	for _, prefix := range []string{"", "/eth/hoodi"} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != prefix+"/eth/v1/beacon/execution_payload_envelopes/"+(common.Hash{1}).Hex() || r.URL.Query().Get("key") != "a/b" {
				http.NotFound(w, r)
				return
			}
			http.Error(w, "boom", http.StatusInternalServerError)
		}))
		t.Cleanup(server.Close)

		syncer := &RemoteCheckpointSync{beaconConfig: &clparams.MainnetBeaconConfig, timeout: time.Second}
		_, err := syncer.fetchEnvelope(t.Context(), server.URL+prefix+beaconStatePath+"?key=a/b", common.Hash{1})
		require.ErrorContains(t, err, "status 500")
	}
}

func TestRemoteCheckpointSyncProbeRejectsMissingEpoch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{}`)
	}))
	t.Cleanup(server.Close)

	syncer := &RemoteCheckpointSync{beaconConfig: &clparams.MainnetBeaconConfig, timeout: time.Second}
	_, err := syncer.fetchFinalizedEpoch(t.Context(), server.URL+beaconStatePath)
	require.ErrorContains(t, err, "no valid finalized epoch")
}

func TestNormalizeCheckpointURL(t *testing.T) {
	tests := []struct {
		input, want string
	}{
		{"https://checkpoint-sync.example.io", "https://checkpoint-sync.example.io/eth/v2/debug/beacon/states/finalized"},
		{"https://checkpoint-sync.example.io/", "https://checkpoint-sync.example.io/eth/v2/debug/beacon/states/finalized"},
		{"https://checkpoint-sync.example.io/eth/v2/debug/beacon/states/finalized", "https://checkpoint-sync.example.io/eth/v2/debug/beacon/states/finalized"},
		{"https://example.io/eth/v2/debug/beacon/states/head", "https://example.io/eth/v2/debug/beacon/states/head"},
	}
	for _, tt := range tests {
		got := normalizeCheckpointURL(tt.input)
		assert.Equal(t, tt.want, got, "normalizeCheckpointURL(%q)", tt.input)
	}
}

func TestRemoteCheckpointSyncFetchEnvelopeUsesStandardPath(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&cfg)}
	encoded, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)
	for _, query := range []string{"", "?api_key=abc"} {
		t.Run("query="+query, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.RequestURI() != "/eth/v1/beacon/execution_payload_envelopes/"+(common.Hash{1}).Hex()+query {
					http.NotFound(w, r)
					return
				}
				_, _ = w.Write(encoded)
			}))
			t.Cleanup(server.Close)

			syncer := &RemoteCheckpointSync{beaconConfig: &cfg, timeout: time.Second}
			got, err := syncer.fetchEnvelope(t.Context(), server.URL+"/eth/v2/debug/beacon/states/finalized"+query, common.Hash{1})
			require.NoError(t, err)
			require.NotNil(t, got)
		})
	}
}

func TestFetchAnchorEnvelopeSkipsDefaultEndpoints(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	encoded, err := (&cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&cfg)}).EncodeSSZ(nil)
	require.NoError(t, err)
	newServer := func(requests *int) *httptest.Server {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			*requests++
			_, _ = w.Write(encoded)
		}))
		t.Cleanup(server.Close)
		return server
	}

	for _, tc := range []struct {
		name   string
		custom bool
	}{
		{name: "no custom URL"},
		{name: "custom URL", custom: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var defaultRequests, customRequests int
			net := clparams.NetworkType(chainspec.MainnetChainID)
			prev := clparams.CheckpointSyncEndpoints[net]
			t.Cleanup(func() { clparams.CheckpointSyncEndpoints[net] = prev })
			clparams.CheckpointSyncEndpoints[net] = []string{newServer(&defaultRequests).URL + beaconStatePath}
			setCheckpointURLs(t)
			if tc.custom {
				setCheckpointURLs(t, newServer(&customRequests).URL)
			}

			accept := func(*cltypes.SignedExecutionPayloadEnvelope) error { return nil }
			got := FetchAnchorEnvelope(t.Context(), &cfg, clparams.CaplinConfig{NetworkId: net}, common.Hash{1}, accept)

			require.Zero(t, defaultRequests)
			require.Equal(t, tc.custom, got != nil)
			require.Equal(t, tc.custom, customRequests == 1)
		})
	}
}

func TestFetchAnchorEnvelopeTriesNextURL(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	root := common.Hash{1}
	encode := func(blockRoot common.Hash) []byte {
		t.Helper()
		envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&cfg)}
		envelope.Message.BeaconBlockRoot = blockRoot
		encoded, err := envelope.EncodeSSZ(nil)
		require.NoError(t, err)
		return encoded
	}
	validate := func(envelope *cltypes.SignedExecutionPayloadEnvelope) error {
		if envelope.Message.BeaconBlockRoot != root {
			return errors.New("wrong root")
		}
		return nil
	}
	other, wanted := encode(common.Hash{2}), encode(root)
	notFound := func(w http.ResponseWriter) { w.WriteHeader(http.StatusNotFound) }
	rejected := func(w http.ResponseWriter) { _, _ = w.Write(other) }
	accepted := func(w http.ResponseWriter) { _, _ = w.Write(wanted) }

	for _, tc := range []struct {
		name    string
		answers []func(http.ResponseWriter)
		found   bool
	}{
		{name: "not found", answers: []func(http.ResponseWriter){notFound, accepted}, found: true},
		{name: "rejected", answers: []func(http.ResponseWriter){rejected, accepted}, found: true},
		{name: "every URL fails", answers: []func(http.ResponseWriter){notFound, rejected}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var paths []string
			var hits [2]int
			var servers [2]*httptest.Server
			for i := range servers {
				servers[i] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					defer mu.Unlock()
					hits[i]++
					paths = append(paths, r.URL.Path)
					tc.answers[(len(paths)-1)%len(tc.answers)](w)
				}))
				t.Cleanup(servers[i].Close)
			}
			// The URLs are shuffled, so the answers follow the request order.
			setCheckpointURLs(t, servers[0].URL, servers[1].URL)
			syncer := &RemoteCheckpointSync{beaconConfig: &cfg, timeout: time.Second}

			got := syncer.FetchAnchorEnvelope(t.Context(), root, validate)
			for _, server := range servers {
				server.Close()
			}

			path := "/eth/v1/beacon/execution_payload_envelopes/" + root.Hex()
			require.Equal(t, []string{path, path}, paths)
			require.Equal(t, [2]int{1, 1}, hits)
			require.Equal(t, tc.found, got != nil)
			if tc.found {
				require.Equal(t, root, got.Message.BeaconBlockRoot)
			}
		})
	}
}

func TestRemoteCheckpointSyncRejectsOversizedEnvelopeResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(make([]byte, clparams.MaxChunkSize+1))
	}))
	defer server.Close()
	syncer := &RemoteCheckpointSync{beaconConfig: &clparams.MainnetBeaconConfig, net: chainspec.MainnetChainID, timeout: time.Second}

	_, err := syncer.fetchEnvelope(context.Background(), server.URL+beaconStatePath, common.Hash{1})
	require.ErrorContains(t, err, "too large")
}

func TestRemoteCheckpointSyncRejectsUnsupportedEnvelopeVersions(t *testing.T) {
	envelope := &cltypes.SignedExecutionPayloadEnvelope{
		Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig),
	}
	encoded, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)
	for _, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.PQVersion} {
		t.Run(version.String(), func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("/eth/v1/beacon/execution_payload_envelopes/"+common.Hash{1}.Hex(), func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Eth-Consensus-Version", version.String())
				_, _ = w.Write(encoded)
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			syncer := &RemoteCheckpointSync{beaconConfig: &clparams.MainnetBeaconConfig, net: chainspec.MainnetChainID, timeout: time.Second}

			got, err := syncer.fetchEnvelope(t.Context(), server.URL+beaconStatePath, common.Hash{1})
			if version == clparams.FuluVersion {
				require.EqualError(t, err, "anchor envelope consensus version: execution payload envelope consensus version fulu predates Gloas")
			} else {
				require.EqualError(t, err, fmt.Sprintf("anchor envelope consensus version: unsupported fork version %s", version))
			}
			require.Nil(t, got)
		})
	}
}

func TestRemoteCheckpointSyncRejectsHTML(t *testing.T) {
	mockHTMLServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, `<!doctype html><html><head><meta charset="utf-8"/></head></html>`)
	}))
	defer mockHTMLServer.Close()

	setCheckpointURLs(t, mockHTMLServer.URL+beaconStatePath)
	syncer := NewRemoteCheckpointSync(&clparams.MainnetBeaconConfig, chainspec.MainnetChainID, common.Hash{})
	st, err := syncer.GetLatestBeaconState(context.Background())
	require.Nil(t, st)
	require.Error(t, err)
	require.Contains(t, err.Error(), "unexpected content-type")
}

func TestLocalCheckpointSyncFromFinalizedFile(t *testing.T) {
	_, st, _ := tests.GetPhase0Random()
	f := afero.NewMemMapFs()
	enc, err := st.EncodeSSZ(nil)
	require.NoError(t, err)
	enc = utils.CompressSnappy(enc)
	require.NoError(t, afero.WriteFile(f, clparams.LatestFinalizedStateFileName, enc, 0o644))

	genesisState, err := st.Copy()
	require.NoError(t, err)
	require.NoError(t, genesisState.AddEth1DataVote(cltypes.NewEth1Data())) // Add some data to the genesis state so that it is different from the state read from the file

	syncer := NewLocalCheckpointSyncer(genesisState, f)
	state, err := syncer.GetLatestBeaconState(context.Background())
	require.NoError(t, err)
	require.NotNil(t, state)
	// Compare the roots of the states
	haveRoot, err := st.HashSSZ()
	require.NoError(t, err)
	wantRoot, err := state.HashSSZ()
	require.NoError(t, err)

	assert.Equal(t, wantRoot, haveRoot)
}

func TestReadLocalFinalizedState_RoundTrip(t *testing.T) {
	_, st, _ := tests.GetPhase0Random()
	dirs := datadir.New(t.TempDir())

	enc, err := st.EncodeSSZ(nil)
	require.NoError(t, err)
	enc = utils.CompressSnappy(enc)
	statePath := filepath.Join(dirs.CaplinLatest, clparams.LatestFinalizedStateFileName)
	require.NoError(t, os.WriteFile(statePath, enc, 0o644))

	got, err := ReadLocalFinalizedState(dirs, &clparams.MainnetBeaconConfig, st.GenesisValidatorsRoot())
	require.NoError(t, err)
	require.NotNil(t, got)

	wantRoot, err := st.HashSSZ()
	require.NoError(t, err)
	gotRoot, err := got.HashSSZ()
	require.NoError(t, err)
	assert.Equal(t, wantRoot, gotRoot)

	foreign := st.GenesisValidatorsRoot()
	foreign[0] ^= 1
	got, err = ReadLocalFinalizedState(dirs, &clparams.MainnetBeaconConfig, foreign)
	requireCheckpointMismatch(t, got, err)
}

func TestReadLocalFinalizedState_Absent(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	got, err := ReadLocalFinalizedState(dirs, &clparams.MainnetBeaconConfig, common.Hash{})
	require.Error(t, err)
	require.Nil(t, got)
}

func TestStateWithinResumeHorizon(t *testing.T) {
	const (
		genesisTime    = uint64(1_000_000)
		secondsPerSlot = uint64(12)
		horizonSlots   = uint64(100)
	)
	// slotToNow returns a now-unix at which the current slot equals wantCurrentSlot.
	slotToNow := func(wantCurrentSlot uint64) uint64 {
		return genesisTime + wantCurrentSlot*secondsPerSlot
	}

	tests := []struct {
		name           string
		localSlot      uint64
		nowUnix        uint64
		secondsPerSlot uint64
		want           bool
	}{
		{"equal", 500, slotToNow(500), secondsPerSlot, true},
		{"one-behind", 499, slotToNow(500), secondsPerSlot, true},
		{"exactly-at-horizon", 400, slotToNow(500), secondsPerSlot, true},
		{"just-beyond", 399, slotToNow(500), secondsPerSlot, false},
		{"far-beyond", 100, slotToNow(500), secondsPerSlot, false},
		{"local-ahead", 600, slotToNow(500), secondsPerSlot, true},
		{"now-before-genesis", 500, genesisTime - 1, secondsPerSlot, true},
		{"zero-seconds-per-slot", 100, slotToNow(500), 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := stateWithinResumeHorizon(tt.localSlot, genesisTime, tt.nowUnix, tt.secondsPerSlot, horizonSlots)
			assert.Equal(t, tt.want, got)
		})
	}
}

func setupResumeScaffold(t *testing.T) (datadir.Dirs, *state.CachingBeaconState, *state.CachingBeaconState) {
	t.Helper()
	_, base, _ := tests.GetPhase0Random()
	dirs := datadir.New(t.TempDir())

	genesisState, err := base.Copy()
	require.NoError(t, err)

	finalized, err := base.Copy()
	require.NoError(t, err)
	return dirs, finalized, genesisState
}

func writeFinalizedStateForTest(t *testing.T, dirs datadir.Dirs, st *state.CachingBeaconState) {
	t.Helper()
	enc, err := st.EncodeSSZ(nil)
	require.NoError(t, err)
	path := filepath.Join(dirs.CaplinLatest, clparams.LatestFinalizedStateFileName)
	require.NoError(t, os.WriteFile(path, utils.CompressSnappy(enc), 0o644))
}

func makeFresh(st *state.CachingBeaconState) {
	st.SetGenesisTime(uint64(time.Now().Unix()) - st.Slot()*clparams.MainnetBeaconConfig.SecondsPerSlot)
}

func distinctRemoteState(t *testing.T, base *state.CachingBeaconState) *state.CachingBeaconState {
	t.Helper()
	remote, err := base.Copy()
	require.NoError(t, err)
	require.NoError(t, remote.AddEth1DataVote(cltypes.NewEth1Data()))
	return remote
}

func assertSameRoot(t *testing.T, want, got *state.CachingBeaconState) {
	t.Helper()
	wantRoot, err := want.HashSSZ()
	require.NoError(t, err)
	gotRoot, err := got.HashSSZ()
	require.NoError(t, err)
	assert.Equal(t, wantRoot, gotRoot)
}

func TestResumeFromFreshFinalizedStateSkipsRemote(t *testing.T) {
	dirs, finalized, genesisState := setupResumeScaffold(t)
	makeFresh(finalized)
	writeFinalizedStateForTest(t, dirs, finalized)

	sent := false
	mockServer := newMockHttpServer(distinctRemoteState(t, finalized), &sent)
	defer mockServer.Close()
	setCheckpointURLs(t, mockServer.URL)

	caplinConfig := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}
	got, err := ReadOrFetchLatestBeaconState(context.Background(), dirs, &clparams.MainnetBeaconConfig, caplinConfig, genesisState)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.False(t, sent, "remote checkpoint sync must not be hit when a fresh local finalized state is present")
	assertSameRoot(t, finalized, got)
}

func TestStaleFinalizedStateFetchesRemote(t *testing.T) {
	dirs, finalized, genesisState := setupResumeScaffold(t)
	cfg := &clparams.MainnetBeaconConfig
	staleGap := cfg.MinEpochsForBlobSidecarsRequests*cfg.SlotsPerEpoch + 10_000
	finalized.SetGenesisTime(uint64(time.Now().Unix()) - (finalized.Slot()+staleGap)*cfg.SecondsPerSlot)
	writeFinalizedStateForTest(t, dirs, finalized)

	remoteState := distinctRemoteState(t, finalized)
	sent := false
	mockServer := newMockHttpServer(remoteState, &sent)
	defer mockServer.Close()
	setCheckpointURLs(t, mockServer.URL)

	caplinConfig := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}
	got, err := ReadOrFetchLatestBeaconState(context.Background(), dirs, cfg, caplinConfig, genesisState)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.True(t, sent, "a finalized state beyond the resume horizon must fall through to remote")
	assertSameRoot(t, remoteState, got)
}

func TestAbsentFinalizedStateFetchesRemote(t *testing.T) {
	dirs, finalized, genesisState := setupResumeScaffold(t)
	// Deliberately do NOT write the finalized state file.

	remoteState := distinctRemoteState(t, finalized)
	sent := false
	mockServer := newMockHttpServer(remoteState, &sent)
	defer mockServer.Close()
	setCheckpointURLs(t, mockServer.URL)

	caplinConfig := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}
	got, err := ReadOrFetchLatestBeaconState(context.Background(), dirs, &clparams.MainnetBeaconConfig, caplinConfig, genesisState)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.True(t, sent, "with no local finalized state, checkpoint sync must fetch remote (today's behavior)")
	assertSameRoot(t, remoteState, got)
}

// When remote sync is unreachable, a stale-but-same-network finalized state is still adopted as a
// last-resort anchor (the primary path rejected it as stale, but a same-network anchor beats a
// hard start failure).
func TestRemoteFailureFallsBackToStaleLocalFinalizedState(t *testing.T) {
	dirs, finalized, genesisState := setupResumeScaffold(t)
	cfg := &clparams.MainnetBeaconConfig
	staleGap := cfg.MinEpochsForBlobSidecarsRequests*cfg.SlotsPerEpoch + 10_000
	finalized.SetGenesisTime(uint64(time.Now().Unix()) - (finalized.Slot()+staleGap)*cfg.SecondsPerSlot)
	writeFinalizedStateForTest(t, dirs, finalized)

	mockServer := newMockFailingHttpServer()
	defer mockServer.Close()
	setCheckpointURLs(t, mockServer.URL)

	caplinConfig := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}
	got, err := ReadOrFetchLatestBeaconState(context.Background(), dirs, cfg, caplinConfig, genesisState)
	require.NoError(t, err)
	require.NotNil(t, got)
	assertSameRoot(t, finalized, got)
}

// When remote sync is unreachable and there is no local finalized state, both failures are wrapped
// into the returned error.
func TestRemoteFailureWithNoLocalStateErrors(t *testing.T) {
	dirs, _, genesisState := setupResumeScaffold(t)

	mockServer := newMockFailingHttpServer()
	defer mockServer.Close()
	setCheckpointURLs(t, mockServer.URL)

	caplinConfig := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}
	got, err := ReadOrFetchLatestBeaconState(context.Background(), dirs, &clparams.MainnetBeaconConfig, caplinConfig, genesisState)
	require.Error(t, err)
	require.Nil(t, got)
}

func TestResumeHorizonHonorsAndClampsConfig(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	retention := cfg.MinEpochsForBlobSidecarsRequests * cfg.SlotsPerEpoch

	assert.Equal(t, retention, resolveResumeHorizonSlots(cfg, 0, 0), "0 resolves to the sidecar-retention window")
	assert.Equal(t, uint64(10)*cfg.SlotsPerEpoch, resolveResumeHorizonSlots(cfg, 10, 0), "a value below the window is honored")
	assert.Equal(t, retention, resolveResumeHorizonSlots(cfg, cfg.MinEpochsForBlobSidecarsRequests+1000, 0), "a value above the window is clamped down")

	// The retention window is selected by the anchor's fork: blob sidecars pre-Fulu, data-column
	// sidecars Fulu+. Use a config whose two retention values differ so the branch is observable
	// (they are equal on mainnet).
	fuluCfg := clparams.MainnetBeaconConfig
	fuluCfg.MinEpochsForBlobSidecarsRequests = 4096
	fuluCfg.MinEpochsForDataColumnSidecarsRequests = 8192
	fuluEpoch := fuluCfg.FuluForkEpoch
	assert.Equal(t, fuluCfg.MinEpochsForBlobSidecarsRequests*fuluCfg.SlotsPerEpoch,
		resolveResumeHorizonSlots(&fuluCfg, 0, fuluEpoch-1), "pre-Fulu uses the blob-retention window")
	assert.Equal(t, fuluCfg.MinEpochsForDataColumnSidecarsRequests*fuluCfg.SlotsPerEpoch,
		resolveResumeHorizonSlots(&fuluCfg, 0, fuluEpoch), "Fulu+ uses the data-column-retention window")

	// An epochs-to-slots conversion before the clamp overflows uint64 and wraps to a tiny horizon.
	for _, epochs := range []uint64{1 << 59, math.MaxUint64} {
		assert.Equal(t, retention, resolveResumeHorizonSlots(cfg, epochs, 0),
			"an overflowing value clamps to the window, epochs=%d", epochs)
	}
}

func TestLocalCheckpointSyncRejectsForeignNetworkFile(t *testing.T) {
	_, foreign, _ := tests.GetPhase0Random()
	foreign.SetGenesisValidatorsRoot(common.Hash{0xaa})
	f := afero.NewMemMapFs()
	enc, err := foreign.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, afero.WriteFile(f, clparams.LatestFinalizedStateFileName, utils.CompressSnappy(enc), 0o644))

	_, genesisState, _ := tests.GetPhase0Random()
	genesisState.SetGenesisValidatorsRoot(common.Hash{0xbb})

	got, err := NewLocalCheckpointSyncer(genesisState, f).GetLatestBeaconState(context.Background())
	requireCheckpointMismatch(t, got, err)
}

func TestLocalCheckpointSyncFallsBackToGenesisWhenAbsent(t *testing.T) {
	_, st, _ := tests.GetPhase0Random()
	f := afero.NewMemMapFs()

	syncer := NewLocalCheckpointSyncer(st, f)
	state, err := syncer.GetLatestBeaconState(context.Background())
	require.NoError(t, err)
	require.NotNil(t, state)
	// Compare the roots of the states
	haveRoot, err := st.HashSSZ()
	require.NoError(t, err)
	wantRoot, err := state.HashSSZ()
	require.NoError(t, err)

	assert.Equal(t, wantRoot, haveRoot)
}

type unreadableFs struct{ afero.Fs }

func (unreadableFs) Open(name string) (afero.File, error) {
	return nil, &os.PathError{Op: "open", Path: name, Err: os.ErrPermission}
}

func TestLocalCheckpointSyncReturnsUnreadableFinalizedFileError(t *testing.T) {
	_, st, _ := tests.GetPhase0Random()
	got, err := NewLocalCheckpointSyncer(st, unreadableFs{afero.NewMemMapFs()}).GetLatestBeaconState(context.Background())
	require.ErrorIs(t, err, os.ErrPermission)
	require.Nil(t, got)
}

func TestCycleDetectVersion(t *testing.T) {
	version, ok := cycleDetectVersion("Heze")
	require.True(t, ok)
	require.Equal(t, clparams.HezeVersion, version)

	_, ok = cycleDetectVersion("unknown-fork")
	require.False(t, ok)
}

func checkpointStateEndpoint(t *testing.T, st *state.CachingBeaconState) *atomic.Int32 {
	t.Helper()
	var count atomic.Int32
	body, err := st.EncodeSSZ(nil)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != beaconStatePath || r.Header.Get("Accept") != "application/octet-stream" {
			t.Errorf("unexpected checkpoint request %s %s", r.Method, r.URL)
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Eth-Consensus-Version", st.Version().String())
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	setCheckpointURLs(t, server.URL)
	return &count
}

func requireCheckpointMismatch(t *testing.T, got *state.CachingBeaconState, err error) {
	t.Helper()
	if got != nil {
		t.Errorf("accepted beacon state at slot %d with genesis validators root %s", got.Slot(), got.GenesisValidatorsRoot())
	}
	var mismatch *raw.GenesisValidatorsRootMismatchError
	require.ErrorAs(t, err, &mismatch)
	require.ErrorContains(t, err, "remove <datadir>/caplin and resync only if they are correct")
	require.NotContains(t, err.Error(), "corrupt", "error for an intact foreign finalized file")
}

func TestCheckpointRejectsForeignFinalizedFileBeforeRecovery(t *testing.T) {
	for _, local := range []bool{false, true} {
		for _, fresh := range []bool{false, true} {
			t.Run(fmt.Sprintf("local_%t_fresh_%t", local, fresh), func(t *testing.T) {
				dirs, finalized, genesisState := setupResumeScaffold(t)
				remote := distinctRemoteState(t, finalized)
				if fresh {
					makeFresh(finalized)
				} else {
					finalized.SetGenesisTime(1)
				}
				root := finalized.GenesisValidatorsRoot()
				root[31] ^= 1
				finalized.SetGenesisValidatorsRoot(root)
				writeFinalizedStateForTest(t, dirs, finalized)
				requests := checkpointStateEndpoint(t, remote)
				cfg := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID, DisabledCheckpointSync: local}
				got, err := ReadOrFetchLatestBeaconState(t.Context(), dirs, finalized.BeaconConfig(), cfg, genesisState)
				assert.EqualValues(t, 0, requests.Load(), "checkpoint GETs before checking finalized file")
				requireCheckpointMismatch(t, got, err)
				require.Contains(t, err.Error(), "different network")
			})
		}
	}
}

func TestCheckpointChecksRootOfDownloadedState(t *testing.T) {
	for i, name := range []string{"first_byte", "last_byte"} {
		for _, foreign := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s_changed_%t", name, foreign), func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				_, base, _ := tests.GetPhase0Random()
				root := base.GenesisValidatorsRoot()
				root[8] ^= byte(i + 1)
				base.SetGenesisValidatorsRoot(root)
				remote := distinctRemoteState(t, base)
				if foreign {
					root := remote.GenesisValidatorsRoot()
					root[31*i] ^= 1
					remote.SetGenesisValidatorsRoot(root)
				}
				requests := checkpointStateEndpoint(t, remote)
				got, err := ReadOrFetchLatestBeaconState(t.Context(), dirs, base.BeaconConfig(), clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}, base)
				require.EqualValues(t, 1, requests.Load(), "downloaded checkpoint GETs")
				if foreign {
					requireRemoteMismatch(t, got, err, clparams.ConfigurableCheckpointsURLs[0], root, remote.GenesisValidatorsRoot())
					return
				}
				require.NoError(t, err)
				require.NotNil(t, got)
				assertSameRoot(t, remote, got)
			})
		}
	}
}

func TestCheckpointTriesNextEndpointAfterForeignState(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	_, base, _ := tests.GetPhase0Random()
	healthy := distinctRemoteState(t, base)
	foreign := distinctRemoteState(t, base)
	root := foreign.GenesisValidatorsRoot()
	root[0] ^= 1
	foreign.SetGenesisValidatorsRoot(root)
	healthyBody, err := healthy.EncodeSSZ(nil)
	require.NoError(t, err)
	foreignBody, err := foreign.EncodeSSZ(nil)
	require.NoError(t, err)
	var requests atomic.Int32
	var hosts sync.Map
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != beaconStatePath {
			http.NotFound(w, r)
			return
		}
		count, _ := hosts.LoadOrStore(r.Host, new(atomic.Int32))
		count.(*atomic.Int32).Add(1)
		body := healthyBody
		if requests.Add(1) == 1 {
			body = foreignBody
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Eth-Consensus-Version", healthy.Version().String())
		_, _ = w.Write(body)
	})
	first := httptest.NewServer(handler)
	defer first.Close()
	second := httptest.NewServer(handler)
	defer second.Close()
	setCheckpointURLs(t, first.URL, second.URL)
	got, err := ReadOrFetchLatestBeaconState(t.Context(), dirs, base.BeaconConfig(), clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}, base)
	require.NoError(t, err)
	require.EqualValues(t, 2, requests.Load(), "checkpoint GETs")
	for _, server := range []*httptest.Server{first, second} {
		count, ok := hosts.Load(server.Listener.Addr().String())
		require.True(t, ok, "endpoint %s never asked", server.URL)
		require.EqualValues(t, 1, count.(*atomic.Int32).Load(), "GETs to %s", server.URL)
	}
	assertSameRoot(t, healthy, got)
}

func requireRemoteMismatch(t *testing.T, got *state.CachingBeaconState, err error, endpoint string, expected, actual common.Hash) {
	t.Helper()
	require.Nil(t, got)
	var mismatch *raw.GenesisValidatorsRootMismatchError
	require.ErrorAs(t, err, &mismatch)
	for _, want := range []string{endpoint, expected.String(), actual.String()} {
		require.Contains(t, err.Error(), want)
	}
	require.NotContains(t, err.Error(), "remove <datadir>/caplin")
}

func legacyGloasCheckpoint(t *testing.T, local, foreign bool, slot uint64) {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	fixture := tests.GetGloasFixture("attestation", false, 0)
	genesis := fixture.PreState
	require.NoError(t, genesis.SetSlot(0))
	root := genesis.GenesisValidatorsRoot()
	root[14] ^= byte(slot)
	genesis.SetGenesisValidatorsRoot(root)
	finalized, err := genesis.Copy()
	require.NoError(t, err)
	require.NoError(t, finalized.SetSlot(slot))
	finalized.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: slot})
	if foreign {
		root[31] ^= 1
		finalized.SetGenesisValidatorsRoot(root)
	}
	writeFinalizedStateForTest(t, dirs, finalized)
	encoded, err := os.ReadFile(filepath.Join(dirs.CaplinLatest, clparams.LatestFinalizedStateFileName))
	require.NoError(t, err)
	require.NoFileExists(t, filepath.Join(dirs.CaplinLatest, FinalizedStateRootFileName(encoded)))
	require.Equal(t, clparams.GloasVersion, fixture.Config.GetCurrentStateVersion(slot/fixture.Config.SlotsPerEpoch))
	remote, err := genesis.Copy()
	require.NoError(t, err)
	require.NoError(t, remote.SetSlot(slot+1))
	requests := checkpointStateEndpoint(t, remote)
	cfg := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID, DisabledCheckpointSync: local}
	got, err := ReadOrFetchLatestBeaconState(t.Context(), dirs, fixture.Config, cfg, genesis)
	if foreign {
		assert.EqualValues(t, 0, requests.Load(), "checkpoint GETs for foreign legacy Gloas file")
		requireCheckpointMismatch(t, got, err)
		return
	}
	if local {
		require.NoError(t, err)
		require.NotNil(t, got)
		require.Equal(t, genesis.Slot(), got.Slot(), "recovery slot for same-network legacy Gloas file")
		assertSameRoot(t, genesis, got)
		return
	}
	require.NoError(t, err)
	require.NotNil(t, got)
	require.EqualValues(t, 1, requests.Load(), "checkpoint GETs for same-network legacy Gloas file")
	assertSameRoot(t, remote, got)
}

func TestCheckpointRejectsForeignLegacyGloasFile(t *testing.T) {
	for _, local := range []bool{false, true} {
		for _, slot := range []uint64{7, 35} {
			t.Run(fmt.Sprintf("local_%t_slot_%d", local, slot), func(t *testing.T) { legacyGloasCheckpoint(t, local, true, slot) })
		}
	}
}

func TestCheckpointRecoversOwnLegacyGloasFileFromGenesis(t *testing.T) {
	for _, local := range []bool{false, true} {
		for _, slot := range []uint64{7, 35} {
			t.Run(fmt.Sprintf("local_%t_slot_%d", local, slot), func(t *testing.T) { legacyGloasCheckpoint(t, local, false, slot) })
		}
	}
}

func TestForeignFinalizedStateWithDifferentForkLayout(t *testing.T) {
	for _, local := range []bool{false, true} {
		t.Run(fmt.Sprint(local), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			genesis, err := initial_state.GetGenesisState(t.Context(), chainspec.BloatnetNetworkID)
			require.NoError(t, err)
			foreign, err := initial_state.GetGenesisState(t.Context(), chainspec.SepoliaChainID)
			require.NoError(t, err)
			require.NotEqual(t, genesis.GenesisValidatorsRoot(), foreign.GenesisValidatorsRoot())
			writeFinalizedStateForTest(t, dirs, foreign)
			requests := checkpointStateEndpoint(t, genesis)
			cfg := clparams.CaplinConfig{NetworkId: chainspec.BloatnetNetworkID, DisabledCheckpointSync: local}
			got, err := ReadOrFetchLatestBeaconState(t.Context(), dirs, genesis.BeaconConfig(), cfg, genesis)
			assert.EqualValues(t, 0, requests.Load(), "checkpoint GETs with foreign finalized state")
			requireCheckpointMismatch(t, got, err)
			var mismatch *raw.GenesisValidatorsRootMismatchError
			require.ErrorAs(t, err, &mismatch)
			require.Equal(t, genesis.GenesisValidatorsRoot(), mismatch.Expected)
			require.Equal(t, foreign.GenesisValidatorsRoot(), mismatch.Actual)
		})
	}
}

func TestForeignFinalizedFileAppearsDuringCheckpointFetch(t *testing.T) {
	genesis, err := initial_state.GetGenesisState(t.Context(), chainspec.BloatnetNetworkID)
	require.NoError(t, err)
	sameLayout, err := genesis.Copy()
	require.NoError(t, err)
	root := genesis.GenesisValidatorsRoot()
	root[7] ^= 1
	sameLayout.SetGenesisValidatorsRoot(root)
	sepolia, err := initial_state.GetGenesisState(t.Context(), chainspec.SepoliaChainID)
	require.NoError(t, err)
	for name, foreign := range map[string]*state.CachingBeaconState{"electra": sameLayout, "phase0": sepolia} {
		t.Run(name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			stateBytes, err := foreign.EncodeSSZ(nil)
			require.NoError(t, err)
			file := filepath.Join(dirs.CaplinLatest, clparams.LatestFinalizedStateFileName)
			require.NoFileExists(t, file)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := os.WriteFile(file, utils.CompressSnappy(stateBytes), 0o600); err != nil {
					t.Error(err)
				}
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			defer server.Close()
			setCheckpointURLs(t, server.URL)
			got, err := ReadOrFetchLatestBeaconState(t.Context(), dirs, genesis.BeaconConfig(), clparams.CaplinConfig{NetworkId: chainspec.BloatnetNetworkID}, genesis)
			if got != nil {
				t.Fatalf("accepted fallback slot %d, root %s", got.Slot(), got.GenesisValidatorsRoot())
			}
			require.ErrorContains(t, err, foreign.GenesisValidatorsRoot().String(), "foreign finalized root after checkpoint failure")
			require.ErrorContains(t, err, "remove <datadir>/caplin and resync only if they are correct")
		})
	}
}

func TestForeignCheckpointWithoutVersionHeaderReportsBothRoots(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	genesis, err := initial_state.GetGenesisState(t.Context(), chainspec.BloatnetNetworkID)
	require.NoError(t, err)
	foreign, err := initial_state.GetGenesisState(t.Context(), chainspec.SepoliaChainID)
	require.NoError(t, err)
	body, err := foreign.EncodeSSZ(nil)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(body)
	}))
	defer server.Close()
	setCheckpointURLs(t, server.URL)
	got, err := ReadOrFetchLatestBeaconState(t.Context(), dirs, genesis.BeaconConfig(), clparams.CaplinConfig{NetworkId: chainspec.BloatnetNetworkID}, genesis)
	requireRemoteMismatch(t, got, err, server.URL, genesis.GenesisValidatorsRoot(), foreign.GenesisValidatorsRoot())
}

func TestForeignCheckpointBeforeUnavailableEndpoint(t *testing.T) {
	dirs, local, genesisState := setupResumeScaffold(t)
	local.SetGenesisTime(1)
	writeFinalizedStateForTest(t, dirs, local)
	want, err := local.Copy()
	require.NoError(t, err)
	foreign := local.GenesisValidatorsRoot()
	foreign[2] ^= 1
	local.SetGenesisValidatorsRoot(foreign)
	body, err := local.EncodeSSZ(nil)
	require.NoError(t, err)
	var calls atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != beaconStatePath {
			http.NotFound(w, r)
			return
		}
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(body)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	first := httptest.NewServer(handler)
	defer first.Close()
	second := httptest.NewServer(handler)
	defer second.Close()
	setCheckpointURLs(t, first.URL, second.URL)
	cfg := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}
	got, err := ReadOrFetchLatestBeaconState(t.Context(), dirs, local.BeaconConfig(), cfg, genesisState)
	require.NoError(t, err)
	require.Equal(t, int32(2), calls.Load())
	assertSameRoot(t, want, got)

	calls.Store(0)
	require.NoError(t, dir.RemoveFile(filepath.Join(dirs.CaplinLatest, clparams.LatestFinalizedStateFileName)))
	got, err = ReadOrFetchLatestBeaconState(t.Context(), dirs, local.BeaconConfig(), cfg, genesisState)
	require.Nil(t, got)
	require.Equal(t, int32(2), calls.Load())
	var mismatch *raw.GenesisValidatorsRootMismatchError
	require.ErrorAs(t, err, &mismatch, "the mismatch must outlive the failure of a later endpoint")
}

func TestTruncatedFinalizedPrefixRetainsFileError(t *testing.T) {
	dirs, local, genesisState := setupResumeScaffold(t)
	path := filepath.Join(dirs.CaplinLatest, clparams.LatestFinalizedStateFileName)
	require.NoError(t, os.WriteFile(path, utils.CompressSnappy(make([]byte, 39)), 0o600))
	server := newMockFailingHttpServer()
	defer server.Close()
	setCheckpointURLs(t, server.URL)
	for _, disabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("disabled_%t", disabled), func(t *testing.T) {
			cfg := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID, DisabledCheckpointSync: disabled}
			st, err := ReadOrFetchLatestBeaconState(t.Context(), dirs, local.BeaconConfig(), cfg, genesisState)
			require.Nil(t, st)
			require.ErrorContains(t, err, "too short: 39")
			require.ErrorContains(t, err, "corrupt")
		})
	}
}
