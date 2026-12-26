package checkpoint_sync

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/genesisdb"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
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
			syncer := NewRemoteCheckpointSync(&cfg, chainspec.MainnetChainID)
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
	_, err = syncer.fetchEnvelope(context.Background(), server.URL+"/eth/v2/debug/beacon/states/finalized")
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
	syncer := NewRemoteCheckpointSync(&clparams.MainnetBeaconConfig, chainspec.MainnetChainID)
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
	syncer := &RemoteCheckpointSync{&clparams.MainnetBeaconConfig, chainspec.MainnetChainID, 50 * time.Millisecond}
	currentState, err := syncer.GetLatestBeaconState(ctx)
	require.Nil(t, currentState)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestRemoteCheckpointSyncCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	setCheckpointURLs(t, "http://127.0.0.1:1")
	syncer := NewRemoteCheckpointSync(&clparams.MainnetBeaconConfig, chainspec.MainnetChainID)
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
	syncer := &RemoteCheckpointSync{&clparams.MainnetBeaconConfig, chainspec.MainnetChainID, 1 * time.Second}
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
		newCheckpointEndpoint(t, "", failState("unprobed")),
		newCheckpointEndpoint(t, finalizedAt(10), failState("stale")),
		newCheckpointEndpoint(t, finalizedAt(20), failState("fresh")),
	)

	syncer := NewRemoteCheckpointSync(&clparams.MainnetBeaconConfig, chainspec.MainnetChainID)
	for range 8 {
		tried = nil
		_, err := syncer.GetLatestBeaconState(t.Context())
		require.ErrorContains(t, err, "bad status code 500")
		require.Equal(t, []string{"fresh", "stale", "unprobed"}, tried)
	}
}

func TestRemoteCheckpointSyncProbeKeepsURLQuery(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/eth/v1/beacon/states/finalized/finality_checkpoints" || r.URL.Query().Get("key") != "x" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, finalizedAt(7))
	}))
	t.Cleanup(server.Close)

	syncer := &RemoteCheckpointSync{beaconConfig: &clparams.MainnetBeaconConfig, timeout: time.Second}
	epoch, err := syncer.fetchFinalizedEpoch(t.Context(), server.URL+beaconStatePath+"?key=x")
	require.NoError(t, err)
	require.Equal(t, uint64(7), epoch)
}

func TestRemoteCheckpointSyncEnvelopeKeepsURLQuery(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/eth/v1/beacon/execution_payload_envelopes/finalized" || r.URL.Query().Get("key") != "a/b" {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	t.Cleanup(server.Close)

	syncer := &RemoteCheckpointSync{beaconConfig: &clparams.MainnetBeaconConfig, timeout: time.Second}
	_, err := syncer.fetchEnvelope(t.Context(), server.URL+beaconStatePath+"?key=a/b")
	require.ErrorContains(t, err, "status 500")
}

func TestRemoteCheckpointSyncProbeRejectsMissingEpoch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{}`)
	}))
	t.Cleanup(server.Close)

	syncer := &RemoteCheckpointSync{beaconConfig: &clparams.MainnetBeaconConfig, timeout: time.Second}
	_, err := syncer.fetchFinalizedEpoch(t.Context(), server.URL+beaconStatePath)
	require.Error(t, err)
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
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/eth/v1/beacon/execution_payload_envelopes/finalized" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(encoded)
	}))
	t.Cleanup(server.Close)

	syncer := &RemoteCheckpointSync{beaconConfig: &cfg, timeout: time.Second}
	got, err := syncer.fetchEnvelope(t.Context(), server.URL+"/eth/v2/debug/beacon/states/finalized")
	require.NoError(t, err)
	require.NotNil(t, got)
}

func TestFetchFinalizedEnvelopeSkipsDefaultEndpoints(t *testing.T) {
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

			got := FetchFinalizedEnvelope(t.Context(), &cfg, clparams.CaplinConfig{NetworkId: net})

			require.Zero(t, defaultRequests)
			require.Equal(t, tc.custom, got != nil)
			require.Equal(t, tc.custom, customRequests == 1)
		})
	}
}

func TestRemoteCheckpointSyncRejectsOversizedEnvelopeResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(make([]byte, clparams.MaxChunkSize+1))
	}))
	defer server.Close()
	syncer := &RemoteCheckpointSync{beaconConfig: &clparams.MainnetBeaconConfig, net: chainspec.MainnetChainID, timeout: time.Second}

	_, err := syncer.fetchEnvelope(context.Background(), server.URL+beaconStatePath)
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
			mux.HandleFunc("/eth/v1/beacon/execution_payload_envelopes/finalized", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Eth-Consensus-Version", version.String())
				_, _ = w.Write(encoded)
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			syncer := &RemoteCheckpointSync{&clparams.MainnetBeaconConfig, chainspec.MainnetChainID, time.Second}

			got, err := syncer.fetchEnvelope(t.Context(), server.URL+beaconStatePath)
			if version == clparams.FuluVersion {
				require.EqualError(t, err, "finalized envelope consensus version: execution payload envelope consensus version fulu predates Gloas")
			} else {
				require.EqualError(t, err, fmt.Sprintf("finalized envelope consensus version: unsupported fork version %s", version))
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
	syncer := NewRemoteCheckpointSync(&clparams.MainnetBeaconConfig, chainspec.MainnetChainID)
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

	got, err := ReadLocalFinalizedState(dirs, &clparams.MainnetBeaconConfig)
	require.NoError(t, err)
	require.NotNil(t, got)

	wantRoot, err := st.HashSSZ()
	require.NoError(t, err)
	gotRoot, err := got.HashSSZ()
	require.NoError(t, err)
	assert.Equal(t, wantRoot, gotRoot)
}

func TestReadLocalFinalizedState_Absent(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	got, err := ReadLocalFinalizedState(dirs, &clparams.MainnetBeaconConfig)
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

func setupResumeScaffold(t *testing.T) (datadir.Dirs, *state.CachingBeaconState, genesisdb.GenesisDB) {
	t.Helper()
	_, base, _ := tests.GetPhase0Random()
	dirs := datadir.New(t.TempDir())

	genesisState, err := base.Copy()
	require.NoError(t, err)
	db := genesisdb.NewGenesisDB(&clparams.MainnetBeaconConfig, dirs.CaplinGenesis)
	require.NoError(t, db.Initialize(genesisState))

	finalized, err := base.Copy()
	require.NoError(t, err)
	return dirs, finalized, db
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
	dirs, finalized, db := setupResumeScaffold(t)
	makeFresh(finalized)
	writeFinalizedStateForTest(t, dirs, finalized)

	sent := false
	mockServer := newMockHttpServer(distinctRemoteState(t, finalized), &sent)
	defer mockServer.Close()
	setCheckpointURLs(t, mockServer.URL)

	caplinConfig := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}
	got, err := ReadOrFetchLatestBeaconState(context.Background(), dirs, &clparams.MainnetBeaconConfig, caplinConfig, db)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.False(t, sent, "remote checkpoint sync must not be hit when a fresh local finalized state is present")
	assertSameRoot(t, finalized, got)
}

func TestStaleFinalizedStateFetchesRemote(t *testing.T) {
	dirs, finalized, db := setupResumeScaffold(t)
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
	got, err := ReadOrFetchLatestBeaconState(context.Background(), dirs, cfg, caplinConfig, db)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.True(t, sent, "a finalized state beyond the resume horizon must fall through to remote")
	assertSameRoot(t, remoteState, got)
}

func TestForeignFinalizedStateFetchesRemote(t *testing.T) {
	dirs, finalized, db := setupResumeScaffold(t)
	makeFresh(finalized)
	finalized.SetGenesisValidatorsRoot(common.HexToHash("0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20"))
	writeFinalizedStateForTest(t, dirs, finalized)

	remoteState := distinctRemoteState(t, finalized)
	sent := false
	mockServer := newMockHttpServer(remoteState, &sent)
	defer mockServer.Close()
	setCheckpointURLs(t, mockServer.URL)

	caplinConfig := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}
	got, err := ReadOrFetchLatestBeaconState(context.Background(), dirs, &clparams.MainnetBeaconConfig, caplinConfig, db)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.True(t, sent, "a finalized state from a different network (GVR mismatch) must fall through to remote")
	assertSameRoot(t, remoteState, got)
}

func TestAbsentFinalizedStateFetchesRemote(t *testing.T) {
	dirs, finalized, db := setupResumeScaffold(t)
	// Deliberately do NOT write the finalized state file.

	remoteState := distinctRemoteState(t, finalized)
	sent := false
	mockServer := newMockHttpServer(remoteState, &sent)
	defer mockServer.Close()
	setCheckpointURLs(t, mockServer.URL)

	caplinConfig := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}
	got, err := ReadOrFetchLatestBeaconState(context.Background(), dirs, &clparams.MainnetBeaconConfig, caplinConfig, db)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.True(t, sent, "with no local finalized state, checkpoint sync must fetch remote (today's behavior)")
	assertSameRoot(t, remoteState, got)
}

// When remote sync is unreachable, a stale-but-same-network finalized state is still adopted as a
// last-resort anchor (the primary path rejected it as stale, but a same-network anchor beats a
// hard start failure).
func TestRemoteFailureFallsBackToStaleLocalFinalizedState(t *testing.T) {
	dirs, finalized, db := setupResumeScaffold(t)
	cfg := &clparams.MainnetBeaconConfig
	staleGap := cfg.MinEpochsForBlobSidecarsRequests*cfg.SlotsPerEpoch + 10_000
	finalized.SetGenesisTime(uint64(time.Now().Unix()) - (finalized.Slot()+staleGap)*cfg.SecondsPerSlot)
	writeFinalizedStateForTest(t, dirs, finalized)

	mockServer := newMockFailingHttpServer()
	defer mockServer.Close()
	setCheckpointURLs(t, mockServer.URL)

	caplinConfig := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}
	got, err := ReadOrFetchLatestBeaconState(context.Background(), dirs, cfg, caplinConfig, db)
	require.NoError(t, err)
	require.NotNil(t, got)
	assertSameRoot(t, finalized, got)
}

// When remote sync is unreachable, a foreign-network finalized state on disk must NOT anchor the
// node — the fallback re-validates the genesis-validators-root and errors instead of adopting it.
func TestRemoteFailureWithForeignLocalStateErrors(t *testing.T) {
	dirs, finalized, db := setupResumeScaffold(t)
	makeFresh(finalized)
	finalized.SetGenesisValidatorsRoot(common.HexToHash("0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20"))
	writeFinalizedStateForTest(t, dirs, finalized)

	mockServer := newMockFailingHttpServer()
	defer mockServer.Close()
	setCheckpointURLs(t, mockServer.URL)

	caplinConfig := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}
	got, err := ReadOrFetchLatestBeaconState(context.Background(), dirs, &clparams.MainnetBeaconConfig, caplinConfig, db)
	require.Error(t, err)
	require.Nil(t, got)
	require.Contains(t, err.Error(), "different network")
}

// When remote sync is unreachable and there is no local finalized state, both failures are wrapped
// into the returned error.
func TestRemoteFailureWithNoLocalStateErrors(t *testing.T) {
	dirs, _, db := setupResumeScaffold(t)

	mockServer := newMockFailingHttpServer()
	defer mockServer.Close()
	setCheckpointURLs(t, mockServer.URL)

	caplinConfig := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}
	got, err := ReadOrFetchLatestBeaconState(context.Background(), dirs, &clparams.MainnetBeaconConfig, caplinConfig, db)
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
	require.NoError(t, err)
	require.NotNil(t, got)

	wantRoot, err := genesisState.HashSSZ()
	require.NoError(t, err)
	gotRoot, err := got.HashSSZ()
	require.NoError(t, err)
	assert.Equal(t, wantRoot, gotRoot, "a foreign-network file must not anchor the node")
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

func TestCycleDetectVersion(t *testing.T) {
	version, ok := cycleDetectVersion("Heze")
	require.True(t, ok)
	require.Equal(t, clparams.HezeVersion, version)

	_, ok = cycleDetectVersion("unknown-fork")
	require.False(t, ok)
}
