package checkpoint_sync

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

const (
	CheckpointHttpTimeout = 60 * time.Second

	// beaconStatePath is the standard Beacon API path for fetching the finalized state.
	// Users commonly provide just the checkpoint base URL (e.g. https://checkpoint-sync.example.io)
	// without this suffix, which results in fetching an HTML page instead of SSZ data.
	beaconStatePath = "/eth/v2/debug/beacon/states/finalized"

	checkpointProbeTimeout = 10 * time.Second
)

// RemoteCheckpointSync is a CheckpointSyncer that fetches the checkpoint state from a remote endpoint.
type RemoteCheckpointSync struct {
	beaconConfig *clparams.BeaconChainConfig
	net          clparams.NetworkType
	timeout      time.Duration
	expectedRoot common.Hash
}

func NewRemoteCheckpointSync(beaconConfig *clparams.BeaconChainConfig, net clparams.NetworkType, expectedRoot common.Hash) CheckpointSyncer {
	return &RemoteCheckpointSync{
		beaconConfig: beaconConfig,
		net:          net,
		timeout:      CheckpointHttpTimeout,
		expectedRoot: expectedRoot,
	}
}

func (r *RemoteCheckpointSync) GetLatestBeaconState(ctx context.Context) (*state.CachingBeaconState, error) {
	uris := clparams.GetAllCheckpointSyncEndpoints(r.net)
	if len(uris) == 0 {
		return nil, errors.New("no uris for checkpoint sync")
	}

	fetchBeaconState := func(uri string) (*state.CachingBeaconState, error) {
		uri = normalizeCheckpointURL(uri)

		ctxWithTimeout, cancel := context.WithTimeout(ctx, r.timeout)
		defer cancel()

		log.Info("[Checkpoint Sync] Requesting beacon state", "uri", uri)
		req, err := http.NewRequestWithContext(ctxWithTimeout, http.MethodGet, uri, nil)
		if err != nil {
			return nil, err
		}

		req.Header.Set("Accept", "application/octet-stream")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return nil, err
		}
		defer func() {
			err = resp.Body.Close()
		}()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("checkpoint sync failed, bad status code %d", resp.StatusCode)
		}

		ct := resp.Header.Get("Content-Type")
		if ct != "" && !strings.HasPrefix(ct, "application/octet-stream") {
			return nil, fmt.Errorf("checkpoint sync returned unexpected content-type %q (expected application/octet-stream); verify the URL includes the beacon state API path", ct)
		}

		marshaled, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, fmt.Errorf("checkpoint sync read failed: %w", err)
		}
		if err := raw.ValidateGenesisValidatorsRootSSZ(r.expectedRoot, marshaled, uri); err != nil {
			return nil, fmt.Errorf("checkpoint sync read failed: %w", err)
		}

		slot, err := utils.ExtractSlotFromSerializedBeaconState(marshaled)
		if err != nil {
			return nil, fmt.Errorf("checkpoint sync read failed: %w", err)
		}

		epoch := slot / r.beaconConfig.SlotsPerEpoch
		stateVersion := r.beaconConfig.GetCurrentStateVersion(epoch)

		// Prefer the Eth-Consensus-Version header from the checkpoint server when
		// available. This is more reliable than deriving the version from the slot
		// when running against devnets whose custom config may not be fully loaded.
		if hdr := resp.Header.Get("Eth-Consensus-Version"); hdr != "" && stateVersion <= clparams.HighestStateVersion {
			hdrVersion, ok := cycleDetectVersion(hdr)
			if !ok {
				return nil, fmt.Errorf("checkpoint sync: unsupported fork version %s", hdr)
			}
			if hdrVersion != stateVersion {
				log.Info("[Checkpoint Sync] Overriding config-derived version with Eth-Consensus-Version header",
					"configVersion", stateVersion, "headerVersion", hdrVersion)
				stateVersion = hdrVersion
			}
		}

		log.Info("[Checkpoint Sync] Decoding beacon state",
			"slot", slot, "epoch", epoch,
			"stateVersion", stateVersion)
		beaconState := state.New(r.beaconConfig)
		err = beaconState.DecodeSSZ(marshaled, int(stateVersion))
		if err != nil {
			return nil, fmt.Errorf("checkpoint sync decode failed %w", err)
		}
		clock := eth_clock.NewEthereumClock(beaconState.GenesisTime(), beaconState.GenesisValidatorsRoot(), r.beaconConfig)
		if currentSlot := clock.GetCurrentSlot(); slot > currentSlot {
			return nil, fmt.Errorf("checkpoint sync state is from future slot %d, current slot %d", slot, currentSlot)
		}
		log.Info("[Checkpoint Sync] Beacon state retrieved", "slot", slot)
		return beaconState, nil
	}

	var lastErr, mismatch error
	var best *state.CachingBeaconState
	for _, endpoint := range r.freshestFirst(ctx, uris) {
		candidate, err := fetchBeaconState(endpoint.uri)
		if err == nil {
			if best == nil || candidate.Slot() > best.Slot() {
				best = candidate
			}
			epoch := candidate.Slot() / r.beaconConfig.SlotsPerEpoch
			if epoch >= endpoint.finalizedEpoch {
				return best, nil
			}
			log.Warn("[Checkpoint Sync] Beacon state is older than reported", "uri", endpoint.uri,
				"stateEpoch", epoch, "finalizedEpoch", endpoint.finalizedEpoch)
			continue
		}
		if errors.Is(err, context.Canceled) {
			return nil, err
		}
		if _, ok := errors.AsType[*raw.GenesisValidatorsRootMismatchError](err); ok {
			mismatch = err
		}
		lastErr = err
		log.Warn("[Checkpoint Sync] Failed to fetch beacon state", "uri", endpoint.uri, "err", err)
	}
	if best != nil {
		return best, nil
	}
	if mismatch != nil {
		return nil, mismatch
	}
	return nil, lastErr
}

type checkpointEndpoint struct {
	uri            string
	finalizedEpoch uint64
}

func (r *RemoteCheckpointSync) freshestFirst(ctx context.Context, uris []string) []checkpointEndpoint {
	if len(uris) == 1 {
		return []checkpointEndpoint{{uri: uris[0]}}
	}
	endpoints := make([]checkpointEndpoint, len(uris))
	var wg sync.WaitGroup
	for i, uri := range uris {
		endpoints[i].uri = uri
		wg.Go(func() {
			epoch, err := r.fetchFinalizedEpoch(ctx, uri)
			if err != nil {
				log.Debug("[Checkpoint Sync] Failed to read finality checkpoints", "uri", uri, "err", err)
				return
			}
			log.Debug("[Checkpoint Sync] Endpoint finalized checkpoint", "uri", uri, "finalizedEpoch", epoch)
			endpoints[i].finalizedEpoch = epoch
		})
	}
	wg.Wait()

	slices.SortStableFunc(endpoints, func(a, b checkpointEndpoint) int {
		return cmp.Compare(b.finalizedEpoch, a.finalizedEpoch)
	})
	return endpoints
}

func (r *RemoteCheckpointSync) fetchFinalizedEpoch(ctx context.Context, stateURI string) (uint64, error) {
	base, stateId, query := splitCheckpointURL(stateURI)
	ctx, cancel := context.WithTimeout(ctx, min(r.timeout, checkpointProbeTimeout))
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/eth/v1/beacon/states/"+stateId+"/finality_checkpoints"+query, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("finality checkpoints request failed, status %d", resp.StatusCode)
	}

	var checkpoints struct {
		Data struct {
			Finalized struct {
				Epoch string `json:"epoch"`
			} `json:"finalized"`
		} `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&checkpoints); err != nil {
		return 0, fmt.Errorf("finality checkpoints decode failed: %w", err)
	}
	epoch, err := strconv.ParseUint(checkpoints.Data.Finalized.Epoch, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("finality checkpoints have no valid finalized epoch: %w", err)
	}
	return epoch, nil
}

// FetchFinalizedEnvelope fetches the finalized execution payload envelope from the checkpoint sync endpoint.
func (r *RemoteCheckpointSync) FetchFinalizedEnvelope(ctx context.Context) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	uris := clparams.GetCustomCheckpointSyncEndpoints()
	for _, uri := range uris {
		env, err := r.fetchEnvelope(ctx, uri)
		if err != nil {
			log.Debug("[Checkpoint Sync] Failed to fetch finalized envelope", "uri", uri, "err", err)
			continue
		}
		return env, nil
	}
	return nil, nil // Non-fatal: anchor envelope is best-effort
}

func (r *RemoteCheckpointSync) fetchEnvelope(ctx context.Context, stateURI string) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	before, stateId, query := splitCheckpointURL(stateURI)
	envelopeURI := before + "/eth/v1/beacon/execution_payload_envelopes/" + stateId + query

	ctxWithTimeout, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	log.Info("[Checkpoint Sync] Requesting finalized envelope", "uri", envelopeURI)
	req, err := http.NewRequestWithContext(ctxWithTimeout, http.MethodGet, envelopeURI, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/octet-stream")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		// 404 means the finalized block was EMPTY (no envelope exists) — this is normal
		log.Info("[Checkpoint Sync] Finalized envelope not found (block may be EMPTY)")
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("finalized envelope fetch failed, status %d", resp.StatusCode)
	}

	marshaled, err := readEnvelopeHTTPBody(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("finalized envelope read failed: %w", err)
	}
	version, err := cltypes.ParseExecutionPayloadEnvelopeVersion(resp.Header.Get("Eth-Consensus-Version"))
	if err != nil {
		return nil, fmt.Errorf("finalized envelope consensus version: %w", err)
	}

	envelope := &cltypes.SignedExecutionPayloadEnvelope{
		Message: cltypes.NewExecutionPayloadEnvelopeWithVersion(r.beaconConfig, version),
	}
	if err := envelope.DecodeSSZStrict(marshaled, int(version)); err != nil {
		return nil, fmt.Errorf("finalized envelope decode failed: %w", err)
	}
	if err := envelope.ValidateForConfig(r.beaconConfig); err != nil {
		return nil, fmt.Errorf("finalized envelope validation failed: %w", err)
	}
	log.Info("[Checkpoint Sync] Finalized envelope retrieved", "beaconBlockRoot", envelope.Message.BeaconBlockRoot)
	return envelope, nil
}

func readEnvelopeHTTPBody(r io.Reader) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(r, int64(clparams.MaxChunkSize)+1))
	if err != nil {
		return nil, err
	}
	if uint64(len(body)) > clparams.MaxChunkSize {
		return nil, fmt.Errorf("execution payload envelope response too large: max %d bytes", clparams.MaxChunkSize)
	}
	return body, nil
}

// normalizeCheckpointURL ensures the URL includes the beacon state API path.
// Users often provide just the base URL (e.g. https://checkpoint-sync.example.io)
// which serves an HTML landing page instead of SSZ data.
func normalizeCheckpointURL(uri string) string {
	if !strings.Contains(uri, "/eth/") {
		uri = strings.TrimRight(uri, "/") + beaconStatePath
	}
	return uri
}

func splitCheckpointURL(stateURI string) (base, stateId, query string) {
	stateURI, rawQuery, hasQuery := strings.Cut(normalizeCheckpointURL(stateURI), "?")
	if hasQuery {
		query = "?" + rawQuery
	}
	stateURI = strings.TrimRight(stateURI, "/")
	base, _, _ = strings.CutLast(stateURI, "/eth/")
	return base, stateURI[strings.LastIndex(stateURI, "/")+1:], query
}

// cycleDetectVersion maps the Eth-Consensus-Version header to a clparams version.
func cycleDetectVersion(header string) (clparams.StateVersion, bool) {
	name := strings.ToLower(header)
	if name == "glamsterdam" {
		return clparams.GloasVersion, true
	}
	version, err := clparams.StringToClVersion(name)
	return version, err == nil
}
