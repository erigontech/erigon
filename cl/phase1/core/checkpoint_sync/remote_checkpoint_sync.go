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
	// A checkpoint state runs to hundreds of megabytes, so no single bound can
	// cover the whole download without failing healthy endpoints. This bounds
	// how long the transfer may make no progress at all.
	CheckpointHttpTimeout = 60 * time.Second

	// A checkpoint state is tens of megabytes, so the timeout covers a transfer
	// that a healthy endpoint can still lose to a slow moment. On a fresh
	// datadir there is no local finalized state to fall back on and the node
	// does not start, so one pass over the endpoints is not enough.
	checkpointSyncAttempts = 3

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
	retryBackoff time.Duration
	expectedRoot common.Hash
}

func NewRemoteCheckpointSync(beaconConfig *clparams.BeaconChainConfig, net clparams.NetworkType, expectedRoot common.Hash) CheckpointSyncer {
	return &RemoteCheckpointSync{
		beaconConfig: beaconConfig,
		net:          net,
		timeout:      CheckpointHttpTimeout,
		retryBackoff: time.Second,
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

		reqCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		// The deadline restarts whenever bytes arrive, so it bounds a stall
		// rather than the transfer's length: a slow but live endpoint is not cut
		// off, while a silent one still is.
		stall := time.AfterFunc(r.timeout, cancel)
		defer stall.Stop()
		asStall := func(err error) error {
			if err != nil && ctx.Err() == nil && reqCtx.Err() != nil {
				return fmt.Errorf("no progress for %s: %w", r.timeout, context.DeadlineExceeded)
			}
			return err
		}

		log.Info("[Checkpoint Sync] Requesting beacon state", "uri", uri)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, uri, nil)
		if err != nil {
			return nil, err
		}

		req.Header.Set("Accept", "application/octet-stream")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return nil, asStall(err)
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

		marshaled, err := io.ReadAll(&progressReader{r: resp.Body, onProgress: func() { stall.Reset(r.timeout) }})
		if err != nil {
			return nil, fmt.Errorf("checkpoint sync read failed: %w", asStall(err))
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
			return nil, fmt.Errorf("checkpoint sync state is from future slot %d, current slot %d: check the local clock", slot, currentSlot)
		}
		log.Info("[Checkpoint Sync] Beacon state retrieved", "slot", slot)
		return beaconState, nil
	}

	// Try the endpoints freshest first until one answers, then the whole list again
	var lastErr, mismatch error
	var best *state.CachingBeaconState
	for attempt := 1; attempt <= checkpointSyncAttempts; attempt++ {
		for _, endpoint := range r.freshestFirst(ctx, uris) {
			candidate, err := fetchBeaconState(endpoint.uri)
			if err == nil {
				if best == nil || candidate.Slot() > best.Slot() {
					best = candidate
				}
				epoch := state.Epoch(candidate)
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
			log.Warn("[Checkpoint Sync] Failed to fetch beacon state",
				"uri", endpoint.uri, "err", err, "attempt", attempt, "of", checkpointSyncAttempts)
		}
		// A wrong-network answer is the endpoint's verdict, not a transient
		// failure: the pass finishes so a correct endpoint can still win, but
		// nothing is retried after one.
		if mismatch != nil {
			return nil, mismatch
		}
		// A state staler than its endpoint advertised is still a state; only a
		// pass that fetched nothing at all is worth another.
		if best != nil {
			return best, nil
		}
		if attempt < checkpointSyncAttempts {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(r.retryBackoff):
			}
		}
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
				log.Warn("[Checkpoint Sync] Failed to read finality checkpoints", "uri", uri, "err", err)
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

// progressReader reports each read that delivered bytes, so a caller can hold a
// deadline against a stall instead of against the transfer's total length.
type progressReader struct {
	r          io.Reader
	onProgress func()
}

func (p *progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	if n > 0 {
		p.onProgress()
	}
	return n, err
}

// FetchAnchorEnvelope returns the first envelope that validate accepts from the custom checkpoint
// sync endpoints, or nil. validate must check that the envelope is for root; this method does not.
func (r *RemoteCheckpointSync) FetchAnchorEnvelope(ctx context.Context, root common.Hash, validate func(*cltypes.SignedExecutionPayloadEnvelope) error) *cltypes.SignedExecutionPayloadEnvelope {
	for _, uri := range clparams.GetCustomCheckpointSyncEndpoints() {
		env, err := r.fetchEnvelope(ctx, uri, root)
		if err == nil {
			err = validate(env)
		}
		if err != nil {
			log.Info("[Checkpoint Sync] Failed to fetch anchor envelope", "uri", uri, "err", err)
			continue
		}
		return env
	}
	return nil
}

func (r *RemoteCheckpointSync) fetchEnvelope(ctx context.Context, stateURI string, root common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	before, _, query := splitCheckpointURL(stateURI)
	envelopeURI := before + "/eth/v1/beacon/execution_payload_envelopes/" + root.Hex() + query

	ctxWithTimeout, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	log.Info("[Checkpoint Sync] Requesting anchor envelope", "uri", envelopeURI)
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

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("anchor envelope fetch failed, status %d", resp.StatusCode)
	}

	marshaled, err := readEnvelopeHTTPBody(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("anchor envelope read failed: %w", err)
	}
	version, err := cltypes.ParseExecutionPayloadEnvelopeVersion(resp.Header.Get("Eth-Consensus-Version"))
	if err != nil {
		return nil, fmt.Errorf("anchor envelope consensus version: %w", err)
	}

	envelope := &cltypes.SignedExecutionPayloadEnvelope{
		Message: cltypes.NewExecutionPayloadEnvelopeWithVersion(r.beaconConfig, version),
	}
	if err := envelope.DecodeSSZStrict(marshaled, int(version)); err != nil {
		return nil, fmt.Errorf("anchor envelope decode failed: %w", err)
	}
	if err := envelope.ValidateForConfig(r.beaconConfig); err != nil {
		return nil, fmt.Errorf("anchor envelope validation failed: %w", err)
	}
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
