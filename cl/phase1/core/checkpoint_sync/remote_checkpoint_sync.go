package checkpoint_sync

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/utils"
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
		log.Info("[Checkpoint Sync] Beacon state retrieved", "slot", slot)
		return beaconState, nil
	}

	// Try all uris until one succeeds, then the whole list again
	var err, mismatch error
	var beaconState *state.CachingBeaconState
	for attempt := 1; attempt <= checkpointSyncAttempts; attempt++ {
		for _, uri := range uris {
			beaconState, err = fetchBeaconState(uri)
			if err == nil {
				return beaconState, nil
			}
			if errors.Is(err, context.Canceled) {
				return nil, err
			}
			if _, ok := errors.AsType[*raw.GenesisValidatorsRootMismatchError](err); ok {
				mismatch = err
			}
			log.Warn("[Checkpoint Sync] Failed to fetch beacon state",
				"uri", uri, "err", err, "attempt", attempt, "of", checkpointSyncAttempts)
		}
		// A wrong-network answer is the endpoint's verdict, not a transient
		// failure: the pass finishes so a correct endpoint can still win, but
		// nothing is retried after one.
		if mismatch != nil {
			return nil, mismatch
		}
		if attempt < checkpointSyncAttempts {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(r.retryBackoff):
			}
		}
	}
	return nil, err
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
	stateURI = normalizeCheckpointURL(stateURI)

	before, after, found := strings.Cut(stateURI, "/eth/")
	if !found {
		return nil, fmt.Errorf("cannot derive envelope URL from %s", stateURI)
	}
	envelopeURI := before + "/eth/v1/beacon/execution_payload_envelopes/" + root.Hex()
	if _, query, ok := strings.Cut(after, "?"); ok {
		envelopeURI += "?" + query
	}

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

// cycleDetectVersion maps the Eth-Consensus-Version header to a clparams version.
func cycleDetectVersion(header string) (clparams.StateVersion, bool) {
	name := strings.ToLower(header)
	if name == "glamsterdam" {
		return clparams.GloasVersion, true
	}
	version, err := clparams.StringToClVersion(name)
	return version, err == nil
}
