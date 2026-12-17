package checkpoint_sync

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/spf13/afero"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/genesisdb"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
)

func RemoteCheckpointSyncEnabled(caplinConfig clparams.CaplinConfig) bool {
	hasCustomCheckpointURL := len(clparams.ConfigurableCheckpointsURLs) > 0
	return !caplinConfig.DisabledCheckpointSync && (!caplinConfig.IsDevnet() || hasCustomCheckpointURL)
}

// ReadOrFetchLatestBeaconState reads the latest beacon state from disk or fetches it from the network.
// If remote checkpoint sync fails, it falls back to the local finalized state on disk.
// If no local finalized state is available, it returns an error.
// A genesis validators root mismatch in the local file, or from any remote endpoint when no endpoint succeeds, returns at once with no fallback.
func ReadOrFetchLatestBeaconState(ctx context.Context, dirs datadir.Dirs, beaconCfg *clparams.BeaconChainConfig, caplinConfig clparams.CaplinConfig, genesisDB genesisdb.GenesisDB) (*state.CachingBeaconState, error) {
	genesisState, err := genesisDB.ReadGenesisState()
	if err != nil {
		return nil, fmt.Errorf("could not read genesis state: %w", err)
	}
	expectedRoot := genesisState.GenesisValidatorsRoot()
	if RemoteCheckpointSyncEnabled(caplinConfig) {
		// Prefer resuming from our own most-recently-finalized state (local, reorg-immune) so the
		// node comes up at a finalized anchor at/below the EL head — no network fetch, no EL backfill.
		localFinalized, err := tryResumeFromLocalFinalizedState(dirs, beaconCfg, caplinConfig, expectedRoot)
		if err != nil || localFinalized != nil {
			return localFinalized, err
		}

		syncer := NewRemoteCheckpointSync(beaconCfg, caplinConfig.NetworkId, &expectedRoot)
		st, err := syncer.GetLatestBeaconState(ctx)
		if err == nil {
			return st, nil
		}
		if errors.Is(err, context.Canceled) {
			return nil, err
		}
		if _, ok := errors.AsType[*raw.GenesisValidatorsRootMismatchError](err); ok {
			return nil, err
		}
		log.Warn("[Checkpoint Sync] Remote checkpoint sync failed, attempting to read local finalized state", "err", err)

		// Fallback: read the local finalized state as a last resort, but still reject a
		// foreign-network file — a remote outage must not let a different network's state anchor
		// the node. Staleness is tolerated here: a same-network finalized anchor beats failing to
		// start when remote is unreachable.
		localState, localErr := readFinalizedState(afero.NewBasePathFs(afero.NewOsFs(), dirs.CaplinLatest), beaconCfg, &expectedRoot)
		if localErr == nil {
			log.Info("[Checkpoint Sync] Successfully loaded local finalized state", "slot", localState.Slot())
			return localState, nil
		}
		log.Error("[Checkpoint Sync] No usable local finalized state available either", "err", localErr)
		return nil, fmt.Errorf("remote checkpoint sync failed: %w, and no usable local finalized state: %w", err, localErr)
	}

	// Non-remote sync path (disabled checkpoint sync or devnet)
	syncer := NewLocalCheckpointSyncer(genesisState, afero.NewBasePathFs(afero.NewOsFs(), dirs.CaplinLatest))
	return syncer.GetLatestBeaconState(ctx)
}

// ReadLocalFinalizedState reads the node's own most-recently-finalized state directly from disk.
func ReadLocalFinalizedState(dirs datadir.Dirs, beaconCfg *clparams.BeaconChainConfig) (*state.CachingBeaconState, error) {
	return readFinalizedState(afero.NewBasePathFs(afero.NewOsFs(), dirs.CaplinLatest), beaconCfg, nil)
}

// tryResumeFromLocalFinalizedState returns the node's own most-recently-finalized state when it is a
// safe local resume anchor, or nil to fall through to remote checkpoint sync. It is safe when the file
// is present, its GenesisValidatorsRoot matches the configured genesis (same network), and it is within
// the data-availability resume horizon. A genesis validators root mismatch is returned; any other failure
// is logged and yields nil (non-fatal fall-through).
func tryResumeFromLocalFinalizedState(dirs datadir.Dirs, beaconCfg *clparams.BeaconChainConfig, caplinConfig clparams.CaplinConfig, expectedRoot common.Hash) (*state.CachingBeaconState, error) {
	localFinalized, err := readFinalizedState(afero.NewBasePathFs(afero.NewOsFs(), dirs.CaplinLatest), beaconCfg, &expectedRoot)
	if err != nil {
		if _, ok := errors.AsType[*raw.GenesisValidatorsRootMismatchError](err); ok {
			return nil, err
		}
		log.Info("[Checkpoint Sync] No local finalized state to resume from; using remote", "reason", "absent", "err", err)
		return nil, nil
	}

	genesisTime := localFinalized.GenesisTime()
	secondsPerSlot := beaconCfg.SecondsPerSlot
	nowUnix := uint64(time.Now().Unix())
	localSlot := localFinalized.Slot()
	anchorEpoch := localSlot / beaconCfg.SlotsPerEpoch
	horizonSlots := resolveResumeHorizonSlots(beaconCfg, caplinConfig.ResumeMaxStalenessEpochs, anchorEpoch)
	if !stateWithinResumeHorizon(localSlot, genesisTime, nowUnix, secondsPerSlot, horizonSlots) {
		log.Info("[Checkpoint Sync] Local finalized state is too stale to resume from; using remote", "reason", "stale",
			"slot", localSlot, "horizonSlots", horizonSlots)
		return nil, nil
	}

	log.Info("[Checkpoint Sync] Resuming from local finalized state", "slot", localSlot)
	return localFinalized, nil
}

func readFinalizedState(dir afero.Fs, beaconCfg *clparams.BeaconChainConfig, expectedRoot *common.Hash) (*state.CachingBeaconState, error) {
	snappyEncoded, err := afero.ReadFile(dir, clparams.LatestFinalizedStateFileName)
	if err != nil {
		return nil, fmt.Errorf("could not read local finalized state file: %w", err)
	}
	decompressed, err := utils.DecompressSnappy(snappyEncoded, false)
	if err != nil {
		return nil, fmt.Errorf("local finalized state is corrupt: %w", err)
	}
	if expectedRoot != nil {
		if err := raw.ValidateGenesisValidatorsRootSSZ(*expectedRoot, decompressed); err != nil {
			if _, ok := errors.AsType[*raw.GenesisValidatorsRootMismatchError](err); ok {
				return nil, err
			}
			return nil, fmt.Errorf("local finalized state is corrupt: %w", err)
		}
	}
	slot, err := utils.ExtractSlotFromSerializedBeaconState(decompressed)
	if err != nil {
		return nil, fmt.Errorf("could not extract slot from local finalized state: %w", err)
	}
	bs := state.New(beaconCfg)
	epoch := slot / beaconCfg.SlotsPerEpoch
	if err := bs.DecodeSSZ(decompressed, int(beaconCfg.GetCurrentStateVersion(epoch))); err != nil {
		return nil, fmt.Errorf("could not decode local finalized state: %w", err)
	}
	if err := RestoreFinalizedStateRoot(dir, snappyEncoded, bs); err != nil {
		return nil, err
	}
	return bs, nil
}

// resolveResumeHorizonSlots returns the maximum staleness, in slots, a locally-finalized state
// may have and still be resumed from. The bound is data-availability feasibility, NOT
// weak-subjectivity: we resume from our own finalized (reorg-immune) state, so the only limit is
// that forward-syncing the anchor to head needs peers to serve sidecars within the DA retention
// window. The binding sidecar is the anchor's own (the oldest one the catch-up needs), so the
// default is the anchor fork's sidecar retention — blob sidecars pre-Fulu, data-column sidecars
// Fulu+. A user override (resumeMaxStalenessEpochs) larger than that window would leave the node
// unable to fetch the data it needs to catch up, so it is clamped down.
func resolveResumeHorizonSlots(beaconCfg *clparams.BeaconChainConfig, resumeMaxStalenessEpochs, anchorEpoch uint64) uint64 {
	retentionEpochs := beaconCfg.MinEpochsForBlobSidecarsRequests
	if beaconCfg.GetCurrentStateVersion(anchorEpoch).AfterOrEqual(clparams.FuluVersion) {
		retentionEpochs = beaconCfg.MinEpochsForDataColumnSidecarsRequests
	}
	retentionSlots := retentionEpochs * beaconCfg.SlotsPerEpoch
	if resumeMaxStalenessEpochs == 0 {
		return retentionSlots
	}
	// Clamp in epochs: converting to slots first would overflow uint64 on an absurd flag value and
	// wrap to a tiny horizon instead of the retention window.
	if resumeMaxStalenessEpochs > retentionEpochs {
		log.Warn("[Checkpoint Sync] caplin.resume-max-staleness-epochs exceeds the sidecar-retention window; clamping",
			"requestedEpochs", resumeMaxStalenessEpochs, "retentionEpochs", retentionEpochs)
		return retentionSlots
	}
	return resumeMaxStalenessEpochs * beaconCfg.SlotsPerEpoch
}

// stateWithinResumeHorizon reports whether a locally-finalized state at localSlot is recent
// enough to resume from, given horizonSlots (see resolveResumeHorizonSlots). When the current
// slot can't be derived (unset secondsPerSlot, or now before genesis) or the local state is
// at/ahead of the current slot, resume is allowed.
func stateWithinResumeHorizon(localSlot, genesisTime, nowUnix, secondsPerSlot, horizonSlots uint64) bool {
	if secondsPerSlot == 0 || nowUnix < genesisTime {
		return true
	}
	currentSlot := (nowUnix - genesisTime) / secondsPerSlot
	if localSlot >= currentSlot {
		return true
	}
	return currentSlot-localSlot <= horizonSlots
}

// FetchFinalizedEnvelope fetches the finalized execution payload envelope from the checkpoint sync endpoint.
func FetchFinalizedEnvelope(ctx context.Context, beaconCfg *clparams.BeaconChainConfig, caplinConfig clparams.CaplinConfig) *cltypes.SignedExecutionPayloadEnvelope {
	if !RemoteCheckpointSyncEnabled(caplinConfig) {
		return nil
	}

	syncer := NewRemoteCheckpointSync(beaconCfg, caplinConfig.NetworkId, nil).(*RemoteCheckpointSync)
	envelope, err := syncer.FetchFinalizedEnvelope(ctx)
	if err != nil {
		log.Warn("[Checkpoint Sync] Could not fetch finalized envelope (non-fatal)", "err", err)
		return nil
	}
	return envelope
}
