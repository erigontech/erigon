package stages

import (
	"context"
	"sync"
	"time"

	"github.com/erigontech/erigon/common/dbg"
	commonerrors "github.com/erigontech/erigon/common/errors"
	"github.com/erigontech/erigon/diagnostics/metrics"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

// blockPruneSlot keeps the block-serving window and every block after the finalized
// checkpoint, which peers need to sync through a long period of non-finality.
func blockPruneSlot(tx kv.Tx, beaconCfg *clparams.BeaconChainConfig, headSlot uint64) (uint64, error) {
	highestFinalized, err := beacon_indicies.ReadHighestFinalized(tx)
	if err != nil {
		return 0, err
	}
	finalizedEpochStart := highestFinalized / beaconCfg.SlotsPerEpoch * beaconCfg.SlotsPerEpoch
	return min(beaconCfg.BlockServeRangeStartSlot(headSlot), finalizedEpochStart), nil
}

func ForgetBlobHistoryIfKeepingAll(ctx context.Context, caplin clparams.CaplinConfig, blobStore blob_storage.BlobStorage) error {
	if !caplin.BlobPruningDisabled && !caplin.Retention.Sidecars.Archive {
		return nil
	}
	return blobStore.ForgetHistory(ctx)
}

func pruneBlobSidecars(ctx context.Context, logger log.Logger, cfg *Cfg, floor uint64) error {
	if floor > 0 && !cfg.caplinConfig.Retention.Sidecars.Archive {
		end, err := cfg.blobStore.KeepHistory(ctx, floor, cfg.beaconCfg.MinSlotsForBlobsSidecarsRequest())
		if err != nil {
			return err
		}
		if end > 0 {
			logger.Info("[Caplin] Keeping blob history; to free the disk, stop the node and delete its folders (name = slot/10000)",
				"toSlot", end-1, "floor", floor, "path", cfg.dirs.CaplinBlobs)
		}
	}
	return cfg.blobStore.PruneBelow(ctx, floor)
}

// cleanupAndPruning cleans up the database and prunes old data.
func cleanupAndPruning(ctx context.Context, logger log.Logger, cfg *Cfg, args Args) error {
	tx, err := cfg.indiciesDB.BeginRw(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	currentSlot := cfg.ethClock.GetCurrentSlot()
	if !cfg.caplinConfig.Retention.Blocks {
		pruneTo, err := blockPruneSlot(tx, cfg.beaconCfg, min(args.seenSlot, currentSlot))
		if err != nil {
			return err
		}
		if err := beacon_indicies.PruneBlocks(tx, pruneTo); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	if cfg.sidecarWake == nil {
		// Standalone calls have no service to own a worker.
		cfg.pruneSidecars(ctx, logger, currentSlot)
	} else {
		select {
		case cfg.sidecarWake <- struct{}{}:
		default:
		}
	}
	return nil
}

// StartSidecarMaintenance starts one worker before the stage loop. Requests
// coalesce while a scan runs. The worker samples the clock when it catches up.
func (cfg *Cfg) StartSidecarMaintenance(ctx context.Context, logger log.Logger) func() {
	ctx, cancel := context.WithCancel(ctx)
	cfg.sidecarWake = make(chan struct{}, 1)
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-cfg.sidecarWake:
				if ctx.Err() == nil {
					cfg.pruneSidecars(ctx, logger, cfg.ethClock.GetCurrentSlot())
				}
			}
		}
	})
	return func() {
		cancel()
		wg.Wait()
	}
}

var maintenanceDuration = metrics.GetOrCreateSummary("caplin_sidecar_maintenance_seconds")

func (cfg *Cfg) pruneSidecars(ctx context.Context, logger log.Logger, currentSlot uint64) {
	defer maintenanceDuration.ObserveDuration(time.Now())
	// Keep the stage runner's panic isolation when executing off the loop.
	defer func() {
		if r := recover(); r != nil {
			logger.Error("[Caplin] panic pruning sidecars", "err", r, "stack", dbg.Stack())
		}
	}()
	// Sidecar retention cuts against wall-clock, not the stage head, so a stalled
	// stage does not retain data forever.
	blobFloor := cfg.caplinConfig.BlobRetentionFloor(cfg.beaconCfg, currentSlot)
	// Storage and snapshot retirement can be canceled before this worker.
	warn := func(msg string, err error) {
		if err != nil && ctx.Err() == nil && !commonerrors.IsOnlyCanceled(err) {
			logger.Warn(msg, "err", err)
		}
	}
	warn("failed to prune blob sidecars", pruneBlobSidecars(ctx, logger, cfg, blobFloor))
	// A bounded archive also sheds blob snapshots downloaded or kept under an older, lower cutoff.
	if ctx.Err() == nil && cfg.caplinConfig.Retention.Sidecars.Slot > 0 {
		warn("failed to retire blob snapshots", cfg.antiquary.RetireBlobSnapshotsBelow(blobFloor))
	}
	if ctx.Err() == nil {
		columnFloor := cfg.caplinConfig.ColumnRetentionFloor(cfg.beaconCfg, currentSlot)
		warn("failed to prune data column sidecars", cfg.peerDas.PruneBelow(ctx, columnFloor))
	}
}
