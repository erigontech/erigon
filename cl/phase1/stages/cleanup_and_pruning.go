package stages

import (
	"context"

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
	return cfg.blobStore.PruneBelow(floor)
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

	// Sidecar retention cuts against wall-clock, not the stage head, so a stalled
	// stage does not retain data forever.
	blobFloor := cfg.caplinConfig.BlobRetentionFloor(cfg.beaconCfg, currentSlot)
	if err := pruneBlobSidecars(ctx, logger, cfg, blobFloor); err != nil {
		logger.Warn("failed to prune blob sidecars", "err", err)
	}
	// A bounded archive also sheds blob snapshots downloaded or kept under an older, lower cutoff.
	if cfg.caplinConfig.Retention.Sidecars.Slot > 0 {
		if err := cfg.antiquary.RetireBlobSnapshotsBelow(blobFloor); err != nil {
			logger.Warn("failed to retire blob snapshots", "err", err)
		}
	}
	if err := cfg.peerDas.PruneBelow(cfg.caplinConfig.ColumnRetentionFloor(cfg.beaconCfg, currentSlot)); err != nil {
		logger.Warn("failed to prune data column sidecars", "err", err)
	}
	return nil
}
