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

package caplin1

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapcfg"
)

func ResolveCaplinRetention(ctx context.Context, dirs datadir.Dirs, chain string, config *clparams.CaplinConfig, beaconCfg *clparams.BeaconChainConfig, standalone bool, logger log.Logger) (uint64, error) {
	stored, err := ReadCaplinRetention(dirs)
	if err != nil {
		return 0, err
	}
	config.StoredRetention = stored
	if stored == nil {
		if config.PruneFlagsSet || config.Retention.Sidecars.Slot == 0 {
			return 0, nil
		}
		index, err := OpenCaplinIndexDb(ctx, dirs.CaplinIndexing)
		if err != nil {
			return 0, err
		}
		defer index.Close()
		ran, err := caplinHasRun(ctx, index)
		if err != nil || !ran {
			return 0, err
		}
		return config.Retention.Sidecars.Slot, nil
	}
	const resetWarning = "Before running without --dry-run, verify that --chain matches the datadir and check the file list. " +
		"The reset clears Caplin retention and removes chaindata, blob sidecars and data columns. " +
		"By default it also removes local snapshot files outside the published list"
	if !stored.MayChangeTo(config.Retention, beaconCfg.DefaultSidecarWindowSlots()) {
		refusal := fmt.Sprintf("cannot change Caplin retention (stored %s, requested %s)", stored.Flags(), config.Retention.Flags())
		if _, known := snapcfg.KnownCfg(chain); chain == "" || !known {
			return 0, fmt.Errorf("%s. Start with a new datadir", refusal)
		}
		reset := "erigon seg reset --datadir=" + dir.ShellArg(dirs.DataDir) + " --chain=" + chain
		return 0, fmt.Errorf("%s. To reset, stop the node and first run %s --caplin-blobs --dry-run. %s. After the reset, start with the new flags",
			refusal, reset, resetWarning)
	}
	if !config.PruneFlagsSet {
		config.Retention = stored.WithDeprecatedFlags(config.Retention)
		logger.Info("Using stored Caplin retention", "flags", config.Retention.Flags())
	}
	if standalone && config.Retention != (clparams.CaplinRetention{}) {
		return 0, fmt.Errorf("standalone Caplin keeps only the minimal Caplin retention, but the datadir stores %s. Run Caplin inside erigon or use a new datadir. To reset on a chain with published snapshots, stop the node and first run erigon seg reset with --datadir, --chain and --caplin-blobs --dry-run. %s",
			config.Retention.Flags(), resetWarning)
	}
	if config.EnableEngineAPI && config.Retention != (clparams.CaplinRetention{}) {
		return 0, fmt.Errorf("--caplin.use-engine-api keeps only the minimal Caplin retention, but the datadir stores %s. Start without --caplin.use-engine-api, or first store the smaller setting: one start with --caplin.prune.mode=minimal and without --caplin.use-engine-api",
			config.Retention.Flags())
	}
	if config.ColumnKeepSlots > 0 && config.ColumnKeepSlots < stored.Sidecars.Distance {
		return 0, fmt.Errorf("--caplin.columns-keep-slots=%d keeps fewer data columns than the stored Caplin retention %s: remove --caplin.columns-keep-slots",
			config.ColumnKeepSlots, stored.Flags())
	}
	return stored.Sidecars.Slot, nil
}

func ReadCaplinRetention(dirs datadir.Dirs) (*clparams.CaplinRetention, error) {
	file := dirs.CaplinRetentionPath()
	data, err := os.ReadFile(file)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var stored *struct {
		Blocks, States *bool
		Sidecars       struct {
			Archive        *bool
			Slot, Distance *uint64
		}
	}
	if err := json.Unmarshal(data, &stored, json.RejectUnknownMembers(true)); err != nil {
		return nil, fmt.Errorf("read %s: %w", file, err)
	}
	if stored == nil {
		return nil, fmt.Errorf("stored Caplin retention in %s is null", file)
	}
	sidecars := stored.Sidecars
	if stored.Blocks == nil || stored.States == nil || sidecars.Archive == nil || sidecars.Slot == nil || sidecars.Distance == nil {
		return nil, fmt.Errorf("stored Caplin retention in %s has a missing or null field", file)
	}
	return &clparams.CaplinRetention{
		Blocks:   *stored.Blocks,
		States:   *stored.States,
		Sidecars: clparams.CaplinFloor{Archive: *sidecars.Archive, Slot: *sidecars.Slot, Distance: *sidecars.Distance},
	}, nil
}

func caplinHasRun(ctx context.Context, index kv.RoDB) (bool, error) {
	tx, err := index.BeginRo(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	return tx.Has(kv.HighestFinalized, kv.HighestFinalizedKey)
}
