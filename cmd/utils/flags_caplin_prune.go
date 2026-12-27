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

package utils

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/ethconfig"
)

const caplinPruneKeepAll = "keep-all"

var caplinLegacyRetentionFlags = []string{
	CaplinArchiveBlocksFlag.Name, CaplinArchiveStatesFlag.Name, CaplinArchiveBlobsFlag.Name, CaplinArchiveBlobsFromSlotFlag.Name,
	CaplinColumnKeepSlotsFlag.Name, CaplinImmediateBlobBackfillFlag.Name,
}

func caplinPruneFlagsSet(ctx *cli.Command) bool {
	return ctx.IsSet(CaplinPruneModeFlag.Name) || ctx.IsSet(CaplinPruneDistanceFlag.Name) ||
		ctx.IsSet(CaplinPruneSidecarsFlag.Name) || ctx.IsSet(CaplinPruneStatesFlag.Name)
}

func caplinRetentionBeaconConfig(cfg *ethconfig.Config) (*clparams.BeaconChainConfig, error) {
	if cfg.CaplinConfig.IsDevnet() {
		beaconCfg, _, err := cfg.CaplinConfig.LoadDevnetConfig()
		return beaconCfg, err
	}
	_, beaconCfg := clparams.GetConfigsByNetwork(clparams.NetworkType(cfg.NetworkID))
	if beaconCfg.SlotsPerEpoch == 0 {
		return &clparams.MainnetBeaconConfig, nil
	}
	return beaconCfg, nil
}

func caplinSidecarWindow(beaconCfg *clparams.BeaconChainConfig) uint64 {
	return beaconCfg.SlotsPerEpoch * max(beaconCfg.MinEpochsForBlobSidecarsRequests, beaconCfg.MinEpochsForDataColumnSidecarsRequests)
}

func caplinBlockWindow(beaconCfg *clparams.BeaconChainConfig) uint64 {
	return beaconCfg.SlotsPerEpoch * beaconCfg.MinEpochsForBlockRequests()
}

func caplinPruneRetention(ctx *cli.Command, cfg *ethconfig.Config) (clparams.CaplinRetention, error) {
	var retention clparams.CaplinRetention
	for _, old := range caplinLegacyRetentionFlags {
		if ctx.IsSet(old) {
			return retention, fmt.Errorf("--%s cannot be combined with the --caplin.prune.* flags", old)
		}
	}
	mode := "pruned"
	if ctx.IsSet(CaplinPruneModeFlag.Name) {
		mode = ctx.String(CaplinPruneModeFlag.Name)
	}
	hasKnob := ctx.IsSet(CaplinPruneDistanceFlag.Name) || ctx.IsSet(CaplinPruneSidecarsFlag.Name) || ctx.IsSet(CaplinPruneStatesFlag.Name)
	switch mode {
	case "pruned":
	case "archive", "minimal":
		if hasKnob {
			return retention, fmt.Errorf("--caplin.prune.mode=%s does not take --caplin.prune.distance, .sidecars or .states", mode)
		}
		if mode == "archive" {
			return clparams.CaplinRetention{Blocks: true, States: true, Sidecars: clparams.CaplinFloor{Archive: true}}, nil
		}
		return retention, nil
	case "tip":
		return retention, errors.New("--caplin.prune.mode=tip is not available yet")
	default:
		return retention, fmt.Errorf("invalid --caplin.prune.mode %q: want archive, pruned or minimal", mode)
	}

	if ctx.IsSet(CaplinPruneDistanceFlag.Name) {
		distance := ctx.String(CaplinPruneDistanceFlag.Name)
		if _, err := strconv.ParseUint(distance, 10, 64); err == nil {
			return retention, errors.New("--caplin.prune.distance: a block distance is not available yet, only keep-all")
		}
		if distance != caplinPruneKeepAll {
			return retention, fmt.Errorf("invalid --caplin.prune.distance %q: want keep-all", distance)
		}
		retention.Blocks = true
	}
	if ctx.IsSet(CaplinPruneStatesFlag.Name) {
		switch states := ctx.String(CaplinPruneStatesFlag.Name); states {
		case "0":
		case caplinPruneKeepAll:
			if !retention.Blocks {
				return retention, errors.New("--caplin.prune.states=keep-all needs --caplin.prune.distance=keep-all")
			}
			retention.States = true
		default:
			return retention, fmt.Errorf("invalid --caplin.prune.states %q: want 0 or keep-all", states)
		}
	}
	if ctx.IsSet(CaplinPruneSidecarsFlag.Name) {
		sidecars, err := caplinPruneSidecars(ctx, cfg, retention.Blocks)
		if err != nil {
			return retention, err
		}
		retention.Sidecars = sidecars
	}
	return retention, nil
}

func caplinPruneSidecars(ctx *cli.Command, cfg *ethconfig.Config, allBlocks bool) (clparams.CaplinFloor, error) {
	value := ctx.String(CaplinPruneSidecarsFlag.Name)
	number, fromSlot := strings.CutPrefix(value, "from:")
	if value == caplinPruneKeepAll || fromSlot {
		if !allBlocks {
			return clparams.CaplinFloor{}, fmt.Errorf("--caplin.prune.sidecars=%s needs --caplin.prune.distance=keep-all", value)
		}
		if !fromSlot {
			return clparams.CaplinFloor{Archive: true}, nil
		}
	}
	slot, err := strconv.ParseUint(number, 10, 64)
	if err != nil {
		return clparams.CaplinFloor{}, fmt.Errorf("invalid --caplin.prune.sidecars %q: want a number of slots, from:<slot> or keep-all", value)
	}
	if fromSlot {
		return clparams.CaplinFloor{Archive: true, Slot: slot}, nil
	}
	beaconCfg, err := caplinRetentionBeaconConfig(cfg)
	if err != nil {
		return clparams.CaplinFloor{}, err
	}
	if window := caplinSidecarWindow(beaconCfg); slot < window {
		return clparams.CaplinFloor{}, fmt.Errorf("--caplin.prune.sidecars=%d is below the sidecar window of this chain: the minimum is %d", slot, window)
	}
	if blockWindow := caplinBlockWindow(beaconCfg); slot > blockWindow && !allBlocks {
		return clparams.CaplinFloor{}, fmt.Errorf("--caplin.prune.sidecars=%d is above the block window %d and needs --caplin.prune.distance=keep-all", slot, blockWindow)
	}
	return clparams.CaplinFloor{Distance: slot}, nil
}

func warnDeprecatedCaplinRetentionFlags(ctx *cli.Command, cfg *ethconfig.Config) {
	var set []string
	for _, name := range append(caplinLegacyRetentionFlags, CaplinDisableBlobPruningFlag.Name) {
		if ctx.IsSet(name) {
			set = append(set, "--"+name)
		}
	}
	if len(set) > 0 {
		warning := " are deprecated and go away in the next release"
		if len(set) == 1 {
			warning = " is deprecated and goes away in the next release"
		}
		if cfg.CaplinConfig.EnableEngineAPI {
			log.Warn(strings.Join(set, ", ") + warning + "; the --caplin.prune.* flags are ignored when engine API is enabled")
			return
		}
		sidecars := cfg.CaplinConfig.Retention.Sidecars
		wouldDelete := ctx.Bool(CaplinDisableBlobPruningFlag.Name) && (!sidecars.Archive || sidecars.Slot > 0)
		if !caplinPruneFlagsSet(ctx) {
			warning += "; " + caplinNewRetentionForm(ctx, cfg)
			if wouldDelete {
				warning += "; --caplin.blobs-no-pruning has no new form"
			}
		} else if ctx.IsSet(CaplinDisableBlobPruningFlag.Name) {
			warning += "; it has no new form"
		}
		if wouldDelete {
			if sidecars.Archive {
				warning += ": without it, Caplin deletes blobs older than both the start slot and the serving window"
			} else {
				warning += ": without it, Caplin deletes expired blob folders except those kept as history"
			}
		}
		log.Warn(strings.Join(set, ", ") + warning)
	}
}

func caplinNewRetentionForm(ctx *cli.Command, cfg *ethconfig.Config) string {
	beaconCfg, err := caplinRetentionBeaconConfig(cfg)
	if err != nil {
		beaconCfg = &clparams.MainnetBeaconConfig
	}
	columnWindow := beaconCfg.SlotsPerEpoch * beaconCfg.MinEpochsForDataColumnSidecarsRequests
	blobs := ctx.Bool(CaplinArchiveBlobsFlag.Name) || ctx.IsSet(CaplinArchiveBlobsFromSlotFlag.Name)
	fromSlot := ctx.Uint64(CaplinArchiveBlobsFromSlotFlag.Name)
	states := ctx.Bool(CaplinArchiveStatesFlag.Name)
	columns := ctx.Uint64(CaplinColumnKeepSlotsFlag.Name)
	immediate := ctx.Bool(CaplinImmediateBlobBackfillFlag.Name)
	var slots uint64
	if !blobs && (immediate || columns > columnWindow) {
		slots = max(columns, caplinSidecarWindow(beaconCfg))
	}

	var forms []string
	if states && blobs && fromSlot == 0 {
		forms = []string{"--caplin.prune.mode=archive"}
	} else {
		if ctx.Bool(CaplinArchiveBlocksFlag.Name) || states || blobs || slots > caplinBlockWindow(beaconCfg) {
			forms = append(forms, "--caplin.prune.distance=keep-all")
		}
		if states {
			forms = append(forms, "--caplin.prune.states=keep-all")
		}
		switch {
		case blobs && fromSlot > 0:
			forms = append(forms, fmt.Sprintf("--caplin.prune.sidecars=from:%d", fromSlot))
		case blobs:
			forms = append(forms, "--caplin.prune.sidecars=keep-all")
		case slots > 0:
			forms = append(forms, fmt.Sprintf("--caplin.prune.sidecars=%d", slots))
		}
	}
	message := "use no new flag"
	if len(forms) > 0 {
		message = "use " + strings.Join(forms, " ")
	}
	switch {
	case blobs && columns > columnWindow:
		message += "; --caplin.columns-keep-slots has no new form with a blob archive: data columns are kept for the window"
	case slots > 0 && !immediate:
		message += "; --caplin.prune.sidecars also takes all data columns and stores whole blobs"
	}
	return message
}
