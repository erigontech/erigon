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

package clparams

import (
	"fmt"
	"strings"
)

type CaplinFloor struct {
	Archive  bool
	Slot     uint64
	Distance uint64
}

func (f CaplinFloor) DistanceFloor(currentSlot, windowStart uint64) uint64 {
	return min(windowStart, currentSlot-min(currentSlot, f.Distance))
}

type CaplinRetention struct {
	Blocks, States bool
	Sidecars       CaplinFloor
}

func (r CaplinRetention) WithDeprecatedFlags(next CaplinRetention) CaplinRetention {
	r.Blocks = r.Blocks || next.Blocks
	r.States = r.States || next.States
	if !r.Sidecars.Archive && !next.Sidecars.Archive {
		r.Sidecars.Distance = max(r.Sidecars.Distance, next.Sidecars.Distance)
	}
	return r
}

func (c *CaplinConfig) CaplinRetentionWarning(beaconCfg *BeaconChainConfig) string {
	advised := c.Retention.WithDeprecatedFlags(c.AdvisedRetention)
	message := c.DeprecatedFlags
	switch {
	case advised == (CaplinRetention{}):
		message += "; use no new flag"
	case c.StoredRetention != nil && !c.Retention.MayChangeTo(advised, beaconCfg.DefaultSidecarWindowSlots()):
		message += "; the replacement flags " + advised.Flags() + " need a new Caplin database"
	default:
		message += "; use " + advised.Flags()
	}

	columns, window := c.ColumnKeepSlots, beaconCfg.MinSlotsForDataColumnSidecarsRequests()
	slots := advised.Sidecars.Distance
	switch {
	case advised.Sidecars.Archive && columns > window:
		message += fmt.Sprintf("; --caplin.columns-keep-slots has no new form with a blob archive: data columns are kept for the window of %d slots, older columns can be pruned", window)
	case advised.Sidecars == (CaplinFloor{}) && columns > 0:
		message += "; the default column window can turn lazy blob storage back on for supernodes"
	case slots > 0 && !c.IsArchivedMode():
		message += "; --caplin.prune.sidecars also takes all data columns and stores whole blobs; it backfills one blob serving window"
	}
	if columns > 0 && columns < window {
		message += fmt.Sprintf("; this keeps data columns for %d slots instead of %d", max(window, slots), columns)
	}
	if slots > 0 && !c.Retention.Blocks && c.Retention.Sidecars.Distance == 0 {
		if advised.Blocks && SupportBackfilling(beaconCfg.DepositNetworkID) {
			message += "; this also downloads and keeps all beacon blocks; forward sync waits for missing beacon blocks back to Bellatrix or existing snapshots"
		} else {
			if advised.Blocks {
				message += "; this network does not backfill all beacon blocks"
			}
			message += "; forward sync waits for missing beacon blocks back to the start of the blob serving window"
		}
	}
	if slots > beaconCfg.MinSlotsForBlobsSidecarsRequest() && c.Retention.Sidecars.Distance == 0 && !c.BlobPruningDisabled {
		message += fmt.Sprintf("; this keeps blobs for %d slots instead of one serving window", slots)
	}
	if c.ImmediateBlobsBackfilling && slots > 0 && c.Retention.Blocks && c.SnapshotGenerationEnabled {
		message += "; a slot count builds no new blob snapshots"
	}
	return c.WithBlobPruningWarning(message)
}

func (c *CaplinConfig) WithBlobPruningWarning(advice string) string {
	if !c.BlobPruningDisabled || c.Retention.Sidecars == (CaplinFloor{Archive: true}) {
		return advice
	}
	if !c.PruneFlagsSet {
		advice += "; --caplin.blobs-no-pruning has no new form"
	}
	if c.Retention.Sidecars.Archive {
		return advice + ": without it, Caplin deletes blobs older than both the start slot and the serving window"
	}
	return advice + ": without it, Caplin deletes expired blob folders except those kept as history"
}

func (r CaplinRetention) MayChangeTo(next CaplinRetention, sidecarWindow uint64) bool {
	if next.Blocks && !r.Blocks || next.States && !r.States {
		return false
	}
	old, asked := r.Sidecars, next.Sidecars
	switch {
	case !asked.Archive && asked.Distance <= sidecarWindow, old == (CaplinFloor{Archive: true}):
		return true
	case old.Archive != asked.Archive:
		return false
	case old.Archive:
		return asked.Slot >= old.Slot
	default:
		return asked.Distance <= max(old.Distance, sidecarWindow)
	}
}

func (r CaplinRetention) Flags() string {
	if r == (CaplinRetention{}) {
		return "--caplin.prune.mode=minimal"
	}
	if r.Blocks && r.States && r.Sidecars == (CaplinFloor{Archive: true}) {
		return "--caplin.prune.mode=archive"
	}
	var flags []string
	if r.Blocks {
		flags = append(flags, "--caplin.prune.distance=keep-all")
	}
	if r.States {
		flags = append(flags, "--caplin.prune.states=keep-all")
	}
	switch {
	case r.Sidecars.Slot > 0:
		flags = append(flags, fmt.Sprintf("--caplin.prune.sidecars=from:%d", r.Sidecars.Slot))
	case r.Sidecars.Archive:
		flags = append(flags, "--caplin.prune.sidecars=keep-all")
	case r.Sidecars.Distance > 0:
		flags = append(flags, fmt.Sprintf("--caplin.prune.sidecars=%d", r.Sidecars.Distance))
	}
	return strings.Join(flags, " ")
}
