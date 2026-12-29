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
	case asked == (CaplinFloor{}), old == (CaplinFloor{Archive: true}):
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
