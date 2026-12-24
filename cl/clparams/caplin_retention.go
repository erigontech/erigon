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
	Archive bool
	Slot    uint64
}

func (f CaplinFloor) FromSlot() uint64 {
	if f.Archive {
		return f.Slot
	}
	return 0
}

func (f CaplinFloor) Distance() uint64 {
	if f.Archive {
		return 0
	}
	return f.Slot
}

func (f CaplinFloor) DistanceFloor(currentSlot, windowStart uint64) uint64 {
	distance := f.Distance()
	if distance == 0 {
		return windowStart
	}
	return min(windowStart, currentSlot-min(currentSlot, distance))
}

type CaplinRetention struct {
	Blocks, States bool
	Sidecars       CaplinFloor
}

func (r CaplinRetention) MayChangeTo(next CaplinRetention) bool {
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
		return asked.Slot <= old.Slot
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
	case r.Sidecars.FromSlot() > 0:
		flags = append(flags, fmt.Sprintf("--caplin.prune.sidecars=from:%d", r.Sidecars.Slot))
	case r.Sidecars.Archive:
		flags = append(flags, "--caplin.prune.sidecars=keep-all")
	case r.Sidecars.Distance() > 0:
		flags = append(flags, fmt.Sprintf("--caplin.prune.sidecars=%d", r.Sidecars.Slot))
	}
	return strings.Join(flags, " ")
}
