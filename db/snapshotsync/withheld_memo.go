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

package snapshotsync

import (
	"slices"
	"strings"
	"sync"
)

// WithheldMemo reports whether a set of withheld names differs from the set it
// was last shown. Withholding is a steady state that recurs on every publish,
// seconds apart; announcing it each time is how a real signal becomes
// background noise.
type WithheldMemo struct {
	mu   sync.Mutex
	seen bool
	last string
}

// Changed reports whether names differs from the previous call. Order does not
// count as a difference.
func (w *WithheldMemo) Changed(names []string) bool {
	key := make([]string, len(names))
	copy(key, names)
	slices.Sort(key)
	joined := strings.Join(key, "\x00")

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.seen && w.last == joined {
		return false
	}
	w.seen, w.last = true, joined
	return true
}
