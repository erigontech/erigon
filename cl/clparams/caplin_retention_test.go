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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCaplinRetentionFromFlags(t *testing.T) {
	all := CaplinFloor{AtSlot: true}
	fromSlot := CaplinFloor{AtSlot: true, Slot: 9_000_000}
	for _, tc := range []struct {
		name                  string
		blocks, states, blobs bool
		slot                  uint64
		want                  CaplinRetention
		text                  string
	}{
		{
			name: "no flag",
			text: "minimal (blocks minimum, sidecars minimum, states minimum)",
		},
		{
			name:   "blocks",
			blocks: true,
			want:   CaplinRetention{Blocks: all},
			text:   "pruned (blocks all, sidecars minimum, states minimum)",
		},
		{
			name:   "states",
			states: true,
			want:   CaplinRetention{Blocks: all, States: all},
			text:   "pruned (blocks all, sidecars minimum, states all)",
		},
		{
			name:  "blobs",
			blobs: true,
			want:  CaplinRetention{Blocks: all, Sidecars: all},
			text:  "pruned (blocks all, sidecars all, states minimum)",
		},
		{
			name:   "states and blobs",
			states: true,
			blobs:  true,
			want:   CaplinRetention{Blocks: all, Sidecars: all, States: all},
			text:   "archive (blocks all, sidecars all, states all)",
		},
		{
			name:  "blobs from a slot",
			blobs: true,
			slot:  9_000_000,
			want:  CaplinRetention{Blocks: all, Sidecars: fromSlot},
			text:  "pruned (blocks all, sidecars from slot 9000000, states minimum)",
		},
		{
			name:   "states and blobs from a slot",
			states: true,
			blobs:  true,
			slot:   9_000_000,
			want:   CaplinRetention{Blocks: all, Sidecars: fromSlot, States: all},
			text:   "pruned (blocks all, sidecars from slot 9000000, states all)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := CaplinRetentionFromFlags(tc.blocks, tc.states, tc.blobs, tc.slot)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.text, got.String())
		})
	}
}
