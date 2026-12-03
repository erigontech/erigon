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

package synced_data

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

func publishHeadState(t *testing.T, manager *SyncedDataManager, root common.Hash) {
	t.Helper()
	require.NoError(t, manager.OnHeadStateWithBlockRoot(state.New(&clparams.MainnetBeaconConfig), root))
}

func TestTryMatchPublishedHeadRequiresOneGenerationAcrossTheProbe(t *testing.T) {
	rootA, rootB := common.Hash{0xaa}, common.Hash{0xbb}
	for _, tc := range []struct {
		name                 string
		published            common.Hash
		probeHead            common.Hash
		publishedDuringProbe []common.Hash
		want                 bool
	}{
		{name: "stable published head", published: rootA, probeHead: rootA, want: true},
		{name: "different selected head", published: rootA, probeHead: rootB},
		{name: "late publication", published: rootA, probeHead: rootB, publishedDuringProbe: []common.Hash{rootB}},
		{name: "same root republished", published: rootA, probeHead: rootA, publishedDuringProbe: []common.Hash{rootB, rootA}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
			publishHeadState(t, manager, tc.published)
			got := manager.TryMatchPublishedHead(func() (common.Hash, bool) {
				for _, root := range tc.publishedDuringProbe {
					publishHeadState(t, manager, root)
				}
				return tc.probeHead, true
			})
			require.Equal(t, tc.want, got)
		})
	}
}

func TestTryMatchPublishedHeadWithoutPublishedState(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	probed := false
	got := manager.TryMatchPublishedHead(func() (common.Hash, bool) {
		probed = true
		return common.Hash{0xaa}, true
	})
	require.False(t, got)
	require.False(t, probed)

	disabled := NewSyncedDataManager(&clparams.MainnetBeaconConfig, false)
	require.False(t, disabled.TryMatchPublishedHead(func() (common.Hash, bool) { return common.Hash{}, true }))
}
