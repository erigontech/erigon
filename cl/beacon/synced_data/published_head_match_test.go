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

func TestSelectedHeadMatchesPublished(t *testing.T) {
	rootA, rootB := common.Hash{0xaa}, common.Hash{0xbb}
	for _, tc := range []struct {
		name                string
		published           common.Hash
		selected            common.Hash
		selectedOK          bool
		publishedDuringRead []common.Hash
		want                bool
	}{
		{name: "published selected head", published: rootA, selected: rootA, selectedOK: true, want: true},
		{name: "different selected head", published: rootA, selected: rootB, selectedOK: true},
		{name: "unknown selected head", published: rootA, selected: rootA},
		{name: "late publication", published: rootA, selected: rootB, selectedOK: true, publishedDuringRead: []common.Hash{rootB}},
		{name: "same root republished", published: rootA, selected: rootA, selectedOK: true, publishedDuringRead: []common.Hash{rootB, rootA}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
			publishHeadState(t, manager, tc.published)
			got := manager.matchPublishedHead(func() (common.Hash, bool) {
				for _, root := range tc.publishedDuringRead {
					publishHeadState(t, manager, root)
				}
				return tc.selected, tc.selectedOK
			})
			require.Equal(t, tc.want, got)
		})
	}
}

func TestSelectedHeadMatchesPublishedAcrossSelectionChanges(t *testing.T) {
	rootA, rootB, rootC := common.Hash{0xaa}, common.Hash{0xbb}, common.Hash{0xcc}

	t.Run("publication after selection moved", func(t *testing.T) {
		manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
		publishHeadState(t, manager, rootA)
		manager.OnSelectedHead(rootB, 100)
		got := manager.matchPublishedHead(func() (common.Hash, bool) {
			root, _, ok := manager.SelectedHead()
			manager.OnSelectedHead(rootC, 100)
			publishHeadState(t, manager, rootB)
			return root, ok
		})
		require.False(t, got)
	})

	t.Run("selection after publication moved", func(t *testing.T) {
		manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
		publishHeadState(t, manager, rootA)
		manager.OnSelectedHead(rootC, 100)
		got := manager.matchPublishedHead(func() (common.Hash, bool) {
			publishHeadState(t, manager, rootB)
			manager.OnSelectedHead(rootA, 100)
			root, _, ok := manager.SelectedHead()
			return root, ok
		})
		require.False(t, got)
	})
}

func TestSelectedHeadMatchesPublishedHead(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	root := common.Hash{0xaa}
	manager.OnSelectedHead(root, 100)
	require.False(t, manager.SelectedHeadMatchesPublished(), "no published state yet")

	publishHeadState(t, manager, root)
	require.True(t, manager.SelectedHeadMatchesPublished())

	publishHeadState(t, manager, common.Hash{0xbb})
	require.False(t, manager.SelectedHeadMatchesPublished())
}

func TestSelectedHeadMatchesPublishedWithoutPublishedState(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	probed := false
	got := manager.matchPublishedHead(func() (common.Hash, bool) {
		probed = true
		return common.Hash{0xaa}, true
	})
	require.False(t, got)
	require.False(t, probed)

	disabled := NewSyncedDataManager(&clparams.MainnetBeaconConfig, false)
	require.False(t, disabled.SelectedHeadMatchesPublished())
}
