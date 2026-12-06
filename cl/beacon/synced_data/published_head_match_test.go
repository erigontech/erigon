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

func TestSelectedHeadMatchesOnlyAKnownPublishedRoot(t *testing.T) {
	root := common.Hash{0: 0xbd, 17: 0x35, 31: 0x4c}
	sibling := root
	sibling[31] ^= 1
	zero := common.Hash{}
	for _, tc := range []struct {
		name      string
		selected  *common.Hash
		published *common.Hash
		disabled  bool
		want      bool
	}{
		{name: "equal", selected: &root, published: &root, want: true},
		{name: "different", selected: &sibling, published: &root},
		{name: "no_selection", published: &root},
		{name: "no_publication", selected: &root},
		{name: "disabled", selected: &root, published: &root, disabled: true},
		{name: "zero_published_and_selected", selected: &zero, published: &zero, want: true},
		{name: "zero_published_without_selection", published: &zero},
		{name: "zero_selected_without_publication", selected: &zero},
		{name: "neither_known"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &clparams.MainnetBeaconConfig
			manager := NewSyncedDataManager(cfg, !tc.disabled)
			if tc.published != nil {
				require.NoError(t, manager.OnHeadStateWithBlockRoot(state.New(cfg), *tc.published))
			}
			if tc.selected != nil {
				manager.OnSelectedHead(*tc.selected, 73)
			}
			require.Equal(t, tc.want, manager.SelectedHeadMatchesPublished())
		})
	}
}

func TestClearingSelectedHeadEndsPublishedMatch(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	manager := NewSyncedDataManager(cfg, true)
	head := state.New(cfg)
	require.NoError(t, manager.OnHeadState(head))
	root, err := head.BlockRoot()
	require.NoError(t, err)
	manager.OnSelectedHead(root, head.Slot())
	require.True(t, manager.SelectedHeadMatchesPublished())

	manager.ClearSelectedHead()
	require.False(t, manager.SelectedHeadMatchesPublished())
	manager.OnSelectedHead(root, head.Slot())
	require.True(t, manager.SelectedHeadMatchesPublished())
}

func TestPublishingSelectedRootChangesMismatchToMatch(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	manager := NewSyncedDataManager(cfg, true)
	previous := common.Hash{0: 0x42, 31: 0x91}
	selected := previous
	selected[15] ^= 1
	manager.OnSelectedHead(selected, 108)
	head := state.New(cfg)
	require.NoError(t, head.SetSlot(108))
	require.NoError(t, manager.OnHeadStateWithBlockRoot(head, previous))
	require.False(t, manager.SelectedHeadMatchesPublished())

	require.NoError(t, manager.OnOwnedHeadStateWithBlockRoot(head, selected))
	require.True(t, manager.SelectedHeadMatchesPublished())
	require.NoError(t, manager.OnHeadStateWithBlockRoot(state.New(cfg), previous))
	require.False(t, manager.SelectedHeadMatchesPublished())
}

func TestSelectedHeadMatchIgnoresSelectionReplacedDuringPublishedRead(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	selected, published, replacement := common.Hash{1}, common.Hash{2}, common.Hash{3}
	manager.OnSelectedHead(selected, 7)
	manager.stateHead.Store(&headIdentity{root: published, slot: 7})
	testHookAfterSelectedHeadLoad = func() {
		manager.OnSelectedHead(replacement, 8)
		manager.stateHead.Store(&headIdentity{root: selected, slot: 7})
	}
	t.Cleanup(func() { testHookAfterSelectedHeadLoad = nil })
	require.False(t, manager.SelectedHeadMatchesPublished(), "selection moved to %x before %x was published", replacement[:1], selected[:1])
}

func TestSelectedHeadMatchSurvivesRepublishOfTheSameRoot(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	root := common.Hash{1}
	manager.OnSelectedHead(root, 7)
	manager.stateHead.Store(&headIdentity{root: root, slot: 7})
	testHookAfterSelectedHeadLoad = func() { manager.OnSelectedHead(root, 7) }
	t.Cleanup(func() { testHookAfterSelectedHeadLoad = nil })
	require.True(t, manager.SelectedHeadMatchesPublished(), "fork choice selected %x again during the read", root[:1])
}
