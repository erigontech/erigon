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
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

func TestViewHeadStateForEpochCachesAFailedUpgrade(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.IzarForkEpoch = 1
	head := state.New(&cfg)
	head.SetVersion(clparams.HezeVersion)
	manager := NewSyncedDataManager(&cfg, true)
	require.NoError(t, manager.OnHeadState(head))

	view := func() error {
		return manager.ViewHeadStateForEpoch(cfg.IzarForkEpoch, func(*state.CachingBeaconState, common.Hash, uint64) error {
			t.Fatal("fn must not run when the upgrade fails")
			return nil
		})
	}
	first := view()
	require.Error(t, first)
	require.Same(t, first, view())
}

func TestViewHeadStateForEpochRefusesAHeadFarBeforeIzar(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.IzarForkEpoch = maxIzarUpgradeEpochs + 1
	head := state.New(&cfg)
	head.SetVersion(clparams.HezeVersion)
	manager := NewSyncedDataManager(&cfg, true)
	require.NoError(t, manager.OnHeadState(head))

	err := manager.ViewHeadStateForEpoch(cfg.IzarForkEpoch, func(*state.CachingBeaconState, common.Hash, uint64) error {
		t.Fatal("fn must not run for a head far before the fork")
		return nil
	})
	require.ErrorIs(t, err, ErrHeadFarBeforeIzar)
	require.ErrorIs(t, err, ErrNotSynced)
	require.Nil(t, manager.izarUpgrade.Load())
}

// A mainnet-preset Heze state at slot 320 (epoch 10).
const izarUpgradePreStatePath = "../../phase1/core/state/tests/izar_upgrade_pre.ssz_snappy"

const izarForkEpochForTest = 11

func newIzarForkHeadManager(t *testing.T) (*SyncedDataManager, *state.CachingBeaconState, *fakeNextEpochStates) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0
	cfg.HezeForkEpoch, cfg.IzarForkEpoch = 4, izarForkEpochForTest
	cfg.InitializeForkSchedule()
	encoded, err := os.ReadFile(izarUpgradePreStatePath)
	require.NoError(t, err)
	head := state.New(&cfg)
	require.NoError(t, utils.DecodeSSZSnappy(head, encoded, int(clparams.HezeVersion)))
	manager := NewSyncedDataManager(&cfg, true)
	states := &fakeNextEpochStates{}
	manager.SetNextEpochStates(states)
	return manager, head, states
}

// fakeNextEpochStates keeps every state it gets. beforeView runs at the start of each ViewNextEpochState.
type fakeNextEpochStates struct {
	mu         sync.Mutex
	root       common.Hash
	state      *state.CachingBeaconState
	sets       int
	beforeView func(root common.Hash)
	beforeSet  func(root common.Hash)
}

func (f *fakeNextEpochStates) ViewNextEpochState(root common.Hash, slot uint64, fn func(*state.CachingBeaconState) error) (bool, error) {
	if f.beforeView != nil {
		f.beforeView(root)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.state == nil || f.root != root || f.state.Slot() != slot {
		return false, nil
	}
	return true, fn(f.state)
}

func (f *fakeNextEpochStates) SetNextEpochState(root common.Hash, s *state.CachingBeaconState) bool {
	if f.beforeSet != nil {
		f.beforeSet(root)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.root, f.state = root, s
	f.sets++
	return true
}

func (f *fakeNextEpochStates) stored() (common.Hash, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.root, f.sets
}

type viewResult struct {
	state *state.CachingBeaconState
	err   error
}

func viewIzarHeadAsync(manager *SyncedDataManager) chan viewResult {
	result := make(chan viewResult, 1)
	go func() {
		var viewed viewResult
		viewed.err = manager.ViewHeadStateForEpoch(izarForkEpochForTest, func(s *state.CachingBeaconState, _ common.Hash, _ uint64) error {
			viewed.state = s
			return nil
		})
		result <- viewed
	}()
	return result
}

func waitIzarHead(t *testing.T, result chan viewResult) *state.CachingBeaconState {
	t.Helper()
	viewed := <-result
	require.NoError(t, viewed.err)
	require.Equal(t, clparams.IzarVersion, viewed.state.Version())
	return viewed.state
}

func viewIzarHead(t *testing.T, manager *SyncedDataManager) *state.CachingBeaconState {
	t.Helper()
	var viewed *state.CachingBeaconState
	require.NoError(t, manager.ViewHeadStateForEpoch(izarForkEpochForTest, func(s *state.CachingBeaconState, _ common.Hash, _ uint64) error {
		viewed = s
		return nil
	}))
	require.Equal(t, clparams.IzarVersion, viewed.Version())
	return viewed
}

func otherHead(t *testing.T, head *state.CachingBeaconState) *state.CachingBeaconState {
	t.Helper()
	other, err := head.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(other, head.Slot()+1))
	return other
}

func TestIzarUpgradeOfAnOldHeadDoesNotReplaceTheStoredStateOfTheNewHead(t *testing.T) {
	manager, headA, states := newIzarForkHeadManager(t)
	rootA, rootB := common.Hash{0xa}, common.Hash{0xb}
	require.NoError(t, manager.OnHeadStateWithBlockRoot(headA, rootA))
	entered, release := make(chan struct{}), make(chan struct{})
	izarUpgradeHookForTest = func(root common.Hash) {
		if root == rootA {
			close(entered)
			<-release
		}
	}
	t.Cleanup(func() { izarUpgradeHookForTest = nil })

	oldHeadDone := viewIzarHeadAsync(manager)
	<-entered
	require.NoError(t, manager.OnHeadStateWithBlockRoot(otherHead(t, headA), rootB))
	upgradedB := viewIzarHead(t, manager)
	close(release)
	require.NotSame(t, upgradedB, waitIzarHead(t, oldHeadDone))

	root, sets := states.stored()
	require.Equal(t, rootB, root)
	require.Equal(t, 1, sets)
	require.Same(t, upgradedB, viewIzarHead(t, manager))
}

func TestIzarUpgradeOfAnOldHeadThatStoresSlowlyDoesNotStoreAfterTheNewHead(t *testing.T) {
	manager, headA, states := newIzarForkHeadManager(t)
	rootA, rootB := common.Hash{0xa}, common.Hash{0xb}
	require.NoError(t, manager.OnHeadStateWithBlockRoot(headA, rootA))
	enteredA, releaseA, computedB := make(chan struct{}), make(chan struct{}), make(chan struct{})
	states.beforeSet = func(root common.Hash) {
		if root == rootA {
			close(enteredA)
			<-releaseA
		}
	}
	izarUpgradeHookForTest = func(root common.Hash) {
		if root == rootB {
			close(computedB)
		}
	}
	t.Cleanup(func() { izarUpgradeHookForTest = nil })

	oldHeadDone := viewIzarHeadAsync(manager)
	<-enteredA
	require.NoError(t, manager.OnHeadStateWithBlockRoot(otherHead(t, headA), rootB))
	newHeadDone := viewIzarHeadAsync(manager)
	<-computedB
	time.Sleep(100 * time.Millisecond)
	close(releaseA)
	waitIzarHead(t, oldHeadDone)
	upgradedB := waitIzarHead(t, newHeadDone)

	root, sets := states.stored()
	require.Equal(t, rootB, root)
	require.Equal(t, 2, sets)
	require.Same(t, upgradedB, viewIzarHead(t, manager))
}

func TestIzarUpgradeCallerOfAnOldHeadKeepsTheRecordOfTheNewHead(t *testing.T) {
	manager, headA, states := newIzarForkHeadManager(t)
	rootA, rootB := common.Hash{0xa}, common.Hash{0xb}
	require.NoError(t, manager.OnHeadStateWithBlockRoot(headA, rootA))
	viewIzarHead(t, manager)

	var hold sync.Once
	entered, release := make(chan struct{}), make(chan struct{})
	states.beforeView = func(root common.Hash) {
		if root == rootA {
			hold.Do(func() {
				close(entered)
				<-release
			})
		}
	}
	oldHeadDone := viewIzarHeadAsync(manager)
	<-entered
	require.NoError(t, manager.OnHeadStateWithBlockRoot(otherHead(t, headA), rootB))
	upgradedB := viewIzarHead(t, manager)
	recordB := manager.izarUpgrade.Load()
	require.Equal(t, rootB, recordB.root)
	close(release)
	require.Same(t, upgradedB, waitIzarHead(t, oldHeadDone))

	require.Same(t, recordB, manager.izarUpgrade.Load())
	_, sets := states.stored()
	require.Equal(t, 2, sets)
}

func TestIzarUpgradeThatPanicsLeavesNoRecord(t *testing.T) {
	manager, head, states := newIzarForkHeadManager(t)
	require.NoError(t, manager.OnHeadState(head))
	var panicOnce sync.Once
	states.beforeSet = func(common.Hash) { panicOnce.Do(func() { panic("store failed") }) }

	require.Panics(t, func() { viewIzarHead(t, manager) })
	require.Nil(t, manager.izarUpgrade.Load())
	_, sets := states.stored()
	require.Zero(t, sets)

	viewIzarHead(t, manager)
	_, sets = states.stored()
	require.Equal(t, 1, sets)
}
