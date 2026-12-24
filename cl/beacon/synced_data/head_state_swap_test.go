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
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/common"
)

// bigValidatorState builds a state with n validators, large enough to make
// CachingBeaconState.Copy take tens of milliseconds.
func bigValidatorState(t *testing.T, n int) *state.CachingBeaconState {
	t.Helper()
	s := state.New(&clparams.MainnetBeaconConfig)
	for i := range n {
		var pk [48]byte
		binary.BigEndian.PutUint64(pk[:], uint64(i))
		v := solid.NewValidator()
		v.SetActivationEpoch(0)
		v.SetExitEpoch(^uint64(0))
		v.SetPublicKey(pk)
		v.SetEffectiveBalance(32_000_000_000)
		require.NoError(t, s.AddValidator(v, 32_000_000_000))
	}
	return s
}

// pausePublishInCopy starts a real publish of next and returns once it is paused just before its copy. Later copies
// are not paused, so a second writer that is not serialized behind the first runs to completion. release resumes the
// paused publish and returns its error.
func pausePublishInCopy(t *testing.T, manager *SyncedDataManager, next *state.CachingBeaconState, root common.Hash) (release func() error) {
	t.Helper()
	paused := make(chan struct{})
	resume := make(chan struct{})
	var first atomic.Bool
	copyHookForTest = func() {
		if first.CompareAndSwap(false, true) {
			close(paused)
			<-resume
		}
	}
	t.Cleanup(func() { copyHookForTest = nil })
	resumeOnce := sync.OnceFunc(func() { close(resume) })
	t.Cleanup(resumeOnce)
	done := make(chan error, 1)
	go func() { done <- manager.OnHeadStateWithBlockRoot(next, root) }()
	<-paused
	return func() error {
		resumeOnce()
		return <-done
	}
}

// requireWaiting fails if done completes while the publish it must wait for is paused. A correct implementation
// never completes here, so the bound only limits how long a broken one has to show itself.
func requireWaiting(t *testing.T, done <-chan error, msg string) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("%s (err=%v)", msg, err)
	case <-time.After(50 * time.Millisecond):
	}
}

// Readers wait only for the pointer swap, not for a writer's copy. ViewHeadState is gated by mu, the other accessors
// by accessLock.
func TestHeadStateReadersDoNotWaitForHeadStateCopy(t *testing.T) {
	for name, read := range map[string]func(*SyncedDataManager) error{
		"ViewHeadState": func(m *SyncedDataManager) error {
			return m.ViewHeadState(func(*state.CachingBeaconState) error { return nil })
		},
		"CommitteeCount": func(m *SyncedDataManager) error {
			m.CommitteeCount(0)
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
			require.NoError(t, manager.OnHeadStateWithBlockRoot(bigValidatorState(t, 1), common.Hash{0x01}))
			release := pausePublishInCopy(t, manager, bigValidatorState(t, 1), common.Hash{0x02})

			readDone := make(chan error, 1)
			go func() { readDone <- read(manager) }()
			select {
			case err := <-readDone:
				require.NoError(t, err)
			case <-time.After(2 * time.Second):
				t.Fatalf("%s did not complete while a writer was paused before its copy", name)
			}
			require.NoError(t, release())
		})
	}
}

// TestOnHeadStateWithBlockRootColdStart verifies that the first update
// populates the head state and leaves no previous state, since there is
// nothing to demote yet.
func TestOnHeadStateWithBlockRootColdStart(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	root := common.Hash{0x01}

	require.NoError(t, manager.OnHeadStateWithBlockRoot(bigValidatorState(t, 1), root))

	require.NoError(t, manager.ViewHeadState(func(headState *state.CachingBeaconState) error {
		require.Equal(t, uint64(0), headState.Slot())
		return nil
	}))
	require.ErrorIs(t, manager.ViewPreviousHeadState(func(*state.CachingBeaconState) error {
		return nil
	}), ErrPreviousStateNotAvailable)
}

// TestOnHeadStateWithBlockRootDemotesPriorHeadToPrevious verifies that after
// a second update, ViewPreviousHeadState observes the state that was head
// right before the update.
func TestOnHeadStateWithBlockRootDemotesPriorHeadToPrevious(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)

	first := bigValidatorState(t, 1)
	require.NoError(t, first.SetSlot(100))
	require.NoError(t, manager.OnHeadStateWithBlockRoot(first, common.Hash{0x01}))

	second := bigValidatorState(t, 1)
	require.NoError(t, second.SetSlot(200))
	require.NoError(t, manager.OnHeadStateWithBlockRoot(second, common.Hash{0x02}))

	require.NoError(t, manager.ViewHeadState(func(headState *state.CachingBeaconState) error {
		require.Equal(t, uint64(200), headState.Slot())
		return nil
	}))
	require.NoError(t, manager.ViewPreviousHeadState(func(headState *state.CachingBeaconState) error {
		require.Equal(t, uint64(100), headState.Slot())
		return nil
	}))
}

func TestPublishCopiesIntoTheStateDroppedByTheLastPublish(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	var heads []*state.CachingBeaconState
	for i := range 4 {
		s := bigValidatorState(t, 1)
		require.NoError(t, s.SetSlot(uint64(100+i)))
		require.NoError(t, manager.OnHeadStateWithBlockRoot(s, common.Hash{byte(1 + i)}))
		require.NoError(t, manager.ViewHeadState(func(headState *state.CachingBeaconState) error {
			heads = append(heads, headState)
			return nil
		}))
	}

	require.Same(t, heads[0], heads[3])
	require.Equal(t, uint64(103), heads[3].Slot())
	require.NoError(t, manager.ViewPreviousHeadState(func(previous *state.CachingBeaconState) error {
		require.Same(t, heads[2], previous)
		require.Equal(t, uint64(102), previous.Slot())
		return nil
	}))
}

func TestFailedHeadUpdateKeepsHead(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	for i := range 3 {
		good := state.New(&clparams.MainnetBeaconConfig)
		require.NoError(t, good.SetSlot(uint64(100+i)))
		require.NoError(t, manager.OnHeadStateWithBlockRoot(good, common.Hash{byte(1 + i)}))
	}

	broken := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, broken.SetSlot(150))
	broken.AddPreviousEpochAttestation(&solid.PendingAttestation{
		AggregationBits: solid.NewBitList(0, 2048),
		Data:            &solid.AttestationData{Slot: 200},
	})
	require.ErrorIs(t, manager.OnHeadStateWithBlockRoot(broken, common.Hash{0xff}), raw.ErrGetBlockRootAtSlotFuture)

	root, slot, ok := manager.StateHead()
	require.True(t, ok)
	require.Equal(t, common.Hash{0x03}, root)
	require.Equal(t, uint64(102), slot)
	require.NoError(t, manager.ViewHeadState(func(headState *state.CachingBeaconState) error {
		require.Equal(t, uint64(102), headState.Slot())
		return nil
	}))
	require.NoError(t, manager.ViewPreviousHeadState(func(headState *state.CachingBeaconState) error {
		require.Equal(t, uint64(101), headState.Slot())
		return nil
	}))
}

// A writer that starts while another is copying waits for it, so the later writer's state is the one left published.
func TestOnHeadStateWithBlockRootSerializesConcurrentWriters(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(bigValidatorState(t, 1), common.Hash{0x00}))
	first := bigValidatorState(t, 1)
	require.NoError(t, first.SetSlot(100))
	releaseFirst := pausePublishInCopy(t, manager, first, common.Hash{0xaa})

	second := bigValidatorState(t, 1)
	require.NoError(t, second.SetSlot(200))
	secondDone := make(chan error, 1)
	go func() { secondDone <- manager.OnHeadStateWithBlockRoot(second, common.Hash{0xbb}) }()
	requireWaiting(t, secondDone, "a second writer completed while the first was copying its state")

	require.NoError(t, releaseFirst())
	require.NoError(t, <-secondDone)
	root, slot, ok := manager.StateHead()
	require.True(t, ok)
	require.Equal(t, common.Hash{0xbb}, root)
	require.Equal(t, uint64(200), slot)
	require.NoError(t, manager.ViewHeadState(func(headState *state.CachingBeaconState) error {
		require.Equal(t, uint64(200), headState.Slot())
		return nil
	}))
	require.NoError(t, manager.ViewPreviousHeadState(func(headState *state.CachingBeaconState) error {
		require.Equal(t, uint64(100), headState.Slot())
		return nil
	}))
}

type blockingHashVector struct {
	solid.HashVectorSSZ
	started chan<- struct{}
	release <-chan struct{}
}

func (v *blockingHashVector) HashSSZ() ([32]byte, error) {
	close(v.started)
	<-v.release
	return v.HashVectorSSZ.HashSSZ()
}

// Root resolution must hold writeLock so a known-root update cannot publish
// first and then be overwritten when the earlier root resolution finishes.
func TestOnHeadStateSerializesAgainstOnHeadStateWithBlockRoot(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)

	first := bigValidatorState(t, 1)
	require.NoError(t, first.SetSlot(100))
	second := bigValidatorState(t, 1)
	require.NoError(t, second.SetSlot(200))

	rootStarted := make(chan struct{})
	releaseRoot := make(chan struct{})
	// BlockRoot hashes this vector. Pausing its HashSSZ call keeps root resolution
	// in progress while we check the lock, regardless of state size or scheduling.
	first.SetBlockRoots(&blockingHashVector{
		HashVectorSSZ: first.BlockRoots(),
		started:       rootStarted,
		release:       releaseRoot,
	})
	resumeRoot := sync.OnceFunc(func() { close(releaseRoot) })
	var writers sync.WaitGroup
	// An assertion failure must release the paused hash before joining the writers.
	t.Cleanup(func() {
		resumeRoot()
		writers.Wait()
	})

	var firstErr, secondErr error
	writers.Go(func() { firstErr = manager.OnHeadState(first) })
	<-rootStarted
	// The second writer has not started, so only OnHeadState can own writeLock.
	if manager.writeLock.TryLock() {
		manager.writeLock.Unlock()
		t.Fatal("OnHeadState must hold writeLock while resolving BlockRoot")
	}

	writers.Go(func() { secondErr = manager.OnHeadStateWithBlockRoot(second, common.Hash{0xbb}) })
	resumeRoot()
	writers.Wait()
	require.NoError(t, firstErr)
	require.NoError(t, secondErr)

	require.NoError(t, manager.ViewHeadState(func(headState *state.CachingBeaconState) error {
		require.Equal(t, uint64(200), headState.Slot())
		return nil
	}))
	require.NoError(t, manager.ViewPreviousHeadState(func(headState *state.CachingBeaconState) error {
		require.Equal(t, uint64(100), headState.Slot())
		return nil
	}))
}

// UnsetHeadState called during a publish waits for it, so the publish cannot bring the head state back afterwards.
func TestUnsetHeadStateSerializesWithPublish(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(bigValidatorState(t, 1), common.Hash{0x00}))
	published := bigValidatorState(t, 1)
	require.NoError(t, published.SetSlot(100))
	releasePublish := pausePublishInCopy(t, manager, published, common.Hash{0xaa})

	unsetDone := make(chan error, 1)
	go func() {
		manager.UnsetHeadState()
		unsetDone <- nil
	}()
	requireWaiting(t, unsetDone, "UnsetHeadState completed while a publish was copying its state")

	require.NoError(t, releasePublish())
	<-unsetDone
	require.True(t, manager.Syncing(), "a publish that was in flight must not bring the head state back after UnsetHeadState")
}

// TestOnHeadStateWithBlockRootConcurrentReadWrite races real writers against
// real readers through the public API to catch data races introduced by
// swapping pointers instead of copying into shared buffers. Run with -race.
func TestOnHeadStateWithBlockRootConcurrentReadWrite(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(bigValidatorState(t, 1), common.Hash{0x00}))

	var wg sync.WaitGroup
	var writeErr error
	wg.Go(func() {
		for i := range 200 {
			s := bigValidatorState(t, 1)
			if err := s.SetSlot(uint64(i)); err != nil {
				writeErr = err
				return
			}
			if err := manager.OnHeadStateWithBlockRoot(s, common.Hash{byte(i)}); err != nil {
				writeErr = err
				return
			}
		}
	})

	for range 200 {
		require.NoError(t, manager.ViewHeadState(func(*state.CachingBeaconState) error { return nil }))
		if err := manager.ViewPreviousHeadState(func(*state.CachingBeaconState) error { return nil }); err != nil {
			require.ErrorIs(t, err, ErrPreviousStateNotAvailable)
		}
	}
	wg.Wait()
	require.NoError(t, writeErr)
}

func TestOnOwnedHeadStateWithBlockRootColdStart(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	owned := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, owned.SetSlot(42))
	root := common.Hash{0x42}
	spare := state.New(&clparams.MainnetBeaconConfig)
	manager.spareHeadState = spare

	require.NoError(t, manager.OnOwnedHeadStateWithBlockRoot(owned, root))

	require.NoError(t, manager.ViewHeadState(func(head *state.CachingBeaconState) error {
		require.Same(t, owned, head)
		return nil
	}))
	require.ErrorIs(t, manager.ViewPreviousHeadState(func(*state.CachingBeaconState) error {
		return nil
	}), ErrPreviousStateNotAvailable)
	actualRoot, actualSlot, ok := manager.StateHead()
	require.True(t, ok)
	require.Equal(t, root, actualRoot)
	require.Equal(t, uint64(42), actualSlot)
	require.Same(t, spare, manager.spareHeadState)
}

func TestOnOwnedHeadStateWithBlockRootCopyOwnedCopyRotation(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	for i := range 3 {
		require.NoError(t, manager.OnHeadStateWithBlockRoot(state.New(&clparams.MainnetBeaconConfig), common.Hash{byte(i + 1)}))
	}
	formerHead := manager.headState
	spare := manager.spareHeadState
	require.NotNil(t, spare)

	owned := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, manager.OnOwnedHeadStateWithBlockRoot(owned, common.Hash{0x04}))
	require.Same(t, owned, manager.headState)
	require.Same(t, formerHead, manager.previousHeadState)
	require.Same(t, spare, manager.spareHeadState)

	copyInput := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(copyInput, common.Hash{0x05}))
	require.NotSame(t, copyInput, manager.headState)
	require.Same(t, owned, manager.previousHeadState)
	require.Same(t, formerHead, manager.spareHeadState)
}

// The owned path drops a state on every head change; keeping it lets the next head be copied into its buffers.
func TestOwnedPublishKeepsTheDroppedStateForTheNextCopy(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	first := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, manager.OnOwnedHeadStateWithBlockRoot(first, common.Hash{0x01}))
	require.NoError(t, manager.OnOwnedHeadStateWithBlockRoot(state.New(&clparams.MainnetBeaconConfig), common.Hash{0x02}))
	require.Nil(t, manager.TakeSpareHeadState())

	require.NoError(t, manager.OnOwnedHeadStateWithBlockRoot(state.New(&clparams.MainnetBeaconConfig), common.Hash{0x03}))
	require.Same(t, first, manager.TakeSpareHeadState())
	require.Nil(t, manager.TakeSpareHeadState(), "a taken state is no longer managed")
}

func TestOnOwnedHeadStateWithBlockRootDemotesOwnedHead(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	first := state.New(&clparams.MainnetBeaconConfig)
	second := state.New(&clparams.MainnetBeaconConfig)

	require.NoError(t, manager.OnOwnedHeadStateWithBlockRoot(first, common.Hash{0x01}))
	require.NoError(t, manager.OnOwnedHeadStateWithBlockRoot(second, common.Hash{0x02}))

	require.Same(t, second, manager.headState)
	require.Same(t, first, manager.previousHeadState)
}

func TestOnOwnedHeadStateWithBlockRootRejectsManagedStates(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	for i := range 3 {
		s := state.New(&clparams.MainnetBeaconConfig)
		require.NoError(t, s.SetSlot(uint64(i+1)))
		require.NoError(t, manager.OnHeadStateWithBlockRoot(s, common.Hash{byte(i + 1)}))
	}

	head := manager.headState
	previous := manager.previousHeadState
	spare := manager.spareHeadState
	root, slot, ok := manager.StateHead()

	for name, rejected := range map[string]*state.CachingBeaconState{
		"nil":      nil,
		"head":     head,
		"previous": previous,
		"spare":    spare,
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, manager.OnOwnedHeadStateWithBlockRoot(rejected, common.Hash{0xff}))
			require.Same(t, head, manager.headState)
			require.Same(t, previous, manager.previousHeadState)
			require.Same(t, spare, manager.spareHeadState)
			actualRoot, actualSlot, actualOK := manager.StateHead()
			require.Equal(t, root, actualRoot)
			require.Equal(t, slot, actualSlot)
			require.Equal(t, ok, actualOK)
		})
	}
}

func TestOnOwnedHeadStateWithBlockRootDisabled(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, false)
	require.NoError(t, manager.OnOwnedHeadStateWithBlockRoot(nil, common.Hash{0x01}))
	require.Nil(t, manager.headState)
}

func TestOnOwnedHeadStateWithBlockRootConcurrentAccess(t *testing.T) {
	manager := NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(state.New(&clparams.MainnetBeaconConfig), common.Hash{}))

	const iterations = 50
	errs := make(chan error, iterations*2)
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range iterations {
			s := state.New(&clparams.MainnetBeaconConfig)
			if err := s.SetSlot(uint64(i)); err != nil {
				errs <- err
				return
			}
			if err := manager.OnHeadStateWithBlockRoot(s, common.Hash{byte(i)}); err != nil {
				errs <- err
				return
			}
		}
	})
	wg.Go(func() {
		for i := range iterations {
			s := state.New(&clparams.MainnetBeaconConfig)
			if err := s.SetSlot(uint64(i)); err != nil {
				errs <- err
				return
			}
			if err := manager.OnOwnedHeadStateWithBlockRoot(s, common.Hash{byte(i), 0x01}); err != nil {
				errs <- err
				return
			}
		}
	})
	wg.Go(func() {
		for range iterations {
			manager.UnsetHeadState()
		}
	})
	wg.Go(func() {
		for range iterations {
			if err := manager.ViewHeadState(func(*state.CachingBeaconState) error { return nil }); err != nil && !errors.Is(err, ErrNotSynced) {
				errs <- fmt.Errorf("view head state: %w", err)
				return
			}
			if err := manager.ViewPreviousHeadState(func(*state.CachingBeaconState) error { return nil }); err != nil && !errors.Is(err, ErrPreviousStateNotAvailable) {
				errs <- fmt.Errorf("view previous head state: %w", err)
				return
			}
			manager.CommitteeCount(0)
		}
	})
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}
