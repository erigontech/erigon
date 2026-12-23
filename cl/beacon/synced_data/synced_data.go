// Copyright 2024 The Erigon Authors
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
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
)

var (
	ErrNotSynced                 = errors.New("not synced")
	ErrPreviousStateNotAvailable = errors.New("previous state not available")
	ErrHeadFarBeforeIzar         = fmt.Errorf("%w: head is too far before the izar fork", ErrNotSynced)
)

var _ SyncedData = (*SyncedDataManager)(nil)

// copyHookForTest, when non-nil, runs inside publishHeadStateLocked's writeLock
// section immediately before copying the incoming state. Tests use it to
// pause a writer at a known point and prove other operations do or do not
// block on it.
var copyHookForTest func()

// izarUpgradeHookForTest, when non-nil, runs after get_head_state processed the state of root and before it stores it.
var izarUpgradeHookForTest func(root common.Hash)

type SyncedDataManager struct {
	enabled bool
	cfg     *clparams.BeaconChainConfig

	selectedHead atomic.Pointer[headIdentity]
	stateHead    atomic.Pointer[headIdentity]

	headState         *state.CachingBeaconState
	previousHeadState *state.CachingBeaconState
	spareHeadState    *state.CachingBeaconState

	nextEpochStates NextEpochStates
	izarUpgrade     atomic.Pointer[izarUpgrade]
	izarStoreMu     sync.Mutex

	accessLock sync.RWMutex // lock used for accessing atomic methods
	mu         sync.RWMutex
	writeLock  sync.Mutex // serializes publishHeadStateLocked callers; held across the copy so writers cannot overtake each other
}

// maxIzarUpgradeEpochs bounds the epochs that get_head_state processes a pre-Izar head through. It is the stall
// horizon of attestation gossip, so a first Izar block after a short stall still gets validated.
const maxIzarUpgradeEpochs = 4

// NextEpochStates holds one head state processed to the first slot of a later epoch, keyed by the head block root.
// SetNextEpochState reports whether it keeps the state. A kept state belongs to the store: a block import can take
// and change it, so it is read only through ViewNextEpochState.
type NextEpochStates interface {
	ViewNextEpochState(parentRoot common.Hash, slot uint64, fn func(*state.CachingBeaconState) error) (bool, error)
	SetNextEpochState(parentRoot common.Hash, state *state.CachingBeaconState) bool
}

// izarUpgrade is one computation of get_head_state for a pre-Izar head. Callers wait on done. Then the result is in
// nextEpochStates if stored is set, else in state.
type izarUpgrade struct {
	root   common.Hash
	done   chan struct{}
	state  *state.CachingBeaconState
	stored bool
	err    error
}

var (
	// errIzarHeadMoved makes ViewHeadStateForEpoch read the head again.
	errIzarHeadMoved = errors.New("head moved during the izar upgrade")
	// errIzarUpgradeAborted is the result of a computation that panicked. Its record is removed, so the next caller
	// computes again.
	errIzarUpgradeAborted = errors.New("izar upgrade of the head state did not finish")
)

type headIdentity struct {
	root common.Hash
	slot uint64
}

// HeadStateVersion identifies a single head state publication. It can be retained
// and compared after the state view ends.
type HeadStateVersion struct {
	identity *headIdentity
}

func NewSyncedDataManager(cfg *clparams.BeaconChainConfig, enabled bool) *SyncedDataManager {
	return &SyncedDataManager{
		enabled: enabled,
		cfg:     cfg,
	}
}

func (s *SyncedDataManager) OnSelectedHead(blockRoot common.Hash, blockSlot uint64) {
	if !s.enabled {
		return
	}
	s.selectedHead.Store(&headIdentity{root: blockRoot, slot: blockSlot})
}

func (s *SyncedDataManager) SelectedHead() (common.Hash, uint64, bool) {
	if !s.enabled {
		return common.Hash{}, 0, false
	}
	head := s.selectedHead.Load()
	if head == nil {
		return common.Hash{}, 0, false
	}
	return head.root, head.slot, true
}

// OnHeadState updates the current head state and tracks the previous state.
func (s *SyncedDataManager) OnHeadState(newState *state.CachingBeaconState) error {
	if !s.enabled {
		return nil
	}
	s.writeLock.Lock()
	defer s.writeLock.Unlock()

	root, err := newState.BlockRoot()
	if err != nil {
		return err
	}
	return s.publishHeadStateLocked(newState, common.Hash(root))
}

// OnHeadStateWithBlockRoot updates the head state with a known block root,
// avoiding recomputation of BlockRoot() which can produce incorrect results
// when the state's incremental hashing cache has been dirtied by operations
// like unrealized justification/finality processing.
func (s *SyncedDataManager) OnHeadStateWithBlockRoot(newState *state.CachingBeaconState, blockRoot common.Hash) error {
	if !s.enabled {
		return nil
	}
	s.writeLock.Lock()
	defer s.writeLock.Unlock()
	return s.publishHeadStateLocked(newState, blockRoot)
}

// OnOwnedHeadStateWithBlockRoot takes ownership of and publishes a state without copying it.
func (s *SyncedDataManager) OnOwnedHeadStateWithBlockRoot(newState *state.CachingBeaconState, blockRoot common.Hash) error {
	if !s.enabled {
		return nil
	}
	s.writeLock.Lock()
	defer s.writeLock.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accessLock.Lock()
	defer s.accessLock.Unlock()

	if newState == nil {
		return errors.New("owned head state is nil")
	}
	if newState == s.headState || newState == s.previousHeadState || newState == s.spareHeadState {
		return errors.New("owned head state is already managed")
	}

	if s.spareHeadState == nil {
		s.spareHeadState = s.previousHeadState
	}
	s.previousHeadState = s.headState
	s.headState = newState
	s.stateHead.Store(&headIdentity{root: blockRoot, slot: newState.Slot()})
	return nil
}

// TakeSpareHeadState removes and returns the state the last head rotation dropped, or nil. The caller owns it and may
// overwrite it.
func (s *SyncedDataManager) TakeSpareHeadState() *state.CachingBeaconState {
	s.writeLock.Lock()
	defer s.writeLock.Unlock()
	spare := s.spareHeadState
	s.spareHeadState = nil
	return spare
}

// publishHeadStateLocked materializes newState into a standalone copy and
// swaps it in as the head state, demoting the current head state to
// previous. Callers must hold writeLock for the duration of whatever work
// determines blockRoot as well as this call, so a writer cannot be
// overtaken and overwritten by a writer that started later but finishes
// resolving its root or copying its state faster; readers only ever wait
// for the pointer swap below.
func (s *SyncedDataManager) publishHeadStateLocked(newState *state.CachingBeaconState, blockRoot common.Hash) error {
	copied, err := s.copyState(newState, s.spareHeadState)
	s.spareHeadState = nil
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.accessLock.Lock()
	defer s.accessLock.Unlock()

	s.spareHeadState = s.previousHeadState
	s.previousHeadState = s.headState
	s.headState = copied
	s.stateHead.Store(&headIdentity{root: blockRoot, slot: newState.Slot()})
	return nil
}

// copyState performs the copy that publishHeadStateLocked swaps in. copyHookForTest,
// when set, runs immediately before it - bundled into the same call so that
// wherever the copy ends up relative to other locks, the hook's pause point
// moves with it.
func (s *SyncedDataManager) copyState(newState, dst *state.CachingBeaconState) (*state.CachingBeaconState, error) {
	if copyHookForTest != nil {
		copyHookForTest()
	}
	if dst == nil || dst.BeaconConfig() != newState.BeaconConfig() {
		return newState.Copy()
	}
	return dst, newState.CopyInto(dst)
}

// ViewHeadState gives read-only access to the head state. fn must not keep the
// state, or anything that points into its storage, after it returns: a later
// publish may overwrite it in place. fn must not read fork-choice states: a
// state read from disk takes this view again, and a nested read lock deadlocks
// once a writer waits.
func (s *SyncedDataManager) ViewHeadState(fn ViewHeadStateFn) error {
	if !s.enabled || s.stateHead.Load() == nil {
		return ErrNotSynced
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.stateHead.Load() == nil || s.headState == nil {
		return ErrNotSynced
	}
	if dbg.CaplinSyncedDataMangerDeadlockDetection {
		trace := dbg.Stack()
		ch := make(chan struct{})
		go func() {
			select {
			case <-time.After(100 * time.Second):
				fmt.Println("ViewHeadState timeout", trace)
			case <-ch:
				return
			}
		}()
		defer close(ch)
	}
	if err := fn(s.headState); err != nil {
		return err
	}
	return nil
}

func (s *SyncedDataManager) ActiveValidatorCount() uint64 {
	var count uint64
	if err := s.ViewHeadState(func(headState *state.CachingBeaconState) error {
		count = uint64(len(headState.GetActiveValidatorsIndices(state.Epoch(headState))))
		return nil
	}); err != nil {
		return 0
	}
	return count
}

func (s *SyncedDataManager) ViewHeadStateWithIdentity(fn ViewHeadStateWithIdentityFn) error {
	return s.ViewHeadState(func(headState *state.CachingBeaconState) error {
		head := s.stateHead.Load()
		if head == nil {
			return ErrNotSynced
		}
		return fn(headState, head.root, head.slot)
	})
}

// SetNextEpochStates makes get_head_state read and store its upgraded state in states. Call it before the first
// ViewHeadStateForEpoch.
func (s *SyncedDataManager) SetNextEpochStates(states NextEpochStates) {
	s.nextEpochStates = states
}

// ViewHeadStateForEpoch is get_head_state for a message of the given epoch: from the Izar fork epoch on, a head
// state from before the upgrade is replaced by that state processed to the first slot of the fork epoch. That state
// is computed once per head root. fn gets the root and slot of the head block.
func (s *SyncedDataManager) ViewHeadStateForEpoch(epoch uint64, fn ViewHeadStateWithIdentityFn) error {
	for {
		var (
			root           common.Hash
			slot, izarSlot uint64
			upgrade        bool
		)
		if err := s.ViewHeadStateWithIdentity(func(headState *state.CachingBeaconState, headRoot common.Hash, headSlot uint64) error {
			if headState.Version() >= clparams.IzarVersion {
				if s.izarUpgrade.Load() != nil {
					s.izarUpgrade.Store(nil)
				}
				return fn(headState, headRoot, headSlot)
			}
			izarForkEpoch := headState.BeaconConfig().IzarForkEpoch
			if epoch < izarForkEpoch {
				return fn(headState, headRoot, headSlot)
			}
			if izarForkEpoch-state.Epoch(headState) > maxIzarUpgradeEpochs {
				return ErrHeadFarBeforeIzar
			}
			root, slot, izarSlot, upgrade = headRoot, headSlot, izarForkEpoch*headState.BeaconConfig().SlotsPerEpoch, true
			return nil
		}); err != nil || !upgrade {
			return err
		}
		err := s.viewIzarHeadState(root, izarSlot, func(upgraded *state.CachingBeaconState) error {
			return fn(upgraded, root, slot)
		})
		if !errors.Is(err, errIzarHeadMoved) {
			return err
		}
	}
}

func (s *SyncedDataManager) viewIzarHeadState(root common.Hash, izarSlot uint64, fn func(*state.CachingBeaconState) error) error {
	for {
		if s.nextEpochStates != nil {
			if found, err := s.nextEpochStates.ViewNextEpochState(root, izarSlot, fn); found || err != nil {
				return err
			}
		}
		upgrade := s.izarUpgrade.Load()
		if upgrade == nil || upgrade.root != root || upgrade.doneAndStored() {
			// Compute it when no computation is known for root, or when the store lost the state it kept: a block
			// import on root took it, or the state of another head replaced it.
			var err error
			if upgrade, err = s.startIzarUpgrade(upgrade, root, izarSlot); err != nil {
				return err
			}
			if upgrade == nil {
				continue
			}
		}
		<-upgrade.done
		if upgrade.err != nil {
			return upgrade.err
		}
		if !upgrade.stored {
			return fn(upgrade.state)
		}
	}
}

func (u *izarUpgrade) doneAndStored() bool {
	select {
	case <-u.done:
		return u.stored
	default:
		return false
	}
}

// startIzarUpgrade computes get_head_state for root if root is the head and no other caller replaced prev first. It
// returns the upgrade to wait for, nil to look again, or errIzarHeadMoved.
func (s *SyncedDataManager) startIzarUpgrade(prev *izarUpgrade, root common.Hash, izarSlot uint64) (*izarUpgrade, error) {
	upgrade := &izarUpgrade{root: root, done: make(chan struct{}), err: errIzarUpgradeAborted}
	defer func() {
		if errors.Is(upgrade.err, errIzarUpgradeAborted) {
			s.izarUpgrade.CompareAndSwap(upgrade, nil)
		}
		close(upgrade.done)
	}()
	var (
		upgraded *state.CachingBeaconState
		swapped  bool
	)
	err := s.ViewHeadStateWithIdentity(func(headState *state.CachingBeaconState, headRoot common.Hash, _ uint64) error {
		if headRoot != root {
			return errIzarHeadMoved
		}
		if swapped = s.izarUpgrade.CompareAndSwap(prev, upgrade); !swapped {
			return nil
		}
		var err error
		upgraded, err = headState.Copy()
		return err
	})
	if !swapped {
		return nil, err
	}
	if err == nil {
		err = transition.AdvanceToEpochStart(upgraded, izarSlot)
	}
	if err != nil {
		upgrade.err = fmt.Errorf("process head state to the izar fork: %w", err)
		return upgrade, nil
	}
	if izarUpgradeHookForTest != nil {
		izarUpgradeHookForTest(root)
	}
	upgrade.stored = s.storeIzarHeadState(upgrade, upgraded)
	if !upgrade.stored {
		upgrade.state = upgraded
	}
	upgrade.err = nil
	return upgrade, nil
}

// storeIzarHeadState stores the state of the newest computation only: a newer one exists only when the root of upgrade
// is no longer the head. The lock keeps an older computation from storing after a newer one.
func (s *SyncedDataManager) storeIzarHeadState(upgrade *izarUpgrade, upgraded *state.CachingBeaconState) bool {
	if s.nextEpochStates == nil {
		return false
	}
	s.izarStoreMu.Lock()
	defer s.izarStoreMu.Unlock()
	return s.izarUpgrade.Load() == upgrade && s.nextEpochStates.SetNextEpochState(upgrade.root, upgraded)
}

// ViewHeadStateWithVersion gives read-only access to a head state and its publication
// version under the same lock. The state has the same lifetime as in ViewHeadState.
func (s *SyncedDataManager) ViewHeadStateWithVersion(fn func(*state.CachingBeaconState, HeadStateVersion) error) error {
	return s.ViewHeadState(func(headState *state.CachingBeaconState) error {
		return fn(headState, HeadStateVersion{identity: s.stateHead.Load()})
	})
}

// ViewPreviousHeadState gives read-only access to the previous head state. fn must
// not keep the state, or anything that points into its storage, after it returns:
// a later publish may overwrite it in place.
func (s *SyncedDataManager) ViewPreviousHeadState(fn ViewHeadStateFn) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.previousHeadState == nil {
		return ErrPreviousStateNotAvailable
	}
	return fn(s.previousHeadState)
}

func (s *SyncedDataManager) Syncing() bool {
	return s.stateHead.Load() == nil
}

func (s *SyncedDataManager) HeadSlot() uint64 {
	head := s.stateHead.Load()
	if !s.enabled || head == nil {
		return 0
	}
	return head.slot
}

func (s *SyncedDataManager) HeadRoot() common.Hash {
	head := s.stateHead.Load()
	if !s.enabled || head == nil {
		return common.Hash{}
	}
	return head.root
}

func (s *SyncedDataManager) StateHead() (common.Hash, uint64, bool) {
	if !s.enabled {
		return common.Hash{}, 0, false
	}
	head := s.stateHead.Load()
	if head == nil {
		return common.Hash{}, 0, false
	}
	return head.root, head.slot, true
}

func (s *SyncedDataManager) SelectedHeadMatchesPublished() bool {
	if !s.enabled {
		return false
	}
	selected := s.selectedHead.Load()
	if testHookAfterSelectedHeadLoad != nil {
		testHookAfterSelectedHeadLoad()
	}
	published := s.stateHead.Load()
	current := s.selectedHead.Load()
	return selected != nil && published != nil && current != nil && selected.root == published.root && current.root == selected.root
}

var testHookAfterSelectedHeadLoad func()

func (s *SyncedDataManager) CommitteeCount(epoch uint64) uint64 {
	s.accessLock.RLock()
	defer s.accessLock.RUnlock()
	if s.headState == nil {
		return 0
	}
	return s.headState.CommitteeCount(epoch)
}

func (s *SyncedDataManager) UnsetHeadState() {
	s.writeLock.Lock()
	defer s.writeLock.Unlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	s.accessLock.Lock()
	defer s.accessLock.Unlock()
	s.stateHead.Store(nil)
	s.selectedHead.Store(nil)
	s.headState = nil
	s.previousHeadState = nil
	s.spareHeadState = nil
}

func (s *SyncedDataManager) ValidatorPublicKeyByIndex(index int) (common.Bytes48, error) {
	s.accessLock.RLock()
	defer s.accessLock.RUnlock()
	if s.headState == nil {
		return common.Bytes48{}, ErrNotSynced
	}
	pk, err := s.headState.ValidatorPublicKey(index)
	if err != nil {
		return common.Bytes48{}, err
	}
	return common.Bytes48(pk), nil
}

func (s *SyncedDataManager) ValidatorIndexByPublicKey(pubkey common.Bytes48) (uint64, bool, error) {
	s.accessLock.RLock()
	defer s.accessLock.RUnlock()
	if s.headState == nil {
		return 0, false, ErrNotSynced
	}
	ret, found := s.headState.ValidatorIndexByPubkey(pubkey)
	return ret, found, nil
}

func (s *SyncedDataManager) HistoricalRootElementAtIndex(index int) (common.Hash, error) {
	s.accessLock.RLock()
	defer s.accessLock.RUnlock()
	if s.headState == nil {
		return common.Hash{}, ErrNotSynced
	}
	if s.headState.HistoricalRootsLength() <= uint64(index) {
		return common.Hash{}, errors.New("HistoricalRootElementAtIndex: index out of range")
	}

	return s.headState.HistoricalRoot(index), nil
}

func (s *SyncedDataManager) HistoricalSummaryElementAtIndex(index int) (*cltypes.HistoricalSummary, error) {
	s.accessLock.RLock()
	defer s.accessLock.RUnlock()
	if s.headState == nil {
		return nil, ErrNotSynced
	}
	if s.headState.HistoricalSummariesLength() <= uint64(index) {
		return nil, errors.New("HistoricalSummaryElementAtIndex: index out of range")
	}

	return s.headState.HistoricalSummary(index), nil
}
