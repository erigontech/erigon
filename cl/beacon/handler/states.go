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

package handler

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/db/kv"
)

func (a *ApiHandler) blockRootFromStateId(tx kv.Tx, stateId *beaconhttp.SegmentID) (root common.Hash, httpStatusErr int, err error) {
	switch {
	case stateId.Head():
		root, _, httpStatusErr, err = a.getStateHead()
		return
	case stateId.Finalized():
		root = a.forkchoiceStore.FinalizedCheckpoint().Root
		return
	case stateId.Justified():
		root = a.forkchoiceStore.JustifiedCheckpoint().Root
		return
	case stateId.Genesis():
		root, err = beacon_indicies.ReadCanonicalBlockRoot(tx, 0)
		if err != nil {
			return common.Hash{}, http.StatusInternalServerError, err
		}
		if root == (common.Hash{}) {
			return common.Hash{}, http.StatusNotFound, errors.New("genesis block not found")
		}
		return
	case stateId.GetSlot() != nil:
		root, err = beacon_indicies.ReadCanonicalBlockRoot(tx, *stateId.GetSlot())
		if err != nil {
			return common.Hash{}, http.StatusInternalServerError, err
		}
		if root == (common.Hash{}) {
			return common.Hash{}, http.StatusNotFound, fmt.Errorf("block not found %d", *stateId.GetSlot())
		}
		return
	case stateId.GetRoot() != nil:
		root, err = beacon_indicies.ReadBlockRootByStateRoot(tx, *stateId.GetRoot())
		if err != nil {
			return common.Hash{}, http.StatusInternalServerError, err
		}
		return
	default:
		return common.Hash{}, http.StatusInternalServerError, errors.New("cannot parse state id")
	}
}

// emptySlot is a canonical slot that holds no block. Its state is the post-state
// of the latest canonical block before it, advanced through the empty slots.
type emptySlot struct {
	slot       uint64
	parentRoot common.Hash
	parentSlot uint64
}

// emptySlotFromStateId returns nil when stateId does not name an empty slot. The
// parent link of the next canonical block proves that the slot is empty, so a
// slot the block index does not cover is not taken for an empty one.
func emptySlotFromStateId(tx kv.Tx, stateId *beaconhttp.SegmentID) (*emptySlot, error) {
	slot := stateId.GetSlot()
	if slot == nil {
		return nil, nil
	}
	var (
		nextRoot common.Hash
		nextSlot uint64
	)
	if err := beacon_indicies.RangeBlockRoots(tx, *slot, math.MaxUint64, func(s uint64, root common.Hash) bool {
		nextSlot, nextRoot = s, root
		return false
	}); err != nil {
		return nil, err
	}
	if nextRoot == (common.Hash{}) || nextSlot <= *slot {
		return nil, nil
	}
	next, _, err := beacon_indicies.ReadSignedHeaderByBlockRoot(tx, nextRoot)
	if err != nil || next == nil {
		return nil, err
	}
	parent, _, err := beacon_indicies.ReadSignedHeaderByBlockRoot(tx, next.Header.ParentRoot)
	if err != nil || parent == nil || parent.Header.Slot >= *slot {
		return nil, err
	}
	return &emptySlot{slot: *slot, parentRoot: next.Header.ParentRoot, parentSlot: parent.Header.Slot}, nil
}

// emptySlotState returns the state at an empty slot. Other requests read the
// same state, so the caller must not change it.
func (a *ApiHandler) emptySlotState(ctx context.Context, tx kv.Tx, empty *emptySlot) (*state.CachingBeaconState, error) {
	return a.emptySlotStates.get(ctx, *empty, func() (*state.CachingBeaconState, error) {
		return a.buildEmptySlotState(ctx, tx, empty)
	})
}

func (a *ApiHandler) buildEmptySlotState(ctx context.Context, tx kv.Tx, empty *emptySlot) (*state.CachingBeaconState, error) {
	st, err := a.forkchoiceStore.GetOwnedStateAtBlockRoot(empty.parentRoot, nil)
	if err != nil && !errors.Is(err, fork_graph.ErrStateNotFound) {
		return nil, err
	}
	// The fork choice may hold the parent state already advanced past the slot.
	if st == nil || st.Slot() > empty.slot {
		if st, err = a.stateReader.ReadHistoricalState(ctx, tx, empty.parentSlot); err != nil {
			return nil, err
		}
		if st == nil {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read state at slot %d", empty.slot))
		}
		// The reader fills the state fields, not the caches a transition reads.
		if err := st.InitBeaconState(); err != nil {
			return nil, err
		}
	}
	if st.Slot() < empty.slot {
		if err := transition.DefaultMachine.ProcessSlots(st, empty.slot); err != nil {
			return nil, err
		}
	}
	return st, nil
}

// stateAtEmptySlot returns a nil state when stateId does not name an empty slot.
func (a *ApiHandler) stateAtEmptySlot(ctx context.Context, tx kv.Tx, stateId *beaconhttp.SegmentID) (*state.CachingBeaconState, *emptySlot, error) {
	empty, err := emptySlotFromStateId(tx, stateId)
	if err != nil || empty == nil {
		return nil, nil, err
	}
	st, err := a.emptySlotState(ctx, tx, empty)
	if err != nil {
		return nil, nil, err
	}
	return st, empty, nil
}

// blockRootOrEmptySlot resolves stateId to an empty slot, or else to a block root.
func (a *ApiHandler) blockRootOrEmptySlot(tx kv.Tx, stateId *beaconhttp.SegmentID) (common.Hash, *emptySlot, error) {
	empty, err := emptySlotFromStateId(tx, stateId)
	if err != nil || empty != nil {
		return common.Hash{}, empty, err
	}
	root, httpStatus, err := a.blockRootFromStateId(tx, stateId)
	if err != nil {
		return common.Hash{}, nil, beaconhttp.NewEndpointError(httpStatus, err)
	}
	return root, nil, nil
}

func (a *ApiHandler) emptySlotResponse(data any, empty *emptySlot) *beaconhttp.BeaconResponse {
	return newBeaconResponse(data).
		WithOptimistic(a.forkchoiceStore.IsRootOptimistic(empty.parentRoot)).
		WithFinalized(empty.slot <= a.forkchoiceStore.FinalizedSlot())
}

type rootResponse struct {
	Root common.Hash `json:"root"`
}

func previousVersion(v clparams.StateVersion) clparams.StateVersion {
	if v == clparams.Phase0Version {
		return clparams.Phase0Version
	}
	return v - 1
}

func (a *ApiHandler) getStateFork(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	if empty, err := emptySlotFromStateId(tx, blockId); err != nil {
		return nil, err
	} else if empty != nil {
		return a.emptySlotResponse(a.forkAtSlot(empty.slot), empty), nil
	}
	root, httpStatus, err := a.blockRootFromStateId(tx, blockId)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(httpStatus, err)
	}

	isOptimistic := a.forkchoiceStore.IsRootOptimistic(root)
	slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
	if err != nil {
		return nil, err
	}
	if slot == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read block slot: %x", root))
	}
	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, *slot)
	if err != nil {
		return nil, err
	}
	finalizedSlot := a.forkchoiceStore.FinalizedCheckpoint().Epoch * a.beaconChainCfg.SlotsPerEpoch

	return newBeaconResponse(a.forkAtSlot(*slot)).WithOptimistic(isOptimistic).
		WithFinalized(canonicalRoot == root && *slot <= finalizedSlot), nil
}

func (a *ApiHandler) forkAtSlot(slot uint64) *cltypes.Fork {
	stateVersion := a.beaconChainCfg.GetCurrentStateVersion(slot / a.beaconChainCfg.SlotsPerEpoch)
	return &cltypes.Fork{
		PreviousVersion: utils.Uint32ToBytes4(a.beaconChainCfg.GetForkVersionByVersion(previousVersion(stateVersion))),
		CurrentVersion:  utils.Uint32ToBytes4(a.beaconChainCfg.GetForkVersionByVersion(stateVersion)),
		Epoch:           a.beaconChainCfg.GetForkEpochByVersion(stateVersion),
	}
}

func (a *ApiHandler) getStateRoot(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	if empty, err := emptySlotFromStateId(tx, blockId); err != nil {
		return nil, err
	} else if empty != nil {
		stateRoot, err := a.stateRootAtEmptySlot(ctx, tx, empty)
		if err != nil {
			return nil, err
		}
		return a.emptySlotResponse(&rootResponse{Root: stateRoot}, empty), nil
	}
	root, httpStatus, err := a.blockRootFromStateId(tx, blockId)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(httpStatus, err)
	}

	stateRoot, err := beacon_indicies.ReadStateRootByBlockRoot(tx, root)
	if err != nil {
		return nil, err
	}
	if stateRoot == (common.Hash{}) {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read block header: %x", root))
	}

	isOptimistic := a.forkchoiceStore.IsRootOptimistic(root)
	slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
	if err != nil {
		return nil, err
	}
	if slot == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read block header: %x", root))
	}
	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, *slot)
	if err != nil {
		return nil, err
	}

	return newBeaconResponse(&rootResponse{Root: stateRoot}).
		WithOptimistic(isOptimistic).
		WithFinalized(canonicalRoot == root && *slot <= a.forkchoiceStore.FinalizedSlot()), nil
}

// stateRootAtEmptySlot reads the root the state history records for every slot,
// and hashes the advanced state where that history does not reach the slot.
func (a *ApiHandler) stateRootAtEmptySlot(ctx context.Context, tx kv.Tx, empty *emptySlot) (common.Hash, error) {
	snRoTx := a.caplinStateSnapshots.View()
	defer snRoTx.Close()
	recorded, err := state_accessors.GetValFnTxAndSnapshot(tx, snRoTx)(kv.StateRoot, base_encoding.Encode64ToBytes4(empty.slot))
	if err != nil {
		return common.Hash{}, err
	}
	if len(recorded) == length.Hash {
		return common.BytesToHash(recorded), nil
	}
	shared, err := a.emptySlotState(ctx, tx, empty)
	if err != nil {
		return common.Hash{}, err
	}
	return a.emptySlotStates.stateRoot(ctx, shared, func() (common.Hash, error) {
		// Hashing updates the hash caches of a state.
		st, err := shared.Copy()
		if err != nil {
			return common.Hash{}, err
		}
		return st.HashSSZ()
	})
}

func (a *ApiHandler) getFullState(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	if st, empty, err := a.stateAtEmptySlot(ctx, tx, blockId); err != nil {
		return nil, err
	} else if st != nil {
		return a.emptySlotResponse(st, empty).
			WithHeader("Eth-Consensus-Version", st.Version().String()).
			WithVersion(st.Version()), nil
	}
	blockRoot, httpStatus, err := a.blockRootFromStateId(tx, blockId)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(httpStatus, err)
	}

	slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, blockRoot)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, fmt.Errorf("could not read block slot: %x", blockRoot))
	}
	if slot == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read block slot: %x", blockRoot))
	}
	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, *slot)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, fmt.Errorf("could not read canonical block root: %x", blockRoot))
	}

	state, err := a.forkchoiceStateAtBlockSlot(blockId, blockRoot, *slot)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, err)
	}
	if state == nil {
		slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, blockRoot)
		if err != nil {
			return nil, err
		}
		// Sanity checks slot and canonical data.
		if slot == nil {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read block slot: %x", blockRoot))
		}
		canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, *slot)
		if err != nil {
			return nil, err
		}
		if canonicalRoot != blockRoot {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read state: %x", blockRoot))
		}
		historicalState, err := a.stateReader.ReadHistoricalState(ctx, tx, *slot)
		if err != nil {
			return nil, err
		}
		if historicalState == nil {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read state: %x", blockRoot))
		}
		state = historicalState
	}

	return newBeaconResponse(state).
		WithHeader("Eth-Consensus-Version", state.Version().String()).
		WithFinalized(canonicalRoot == blockRoot && *slot <= a.forkchoiceStore.FinalizedSlot()).
		WithVersion(state.Version()).
		WithOptimistic(a.forkchoiceStore.IsRootOptimistic(blockRoot)), nil
}

type finalityCheckpointsResponse struct {
	FinalizedCheckpoint         solid.Checkpoint `json:"finalized"`
	CurrentJustifiedCheckpoint  solid.Checkpoint `json:"current_justified"`
	PreviousJustifiedCheckpoint solid.Checkpoint `json:"previous_justified"`
}

func (a *ApiHandler) getFinalityCheckpoints(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	if st, empty, err := a.stateAtEmptySlot(ctx, tx, blockId); err != nil {
		return nil, err
	} else if st != nil {
		return a.emptySlotResponse(finalityCheckpointsResponse{
			FinalizedCheckpoint:         st.FinalizedCheckpoint(),
			CurrentJustifiedCheckpoint:  st.CurrentJustifiedCheckpoint(),
			PreviousJustifiedCheckpoint: st.PreviousJustifiedCheckpoint(),
		}, empty), nil
	}
	blockRoot, httpStatus, err := a.blockRootFromStateId(tx, blockId)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(httpStatus, err)
	}

	isOptimistic := a.forkchoiceStore.IsRootOptimistic(blockRoot)
	slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, blockRoot)
	if err != nil {
		return nil, err
	}
	if slot == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read block slot: %x", blockRoot))
	}

	finalizedCheckpoint, currentJustifiedCheckpoint, previousJustifiedCheckpoint, ok := a.forkchoiceStore.GetFinalityCheckpoints(blockRoot)
	snRoTx := a.caplinStateSnapshots.View()
	defer snRoTx.Close()

	stateGetter := state_accessors.GetValFnTxAndSnapshot(tx, snRoTx)
	if !ok {
		currentJustifiedCheckpoint, previousJustifiedCheckpoint, finalizedCheckpoint, ok, err = state_accessors.ReadCheckpoints(stateGetter, a.beaconChainCfg.RoundSlotToEpoch(*slot), a.beaconChainCfg)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
		}
		if !ok {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read checkpoints: %x, %d", blockRoot, a.beaconChainCfg.RoundSlotToEpoch(*slot)))
		}
	}
	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, *slot)
	if err != nil {
		return nil, err
	}

	return newBeaconResponse(finalityCheckpointsResponse{
		FinalizedCheckpoint:         finalizedCheckpoint,
		CurrentJustifiedCheckpoint:  currentJustifiedCheckpoint,
		PreviousJustifiedCheckpoint: previousJustifiedCheckpoint,
	}).WithFinalized(canonicalRoot == blockRoot && *slot <= a.forkchoiceStore.FinalizedSlot()).WithOptimistic(isOptimistic), nil
}

type syncCommitteesResponse struct {
	Validators          []string   `json:"validators"`
	ValidatorAggregates [][]string `json:"validator_aggregates"`
}

func (a *ApiHandler) getSyncCommittees(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	if empty, err := emptySlotFromStateId(tx, blockId); err != nil {
		return nil, err
	} else if empty != nil {
		return a.syncCommitteesAtEmptySlot(ctx, tx, r, empty)
	}
	blockRoot, httpStatus, err := a.blockRootFromStateId(tx, blockId)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(httpStatus, err)
	}

	isOptimistic := a.forkchoiceStore.IsRootOptimistic(blockRoot)
	slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, blockRoot)
	if err != nil {
		return nil, err
	}
	if slot == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read block slot: %x", blockRoot))
	}

	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, *slot)
	if err != nil {
		return nil, err
	}
	canonical := canonicalRoot == blockRoot
	members, _, err := a.syncCommitteeAtBlock(r, tx, blockId, blockRoot, *slot, canonical)
	if err != nil {
		return nil, err
	}

	return newBeaconResponse(a.listSyncCommittee(members)).
		WithOptimistic(isOptimistic).
		WithFinalized(canonical && *slot <= a.forkchoiceStore.FinalizedSlot()), nil
}

func (a *ApiHandler) syncCommitteesAtEmptySlot(ctx context.Context, tx kv.Tx, r *http.Request, empty *emptySlot) (*beaconhttp.BeaconResponse, error) {
	if err := a.requireSyncCommittee(empty.slot / a.beaconChainCfg.SlotsPerEpoch); err != nil {
		return nil, err
	}
	next, err := a.nextSyncCommitteeRequested(r, empty.slot)
	if err != nil {
		return nil, err
	}
	members, _, err := a.cachedSyncCommittee(tx, empty.parentRoot, empty.parentSlot, empty.slot, next, false)
	if err != nil {
		return nil, err
	}
	if members != nil {
		return a.emptySlotResponse(a.listSyncCommittee(members), empty), nil
	}
	st, err := a.emptySlotState(ctx, tx, empty)
	if errors.Is(err, historical_states_reader.ErrDumpNotFound) {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, err)
	}
	if err != nil {
		return nil, err
	}
	committee := st.CurrentSyncCommittee()
	if next {
		committee = st.NextSyncCommittee()
	}
	members, err = st.SyncCommitteeMembers(committee)
	if err != nil {
		return nil, err
	}
	return a.emptySlotResponse(a.listSyncCommittee(members), empty), nil
}

// nextSyncCommitteeRequested reports whether the epoch of the request is in the
// sync committee period after the one of a state at stateSlot.
func (a *ApiHandler) nextSyncCommitteeRequested(r *http.Request, stateSlot uint64) (bool, error) {
	queryEpoch, err := beaconhttp.Uint64FromQueryParams(r, "epoch")
	if err != nil || queryEpoch == nil {
		return false, err
	}
	if err := a.requireSyncCommittee(*queryEpoch); err != nil {
		return false, err
	}
	statePeriod := a.beaconChainCfg.SyncCommitteePeriod(stateSlot)
	switch *queryEpoch / a.beaconChainCfg.EpochsPerSyncCommitteePeriod {
	case statePeriod:
		return false, nil
	case statePeriod + 1:
		return true, nil
	}
	return false, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("epoch is outside the sync committee period of the state"))
}

func (a *ApiHandler) cachedSyncCommittee(tx kv.Tx, root common.Hash, blockSlot, stateSlot uint64, next, rewards bool) ([]state.SyncCommitteeMember, uint64, error) {
	cfg := a.beaconChainCfg
	blockPeriod := cfg.SyncCommitteePeriod(blockSlot)
	period := cfg.SyncCommitteePeriod(stateSlot)
	wantPeriod := period
	if next {
		wantPeriod++
	}
	if store, ok := a.forkchoiceStore.(interface {
		PrePQSyncCommittee(common.Hash, uint64, bool) ([]state.SyncCommitteeMember, uint64)
	}); ok && (wantPeriod == blockPeriod || wantPeriod == blockPeriod+1) {
		if members, balance := store.PrePQSyncCommittee(root, blockSlot, wantPeriod != blockPeriod); members != nil {
			return members, balance, nil
		}
	}
	if cfg.IzarForkEpoch != cfg.FarFutureEpoch {
		return nil, 0, nil
	}
	committee, err := a.cachedCanonicalSyncCommittee(tx, period, next)
	if err == nil && committee == nil && !next && period == blockPeriod+1 {
		committee, err = a.cachedCanonicalSyncCommittee(tx, blockPeriod, true)
	}
	if err != nil || committee == nil {
		return nil, 0, err
	}
	var balance uint64
	if rewards {
		var ok bool
		balance, ok = a.forkchoiceStore.TotalActiveBalance(root)
		if !ok || balance == 0 {
			return nil, 0, nil
		}
	}
	members, err := a.syncCommitteeMembersAtHead(tx, committee)
	if err != nil {
		return nil, 0, nil
	}
	return members, balance, nil
}

func (a *ApiHandler) cachedNamedSyncCommittee(r *http.Request, tx kv.Tx, root common.Hash) ([]state.SyncCommitteeMember, uint64, error) {
	store, ok := a.forkchoiceStore.(interface {
		SyncCommitteeStateSlot(common.Hash) (uint64, bool)
	})
	if !ok {
		return nil, 0, nil
	}
	slot, ok := store.SyncCommitteeStateSlot(root)
	if !ok {
		return nil, 0, nil
	}
	if err := a.requireSyncCommittee(slot / a.beaconChainCfg.SlotsPerEpoch); err != nil {
		return nil, 0, err
	}
	next, queryErr := a.nextSyncCommitteeRequested(r, slot)
	members, balance, err := a.cachedSyncCommittee(tx, root, slot, slot, next, false)
	if err != nil || members == nil {
		return nil, 0, err
	}
	return members, balance, queryErr
}

func (a *ApiHandler) syncCommitteeAtBlock(r *http.Request, tx kv.Tx, stateID *beaconhttp.SegmentID, root common.Hash, slot uint64, canonical bool) ([]state.SyncCommitteeMember, uint64, error) {
	named := stateID != nil && (stateID.Head() || stateID.Finalized() || stateID.Justified())
	if named && canonical {
		if members, balance, err := a.cachedNamedSyncCommittee(r, tx, root); err != nil || members != nil {
			return members, balance, err
		}
	}
	var st *state.CachingBeaconState
	var err error
	if named {
		st, err = a.forkchoiceStore.GetStateAtBlockRoot(root)
		if err != nil && !errors.Is(err, fork_graph.ErrStateNotFound) {
			return nil, 0, err
		}
		if st != nil {
			slot = st.Slot()
		}
	}
	if err := a.requireSyncCommittee(slot / a.beaconChainCfg.SlotsPerEpoch); err != nil {
		return nil, 0, err
	}
	var next bool
	var queryErr error
	if stateID != nil {
		next, queryErr = a.nextSyncCommitteeRequested(r, slot)
	}
	if st == nil && canonical {
		members, balance, err := a.cachedSyncCommittee(tx, root, slot, slot, next, stateID == nil)
		if err != nil {
			return nil, 0, err
		}
		if members != nil {
			return members, balance, queryErr
		}
	}
	if !named {
		st, err = a.forkchoiceStore.GetStateAtBlockRoot(root)
		if err != nil && !errors.Is(err, fork_graph.ErrStateNotFound) {
			return nil, 0, err
		}
		if st != nil && st.Slot() != slot {
			st = nil
		}
	}
	if st != nil {
		if !st.Version().HasSyncCommittee() {
			return nil, 0, beaconhttp.NewEndpointError(http.StatusBadRequest, state.ErrSyncCommitteeNotInState)
		}
		if queryErr != nil {
			return nil, 0, queryErr
		}
		committee := st.CurrentSyncCommittee()
		if next {
			committee = st.NextSyncCommittee()
		}
		members, err := st.SyncCommitteeMembers(committee)
		return members, st.GetTotalActiveBalance(), err
	}
	if !canonical {
		return nil, 0, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read state for block %x", root))
	}
	members, balance, err := a.historicalSyncCommittee(tx, root, slot, next, stateID == nil)
	if err != nil {
		return nil, 0, err
	}
	return members, balance, queryErr
}

func (a *ApiHandler) cachedCanonicalSyncCommittee(tx kv.Tx, period uint64, next bool) (*solid.SyncCommittee, error) {
	store, ok := a.forkchoiceStore.(interface {
		SyncCommitteesWithSource(uint64) (*solid.SyncCommittee, *solid.SyncCommittee, common.Hash, uint64)
	})
	if !ok {
		return nil, nil
	}
	current, following, root, slot := store.SyncCommitteesWithSource(period)
	if root == (common.Hash{}) || a.beaconChainCfg.SyncCommitteePeriod(slot) != period {
		return nil, nil
	}
	canonical, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
	if err != nil || canonical != root {
		return nil, err
	}
	if next {
		return following, nil
	}
	return current, nil
}

func (a *ApiHandler) syncCommitteeMembersAtHead(tx kv.Tx, committee *solid.SyncCommittee) ([]state.SyncCommitteeMember, error) {
	var members []state.SyncCommitteeMember
	err := a.syncedData.ViewHeadStateWithIdentity(func(head *state.CachingBeaconState, root common.Hash, _ uint64) error {
		if !head.Version().HasSyncCommittee() || root == (common.Hash{}) {
			return nil
		}
		header := head.LatestBlockHeader()
		canonical, err := beacon_indicies.ReadCanonicalBlockRoot(tx, header.Slot)
		if err != nil {
			return err
		}
		if canonical == (common.Hash{}) {
			slot, tip, err := beacon_indicies.ReadCanonicalHead(tx)
			if err != nil || tip == (common.Hash{}) || slot >= header.Slot || header.ParentRoot != tip {
				return err
			}
		} else if canonical != root {
			return nil
		}
		members, err = head.SyncCommitteeMembers(committee)
		return err
	})
	return members, err
}

func (a *ApiHandler) historicalSyncCommittee(tx kv.Tx, root common.Hash, slot uint64, next, rewards bool) ([]state.SyncCommitteeMember, uint64, error) {
	sn := a.caplinStateSnapshots.View()
	defer sn.Close()
	getter := state_accessors.GetValFnTxAndSnapshot(tx, sn)
	cfg := a.beaconChainCfg
	var balance uint64
	var committee *solid.SyncCommittee
	var err error
	if cfg.IzarForkEpoch == cfg.FarFutureEpoch && (!rewards || slot >= a.forkchoiceStore.LowestAvailableSlot()) {
		committee, err = a.cachedCanonicalSyncCommittee(tx, cfg.SyncCommitteePeriod(slot), next)
		if err != nil {
			return nil, 0, err
		}
	}
	if committee == nil {
		start := cfg.RoundSlotToSyncCommitteePeriod(slot)
		if next {
			committee, err = state_accessors.ReadNextSyncCommittee(getter, start)
		} else {
			committee, err = state_accessors.ReadCurrentSyncCommittee(getter, start)
		}
		if err != nil {
			return nil, 0, err
		}
		if committee == nil {
			return nil, 0, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read sync committees at slot %d", slot))
		}
	}
	if rewards {
		if slot < a.forkchoiceStore.LowestAvailableSlot() {
			data, err := state_accessors.ReadEpochData(getter, cfg.RoundSlotToEpoch(slot), cfg)
			if err != nil {
				return nil, 0, err
			}
			if data != nil {
				balance = data.TotalActiveBalance
			}
		} else {
			balance, _ = a.forkchoiceStore.TotalActiveBalance(root)
		}
		if balance == 0 {
			return nil, 0, beaconhttp.NewEndpointError(http.StatusNotFound, errors.New("total active balance not found"))
		}
	}
	members, err := a.syncCommitteeMembersAtHead(tx, committee)
	if err != nil || members != nil {
		return members, balance, err
	}
	ready, err := a.isStateReconstructed(tx, slot)
	if err != nil {
		return nil, 0, err
	}
	if !ready || !a.stateReader.ValidatorTableCovers(slot) {
		return nil, 0, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read state at slot %d", slot))
	}
	data, err := state_accessors.ReadSlotData(getter, slot)
	if err != nil {
		return nil, 0, err
	}
	if data == nil || !data.Version.HasSyncCommittee() {
		return nil, 0, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read sync committees at slot %d", slot))
	}
	validators, err := a.stateReader.ReadValidatorsForHistoricalState(tx, getter, slot)
	if errors.Is(err, historical_states_reader.ErrDumpNotFound) {
		return nil, 0, beaconhttp.NewEndpointError(http.StatusNotFound, err)
	}
	if err != nil {
		return nil, 0, historicalValidatorsError(err)
	}
	members, err = state.SyncCommitteeMembersFromValidators(committee, validators)
	return members, balance, err
}

func (a *ApiHandler) listSyncCommittee(members []state.SyncCommitteeMember) *syncCommitteesResponse {
	// Lastly construct the response
	validatorsPerSubcommittee := a.beaconChainCfg.SyncCommitteeSize / a.beaconChainCfg.SyncCommitteeSubnetCount
	response := syncCommitteesResponse{
		Validators:          make([]string, a.beaconChainCfg.SyncCommitteeSize),
		ValidatorAggregates: make([][]string, a.beaconChainCfg.SyncCommitteeSubnetCount),
	}
	for i, member := range members {
		idx := strconv.FormatUint(member.Index, 10)
		response.Validators[i] = idx
		// add the index to the subcommittee
		subCommitteeIndex := uint64(i) / validatorsPerSubcommittee
		if len(response.ValidatorAggregates[subCommitteeIndex]) == 0 {
			response.ValidatorAggregates[subCommitteeIndex] = make([]string, validatorsPerSubcommittee)
		}
		response.ValidatorAggregates[subCommitteeIndex][uint64(i)%validatorsPerSubcommittee] = idx
	}
	return &response
}

type randaoResponse struct {
	Randao common.Hash `json:"randao"`
}

func (a *ApiHandler) getRandao(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	if empty, err := emptySlotFromStateId(tx, blockId); err != nil {
		return nil, err
	} else if empty != nil {
		return a.randaoAtEmptySlot(ctx, tx, r, empty)
	}
	blockRoot, httpStatus, err := a.blockRootFromStateId(tx, blockId)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(httpStatus, err)
	}
	// Check if the block is optimistic
	isOptimistic := a.forkchoiceStore.IsRootOptimistic(blockRoot)

	epochReq, err := beaconhttp.Uint64FromQueryParams(r, "epoch")
	if err != nil {
		return nil, err
	}
	slotPtr, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, blockRoot)
	if err != nil {
		return nil, err
	}
	if slotPtr == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read block slot: %x", blockRoot))
	}
	slot := *slotPtr
	stateEpoch := slot / a.beaconChainCfg.SlotsPerEpoch
	epoch := stateEpoch
	if epochReq != nil {
		epoch = *epochReq
	}
	if !randaoMixAvailable(stateEpoch, epoch, a.beaconChainCfg.EpochsPerHistoricalVector) {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("epoch is out of range for the randao_mixes of the state"))
	}
	if mix, ok := a.forkchoiceStore.RandaoMix(blockRoot, epoch); ok {
		return newBeaconResponse(randaoResponse{Randao: mix}).
			WithFinalized(slot <= a.forkchoiceStore.FinalizedSlot()).
			WithOptimistic(isOptimistic), nil
	}
	// check if the block is canonical
	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
	if err != nil {
		return nil, err
	}
	if canonicalRoot != blockRoot {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read randao: %x", blockRoot))
	}
	snRoTx := a.caplinStateSnapshots.View()
	defer snRoTx.Close()

	stateGetter := state_accessors.GetValFnTxAndSnapshot(tx, snRoTx)
	mix, err := a.stateReader.ReadRandaoMixBySlotAndIndex(stateGetter, slot, epoch%a.beaconChainCfg.EpochsPerHistoricalVector)
	if err != nil {
		return nil, randaoReadError(err)
	}
	return newBeaconResponse(randaoResponse{Randao: mix}).
		WithFinalized(slot <= a.forkchoiceStore.FinalizedSlot()).
		WithOptimistic(isOptimistic), nil
}

func (a *ApiHandler) randaoAtEmptySlot(ctx context.Context, tx kv.Tx, r *http.Request, empty *emptySlot) (*beaconhttp.BeaconResponse, error) {
	epochReq, err := beaconhttp.Uint64FromQueryParams(r, "epoch")
	if err != nil {
		return nil, err
	}
	stateEpoch := empty.slot / a.beaconChainCfg.SlotsPerEpoch
	epoch := stateEpoch
	if epochReq != nil {
		epoch = *epochReq
	}
	if !randaoMixAvailable(stateEpoch, epoch, a.beaconChainCfg.EpochsPerHistoricalVector) {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, errors.New("epoch is out of range for the randao_mixes of the state"))
	}
	st, err := a.emptySlotState(ctx, tx, empty)
	if err != nil {
		return nil, err
	}
	return a.emptySlotResponse(randaoResponse{Randao: st.GetRandaoMixes(epoch)}, empty), nil
}

func randaoMixAvailable(stateEpoch, epoch, vectorLength uint64) bool {
	return epoch <= stateEpoch && stateEpoch-epoch < vectorLength
}

func randaoReadError(err error) *beaconhttp.EndpointError {
	status := http.StatusInternalServerError
	if errors.Is(err, historical_states_reader.ErrRandaoMixUnavailable) {
		status = http.StatusNotFound
	}
	return beaconhttp.NewEndpointError(status, fmt.Errorf("could not read randao mix: %w", err))
}

// Implements /eth/v1/beacon/states/{state_id}/pending_consolidations
func (a *ApiHandler) GetEthV1BeaconStatesPendingConsolidations(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	if resp, err := a.electraQueueAtEmptySlot(ctx, tx, blockId, "pending consolidations", func(st *state.CachingBeaconState) any { return st.PendingConsolidations() }); err != nil || resp != nil {
		return resp, err
	}
	blockRoot, httpStatus, err := a.blockRootFromStateId(tx, blockId)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(httpStatus, err)
	}

	isOptimistic := a.forkchoiceStore.IsRootOptimistic(blockRoot)
	slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, blockRoot)
	if err != nil {
		return nil, err
	}
	if slot == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read block slot: %x", blockRoot))
	}

	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, *slot)
	if err != nil {
		return nil, err
	}
	version := a.ethClock.StateVersionByEpoch(*slot / a.beaconChainCfg.SlotsPerEpoch)
	if version < clparams.ElectraVersion {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("pending consolidations are not available before Electra: slot %d", *slot))
	}

	pendingConsolidations := solid.NewPendingConsolidationList(a.beaconChainCfg)

	if cached, ok := a.forkchoiceStore.GetPendingConsolidations(blockRoot); ok {
		pendingConsolidations = cached
	} else {
		isReconstructed, err := a.isStateReconstructed(tx, *slot)
		if err != nil {
			return nil, err
		}
		if canonicalRoot != blockRoot || !isReconstructed {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read pending consolidations: %x", blockRoot))
		}
		stateView := a.caplinStateSnapshots.View()
		defer stateView.Close()

		if err := historical_states_reader.ReadQueueSSZ(state_accessors.GetValFnTxAndSnapshot(tx, stateView), *slot, kv.PendingConsolidationsDump, kv.PendingConsolidations, pendingConsolidations); err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, fmt.Errorf("failed to read pending consolidations: %w", err))
		}
	}

	return newBeaconResponse(pendingConsolidations).
		WithHeader("Eth-Consensus-Version", version.String()).
		WithVersion(version).
		WithOptimistic(isOptimistic).
		WithFinalized(canonicalRoot == blockRoot && *slot <= a.forkchoiceStore.FinalizedSlot()), nil
}

// Implements /eth/v1/beacon/states/{state_id}/pending_deposits
func (a *ApiHandler) GetEthV1BeaconStatesPendingDeposits(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	if resp, err := a.electraQueueAtEmptySlot(ctx, tx, blockId, "pending deposits", func(st *state.CachingBeaconState) any { return st.PendingDeposits() }); err != nil || resp != nil {
		return resp, err
	}
	blockRoot, httpStatus, err := a.blockRootFromStateId(tx, blockId)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(httpStatus, err)
	}

	isOptimistic := a.forkchoiceStore.IsRootOptimistic(blockRoot)
	slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, blockRoot)
	if err != nil {
		return nil, err
	}
	if slot == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read block slot: %x", blockRoot))
	}

	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, *slot)
	if err != nil {
		return nil, err
	}
	version := a.ethClock.StateVersionByEpoch(*slot / a.beaconChainCfg.SlotsPerEpoch)
	if version < clparams.ElectraVersion {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("pending deposits are not available before Electra: slot %d", *slot))
	}

	pendingDeposits := solid.NewPendingDepositList(a.beaconChainCfg)

	if cached, ok := a.forkchoiceStore.GetPendingDeposits(blockRoot); ok {
		pendingDeposits = cached
	} else {
		isReconstructed, err := a.isStateReconstructed(tx, *slot)
		if err != nil {
			return nil, err
		}
		if canonicalRoot != blockRoot || !isReconstructed {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read pending deposits: %x", blockRoot))
		}
		stateView := a.caplinStateSnapshots.View()
		defer stateView.Close()

		if err := historical_states_reader.ReadQueueSSZ(state_accessors.GetValFnTxAndSnapshot(tx, stateView), *slot, kv.PendingDepositsDump, kv.PendingDeposits, pendingDeposits); err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, fmt.Errorf("failed to read pending deposits: %w", err))
		}
	}

	return newBeaconResponse(pendingDeposits).
		WithHeader("Eth-Consensus-Version", version.String()).
		WithVersion(version).
		WithOptimistic(isOptimistic).
		WithFinalized(canonicalRoot == blockRoot && *slot <= a.forkchoiceStore.FinalizedSlot()), nil
}

// Implements /eth/v1/beacon/states/{state_id}/pending_partial_withdrawals
func (a *ApiHandler) GetEthV1BeaconStatesPendingPartialWithdrawals(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}

	if resp, err := a.electraQueueAtEmptySlot(ctx, tx, blockId, "pending partial withdrawals", func(st *state.CachingBeaconState) any { return st.PendingPartialWithdrawals() }); err != nil || resp != nil {
		return resp, err
	}
	blockRoot, httpStatus, err := a.blockRootFromStateId(tx, blockId)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(httpStatus, err)
	}

	isOptimistic := a.forkchoiceStore.IsRootOptimistic(blockRoot)
	slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, blockRoot)
	if err != nil {
		return nil, err
	}
	if slot == nil {
		return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read block slot: %x", blockRoot))
	}

	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, *slot)
	if err != nil {
		return nil, err
	}
	version := a.ethClock.StateVersionByEpoch(*slot / a.beaconChainCfg.SlotsPerEpoch)
	if version < clparams.ElectraVersion {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("pending partial withdrawals are not available before Electra: slot %d", *slot))
	}

	pendingWithdrawals := solid.NewPendingWithdrawalList(a.beaconChainCfg)

	if cached, ok := a.forkchoiceStore.GetPendingPartialWithdrawals(blockRoot); ok {
		pendingWithdrawals = cached
	} else {
		isReconstructed, err := a.isStateReconstructed(tx, *slot)
		if err != nil {
			return nil, err
		}
		if canonicalRoot != blockRoot || !isReconstructed {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read pending partial withdrawals: %x", blockRoot))
		}
		stateView := a.caplinStateSnapshots.View()
		defer stateView.Close()

		if err := historical_states_reader.ReadQueueSSZ(state_accessors.GetValFnTxAndSnapshot(tx, stateView), *slot, kv.PendingPartialWithdrawalsDump, kv.PendingPartialWithdrawals, pendingWithdrawals); err != nil {
			return nil, beaconhttp.NewEndpointError(http.StatusInternalServerError, fmt.Errorf("failed to read pending partial withdrawals: %w", err))
		}
	}

	return newBeaconResponse(pendingWithdrawals).
		WithHeader("Eth-Consensus-Version", version.String()).
		WithVersion(version).
		WithOptimistic(isOptimistic).
		WithFinalized(canonicalRoot == blockRoot && *slot <= a.forkchoiceStore.FinalizedSlot()), nil
}

// electraQueueAtEmptySlot returns a nil response when stateId does not name an
// empty slot.
func (a *ApiHandler) electraQueueAtEmptySlot(ctx context.Context, tx kv.Tx, stateId *beaconhttp.SegmentID, name string, queue func(*state.CachingBeaconState) any) (*beaconhttp.BeaconResponse, error) {
	empty, err := emptySlotFromStateId(tx, stateId)
	if err != nil || empty == nil {
		return nil, err
	}
	version := a.ethClock.StateVersionByEpoch(empty.slot / a.beaconChainCfg.SlotsPerEpoch)
	if version < clparams.ElectraVersion {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("%s are not available before Electra: slot %d", name, empty.slot))
	}
	st, err := a.emptySlotState(ctx, tx, empty)
	if err != nil {
		return nil, err
	}
	return a.emptySlotResponse(queue(st), empty).
		WithHeader("Eth-Consensus-Version", version.String()).
		WithVersion(version), nil
}

func (a *ApiHandler) isStateReconstructed(tx kv.Tx, slot uint64) (bool, error) {
	stateProgress, err := state_accessors.GetStateProcessingProgress(tx)
	if err != nil {
		return false, err
	}
	if a.caplinStateSnapshots != nil {
		stateProgress = max(stateProgress, a.caplinStateSnapshots.BlocksAvailable())
	}
	return slot <= stateProgress, nil
}

func (a *ApiHandler) GetEthV1BeaconStatesProposerLookahead(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
	ctx := r.Context()

	stateId, err := beaconhttp.StateIdFromRequest(r)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(
			http.StatusBadRequest,
			err,
		)
	}

	tx, err := a.indiciesDB.BeginRo(ctx)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(
			http.StatusInternalServerError,
			fmt.Errorf("failed to read indicies db: %w", err),
		)
	}
	defer tx.Rollback()
	if empty, err := emptySlotFromStateId(tx, stateId); err != nil {
		return nil, err
	} else if empty != nil {
		version := a.ethClock.StateVersionByEpoch(empty.slot / a.beaconChainCfg.SlotsPerEpoch)
		if version < clparams.FuluVersion {
			return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, fmt.Errorf("proposer lookahead is not available before Fulu: slot %d", empty.slot))
		}
		st, err := a.emptySlotState(ctx, tx, empty)
		if err != nil {
			return nil, err
		}
		return a.emptySlotResponse(proposerLookaheadIndices(st.GetProposerLookahead()), empty).
			WithHeader("Eth-Consensus-Version", version.String()).
			WithVersion(version), nil
	}
	blockRoot, httpStatus, err := a.blockRootFromStateId(tx, stateId)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(httpStatus, err)
	}

	slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, blockRoot)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(
			http.StatusInternalServerError,
			fmt.Errorf("failed to read block slot: %w", err),
		)
	}
	if slot == nil {
		return nil, beaconhttp.NewEndpointError(
			http.StatusNotFound,
			fmt.Errorf("could not read block slot: %x", blockRoot),
		)
	}

	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, *slot)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(
			http.StatusInternalServerError,
			fmt.Errorf("failed to read canonical block root: %w", err),
		)
	}

	version := a.ethClock.StateVersionByEpoch(*slot / a.beaconChainCfg.SlotsPerEpoch)
	if version < clparams.FuluVersion {
		return nil, beaconhttp.NewEndpointError(
			http.StatusBadRequest,
			fmt.Errorf("proposer lookahead is not available before Fulu: slot %d", *slot),
		)
	}

	proposerLookahead, ok := a.forkchoiceStore.GetProposerLookahead(*slot)
	if !ok {
		if canonicalRoot != blockRoot {
			return nil, beaconhttp.NewEndpointError(http.StatusNotFound, fmt.Errorf("could not read proposer lookahead: %x", blockRoot))
		}
		stateView := a.caplinStateSnapshots.View()
		defer stateView.Close()
		// read epoch data
		epochData, err := state_accessors.ReadEpochData(state_accessors.GetValFnTxAndSnapshot(tx, stateView), a.beaconChainCfg.RoundSlotToEpoch(*slot), a.beaconChainCfg)
		if err != nil {
			return nil, beaconhttp.NewEndpointError(
				http.StatusInternalServerError,
				fmt.Errorf("failed to read historical epoch data: %w", err),
			)
		}
		if epochData == nil {
			return nil, beaconhttp.NewEndpointError(
				http.StatusNotFound,
				fmt.Errorf("could not read epoch data for slot %d", *slot),
			)
		}
		proposerLookahead = epochData.ProposerLookahead
	}

	return newBeaconResponse(proposerLookaheadIndices(proposerLookahead)).
		WithHeader("Eth-Consensus-Version", version.String()).
		WithVersion(version).
		WithOptimistic(a.forkchoiceStore.IsRootOptimistic(blockRoot)).
		WithFinalized(canonicalRoot == blockRoot && *slot <= a.forkchoiceStore.FinalizedSlot()), nil
}

func proposerLookaheadIndices(proposerLookahead solid.Uint64VectorSSZ) []string {
	indices := []string{}
	proposerLookahead.Range(func(_ int, v uint64, _ int) bool {
		indices = append(indices, strconv.FormatUint(v, 10))
		return true
	})
	return indices
}
