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

package handler

import (
	"encoding/json"
	"net/http"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	sync_mock_services "github.com/erigontech/erigon/cl/beacon/synced_data/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	mock_services2 "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"go.uber.org/mock/gomock"
)

func addSideBranchState(t *testing.T, db kv.RwDB, h *ApiHandler, head *state.CachingBeaconState, fcu *mock_services2.ForkChoiceStorageMock) (*state.CachingBeaconState, *cltypes.SignedBeaconBlockHeader, common.Hash) {
	t.Helper()
	cfg := h.beaconChainCfg
	epoch := head.Slot() / cfg.SlotsPerEpoch

	side, err := head.Copy()
	require.NoError(t, err)
	mixIdx := int((epoch + cfg.EpochsPerHistoricalVector - cfg.MinSeedLookahead - 1) % cfg.EpochsPerHistoricalVector)
	require.NoError(t, side.SetRandaoMixAt(mixIdx, common.Hash{0xde, 0xad, 0xbe, 0xef}))

	sideHeader := &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{
		Slot:       head.Slot(),
		ParentRoot: common.Hash{0x01},
		Root:       common.Hash{0x02},
		BodyRoot:   common.Hash{0x03},
	}}
	sideRoot, err := sideHeader.Header.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockHeaderAndIndicies(tx, sideHeader, false)
	}))
	fcu.StateAtBlockRootVal = map[common.Hash]*state.CachingBeaconState{sideRoot: side}
	lowestAvailable := uint64(0)
	fcu.LowestAvailableSlotVal = &lowestAvailable
	fcu.FinalizedSlotVal = head.Slot()
	return side, sideHeader, sideRoot
}

func TestGetCommitteesSideBranchStateUsesBranchRandao(t *testing.T) {
	db, _, _, _, head, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := h.beaconChainCfg
	epoch := head.Slot() / cfg.SlotsPerEpoch
	side, sideHeader, sideRoot := addSideBranchState(t, db, h, head, fcu)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		canonical, err := beacon_indicies.ReadCanonicalBlockRoot(tx, head.Slot())
		require.NoError(t, err)
		require.NotEqual(t, sideRoot, canonical)
		return nil
	}))

	want := committeesOf(t, side, epoch, cfg.SlotsPerEpoch)
	headCommittees := committeesOf(t, head, epoch, cfg.SlotsPerEpoch)
	require.NotEqual(t, headCommittees, want)

	rec := requireCommitteeStatus(t, h, sideHeader.Header.Root.Hex(), epoch, http.StatusOK)
	var body struct {
		Data      []committeeResponse `json:"data"`
		Finalized bool                `json:"finalized"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, want, body.Data, "committees must come from the requested side-branch state")
	require.False(t, body.Finalized)

	delete(fcu.StateAtBlockRootVal, sideRoot)
	requireCommitteeStatus(t, h, sideHeader.Header.Root.Hex(), epoch, http.StatusNotFound)

	require.NoError(t, side.SetSlot(head.Slot()-1))
	sideHeader.Header.Slot = side.Slot()
	sideHeader.Header.Root = common.Hash{0x04}
	canonicalRoot, err := sideHeader.Header.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockHeaderAndIndicies(tx, sideHeader, true)
	}))
	fcu.StateAtBlockRootVal[canonicalRoot] = side
	rec = requireCommitteeStatus(t, h, sideHeader.Header.Root.Hex(), epoch, http.StatusOK)
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, committeesOf(t, side, epoch, cfg.SlotsPerEpoch), body.Data)
	require.True(t, body.Finalized)
}

func TestGetCommitteesWhenHeadCacheUnpublished(t *testing.T) {
	db, _, _, _, head, h, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	cfg := h.beaconChainCfg
	epoch := head.Slot() / cfg.SlotsPerEpoch
	side, sideHeader, sideRoot := addSideBranchState(t, db, h, head, fcu)
	syncedData.(*sync_mock_services.MockSyncedData).EXPECT().ViewHeadStateWithIdentity(gomock.Any()).Return(synced_data.ErrNotSynced).AnyTimes()

	rec := requireCommitteeStatus(t, h, sideHeader.Header.Root.Hex(), epoch, http.StatusOK)
	var body struct {
		Data []committeeResponse `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, committeesOf(t, side, epoch, cfg.SlotsPerEpoch), body.Data, "committees must come from the held state")

	delete(fcu.StateAtBlockRootVal, sideRoot)
	requireCommitteeStatus(t, h, sideHeader.Header.Root.Hex(), epoch, http.StatusServiceUnavailable)
}

func TestGetCommitteesHeadCacheAvoidsForkChoiceStateLookup(t *testing.T) {
	_, _, _, _, head, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := h.beaconChainCfg
	epoch := head.Slot() / cfg.SlotsPerEpoch

	calls := 0
	fcu.GetStateAtBlockRootFn = func(common.Hash) (*state.CachingBeaconState, error) {
		calls++
		return nil, nil
	}

	want := committeesOf(t, head, epoch, cfg.SlotsPerEpoch)
	rec := requireCommitteeStatus(t, h, strconv.FormatUint(head.Slot(), 10), epoch, http.StatusOK)
	var body struct {
		Data []committeeResponse `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, want, body.Data)
	require.Zero(t, calls, "the head state must be served from the head view without a fork-choice state lookup")
}

func TestGetCommitteesCanonicalAncestor(t *testing.T) {
	db, blocks, _, _, head, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	slotsPerEpoch := h.beaconChainCfg.SlotsPerEpoch
	slot := blocks[len(blocks)-1-int(slotsPerEpoch)].Block.Slot
	stateID := strconv.FormatUint(slot, 10)
	epoch := slot / slotsPerEpoch
	lowestAvailable := uint64(0)
	fcu.LowestAvailableSlotVal = &lowestAvailable
	stateReads := 0
	fcu.GetStateAtBlockRootFn = func(common.Hash) (*state.CachingBeaconState, error) {
		stateReads++
		return nil, nil
	}
	var requested *state.CachingBeaconState
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		requested, err = h.stateReader.ReadHistoricalState(t.Context(), tx, slot)
		return err
	}))
	require.NotNil(t, requested)
	require.NotEqual(t, committeesOf(t, head, epoch+2, slotsPerEpoch), committeesOf(t, requested, epoch+2, slotsPerEpoch))

	for _, e := range []uint64{epoch, epoch + 1, epoch + 2} {
		rec := requireCommitteeStatus(t, h, stateID, e, http.StatusOK)
		var body struct {
			Data []committeeResponse `json:"data"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
		require.Equal(t, committeesOf(t, requested, e, slotsPerEpoch), body.Data, "epoch %d", e)
	}
	require.Equal(t, 1, stateReads)
}

func TestGetCommitteesCanonicalAncestorMissingRandaoMixReturns404(t *testing.T) {
	db, blocks, _, _, _, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	slotsPerEpoch := h.beaconChainCfg.SlotsPerEpoch
	slot := blocks[len(blocks)-1-int(slotsPerEpoch)].Block.Slot
	lowestAvailable := uint64(0)
	fcu.LowestAvailableSlotVal = &lowestAvailable
	fcu.GetStateAtBlockRootFn = func(common.Hash) (*state.CachingBeaconState, error) { return nil, nil }
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.RandaoMixes, base_encoding.Encode64ToBytes4(2*slotsPerEpoch))
	}))

	rec := requireCommitteeStatus(t, h, strconv.FormatUint(slot, 10), slot/slotsPerEpoch+2, http.StatusNotFound)
	require.Contains(t, rec.Body.String(), "randao mix")
}

func TestGetCommitteesCanonicalAncestorWithExpiredHeadSeed(t *testing.T) {
	db, _, _, _, head, h, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := head.BeaconConfig()
	slot := (cfg.EpochsPerHistoricalVector - cfg.MinSeedLookahead - 2) * cfg.SlotsPerEpoch
	requested, err := head.Copy()
	require.NoError(t, err)
	require.NoError(t, requested.SetSlot(slot))

	stateRoot, err := requested.HashSSZ()
	require.NoError(t, err)
	header := &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot, Root: stateRoot}}
	root, err := header.Header.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockHeaderAndIndicies(tx, header, true)
	}))
	fcu.StateAtBlockRootVal = map[common.Hash]*state.CachingBeaconState{root: requested}

	require.NoError(t, head.SetSlot(slot+cfg.SlotsPerEpoch))
	require.NoError(t, head.SetBlockRootAt(int(slot%cfg.SlotsPerHistoricalRoot), root))
	require.NoError(t, syncedData.OnHeadStateWithBlockRoot(head, syncedData.HeadRoot()))

	requireCommitteeStatus(t, h, "head", 0, http.StatusBadRequest)
	rec := requireCommitteeStatus(t, h, strconv.FormatUint(slot, 10), 0, http.StatusOK)
	var body struct {
		Data []committeeResponse `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, committeesOf(t, requested, 0, cfg.SlotsPerEpoch), body.Data)
}

func TestGetCommitteesHeadViewMatchesStateIDKind(t *testing.T) {
	_, _, _, _, head, h, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	slotsPerEpoch := h.beaconChainCfg.SlotsPerEpoch
	blockSlot := head.Slot()
	blockEpoch := blockSlot / slotsPerEpoch
	root := syncedData.HeadRoot()

	atBlock, err := head.Copy()
	require.NoError(t, err)
	stateRoot, err := atBlock.HashSSZ()
	require.NoError(t, err)
	fcu.StateAtBlockRootVal = map[common.Hash]*state.CachingBeaconState{root: atBlock}
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: blockEpoch, Root: root}
	lowestAvailable := uint64(0)
	fcu.LowestAvailableSlotVal = &lowestAvailable
	require.NoError(t, head.SetSlot(blockSlot+2*slotsPerEpoch))
	require.NoError(t, syncedData.OnHeadStateWithBlockRoot(head, root))

	requireCommitteeStatus(t, h, "head", blockEpoch+3, http.StatusOK)
	requireCommitteeStatus(t, h, "finalized", blockEpoch+3, http.StatusOK)
	requireCommitteeStatus(t, h, strconv.FormatUint(blockSlot, 10), blockEpoch+3, http.StatusBadRequest)
	requireCommitteeStatus(t, h, common.Hash(stateRoot).Hex(), blockEpoch+3, http.StatusBadRequest)
}

func committeesOf(t *testing.T, s *state.CachingBeaconState, epoch, slotsPerEpoch uint64) []committeeResponse {
	t.Helper()
	var out []committeeResponse
	for slot := epoch * slotsPerEpoch; slot < (epoch+1)*slotsPerEpoch; slot++ {
		for i := range s.CommitteeCount(epoch) {
			idxs, err := s.GetBeaconCommitee(slot, i)
			require.NoError(t, err)
			c := committeeResponse{Index: i, Slot: slot}
			for _, v := range idxs {
				c.Validators = append(c.Validators, strconv.FormatUint(uint64(v), 10))
			}
			out = append(out, c)
		}
	}
	return out
}
