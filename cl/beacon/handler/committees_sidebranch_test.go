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
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	sync_mock_services "github.com/erigontech/erigon/cl/beacon/synced_data/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"go.uber.org/mock/gomock"
)

func TestGetCommitteesSideBranchStateUsesBranchRandao(t *testing.T) {
	db, _, _, _, head, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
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
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		canonical, err := beacon_indicies.ReadCanonicalBlockRoot(tx, head.Slot())
		require.NoError(t, err)
		require.NotEqual(t, sideRoot, canonical)
		return nil
	}))
	fcu.StateAtBlockRootVal = map[common.Hash]*state.CachingBeaconState{sideRoot: side}
	lowestAvailable := uint64(0)
	fcu.LowestAvailableSlotVal = &lowestAvailable
	fcu.FinalizedSlotVal = head.Slot()

	want := committeesOf(t, side, epoch, cfg.SlotsPerEpoch)
	headCommittees := committeesOf(t, head, epoch, cfg.SlotsPerEpoch)
	require.NotEqual(t, headCommittees, want)

	path := fmt.Sprintf("/eth/v1/beacon/states/%s/committees?epoch=%d", sideHeader.Header.Root.Hex(), epoch)
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var body struct {
		Data      []committeeResponse `json:"data"`
		Finalized bool                `json:"finalized"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, want, body.Data, "committees must come from the requested side-branch state")
	require.False(t, body.Finalized)

	delete(fcu.StateAtBlockRootVal, sideRoot)
	rec = httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())

	require.NoError(t, side.SetSlot(head.Slot()-1))
	sideHeader.Header.Slot = side.Slot()
	sideHeader.Header.Root = common.Hash{0x04}
	canonicalRoot, err := sideHeader.Header.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockHeaderAndIndicies(tx, sideHeader, true)
	}))
	fcu.StateAtBlockRootVal[canonicalRoot] = side
	path = fmt.Sprintf("/eth/v1/beacon/states/%s/committees?epoch=%d", sideHeader.Header.Root.Hex(), epoch)
	rec = httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, committeesOf(t, side, epoch, cfg.SlotsPerEpoch), body.Data)
	require.True(t, body.Finalized)
}

func TestGetCommitteesServesHeldStateWhenHeadCacheUnpublished(t *testing.T) {
	db, _, _, _, head, h, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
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
	syncedData.(*sync_mock_services.MockSyncedData).EXPECT().ViewHeadStateWithIdentity(gomock.Any()).Return(synced_data.ErrNotSynced).AnyTimes()

	want := committeesOf(t, side, epoch, cfg.SlotsPerEpoch)
	path := fmt.Sprintf("/eth/v1/beacon/states/%s/committees?epoch=%d", sideHeader.Header.Root.Hex(), epoch)
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var body struct {
		Data []committeeResponse `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, want, body.Data, "committees must come from the held state")
}

func TestGetCommitteesUnpublishedHeadAndMissingStateAnswers503(t *testing.T) {
	db, _, _, _, head, h, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	epoch := head.Slot() / h.beaconChainCfg.SlotsPerEpoch

	sideHeader := &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{
		Slot:       head.Slot(),
		ParentRoot: common.Hash{0x01},
		Root:       common.Hash{0x02},
		BodyRoot:   common.Hash{0x03},
	}}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockHeaderAndIndicies(tx, sideHeader, false)
	}))
	fcu.StateAtBlockRootVal = map[common.Hash]*state.CachingBeaconState{}
	lowestAvailable := uint64(0)
	fcu.LowestAvailableSlotVal = &lowestAvailable
	fcu.FinalizedSlotVal = head.Slot()
	syncedData.(*sync_mock_services.MockSyncedData).EXPECT().ViewHeadStateWithIdentity(gomock.Any()).Return(synced_data.ErrNotSynced).AnyTimes()

	path := fmt.Sprintf("/eth/v1/beacon/states/%s/committees?epoch=%d", sideHeader.Header.Root.Hex(), epoch)
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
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
	path := fmt.Sprintf("/eth/v1/beacon/states/%d/committees?epoch=%d", head.Slot(), epoch)
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var body struct {
		Data []committeeResponse `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, want, body.Data)
	require.Zero(t, calls, "the head state must be served from the head view without a fork-choice state lookup")
}

func TestGetCommitteesCanonicalStateMissingFromForkChoice(t *testing.T) {
	_, blocks, _, _, _, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	slot := blocks[len(blocks)-1-int(h.beaconChainCfg.SlotsPerEpoch)].Block.Slot
	stateID := strconv.FormatUint(slot, 10)
	epoch := slot / h.beaconChainCfg.SlotsPerEpoch
	fcu.StateAtBlockRootVal = map[common.Hash]*state.CachingBeaconState{}

	lowestAvailable := uint64(0)
	fcu.LowestAvailableSlotVal = &lowestAvailable
	recent := requireCommitteeStatus(t, h, stateID, epoch, http.StatusOK)

	lowestAvailable = slot + 1
	archive := requireCommitteeStatus(t, h, stateID, epoch, http.StatusOK)

	var recentBody, archiveBody struct {
		Data []committeeResponse `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recent.Body.Bytes(), &recentBody))
	require.NoError(t, json.Unmarshal(archive.Body.Bytes(), &archiveBody))
	require.NotEmpty(t, archiveBody.Data)
	require.Equal(t, archiveBody.Data, recentBody.Data)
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
