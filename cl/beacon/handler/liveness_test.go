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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snapshotsync/snapshotsynctest"
)

type consensusBodyOnlyReader struct {
	freezeblocks.BeaconSnapshotReader
	block *cltypes.SignedBeaconBlock
}

func (r *consensusBodyOnlyReader) ReadBlockBySlot(context.Context, kv.Tx, uint64) (*cltypes.SignedBeaconBlock, error) {
	return nil, snapshot_format.ErrExecutionBodyNotFound
}

func (r *consensusBodyOnlyReader) ReadBeaconBlockBodyBySlot(_ context.Context, _ kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	if slot == r.block.Block.Slot {
		return r.block, nil
	}
	return nil, nil
}

type missingBeforeReader struct {
	freezeblocks.BeaconSnapshotReader
	slot uint64
}

func (r missingBeforeReader) ReadBeaconBlockBodyBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	if slot < r.slot {
		return nil, fmt.Errorf("read: %w", snapshotsync.ErrMissingWord)
	}
	return r.BeaconSnapshotReader.ReadBeaconBlockBodyBySlot(ctx, tx, slot)
}

func TestUpdateLivenessWithBlock_ProposerIsLive(t *testing.T) {
	bcfg := clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(&bcfg, clparams.Phase0Version)
	block.Block.Slot = 100
	block.Block.ProposerIndex = 42

	liveSet := map[uint64]*live{
		42: {Index: 42, IsLive: false},
		99: {Index: 99, IsLive: false},
	}

	updateLivenessWithBlock(block, liveSet)

	require.True(t, liveSet[42].IsLive, "proposer should be marked live")
	require.False(t, liveSet[99].IsLive, "non-proposer should remain not live")
}

func TestUpdateLivenessWithBlock_VoluntaryExit(t *testing.T) {
	bcfg := clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(&bcfg, clparams.Phase0Version)
	block.Block.Slot = 100
	block.Block.ProposerIndex = 1

	block.Block.Body.VoluntaryExits.Append(&cltypes.SignedVoluntaryExit{
		VoluntaryExit: &cltypes.VoluntaryExit{
			Epoch:          3,
			ValidatorIndex: 55,
		},
	})

	liveSet := map[uint64]*live{
		55: {Index: 55, IsLive: false},
	}

	updateLivenessWithBlock(block, liveSet)

	require.True(t, liveSet[55].IsLive, "validator with voluntary exit should be marked live")
}

func TestUpdateLivenessWithBlock_ExecutionChange(t *testing.T) {
	bcfg := clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(&bcfg, clparams.BellatrixVersion)
	block.Block.Slot = 100
	block.Block.ProposerIndex = 1

	block.Block.Body.ExecutionChanges.Append(&cltypes.SignedBLSToExecutionChange{
		Message: &cltypes.BLSToExecutionChange{
			ValidatorIndex: 77,
		},
	})

	liveSet := map[uint64]*live{
		77: {Index: 77, IsLive: false},
	}

	updateLivenessWithBlock(block, liveSet)

	require.True(t, liveSet[77].IsLive, "validator with execution change should be marked live")
}

func TestUpdateLivenessWithBlock_UntrackedValidatorUnchanged(t *testing.T) {
	bcfg := clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(&bcfg, clparams.Phase0Version)
	block.Block.Slot = 100
	block.Block.ProposerIndex = 999

	liveSet := map[uint64]*live{
		42: {Index: 42, IsLive: false},
	}

	updateLivenessWithBlock(block, liveSet)

	require.False(t, liveSet[42].IsLive, "unrelated validator should remain not live")
}

func TestUpdateLivenessWithBlock_LastSlotOfEpoch(t *testing.T) {
	bcfg := clparams.MainnetBeaconConfig
	slotsPerEpoch := bcfg.SlotsPerEpoch
	epoch := uint64(5)
	lastSlot := (epoch+1)*slotsPerEpoch - 1

	block := cltypes.NewSignedBeaconBlock(&bcfg, clparams.Phase0Version)
	block.Block.Slot = lastSlot
	block.Block.ProposerIndex = 10

	liveSet := map[uint64]*live{
		10: {Index: 10, IsLive: false},
	}

	// The loop in the handler iterates: for i := epoch*SlotsPerEpoch; i < (epoch+1)*SlotsPerEpoch; i++
	// The last slot of the epoch is (epoch+1)*SlotsPerEpoch - 1, which must be included.
	// Before the fix, the loop used < ((epoch+1)*SlotsPerEpoch)-1 which missed this slot.
	updateLivenessWithBlock(block, liveSet)

	require.True(t, liveSet[10].IsLive, "validator proposing in last slot of epoch should be marked live")
}

func TestLivenessEndpoint_ValidatorLiveViaParticipation(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)

	var err error
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}
	fcu.FinalizedSlotVal = fcu.HeadSlotVal

	epoch := fcu.HeadSlotVal / 32

	// Set up participation: validator 0 has participation flags, validator 1 does not.
	participation := solid.NewParticipationBitList(256, 256)
	participation.Set(0, 0x07) // all participation flags set
	// validator 1 left at 0 (no participation)
	fcu.ParticipationVal = map[uint64]*solid.ParticipationBitList{
		epoch: participation,
	}

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	body, err := json.Marshal([]string{"0", "1"})
	require.NoError(t, err)

	req, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/validator/liveness/"+epochStr(epoch), bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, http.StatusOK, resp.StatusCode)

	var result struct {
		Data []live `json:"data"`
	}
	respBody, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(respBody, &result))

	require.Len(t, result.Data, 2)

	liveByIdx := map[int]bool{}
	for _, l := range result.Data {
		liveByIdx[l.Index] = l.IsLive
	}
	require.True(t, liveByIdx[0], "validator 0 with participation flags should be live")
	require.False(t, liveByIdx[1], "validator 1 without participation flags should not be live")
}

func TestLivenessEndpointReadsConsensusBodyWithoutExecutionData(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	block := blocks[len(blocks)-1]
	block.Block.ProposerIndex = 0
	epoch := block.Block.Slot / handler.beaconChainCfg.SlotsPerEpoch
	fcu.ParticipationVal = map[uint64]*solid.ParticipationBitList{
		epoch: solid.NewParticipationBitList(1, 1),
	}
	handler.blockReader = &consensusBodyOnlyReader{BeaconSnapshotReader: handler.blockReader, block: block}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/liveness/"+epochStr(epoch), bytes.NewReader([]byte(`["0"]`)))
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), `"is_live":true`)
}

func TestLivenessOfFirstHistoryEpoch(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.New(), true)
	head := blocks[len(blocks)-1].Block
	headRoot, err := head.HashSSZ()
	require.NoError(t, err)
	fcu.HeadVal, fcu.HeadSlotVal, fcu.FinalizedSlotVal = headRoot, head.Slot, math.MaxUint64
	epoch := blocks[0].Block.Slot / handler.beaconChainCfg.SlotsPerEpoch
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/liveness/"+epochStr(epoch), strings.NewReader(`["0","1","2"]`)))

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestLivenessNeedsOnlyTheCurrentActiveIndicies(t *testing.T) {
	db, blocks, _, preState, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.CapellaVersion, log.New(), true)
	head := blocks[len(blocks)-1].Block
	epoch := head.Slot / handler.beaconChainCfg.SlotsPerEpoch
	participation := func() (current *solid.ParticipationBitList, err error) {
		viewErr := db.View(t.Context(), func(tx kv.Tx) error {
			current, err = handler.obtainCurrentEpochParticipationFromEpoch(tx, epoch, head.Slot)
			return nil
		})
		require.NoError(t, viewErr)
		return current, err
	}
	deleteActiveIndicies := func(epoch uint64) {
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return tx.Delete(kv.ActiveValidatorIndicies, base_encoding.Encode64ToBytes4(epoch*handler.beaconChainCfg.SlotsPerEpoch))
		}))
	}
	want, err := participation()
	require.NoError(t, err)
	require.NotEmpty(t, bytes.Trim(want.Bytes(), "\x00"))

	head.Body.Attestations.Append(&solid.Attestation{Data: &solid.AttestationData{
		Slot:   head.Slot - handler.beaconChainCfg.SlotsPerEpoch,
		Target: solid.Checkpoint{Epoch: epoch - 1},
	}})
	deleteActiveIndicies(epoch - 1)
	got, err := participation()
	require.NoError(t, err)
	require.Equal(t, want.Bytes(), got.Bytes())

	stateSnapshots := handler.caplinStateSnapshots
	handler.caplinStateSnapshots = snapshotsynctest.OpenShortStateSegment(t, kv.ActiveValidatorIndicies,
		(epoch-1)*handler.beaconChainCfg.SlotsPerEpoch, func(uint64) []byte { return nil })
	got, err = participation()
	require.NoError(t, err)
	require.Equal(t, want.Bytes(), got.Bytes())
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		view := handler.caplinStateSnapshots.View()
		defer view.Close()
		_, err := handler.stateReader.ReadPreviousParticipation(tx, state_accessors.GetValFnTxAndSnapshot(tx, view), head.Slot)
		require.ErrorIs(t, err, snapshotsync.ErrMissingWord)
		return nil
	}))
	handler.caplinStateSnapshots = stateSnapshots

	blockReader := missingBeforeReader{BeaconSnapshotReader: handler.blockReader, slot: epoch * handler.beaconChainCfg.SlotsPerEpoch}
	handler.stateReader = historical_states_reader.NewHistoricalStatesReader(handler.beaconChainCfg, blockReader, nil, preState, nil, handler.syncedData)
	got, err = participation()
	require.NoError(t, err)
	require.Equal(t, want.Bytes(), got.Bytes())
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		_, err := handler.stateReader.ReadPreviousParticipation(tx, tx.GetOne, head.Slot)
		require.ErrorIs(t, err, snapshotsync.ErrMissingWord)
		return nil
	}))

	deleteActiveIndicies(epoch)
	status, body := dutiesSpecStatusRequest(t, handler, http.MethodPost, "/eth/v1/validator/liveness/"+epochStr(epoch), `["0"]`)
	require.Equal(t, http.StatusInternalServerError, status, body)
}

func TestLivenessEndpoint_NoParticipationNotLive(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)

	var err error
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}
	fcu.FinalizedSlotVal = fcu.HeadSlotVal

	epoch := fcu.HeadSlotVal / 32

	// Current epoch: participation with all zeros (validator 5 is NOT participating).
	currParticipation := solid.NewParticipationBitList(256, 256)
	// Previous epoch: validator 5 HAS participation flags.
	// If the handler incorrectly falls back to previous-epoch participation,
	// validator 5 would be reported as live — this test catches that regression.
	prevParticipation := solid.NewParticipationBitList(256, 256)
	prevParticipation.Set(5, 0x07)
	fcu.ParticipationVal = map[uint64]*solid.ParticipationBitList{
		epoch:     currParticipation,
		epoch - 1: prevParticipation,
	}

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	// Ask about validator 5 which has no participation and did not propose any block.
	body, err := json.Marshal([]string{"5"})
	require.NoError(t, err)

	req, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/validator/liveness/"+epochStr(epoch), bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, http.StatusOK, resp.StatusCode)

	var result struct {
		Data []live `json:"data"`
	}
	respBody, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(respBody, &result))

	require.Len(t, result.Data, 1)
	require.Equal(t, 5, result.Data[0].Index)
	require.False(t, result.Data[0].IsLive, "validator with no participation and no block proposal should not be live")
}

func TestLivenessEndpoint_FutureEpochReturnsError(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)

	var err error
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}
	fcu.FinalizedSlotVal = fcu.HeadSlotVal

	// The current epoch is determined by ethClock.GetCurrentEpoch(). The genesis-based
	// clock will return a very large epoch since time has advanced far past genesis.
	// Use an epoch that is definitely in the future: maxUint64-ish.
	futureEpoch := uint64(999999999)

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	body, err := json.Marshal([]string{"0"})
	require.NoError(t, err)

	req, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/eth/v1/validator/liveness/"+epochStr(futureEpoch), bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, http.StatusBadRequest, resp.StatusCode, "future epoch should return 400")
}

func epochStr(v uint64) string {
	return strconv.FormatUint(v, 10)
}

func TestMissingParticipationRandaoMix(t *testing.T) {
	db, blocks, _, _, _, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	fcu.FinalizedSlotVal = 159
	epochEnd := blocks[62].Block
	require.EqualValues(t, 127, epochEnd.Slot)
	data := epochEnd.Body.Attestations.Get(0).Data
	data.Slot, data.Target.Epoch = 126, 3
	h.beaconChainCfg.MinSeedLookahead = h.beaconChainCfg.EpochsPerHistoricalVector - 1
	deleteMixes := func(from, to uint64) {
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			_, err := tx.DeleteRange(kv.IntraRandaoMixes, base_encoding.Encode64ToBytes4(from), base_encoding.Encode64ToBytes4(to), 0)
			return err
		}))
	}
	deleteMixes(64, 96)
	const livenessPath = "/eth/v1/validator/liveness/3"
	status, body := dutiesSpecStatusRequest(t, h, http.MethodPost, livenessPath, `["0"]`)
	require.Equal(t, http.StatusOK, status, "the liveness needs only the mixes of its epoch: %.200s", body)
	for _, path := range []string{"/lighthouse/validator_inclusion/3/global", "/lighthouse/validator_inclusion/3/0"} {
		status, body = dutiesSpecStatusRequest(t, h, http.MethodGet, path, "")
		require.Equal(t, http.StatusNotFound, status, "%s: %.200s", path, body)
		require.Contains(t, body, "randao mix unavailable")
	}

	deleteMixes(data.Slot, data.Slot+1)
	status, body = dutiesSpecStatusRequest(t, h, http.MethodPost, livenessPath, `["0"]`)
	require.Equal(t, http.StatusInternalServerError, status, "%.200s", body)
	require.Contains(t, body, "randao mix unavailable")
}
