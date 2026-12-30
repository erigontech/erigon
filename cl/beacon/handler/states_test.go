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
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/node/ethconfig"
)

func TestGetStateFork(t *testing.T) {
	// setupTestingHandler(t, clparams.Phase0Version)
	db, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)

	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)

	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	finalizedEpoch := blocks[len(blocks)-1].Block.Slot / handler.beaconChainCfg.SlotsPerEpoch
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: finalizedEpoch}
	fcu.FinalizedSlotVal = (finalizedEpoch+1)*handler.beaconChainCfg.SlotsPerEpoch - 1

	nonCanonicalBlock := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.Phase0Version)
	nonCanonicalBlock.Block.Slot = blocks[0].Block.Slot
	nonCanonicalBlock.Block.ParentRoot = blocks[0].Block.ParentRoot
	nonCanonicalBlock.Block.StateRoot = common.Hash{0xca, 0xfe}
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, nonCanonicalBlock, false))
	require.NoError(t, tx.Commit())

	cases := []struct {
		blockID   string
		code      int
		finalized bool
	}{
		{
			blockID:   "0x" + common.Bytes2Hex(postRoot[:]),
			code:      http.StatusOK,
			finalized: false,
		},
		{
			blockID:   "head",
			code:      http.StatusOK,
			finalized: false,
		},
		{
			blockID:   strconv.FormatInt(int64(blocks[0].Block.Slot), 10),
			code:      http.StatusOK,
			finalized: true,
		},
		{
			blockID:   strconv.FormatInt(int64(blocks[len(blocks)-1].Block.Slot), 10),
			code:      http.StatusOK,
			finalized: false,
		},
		{
			blockID:   "0x" + common.Bytes2Hex(nonCanonicalBlock.Block.StateRoot[:]),
			code:      http.StatusOK,
			finalized: false,
		},
		{
			blockID: "0x" + common.Bytes2Hex(make([]byte, 32)),
			code:    http.StatusNotFound,
		},
	}

	for _, c := range cases {
		t.Run(c.blockID, func(t *testing.T) {
			server := httptest.NewServer(handler.mux)
			defer server.Close()
			// Query the block in the handler with /eth/v2/beacon/blocks/{block_id}
			req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/states/"+c.blockID+"/fork", nil)
			require.NoError(t, err)
			resp, err := server.Client().Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			require.Equal(t, c.code, resp.StatusCode)
			if resp.StatusCode != http.StatusOK {
				return
			}
			jsonVal := make(map[string]any)
			// unmarshal the json
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&jsonVal))
			require.Equal(t, c.finalized, jsonVal["finalized"])
			data := jsonVal["data"].(map[string]any)
			require.Equal(t, "0x00000000", data["current_version"])
			require.Equal(t, "0x00000000", data["previous_version"])
			require.Equal(t, "0", data["epoch"])
		})
	}
}

func TestGetStateRoot(t *testing.T) {
	// setupTestingHandler(t, clparams.Phase0Version)
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)

	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)

	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot

	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}

	cases := []struct {
		blockID string
		code    int
	}{
		{
			blockID: "0x" + common.Bytes2Hex(postRoot[:]),
			code:    http.StatusOK,
		},
		{
			blockID: "finalized",
			code:    http.StatusOK,
		},
		{
			blockID: "0x" + common.Bytes2Hex(make([]byte, 32)),
			code:    http.StatusNotFound,
		},
		{
			blockID: strconv.FormatInt(int64(postState.Slot()), 10),
			code:    http.StatusOK,
		},
	}

	for _, c := range cases {
		t.Run(c.blockID, func(t *testing.T) {
			server := httptest.NewServer(handler.mux)
			defer server.Close()
			// Query the block in the handler with /eth/v2/beacon/blocks/{block_id}
			req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/states/"+c.blockID+"/root", nil)
			require.NoError(t, err)
			resp, err := server.Client().Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			require.Equal(t, c.code, resp.StatusCode)
			if resp.StatusCode != http.StatusOK {
				return
			}
			jsonVal := make(map[string]any)
			// unmarshal the json
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&jsonVal))
			data := jsonVal["data"].(map[string]any)
			require.Equal(t, data["root"], "0x"+common.Bytes2Hex(postRoot[:]))
		})
	}
}

func TestGetStateFullMissingRandaoMixReturns404(t *testing.T) {
	db, _, _, _, postState, handler, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	slotsPerEpoch := handler.beaconChainCfg.SlotsPerEpoch
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.RandaoMixes, base_encoding.Encode64ToBytes4((postState.Slot()/slotsPerEpoch-1)*slotsPerEpoch))
	}))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v2/debug/beacon/states/"+strconv.FormatUint(postState.Slot(), 10), nil)
	req.Header.Set("Accept", "application/octet-stream")
	rec := httptest.NewRecorder()
	handler.mux.ServeHTTP(rec, req)
	require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "randao mix")
}

func TestGetStateFullHistorical(t *testing.T) {
	// setupTestingHandler(t, clparams.Phase0Version)
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)

	fmt.Println("AX")
	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)

	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot

	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}

	cases := []struct {
		blockID string
		code    int
	}{
		{
			blockID: "0x" + common.Bytes2Hex(postRoot[:]),
			code:    http.StatusOK,
		},
		{
			blockID: "finalized",
			code:    http.StatusOK,
		},
		{
			blockID: "0x" + common.Bytes2Hex(make([]byte, 32)),
			code:    http.StatusNotFound,
		},
		{
			blockID: strconv.FormatInt(int64(postState.Slot()), 10),
			code:    http.StatusOK,
		},
	}

	for _, c := range cases {
		t.Run(c.blockID, func(t *testing.T) {
			server := httptest.NewServer(handler.mux)
			defer server.Close()
			// Query the block in the handler with /eth/v2/beacon/states/{block_id} with content-type octet-stream
			req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v2/debug/beacon/states/"+c.blockID, nil)
			require.NoError(t, err)
			req.Header.Set("Accept", "application/octet-stream")

			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)

			defer resp.Body.Close()
			require.Equal(t, c.code, resp.StatusCode)
			if resp.StatusCode != http.StatusOK {
				return
			}
			// read the all of the octect
			out, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			other := state.New(&clparams.MainnetBeaconConfig)
			require.NoError(t, other.DecodeSSZ(out, int(clparams.Phase0Version)))
			for i := 0; i < other.ValidatorLength(); i++ {
				if other.ValidatorSet().Get(i).PublicKey() != postState.ValidatorSet().Get(i).PublicKey() {
					fmt.Println("difference in validator", i, other.ValidatorSet().Get(i).PublicKey(), postState.ValidatorSet().Get(i).PublicKey())
				}
				if other.ValidatorSet().Get(i).WithdrawalCredentials() != postState.ValidatorSet().Get(i).WithdrawalCredentials() {
					fmt.Println("difference in withdrawal", i, other.ValidatorSet().Get(i).WithdrawalCredentials(), postState.ValidatorSet().Get(i).WithdrawalCredentials())
				}
				if other.ValidatorSet().Get(i).EffectiveBalance() != postState.ValidatorSet().Get(i).EffectiveBalance() {
					fmt.Println("difference in effective", i, other.ValidatorSet().Get(i).EffectiveBalance(), postState.ValidatorSet().Get(i).EffectiveBalance())
				}
				if other.ValidatorSet().Get(i).Slashed() != postState.ValidatorSet().Get(i).Slashed() {
					fmt.Println("difference in slashed", i, other.ValidatorSet().Get(i).Slashed(), postState.ValidatorSet().Get(i).Slashed())
				}
				if other.ValidatorSet().Get(i).ActivationEligibilityEpoch() != postState.ValidatorSet().Get(i).ActivationEligibilityEpoch() {
					fmt.Println("difference in activation", i, other.ValidatorSet().Get(i).ActivationEligibilityEpoch(), postState.ValidatorSet().Get(i).ActivationEligibilityEpoch())
				}
				if other.ValidatorSet().Get(i).ActivationEpoch() != postState.ValidatorSet().Get(i).ActivationEpoch() {
					fmt.Println("difference in activation", i, other.ValidatorSet().Get(i).ActivationEpoch(), postState.ValidatorSet().Get(i).ActivationEpoch())
				}
				if other.ValidatorSet().Get(i).ExitEpoch() != postState.ValidatorSet().Get(i).ExitEpoch() {
					fmt.Println("difference in exit", i, other.ValidatorSet().Get(i).ExitEpoch(), postState.ValidatorSet().Get(i).ExitEpoch())
				}
				if other.ValidatorSet().Get(i).WithdrawableEpoch() != postState.ValidatorSet().Get(i).WithdrawableEpoch() {
					fmt.Println("difference in withdrawable", i, other.ValidatorSet().Get(i).WithdrawableEpoch(), postState.ValidatorSet().Get(i).WithdrawableEpoch())
				}
			}
			otherRoot, err := other.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, postRoot, otherRoot)
		})
	}
}

func readWithoutExecutionBodies(t *testing.T, handler *ApiHandler, db kv.RoDB, genesis *state.CachingBeaconState) {
	validators := state_accessors.NewStaticValidatorTable()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error { return state_accessors.ReadValidatorsTable(tx, validators) }))
	snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{}, handler.beaconChainCfg, datadir.New(t.TempDir()), log.Root())
	t.Cleanup(snapshots.Close)
	handler.blockReader = freezeblocks.NewBeaconSnapshotReader(snapshots, failingExecutionReader{}, handler.beaconChainCfg)
	handler.stateReader = historical_states_reader.NewHistoricalStatesReader(handler.beaconChainCfg, handler.blockReader, validators, genesis, nil, handler.syncedData)
}

func getDebugState(t *testing.T, handler *ApiHandler, version clparams.StateVersion, slot uint64) *state.CachingBeaconState {
	rec := serveBeaconGet(t, handler, fmt.Sprintf("/eth/v2/debug/beacon/states/%d", slot), "application/octet-stream")
	require.Equal(t, http.StatusOK, rec.Code, "slot %d: %s", slot, rec.Body.String())
	got := state.New(handler.beaconChainCfg)
	require.NoError(t, got.DecodeSSZ(rec.Body.Bytes(), int(version)))
	return got
}

func TestGetStateFullHistoricalWithoutExecutionBodies(t *testing.T) {
	for _, tc := range []struct {
		name        string
		version     clparams.StateVersion
		fromSlot    uint64
		beforeMerge bool
	}{
		{name: "phase0", version: clparams.Phase0Version},
		{name: "bellatrix", version: clparams.BellatrixVersion, fromSlot: 96},
		{name: "bellatrix block before the merge", version: clparams.BellatrixVersion, fromSlot: 160, beforeMerge: true},
		{name: "capella", version: clparams.CapellaVersion},
		{name: "electra", version: clparams.ElectraVersion, fromSlot: 8288},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, blocks, _, preState, _, handler, _, _, _, _ := setupTestingHandler(t, tc.version, log.Root(), true)
			if tc.beforeMerge {
				slot := blocks[len(blocks)-1].Block.Slot
				blocks[len(blocks)-1] = newStoredBlock(t, db, handler.beaconChainCfg, tc.version, slot, common.Hash{}, nil)
				handler.blockReader.(*tests.MockBlockReader).U[slot] = blocks[len(blocks)-1]
			}
			readStateRoots := func() (roots []common.Hash) {
				for _, block := range blocks {
					slot := block.Block.Slot
					if slot < tc.fromSlot {
						continue
					}
					got := getDebugState(t, handler, tc.version, slot)
					blockHeader := block.SignedBeaconBlockHeader().Header
					blockHeader.Root = common.Hash{}
					require.Equal(t, *blockHeader, got.LatestBlockHeader(), "slot %d", slot)
					if tc.version >= clparams.BellatrixVersion {
						payloadHeader, err := block.Block.Body.ExecutionPayload.PayloadHeader()
						require.NoError(t, err)
						wantRoot, err := payloadHeader.HashSSZ()
						require.NoError(t, err)
						gotRoot, err := got.LatestExecutionPayloadHeader().HashSSZ()
						require.NoError(t, err)
						require.Equal(t, wantRoot, gotRoot, "slot %d", slot)
					}
					root, err := got.HashSSZ()
					require.NoError(t, err)
					roots = append(roots, root)
				}
				require.NotEmpty(t, roots)
				return roots
			}

			want := readStateRoots()
			readWithoutExecutionBodies(t, handler, db, preState)
			require.Equal(t, want, readStateRoots())
		})
	}
}

func TestGetStateFullForkchoice(t *testing.T) {
	// setupTestingHandler(t, clparams.Phase0Version)
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)

	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)

	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot

	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}

	fcu.StateAtBlockRootVal[fcu.HeadVal] = postState

	cases := []struct {
		blockID string
		code    int
	}{
		{
			blockID: "0x" + common.Bytes2Hex(postRoot[:]),
			code:    http.StatusOK,
		},
		{
			blockID: "finalized",
			code:    http.StatusOK,
		},
		{
			blockID: "0x" + common.Bytes2Hex(make([]byte, 32)),
			code:    http.StatusNotFound,
		},
		{
			blockID: strconv.FormatInt(int64(postState.Slot()), 10),
			code:    http.StatusOK,
		},
	}

	for _, c := range cases {
		t.Run(c.blockID, func(t *testing.T) {
			server := httptest.NewServer(handler.mux)
			defer server.Close()
			// Query the block in the handler with /eth/v2/beacon/states/{block_id} with content-type octet-stream
			req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v2/debug/beacon/states/"+c.blockID, nil)
			require.NoError(t, err)
			req.Header.Set("Accept", "application/octet-stream")

			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)

			defer resp.Body.Close()
			require.Equal(t, c.code, resp.StatusCode)
			if resp.StatusCode != http.StatusOK {
				return
			}
			// read the all of the octect
			out, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			other := state.New(&clparams.MainnetBeaconConfig)
			require.NoError(t, other.DecodeSSZ(out, int(clparams.Phase0Version)))

			otherRoot, err := other.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, postRoot, otherRoot)
		})
	}
}

// TestGetStateFullSkipsForkchoiceStateAtLaterSlot pins that a fork choice state
// advanced past its block, as an anchor state can be, is not served for that
// block's slot or root.
func TestGetStateFullSkipsForkchoiceStateAtLaterSlot(t *testing.T) {
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)

	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}

	advanced, err := postState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(advanced, postState.Slot()+1))
	fcu.StateAtBlockRootVal[fcu.HeadVal] = advanced

	for _, stateID := range []string{
		"0x" + common.Bytes2Hex(postRoot[:]),
		strconv.FormatUint(postState.Slot(), 10),
	} {
		t.Run(stateID, func(t *testing.T) {
			server := httptest.NewServer(handler.mux)
			defer server.Close()
			req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v2/debug/beacon/states/"+stateID, nil)
			require.NoError(t, err)
			req.Header.Set("Accept", "application/octet-stream")
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			require.Equal(t, http.StatusOK, resp.StatusCode)

			out, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			got := state.New(&clparams.MainnetBeaconConfig)
			require.NoError(t, got.DecodeSSZ(out, int(clparams.Phase0Version)))
			require.Equal(t, postState.Slot(), got.Slot())
			gotRoot, err := got.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, postRoot, gotRoot)
		})
	}
}

// An invalid block or state id is answered 400 by every endpoint, also by those that return the parser's error as is.
func TestInvalidIdsAreBadRequests(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	server := httptest.NewServer(handler.mux)
	defer server.Close()

	for _, path := range []string{
		"/eth/v2/beacon/blocks/18446744073709551616",
		"/eth/v2/beacon/blocks/not-an-id",
		"/eth/v1/beacon/blob_sidecars/18446744073709551616",
		"/eth/v1/beacon/states/18446744073709551616/root",
		"/eth/v2/debug/beacon/states/not-an-id",
	} {
		t.Run(path, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+path, nil)
			require.NoError(t, err)
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			require.Equal(t, http.StatusBadRequest, resp.StatusCode)
			var body struct{ Message string }
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
			require.True(t, strings.HasPrefix(body.Message, "invalid path variable"), body.Message)
		})
	}
}

// A fork choice failure while reading a valid state id is an internal error, not an invalid id.
func TestGetStateFullForkchoiceErrorIsInternal(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)

	var err error
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	fcu.GetStateAtBlockRootFn = func(common.Hash) (*state.CachingBeaconState, error) {
		return nil, errors.New("fork graph read failed")
	}

	server := httptest.NewServer(handler.mux)
	defer server.Close()
	req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v2/debug/beacon/states/head", nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}

// TestGetStateFullFinalizedServesAdvancedForkchoiceState pins that a named
// state_id still gets the fork choice state when it was advanced past its
// block, as the anchor checkpoint state can be.
func TestGetStateFullFinalizedServesAdvancedForkchoiceState(t *testing.T) {
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)

	var err error
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}

	advanced, err := postState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(advanced, postState.Slot()+1))
	advancedRoot, err := advanced.HashSSZ()
	require.NoError(t, err)
	fcu.StateAtBlockRootVal[fcu.HeadVal] = advanced

	server := httptest.NewServer(handler.mux)
	defer server.Close()
	req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v2/debug/beacon/states/finalized", nil)
	require.NoError(t, err)
	req.Header.Set("Accept", "application/octet-stream")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	got := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, got.DecodeSSZ(out, int(clparams.Phase0Version)))
	require.Equal(t, advanced.Slot(), got.Slot())
	gotRoot, err := got.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, advancedRoot, gotRoot)
}

func TestGetStateSyncCommittees(t *testing.T) {
	// setupTestingHandler(t, clparams.Phase0Version)
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)

	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot

	cSyncCommittee := postState.CurrentSyncCommittee().Copy()
	nSyncCommittee := postState.NextSyncCommittee().Copy()

	fcu.GetSyncCommitteesVal[fcu.HeadSlotVal] = [2]*solid.SyncCommittee{
		cSyncCommittee,
		nSyncCommittee,
	}

	fcu.JustifiedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}

	cases := []struct {
		blockID string
		code    int
	}{
		{
			blockID: "0x" + common.Bytes2Hex(postRoot[:]),
			code:    http.StatusOK,
		},
		{
			blockID: "justified",
			code:    http.StatusOK,
		},
		{
			blockID: "0x" + common.Bytes2Hex(make([]byte, 32)),
			code:    http.StatusNotFound,
		},
		{
			blockID: strconv.FormatInt(int64(postState.Slot()), 10),
			code:    http.StatusOK,
		},
	}
	expected := `{"data":{"validators":["109","134","145","89","181","81","159","168","34","251","3","205","213","202","99","121","80","149","18","65","201","227","116","69","100","74","160","198","16","131","0","73","210","122","209","217","97","237","136","98","229","248","176","95","150","171","238","191","200","220","33","219","126","9","214","124","56","86","169","208","125","85","25","88","13","190","153","183","96","165","180","90","164","104","240","123","118","196","163","222","231","127","241","77","68","32","62","79","44","58","14","187","151","243","139","142","174","106","228","102","223","31","120","5","43","255","179","66","119","170","60","152","167","194","4","112","156","233","254","203","1","55","53","19","92","21","28","42","141","162","146","57","23","45","158","93","212","38","2","206","246","225","195","189","47","193","224","242","76","138","84","140","111","51","135","113","41","133","207","30","82","175","161","6","249","83","234","155","244","177","108","252","94","143","173","8","154","75","50","49","39","36","182","101","48","12","172","87","250","59","24","157","215","218","72","185","71","7","253","114","230","226","110","46","166","91","130","20","137","117","132","204","221","52","197","188","11","232","67","115","245","26","35","103","186","37","27","235","64","40","70","239","236","211","61","29","216","199","63","54","78","105","184","15","10","147","247","22","144","107","128","17","178","148","129","192","109","134","145","89","181","81","159","168","34","251","3","205","213","202","99","121","80","149","18","65","201","227","116","69","100","74","160","198","16","131","0","73","210","122","209","217","97","237","136","98","229","248","176","95","150","171","238","191","200","220","33","219","126","9","214","124","56","86","169","208","125","85","25","88","13","190","153","183","96","165","180","90","164","104","240","123","118","196","163","222","231","127","241","77","68","32","62","79","44","58","14","187","151","243","139","142","174","106","228","102","223","31","120","5","43","255","179","66","119","170","60","152","167","194","4","112","156","233","254","203","1","55","53","19","92","21","28","42","141","162","146","57","23","45","158","93","212","38","2","206","246","225","195","189","47","193","224","242","76","138","84","140","111","51","135","113","41","133","207","30","82","175","161","6","249","83","234","155","244","177","108","252","94","143","173","8","154","75","50","49","39","36","182","101","48","12","172","87","250","59","24","157","215","218","72","185","71","7","253","114","230","226","110","46","166","91","130","20","137","117","132","204","221","52","197","188","11","232","67","115","245","26","35","103","186","37","27","235","64","40","70","239","236","211","61","29","216","199","63","54","78","105","184","15","10","147","247","22","144","107","128","17","178","148","129","192"],"validator_aggregates":[["109","134","145","89","181","81","159","168","34","251","3","205","213","202","99","121","80","149","18","65","201","227","116","69","100","74","160","198","16","131","0","73","210","122","209","217","97","237","136","98","229","248","176","95","150","171","238","191","200","220","33","219","126","9","214","124","56","86","169","208","125","85","25","88","13","190","153","183","96","165","180","90","164","104","240","123","118","196","163","222","231","127","241","77","68","32","62","79","44","58","14","187","151","243","139","142","174","106","228","102","223","31","120","5","43","255","179","66","119","170","60","152","167","194","4","112","156","233","254","203","1","55","53","19","92","21","28","42"],["141","162","146","57","23","45","158","93","212","38","2","206","246","225","195","189","47","193","224","242","76","138","84","140","111","51","135","113","41","133","207","30","82","175","161","6","249","83","234","155","244","177","108","252","94","143","173","8","154","75","50","49","39","36","182","101","48","12","172","87","250","59","24","157","215","218","72","185","71","7","253","114","230","226","110","46","166","91","130","20","137","117","132","204","221","52","197","188","11","232","67","115","245","26","35","103","186","37","27","235","64","40","70","239","236","211","61","29","216","199","63","54","78","105","184","15","10","147","247","22","144","107","128","17","178","148","129","192"],["109","134","145","89","181","81","159","168","34","251","3","205","213","202","99","121","80","149","18","65","201","227","116","69","100","74","160","198","16","131","0","73","210","122","209","217","97","237","136","98","229","248","176","95","150","171","238","191","200","220","33","219","126","9","214","124","56","86","169","208","125","85","25","88","13","190","153","183","96","165","180","90","164","104","240","123","118","196","163","222","231","127","241","77","68","32","62","79","44","58","14","187","151","243","139","142","174","106","228","102","223","31","120","5","43","255","179","66","119","170","60","152","167","194","4","112","156","233","254","203","1","55","53","19","92","21","28","42"],["141","162","146","57","23","45","158","93","212","38","2","206","246","225","195","189","47","193","224","242","76","138","84","140","111","51","135","113","41","133","207","30","82","175","161","6","249","83","234","155","244","177","108","252","94","143","173","8","154","75","50","49","39","36","182","101","48","12","172","87","250","59","24","157","215","218","72","185","71","7","253","114","230","226","110","46","166","91","130","20","137","117","132","204","221","52","197","188","11","232","67","115","245","26","35","103","186","37","27","235","64","40","70","239","236","211","61","29","216","199","63","54","78","105","184","15","10","147","247","22","144","107","128","17","178","148","129","192"]]},"execution_optimistic":false,"finalized":false}` + "\n"
	for _, c := range cases {
		t.Run(c.blockID, func(t *testing.T) {
			server := httptest.NewServer(handler.mux)
			defer server.Close()
			req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/states/"+c.blockID+"/sync_committees", nil)
			require.NoError(t, err)
			resp, err := server.Client().Do(req)
			require.NoError(t, err)

			defer resp.Body.Close()
			require.Equal(t, c.code, resp.StatusCode)
			if resp.StatusCode != http.StatusOK {
				return
			}
			// read the all of the octect
			out, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, expected, string(out))
		})
	}
}

func TestGetStateSyncCommitteesHistorical(t *testing.T) {
	// setupTestingHandler(t, clparams.Phase0Version)
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)

	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot

	//fcu.JustifiedCheckpointVal = solid.NewCheckpointFromParameters(fcu.HeadVal, fcu.HeadSlotVal/32)
	fcu.JustifiedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}

	cases := []struct {
		blockID string
		code    int
	}{
		{
			blockID: "0x" + common.Bytes2Hex(postRoot[:]),
			code:    http.StatusOK,
		},
		{
			blockID: "justified",
			code:    http.StatusOK,
		},
		{
			blockID: "0x" + common.Bytes2Hex(make([]byte, 32)),
			code:    http.StatusNotFound,
		},
		{
			blockID: strconv.FormatInt(int64(postState.Slot()), 10),
			code:    http.StatusOK,
		},
	}
	expected := `{"data":{"validators":["109","134","145","89","181","81","159","168","34","251","3","205","213","202","99","121","80","149","18","65","201","227","116","69","100","74","160","198","16","131","0","73","210","122","209","217","97","237","136","98","229","248","176","95","150","171","238","191","200","220","33","219","126","9","214","124","56","86","169","208","125","85","25","88","13","190","153","183","96","165","180","90","164","104","240","123","118","196","163","222","231","127","241","77","68","32","62","79","44","58","14","187","151","243","139","142","174","106","228","102","223","31","120","5","43","255","179","66","119","170","60","152","167","194","4","112","156","233","254","203","1","55","53","19","92","21","28","42","141","162","146","57","23","45","158","93","212","38","2","206","246","225","195","189","47","193","224","242","76","138","84","140","111","51","135","113","41","133","207","30","82","175","161","6","249","83","234","155","244","177","108","252","94","143","173","8","154","75","50","49","39","36","182","101","48","12","172","87","250","59","24","157","215","218","72","185","71","7","253","114","230","226","110","46","166","91","130","20","137","117","132","204","221","52","197","188","11","232","67","115","245","26","35","103","186","37","27","235","64","40","70","239","236","211","61","29","216","199","63","54","78","105","184","15","10","147","247","22","144","107","128","17","178","148","129","192","109","134","145","89","181","81","159","168","34","251","3","205","213","202","99","121","80","149","18","65","201","227","116","69","100","74","160","198","16","131","0","73","210","122","209","217","97","237","136","98","229","248","176","95","150","171","238","191","200","220","33","219","126","9","214","124","56","86","169","208","125","85","25","88","13","190","153","183","96","165","180","90","164","104","240","123","118","196","163","222","231","127","241","77","68","32","62","79","44","58","14","187","151","243","139","142","174","106","228","102","223","31","120","5","43","255","179","66","119","170","60","152","167","194","4","112","156","233","254","203","1","55","53","19","92","21","28","42","141","162","146","57","23","45","158","93","212","38","2","206","246","225","195","189","47","193","224","242","76","138","84","140","111","51","135","113","41","133","207","30","82","175","161","6","249","83","234","155","244","177","108","252","94","143","173","8","154","75","50","49","39","36","182","101","48","12","172","87","250","59","24","157","215","218","72","185","71","7","253","114","230","226","110","46","166","91","130","20","137","117","132","204","221","52","197","188","11","232","67","115","245","26","35","103","186","37","27","235","64","40","70","239","236","211","61","29","216","199","63","54","78","105","184","15","10","147","247","22","144","107","128","17","178","148","129","192"],"validator_aggregates":[["109","134","145","89","181","81","159","168","34","251","3","205","213","202","99","121","80","149","18","65","201","227","116","69","100","74","160","198","16","131","0","73","210","122","209","217","97","237","136","98","229","248","176","95","150","171","238","191","200","220","33","219","126","9","214","124","56","86","169","208","125","85","25","88","13","190","153","183","96","165","180","90","164","104","240","123","118","196","163","222","231","127","241","77","68","32","62","79","44","58","14","187","151","243","139","142","174","106","228","102","223","31","120","5","43","255","179","66","119","170","60","152","167","194","4","112","156","233","254","203","1","55","53","19","92","21","28","42"],["141","162","146","57","23","45","158","93","212","38","2","206","246","225","195","189","47","193","224","242","76","138","84","140","111","51","135","113","41","133","207","30","82","175","161","6","249","83","234","155","244","177","108","252","94","143","173","8","154","75","50","49","39","36","182","101","48","12","172","87","250","59","24","157","215","218","72","185","71","7","253","114","230","226","110","46","166","91","130","20","137","117","132","204","221","52","197","188","11","232","67","115","245","26","35","103","186","37","27","235","64","40","70","239","236","211","61","29","216","199","63","54","78","105","184","15","10","147","247","22","144","107","128","17","178","148","129","192"],["109","134","145","89","181","81","159","168","34","251","3","205","213","202","99","121","80","149","18","65","201","227","116","69","100","74","160","198","16","131","0","73","210","122","209","217","97","237","136","98","229","248","176","95","150","171","238","191","200","220","33","219","126","9","214","124","56","86","169","208","125","85","25","88","13","190","153","183","96","165","180","90","164","104","240","123","118","196","163","222","231","127","241","77","68","32","62","79","44","58","14","187","151","243","139","142","174","106","228","102","223","31","120","5","43","255","179","66","119","170","60","152","167","194","4","112","156","233","254","203","1","55","53","19","92","21","28","42"],["141","162","146","57","23","45","158","93","212","38","2","206","246","225","195","189","47","193","224","242","76","138","84","140","111","51","135","113","41","133","207","30","82","175","161","6","249","83","234","155","244","177","108","252","94","143","173","8","154","75","50","49","39","36","182","101","48","12","172","87","250","59","24","157","215","218","72","185","71","7","253","114","230","226","110","46","166","91","130","20","137","117","132","204","221","52","197","188","11","232","67","115","245","26","35","103","186","37","27","235","64","40","70","239","236","211","61","29","216","199","63","54","78","105","184","15","10","147","247","22","144","107","128","17","178","148","129","192"]]},"execution_optimistic":false,"finalized":false}` + "\n"
	for _, c := range cases {
		t.Run(c.blockID, func(t *testing.T) {
			server := httptest.NewServer(handler.mux)
			defer server.Close()
			req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/states/"+c.blockID+"/sync_committees", nil)
			require.NoError(t, err)
			resp, err := server.Client().Do(req)
			require.NoError(t, err)

			defer resp.Body.Close()
			require.Equal(t, c.code, resp.StatusCode)
			if resp.StatusCode != http.StatusOK {
				return
			}
			// read the all of the octect
			out, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, expected, string(out))
		})
	}
}

func TestMissingSyncCommitteesBeforeInvalidEpoch(t *testing.T) {
	db, blocks, _, _, _, h, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := h.beaconChainCfg
	slot := blocks[0].Block.Slot
	key := base_encoding.Encode64ToBytes4(cfg.RoundSlotToSyncCommitteePeriod(slot))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := tx.Delete(kv.CurrentSyncCommittee, key); err != nil {
			return err
		}
		return tx.Delete(kv.NextSyncCommittee, key)
	}))

	epoch := slot/cfg.SlotsPerEpoch + 2*cfg.EpochsPerSyncCommitteePeriod
	path := fmt.Sprintf("/eth/v1/beacon/states/%d/sync_committees?epoch=%d", slot, epoch)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody))
	require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "could not read sync committees")
}

func TestGetStateSyncCommitteesEpochOutsideStatePeriod(t *testing.T) {
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	var err error
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	stateEpoch := postState.Slot() / handler.beaconChainCfg.SlotsPerEpoch
	epochsPerPeriod := handler.beaconChainCfg.EpochsPerSyncCommitteePeriod

	for _, c := range []struct {
		name  string
		epoch uint64
		code  int
	}{
		{name: "state period", epoch: stateEpoch, code: http.StatusOK},
		{name: "next period", epoch: stateEpoch + epochsPerPeriod, code: http.StatusOK},
		{name: "two periods ahead", epoch: stateEpoch + 2*epochsPerPeriod, code: http.StatusBadRequest},
		// Its first slot wraps to the first slot of the state's epoch.
		{name: "epoch whose slot overflows", epoch: math.MaxUint64/handler.beaconChainCfg.SlotsPerEpoch + 1 + stateEpoch, code: http.StatusBadRequest},
	} {
		t.Run(c.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet,
				fmt.Sprintf("/eth/v1/beacon/states/%d/sync_committees?epoch=%d", postState.Slot(), c.epoch), http.NoBody))
			require.Equal(t, c.code, recorder.Code, recorder.Body.String())
		})
	}
}

func TestGetStateFinalityCheckpoints(t *testing.T) {
	// setupTestingHandler(t, clparams.Phase0Version)
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)

	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)

	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot

	//fcu.JustifiedCheckpointVal = solid.NewCheckpointFromParameters(fcu.HeadVal, fcu.HeadSlotVal/32)
	fcu.JustifiedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}

	cases := []struct {
		blockID string
		code    int
	}{
		{
			blockID: "0x" + common.Bytes2Hex(postRoot[:]),
			code:    http.StatusOK,
		},
		{
			blockID: "justified",
			code:    http.StatusOK,
		},
		{
			blockID: "0x" + common.Bytes2Hex(make([]byte, 32)),
			code:    http.StatusNotFound,
		},
		{
			blockID: strconv.FormatInt(int64(postState.Slot()), 10),
			code:    http.StatusOK,
		},
	}
	expected := `{"data":{"finalized":{"epoch":"1","root":"0xde46b0f2ed5e72f0cec20246403b14c963ec995d7c2825f3532b0460c09d5693"},"current_justified":{"epoch":"3","root":"0xa6e47f164b1a3ca30ea3b2144bd14711de442f51e5b634750a12a1734e24c987"},"previous_justified":{"epoch":"2","root":"0x4c3ee7969e485696669498a88c17f70e6999c40603e2f4338869004392069063"}},"execution_optimistic":false,"finalized":false}` + "\n"
	for _, c := range cases {
		t.Run(c.blockID, func(t *testing.T) {
			server := httptest.NewServer(handler.mux)
			defer server.Close()
			req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/states/"+c.blockID+"/finality_checkpoints", nil)
			require.NoError(t, err)
			resp, err := server.Client().Do(req)
			require.NoError(t, err)

			defer resp.Body.Close()
			require.Equal(t, c.code, resp.StatusCode)
			if resp.StatusCode != http.StatusOK {
				return
			}
			// read the all of the octect
			out, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, expected, string(out))
		})
	}
}

func TestGetRandao(t *testing.T) {
	// setupTestingHandler(t, clparams.Phase0Version)
	db, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)

	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)

	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot

	//fcu.JustifiedCheckpointVal = solid.NewCheckpointFromParameters(fcu.HeadVal, fcu.HeadSlotVal/32)
	fcu.JustifiedCheckpointVal = solid.Checkpoint{Epoch: fcu.HeadSlotVal / 32, Root: fcu.HeadVal}
	cases := []struct {
		blockID string
		code    int
	}{
		{
			blockID: "0x" + common.Bytes2Hex(postRoot[:]),
			code:    http.StatusOK,
		},
		{
			blockID: "justified",
			code:    http.StatusOK,
		},
		{
			blockID: "0x" + common.Bytes2Hex(make([]byte, 32)),
			code:    http.StatusNotFound,
		},
		{
			blockID: strconv.FormatInt(int64(postState.Slot()), 10),
			code:    http.StatusOK,
		},
	}
	expected := `{"data":{"randao":"0xdeec617717272914bfd73e02ca1da113a83cf4cf33cd4939486509e2da4ccf4e"},"execution_optimistic":false,"finalized":false}` + "\n"
	for _, c := range cases {
		t.Run(c.blockID, func(t *testing.T) {
			server := httptest.NewServer(handler.mux)
			defer server.Close()
			req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/states/"+c.blockID+"/randao", nil)
			require.NoError(t, err)
			resp, err := server.Client().Do(req)
			require.NoError(t, err)

			defer resp.Body.Close()
			require.Equal(t, c.code, resp.StatusCode)
			if resp.StatusCode != http.StatusOK {
				return
			}
			// read the all of the octect
			out, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, expected, string(out))
		})
	}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.IntraRandaoMixes, base_encoding.Encode64ToBytes4(postState.Slot()))
	}))
	server := httptest.NewServer(handler.mux)
	defer server.Close()
	req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/states/"+strconv.FormatInt(int64(postState.Slot()), 10)+"/randao", nil)
	require.NoError(t, err)
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.IntraRandaoMixes, base_encoding.Encode64ToBytes4(postState.Slot()), make([]byte, 31))
	}))
	req, err = http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/states/"+strconv.FormatInt(int64(postState.Slot()), 10)+"/randao", nil)
	require.NoError(t, err)
	resp, err = server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}

func TestGetRandaoMissingPreviousEpochMix(t *testing.T) {
	db, _, _, pre, post, h, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	epoch := post.Slot() / h.beaconChainCfg.SlotsPerEpoch
	require.Greater(t, epoch, pre.Slot()/h.beaconChainCfg.SlotsPerEpoch)
	queryEpoch := epoch - 1
	path := fmt.Sprintf("/eth/v1/beacon/states/%d/randao?epoch=%d", post.Slot(), queryEpoch)
	available := httptest.NewRecorder()
	h.mux.ServeHTTP(available, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	require.Equal(t, http.StatusOK, available.Code, available.Body.String())

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.RandaoMixes, base_encoding.Encode64ToBytes4(queryEpoch*h.beaconChainCfg.SlotsPerEpoch))
	}))
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	require.Equal(t, http.StatusNotFound, rec.Code, "unavailable previous-epoch mix must return 404: GET %s returned %d: %s", path, rec.Code, rec.Body.String())
}

func TestGetRandaoEpochOutOfRange(t *testing.T) {
	_, _, _, _, post, h, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	epoch := post.Slot() / h.beaconChainCfg.SlotsPerEpoch
	for _, queryEpoch := range []uint64{epoch + 1, math.MaxUint64} {
		path := fmt.Sprintf("/eth/v1/beacon/states/%d/randao?epoch=%d", post.Slot(), queryEpoch)
		rec := httptest.NewRecorder()
		h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	}
}

func TestGetRandaoHistoricalEpochBoundary(t *testing.T) {
	db, blocks, _, _, _, h, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	stateEpoch := h.beaconChainCfg.EpochsPerHistoricalVector + 5
	oldestValidEpoch := stateEpoch - h.beaconChainCfg.EpochsPerHistoricalVector + 1
	stateSlot := stateEpoch * h.beaconChainCfg.SlotsPerEpoch
	root, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := beacon_indicies.WriteHeaderSlot(tx, root, stateSlot); err != nil {
			return err
		}
		if err := beacon_indicies.MarkRootCanonical(tx, stateSlot, root); err != nil {
			return err
		}
		if err := tx.Put(kv.RandaoMixes, base_encoding.Encode64ToBytes4(oldestValidEpoch*h.beaconChainCfg.SlotsPerEpoch), make([]byte, 32)); err != nil {
			return err
		}
		return tx.Put(kv.IntraRandaoMixes, base_encoding.Encode64ToBytes4(stateSlot), make([]byte, 32))
	}))
	for _, tc := range []struct {
		epoch uint64
		code  int
	}{
		{oldestValidEpoch - 1, http.StatusBadRequest},
		{oldestValidEpoch, http.StatusOK},
	} {
		path := fmt.Sprintf("/eth/v1/beacon/states/%d/randao?epoch=%d", stateSlot, tc.epoch)
		rec := httptest.NewRecorder()
		h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		require.Equal(t, tc.code, rec.Code, rec.Body.String())
	}
}

func TestGetRandaoFromForkchoice(t *testing.T) {
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)
	lastRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)

	cfg := handler.beaconChainCfg
	stateEpoch := postState.Slot() / cfg.SlotsPerEpoch
	fcu.RandaoMixVal = map[common.Hash]map[uint64]common.Hash{
		lastRoot: {
			stateEpoch:     {0x11, 0x22},
			stateEpoch - 1: {0x33, 0x44},
		},
	}

	code, body := getProposerDutiesStatus(t, handler, "/eth/v1/beacon/states/0x"+common.Bytes2Hex(postRoot[:])+"/randao")
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, `{"data":{"randao":"0x1122000000000000000000000000000000000000000000000000000000000000"},"execution_optimistic":false,"finalized":false}`+"\n", body)

	code, body = getProposerDutiesStatus(t, handler, "/eth/v1/beacon/states/0x"+common.Bytes2Hex(postRoot[:])+"/randao?epoch="+strconv.FormatUint(stateEpoch-1, 10))
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, `{"data":{"randao":"0x3344000000000000000000000000000000000000000000000000000000000000"},"execution_optimistic":false,"finalized":false}`+"\n", body)
}

func TestGetRandaoNonCanonicalForkchoice(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)

	slot := blocks[0].Block.Slot
	root := common.Hash{0xca, 0xfd}
	stateRoot := common.Hash{0xca, 0xfe}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := beacon_indicies.WriteHeaderSlot(tx, root, slot); err != nil {
			return err
		}
		return beacon_indicies.WriteStateRoot(tx, root, stateRoot)
	}))

	cfg := handler.beaconChainCfg
	stateEpoch := slot / cfg.SlotsPerEpoch
	fcu.RandaoMixVal = map[common.Hash]map[uint64]common.Hash{root: {stateEpoch: {0x55, 0x66}}}
	path := "/eth/v1/beacon/states/0x" + common.Bytes2Hex(stateRoot[:]) + "/randao"

	code, body := getProposerDutiesStatus(t, handler, path)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, `{"data":{"randao":"0x5566000000000000000000000000000000000000000000000000000000000000"},"execution_optimistic":false,"finalized":false}`+"\n", body)

	delete(fcu.RandaoMixVal, root)
	code, _ = getProposerDutiesStatus(t, handler, path)
	require.Equal(t, http.StatusNotFound, code)
}

func requireCommitteeStatus(t *testing.T, h *ApiHandler, stateID string, epoch uint64, want int) *httptest.ResponseRecorder {
	t.Helper()

	path := fmt.Sprintf("/eth/v1/beacon/states/%s/committees?epoch=%d", stateID, epoch)
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	require.Equal(t, want, rec.Code, "GET %s: %s", path, rec.Body.String())
	return rec
}

func TestGetCommitteesHeadSeedBounds(t *testing.T) {
	_, blocks, _, _, head, h, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	headEpoch := state.Epoch(head)
	recentSlot := blocks[len(blocks)-1-int(h.beaconChainCfg.SlotsPerEpoch)].Block.Slot
	require.Less(t, recentSlot/h.beaconChainCfg.SlotsPerEpoch, headEpoch)
	require.NotEqual(t, head.GetRandaoMixes(headEpoch), head.GetRandaoMixes(headEpoch+1))

	for _, tc := range []struct {
		stateID string
		epoch   uint64
	}{
		{"head", headEpoch},
		{strconv.FormatUint(recentSlot, 10), recentSlot / h.beaconChainCfg.SlotsPerEpoch},
	} {
		requireCommitteeStatus(t, h, tc.stateID, tc.epoch+2, http.StatusOK)
		requireCommitteeStatus(t, h, tc.stateID, tc.epoch+3, http.StatusBadRequest)
	}
}

func TestGetCommitteesHeadSeedRetention(t *testing.T) {
	_, _, _, _, head, h, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := head.BeaconConfig()
	vectorLength := cfg.EpochsPerHistoricalVector

	for _, tc := range []struct {
		stateEpoch uint64
		epoch      uint64
		code       int
	}{
		{vectorLength - 3, 0, http.StatusOK},
		{vectorLength - 2, 0, http.StatusBadRequest},
		{vectorLength - 2, 1, http.StatusOK},
		{vectorLength - 1, 1, http.StatusBadRequest},
		{vectorLength + 1, 4, http.StatusOK},
		{vectorLength + 1, 3, http.StatusBadRequest},
	} {
		t.Run(fmt.Sprintf("state_%d_epoch_%d", tc.stateEpoch, tc.epoch), func(t *testing.T) {
			require.NoError(t, head.SetSlot(tc.stateEpoch*cfg.SlotsPerEpoch))
			require.NoError(t, syncedData.OnHeadStateWithBlockRoot(head, syncedData.HeadRoot()))
			requireCommitteeStatus(t, h, "head", tc.epoch, tc.code)
		})
	}
}

func TestGetCommitteesHeadSeedBoundUsesViewedStateEpoch(t *testing.T) {
	_, _, _, _, head, h, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	headEpoch := state.Epoch(head)
	slotsPerEpoch := head.BeaconConfig().SlotsPerEpoch
	require.NoError(t, head.SetSlot((headEpoch+1)*slotsPerEpoch))
	h.syncedData = overwriteBeforeViewSyncedData{SyncedData: syncedData, t: t, next: head}
	require.Equal(t, headEpoch, h.syncedData.HeadSlot()/slotsPerEpoch)

	requireCommitteeStatus(t, h, "head", headEpoch+3, http.StatusOK)
}

func TestGetCommitteesMissingRandaoMixReturns404(t *testing.T) {
	db, _, _, _, post, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	fcu.FinalizedSlotVal = post.Slot() + 1
	epoch := post.Slot()/h.beaconChainCfg.SlotsPerEpoch - 1
	path := fmt.Sprintf("/eth/v1/beacon/states/%d/committees?epoch=%d", post.Slot(), epoch)
	request := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		return rec
	}
	available := request()
	require.Equal(t, http.StatusOK, available.Code, available.Body.String())
	mixEpoch := epoch - h.beaconChainCfg.MinSeedLookahead - 1
	key := base_encoding.Encode64ToBytes4(mixEpoch * h.beaconChainCfg.SlotsPerEpoch)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		mix, err := tx.GetOne(kv.RandaoMixes, key)
		if err != nil {
			return err
		}
		require.Len(t, mix, 32)
		return tx.Delete(kv.RandaoMixes, key)
	}))
	missing := request()
	require.Equal(t, http.StatusNotFound, missing.Code, missing.Body.String())
	var response struct {
		Message string `json:"message"`
	}
	require.NoError(t, json.Unmarshal(missing.Body.Bytes(), &response))
	require.Contains(t, response.Message, "randao mix")
}

func TestGetCommitteesArchiveRejectsNoncanonicalRoot(t *testing.T) {
	db, _, _, _, post, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	fcu.FinalizedSlotVal = post.Slot() + 1
	epoch := post.Slot()/h.beaconChainCfg.SlotsPerEpoch - 1
	requireCommitteeStatus(t, h, fmt.Sprint(post.Slot()), epoch, http.StatusOK)

	side := writeNoncanonicalHeader(t, db, post.Slot())
	rec := requireCommitteeStatus(t, h, side.Root.Hex(), epoch, http.StatusNotFound)
	require.Contains(t, rec.Body.String(), "state not found")
}

func writeNoncanonicalHeader(t *testing.T, db kv.RwDB, slot uint64) *cltypes.BeaconBlockHeader {
	t.Helper()
	header := &cltypes.BeaconBlockHeader{
		Slot:       slot,
		ParentRoot: common.Hash{0x01},
		Root:       common.Hash{0x02},
		BodyRoot:   common.Hash{0x03},
	}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockHeaderAndIndicies(tx, &cltypes.SignedBeaconBlockHeader{Header: header}, false)
	}))
	return header
}

func TestGetStateArchiveRejectsNoncanonicalRoot(t *testing.T) {
	db, blocks, _, _, post, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	slot := post.Slot()
	fcu.FinalizedSlotVal = slot + 1
	canonicalRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Root: canonicalRoot}
	fcu.JustifiedCheckpointVal = solid.Checkpoint{Root: canonicalRoot}
	stateRoot, err := post.HashSSZ()
	require.NoError(t, err)
	side := writeNoncanonicalHeader(t, db, slot)

	requests := []struct{ method, endpoint, body string }{
		{http.MethodGet, "validators", ""},
		{http.MethodPost, "validators", "{}"},
		{http.MethodGet, "validators/0", ""},
		{http.MethodGet, "validator_balances", ""},
		{http.MethodPost, "validator_balances", "[]"},
		{http.MethodGet, "validator_identities", ""},
		{http.MethodPost, "validator_identities", "[]"},
		{http.MethodGet, "finality_checkpoints", ""},
	}
	requireNoState := func(t *testing.T, method, endpoint, body string) {
		t.Helper()
		status, body := dutiesSpecStatusRequest(t, h, method, "/eth/v1/beacon/states/"+side.Root.Hex()+"/"+endpoint, body)
		require.Equal(t, http.StatusNotFound, status, body)
		require.Contains(t, body, "state not found")
	}
	for _, tc := range requests {
		t.Run(tc.method+" "+tc.endpoint, func(t *testing.T) {
			for _, stateID := range []string{common.Hash(stateRoot).Hex(), strconv.FormatUint(slot, 10), "finalized", "justified"} {
				status, body := dutiesSpecStatusRequest(t, h, tc.method, "/eth/v1/beacon/states/"+stateID+"/"+tc.endpoint, tc.body)
				require.Equal(t, http.StatusOK, status, "state %s: %s", stateID, body)
				require.Contains(t, body, `"finalized":true`)
			}
			requireNoState(t, tc.method, tc.endpoint, tc.body)
		})
	}

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.TruncateCanonicalChain(tx, slot)
	}))
	for _, tc := range requests {
		t.Run(tc.method+" "+tc.endpoint+" without a canonical block", func(t *testing.T) {
			requireNoState(t, tc.method, tc.endpoint, tc.body)
		})
	}
}

func TestGetStateValidatorsNoncanonicalForkchoice(t *testing.T) {
	db, _, _, _, post, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	slot := post.Slot()
	side := writeNoncanonicalHeader(t, db, slot)
	sideRoot, err := side.HashSSZ()
	require.NoError(t, err)
	fcu.StateAtBlockRootVal[sideRoot] = post

	for _, tc := range []struct {
		lowestAvailableSlot uint64
		status              int
	}{
		{slot, http.StatusOK},
		{slot + 1, http.StatusNotFound},
	} {
		fcu.LowestAvailableSlotVal = &tc.lowestAvailableSlot
		for _, endpoint := range []string{"validators", "validators/0", "validator_balances", "validator_identities"} {
			status, body := getProposerDutiesStatus(t, h, "/eth/v1/beacon/states/"+side.Root.Hex()+"/"+endpoint)
			require.Equal(t, tc.status, status, "%s, lowest available slot %d: %s", endpoint, tc.lowestAvailableSlot, body)
		}
	}
}

func TestGetStateFinalityCheckpointsNoncanonicalForkchoice(t *testing.T) {
	db, _, _, _, post, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	fcu.FinalizedSlotVal = post.Slot()
	lowestAvailableSlot := post.Slot() + 1
	fcu.LowestAvailableSlotVal = &lowestAvailableSlot
	side := writeNoncanonicalHeader(t, db, post.Slot())
	sideRoot, err := side.HashSSZ()
	require.NoError(t, err)
	fcu.GetFinalityCheckpointsVal[sideRoot] = [3]solid.Checkpoint{{Epoch: 1, Root: common.Hash{1}}, {Epoch: 3, Root: common.Hash{3}}, {Epoch: 2, Root: common.Hash{2}}}

	status, body := getProposerDutiesStatus(t, h, "/eth/v1/beacon/states/"+side.Root.Hex()+"/finality_checkpoints")
	require.Equal(t, http.StatusOK, status, body)
	require.Contains(t, body, `"current_justified":{"epoch":"3","root":"`+common.Hash{3}.Hex()+`"}`)
	require.Contains(t, body, `"execution_optimistic":false,"finalized":false`)
}

func TestGetCommitteesMissingActiveIndicesReturns404(t *testing.T) {
	db, blocks, _, _, _, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	slot := blocks[len(blocks)-1].Block.Slot
	lowest := slot + 1
	fcu.LowestAvailableSlotVal = &lowest
	slotsPerEpoch := h.beaconChainCfg.SlotsPerEpoch
	epoch := slot/slotsPerEpoch + 1
	requireCommitteeStatus(t, h, strconv.FormatUint(slot, 10), slot/slotsPerEpoch+3, http.StatusBadRequest)

	rec := requireCommitteeStatus(t, h, strconv.FormatUint(slot, 10), epoch, http.StatusNotFound)
	require.Contains(t, rec.Body.String(), "active validator indices not found")

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		indices, err := tx.GetOne(kv.ActiveValidatorIndicies, base_encoding.Encode64ToBytes4((epoch-1)*slotsPerEpoch))
		if err != nil {
			return err
		}
		require.NotEmpty(t, indices)
		return tx.Put(kv.ActiveValidatorIndicies, base_encoding.Encode64ToBytes4(epoch*slotsPerEpoch), bytes.Clone(indices))
	}))
	rec = requireCommitteeStatus(t, h, strconv.FormatUint(slot, 10), epoch, http.StatusOK)
	var body struct {
		Data []committeeResponse `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.NotEmpty(t, body.Data)
	require.NotEmpty(t, body.Data[0].Validators)
}

func TestGetCommitteesMalformedRandaoMixReturns500(t *testing.T) {
	db, _, _, _, post, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	fcu.FinalizedSlotVal = post.Slot() + 1
	epoch := post.Slot()/h.beaconChainCfg.SlotsPerEpoch - 1
	path := fmt.Sprintf("/eth/v1/beacon/states/%d/committees?epoch=%d", post.Slot(), epoch)
	mixEpoch := epoch - h.beaconChainCfg.MinSeedLookahead - 1
	key := base_encoding.Encode64ToBytes4(mixEpoch * h.beaconChainCfg.SlotsPerEpoch)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.RandaoMixes, key, make([]byte, 31))
	}))
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	require.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
}

func TestGetPendingQueuesConsensusVersionHeader(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	handler.beaconChainCfg.FuluForkEpoch = 1
	handler.beaconChainCfg.InitializeForkSchedule()

	var err error
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	require.NotZero(t, fcu.HeadSlotVal)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return state_accessors.SetStateProcessingProgress(tx, fcu.HeadSlotVal-1)
	}))
	pendingConsolidations := solid.NewPendingConsolidationList(&clparams.MainnetBeaconConfig)
	pendingConsolidations.Append(&solid.PendingConsolidation{SourceIndex: 123, TargetIndex: 456})
	fcu.PendingConsolidationsVal = map[common.Hash]*solid.ListSSZ[*solid.PendingConsolidation]{
		fcu.HeadVal: pendingConsolidations,
	}
	pendingDeposits := solid.NewPendingDepositList(&clparams.MainnetBeaconConfig)
	pendingDeposits.Append(&solid.PendingDeposit{Amount: 789, Slot: 1011})
	fcu.PendingDepositsVal = map[common.Hash]*solid.ListSSZ[*solid.PendingDeposit]{
		fcu.HeadVal: pendingDeposits,
	}
	pendingWithdrawals := solid.NewPendingWithdrawalList(&clparams.MainnetBeaconConfig)
	pendingWithdrawals.Append(&solid.PendingPartialWithdrawal{ValidatorIndex: 1213, Amount: 1415, WithdrawableEpoch: 1617})
	fcu.PendingPartialWithdrawalsVal = map[common.Hash]*solid.ListSSZ[*solid.PendingPartialWithdrawal]{
		fcu.HeadVal: pendingWithdrawals,
	}

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	want := map[string]string{
		"pending_consolidations":      `"source_index":"123"`,
		"pending_deposits":            `"amount":"789"`,
		"pending_partial_withdrawals": `"validator_index":"1213"`,
	}
	for _, lowest := range []uint64{0, fcu.HeadSlotVal} {
		fcu.LowestAvailableSlotVal = &lowest
		for endpoint, marker := range want {
			status, body, version := getPendingQueue(t, server, "head", endpoint)
			require.Equal(t, http.StatusOK, status, "%s at lowest slot %d", endpoint, lowest)
			require.Contains(t, body, marker, "%s at lowest slot %d", endpoint, lowest)
			require.Equal(t, clparams.FuluVersion.String(), version, "%s at lowest slot %d", endpoint, lowest)
		}
	}
}

func getPendingQueue(t *testing.T, server *httptest.Server, stateID, endpoint string) (int, string, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/states/"+stateID+"/"+endpoint, nil)
	require.NoError(t, err)
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(body), resp.Header.Get("Eth-Consensus-Version")
}

func TestGetPendingQueuesRejectPreElectraState(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)

	var err error
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	for _, endpoint := range []string{"pending_consolidations", "pending_deposits", "pending_partial_withdrawals"} {
		status, body, _ := getPendingQueue(t, server, "head", endpoint)
		require.Equal(t, http.StatusBadRequest, status, "%s: %s", endpoint, body)
	}
}

func TestGetPendingQueuesRejectNonCanonicalCacheMiss(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	slot := blocks[len(blocks)-1].Block.Slot
	sideBlockRoot := common.Hash{1}
	sideStateRoot := common.Hash{2}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := beacon_indicies.WriteHeaderSlot(tx, sideBlockRoot, slot); err != nil {
			return err
		}
		return beacon_indicies.WriteStateRoot(tx, sideBlockRoot, sideStateRoot)
	}))
	lowest := uint64(0)
	fcu.LowestAvailableSlotVal = &lowest

	server := httptest.NewServer(handler.mux)
	defer server.Close()
	stateID := "0x" + common.Bytes2Hex(sideStateRoot[:])
	for _, endpoint := range []string{"pending_consolidations", "pending_deposits", "pending_partial_withdrawals"} {
		status, body, _ := getPendingQueue(t, server, stateID, endpoint)
		require.Equal(t, http.StatusNotFound, status, "%s: %s", endpoint, body)
	}
}

func TestGetPendingQueuesRejectUnreconstructedCacheMiss(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)

	var err error
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	require.NotZero(t, fcu.HeadSlotVal)
	lowest := uint64(0)
	fcu.LowestAvailableSlotVal = &lowest
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return state_accessors.SetStateProcessingProgress(tx, fcu.HeadSlotVal-1)
	}))

	server := httptest.NewServer(handler.mux)
	defer server.Close()
	for _, endpoint := range []string{"pending_consolidations", "pending_deposits", "pending_partial_withdrawals"} {
		status, body, _ := getPendingQueue(t, server, "head", endpoint)
		require.Equal(t, http.StatusNotFound, status, "%s: %s", endpoint, body)
	}
}

func TestGetPendingQueuesFallBackToHistoricalOnCacheMiss(t *testing.T) {
	db, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)

	var err error
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return state_accessors.SetStateProcessingProgress(tx, fcu.HeadSlotVal)
	}))

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	want := map[string]json.Marshaler{
		"pending_consolidations":      postState.GetPendingConsolidations(),
		"pending_deposits":            postState.GetPendingDeposits(),
		"pending_partial_withdrawals": postState.GetPendingPartialWithdrawals(),
	}
	for endpoint, queue := range want {
		status, body, _ := getPendingQueue(t, server, "head", endpoint)
		require.Equal(t, http.StatusOK, status, "%s: %s", endpoint, body)
		var response struct {
			Data json.RawMessage `json:"data"`
		}
		require.NoError(t, json.Unmarshal([]byte(body), &response), endpoint)
		expected, err := queue.MarshalJSON()
		require.NoError(t, err, endpoint)
		require.JSONEq(t, string(expected), string(response.Data), endpoint)
	}
}

func doProposerLookahead(t *testing.T, server *httptest.Server, stateID, accept string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/eth/v1/beacon/states/"+stateID+"/proposer_lookahead", nil)
	require.NoError(t, err)
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, resp.Header, body
}

func requireProposerLookaheadJSONAndSSZ(t *testing.T, server *httptest.Server, stateID string, wantOptimistic, wantFinalized bool, want solid.Uint64VectorSSZ) {
	t.Helper()
	wantStrings := make([]string, want.Length())
	wantSSZ := make([]byte, 0, want.Length()*8)
	want.Range(func(i int, v uint64, _ int) bool {
		wantStrings[i] = strconv.FormatUint(v, 10)
		wantSSZ = binary.LittleEndian.AppendUint64(wantSSZ, v)
		return true
	})
	wantVersion := clparams.FuluVersion.String()
	wantJSON, err := json.Marshal(map[string]any{
		"version":              wantVersion,
		"execution_optimistic": wantOptimistic,
		"finalized":            wantFinalized,
		"data":                 wantStrings,
	})
	require.NoError(t, err)
	for _, accept := range []string{"", "application/json"} {
		code, headers, body := doProposerLookahead(t, server, stateID, accept)
		require.Equal(t, http.StatusOK, code, string(body))
		require.Equal(t, "application/json", headers.Get("Content-Type"))
		require.Equal(t, wantVersion, headers.Get("Eth-Consensus-Version"))
		require.JSONEq(t, string(wantJSON), string(body))
	}

	code, headers, body := doProposerLookahead(t, server, stateID, "application/octet-stream")
	require.Equal(t, http.StatusOK, code, string(body))
	require.Equal(t, "application/octet-stream", headers.Get("Content-Type"))
	require.Equal(t, wantVersion, headers.Get("Eth-Consensus-Version"))
	require.Equal(t, wantSSZ, body)
}

func TestGetStateProposerLookaheadForkChoice(t *testing.T) {
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	slot := postState.Slot()
	epoch := slot / cfg.SlotsPerEpoch
	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadVal = headRoot

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	lookahead := solid.NewUint64VectorSSZ(int((1 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch))
	for i := range lookahead.Length() {
		lookahead.Set(i, uint64(i)*17+1)
	}
	lookahead.Set(0, math.MaxUint64)
	fcu.ProposerLookaheadVal = map[common.Hash]solid.Uint64VectorSSZ{headRoot: lookahead}

	code, _, body := doProposerLookahead(t, server, "head", "")
	require.Equal(t, http.StatusBadRequest, code, string(body))
	require.Contains(t, string(body), "not available before Fulu")

	cfg.FuluForkEpoch = epoch

	for _, tc := range []struct {
		name          string
		optimistic    bool
		finalizedSlot uint64
		wantFinalized bool
	}{
		{name: "optimistic unfinalized", optimistic: true, finalizedSlot: slot - 1, wantFinalized: false},
		{name: "verified finalized", optimistic: false, finalizedSlot: slot, wantFinalized: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcu.IsRootOptimisticVal = tc.optimistic
			fcu.FinalizedSlotVal = tc.finalizedSlot
			requireProposerLookaheadJSONAndSSZ(t, server, "head", tc.optimistic, tc.wantFinalized, lookahead)
		})
	}
}

// A state that left the fork-choice cache is served from the epoch data stored under the
// epoch's start slot. States before Fulu have no proposer lookahead.
func TestGetStateProposerLookaheadHistorical(t *testing.T) {
	db, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	epoch := postState.Slot() / cfg.SlotsPerEpoch
	require.NotZero(t, epoch%cfg.SlotsPerEpoch, "the epoch must not also be an epoch-start slot")
	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)
	stateID := "0x" + common.Bytes2Hex(postRoot[:])

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	lookahead := solid.NewUint64VectorSSZ(int((1 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch))
	for i := range lookahead.Length() {
		lookahead.Set(i, uint64(i))
	}
	// Every raw state carries a zero-filled lookahead, so a cached pre-Fulu state is still refused.
	blockRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.ProposerLookaheadVal = map[common.Hash]solid.Uint64VectorSSZ{blockRoot: lookahead}
	code, _, _ := doProposerLookahead(t, server, stateID, "")
	require.Equal(t, http.StatusBadRequest, code)
	fcu.ProposerLookaheadVal = nil

	// A later Fulu epoch: the antiquary writes the fork epoch's own row with the previous schema.
	cfg.FuluForkEpoch = epoch - 1
	key := base_encoding.Encode64ToBytes4(cfg.RoundSlotToEpoch(postState.Slot()))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return tx.Delete(kv.EpochData, key) }))
	code, _, _ = doProposerLookahead(t, server, stateID, "")
	require.Equal(t, http.StatusNotFound, code)

	epochData := &state_accessors.EpochData{JustificationBits: &cltypes.JustificationBits{}, ProposerLookahead: lookahead, BeaconConfig: cfg, Version: clparams.FuluVersion}
	var buf bytes.Buffer
	require.NoError(t, epochData.Serialize(&buf))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.EpochData, key, buf.Bytes())
	}))

	fcu.FinalizedSlotVal = postState.Slot()
	requireProposerLookaheadJSONAndSSZ(t, server, stateID, false, true, lookahead)

	// The row belongs to the canonical chain; a side-branch state must not be served from it.
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return beacon_indicies.MarkRootCanonical(tx, postState.Slot(), common.Hash{1}) }))
	fcu.ProposerLookaheadVal = map[common.Hash]solid.Uint64VectorSSZ{{1}: lookahead}
	code, _, _ = doProposerLookahead(t, server, stateID, "")
	require.Equal(t, http.StatusNotFound, code)

	sideLookahead := solid.NewUint64VectorSSZ(lookahead.Length())
	sideLookahead.Set(0, 7)
	fcu.ProposerLookaheadVal[blockRoot] = sideLookahead
	requireProposerLookaheadJSONAndSSZ(t, server, stateID, false, false, sideLookahead)
}

// The row of the first Fulu epoch has no lookahead, so the handler takes it from the reconstructed state.
func TestGetStateProposerLookaheadFirstFuluEpoch(t *testing.T) {
	db, _, _, _, postState, handler, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	slot := postState.Slot()
	epoch := slot / cfg.SlotsPerEpoch
	require.NotZero(t, slot%cfg.SlotsPerEpoch, "the state must not be the first slot of its epoch")
	cfg.FuluForkEpoch = epoch
	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)
	stateID := "0x" + common.Bytes2Hex(postRoot[:])

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	// The fixture was archived as Electra, but the state of a Fulu epoch has the Fulu version.
	code, _, _ := doProposerLookahead(t, server, stateID, "")
	require.Equal(t, http.StatusInternalServerError, code)

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		slotData, err := state_accessors.ReadSlotData(state_accessors.GetValFnTxAndSnapshot(tx, nil), slot)
		if err != nil {
			return err
		}
		slotData.Version = clparams.FuluVersion
		var buf bytes.Buffer
		if err := slotData.Serialize(&buf); err != nil {
			return err
		}
		return tx.Put(kv.SlotData, base_encoding.Encode64ToBytes4(slot), buf.Bytes())
	}))

	want := solid.NewUint64VectorSSZ(int((1 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch))
	for i := range cfg.MinSeedLookahead + 1 {
		indices, err := postState.GetBeaconProposerIndices(epoch + i)
		require.NoError(t, err)
		require.Len(t, indices, int(cfg.SlotsPerEpoch))
		for j, index := range indices {
			want.Set(int(i*cfg.SlotsPerEpoch)+j, index)
		}
	}

	requireProposerLookaheadJSONAndSSZ(t, server, stateID, false, false, want)

	seedMixKey := base_encoding.Encode64ToBytes4((epoch - 1) * cfg.SlotsPerEpoch)
	var seedMix []byte
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		v, err := tx.GetOne(kv.RandaoMixes, seedMixKey)
		if err != nil {
			return err
		}
		seedMix = bytes.Clone(v)
		return tx.Delete(kv.RandaoMixes, seedMixKey)
	}))
	require.Len(t, seedMix, 32)
	code, _, _ = doProposerLookahead(t, server, stateID, "")
	require.Equal(t, http.StatusNotFound, code)

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := tx.Put(kv.RandaoMixes, seedMixKey, seedMix); err != nil {
			return err
		}
		return tx.Delete(kv.SlotData, base_encoding.Encode64ToBytes4(slot))
	}))
	code, _, _ = doProposerLookahead(t, server, stateID, "")
	require.Equal(t, http.StatusNotFound, code)
}

func TestGetStateProposerLookaheadHistoricalStateNotSyncedReturns503(t *testing.T) {
	db, _, _, _, postState, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	slot := postState.Slot()
	epoch := slot / cfg.SlotsPerEpoch
	require.NotZero(t, slot%cfg.SlotsPerEpoch, "the state must not be the first slot of its epoch")
	cfg.FuluForkEpoch = epoch
	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		getter := state_accessors.GetValFnTxAndSnapshot(tx, nil)
		slotData, err := state_accessors.ReadSlotData(getter, slot)
		if err != nil {
			return err
		}
		slotData.Version = clparams.FuluVersion
		var slotBuf bytes.Buffer
		if err := slotData.Serialize(&slotBuf); err != nil {
			return err
		}
		if err := tx.Put(kv.SlotData, base_encoding.Encode64ToBytes4(slot), slotBuf.Bytes()); err != nil {
			return err
		}
		epochData, err := state_accessors.ReadEpochData(getter, cfg.RoundSlotToEpoch(slot), cfg)
		if err != nil {
			return err
		}
		epochData.HistoricalRootsLength = 1
		var epochBuf bytes.Buffer
		if err := epochData.Serialize(&epochBuf); err != nil {
			return err
		}
		return tx.Put(kv.EpochData, base_encoding.Encode64ToBytes4(cfg.RoundSlotToEpoch(slot)), epochBuf.Bytes())
	}))
	syncedData.UnsetHeadState()

	server := httptest.NewServer(handler.mux)
	defer server.Close()
	code, _, _ := doProposerLookahead(t, server, "0x"+common.Bytes2Hex(postRoot[:]), "")
	require.Equal(t, http.StatusServiceUnavailable, code)
}
