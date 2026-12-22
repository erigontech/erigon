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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/devgenesis"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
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

func syncCommitteeRequest(t *testing.T, h *ApiHandler, path, body string, code int) string {
	t.Helper()
	method := http.MethodGet
	if body != "" {
		method = http.MethodPost
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), method, "/eth/v1/beacon/"+path, strings.NewReader(body)))
	require.Equal(t, code, rec.Code, rec.Body.String())
	return rec.Body.String()
}

func TestSyncCommitteesAcrossPQ(t *testing.T) {
	db, blocks, _, pre, post, h, _, synced, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := h.beaconChainCfg
	slot := post.Slot()
	epoch := slot / cfg.SlotsPerEpoch
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = epoch+1, epoch+1, epoch+1
	cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = epoch+1, epoch+1, epoch+1, epoch+2
	cfg.InitializeForkSchedule()
	pqSlot := cfg.IzarForkEpoch * cfg.SlotsPerEpoch
	period := cfg.SyncCommitteePeriod(slot)
	require.Equal(t, period, cfg.SyncCommitteePeriod(pqSlot))
	root, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.StateAtBlockRootVal[root] = post
	fcu.GetSyncCommitteesVal[period] = [2]*solid.SyncCommittee{post.CurrentSyncCommittee(), post.NextSyncCommittee()}
	fcu.FinalizedSlotVal = slot + 1
	setDutiesClockEpoch(h, epoch)

	path := fmt.Sprintf("states/%d/sync_committees", slot)
	rewards := fmt.Sprintf("rewards/sync_committee/%d", slot)
	key := post.CurrentSyncCommittee().PublicKeyAt(0)
	filter := fmt.Sprintf("[%q]", key.String())
	t.Run("uppercase prefix", func(t *testing.T) {
		syncCommitteeRequest(t, h, rewards, strings.Replace(filter, "0x", "0X", 1), http.StatusBadRequest)
	})
	want := syncCommitteeRequest(t, h, path, "", http.StatusOK)
	wantRewards := syncCommitteeRequest(t, h, rewards, filter, http.StatusOK)
	require.Contains(t, wantRewards, "validator_index")
	index, found := post.ValidatorIndexByPubkey(key)
	require.True(t, found)
	require.Equal(t, wantRewards, syncCommitteeRequest(t, h, rewards, fmt.Sprintf(`["%d"]`, index), http.StatusOK))

	pq := cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion)
	pq.Block.Slot = pqSlot
	pq.Block.ParentRoot = root
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, pq, true)
	}))
	pqRoot, err := pq.Block.HashSSZ()
	require.NoError(t, err)
	head := pqDutiesState(t)
	require.NoError(t, head.SetSlot(pqSlot))
	require.NoError(t, synced.OnHeadStateWithBlockRoot(head, pqRoot))
	setDutiesClockEpoch(h, cfg.IzarForkEpoch)
	syncCommitteeRequest(t, h, fmt.Sprintf("states/%d/sync_committees", pqSlot), "", http.StatusBadRequest)
	syncCommitteeRequest(t, h, fmt.Sprintf("%s?epoch=%d", path, cfg.IzarForkEpoch), "", http.StatusBadRequest)
	t.Run("cached committee", func(t *testing.T) {
		require.Equal(t, want, syncCommitteeRequest(t, h, path, "", http.StatusOK))
	})
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: cfg.IzarForkEpoch, Root: root}
	fcu.StateAtBlockRootVal[root] = head
	t.Run("advanced checkpoint", func(t *testing.T) {
		syncCommitteeRequest(t, h, "states/finalized/sync_committees", "", http.StatusBadRequest)
	})
	delete(fcu.GetSyncCommitteesVal, period)
	delete(fcu.StateAtBlockRootVal, root)
	t.Run("archived committee", func(t *testing.T) {
		require.Equal(t, want, syncCommitteeRequest(t, h, path, "", http.StatusOK))
	})
	t.Run("archived rewards by public key", func(t *testing.T) {
		require.Equal(t, wantRewards, syncCommitteeRequest(t, h, rewards, filter, http.StatusOK))
	})
	empty := fmt.Sprintf("states/%d/sync_committees", slot+1)
	dumpKey := base_encoding.Encode64ToBytes4(slot - slot%clparams.SlotsPerDump)
	var validDump []byte
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		data, err := tx.GetOne(kv.EffectiveBalancesDump, dumpKey)
		require.NoError(t, err)
		require.NotEmpty(t, data)
		validDump = bytes.Clone(data)
		return tx.Put(kv.EffectiveBalancesDump, dumpKey, []byte("corrupt"))
	}))
	syncCommitteeRequest(t, h, path, "", http.StatusInternalServerError)
	syncCommitteeRequest(t, h, rewards, filter, http.StatusInternalServerError)
	syncCommitteeRequest(t, h, empty, "", http.StatusInternalServerError)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.EffectiveBalancesDump, dumpKey)
	}))
	t.Run("committee without effective balances", func(t *testing.T) {
		syncCommitteeRequest(t, h, path, "", http.StatusNotFound)
	})
	t.Run("empty slot without effective balances", func(t *testing.T) {
		syncCommitteeRequest(t, h, empty, "", http.StatusNotFound)
	})
	t.Run("rewards without effective balances", func(t *testing.T) {
		syncCommitteeRequest(t, h, rewards, filter, http.StatusNotFound)
	})
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.EffectiveBalancesDump, dumpKey, validDump)
	}))
	syncCommitteeRequest(t, h, empty, "", http.StatusOK)
	snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{}, cfg, datadir.New(t.TempDir()), log.Root())
	t.Cleanup(snapshots.Close)
	h.blockReader = freezeblocks.NewBeaconSnapshotReader(snapshots, nil, cfg)
	validators := state_accessors.NewStaticValidatorTable()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		return state_accessors.ReadValidatorsTable(tx, validators)
	}))
	h.stateReader = historical_states_reader.NewHistoricalStatesReader(cfg, h.blockReader, validators, pre, nil, synced)
	t.Run("archived committee without execution bodies", func(t *testing.T) {
		require.Equal(t, want, syncCommitteeRequest(t, h, path, "", http.StatusOK))
	})
	t.Run("archived rewards without execution bodies", func(t *testing.T) {
		require.Equal(t, wantRewards, syncCommitteeRequest(t, h, rewards, filter, http.StatusOK))
	})
	t.Run("archived index filter without execution bodies", func(t *testing.T) {
		require.Equal(t, wantRewards, syncCommitteeRequest(t, h, rewards, fmt.Sprintf(`["%d"]`, index), http.StatusOK))
	})
	t.Run("missing validator history", func(t *testing.T) {
		reader := h.stateReader
		t.Cleanup(func() { h.stateReader = reader })
		h.stateReader = historical_states_reader.NewHistoricalStatesReader(cfg, h.blockReader, state_accessors.NewStaticValidatorTable(), pre, nil, synced)
		syncCommitteeRequest(t, h, path, "", http.StatusNotFound)
		syncCommitteeRequest(t, h, rewards, filter, http.StatusNotFound)
	})
	synced.UnsetHeadState()
	syncCommitteeRequest(t, h, rewards, "[]", http.StatusNotFound)
	t.Run("archived slot without sync committees", func(t *testing.T) {
		require.NoError(t, synced.OnHeadStateWithBlockRoot(head, pqRoot))
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			data, err := state_accessors.ReadSlotData(tx.GetOne, slot)
			require.NoError(t, err)
			require.NotNil(t, data)
			data.Version = clparams.IzarVersion
			var row bytes.Buffer
			require.NoError(t, data.Serialize(&row))
			return tx.Put(kv.SlotData, base_encoding.Encode64ToBytes4(slot), row.Bytes())
		}))
		syncCommitteeRequest(t, h, path, "", http.StatusNotFound)
	})
}

func TestGenesisSyncCommitteeAcrossPQ(t *testing.T) {
	db, _, _, _, _, h, _, synced, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := h.beaconChainCfg
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch = 0, 0
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 1, 1, 1
	cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = 1, 1, 1, 2
	cfg.InitializeForkSchedule()
	genesis, _, err := devgenesis.BuildGenesisState("sync-committee", 8, cfg, 1, common.Hash{1})
	require.NoError(t, err)
	block := cltypes.NewSignedBeaconBlock(cfg, genesis.Version())
	block.Block.StateRoot, err = genesis.HashSSZ()
	require.NoError(t, err)
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	key := base_encoding.Encode64ToBytes4(0)
	putSlot := func(tx kv.RwTx, count uint64) error {
		data := state_accessors.SlotDataFromBeaconState(genesis)
		data.ValidatorLength = count
		var row bytes.Buffer
		if err := data.Serialize(&row); err != nil {
			return err
		}
		return tx.Put(kv.SlotData, key, row.Bytes())
	}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true); err != nil {
			return err
		}
		require.NoError(t, putSlot(tx, uint64(genesis.ValidatorLength())))
		require.NoError(t, tx.Put(kv.CurrentSyncCommittee, key, genesis.CurrentSyncCommittee().Bytes()))
		table, err := state_accessors.LoadStaticValidatorTable(tx, false, false)
		require.NoError(t, err)
		h.stateReader = historical_states_reader.NewHistoricalStatesReader(cfg, nil, table, genesis, nil, synced)
		return nil
	}))
	const path = "states/0/sync_committees"
	fcu.StateAtBlockRootVal[root] = genesis
	want := syncCommitteeRequest(t, h, path, "", http.StatusOK)
	delete(fcu.StateAtBlockRootVal, root)
	head := pqDutiesState(t)
	require.NoError(t, head.SetSlot(cfg.IzarForkEpoch*cfg.SlotsPerEpoch))
	require.NoError(t, synced.OnHeadStateWithBlockRoot(head, common.Hash{2}))
	setDutiesClockEpoch(h, cfg.IzarForkEpoch)
	require.Equal(t, want, syncCommitteeRequest(t, h, path, "", http.StatusOK))
	t.Run("advanced genesis anchor", func(t *testing.T) {
		fcu.StateAtBlockRootVal[root] = head
		t.Cleanup(func() { delete(fcu.StateAtBlockRootVal, root) })
		fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: cfg.IzarForkEpoch, Root: root}
		syncCommitteeRequest(t, h, "states/finalized/sync_committees", "", http.StatusBadRequest)
		require.Equal(t, want, syncCommitteeRequest(t, h, path, "", http.StatusOK))
		require.Equal(t, want, syncCommitteeRequest(t, h, "states/genesis/sync_committees", "", http.StatusOK))
	})

	fcu.FinalizedSlotVal = 1
	for _, count := range []uint64{9, 7} {
		t.Run(fmt.Sprintf("%d archived balances", count), func(t *testing.T) {
			encoder, err := zstd.NewWriter(nil)
			require.NoError(t, err)
			dump := encoder.EncodeAll(make([]byte, count*8), nil)
			encoder.Close()
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				require.NoError(t, putSlot(tx, count))
				return tx.Put(kv.BalancesDump, key, dump)
			}))
			status, body := dutiesSpecStatusRequest(t, h, http.MethodGet, "/eth/v1/beacon/states/0/validators", "")
			require.Equal(t, http.StatusInternalServerError, status, body)
			require.Contains(t, body, state_accessors.ErrHistoryRebuildRequired.Error())
		})
	}
}

type syncCommitteeStateReads struct {
	*forkchoice.ForkChoiceStore
	reads int
}

func (s *syncCommitteeStateReads) GetStateAtBlockRoot(root common.Hash) (*state.CachingBeaconState, error) {
	s.reads++
	return s.ForkChoiceStore.GetStateAtBlockRoot(root)
}

func (s *syncCommitteeStateReads) GetOwnedStateAtBlockRoot(root common.Hash, reuse *state.CachingBeaconState) (*state.CachingBeaconState, error) {
	s.reads++
	return s.ForkChoiceStore.GetOwnedStateAtBlockRoot(root, reuse)
}

type prunedCommitteeStore struct {
	*syncCommitteeStateReads
	balanceRoot common.Hash
	noBalance   bool
}

func (*prunedCommitteeStore) PrePQSyncCommittee(common.Hash, uint64, bool) ([]state.SyncCommitteeMember, uint64) {
	return nil, 0
}

func (s *prunedCommitteeStore) TotalActiveBalance(root common.Hash) (uint64, bool) {
	s.balanceRoot = root
	if s.noBalance {
		return 0, false
	}
	return s.ForkChoiceStore.TotalActiveBalance(root)
}

func TestPrunedSyncCommitteesAcrossPQ(t *testing.T) {
	testRetainedSyncCommittees(t, true)
}

func TestRetainedSyncCommitteesWithoutPQ(t *testing.T) {
	testRetainedSyncCommittees(t, false)
}

func TestNamedSyncCommitteeSyncedHeadChanges(t *testing.T) {
	_, blocks, _, pre, post, h, ops, synced, _, validators := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := h.beaconChainCfg
	epoch := post.Slot() / cfg.SlotsPerEpoch
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = epoch+1, epoch+1, epoch+1
	cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = epoch+1, epoch+1, epoch+1, epoch+2
	cfg.InitializeForkSchedule()
	anchor := state.New(cfg)
	require.NoError(t, pre.CopyInto(anchor))
	head := &dutyViewHooks{SyncedData: synced}
	graph, err := fork_graph.NewForkGraphDisk(anchor, head, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{Beacon: true})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(h.ethClock, anchor, nil, ops, graph, beaconevents.NewEventEmitter(), synced.(*synced_data.SyncedDataManager), nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), validators, false, nil)
	require.NoError(t, err)
	store.OnTick((pre.GenesisTime() + post.Slot()*cfg.SecondsPerSlot) * 1000)
	for _, block := range blocks[:2] {
		require.NoError(t, store.OnBlock(t.Context(), block, false, true, false))
	}
	first, err := blocks[0].Block.HashSSZ()
	require.NoError(t, err)
	second, err := blocks[1].Block.HashSSZ()
	require.NoError(t, err)
	st, err := store.GetStateAtBlockRoot(first)
	require.NoError(t, err)
	require.NotNil(t, st)
	other, err := store.GetStateAtBlockRoot(second)
	require.NoError(t, err)
	require.NotNil(t, other)
	require.True(t, other.Version().HasSyncCommittee())
	require.NoError(t, synced.OnHeadStateWithBlockRoot(st, first))
	slot, ok := store.SyncCommitteeStateSlot(first)
	require.True(t, ok)
	require.Equal(t, st.Slot(), slot)
	head.beforeView = func() {
		require.NoError(t, synced.OnHeadStateWithBlockRoot(other, second))
	}
	_, ok = store.SyncCommitteeStateSlot(first)
	require.Nil(t, head.beforeView)
	require.False(t, ok)
	require.NoError(t, synced.OnHeadStateWithBlockRoot(st, first))
	h.enableMemoizedHeadState = true
	tracked := &syncCommitteeStateReads{ForkChoiceStore: store}
	h.forkchoiceStore = tracked
	path := "states/head/sync_committees"
	want := syncCommitteeRequest(t, h, path, "", http.StatusOK)
	initialReads := tracked.reads
	pq := pqDutiesState(t)
	require.NoError(t, pq.SetSlot(cfg.IzarForkEpoch*cfg.SlotsPerEpoch))
	head.beforeView = func() {
		pq.SetLatestBlockHeader(blocks[1].SignedBeaconBlockHeader().Header)
		require.NoError(t, synced.OnHeadStateWithBlockRoot(pq, second))
	}
	require.Equal(t, want, syncCommitteeRequest(t, h, path, "", http.StatusOK))
	require.Nil(t, head.beforeView)
	require.NoError(t, synced.OnHeadStateWithBlockRoot(st, first))
	head.beforeView = func() {
		pq.SetLatestBlockHeader(blocks[0].SignedBeaconBlockHeader().Header)
		require.NoError(t, synced.OnHeadStateWithBlockRoot(pq, first))
	}
	syncCommitteeRequest(t, h, path, "", http.StatusBadRequest)
	require.Nil(t, head.beforeView)
	require.Zero(t, initialReads)
}

func TestNamedSyncCommitteesAtAdvancedAnchor(t *testing.T) {
	_, blocks, _, _, post, h, ops, synced, _, validators := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := h.beaconChainCfg
	epoch := (cfg.SyncCommitteePeriod(post.Slot()) + 1) * cfg.EpochsPerSyncCommitteePeriod
	anchor := state.New(cfg)
	require.NoError(t, post.CopyInto(anchor))
	anchor.SetLatestBlockHeader(blocks[len(blocks)-1].SignedBeaconBlockHeader().Header)
	require.NoError(t, anchor.SetSlot(epoch*cfg.SlotsPerEpoch))
	next := anchor.CurrentSyncCommittee().Copy()
	keys := next.GetCommittee()
	require.NotEqual(t, keys[0], keys[1])
	keys[0], keys[1] = keys[1], keys[0]
	next.SetCommittee(keys)
	require.NoError(t, anchor.SetNextSyncCommittee(next))
	graph, err := fork_graph.NewForkGraphDisk(anchor, synced, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{Beacon: true})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(h.ethClock, anchor, nil, ops, graph, beaconevents.NewEventEmitter(), synced.(*synced_data.SyncedDataManager), nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), validators, false, nil)
	require.NoError(t, err)
	require.NoError(t, synced.OnHeadStateWithBlockRoot(anchor, store.AnchorRoot()))
	h.enableMemoizedHeadState = true
	tracked := &syncCommitteeStateReads{ForkChoiceStore: store}
	h.forkchoiceStore = tracked
	for _, id := range []string{"head", "justified", "finalized"} {
		t.Run(id, func(t *testing.T) {
			tracked.reads = 0
			path := "states/" + id + "/sync_committees"
			current := syncCommitteeRequest(t, h, path, "", http.StatusOK)
			following := syncCommitteeRequest(t, h, fmt.Sprintf("%s?epoch=%d", path, epoch+cfg.EpochsPerSyncCommitteePeriod), "", http.StatusOK)
			require.NotEqual(t, current, following)
			syncCommitteeRequest(t, h, fmt.Sprintf("%s?epoch=%d", path, epoch-1), "", http.StatusBadRequest)
			require.Zero(t, tracked.reads)
		})
	}
}

type periodCommitteeStore struct {
	forkchoice.ForkChoiceStorage
	sources map[uint64]periodCommitteeSource
}

type periodCommitteeSource struct {
	slot          uint64
	root          common.Hash
	current, next *solid.SyncCommittee
}

func (s periodCommitteeStore) SyncCommitteesWithSource(period uint64) (*solid.SyncCommittee, *solid.SyncCommittee, common.Hash, uint64) {
	source := s.sources[period]
	return source.current, source.next, source.root, source.slot
}

func TestEmptySlotSyncCommitteesFromNewPeriod(t *testing.T) {
	db, _, _, _, post, h, _, synced, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := h.beaconChainCfg
	period := cfg.SyncCommitteePeriod(post.Slot()) + 1
	empty := period * cfg.EpochsPerSyncCommitteePeriod * cfg.SlotsPerEpoch
	parent := cltypes.NewSignedBeaconBlock(cfg, clparams.BellatrixVersion)
	parent.Block.Slot = empty - 1
	child := cltypes.NewSignedBeaconBlock(cfg, clparams.BellatrixVersion)
	child.Block.Slot = empty + 1
	var err error
	child.Block.ParentRoot, err = parent.Block.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, parent, true))
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, child, true)
	}))
	root, err := child.Block.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, post.SetSlot(child.Block.Slot))
	post.SetLatestBlockHeader(child.SignedBeaconBlockHeader().Header)
	require.NoError(t, synced.OnHeadStateWithBlockRoot(post, root))
	reads := 0
	fcu.GetStateAtBlockRootFn = func(common.Hash) (*state.CachingBeaconState, error) {
		reads++
		return nil, nil
	}
	path := fmt.Sprintf("states/%d/sync_committees", empty)
	check := func(t *testing.T, path string, committee *solid.SyncCommittee) []string {
		t.Helper()
		members, err := post.SyncCommitteeMembers(committee)
		require.NoError(t, err)
		var response struct {
			Data syncCommitteesResponse `json:"data"`
		}
		require.NoError(t, json.Unmarshal([]byte(syncCommitteeRequest(t, h, path, "", http.StatusOK)), &response))
		require.Equal(t, h.listSyncCommittee(members), &response.Data)
		require.Zero(t, reads)
		return response.Data.Validators
	}
	sources := make(map[uint64]periodCommitteeSource)
	h.forkchoiceStore = periodCommitteeStore{fcu, sources}
	currentCommittee := post.CurrentSyncCommittee()
	nextCommittee := currentCommittee.Copy()
	keys := nextCommittee.GetCommittee()
	require.NotEqual(t, keys[0], keys[1])
	keys[0], keys[1] = keys[1], keys[0]
	nextCommittee.SetCommittee(keys)
	sources[period-1] = periodCommitteeSource{parent.Block.Slot, child.Block.ParentRoot, nextCommittee, currentCommittee}
	current := check(t, path, currentCommittee)
	sources[period] = periodCommitteeSource{child.Block.Slot, root, currentCommittee, nextCommittee}
	require.Equal(t, current, check(t, path, currentCommittee))
	delete(sources, period-1)
	next := check(t, fmt.Sprintf("%s?epoch=%d", path, (period+1)*cfg.EpochsPerSyncCommitteePeriod), nextCommittee)
	require.NotEqual(t, current, next)
}

func testRetainedSyncCommittees(t *testing.T, scheduled bool) {
	t.Helper()
	db, blocks, _, pre, post, h, ops, synced, _, validators := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := h.beaconChainCfg
	epoch := post.Slot() / cfg.SlotsPerEpoch
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = epoch+1, epoch+1, epoch+1
	cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = epoch+1, epoch+1, epoch+1, epoch+2
	if !scheduled {
		cfg.IzarForkEpoch = cfg.FarFutureEpoch
	}
	cfg.InitializeForkSchedule()
	anchor := state.New(cfg)
	require.NoError(t, pre.CopyInto(anchor))
	require.Equal(t, cfg.IzarForkEpoch, anchor.BeaconConfig().IzarForkEpoch)
	graph, err := fork_graph.NewForkGraphDisk(anchor, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{Beacon: true})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(h.ethClock, anchor, nil, ops, graph, beaconevents.NewEventEmitter(), synced.(*synced_data.SyncedDataManager), nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), validators, false, nil)
	require.NoError(t, err)
	h.forkchoiceStore = store
	store.OnTick((pre.GenesisTime() + post.Slot()*cfg.SecondsPerSlot) * 1000)
	for _, block := range blocks[:3] {
		require.NoError(t, store.OnBlock(t.Context(), block, false, true, false))
	}
	slot := blocks[0].Block.Slot
	root, err := blocks[0].Block.HashSSZ()
	require.NoError(t, err)
	st, err := store.GetStateAtBlockRoot(root)
	require.NoError(t, err)
	require.NotNil(t, st)
	key := st.CurrentSyncCommittee().PublicKeyAt(0)
	filter := fmt.Sprintf("[%q]", key.String())
	path := fmt.Sprintf("states/%d/sync_committees", slot)
	rewards := fmt.Sprintf("rewards/sync_committee/%d", slot)
	reference := &syncCommitteeStateReads{ForkChoiceStore: store}
	h.forkchoiceStore = struct{ forkchoice.ForkChoiceStorage }{reference}
	want := syncCommitteeRequest(t, h, path, "", http.StatusOK)
	wantRewards := syncCommitteeRequest(t, h, rewards, filter, http.StatusOK)
	require.Equal(t, 2, reference.reads)
	h.forkchoiceStore = store
	require.Contains(t, wantRewards, "validator_index")
	checkCached := func(t *testing.T) {
		t.Helper()
		byRoot := "states/" + blocks[0].Block.StateRoot.Hex() + "/sync_committees"
		require.Equal(t, want, syncCommitteeRequest(t, h, path, "", http.StatusOK))
		require.Equal(t, want, syncCommitteeRequest(t, h, byRoot, "", http.StatusOK))
		require.Equal(t, wantRewards, syncCommitteeRequest(t, h, rewards, filter, http.StatusOK))
	}
	t.Run("retained committee cache", func(t *testing.T) {
		tracked := &syncCommitteeStateReads{ForkChoiceStore: store}
		h.forkchoiceStore = tracked
		t.Cleanup(func() { h.forkchoiceStore = store })
		checkCached(t)
		if scheduled {
			syncCommitteeRequest(t, h, fmt.Sprintf("%s?epoch=%d", path, cfg.IzarForkEpoch), "", http.StatusBadRequest)
		}
		require.Zero(t, tracked.reads)
	})
	last, err := blocks[2].Block.HashSSZ()
	require.NoError(t, err)
	t.Run("named states", func(t *testing.T) {
		tip, err := store.GetStateAtBlockRoot(last)
		require.NoError(t, err)
		require.NoError(t, synced.OnHeadStateWithBlockRoot(tip, last))
		h.enableMemoizedHeadState = true
		t.Cleanup(func() {
			h.enableMemoizedHeadState = false
			h.forkchoiceStore = store
			require.NoError(t, synced.OnHeadState(post))
		})
		require.Equal(t, store.AnchorRoot(), store.JustifiedCheckpoint().Root)
		require.Equal(t, store.AnchorRoot(), store.FinalizedCheckpoint().Root)
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			slot := anchor.LatestBlockHeader().Slot
			if err := beacon_indicies.WriteHeaderSlot(tx, store.AnchorRoot(), slot); err != nil {
				return err
			}
			return beacon_indicies.MarkRootCanonical(tx, slot, store.AnchorRoot())
		}))
		for _, id := range []string{"head", "justified", "finalized"} {
			t.Run(id, func(t *testing.T) {
				path := "states/" + id + "/sync_committees"
				h.forkchoiceStore = struct{ forkchoice.ForkChoiceStorage }{store}
				want := syncCommitteeRequest(t, h, path, "", http.StatusOK)
				tracked := &syncCommitteeStateReads{ForkChoiceStore: store}
				h.forkchoiceStore = tracked
				require.Equal(t, want, syncCommitteeRequest(t, h, path, "", http.StatusOK))
				require.Zero(t, tracked.reads)
				if !scheduled {
					h.forkchoiceStore = &prunedCommitteeStore{syncCommitteeStateReads: tracked}
					require.Equal(t, want, syncCommitteeRequest(t, h, path, "", http.StatusOK))
					require.Zero(t, tracked.reads)
				}
			})
		}
		t.Run("advanced dump", func(t *testing.T) {
			h.forkchoiceStore = store
			warm, err := graph.ReplayState(store.AnchorRoot())
			require.NoError(t, err)
			require.NotNil(t, warm)
			require.Equal(t, anchor.Slot(), warm.Slot())
			advanced, err := anchor.Copy()
			require.NoError(t, err)
			epoch := (cfg.SyncCommitteePeriod(anchor.Slot()) + 1) * cfg.EpochsPerSyncCommitteePeriod
			require.NoError(t, advanced.SetSlot(epoch*cfg.SlotsPerEpoch))
			advancedRoot, err := advanced.BlockRoot()
			require.NoError(t, err)
			require.Equal(t, store.AnchorRoot(), common.Hash(advancedRoot))
			require.NoError(t, store.DumpBeaconStateOnDisk(advanced))
			t.Cleanup(func() { require.NoError(t, graph.DumpBeaconStateOnDisk(store.AnchorRoot(), anchor, true)) })
			path := fmt.Sprintf("states/finalized/sync_committees?epoch=%d", anchor.Slot()/cfg.SlotsPerEpoch)
			syncCommitteeRequest(t, h, path, "", http.StatusBadRequest)
		})
	})
	pruned := &prunedCommitteeStore{syncCommitteeStateReads: &syncCommitteeStateReads{ForkChoiceStore: store}}
	if !scheduled {
		t.Run("period cache without retained root", func(t *testing.T) {
			h.forkchoiceStore = pruned
			t.Cleanup(func() { h.forkchoiceStore = store })
			checkCached(t)
			require.Zero(t, pruned.reads)
			require.Equal(t, common.Hash(root), pruned.balanceRoot)
			pruned.noBalance = true
			require.Equal(t, wantRewards, syncCommitteeRequest(t, h, rewards, filter, http.StatusOK))
			require.Equal(t, 1, pruned.reads)
		})
		t.Run("head moved to another branch", func(t *testing.T) {
			side, err := post.Copy()
			require.NoError(t, err)
			index, ok := post.ValidatorIndexByPubkey(key)
			require.True(t, ok)
			side.SetValidatorAtIndex(int(index), post.ValidatorSet().Get(int(index^1)).Clone())
			side.SetValidatorAtIndex(int(index^1), post.ValidatorSet().Get(int(index)).Clone())
			require.NoError(t, synced.OnHeadStateWithBlockRoot(side, common.Hash{0x42}))
			h.forkchoiceStore = &prunedCommitteeStore{syncCommitteeStateReads: &syncCommitteeStateReads{ForkChoiceStore: store}}
			t.Cleanup(func() {
				h.forkchoiceStore = store
				require.NoError(t, synced.OnHeadState(post))
			})
			t.Run("committee", func(t *testing.T) {
				require.Equal(t, want, syncCommitteeRequest(t, h, path, "", http.StatusOK))
			})
			t.Run("rewards", func(t *testing.T) {
				require.Equal(t, wantRewards, syncCommitteeRequest(t, h, rewards, filter, http.StatusOK))
			})
		})
		t.Run("empty slot", func(t *testing.T) {
			parentSlot := blocks[2].Block.Slot
			child := cltypes.NewSignedBeaconBlock(cfg, clparams.BellatrixVersion)
			child.Block.ParentRoot = last
			child.Block.Slot = parentSlot + 2
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				require.NoError(t, tx.Delete(kv.CanonicalBlockRoots, base_encoding.Encode64ToBytes4(parentSlot+1)))
				return beacon_indicies.WriteBeaconBlockAndIndicies(tx, child, true)
			}))
			pruned.reads = 0
			h.forkchoiceStore = pruned
			t.Cleanup(func() { h.forkchoiceStore = store })
			empty := fmt.Sprintf("states/%d/sync_committees", parentSlot+1)
			require.Equal(t, want, syncCommitteeRequest(t, h, empty, "", http.StatusOK))
			require.Zero(t, pruned.reads)
		})
	}
	tip, err := store.GetStateAtBlockRoot(last)
	require.NoError(t, err)
	require.NoError(t, graph.DumpBeaconStateOnDisk(last, tip, true))
	require.NoError(t, graph.Prune(slot+1))
	st, err = store.GetStateAtBlockRoot(root)
	require.NoError(t, err)
	require.Nil(t, st)
	_, _, ok := store.GetSyncCommittees(cfg.SyncCommitteePeriod(slot))
	require.True(t, ok)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		vt, err := state_accessors.LoadStaticValidatorTable(tx, false, false)
		if err != nil {
			return err
		}
		require.Zero(t, vt.Slot())
		h.stateReader = historical_states_reader.NewHistoricalStatesReader(cfg, h.blockReader, vt, pre, nil, synced)
		for _, table := range []string{kv.CurrentSyncCommittee, kv.NextSyncCommittee, kv.EpochData} {
			if err := tx.ClearTable(table); err != nil {
				return err
			}
		}
		return nil
	}))
	if !scheduled {
		h.forkchoiceStore = pruned
		require.Equal(t, want, syncCommitteeRequest(t, h, path, "", http.StatusOK))
		t.Run("head published before index commit", func(t *testing.T) {
			extended, err := post.Copy()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, synced.OnHeadState(post)) })
			nextSlot := cfg.RoundSlotToSyncCommitteePeriod(post.Slot()) + cfg.EpochsPerSyncCommitteePeriod*cfg.SlotsPerEpoch
			require.NoError(t, extended.SetSlot(nextSlot))
			extended.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: nextSlot, ParentRoot: common.Hash{0x42}})
			require.NoError(t, synced.OnHeadState(extended))
			syncCommitteeRequest(t, h, path, "", http.StatusNotFound)
			tipRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
			require.NoError(t, err)
			extended.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: nextSlot, ParentRoot: tipRoot})
			require.NoError(t, synced.OnHeadState(extended))
			require.Equal(t, want, syncCommitteeRequest(t, h, path, "", http.StatusOK))
		})
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return beacon_indicies.MarkRootCanonical(tx, blocks[2].Block.Slot, common.Hash{1})
		}))
		syncCommitteeRequest(t, h, path, "", http.StatusNotFound)
		return
	}
	head := pqDutiesState(t)
	require.NoError(t, head.SetSlot(cfg.IzarForkEpoch*cfg.SlotsPerEpoch))
	require.NoError(t, synced.OnHeadStateWithBlockRoot(head, common.Hash{1}))
	setDutiesClockEpoch(h, cfg.IzarForkEpoch)
	t.Run("committee", func(t *testing.T) {
		require.Equal(t, want, syncCommitteeRequest(t, h, path, "", http.StatusOK))
	})
	t.Run("rewards", func(t *testing.T) {
		require.Equal(t, wantRewards, syncCommitteeRequest(t, h, rewards, filter, http.StatusOK))
	})
	snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{}, cfg, datadir.New(t.TempDir()), log.Root())
	t.Cleanup(snapshots.Close)
	h.blockReader = freezeblocks.NewBeaconSnapshotReader(snapshots, nil, cfg)
	t.Run("without execution data", func(t *testing.T) {
		require.Equal(t, wantRewards, syncCommitteeRequest(t, h, rewards, filter, http.StatusOK))
	})
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, root))
	}))
	syncCommitteeRequest(t, h, rewards, filter, http.StatusNotFound)
}

func TestSyncCommitteesByBranch(t *testing.T) {
	db, blocks, _, _, post, h, _, synced, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	cfg := h.beaconChainCfg
	slot := post.Slot()
	period := cfg.SyncCommitteePeriod(slot)
	cfg.IzarForkEpoch = (period + 2) * cfg.EpochsPerSyncCommitteePeriod
	cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = cfg.IzarForkEpoch-1, cfg.IzarForkEpoch-1, cfg.IzarForkEpoch-1
	cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch = cfg.IzarForkEpoch-1, cfg.IzarForkEpoch-1, cfg.IzarForkEpoch-1
	cfg.InitializeForkSchedule()
	fcu.GetSyncCommitteesVal[period] = [2]*solid.SyncCommittee{post.CurrentSyncCommittee(), post.NextSyncCommittee()}
	side, err := post.Copy()
	require.NoError(t, err)
	side.SetValidatorAtIndex(1, post.ValidatorSet().Get(2).Clone())
	side.SetValidatorAtIndex(2, post.ValidatorSet().Get(1).Clone())
	memberKey, err := side.ValidatorPublicKey(1)
	require.NoError(t, err)
	otherKey, err := side.ValidatorPublicKey(2)
	require.NoError(t, err)
	member, other := common.Bytes48(memberKey), common.Bytes48(otherKey)
	keys := slices.Repeat([]common.Bytes48{other}, int(cfg.SyncCommitteeSize))
	keys[0] = member
	require.NoError(t, side.SetCurrentSyncCommittee(solid.NewSyncCommitteeFromParameters(keys, other)))
	keys[0] = other
	require.NoError(t, side.SetNextSyncCommittee(solid.NewSyncCommitteeFromParameters(keys, other)))
	t.Run("canonical after period overwrite", func(t *testing.T) {
		canonical := fcu.GetSyncCommitteesVal[period]
		fcu.GetSyncCommitteesVal[period] = [2]*solid.SyncCommittee{side.CurrentSyncCommittee(), side.NextSyncCommittee()}
		t.Cleanup(func() { fcu.GetSyncCommitteesVal[period] = canonical })
		earlier := blocks[0].Block.Slot
		require.Equal(t, period, cfg.SyncCommitteePeriod(earlier))
		path := fmt.Sprintf("states/%d/sync_committees", earlier)
		checkArchived := func(t *testing.T) {
			index, ok := post.ValidatorIndexByPubkey(post.CurrentSyncCommittee().PublicKeyAt(0))
			require.True(t, ok)
			require.Contains(t, syncCommitteeRequest(t, h, path, "", http.StatusOK), fmt.Sprintf(`"validators":["%d"`, index))
		}
		t.Run("archived", checkArchived)
		t.Run("unscheduled", func(t *testing.T) {
			pqEpoch := cfg.IzarForkEpoch
			t.Cleanup(func() {
				cfg.IzarForkEpoch = pqEpoch
				cfg.InitializeForkSchedule()
			})
			cfg.IzarForkEpoch = cfg.FarFutureEpoch
			cfg.InitializeForkSchedule()
			checkArchived(t)
		})
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return tx.Delete(kv.CurrentSyncCommittee, base_encoding.Encode64ToBytes4(cfg.RoundSlotToSyncCommitteePeriod(earlier)))
		}))
		syncCommitteeRequest(t, h, path, "", http.StatusNotFound)
	})
	block := blocks[len(blocks)-1]
	block.Block.Body.SyncAggregate = cltypes.NewSyncAggregate()
	block.Block.StateRoot, err = side.HashSSZ()
	require.NoError(t, err)
	block.Block.Body.SyncAggregate.SyncCommiteeBits[0] = 1
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false)
	}))
	reader := tests.NewMockBlockReader()
	reader.U[slot] = block
	h.blockReader = reader
	path := "states/" + block.Block.StateRoot.Hex() + "/sync_committees"
	rewards := "rewards/sync_committee/" + common.Hash(root).Hex()
	filter := fmt.Sprintf("[%q]", member.String())
	for _, fork := range []string{"bls", "pq"} {
		if fork == "pq" {
			head := pqDutiesState(t)
			require.NoError(t, head.SetSlot(cfg.IzarForkEpoch*cfg.SlotsPerEpoch))
			require.NoError(t, synced.OnHeadStateWithBlockRoot(head, common.Hash{1}))
		}
		fcu.StateAtBlockRootVal[root] = side
		t.Run(fork+"/current", func(t *testing.T) {
			require.Contains(t, syncCommitteeRequest(t, h, path, "", http.StatusOK), `"validators":["1","2"`)
		})
		t.Run(fork+"/next", func(t *testing.T) {
			next := fmt.Sprintf("%s?epoch=%d", path, (period+1)*cfg.EpochsPerSyncCommitteePeriod)
			require.Contains(t, syncCommitteeRequest(t, h, next, "", http.StatusOK), `"validators":["2","2"`)
		})
		t.Run(fork+"/rewards", func(t *testing.T) {
			got := syncCommitteeRequest(t, h, rewards, filter, http.StatusOK)
			require.Contains(t, got, fmt.Sprintf(`"validator_index":"1","reward":"%d"`, h.syncParticipantReward(side.GetTotalActiveBalance())))
		})
		delete(fcu.StateAtBlockRootVal, root)
		t.Run(fork+"/evicted", func(t *testing.T) {
			syncCommitteeRequest(t, h, path, "", http.StatusNotFound)
			syncCommitteeRequest(t, h, rewards, filter, http.StatusNotFound)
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

	side := &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{
		Slot:       post.Slot(),
		ParentRoot: common.Hash{0x01},
		Root:       common.Hash{0x02},
		BodyRoot:   common.Hash{0x03},
	}}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockHeaderAndIndicies(tx, side, false)
	}))
	rec := requireCommitteeStatus(t, h, side.Header.Root.Hex(), epoch, http.StatusNotFound)
	require.Contains(t, rec.Body.String(), "state not found")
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

// A state that left the fork-choice cache is served from the epoch data stored under the
// epoch's start slot. States before Fulu have no proposer lookahead.
func TestGetStateProposerLookaheadHistorical(t *testing.T) {
	db, _, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	epoch := postState.Slot() / cfg.SlotsPerEpoch
	require.NotZero(t, epoch%cfg.SlotsPerEpoch, "the epoch must not also be an epoch-start slot")
	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	server := httptest.NewServer(handler.mux)
	defer server.Close()
	get := func() (int, []string) {
		req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/eth/v1/beacon/states/0x"+common.Bytes2Hex(postRoot[:])+"/proposer_lookahead", nil)
		require.NoError(t, err)
		resp, err := server.Client().Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		var body struct {
			Data []string `json:"data"`
		}
		if resp.StatusCode == http.StatusOK {
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
		}
		return resp.StatusCode, body.Data
	}

	lookahead := solid.NewUint64VectorSSZ(int((1 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch))
	for i := range lookahead.Length() {
		lookahead.Set(i, uint64(i))
	}
	// Every raw state carries a zero-filled lookahead, so a cached pre-Fulu state is still refused.
	fcu.ProposerLookaheadVal = lookahead
	code, _ := get()
	require.Equal(t, http.StatusBadRequest, code)
	fcu.ProposerLookaheadVal = nil

	// A later Fulu epoch: the antiquary writes the fork epoch's own row with the previous schema.
	cfg.FuluForkEpoch = epoch - 1
	key := base_encoding.Encode64ToBytes4(cfg.RoundSlotToEpoch(postState.Slot()))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return tx.Delete(kv.EpochData, key) }))
	code, _ = get()
	require.Equal(t, http.StatusNotFound, code)

	epochData := &state_accessors.EpochData{JustificationBits: &cltypes.JustificationBits{}, ProposerLookahead: lookahead, BeaconConfig: cfg, Version: clparams.FuluVersion}
	var buf bytes.Buffer
	require.NoError(t, epochData.Serialize(&buf))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.EpochData, key, buf.Bytes())
	}))

	code, data := get()
	require.Equal(t, http.StatusOK, code)
	require.Len(t, data, lookahead.Length())
	require.Equal(t, strconv.Itoa(lookahead.Length()-1), data[len(data)-1])

	// The row belongs to the canonical chain; a side-branch state must not be served from it.
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return beacon_indicies.MarkRootCanonical(tx, postState.Slot(), common.Hash{1}) }))
	code, _ = get()
	require.Equal(t, http.StatusNotFound, code)
}
