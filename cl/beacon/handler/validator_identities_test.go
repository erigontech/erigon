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
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

type overwriteAfterViewSyncedData struct {
	synced_data.SyncedData
	t    *testing.T
	next *state.CachingBeaconState
}

func (s overwriteAfterViewSyncedData) ViewHeadStateWithIdentity(fn synced_data.ViewHeadStateWithIdentityFn) error {
	return s.SyncedData.ViewHeadStateWithIdentity(func(headState *state.CachingBeaconState, root common.Hash, slot uint64) error {
		defer func() { assert.NoError(s.t, s.next.CopyInto(headState)) }()
		return fn(headState, root, slot)
	})
}

func TestValidatorIdentitiesAtHeadAreReadInsideTheView(t *testing.T) {
	t.Run("all", func(t *testing.T) {
		testValidatorIdentitiesAtHead(t, http.MethodGet, "")
	})
	t.Run("numeric", func(t *testing.T) {
		testValidatorIdentitiesAtHead(t, http.MethodPost, `["0"]`)
	})
}

func testValidatorIdentitiesAtHead(t *testing.T, method, ids string) {
	_, _, _, _, postState, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	next := state.New(postState.BeaconConfig())
	v := solid.NewValidator()
	v.SetPublicKey([48]byte{0xee})
	require.NoError(t, next.AddValidator(v, 32_000_000_000))
	handler.syncedData = overwriteAfterViewSyncedData{SyncedData: syncedData, t: t, next: next}

	server := httptest.NewServer(handler.mux)
	defer server.Close()
	req, err := http.NewRequestWithContext(t.Context(), method, server.URL+"/eth/v1/beacon/states/head/validator_identities", strings.NewReader(ids))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var body struct {
		Data []struct {
			Pubkey hexutil.Bytes `json:"pubkey"`
		} `json:"data"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	if method == http.MethodGet {
		require.Len(t, body.Data, postState.ValidatorLength())
	} else {
		require.Len(t, body.Data, 1)
	}
	want := postState.ValidatorSet().Get(0).PublicKey()
	require.Equal(t, want[:], []byte(body.Data[0].Pubkey))
}

type overwriteBeforeViewSyncedData struct {
	synced_data.SyncedData
	t    *testing.T
	next *state.CachingBeaconState
}

func (s overwriteBeforeViewSyncedData) ViewHeadStateWithIdentity(fn synced_data.ViewHeadStateWithIdentityFn) error {
	return s.SyncedData.ViewHeadStateWithIdentity(func(headState *state.CachingBeaconState, root common.Hash, slot uint64) error {
		assert.NoError(s.t, s.next.CopyInto(headState))
		return fn(headState, root, slot)
	})
}

func postValidatorIdentities(t *testing.T, server *httptest.Server, stateID, body string) (int, []string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/eth/v1/beacon/states/"+stateID+"/validator_identities", strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, nil
	}
	var out struct {
		Data []struct {
			Index string `json:"index"`
		} `json:"data"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
	got := make([]string, 0, len(out.Data))
	for _, d := range out.Data {
		got = append(got, d.Index)
	}
	return resp.StatusCode, got
}

func TestPostStateValidatorIdentities(t *testing.T) {
	_, blocks, _, _, postState, h, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	var err error
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	// Make the slot state id below resolve through the historical reader.
	fcu.FinalizedSlotVal = fcu.HeadSlotVal + 1

	server := httptest.NewServer(h.mux)
	defer server.Close()

	pk, err := postState.ValidatorPublicKey(3)
	require.NoError(t, err)
	slotID := strconv.FormatUint(blocks[len(blocks)-1].Block.Slot, 10)
	all := make([]string, 0, postState.ValidatorLength())
	for i := 0; i < postState.ValidatorLength(); i++ {
		all = append(all, strconv.Itoa(i))
	}
	missing := `["` + strconv.Itoa(postState.ValidatorLength()) + `"]`
	numeric := `["3","1","03","18446744073709551615"]`
	mixed := `["1","` + common.Bytes48(pk).Hex() + `","99999999"]`
	for _, stateID := range []string{"head", slotID} {
		for _, tc := range []struct {
			body    string
			indices []string
		}{
			{numeric, []string{"1", "3"}},
			{mixed, []string{"1", "3"}},
			{`["` + common.Bytes48(pk).Hex() + `"]`, []string{"3"}},
			{`["1","` + common.Bytes48(pk).Hex() + `"]`, []string{"1", "3"}},
			{`["4","3","` + common.Bytes48(pk).Hex() + `","1","1"]`, []string{"1", "3", "4"}},
			{missing, []string{}},
			{``, all},
			{`[]`, all},
		} {
			t.Run(stateID+"/"+tc.body, func(t *testing.T) {
				code, got := postValidatorIdentities(t, server, stateID, tc.body)
				require.Equal(t, http.StatusOK, code)
				require.Equal(t, tc.indices, got)
			})
		}
		for _, accept := range []string{"application/json", "application/octet-stream"} {
			t.Run(stateID+"/"+accept, func(t *testing.T) {
				response := func(body string) []byte {
					t.Helper()
					req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/states/"+stateID+"/validator_identities", strings.NewReader(body))
					req.Header.Set("Content-Type", "application/json")
					req.Header.Set("Accept", accept)
					rec := httptest.NewRecorder()
					h.mux.ServeHTTP(rec, req)
					require.Equal(t, http.StatusOK, rec.Code)
					require.Equal(t, accept, rec.Header().Get("Content-Type"))
					return rec.Body.Bytes()
				}
				require.Equal(t, response(mixed), response(numeric))
				require.Equal(t, response(""), response("[]"))
				require.Equal(t, response(`["0x`+strings.Repeat("ff", 48)+`"]`), response(missing))
			})
		}
	}
	tooLarge := `[` + strings.Repeat(" ", maxValidatorListRequestSize) + `]`
	for i, body := range []string{`["abc"]`, `[1]`, `{}`, `["0x01"]`, "\f", tooLarge} {
		t.Run("bad/"+strconv.Itoa(i), func(t *testing.T) {
			code, _ := postValidatorIdentities(t, server, "head", body)
			require.Equal(t, http.StatusBadRequest, code)
		})
	}
}

// Public keys must be matched against the state being served, not the head state used to
// resolve ids: here the head is replaced before the view callback runs.
func TestPostStateValidatorIdentitiesMatchPubkeysInServedState(t *testing.T) {
	_, _, _, _, postState, handler, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)

	next := state.New(postState.BeaconConfig())
	v := solid.NewValidator()
	newKey := [48]byte{0xee}
	v.SetPublicKey(newKey)
	require.NoError(t, next.AddValidator(v, 32_000_000_000))
	handler.syncedData = overwriteBeforeViewSyncedData{SyncedData: syncedData, t: t, next: next}

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	oldKey, err := postState.ValidatorPublicKey(0)
	require.NoError(t, err)
	// A key that is only in the old head must not match whatever sits at its old index.
	code, got := postValidatorIdentities(t, server, "head", `["`+common.Bytes48(oldKey).Hex()+`"]`)
	require.Equal(t, http.StatusOK, code)
	require.Empty(t, got)
}

// The validator endpoints spec lists no 503, so a validator table still replaying
// answers 500 there; the duty handlers map the same table state to 503.
func TestHistoricalValidatorEndpointsReplayPending(t *testing.T) {
	db, blocks, _, preState, _, h, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	slot := blocks[len(blocks)-1].Block.Slot
	fcu.FinalizedSlotVal = slot + 1
	table := state_accessors.NewStaticValidatorTable()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error { return state_accessors.ReadValidatorsTable(tx, table) }))
	table.SetSlot(slot - 1)
	h.stateReader = historical_states_reader.NewHistoricalStatesReader(h.beaconChainCfg, nil, table, preState, nil, h.syncedData)
	for _, tc := range []struct{ method, path string }{{http.MethodGet, "validator_identities"}, {http.MethodGet, "validators/0"}, {http.MethodGet, "validators"}, {http.MethodPost, "validators"}} {
		t.Run(tc.method+"/"+tc.path, func(t *testing.T) {
			status, body := dutiesSpecStatusRequest(t, h, tc.method, "/eth/v1/beacon/states/"+strconv.FormatUint(slot, 10)+"/"+tc.path, `{}`)
			require.Equal(t, http.StatusInternalServerError, status, body)
			require.Contains(t, body, state_accessors.ErrValidatorTableBehind.Error())
		})
	}
}

func TestHistoricalValidatorEndpointsWithoutArchiveRetainedProgress(t *testing.T) {
	db, blocks, _, preState, _, h, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	slot := blocks[len(blocks)-1].Block.Slot
	fcu.FinalizedSlotVal = slot + 1
	lowest := slot + 1
	fcu.LowestAvailableSlotVal = &lowest
	genesisRoot := common.Hash{1}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		slotData := state_accessors.SlotDataFromBeaconState(preState)
		var data bytes.Buffer
		if err := slotData.Serialize(&data); err != nil {
			return err
		}
		if err := tx.Put(kv.SlotData, base_encoding.Encode64ToBytes4(0), data.Bytes()); err != nil {
			return err
		}
		encoder, err := zstd.NewWriter(nil)
		if err != nil {
			return err
		}
		dump := encoder.EncodeAll(make([]byte, slotData.ValidatorLength*8), nil)
		encoder.Close()
		if err := tx.Put(kv.EffectiveBalancesDump, base_encoding.Encode64ToBytes4(0), dump); err != nil {
			return err
		}
		if err := beacon_indicies.MarkRootCanonical(tx, 0, genesisRoot); err != nil {
			return err
		}
		return beacon_indicies.WriteHeaderSlot(tx, genesisRoot, 0)
	}))
	for _, tableSlot := range []uint64{0, slot + 1} {
		t.Run("table at "+strconv.FormatUint(tableSlot, 10), func(t *testing.T) {
			var table *state_accessors.StaticValidatorTable
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				var err error
				table, err = state_accessors.LoadStaticValidatorTable(tx, false, false)
				return err
			}))
			table.SetSlot(tableSlot)
			h.stateReader = historical_states_reader.NewHistoricalStatesReader(h.beaconChainCfg, nil, table, preState, nil, h.syncedData)
			for _, stateSlot := range []uint64{slot, 0} {
				t.Run("state at "+strconv.FormatUint(stateSlot, 10), func(t *testing.T) {
					status, body := dutiesSpecStatusRequest(t, h, http.MethodGet, "/eth/v1/beacon/states/"+strconv.FormatUint(stateSlot, 10)+"/validator_identities", "")
					// A table without archive states never has the validator
					// identities; the node does not keep that historical state.
					require.Equal(t, http.StatusNotFound, status, body)
					require.Contains(t, body, state_accessors.ErrValidatorTableHistoryDisabled.Error())
				})
			}
		})
	}
}

func TestHistoricalValidatorIdentitiesRetainedTableWithoutReplay(t *testing.T) {
	db, blocks, _, preState, _, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	slot := blocks[len(blocks)-1].Block.Slot
	fcu.FinalizedSlotVal = slot + 1
	lowest := slot + 1
	fcu.LowestAvailableSlotVal = &lowest
	var table *state_accessors.StaticValidatorTable
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		table, err = state_accessors.LoadStaticValidatorTable(tx, true, antiquary.StateHistoryEnabled(true, false, h.beaconChainCfg))
		return err
	}))
	h.stateReader = historical_states_reader.NewHistoricalStatesReader(h.beaconChainCfg, nil, table, preState, nil, h.syncedData)
	status, body := dutiesSpecStatusRequest(t, h, http.MethodGet, "/eth/v1/beacon/states/"+strconv.FormatUint(slot, 10)+"/validator_identities", "")
	require.Equal(t, http.StatusOK, status, body)
	var response struct {
		Data []struct {
			Pubkey hexutil.Bytes `json:"pubkey"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal([]byte(body), &response))
	require.NotEmpty(t, response.Data)
	want := preState.ValidatorSet().Get(0).PublicKey()
	require.Equal(t, want[:], []byte(response.Data[0].Pubkey))
}

func TestHistoricalValidatorRoutesWithoutArchiveAnswerNotFound(t *testing.T) {
	db, blocks, _, preState, postState, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	slot := blocks[len(blocks)-1].Block.Slot
	fcu.HeadSlotVal = postState.Slot()
	fcu.FinalizedSlotVal = slot + 1
	lowest := slot + 1
	fcu.LowestAvailableSlotVal = &lowest
	var table *state_accessors.StaticValidatorTable
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		table, err = state_accessors.LoadStaticValidatorTable(tx, false, false)
		return err
	}))
	h.stateReader = historical_states_reader.NewHistoricalStatesReader(h.beaconChainCfg, nil, table, preState, nil, h.syncedData)
	for _, tc := range []struct{ name, method, path string }{
		{"attestation rewards", http.MethodPost, "/eth/v1/beacon/rewards/attestations/2"},
		{"lighthouse inclusion global", http.MethodGet, "/lighthouse/validator_inclusion/3/global"},
		{"lighthouse inclusion validator", http.MethodGet, "/lighthouse/validator_inclusion/3/0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, body := dutiesSpecStatusRequest(t, h, tc.method, tc.path, "")
			require.Equal(t, http.StatusNotFound, status, body)
			require.Contains(t, body, state_accessors.ErrValidatorTableHistoryDisabled.Error())
		})
	}
}
