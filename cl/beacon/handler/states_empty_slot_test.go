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
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	mock_services2 "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

// emptySlotFixture serves a fixture chain and holds the state at one of its
// slots without a block, replayed from the fixture blocks.
type emptySlotFixture struct {
	handler    *ApiHandler
	fcu        *mock_services2.ForkChoiceStorageMock
	server     *httptest.Server
	slot       uint64
	parentRoot common.Hash
	parent     *state.CachingBeaconState
	state      *state.CachingBeaconState
}

type emptySlotResponse struct {
	Data                json.RawMessage `json:"data"`
	Finalized           bool            `json:"finalized"`
	ExecutionOptimistic bool            `json:"execution_optimistic"`
}

func newEmptySlotFixture(t *testing.T, v clparams.StateVersion, slot uint64) *emptySlotFixture {
	_, blocks, _, preState, _, handler, _, _, fcu, _ := setupTestingHandler(t, v, log.Root(), true)

	f := &emptySlotFixture{handler: handler, fcu: fcu, slot: slot}
	var (
		err         error
		parentBlock *cltypes.SignedBeaconBlock
	)
	f.parent, err = preState.Copy()
	require.NoError(t, err)
	for _, block := range blocks {
		require.NotEqual(t, slot, block.Block.Slot)
		if block.Block.Slot > slot {
			break
		}
		require.NoError(t, transition.TransitionState(f.parent, block, nil, false))
		parentBlock = block
	}
	require.NotNil(t, parentBlock)
	last := blocks[len(blocks)-1]
	require.Greater(t, last.Block.Slot, slot)
	f.parentRoot, err = parentBlock.Block.HashSSZ()
	require.NoError(t, err)
	f.state, err = f.parent.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(f.state, slot))

	fcu.HeadVal, err = last.Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = last.Block.Slot
	fcu.FinalizedSlotVal = last.Block.Slot

	f.server = httptest.NewServer(handler.mux)
	t.Cleanup(f.server.Close)
	return f
}

func (f *emptySlotFixture) do(t *testing.T, method, path string, body []byte, accept string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, f.server.URL+path, bytes.NewReader(body))
	require.NoError(t, err)
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := f.server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, out
}

// get requests a state endpoint at the empty slot and returns its response.
func (f *emptySlotFixture) get(t *testing.T, endpoint string) emptySlotResponse {
	t.Helper()
	return f.decode(t, http.MethodGet, endpoint, nil)
}

func (f *emptySlotFixture) decode(t *testing.T, method, endpoint string, body []byte) emptySlotResponse {
	t.Helper()
	status, out := f.do(t, method, "/eth/v1/beacon/states/"+strconv.FormatUint(f.slot, 10)+endpoint, body, "")
	require.Equal(t, http.StatusOK, status, string(out))
	var resp emptySlotResponse
	require.NoError(t, json.Unmarshal(out, &resp))
	require.True(t, resp.Finalized)
	require.False(t, resp.ExecutionOptimistic)
	return resp
}

func requireJSONData(t *testing.T, want any, got json.RawMessage) {
	t.Helper()
	wantJSON, err := json.Marshal(want)
	require.NoError(t, err)
	require.JSONEq(t, string(wantJSON), string(got))
}

// balanceChangedAtEpochStart returns a validator whose balance the epoch
// transition before the empty slot changed, so that an answer taken from the
// parent block state is told apart.
func (f *emptySlotFixture) balanceChangedAtEpochStart(t *testing.T) uint64 {
	t.Helper()
	for i := 0; i < f.state.ValidatorLength(); i++ {
		before, err := f.parent.ValidatorBalance(i)
		require.NoError(t, err)
		after, err := f.state.ValidatorBalance(i)
		require.NoError(t, err)
		if before != after {
			return uint64(i)
		}
	}
	require.Fail(t, "the epoch transition changed no balance")
	return 0
}

func testEmptySlotCommonEndpoints(t *testing.T, f *emptySlotFixture) {
	cfg := f.handler.beaconChainCfg
	epoch := f.slot / cfg.SlotsPerEpoch

	t.Run("root", func(t *testing.T) {
		want, err := f.state.HashSSZ()
		require.NoError(t, err)
		requireJSONData(t, rootResponse{Root: want}, f.get(t, "/root").Data)
	})

	t.Run("fork", func(t *testing.T) {
		var got cltypes.Fork
		require.NoError(t, json.Unmarshal(f.get(t, "/fork").Data, &got))
		require.Equal(t, common.Bytes4(utils.Uint32ToBytes4(cfg.GetForkVersionByVersion(f.state.Version()))), got.CurrentVersion)
	})

	t.Run("finality_checkpoints", func(t *testing.T) {
		requireJSONData(t, finalityCheckpointsResponse{
			FinalizedCheckpoint:         f.state.FinalizedCheckpoint(),
			CurrentJustifiedCheckpoint:  f.state.CurrentJustifiedCheckpoint(),
			PreviousJustifiedCheckpoint: f.state.PreviousJustifiedCheckpoint(),
		}, f.get(t, "/finality_checkpoints").Data)
	})

	t.Run("randao", func(t *testing.T) {
		requireJSONData(t, randaoResponse{Randao: f.state.GetRandaoMixes(epoch)}, f.get(t, "/randao").Data)
	})

	t.Run("committees", func(t *testing.T) {
		var want []*committeeResponse
		for slot := epoch * cfg.SlotsPerEpoch; slot < (epoch+1)*cfg.SlotsPerEpoch; slot++ {
			for index := range f.state.CommitteeCount(epoch) {
				members, err := f.state.GetBeaconCommitee(slot, index)
				require.NoError(t, err)
				committee := &committeeResponse{Index: index, Slot: slot}
				for _, member := range members {
					committee.Validators = append(committee.Validators, strconv.FormatUint(uint64(member), 10))
				}
				want = append(want, committee)
			}
		}
		requireJSONData(t, want, f.get(t, "/committees").Data)
	})
}

func testEmptySlotValidatorEndpoints(t *testing.T, f *emptySlotFixture, index uint64) {
	id := strconv.FormatUint(index, 10)
	balance, err := f.state.ValidatorBalance(int(index))
	require.NoError(t, err)
	wantBalance := strconv.FormatUint(balance, 10)
	validator := f.state.ValidatorSet().Get(int(index))

	type validatorData struct {
		Index     string `json:"index"`
		Balance   string `json:"balance"`
		Status    string `json:"status"`
		Validator struct {
			Pubkey           string `json:"pubkey"`
			EffectiveBalance string `json:"effective_balance"`
		} `json:"validator"`
	}
	requireValidator := func(t *testing.T, got validatorData) {
		t.Helper()
		require.Equal(t, id, got.Index)
		require.Equal(t, wantBalance, got.Balance)
		require.Equal(t, validatorStatusFromValidator(validator, state.Epoch(f.state), balance).String(), got.Status)
		require.Equal(t, strconv.FormatUint(validator.EffectiveBalance(), 10), got.Validator.EffectiveBalance)
		pubkey := validator.PublicKey()
		require.Equal(t, "0x"+common.Bytes2Hex(pubkey[:]), got.Validator.Pubkey)
	}

	t.Run("validator", func(t *testing.T) {
		var got validatorData
		require.NoError(t, json.Unmarshal(f.get(t, "/validators/"+id).Data, &got))
		requireValidator(t, got)
	})

	t.Run("validators", func(t *testing.T) {
		var got []validatorData
		require.NoError(t, json.Unmarshal(f.get(t, "/validators?id="+id).Data, &got))
		require.Len(t, got, 1)
		requireValidator(t, got[0])
	})

	t.Run("validators post", func(t *testing.T) {
		var got []validatorData
		require.NoError(t, json.Unmarshal(f.decode(t, http.MethodPost, "/validators", []byte(`{"ids":["`+id+`"]}`)).Data, &got))
		require.Len(t, got, 1)
		requireValidator(t, got[0])
	})

	type balanceData struct {
		Index   string `json:"index"`
		Balance string `json:"balance"`
	}
	want := []balanceData{{Index: id, Balance: wantBalance}}

	t.Run("validator_balances", func(t *testing.T) {
		requireJSONData(t, want, f.get(t, "/validator_balances?id="+id).Data)
	})

	t.Run("validator_balances post", func(t *testing.T) {
		requireJSONData(t, want, f.decode(t, http.MethodPost, "/validator_balances", []byte(`["`+id+`"]`)).Data)
	})

	t.Run("validator_identities", func(t *testing.T) {
		var got []struct {
			Index           string `json:"index"`
			Pubkey          string `json:"pubkey"`
			ActivationEpoch string `json:"activation_epoch"`
		}
		require.NoError(t, json.Unmarshal(f.decode(t, http.MethodPost, "/validator_identities", []byte(`["`+id+`"]`)).Data, &got))
		require.Len(t, got, 1)
		require.Equal(t, id, got[0].Index)
		require.Equal(t, strconv.FormatUint(validator.ActivationEpoch(), 10), got[0].ActivationEpoch)
	})
}

func testEmptySlotFullState(t *testing.T, f *emptySlotFixture) {
	t.Run("debug state", func(t *testing.T) {
		status, out := f.do(t, http.MethodGet, "/eth/v2/debug/beacon/states/"+strconv.FormatUint(f.slot, 10), nil, "application/octet-stream")
		require.Equal(t, http.StatusOK, status, string(out))
		want, err := f.state.EncodeSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, want, out)
	})
}

func TestStateAtEmptySlotInsideEpoch(t *testing.T) {
	const slot = 8300
	f := newEmptySlotFixture(t, clparams.Phase0Version, slot)
	require.Equal(t, state.Epoch(f.parent), state.Epoch(f.state))

	testEmptySlotCommonEndpoints(t, f)
	testEmptySlotValidatorEndpoints(t, f, 0)
	testEmptySlotFullState(t, f)
}

func TestStateAtEmptyEpochStartSlot(t *testing.T) {
	const slot = 8320
	f := newEmptySlotFixture(t, clparams.Phase0Version, slot)
	require.Zero(t, f.slot%f.handler.beaconChainCfg.SlotsPerEpoch)
	require.Less(t, state.Epoch(f.parent), state.Epoch(f.state))

	testEmptySlotCommonEndpoints(t, f)
	testEmptySlotValidatorEndpoints(t, f, f.balanceChangedAtEpochStart(t))
	testEmptySlotFullState(t, f)
}

func TestStateAtEmptySlotSyncCommittees(t *testing.T) {
	const slot = 8352
	f := newEmptySlotFixture(t, clparams.CapellaVersion, slot)
	require.Less(t, state.Epoch(f.parent), state.Epoch(f.state))

	var got syncCommitteesResponse
	require.NoError(t, json.Unmarshal(f.get(t, "/sync_committees").Data, &got))
	committee := f.state.CurrentSyncCommittee().GetCommittee()
	require.Len(t, got.Validators, len(committee))
	for i, pubkey := range committee {
		index, ok := f.state.ValidatorIndexByPubkey(pubkey)
		require.True(t, ok)
		require.Equal(t, strconv.FormatUint(index, 10), got.Validators[i])
	}

	testEmptySlotCommonEndpoints(t, f)
	testEmptySlotValidatorEndpoints(t, f, f.balanceChangedAtEpochStart(t))
	testEmptySlotFullState(t, f)
}

func TestStateAtEmptySlotElectraQueues(t *testing.T) {
	const slot = 8288
	f := newEmptySlotFixture(t, clparams.ElectraVersion, slot)
	require.Less(t, state.Epoch(f.parent), state.Epoch(f.state))
	// The fixture holds no blocks of the epochs before its first one, so the
	// participation of the parent state cannot be rebuilt from history.
	f.fcu.StateAtBlockRootVal[f.parentRoot] = f.parent

	requireJSONData(t, f.state.PendingDeposits(), f.get(t, "/pending_deposits").Data)
	requireJSONData(t, f.state.PendingConsolidations(), f.get(t, "/pending_consolidations").Data)
	requireJSONData(t, f.state.PendingPartialWithdrawals(), f.get(t, "/pending_partial_withdrawals").Data)

	status, out := f.do(t, http.MethodGet, "/eth/v1/beacon/states/"+strconv.FormatUint(slot, 10)+"/proposer_lookahead", nil, "")
	require.Equal(t, http.StatusBadRequest, status, string(out))

	testEmptySlotCommonEndpoints(t, f)
	testEmptySlotFullState(t, f)
}

func TestStateAtEmptySlotProposerLookahead(t *testing.T) {
	const slot = 8270
	f := newEmptySlotFixture(t, clparams.ElectraVersion, slot)
	cfg := f.handler.beaconChainCfg
	// The fixture has no Fulu state: schedule the fork for the handler and give
	// the parent state the lookahead a Fulu state carries. A copy of a pre-Fulu
	// state drops the lookahead, so the fork choice hands out the state itself.
	cfg.FuluForkEpoch = slot/cfg.SlotsPerEpoch - 1
	lookahead := solid.NewUint64VectorSSZ(int((1 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch))
	want := make([]string, lookahead.Length())
	for i := range want {
		lookahead.Set(i, uint64(i+1))
		want[i] = strconv.Itoa(i + 1)
	}
	f.parent.SetProposerLookahead(lookahead)
	f.fcu.GetStateAtBlockRootFn = func(root common.Hash) (*state.CachingBeaconState, error) {
		require.Equal(t, f.parentRoot, root)
		return f.parent, nil
	}

	requireJSONData(t, want, f.get(t, "/proposer_lookahead").Data)
}

func TestStateAtEmptySlotFromForkChoice(t *testing.T) {
	const slot = 8320
	f := newEmptySlotFixture(t, clparams.Phase0Version, slot)
	f.handler.stateReader = nil
	f.fcu.StateAtBlockRootVal[f.parentRoot] = f.parent

	testEmptySlotValidatorEndpoints(t, f, f.balanceChangedAtEpochStart(t))
	testEmptySlotFullState(t, f)
	require.Less(t, f.parent.Slot(), uint64(slot))
}

func TestStateRootAtEmptySlotWithoutRecordedRoot(t *testing.T) {
	const slot = 8320
	f := newEmptySlotFixture(t, clparams.Phase0Version, slot)
	require.NoError(t, f.handler.indiciesDB.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.StateRoot, base_encoding.Encode64ToBytes4(slot))
	}))

	want, err := f.state.HashSSZ()
	require.NoError(t, err)
	requireJSONData(t, rootResponse{Root: want}, f.get(t, "/root").Data)
}

func TestStateAtSlotNotProvenEmpty(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	first, last := blocks[0].Block.Slot, blocks[len(blocks)-1].Block.Slot
	fcu.HeadSlotVal = last
	fcu.FinalizedSlotVal = last
	server := httptest.NewServer(handler.mux)
	defer server.Close()

	requireNotFound := func(t *testing.T, slot uint64) {
		t.Helper()
		for _, endpoint := range []string{"/root", "/fork", "/finality_checkpoints", "/randao", "/committees", "/validators/0", "/validator_balances"} {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/eth/v1/beacon/states/"+strconv.FormatUint(slot, 10)+endpoint, nil)
			require.NoError(t, err)
			resp, err := server.Client().Do(req)
			require.NoError(t, err)
			resp.Body.Close()
			require.Equal(t, http.StatusNotFound, resp.StatusCode, endpoint)
		}
	}

	t.Run("after the latest block", func(t *testing.T) {
		requireNotFound(t, last+1)
	})

	t.Run("slot beyond the index keys", func(t *testing.T) {
		requireNotFound(t, math.MaxUint32+1+first+1)
	})

	t.Run("block missing from the canonical index", func(t *testing.T) {
		require.NoError(t, handler.indiciesDB.Update(t.Context(), func(tx kv.RwTx) error {
			return tx.Delete(kv.CanonicalBlockRoots, base_encoding.Encode64ToBytes4(first))
		}))
		requireNotFound(t, first)
	})
}
