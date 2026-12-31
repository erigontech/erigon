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
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	mock_services2 "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/node/ethconfig"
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
	resp := f.request(t, method, endpoint, body)
	require.True(t, resp.Finalized)
	require.False(t, resp.ExecutionOptimistic)
	return resp
}

func (f *emptySlotFixture) request(t *testing.T, method, endpoint string, body []byte) emptySlotResponse {
	t.Helper()
	status, out := f.do(t, method, f.path(endpoint), body, "")
	require.Equal(t, http.StatusOK, status, string(out))
	var resp emptySlotResponse
	require.NoError(t, json.Unmarshal(out, &resp))
	return resp
}

// countStateBuilds counts the parent states the handler takes from the fork
// choice to build the state at the empty slot.
func (f *emptySlotFixture) countStateBuilds() *atomic.Int32 {
	var built atomic.Int32
	f.fcu.GetStateAtBlockRootFn = func(common.Hash) (*state.CachingBeaconState, error) {
		built.Add(1)
		return f.parent.Copy()
	}
	return &built
}

func (f *emptySlotFixture) path(endpoint string) string {
	return "/eth/v1/beacon/states/" + strconv.FormatUint(f.slot, 10) + endpoint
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

func TestStateAtEmptySlotMissingRandaoMixReturns404(t *testing.T) {
	const slot = 8300
	f := newEmptySlotFixture(t, clparams.Phase0Version, slot)
	cfg := f.handler.beaconChainCfg
	row := base_encoding.Encode64ToBytes4((f.parent.Slot()/cfg.SlotsPerEpoch - 1) * cfg.SlotsPerEpoch)
	require.NoError(t, f.handler.indiciesDB.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.RandaoMixes, row)
	}))

	status, out := f.do(t, http.MethodGet, "/eth/v2/debug/beacon/states/"+strconv.FormatUint(slot, 10), nil, "application/octet-stream")
	require.Equal(t, http.StatusNotFound, status, string(out))
	require.Contains(t, string(out), "randao mix")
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
		index, ok := f.state.ValidatorIndexByPubkey(pubkey[:])
		require.True(t, ok)
		require.Equal(t, strconv.FormatUint(index, 10), got.Validators[i])
	}

	testEmptySlotCommonEndpoints(t, f)
	testEmptySlotValidatorEndpoints(t, f, f.balanceChangedAtEpochStart(t))
	testEmptySlotFullState(t, f)
}

func TestSyncCommitteesRejectEpochOutsideStatePeriod(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.CapellaVersion, log.Root(), true)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	server := httptest.NewServer(handler.mux)
	defer server.Close()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/eth/v1/beacon/states/"+strconv.FormatUint(blocks[0].Block.Slot, 10)+"/sync_committees?epoch=99999999", nil)
	require.NoError(t, err)
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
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
	const slot = 8288
	f := newEmptySlotFixture(t, clparams.ElectraVersion, slot)
	// The fixture is an Electra chain on the shared mainnet config. The parent
	// state is rebuilt on the handler's config, where Fulu starts at the epoch of
	// the empty slot, so advancing to that slot upgrades the state.
	cfg := f.handler.beaconChainCfg
	cfg.FuluForkEpoch = slot / cfg.SlotsPerEpoch
	encoded, err := f.parent.EncodeSSZ(nil)
	require.NoError(t, err)
	f.parent = state.New(cfg)
	require.NoError(t, f.parent.DecodeSSZ(encoded, int(clparams.ElectraVersion)))
	f.state, err = f.parent.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(f.state, slot))
	require.Equal(t, clparams.FuluVersion, f.state.Version())
	f.fcu.StateAtBlockRootVal[f.parentRoot] = f.parent

	requireProposerLookaheadJSONAndSSZ(t, f.server, strconv.FormatUint(slot, 10), false, true, f.state.GetProposerLookahead())
	testEmptySlotFullState(t, f)
}

func TestProposerLookaheadAtEmptySlotMissingRandaoMixReturns404(t *testing.T) {
	const slot = 8288
	f := newEmptySlotFixture(t, clparams.ElectraVersion, slot)
	cfg := f.handler.beaconChainCfg
	cfg.FuluForkEpoch = slot / cfg.SlotsPerEpoch
	require.NoError(t, f.handler.indiciesDB.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.IntraRandaoMixes, base_encoding.Encode64ToBytes4(f.parent.Slot()))
	}))

	status, out := f.do(t, http.MethodGet, f.path("/proposer_lookahead"), nil, "")
	require.Equal(t, http.StatusNotFound, status, string(out))
	require.Contains(t, string(out), "randao mix")
}

func TestEmptySlotResponseFlags(t *testing.T) {
	const slot = 8300
	f := newEmptySlotFixture(t, clparams.Phase0Version, slot)
	endpoints := []string{"/root", "/fork", "/finality_checkpoints", "/committees", "/validators/0", "/validators?id=0", "/validator_balances?id=0"}

	for _, tc := range []struct {
		name          string
		finalizedSlot uint64
		optimistic    bool
		finalized     bool
	}{
		{name: "finalized up to the parent block, optimistic parent", finalizedSlot: f.parent.Slot(), optimistic: true, finalized: false},
		{name: "finalized at the empty slot", finalizedSlot: slot, optimistic: false, finalized: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.fcu.FinalizedSlotVal = tc.finalizedSlot
			f.fcu.IsRootOptimisticVal = tc.optimistic
			for _, endpoint := range endpoints {
				resp := f.request(t, http.MethodGet, endpoint, nil)
				require.Equal(t, tc.finalized, resp.Finalized, endpoint)
				require.Equal(t, tc.optimistic, resp.ExecutionOptimistic, endpoint)
			}
		})
	}
}

func TestEmptySlotRequestRejectedBeforeStateIsBuilt(t *testing.T) {
	for _, tc := range []struct {
		name     string
		version  clparams.StateVersion
		slot     uint64
		endpoint string
		status   int
	}{
		{name: "committees of an epoch without a seed", version: clparams.Phase0Version, slot: 8300, endpoint: "/committees?epoch=99999999", status: http.StatusBadRequest},
		{name: "sync committees before Altair", version: clparams.Phase0Version, slot: 8300, endpoint: "/sync_committees", status: http.StatusBadRequest},
		{name: "sync committees of another period", version: clparams.CapellaVersion, slot: 8352, endpoint: "/sync_committees?epoch=99999999", status: http.StatusBadRequest},
		// Its first slot wraps to the first slot of the epoch of the state.
		{name: "sync committees of an epoch whose slot overflows", version: clparams.CapellaVersion, slot: 8352, endpoint: fmt.Sprintf("/sync_committees?epoch=%d", uint64(math.MaxUint64/32+1+8352/32)), status: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newEmptySlotFixture(t, tc.version, tc.slot)
			built := f.countStateBuilds()
			status, out := f.do(t, http.MethodGet, f.path(tc.endpoint), nil, "")
			require.Equal(t, tc.status, status, string(out))
			require.Zero(t, built.Load())
		})
	}
}

func TestExpectedWithdrawalsAtEmptySlot(t *testing.T) {
	const path = "/eth/v1/builder/states/%d/expected_withdrawals"

	// A block built on the state is in the next slot: 8351 is the last slot of
	// an epoch, so the epoch transition comes before that block.
	for _, slot := range []uint64{8351, 8352} {
		t.Run(fmt.Sprintf("of the block built on the state at %d", slot), func(t *testing.T) {
			f := newEmptySlotFixture(t, clparams.CapellaVersion, slot)
			next, err := f.state.Copy()
			require.NoError(t, err)
			require.NoError(t, transition.DefaultMachine.ProcessSlots(next, slot+1))
			want, err := state.GetExpectedWithdrawals(next, state.Epoch(next))
			require.NoError(t, err)
			require.NotEmpty(t, want.Withdrawals)
			if state.Epoch(next) != state.Epoch(f.state) {
				atSlot, err := state.GetExpectedWithdrawals(f.state, state.Epoch(f.state))
				require.NoError(t, err)
				require.NotEqual(t, want.Withdrawals, atSlot.Withdrawals)
			}

			status, out := f.do(t, http.MethodGet, fmt.Sprintf(path, slot), nil, "")
			require.Equal(t, http.StatusOK, status, string(out))
			var resp emptySlotResponse
			require.NoError(t, json.Unmarshal(out, &resp))
			require.True(t, resp.Finalized)
			requireJSONData(t, want.Withdrawals, resp.Data)
			testEmptySlotFullState(t, f)
		})
	}

	t.Run("before Capella", func(t *testing.T) {
		const slot = 8300
		f := newEmptySlotFixture(t, clparams.Phase0Version, slot)
		built := f.countStateBuilds()
		status, out := f.do(t, http.MethodGet, fmt.Sprintf(path, slot), nil, "")
		require.Equal(t, http.StatusBadRequest, status, string(out))
		require.Zero(t, built.Load())
	})
}

func TestStateBuildersAtEmptySlot(t *testing.T) {
	const slot = 8270

	t.Run("read from the state at the slot", func(t *testing.T) {
		f := newEmptySlotFixture(t, clparams.ElectraVersion, slot)
		cfg := f.handler.beaconChainCfg
		cfg.FuluForkEpoch, cfg.GloasForkEpoch = 1, 1
		// The fixture is an Electra chain: the fork choice hands out the parent
		// state already advanced to the empty slot and marked as a Gloas state.
		gloas, err := f.state.Copy()
		require.NoError(t, err)
		gloas.SetVersion(clparams.GloasVersion)
		builder := &cltypes.Builder{Pubkey: common.Bytes48{1}, Balance: 11, DepositEpoch: 5, WithdrawableEpoch: math.MaxUint64}
		registry := solid.NewStaticListSSZ[*cltypes.Builder](int(cfg.BuilderRegistryLimit), builder.EncodingSizeSSZ())
		registry.Append(builder)
		gloas.SetBuilders(registry)
		f.fcu.StateAtBlockRootVal[f.parentRoot] = gloas

		status, out := f.do(t, http.MethodPost, f.path("/builders"), nil, "")
		require.Equal(t, http.StatusOK, status, string(out))
		var resp stateBuildersHTTPResponse
		require.NoError(t, json.Unmarshal(out, &resp))
		require.True(t, resp.Finalized)
		require.Len(t, resp.Data, 1)
		require.Equal(t, builder.Pubkey, resp.Data[0].Builder.Pubkey)
	})

	t.Run("before Gloas", func(t *testing.T) {
		f := newEmptySlotFixture(t, clparams.ElectraVersion, slot)
		built := f.countStateBuilds()
		status, out := f.do(t, http.MethodPost, f.path("/builders"), nil, "")
		require.Equal(t, http.StatusBadRequest, status, string(out))
		require.Zero(t, built.Load())
	})
}

func TestEmptySlotStateIsBuiltOnce(t *testing.T) {
	const slot = 8320
	f := newEmptySlotFixture(t, clparams.Phase0Version, slot)
	built := f.countStateBuilds()
	require.NoError(t, f.handler.indiciesDB.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.StateRoot, base_encoding.Encode64ToBytes4(slot))
	}))

	var requests errgroup.Group
	for range 4 {
		requests.Go(func() error {
			for _, endpoint := range []string{"/root", "/finality_checkpoints", "/randao", "/committees", "/validators/0", "/validator_balances?id=0"} {
				if status, out := f.do(t, http.MethodGet, f.path(endpoint), nil, ""); status != http.StatusOK {
					return fmt.Errorf("%s: %d %s", endpoint, status, out)
				}
			}
			if status, _ := f.do(t, http.MethodGet, fmt.Sprintf("/eth/v2/debug/beacon/states/%d", slot), nil, "application/octet-stream"); status != http.StatusOK {
				return fmt.Errorf("debug state: %d", status)
			}
			return nil
		})
	}
	require.NoError(t, requests.Wait())

	testEmptySlotCommonEndpoints(t, f)
	testEmptySlotValidatorEndpoints(t, f, f.balanceChangedAtEpochStart(t))
	testEmptySlotFullState(t, f)
	testEmptySlotFullState(t, f)
	require.EqualValues(t, 1, built.Load())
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
	for range 2 {
		requireJSONData(t, rootResponse{Root: want}, f.get(t, "/root").Data)
	}
}

// openShortStateSegment opens a segment of the table that lost its words from the slot after it was indexed.
func openShortStateSegment(t *testing.T, table string, slot uint64, word []byte) *snapshotsync.CaplinStateSnapshots {
	t.Helper()
	const width = 1000
	from := slot - slot%width
	dirs, logger := datadir.New(t.TempDir()), log.New()
	types := snapshotsync.SnapshotTypes{KeyValueGetters: map[string]snapshotsync.KeyValueGetter{
		table: func(uint64) ([]byte, []byte, error) { return nil, word, nil },
	}}
	dumpDutiesSnapshots(t, dirs, types, from+width, width, logger).Close() // Windows cannot remove an open file
	files, err := filepath.Glob(filepath.Join(dirs.SnapCaplin, fmt.Sprintf("*-%06d-%06d-*.seg", from/width, from/width+1)))
	require.NoError(t, err)
	require.Len(t, files, 1)
	require.NoError(t, dir.RemoveFile(files[0]))
	short, err := seg.NewCompressor(t.Context(), "test", files[0], dirs.Tmp, seg.DefaultCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	defer short.Close()
	for range slot - from {
		require.NoError(t, short.AddWord(word))
	}
	require.NoError(t, short.Compress())
	snapshots := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{}, dirs, types, logger)
	t.Cleanup(snapshots.Close)
	require.NoError(t, snapshots.OpenFolder())
	_, err = snapshots.Get(table, slot)
	require.ErrorIs(t, err, snapshotsync.ErrMissingWord)
	return snapshots
}

func TestStateRootAtEmptySlotAfterAMissingSegmentWord(t *testing.T) {
	const slot = 8320
	f := newEmptySlotFixture(t, clparams.Phase0Version, slot)
	f.handler.caplinStateSnapshots = openShortStateSegment(t, kv.StateRoot, slot, make([]byte, length.Hash))
	require.NoError(t, f.handler.indiciesDB.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.StateRoot, base_encoding.Encode64ToBytes4(slot))
	}))

	want, err := f.state.HashSSZ()
	require.NoError(t, err)
	requireJSONData(t, rootResponse{Root: want}, f.get(t, "/root").Data)
}

func TestStateReadsReportAMissingSegmentWordAsAServerError(t *testing.T) {
	db, _, _, _, postState, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	h.beaconChainCfg.AltairForkEpoch = 0
	fcu.HeadSlotVal = postState.Slot()
	epochSlot := h.beaconChainCfg.RoundSlotToEpoch(postState.Slot())
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := tx.Delete(kv.CurrentSyncCommittee, base_encoding.Encode64ToBytes4(0)); err != nil {
			return err
		}
		return tx.Delete(kv.EpochData, base_encoding.Encode64ToBytes4(epochSlot))
	}))
	for _, tc := range []struct {
		table              string
		slot               uint64
		method, path, body string
	}{
		{kv.EpochData, epochSlot, http.MethodGet, fmt.Sprintf("/eth/v1/beacon/states/%d/finality_checkpoints", postState.Slot()), ""},
		{kv.CurrentSyncCommittee, 0, http.MethodPost, "/eth/v1/validator/duties/sync/0", `["1"]`},
	} {
		t.Run(tc.table, func(t *testing.T) {
			h.caplinStateSnapshots = nil
			status, body := dutiesSpecStatusRequest(t, h, tc.method, tc.path, tc.body)
			require.Equal(t, http.StatusNotFound, status, body)

			h.caplinStateSnapshots = openShortStateSegment(t, tc.table, tc.slot, []byte{1})
			status, body = dutiesSpecStatusRequest(t, h, tc.method, tc.path, tc.body)
			require.Equal(t, http.StatusInternalServerError, status, body)
			require.Contains(t, body, snapshotsync.ErrMissingWord.Error())
		})
	}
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
