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
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/sync_contribution_pool"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

func TestGetSyncDutiesHistoricalPeriod(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	periodSlots := cfg.SlotsPerEpoch * cfg.EpochsPerSyncCommitteePeriod
	for _, tc := range []struct {
		name            string
		altairForkEpoch uint64
		epoch           uint64
		code            int
		validator       string
	}{
		{name: "first epoch of a period", altairForkEpoch: 1, epoch: cfg.EpochsPerSyncCommitteePeriod, code: http.StatusOK, validator: "2"},
		{name: "epoch before Altair in the same period", altairForkEpoch: 1, epoch: 0, code: http.StatusBadRequest},
		{name: "epoch 0 with altair at genesis", altairForkEpoch: 0, epoch: 0, code: http.StatusOK, validator: "1"},
		{name: "epoch whose period start key aliases a stored period", altairForkEpoch: 1, epoch: (1<<32 + periodSlots) / cfg.SlotsPerEpoch, code: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, _, _, _, postState, h, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			h.beaconChainCfg.AltairForkEpoch = tc.altairForkEpoch

			committeeOf := func(validatorIndex int) *solid.SyncCommittee {
				pk, err := postState.ValidatorPublicKey(validatorIndex)
				require.NoError(t, err)
				key := common.Bytes48(pk)
				return solid.NewSyncCommitteeFromParameters(slices.Repeat([]common.Bytes48{key}, int(cfg.SyncCommitteeSize)), key)
			}
			tx, err := db.BeginRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			require.NoError(t, tx.Put(kv.CurrentSyncCommittee, base_encoding.Encode64ToBytes4(0), committeeOf(1).Bytes()))
			require.NoError(t, tx.Put(kv.CurrentSyncCommittee, base_encoding.Encode64ToBytes4(periodSlots), committeeOf(2).Bytes()))
			require.NoError(t, tx.Commit())

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/duties/sync/"+strconv.FormatUint(tc.epoch, 10), strings.NewReader(`["1","2"]`))
			rec := httptest.NewRecorder()
			h.mux.ServeHTTP(rec, req)
			require.Equal(t, tc.code, rec.Code, rec.Body.String())
			if tc.code != http.StatusOK {
				return
			}

			var out struct {
				Data []struct {
					ValidatorIndex string `json:"validator_index"`
				} `json:"data"`
			}
			require.NoError(t, json.NewDecoder(rec.Body).Decode(&out))
			require.Len(t, out.Data, 1)
			require.Equal(t, tc.validator, out.Data[0].ValidatorIndex)
		})
	}
}

func TestGetSyncDutiesNextPeriodBoundary(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	period := cfg.EpochsPerSyncCommitteePeriod
	for _, tc := range []struct {
		name  string
		epoch uint64
		code  int
	}{
		{"last epoch of the next period", 3*period - 1, http.StatusNotFound},
		{"first epoch past the next period", 3 * period, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, _, _, h, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
			clock.EXPECT().GetCurrentEpoch().Return(period + 44).AnyTimes()
			h.ethClock = clock

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/duties/sync/"+strconv.FormatUint(tc.epoch, 10), strings.NewReader(`["1"]`))
			rec := httptest.NewRecorder()
			h.mux.ServeHTTP(rec, req)
			require.Equal(t, tc.code, rec.Code, rec.Body.String())
		})
	}
}

func TestPhase0SyncEndpoints(t *testing.T) {
	_, blocks, _, _, post, h, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	cfg := h.beaconChainCfg
	cfg.AltairForkEpoch = cfg.FarFutureEpoch
	slot := blocks[0].Block.Slot
	id := strconv.FormatUint(slot, 10)
	fcu.GetSyncCommitteesVal[0] = [2]*solid.SyncCommittee{post.CurrentSyncCommittee(), post.NextSyncCommittee()}
	h.syncMessagePool = sync_contribution_pool.NewSyncContributionPool(cfg)
	syncCommitteeMessage, err := json.Marshal(&cltypes.SyncCommitteeMessage{})
	require.NoError(t, err)
	contributionAndProof, err := json.Marshal(&cltypes.SignedContributionAndProof{Message: &cltypes.ContributionAndProof{
		Contribution: &cltypes.Contribution{AggregationBits: make([]byte, cfg.SyncCommitteeAggregationBitsSize())},
	}})
	require.NoError(t, err)
	for _, tc := range []struct {
		name, path, body string
		code             int
		failures         bool
	}{
		{name: "sync duties", path: "/validator/duties/sync/0", body: `["0"]`, code: http.StatusBadRequest},
		{name: "subscriptions", path: "/validator/sync_committee_subscriptions", body: `[{"validator_index":"0","sync_committee_indices":["0"],"until_epoch":"1000000"}]`, code: http.StatusBadRequest},
		{name: "sync contribution", path: "/validator/sync_committee_contribution?slot=0&subcommittee_index=0&beacon_block_root=" + (common.Hash{1}).Hex(), code: http.StatusBadRequest},
		{name: "empty contributions and proofs", path: "/validator/contribution_and_proofs", body: "[]", code: http.StatusOK},
		{name: "empty sync committee pool", path: "/beacon/pool/sync_committees", body: "[]", code: http.StatusOK},
		{name: "sync committee pool item", path: "/beacon/pool/sync_committees", body: "[" + string(syncCommitteeMessage) + "]", code: http.StatusBadRequest, failures: true},
		{name: "contributions and proofs item", path: "/validator/contribution_and_proofs", body: "[" + string(contributionAndProof) + "]", code: http.StatusBadRequest, failures: true},
		{name: "sync rewards", path: "/beacon/rewards/sync_committee/" + id, body: "[]", code: http.StatusBadRequest},
		{name: "light client bootstrap", path: "/beacon/light_client/bootstrap/" + id, code: http.StatusNotFound},
		{name: "malformed light client bootstrap", path: "/beacon/light_client/bootstrap/not-a-block-id", code: http.StatusBadRequest},
		{name: "light client optimistic update", path: "/beacon/light_client/optimistic_update", code: http.StatusNotFound},
		{name: "light client finality update", path: "/beacon/light_client/finality_update", code: http.StatusNotFound},
		{name: "light client updates", path: "/beacon/light_client/updates?start_period=0&count=1", code: http.StatusOK},
		{name: "malformed light client updates", path: "/beacon/light_client/updates?start_period=invalid&count=1", code: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			method := http.MethodGet
			if tc.body != "" {
				method = http.MethodPost
			}
			req := httptest.NewRequestWithContext(t.Context(), method, "/eth/v1"+tc.path, strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			h.mux.ServeHTTP(rec, req)
			require.Equal(t, tc.code, rec.Code, rec.Body.String())
			if tc.failures {
				var response poolingError
				require.NoError(t, json.NewDecoder(rec.Body).Decode(&response))
				require.Len(t, response.Failures, 1)
				require.Equal(t, 0, response.Failures[0].Index)
			}
			if tc.name == "light client updates" {
				require.JSONEq(t, "[]", rec.Body.String())
			}
		})
	}
}

func TestPhase0StateSharesAltairPeriod(t *testing.T) {
	_, blocks, _, _, post, h, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	cfg := h.beaconChainCfg
	slot := blocks[0].Block.Slot
	epoch := slot / cfg.SlotsPerEpoch
	cfg.AltairForkEpoch = epoch + 1
	period := cfg.SyncCommitteePeriod(slot)
	require.Equal(t, period, cfg.SyncCommitteePeriod(cfg.AltairForkEpoch*cfg.SlotsPerEpoch))
	pk, err := post.ValidatorPublicKey(1)
	require.NoError(t, err)
	key := common.Bytes48(pk)
	committee := solid.NewSyncCommitteeFromParameters(slices.Repeat([]common.Bytes48{key}, int(cfg.SyncCommitteeSize)), key)
	fcu.GetSyncCommitteesVal[period] = [2]*solid.SyncCommittee{committee, committee}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/states/"+strconv.FormatUint(slot, 10)+"/sync_committees", nil)
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
}

func TestUnknownSyncCommitteeKey(t *testing.T) {
	_, blocks, _, _, post, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	committee := solid.NewSyncCommittee()
	fcu.GetSyncCommitteesVal[0] = [2]*solid.SyncCommittee{committee, committee}
	t.Run("duties", func(t *testing.T) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/duties/sync/1", strings.NewReader(`["0"]`))
		rec := httptest.NewRecorder()
		h.mux.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var out struct {
			Data []syncDutyResponse `json:"data"`
		}
		require.NoError(t, json.NewDecoder(rec.Body).Decode(&out))
		require.Empty(t, out.Data)
	})
	t.Run("state", func(t *testing.T) {
		period := h.beaconChainCfg.SyncCommitteePeriod(post.Slot())
		fcu.GetSyncCommitteesVal[period] = [2]*solid.SyncCommittee{committee, committee}
		root, err := blocks[len(blocks)-1].Block.HashSSZ()
		require.NoError(t, err)
		h.forkchoiceStore = periodCommitteeStore{fcu, map[uint64]periodCommitteeSource{
			period: {post.Slot(), root, committee, committee},
		}}
		path := "/eth/v1/beacon/states/" + strconv.FormatUint(post.Slot(), 10) + "/sync_committees"
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		require.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
		require.Contains(t, rec.Body.String(), "unknown sync committee public key")
	})
}

func TestPhase0FutureSyncDuties(t *testing.T) {
	_, _, _, _, _, h, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	h.beaconChainCfg.AltairForkEpoch = 50
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentEpoch().Return(uint64(49))
	h.ethClock = clock

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/duties/sync/50", strings.NewReader("[]"))
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
}

func TestPhase0FutureSyncContribution(t *testing.T) {
	_, _, _, _, _, h, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	cfg := h.beaconChainCfg
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentEpoch().Return(cfg.AltairForkEpoch - 1).AnyTimes()
	h.ethClock = clock
	h.syncMessagePool = sync_contribution_pool.NewSyncContributionPool(cfg)
	slot := strconv.FormatUint(cfg.AltairForkEpoch*cfg.SlotsPerEpoch, 10)
	path := "/eth/v1/validator/sync_committee_contribution?slot=" + slot + "&subcommittee_index=0&beacon_block_root=" + (common.Hash{1}).Hex()
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
}

func TestUnknownSyncCommitteeRewardKey(t *testing.T) {
	db, blocks, _, _, _, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	slot := blocks[len(blocks)-1].Block.Slot
	fcu.FinalizedSlotVal = slot + 1
	key := base_encoding.Encode64ToBytes4(h.beaconChainCfg.RoundSlotToSyncCommitteePeriod(slot))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.CurrentSyncCommittee, key, solid.NewSyncCommittee().Bytes())
	}))
	path := "/eth/v1/beacon/rewards/sync_committee/" + strconv.FormatUint(slot, 10)
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`["0"]`)))
	require.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "unknown sync committee public key")
}
