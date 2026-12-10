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
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/gossip"
	gossip_mock "github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	"github.com/erigontech/erigon/cl/validator/committee_subscription/mock_services"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

func postBeaconCommitteeSubscription(t *testing.T, handler *ApiHandler) int {
	t.Helper()

	server := httptest.NewServer(handler.mux)
	defer server.Close()

	body, err := json.Marshal([]*cltypes.BeaconCommitteeSubscription{{
		ValidatorIndex:   1,
		CommitteeIndex:   0,
		CommitteesAtSlot: 1,
		Slot:             1,
		IsAggregator:     false,
	}})
	require.NoError(t, err)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		server.URL+"/eth/v1/validator/beacon_committee_subscriptions", bytes.NewBuffer(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")

	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	return resp.StatusCode
}

// The beacon-APIs spec declares 503 CurrentlySyncing for this endpoint, so a node without a head
// state must not report the condition as an internal error.
func TestBeaconCommitteeSubscriptionIsUnavailableWhileSyncing(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	handler.syncedData.UnsetHeadState()

	committeeSub := mock_services.NewMockCommitteeSubscribe(ctrl)
	committeeSub.EXPECT().AddAttestationSubscription(gomock.Any(), gomock.Any()).
		Return(synced_data.ErrNotSynced).AnyTimes()
	handler.committeeSub = committeeSub

	require.Equal(t, http.StatusServiceUnavailable, postBeaconCommitteeSubscription(t, handler))
}

func TestBeaconCommitteeSubscriptionRecordsAttachedValidatorsBeforeSubscribing(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, _, _, _, _, handler, _, _, _, validatorParams := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)

	committeeSub := mock_services.NewMockCommitteeSubscribe(ctrl)
	committeeSub.EXPECT().AddAttestationSubscription(gomock.Any(), gomock.Any()).Return(errors.New("subscription failed"))
	handler.committeeSub = committeeSub
	body, err := json.Marshal([]*cltypes.BeaconCommitteeSubscription{{ValidatorIndex: 7, CommitteesAtSlot: 1}, {ValidatorIndex: 8, CommitteesAtSlot: 1}})
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
		"/eth/v1/validator/beacon_committee_subscriptions", bytes.NewReader(body))

	handler.mux.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusInternalServerError, recorder.Code)
	require.ElementsMatch(t, []uint64{7, 8}, validatorParams.GetValidators())
	_, found := validatorParams.GetFeeRecipient(7)
	require.False(t, found)
}

func TestBeaconCommitteeSubscriptionSucceedsWhenSynced(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)

	committeeSub := mock_services.NewMockCommitteeSubscribe(ctrl)
	committeeSub.EXPECT().AddAttestationSubscription(gomock.Any(), gomock.Any()).
		Return(nil).AnyTimes()
	handler.committeeSub = committeeSub

	require.Equal(t, http.StatusOK, postBeaconCommitteeSubscription(t, handler))
}

// The subnets come from the request, so a syncing node subscribes too, and the endpoint has no 503 response.
func TestSyncCommitteeSubscriptionSucceedsWhileSyncing(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)
	handler.syncedData.UnsetHeadState()
	ctrl := gomock.NewController(t)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	gossipManager.EXPECT().SubscribeWithExpiry(gossip.TopicNameSyncCommittee(0), gomock.Any()).Return(nil).Times(1)
	handler.gossipManager = gossipManager

	// Far enough ahead that the subscription has not expired, without overflowing the slot clock.
	require.Equal(t, http.StatusOK, postSyncCommitteeSubscriptions(t, handler, []ValidatorSyncCommitteeSubscriptionsRequest{{
		ValidatorIndex:        1,
		SyncCommitteeIndicies: []string{"0"},
		UntilEpoch:            1_000_000_000,
	}}))
}

func TestSyncCommitteeSubscriptionRecordsAttachedValidatorWhenExpired(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, validatorParams := setupTestingHandler(t, clparams.Phase0Version, log.Root(), true)

	require.Equal(t, http.StatusOK, postSyncCommitteeSubscriptions(t, handler, []ValidatorSyncCommitteeSubscriptionsRequest{{
		ValidatorIndex:        7,
		SyncCommitteeIndicies: []string{"0"},
	}}))
	require.ElementsMatch(t, []uint64{7}, validatorParams.GetValidators())
	_, found := validatorParams.GetFeeRecipient(7)
	require.False(t, found)
}

func postSyncCommitteeSubscriptions(t *testing.T, handler *ApiHandler, subs []ValidatorSyncCommitteeSubscriptionsRequest) int {
	t.Helper()
	body, err := json.Marshal(subs)
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/sync_committee_subscriptions", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	handler.mux.ServeHTTP(recorder, req)
	return recorder.Code
}

// A validator client subscribes before the period in which its validator joins the committee, so the subnets come
// from the requested committee positions, not from the head state's committee.
func TestSyncCommitteeSubscriptionUsesRequestedIndices(t *testing.T) {
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))
	subcommitteeSize := handler.beaconChainCfg.SyncCommitteeSize / handler.beaconChainCfg.SyncCommitteeSubnetCount
	const untilEpoch = 1_000_000
	expiry := handler.ethClock.GetSlotTime(untilEpoch * handler.beaconChainCfg.SlotsPerEpoch)

	// The head committee puts validator 1 on subnets 0 and 2; request positions on the other two.
	ctrl := gomock.NewController(t)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	for _, subnet := range []int{1, 3} {
		gossipManager.EXPECT().SubscribeWithExpiry(gossip.TopicNameSyncCommittee(subnet), expiry).Return(nil).Times(1)
	}
	handler.gossipManager = gossipManager

	indices := []string{strconv.FormatUint(subcommitteeSize+1, 10), strconv.FormatUint(3*subcommitteeSize, 10), strconv.FormatUint(4*subcommitteeSize-1, 10)}
	require.Equal(t, http.StatusOK, postSyncCommitteeSubscriptions(t, handler, []ValidatorSyncCommitteeSubscriptionsRequest{{
		ValidatorIndex:        1,
		SyncCommitteeIndicies: indices,
		UntilEpoch:            untilEpoch,
	}}))
}

// sync_committee_indices is required; an empty list is a valid request with nothing to subscribe.
func TestSyncCommitteeSubscriptionRequiresIndices(t *testing.T) {
	_, _, _, s, _, handler, _, sd, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))
	ctrl := gomock.NewController(t)
	gossipManager := gossip_mock.NewMockGossip(ctrl)
	gossipManager.EXPECT().SubscribeWithExpiry(gomock.Any(), gomock.Any()).Times(0)
	handler.gossipManager = gossipManager

	require.Equal(t, http.StatusBadRequest, postSyncCommitteeSubscriptions(t, handler, []ValidatorSyncCommitteeSubscriptionsRequest{
		{ValidatorIndex: 1, UntilEpoch: 1_000_000},
	}))
	require.Equal(t, http.StatusOK, postSyncCommitteeSubscriptions(t, handler, []ValidatorSyncCommitteeSubscriptionsRequest{
		{ValidatorIndex: 1, SyncCommitteeIndicies: []string{}, UntilEpoch: 1_000_000},
	}))
}

func TestSyncCommitteeSubscriptionRejectsInvalidIndices(t *testing.T) {
	_, _, _, s, _, handler, _, sd, _, validatorParams := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, sd.OnHeadState(s))
	for _, index := range []string{strconv.FormatUint(handler.beaconChainCfg.SyncCommitteeSize, 10), "x", "-1"} {
		t.Run(index, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			gossipManager := gossip_mock.NewMockGossip(ctrl)
			gossipManager.EXPECT().SubscribeWithExpiry(gomock.Any(), gomock.Any()).Times(0)
			handler.gossipManager = gossipManager

			require.Equal(t, http.StatusBadRequest, postSyncCommitteeSubscriptions(t, handler, []ValidatorSyncCommitteeSubscriptionsRequest{
				{ValidatorIndex: 1, SyncCommitteeIndicies: []string{"0"}, UntilEpoch: 1_000_000},
				{ValidatorIndex: 2, SyncCommitteeIndicies: []string{index}, UntilEpoch: 1_000_000},
			}))
			require.Empty(t, validatorParams.GetValidators())
		})
	}
}

func TestBeaconCommitteeSubscriptionRejectsMissingFields(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{name: "empty element", body: `[{}]`},
		{name: "missing is_aggregator", body: `[{"validator_index":"1","committee_index":"0","committees_at_slot":"1","slot":"1"}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, _, validatorParams := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
			handler.committeeSub = mock_services.NewMockCommitteeSubscribe(gomock.NewController(t))
			recorder := httptest.NewRecorder()
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
				"/eth/v1/validator/beacon_committee_subscriptions", strings.NewReader(tc.body))

			handler.mux.ServeHTTP(recorder, request)

			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			require.Contains(t, recorder.Body.String(), "missing a required field")
			require.Empty(t, validatorParams.GetValidators())
		})
	}
}

func TestBeaconCommitteeSubscriptionRejectsInvalidCommitteeCount(t *testing.T) {
	for _, tc := range []struct {
		name string
		sub  cltypes.BeaconCommitteeSubscription
	}{
		{"zero committees", cltypes.BeaconCommitteeSubscription{ValidatorIndex: 1, CommitteeIndex: 0, CommitteesAtSlot: 0, Slot: 1, IsAggregator: true}},
		{"index at count", cltypes.BeaconCommitteeSubscription{ValidatorIndex: 1, CommitteeIndex: 4, CommitteesAtSlot: 4, Slot: 1, IsAggregator: true}},
		{"index above count", cltypes.BeaconCommitteeSubscription{ValidatorIndex: 1, CommitteeIndex: 5, CommitteesAtSlot: 4, Slot: 1, IsAggregator: true}},
		{"count above max", cltypes.BeaconCommitteeSubscription{ValidatorIndex: 1, CommitteeIndex: 0, CommitteesAtSlot: math.MaxUint64, Slot: 1, IsAggregator: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.Phase0Version, log.Root(), false)
			committeeSub := mock_services.NewMockCommitteeSubscribe(ctrl)
			committeeSub.EXPECT().AddAttestationSubscription(gomock.Any(), gomock.Any()).Times(0)
			handler.committeeSub = committeeSub

			valid := cltypes.BeaconCommitteeSubscription{ValidatorIndex: 2, CommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 1, IsAggregator: true}
			body, err := json.Marshal([]*cltypes.BeaconCommitteeSubscription{&tc.sub, &valid})
			require.NoError(t, err)
			recorder := httptest.NewRecorder()
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
				"/eth/v1/validator/beacon_committee_subscriptions", bytes.NewReader(body))
			handler.mux.ServeHTTP(recorder, request)

			require.Equal(t, http.StatusBadRequest, recorder.Code)
		})
	}
}

// A sync committee contribution for an optimistic block is a 503 at every fork.
func TestGetSyncCommitteeContributionRefusesOptimisticBlock(t *testing.T) {
	optimisticRoot, validRoot := common.Hash{1}, common.Hash{2}
	for _, tc := range []struct {
		name  string
		gloas bool
		root  common.Hash
		code  int
	}{
		{name: "optimistic", root: optimisticRoot, code: http.StatusServiceUnavailable},
		{name: "not optimistic", root: validRoot, code: http.StatusOK},
		{name: "optimistic at a Gloas slot", gloas: true, root: optimisticRoot, code: http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			if tc.gloas {
				cfg := handler.beaconChainCfg
				cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 1, 1, 1, 1, 1
				cfg.InitializeForkSchedule()
			}
			fcu.IsRootOptimisticFn = func(root common.Hash) bool { return root == optimisticRoot }

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet,
				fmt.Sprintf("/eth/v1/validator/sync_committee_contribution?slot=32&subcommittee_index=0&beacon_block_root=%s", tc.root), http.NoBody))

			require.Equal(t, tc.code, recorder.Code, recorder.Body.String())
			if tc.code != http.StatusOK {
				require.Contains(t, recorder.Body.String(), "optimistic")
			}
		})
	}
}
