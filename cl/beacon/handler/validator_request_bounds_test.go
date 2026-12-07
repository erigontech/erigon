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
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	gossip_mock "github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	"github.com/erigontech/erigon/common/log/v3"
)

type recordingCommitteeSub struct{ validators []uint64 }

func (s *recordingCommitteeSub) AddAttestationSubscription(_ context.Context, p *cltypes.BeaconCommitteeSubscription) error {
	s.validators = append(s.validators, p.ValidatorIndex)
	return nil
}

func TestValidatorObjectListEndpointsLimitBody(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	const limit = 8 << 20
	for name, serve := range map[string]http.HandlerFunc{
		"beacon_committee_subscriptions": handler.PostEthV1ValidatorBeaconCommitteeSubscription,
		"prepare_beacon_proposer":        handler.PostEthV1ValidatorPrepareBeaconProposal,
		"register_validator":             beaconhttp.HandleEndpointFunc(handler.PostEthV1BuilderRegisterValidator),
	} {
		for body, tooLarge := range map[string]bool{
			strings.Repeat(" ", limit-2) + "[]": false,
			strings.Repeat(" ", limit-1) + "[]": true,
			"[]" + strings.Repeat(" ", limit-1): true,
		} {
			t.Run(fmt.Sprintf("%s/%d/%v", name, len(body), strings.HasPrefix(body, "[")), func(t *testing.T) {
				recorder := httptest.NewRecorder()
				serve(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body)))
				if !tooLarge {
					require.NotContains(t, recorder.Body.String(), "request body too large")
					return
				}
				require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
				require.Contains(t, recorder.Body.String(), "request body too large")
			})
		}
	}
}

func TestValidatorRequestsAttachOnlyRegistryValidators(t *testing.T) {
	for name, endpoint := range map[string]struct {
		serve        func(*ApiHandler) http.HandlerFunc
		item         string
		subscribes   bool
		statusNoHead int
	}{
		"beacon_committee_subscriptions": {
			func(a *ApiHandler) http.HandlerFunc { return a.PostEthV1ValidatorBeaconCommitteeSubscription },
			`{"validator_index":"%d","committee_index":"0","committees_at_slot":"1","slot":"0","is_aggregator":false}`,
			true, http.StatusOK,
		},
		"sync_committee_subscriptions": {
			func(a *ApiHandler) http.HandlerFunc { return a.PostEthV1ValidatorSyncCommitteeSubscriptions },
			`{"validator_index":"%d","sync_committee_indices":["0"],"until_epoch":"1000000000"}`,
			true, http.StatusOK,
		},
		"prepare_beacon_proposer": {
			func(a *ApiHandler) http.HandlerFunc { return a.PostEthV1ValidatorPrepareBeaconProposal },
			`{"validator_index":"%d","fee_recipient":"0x00000000000000000000000000000000000000aa"}`,
			false, http.StatusServiceUnavailable,
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, _, _, _, postState, handler, _, _, _, vp := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			committeeSub := &recordingCommitteeSub{}
			handler.committeeSub = committeeSub
			gossipManager := gossip_mock.NewMockGossip(gomock.NewController(t))
			gossipSubscriptions := 0
			gossipManager.EXPECT().SubscribeWithExpiry(gomock.Any(), gomock.Any()).DoAndReturn(func(string, time.Time) error {
				gossipSubscriptions++
				return nil
			}).AnyTimes()
			handler.gossipManager = gossipManager
			known, unknown := uint64(postState.ValidatorLength()-1), uint64(postState.ValidatorLength())
			post := func(wantStatus int, indices ...uint64) {
				items := make([]string, len(indices))
				for i, index := range indices {
					items[i] = fmt.Sprintf(endpoint.item, index)
				}
				recorder := httptest.NewRecorder()
				endpoint.serve(handler)(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/",
					strings.NewReader("["+strings.Join(items, ",")+"]")))
				require.Equal(t, wantStatus, recorder.Code, recorder.Body.String())
			}

			post(http.StatusOK, known, unknown, 1<<62)
			require.True(t, vp.HasAttachedValidator(known))
			require.False(t, vp.HasAttachedValidator(unknown), "an index past the validator registry was attached")
			require.False(t, vp.HasAttachedValidator(1<<62), "an index past the validator registry was attached")
			_, registered := vp.GetFeeRecipient(unknown)
			require.False(t, registered, "an index past the validator registry got a fee recipient")
			if endpoint.subscribes {
				require.Equal(t, 3, len(committeeSub.validators)+gossipSubscriptions, "a skipped attachment must not skip the subscription")
			}

			handler.syncedData.UnsetHeadState()
			post(endpoint.statusNoHead, known-1)
			require.False(t, vp.HasAttachedValidator(known-1), "an index was attached with no head state to check it against")
		})
	}
}
