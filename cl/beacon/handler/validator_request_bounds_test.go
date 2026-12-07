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
	"github.com/erigontech/erigon/cl/gossip"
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
	pad := strings.Repeat(" ", limit-1)
	bodies := []string{pad[1:] + "[]", pad + "[]", "[]" + pad}
	for name, serve := range map[string]http.HandlerFunc{
		"beacon_committee_subscriptions": handler.PostEthV1ValidatorBeaconCommitteeSubscription,
		"prepare_beacon_proposer":        handler.PostEthV1ValidatorPrepareBeaconProposal,
		"register_validator":             beaconhttp.HandleEndpointFunc(handler.PostEthV1BuilderRegisterValidator),
	} {
		for i, body := range bodies {
			t.Run(fmt.Sprintf("%s/%d", name, i), func(t *testing.T) {
				recorder := httptest.NewRecorder()
				serve(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body)))
				if len(body) <= limit {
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
		item         string
		statusNoHead int
	}{
		"beacon_committee_subscriptions": {
			`{"validator_index":"%d","committee_index":"0","committees_at_slot":"1","slot":"0","is_aggregator":false}`,
			http.StatusOK,
		},
		"sync_committee_subscriptions": {
			`{"validator_index":"%d","sync_committee_indices":["0"],"until_epoch":"1000000000"}`,
			http.StatusOK,
		},
		"prepare_beacon_proposer": {
			`{"validator_index":"%d","fee_recipient":"0x00000000000000000000000000000000000000aa"}`,
			http.StatusServiceUnavailable,
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, _, _, _, postState, handler, _, _, _, vp := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			committeeSub := &recordingCommitteeSub{}
			handler.committeeSub = committeeSub
			gossipManager := gossip_mock.NewMockGossip(gomock.NewController(t))
			var gossipTopics []string
			gossipManager.EXPECT().SubscribeWithExpiry(gomock.Any(), gomock.Any()).DoAndReturn(func(topic string, _ time.Time) error {
				gossipTopics = append(gossipTopics, topic)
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
				handler.mux.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/"+name,
					strings.NewReader("["+strings.Join(items, ",")+"]")))
				require.Equal(t, wantStatus, recorder.Code, recorder.Body.String())
			}

			post(http.StatusOK, known, unknown, 1<<62)
			require.ElementsMatch(t, []uint64{known}, vp.GetValidators(), "only an index inside the validator registry attaches")
			_, registered := vp.GetFeeRecipient(unknown)
			require.False(t, registered, "an index past the validator registry got a fee recipient")
			switch name {
			case "beacon_committee_subscriptions":
				require.Equal(t, []uint64{known, unknown, 1 << 62}, committeeSub.validators, "a skipped attachment must not skip the subscription")
			case "sync_committee_subscriptions":
				topic := gossip.TopicNameSyncCommittee(0)
				require.Equal(t, []string{topic, topic, topic}, gossipTopics, "a skipped attachment must not skip the subscription")
			}

			handler.syncedData.UnsetHeadState()
			post(endpoint.statusNoHead, known-1)
			require.ElementsMatch(t, []uint64{known}, vp.GetValidators(), "an index was attached with no head state to check it against")
		})
	}
}
