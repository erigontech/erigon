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
	"io"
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

func spaces(n int) io.Reader { return io.LimitReader(publishingPadding{}, int64(n)) }

func TestValidatorObjectListEndpointsLimitBody(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	for name, endpoint := range map[string]struct {
		serve     http.HandlerFunc
		limit     int
		emptyCode int
		emptyBody string
	}{
		"beacon_committee_subscriptions": {handler.PostEthV1ValidatorBeaconCommitteeSubscription, 8 << 20, http.StatusBadRequest, "empty request"},
		"prepare_beacon_proposer":        {handler.PostEthV1ValidatorPrepareBeaconProposal, 8 << 20, http.StatusOK, ""},
		"register_validator":             {beaconhttp.HandleEndpointFunc(handler.PostEthV1BuilderRegisterValidator), 64 << 20, http.StatusBadRequest, "empty request"},
	} {
		t.Run(name+"/unsupported media", func(t *testing.T) {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader("[]"))
			r.Header.Set("Content-Type", "application/octet-stream")
			w := httptest.NewRecorder()
			endpoint.serve(w, r)
			require.Equal(t, http.StatusUnsupportedMediaType, w.Code)
			require.JSONEq(t, `{"code":415,"message":"expected application/json"}`, w.Body.String())
		})
		for i, body := range []struct {
			prefix string
			spaces int
			suffix string
		}{
			{spaces: endpoint.limit - 2, suffix: "[]"},
			{spaces: endpoint.limit - 1, suffix: "[]"},
			{prefix: "[]", spaces: endpoint.limit - 1},
			{prefix: "[]garbage"},
		} {
			t.Run(fmt.Sprintf("%s/%d", name, i), func(t *testing.T) {
				recorder := httptest.NewRecorder()
				reader := io.MultiReader(strings.NewReader(body.prefix), spaces(body.spaces), strings.NewReader(body.suffix))
				endpoint.serve(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", reader))
				switch {
				case body.prefix == "[]garbage":
					require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
					require.Contains(t, recorder.Body.String(), "after top-level value")
				case body.spaces+len("[]") <= endpoint.limit:
					require.Equal(t, endpoint.emptyCode, recorder.Code, recorder.Body.String())
					require.Contains(t, recorder.Body.String(), endpoint.emptyBody)
				default:
					require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
					require.Contains(t, recorder.Body.String(), "request body too large")
				}
			})
		}
	}
}

func TestValidatorRequestsAttachOnlyRegistryValidators(t *testing.T) {
	for name, item := range map[string]string{
		"beacon_committee_subscriptions": `{"validator_index":"%d","committee_index":"0","committees_at_slot":"1","slot":"0","is_aggregator":false}`,
		"sync_committee_subscriptions":   `{"validator_index":"%d","sync_committee_indices":["0"],"until_epoch":"1000000000"}`,
		"prepare_beacon_proposer":        `{"validator_index":"%d","fee_recipient":"0x00000000000000000000000000000000000000aa"}`,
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
			post := func(indices ...uint64) {
				items := make([]string, len(indices))
				for i, index := range indices {
					items[i] = fmt.Sprintf(item, index)
				}
				recorder := httptest.NewRecorder()
				handler.mux.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/"+name,
					strings.NewReader("["+strings.Join(items, ",")+"]")))
				require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			}

			post(known, unknown, 1<<62)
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
			post(known - 1)
			require.ElementsMatch(t, []uint64{known}, vp.GetValidators(), "an index was attached with no head state to check it against")
		})
	}
}
