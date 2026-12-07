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

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common/log/v3"
)

type acceptingCommitteeSub struct{}

func (acceptingCommitteeSub) AddAttestationSubscription(context.Context, *cltypes.BeaconCommitteeSubscription) error {
	return nil
}

func TestValidatorObjectListEndpointsLimitBody(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	body := strings.Repeat(" ", maxValidatorObjectListRequestSize) + "[]"
	for name, serve := range map[string]http.HandlerFunc{
		"beacon_committee_subscriptions": handler.PostEthV1ValidatorBeaconCommitteeSubscription,
		"prepare_beacon_proposer":        handler.PostEthV1ValidatorPrepareBeaconProposal,
		"register_validator":             beaconhttp.HandleEndpointFunc(handler.PostEthV1BuilderRegisterValidator),
	} {
		t.Run(name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			serve(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body)))
			require.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			require.Contains(t, recorder.Body.String(), "request body too large")
		})
	}
}

func TestValidatorRequestsAttachOnlyRegistryValidators(t *testing.T) {
	for name, endpoint := range map[string]struct {
		serve func(*ApiHandler) http.HandlerFunc
		item  string
	}{
		"beacon_committee_subscriptions": {
			func(a *ApiHandler) http.HandlerFunc { return a.PostEthV1ValidatorBeaconCommitteeSubscription },
			`{"validator_index":"%d","committee_index":"0","committees_at_slot":"1","slot":"0","is_aggregator":false}`,
		},
		"sync_committee_subscriptions": {
			func(a *ApiHandler) http.HandlerFunc { return a.PostEthV1ValidatorSyncCommitteeSubscriptions },
			`{"validator_index":"%d","sync_committee_indices":[],"until_epoch":"0"}`,
		},
		"prepare_beacon_proposer": {
			func(a *ApiHandler) http.HandlerFunc { return a.PostEthV1ValidatorPrepareBeaconProposal },
			`{"validator_index":"%d","fee_recipient":"0x00000000000000000000000000000000000000aa"}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, _, _, _, postState, handler, _, _, _, vp := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
			handler.committeeSub = acceptingCommitteeSub{}
			known, unknown := uint64(postState.ValidatorLength()-1), uint64(postState.ValidatorLength())
			post := func(indices ...uint64) {
				items := make([]string, len(indices))
				for i, index := range indices {
					items[i] = fmt.Sprintf(endpoint.item, index)
				}
				recorder := httptest.NewRecorder()
				endpoint.serve(handler)(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/",
					strings.NewReader("["+strings.Join(items, ",")+"]")))
				require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			}

			post(known, unknown, 1<<62)
			require.True(t, vp.HasAttachedValidator(known))
			require.False(t, vp.HasAttachedValidator(unknown), "an index past the validator registry was attached")
			require.False(t, vp.HasAttachedValidator(1<<62), "an index past the validator registry was attached")
			_, registered := vp.GetFeeRecipient(unknown)
			require.False(t, registered, "an index past the validator registry got a fee recipient")

			handler.syncedData.UnsetHeadState()
			post(known - 1)
			require.False(t, vp.HasAttachedValidator(known-1), "an index was attached with no head state to check it against")
		})
	}
}
