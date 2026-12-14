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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

type failingIndexLookup struct{ synced_data.SyncedData }

func (failingIndexLookup) ValidatorIndexByPublicKey(common.Bytes48) (uint64, bool, error) {
	return 0, false, synced_data.ErrNotSynced
}

func TestSyncCommitteeReadersKeepLookupError(t *testing.T) {
	t.Run("rewards", func(t *testing.T) {
		h, headRoot := setupSyncCommitteeRewards(t, nil)
		h.syncedData = failingIndexLookup{h.syncedData}

		rec := syncCommitteeRewardsRequest(t, h, headRoot)

		require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	})
	t.Run("states", func(t *testing.T) {
		_, blocks, _, _, postState, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
		postRoot, err := postState.HashSSZ()
		require.NoError(t, err)
		fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
		require.NoError(t, err)
		fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
		fcu.GetSyncCommitteesVal[fcu.HeadSlotVal] = [2]*solid.SyncCommittee{postState.CurrentSyncCommittee().Copy(), postState.NextSyncCommittee().Copy()}
		h.syncedData = failingIndexLookup{h.syncedData}

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/states/0x"+common.Bytes2Hex(postRoot[:])+"/sync_committees", nil)
		rec := httptest.NewRecorder()
		h.mux.ServeHTTP(rec, req)

		require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
	})
	t.Run("duties", func(t *testing.T) {
		h := setupSyncDutiesWithMixedCommittee(t)
		h.syncedData = failingIndexLookup{h.syncedData}

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/duties/sync/0", strings.NewReader(`["0"]`))
		rec := httptest.NewRecorder()
		h.mux.ServeHTTP(rec, req)

		require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	})
}
