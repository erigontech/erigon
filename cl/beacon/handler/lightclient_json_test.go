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
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

func TestLightClientHeaderJSONFields(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	root := common.Hash{1}

	preCapella := []string{"beacon"}
	capella := []string{"beacon", "execution", "execution_branch"}
	gloas := []string{"beacon", "execution_block_hash", "execution_branch"}
	for _, c := range []struct {
		version clparams.StateVersion
		fields  []string
	}{
		{clparams.AltairVersion, preCapella},
		{clparams.BellatrixVersion, preCapella},
		{clparams.CapellaVersion, capella},
		{clparams.DenebVersion, capella},
		{clparams.ElectraVersion, capella},
		{clparams.FuluVersion, capella},
		{clparams.GloasVersion, gloas},
	} {
		update := cltypes.NewLightClientUpdate(c.version, handler.beaconChainCfg)
		bootstrap := cltypes.NewLightClientBootstrap(c.version, handler.beaconChainCfg)
		for _, header := range []*cltypes.LightClientHeader{update.AttestedHeader, update.FinalizedHeader, bootstrap.Header} {
			if header.ExecutionPayloadHeader != nil {
				header.ExecutionPayloadHeader.BlockHash = common.Hash{2}
			}
		}
		fcu.NewestLCUpdate = update
		fcu.NewestLCFinalityUpdate = update
		fcu.LCUpdates[0] = update
		fcu.LightClientBootstraps[root] = bootstrap

		for _, route := range []struct {
			path    string
			headers []string
		}{
			{fmt.Sprintf("bootstrap/0x%x", root), []string{"header"}},
			{"finality_update", []string{"attested_header", "finalized_header"}},
			{"optimistic_update", []string{"attested_header"}},
			{"updates?start_period=0&count=1", []string{"attested_header", "finalized_header"}},
		} {
			t.Run(c.version.String()+"/"+route.path, func(t *testing.T) {
				rec := httptest.NewRecorder()
				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/light_client/"+route.path, http.NoBody)
				handler.mux.ServeHTTP(rec, req)
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

				type response struct {
					Data map[string]json.RawMessage `json:"data"`
				}
				var body response
				if route.path == "updates?start_period=0&count=1" {
					var list []response
					require.NoError(t, json.NewDecoder(rec.Body).Decode(&list))
					require.Len(t, list, 1)
					body = list[0]
				} else {
					require.NoError(t, json.NewDecoder(rec.Body).Decode(&body))
				}

				for _, name := range route.headers {
					var header map[string]any
					require.NoError(t, json.Unmarshal(body.Data[name], &header))
					require.Equal(t, c.fields, slices.Sorted(maps.Keys(header)), name)
					if execution, ok := header["execution"].(map[string]any); ok {
						require.Equal(t, common.Hash{2}.Hex(), execution["block_hash"], name)
					}
				}
			})
		}
	}
}
