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
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

func TestMissingActiveIndiciesAreNotCached(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.ElectraVersion} {
		t.Run(version.String(), func(t *testing.T) {
			db, blocks, _, _, _, h, _, _, fcu, _ := setupTestingHandler(t, version, log.New(), true)
			head := blocks[len(blocks)-1].Block
			headRoot, err := head.HashSSZ()
			require.NoError(t, err)
			fcu.HeadVal, fcu.HeadSlotVal, fcu.FinalizedSlotVal = headRoot, head.Slot, math.MaxUint64

			slotsPerEpoch := h.beaconChainCfg.SlotsPerEpoch
			headEpoch := head.Slot / slotsPerEpoch
			epoch := headEpoch - 1
			writeFinalizedCheckpoint(t, db, h.beaconChainCfg, headEpoch*slotsPerEpoch, (headEpoch+1)*slotsPerEpoch, epoch-1)

			requireStatus := func(want int) {
				for _, r := range []struct{ method, path string }{
					{http.MethodGet, fmt.Sprintf("/eth/v1/beacon/states/%d/committees?epoch=%d", head.Slot, epoch)},
					{http.MethodPost, fmt.Sprintf("/eth/v1/beacon/rewards/attestations/%d", epoch)},
				} {
					w := httptest.NewRecorder()
					h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), r.method, r.path, http.NoBody))
					require.Equal(t, want, w.Code, "%s: %.200s", r.path, w.Body)
				}
			}

			firstOfHeadEpoch := slices.IndexFunc(blocks, func(b *cltypes.SignedBeaconBlock) bool { return b.Block.Slot >= headEpoch*slotsPerEpoch })
			var headParticipation *solid.ParticipationBitList
			if version >= clparams.AltairVersion {
				require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
					headParticipation, err = h.obtainCurrentEpochParticipationFromEpoch(tx, headEpoch, head.Slot)
					return err
				}))
			}

			key := base_encoding.Encode64ToBytes4(epoch * slotsPerEpoch)
			var activeIndicies []byte
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				row, err := tx.GetOne(kv.ActiveValidatorIndicies, key)
				activeIndicies = slices.Clone(row)
				require.NoError(t, err)
				require.NotEmpty(t, activeIndicies)
				return tx.Delete(kv.ActiveValidatorIndicies, key)
			}))
			requireStatus(http.StatusNotFound)
			if version >= clparams.AltairVersion {
				require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
					_, err := h.readHistoricalState(t.Context(), tx, head.Slot)
					requireNotFoundError(t, err)
					_, err = h.obtainCurrentEpochParticipationFromEpoch(tx, epoch, blocks[firstOfHeadEpoch-1].Block.Slot)
					requireNotFoundError(t, err)
					participation, err := h.obtainCurrentEpochParticipationFromEpoch(tx, headEpoch, head.Slot)
					require.NoError(t, err)
					require.Equal(t, headParticipation.Bytes(), participation.Bytes())
					return nil
				}))
			}

			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				return tx.Put(kv.ActiveValidatorIndicies, key, activeIndicies)
			}))
			requireStatus(http.StatusOK)
		})
	}
}

func requireNotFoundError(t *testing.T, err error) {
	var endpointErr *beaconhttp.EndpointError
	require.ErrorAs(t, err, &endpointErr)
	require.Equal(t, http.StatusNotFound, endpointErr.Code)
}

func TestMissingHistoryError(t *testing.T) {
	requireNotFoundError(t, missingHistoryError(fmt.Errorf("%w at slot 1", historical_states_reader.ErrRandaoMixUnavailable)))
	requireNotFoundError(t, missingHistoryError(fmt.Errorf("%w at slot 1", historical_states_reader.ErrActiveIndiciesUnavailable)))
	other := errors.New("read failed")
	require.Equal(t, other, missingHistoryError(other))
}
