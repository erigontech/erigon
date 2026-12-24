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
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition/impl/eth2/statechange"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

const leakFinalizedEpoch = 253

type phase0AttesterDelta struct {
	total          int64
	inclusionDelay int64
}

func phase0TransitionDeltas(t *testing.T, leak bool) []phase0AttesterDelta {
	_, _, st := tests.GetPhase0Random()
	cfg := st.BeaconConfig()
	proposerRewards := make([]int64, st.ValidatorLength())
	deltas := make([]phase0AttesterDelta, st.ValidatorLength())
	for i := range deltas {
		balance, err := st.ValidatorBalance(i)
		require.NoError(t, err)
		deltas[i].total = -int64(balance)

		validator, err := st.ValidatorForValidatorIndex(i)
		require.NoError(t, err)
		source, err := st.ValidatorIsPreviousMatchingSourceAttester(i)
		require.NoError(t, err)
		if validator.Slashed() || !source {
			continue
		}
		attestation, err := st.ValidatorMinPreviousInclusionDelayAttestation(i)
		require.NoError(t, err)
		baseReward, err := st.BaseReward(uint64(i))
		require.NoError(t, err)
		proposerReward := baseReward / cfg.ProposerRewardQuotient
		proposerRewards[attestation.ProposerIndex] += int64(proposerReward)
		deltas[i].inclusionDelay = int64((baseReward - proposerReward) / attestation.InclusionDelay)
	}
	if leak {
		st.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: leakFinalizedEpoch})
	}
	require.NoError(t, statechange.ProcessRewardsAndPenalties(st, state.EligibleValidatorsIndicies(st), nil))
	for i := range deltas {
		balance, err := st.ValidatorBalance(i)
		require.NoError(t, err)
		deltas[i].total += int64(balance) - proposerRewards[i]
	}
	return deltas
}

func requestPhase0AttestationRewards(t *testing.T, leak bool) attestationsRewardsResponse {
	db, blocks, _, _, _, h, _, _, fcu, _ := setupTestingHandler(t, clparams.Phase0Version, log.New(), true)
	var err error
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	fcu.FinalizedSlotVal = math.MaxUint64

	epoch := fcu.HeadSlotVal/h.beaconChainCfg.SlotsPerEpoch - 1
	if leak {
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			slot := (epoch + 1) * h.beaconChainCfg.SlotsPerEpoch
			epochData, err := state_accessors.ReadEpochData(tx.GetOne, slot, h.beaconChainCfg)
			if err != nil {
				return err
			}
			epochData.FinalizedCheckpoint = solid.Checkpoint{Epoch: leakFinalizedEpoch}
			var buf bytes.Buffer
			if err := epochData.Serialize(&buf); err != nil {
				return err
			}
			return tx.Put(kv.EpochData, base_encoding.Encode64ToBytes4(slot), buf.Bytes())
		}))
	}
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/rewards/attestations/"+strconv.FormatUint(epoch, 10), nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var response struct {
		Data attestationsRewardsResponse `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
	return response.Data
}

func TestAttestationRewardsPhase0MatchingFlags(t *testing.T) {
	want := phase0TransitionDeltas(t, false)
	got := requestPhase0AttestationRewards(t, false).TotalRewards
	require.Len(t, got, len(want))
	for i, reward := range got {
		require.Equal(t, want[i].total-want[i].inclusionDelay, reward.Source+reward.Target+reward.Head+reward.Inactivity,
			"validator %d: source %d, target %d, head %d, inactivity %d", i, reward.Source, reward.Target, reward.Head, reward.Inactivity)
	}
}

func TestAttestationRewardsPhase0InclusionDelay(t *testing.T) {
	want := phase0TransitionDeltas(t, false)
	got := requestPhase0AttestationRewards(t, false)
	require.Len(t, got.TotalRewards, len(want))
	require.Len(t, got.IdealRewards, len(want))
	_, _, st := tests.GetPhase0Random()
	eligible := state.EligibleValidatorsIndicies(st)
	require.Less(t, len(eligible), len(want))
	for i, reward := range got.TotalRewards {
		require.NotNil(t, reward.InclusionDelay)
		require.Equal(t, want[i].inclusionDelay, *reward.InclusionDelay, "validator %d", i)
		require.Equal(t, want[i].total, reward.Source+reward.Target+reward.Head+*reward.InclusionDelay+reward.Inactivity, "validator %d", i)

		baseReward, err := st.BaseReward(uint64(i))
		require.NoError(t, err)
		require.NotNil(t, got.IdealRewards[i].InclusionDelay)
		var ideal int64
		if slices.Contains(eligible, uint64(i)) {
			ideal = int64(baseReward - baseReward/st.BeaconConfig().ProposerRewardQuotient)
		}
		require.Equal(t, ideal, *got.IdealRewards[i].InclusionDelay, "validator %d", i)
	}
}

func TestAttestationRewardsPhase0InactivityLeak(t *testing.T) {
	want := phase0TransitionDeltas(t, true)
	got := requestPhase0AttestationRewards(t, true).TotalRewards
	require.Len(t, got, len(want))
	for i, reward := range got {
		require.NotNil(t, reward.InclusionDelay)
		require.Equal(t, want[i].total, reward.Source+reward.Target+reward.Head+*reward.InclusionDelay+reward.Inactivity,
			"validator %d: inactivity %d", i, reward.Inactivity)
	}
}
