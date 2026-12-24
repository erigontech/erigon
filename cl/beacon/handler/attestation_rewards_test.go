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
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/transition/impl/eth2/statechange"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

const leakFinalizedEpoch = 253

type phase0Validator struct {
	eligible, source, target, head bool
	baseReward                     int64
	total                          int64
	inclusionDelay                 int64
}

func phase0Transition(t *testing.T, finalizedEpoch uint64) []phase0Validator {
	_, _, st := tests.GetPhase0Random()
	cfg := st.BeaconConfig()
	st.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: finalizedEpoch})
	proposerRewards := make([]int64, st.ValidatorLength())
	validators := make([]phase0Validator, st.ValidatorLength())
	eligible := state.EligibleValidatorsIndicies(st)
	for _, i := range eligible {
		validators[i].eligible = true
	}
	for i := range validators {
		v := &validators[i]
		balance, err := st.ValidatorBalance(i)
		require.NoError(t, err)
		v.total = -int64(balance)
		baseReward, err := st.BaseReward(uint64(i))
		require.NoError(t, err)
		v.baseReward = int64(baseReward)

		validator, err := st.ValidatorForValidatorIndex(i)
		require.NoError(t, err)
		if validator.Slashed() {
			continue
		}
		v.source, err = st.ValidatorIsPreviousMatchingSourceAttester(i)
		require.NoError(t, err)
		v.target, err = st.ValidatorIsPreviousMatchingTargetAttester(i)
		require.NoError(t, err)
		v.head, err = st.ValidatorIsPreviousMatchingHeadAttester(i)
		require.NoError(t, err)
		if !v.source {
			continue
		}
		attestation, err := st.ValidatorMinPreviousInclusionDelayAttestation(i)
		require.NoError(t, err)
		proposerReward := baseReward / cfg.ProposerRewardQuotient
		proposerRewards[attestation.ProposerIndex] += int64(proposerReward)
		v.inclusionDelay = int64((baseReward - proposerReward) / attestation.InclusionDelay)
	}
	require.NoError(t, statechange.ProcessRewardsAndPenalties(st, eligible, nil))
	for i := range validators {
		balance, err := st.ValidatorBalance(i)
		require.NoError(t, err)
		validators[i].total += int64(balance) - proposerRewards[i]
	}
	return validators
}

func writeFinalizedCheckpoint(t *testing.T, db kv.RwDB, cfg *clparams.BeaconChainConfig, fromSlot, toSlot, finalizedEpoch uint64) {
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		epochData, err := state_accessors.ReadEpochData(tx.GetOne, fromSlot, cfg)
		if err != nil {
			return err
		}
		epochData.FinalizedCheckpoint = solid.Checkpoint{Epoch: finalizedEpoch}
		var buf bytes.Buffer
		if err := epochData.Serialize(&buf); err != nil {
			return err
		}
		return tx.Put(kv.EpochData, base_encoding.Encode64ToBytes4(toSlot), buf.Bytes())
	}))
}

func postAntiquatedAttestationRewards(t *testing.T, version clparams.StateVersion, startFinalized, endFinalized uint64) *httptest.ResponseRecorder {
	db, blocks, _, _, _, h, _, _, fcu, _ := setupTestingHandler(t, version, log.New(), true)
	var err error
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	fcu.FinalizedSlotVal = math.MaxUint64

	headEpoch := fcu.HeadSlotVal / h.beaconChainCfg.SlotsPerEpoch
	startSlot := headEpoch * h.beaconChainCfg.SlotsPerEpoch
	if endFinalized != 0 {
		writeFinalizedCheckpoint(t, db, h.beaconChainCfg, startSlot, startSlot+h.beaconChainCfg.SlotsPerEpoch, endFinalized)
	}
	if startFinalized != 0 {
		writeFinalizedCheckpoint(t, db, h.beaconChainCfg, startSlot, startSlot, startFinalized)
	} else {
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return tx.Delete(kv.EpochData, base_encoding.Encode64ToBytes4(startSlot))
		}))
	}

	return postAttestationRewards(t, h, headEpoch-1)
}

func postAttestationRewards(t *testing.T, h *ApiHandler, epoch uint64) *httptest.ResponseRecorder {
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/beacon/rewards/attestations/"+strconv.FormatUint(epoch, 10), nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestAttestationRewardsPhase0(t *testing.T) {
	_, _, postState := tests.GetPhase0Random()
	finalized := postState.FinalizedCheckpoint().Epoch
	cfg := postState.BeaconConfig()

	for _, tc := range []struct {
		name           string
		startFinalized uint64
		endFinalized   uint64
		leak           bool
	}{
		{name: "leak", startFinalized: finalized, endFinalized: leakFinalizedEpoch, leak: true},
		{name: "epoch end stops the leak", startFinalized: leakFinalizedEpoch, endFinalized: finalized},
		{name: "finality delay at the limit", startFinalized: leakFinalizedEpoch, endFinalized: state.PreviousEpoch(postState) - cfg.MinEpochsToInactivityPenalty},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := phase0Transition(t, tc.endFinalized)
			w := postAntiquatedAttestationRewards(t, clparams.Phase0Version, tc.startFinalized, tc.endFinalized)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			var response struct {
				Data attestationsRewardsResponse `json:"data"`
			}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
			require.Len(t, response.Data.TotalRewards, len(want))
			require.Len(t, response.Data.IdealRewards, len(want))

			for i, v := range want {
				total, ideal := response.Data.TotalRewards[i], response.Data.IdealRewards[i]
				require.NotNil(t, total.InclusionDelay)
				require.NotNil(t, ideal.InclusionDelay)

				vote := func(attested bool, idealValue int64) int64 {
					switch {
					case !v.eligible:
						return 0
					case attested:
						return idealValue
					}
					return -v.baseReward
				}
				require.Equal(t, vote(v.source, ideal.Source), total.Source, "validator %d source", i)
				require.Equal(t, vote(v.target, ideal.Target), total.Target, "validator %d target", i)
				require.Equal(t, vote(v.head, ideal.Head), total.Head, "validator %d head", i)

				var idealInclusionDelay, idealInactivity int64
				if v.eligible {
					proposerReward := v.baseReward / int64(cfg.ProposerRewardQuotient)
					idealInclusionDelay = v.baseReward - proposerReward
					if tc.leak {
						idealInactivity = -(int64(cfg.BaseRewardsPerEpoch)*v.baseReward - proposerReward)
					}
				}
				require.Equal(t, idealInclusionDelay, *ideal.InclusionDelay, "validator %d ideal inclusion delay", i)
				require.Equal(t, idealInactivity, ideal.Inactivity, "validator %d ideal inactivity", i)
				require.Equal(t, v.inclusionDelay, *total.InclusionDelay, "validator %d inclusion delay", i)
				if !tc.leak {
					require.Zero(t, total.Inactivity, "validator %d inactivity", i)
				}
				require.Equal(t, v.total, total.Source+total.Target+total.Head+*total.InclusionDelay+total.Inactivity, "validator %d sum", i)
			}
		})
	}

	t.Run("epoch end not processed", func(t *testing.T) {
		w := postAntiquatedAttestationRewards(t, clparams.Phase0Version, finalized, 0)
		require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	})
	t.Run("epoch start missing", func(t *testing.T) {
		w := postAntiquatedAttestationRewards(t, clparams.Phase0Version, 0, finalized)
		require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	})
}

func replayedPreviousParticipation(t *testing.T) *solid.ParticipationBitList {
	db, blocks, _, _, _, h, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.New(), true)
	var previous *solid.ParticipationBitList
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		snRoTx := h.caplinStateSnapshots.View()
		defer snRoTx.Close()
		var err error
		_, previous, err = h.stateReader.ReadParticipations(tx, state_accessors.GetValFnTxAndSnapshot(tx, snRoTx), blocks[len(blocks)-1].Block.Slot)
		return err
	}))
	return previous
}

func altairTransition(t *testing.T, finalizedEpoch uint64, previousParticipation *solid.ParticipationBitList) []int64 {
	_, _, st := tests.GetElectraRandom()
	if previousParticipation != nil {
		st.SetPreviousEpochParticipation(previousParticipation)
	}
	st.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: finalizedEpoch})
	deltas := make([]int64, st.ValidatorLength())
	for i := range deltas {
		balance, err := st.ValidatorBalance(i)
		require.NoError(t, err)
		deltas[i] = -int64(balance)
	}
	eligible, participation := state.EligibleValidatorsAndParticipation(st)
	require.NoError(t, statechange.ProcessInactivityScores(st, eligible, participation))
	require.NoError(t, statechange.ProcessRewardsAndPenalties(st, eligible, participation))
	for i := range deltas {
		balance, err := st.ValidatorBalance(i)
		require.NoError(t, err)
		deltas[i] += int64(balance)
	}
	return deltas
}

func requireAttestationRewards(t *testing.T, w *httptest.ResponseRecorder, want []int64) {
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var response struct {
		Data attestationsRewardsResponse `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
	require.Len(t, response.Data.TotalRewards, len(want))
	for i, total := range response.Data.TotalRewards {
		require.Equal(t, want[i], total.Source+total.Target+total.Head+total.Inactivity, "validator %d: %+v", i, total)
	}
}

func TestAttestationRewardsAltair(t *testing.T) {
	_, _, postState := tests.GetElectraRandom()
	finalized := postState.FinalizedCheckpoint().Epoch

	for _, tc := range []struct {
		name           string
		startFinalized uint64
		endFinalized   uint64
	}{
		{name: "leak", startFinalized: leakFinalizedEpoch, endFinalized: leakFinalizedEpoch},
		{name: "epoch end stops the leak", startFinalized: leakFinalizedEpoch, endFinalized: finalized},
		{name: "epoch end starts the leak", startFinalized: finalized, endFinalized: leakFinalizedEpoch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := postAntiquatedAttestationRewards(t, clparams.ElectraVersion, tc.startFinalized, tc.endFinalized)
			requireAttestationRewards(t, w, altairTransition(t, tc.endFinalized, replayedPreviousParticipation(t)))
		})
	}

	t.Run("epoch end not processed", func(t *testing.T) {
		w := postAntiquatedAttestationRewards(t, clparams.ElectraVersion, finalized, 0)
		require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	})
}

type headStateForkChoice struct {
	*mock_services.ForkChoiceStorageMock
	st *state.CachingBeaconState
}

func (f headStateForkChoice) GetInactivitiesScores(common.Hash) (solid.Uint64ListSSZ, error) {
	return f.st.InactivityScores(), nil
}

func (f headStateForkChoice) GetPreviousParticipationIndicies(common.Hash) (*solid.ParticipationBitList, error) {
	return f.st.PreviousEpochParticipation(), nil
}

func (f headStateForkChoice) GetValidatorSet(common.Hash) (*solid.ValidatorSet, error) {
	return f.st.ValidatorSet(), nil
}

func TestAttestationRewardsAltairForkChoice(t *testing.T) {
	_, _, postState := tests.GetElectraRandom()
	finalized := postState.FinalizedCheckpoint().Epoch

	for _, tc := range []struct {
		name          string
		headFinalized uint64
		nextBlocks    []uint64
		want          uint64
	}{
		{name: "next epoch block stops the leak", headFinalized: leakFinalizedEpoch, nextBlocks: []uint64{finalized}, want: finalized},
		{name: "next epoch block starts the leak", headFinalized: finalized, nextBlocks: []uint64{leakFinalizedEpoch}, want: leakFinalizedEpoch},
		{name: "first block of the next epoch decides", headFinalized: leakFinalizedEpoch, nextBlocks: []uint64{finalized, leakFinalizedEpoch}, want: finalized},
		{name: "no next epoch block", headFinalized: leakFinalizedEpoch, want: leakFinalizedEpoch},
		{name: "next epoch block without checkpoint", headFinalized: leakFinalizedEpoch, nextBlocks: []uint64{0}, want: leakFinalizedEpoch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, blocks, _, _, st, h, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.New(), true)
			head := blocks[len(blocks)-1].Block
			headRoot, err := head.HashSSZ()
			require.NoError(t, err)
			setCheckpoint := func(root common.Hash, epoch uint64) {
				checkpoint := solid.Checkpoint{Epoch: epoch}
				fcu.GetFinalityCheckpointsVal[root] = [3]solid.Checkpoint{checkpoint, checkpoint, checkpoint}
			}
			setCheckpoint(headRoot, tc.headFinalized)
			fcu.HeadVal, fcu.HeadSlotVal = headRoot, head.Slot
			slotsPerEpoch := h.beaconChainCfg.SlotsPerEpoch
			headEpoch := head.Slot / slotsPerEpoch
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				for i, epoch := range tc.nextBlocks {
					root := common.Hash{byte(i + 1)}
					if epoch != 0 {
						setCheckpoint(root, epoch)
					}
					if err := beacon_indicies.MarkRootCanonical(tx, (headEpoch+1)*slotsPerEpoch+1+uint64(i), root); err != nil {
						return err
					}
				}
				return nil
			}))
			h.forkchoiceStore = headStateForkChoice{ForkChoiceStorageMock: fcu, st: st}

			requireAttestationRewards(t, postAttestationRewards(t, h, headEpoch-1), altairTransition(t, tc.want, nil))
		})
	}
}
