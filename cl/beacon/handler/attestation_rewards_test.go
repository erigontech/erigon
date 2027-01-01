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
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition/impl/eth2/statechange"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/snapshotsynctest"
)

func leakFinalizedEpoch(st *state.CachingBeaconState) uint64 {
	return state.PreviousEpoch(st) - st.BeaconConfig().MinEpochsToInactivityPenalty - 1
}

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

func postAntiquatedAttestationRewards(t *testing.T, version clparams.StateVersion, startFinalized, endFinalized, finalizedSlot uint64) *httptest.ResponseRecorder {
	db, blocks, _, _, _, h, _, _, fcu, _ := setupTestingHandler(t, version, log.New(), true)
	var err error
	fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	fcu.FinalizedCheckpointVal.Root = fcu.HeadVal
	fcu.FinalizedSlotVal = finalizedSlot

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
	leakFinalized := leakFinalizedEpoch(postState)
	cfg := postState.BeaconConfig()

	for _, tc := range []struct {
		name           string
		startFinalized uint64
		endFinalized   uint64
		leak           bool
	}{
		{name: "leak", startFinalized: finalized, endFinalized: leakFinalized, leak: true},
		{name: "epoch end stops the leak", startFinalized: leakFinalized, endFinalized: finalized},
		{name: "finality delay at the limit", startFinalized: leakFinalized, endFinalized: leakFinalized + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := phase0Transition(t, tc.endFinalized)
			w := postAntiquatedAttestationRewards(t, clparams.Phase0Version, tc.startFinalized, tc.endFinalized, math.MaxUint64)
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
		w := postAntiquatedAttestationRewards(t, clparams.Phase0Version, finalized, 0, math.MaxUint64)
		require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	})
	t.Run("epoch start missing", func(t *testing.T) {
		w := postAntiquatedAttestationRewards(t, clparams.Phase0Version, 0, finalized, math.MaxUint64)
		require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	})
}

func TestAttestationRewardsPhase0VoteFields(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	source := cltypes.ParticipationFlags(0).Add(int(cfg.TimelySourceFlagIndex))
	target := source.Add(int(cfg.TimelyTargetFlagIndex))
	head := target.Add(int(cfg.TimelyHeadFlagIndex))
	votes := []cltypes.ParticipationFlags{source, target, head, 0}

	validators := solid.NewValidatorSet(len(votes))
	participation := solid.NewParticipationBitList(len(votes), len(votes))
	for i, vote := range votes {
		validator := solid.NewValidator()
		validator.SetEffectiveBalance(cfg.MaxEffectiveBalance)
		validator.SetExitEpoch(cfg.FarFutureEpoch)
		validators.Append(validator)
		participation.Set(i, byte(vote))
	}
	activeBalance := uint64(len(votes)) * cfg.MaxEffectiveBalance
	h := &ApiHandler{beaconChainCfg: &cfg}
	response := h.computeAttestationsRewardsForPhase0(validators, 2, activeBalance, participation, []uint64{1, 2, 4, 0}, nil, 10)

	const base, sourceReward, targetReward, headReward, inclusion = 1431087, 1073315, 715543, 357771, 1252202
	reward := func(index, source, target, head, inclusionDelay int64) TotalReward {
		return TotalReward{ValidatorIndex: index, Source: source, Target: target, Head: head, InclusionDelay: &inclusionDelay}
	}
	data := response.Data.(*attestationsRewardsResponse)
	require.Equal(t, []TotalReward{
		reward(0, sourceReward, -base, -base, inclusion),
		reward(1, sourceReward, targetReward, -base, inclusion/2),
		reward(2, sourceReward, targetReward, headReward, inclusion/4),
		reward(3, -base, -base, -base, 0),
	}, data.TotalRewards)
	for _, ideal := range data.IdealRewards {
		require.Equal(t, IdealReward{EffectiveBalance: int64(cfg.MaxEffectiveBalance), Source: sourceReward, Target: targetReward, Head: headReward, InclusionDelay: new(int64(inclusion))}, ideal)
	}
}

func replayedPreviousParticipation(t *testing.T) *solid.ParticipationBitList {
	db, blocks, _, _, _, h, _, _, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.New(), true)
	var previous *solid.ParticipationBitList
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		_, previous, err = h.stateReader.ReadParticipations(tx, tx.GetOne, blocks[len(blocks)-1].Block.Slot)
		return err
	}))
	return previous
}

func altairTransition(t *testing.T, st *state.CachingBeaconState) []int64 {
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
	leakFinalized := leakFinalizedEpoch(postState)
	previousParticipation := replayedPreviousParticipation(t)

	for _, tc := range []struct {
		name           string
		startFinalized uint64
		endFinalized   uint64
	}{
		{name: "epoch end stops the leak", startFinalized: leakFinalized, endFinalized: finalized},
		{name: "epoch end starts the leak", startFinalized: finalized, endFinalized: leakFinalized},
		{name: "finality delay at the limit", startFinalized: leakFinalized, endFinalized: leakFinalized + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, st := tests.GetElectraRandom()
			st.SetPreviousEpochParticipation(previousParticipation)
			st.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: tc.endFinalized})
			w := postAntiquatedAttestationRewards(t, clparams.ElectraVersion, tc.startFinalized, tc.endFinalized, math.MaxUint64)
			requireAttestationRewards(t, w, altairTransition(t, st))
		})
	}

	t.Run("epoch end not processed", func(t *testing.T) {
		w := postAntiquatedAttestationRewards(t, clparams.ElectraVersion, finalized, 0, math.MaxUint64)
		require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	})
}

func TestAttestationRewardsAltairForkChoice(t *testing.T) {
	for _, tc := range []struct {
		name      string
		stopsLeak bool
	}{
		{name: "leak"},
		{name: "epoch end stops the leak", stopsLeak: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, blocks, _, _, st, h, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.New(), true)
			var err error
			fcu.HeadVal, err = blocks[len(blocks)-1].Block.HashSSZ()
			require.NoError(t, err)
			fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
			previousEpoch := state.PreviousEpoch(st)
			leakFinalized := leakFinalizedEpoch(st)
			st.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: leakFinalized})
			st.SetPreviousJustifiedCheckpoint(solid.Checkpoint{Epoch: leakFinalized})
			st.SetCurrentJustifiedCheckpoint(solid.Checkpoint{Epoch: leakFinalized})
			st.SetJustificationBits(cltypes.JustificationBits{})
			if tc.stopsLeak {
				st.SetCurrentJustifiedCheckpoint(solid.Checkpoint{Epoch: previousEpoch})
				st.SetJustificationBits(cltypes.JustificationBits{true})
				st.SetCurrentEpochParticipation(solid.NewParticipationBitList(st.ValidatorLength(), int(h.beaconChainCfg.ValidatorRegistryLimit)))
				for i := range st.ValidatorLength() {
					st.CurrentEpochParticipation().Set(i, byte(cltypes.ParticipationFlags(0).Add(int(h.beaconChainCfg.TimelyTargetFlagIndex))))
					require.NoError(t, st.SetValidatorInactivityScore(i, uint64(i)%(h.beaconChainCfg.InactivityScoreRecoveryRate-h.beaconChainCfg.InactivityScoreBias)))
				}
			}
			fcu.StateAtBlockRootVal[fcu.HeadVal] = st

			end, err := st.Copy()
			require.NoError(t, err)
			require.NoError(t, statechange.ProcessJustificationBitsAndFinality(end, nil))
			require.True(t, state.InactivityLeaking(st))
			require.Equal(t, !tc.stopsLeak, state.InactivityLeaking(end))

			w := postAttestationRewards(t, h, previousEpoch)
			requireAttestationRewards(t, w, altairTransition(t, end))
		})
	}

	t.Run("no state", func(t *testing.T) {
		_, blocks, _, _, _, h, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.New(), true)
		fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
		w := postAttestationRewards(t, h, fcu.HeadSlotVal/h.beaconChainCfg.SlotsPerEpoch-1)
		require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	})
}

func TestAttestationRewardsWithoutCurrentActiveIndices(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.CapellaVersion, clparams.ElectraVersion} {
		t.Run(version.String(), func(t *testing.T) {
			db, blocks, _, _, _, h, _, _, fcu, _ := setupTestingHandler(t, version, log.New(), true)
			head := blocks[len(blocks)-1].Block
			root, err := head.HashSSZ()
			require.NoError(t, err)
			fcu.HeadVal, fcu.HeadSlotVal, fcu.FinalizedSlotVal = root, head.Slot, math.MaxUint64
			slots := h.beaconChainCfg.SlotsPerEpoch
			epoch := head.Slot / slots
			writeFinalizedCheckpoint(t, db, h.beaconChainCfg, epoch*slots, (epoch+1)*slots, epoch-2)
			if version == clparams.ElectraVersion {
				vote := head.Body.Attestations.Get(0).Copy()
				vote.Data.Slot = epoch * slots
				vote.Data.Target.Epoch = epoch
				head.Body.Attestations.Append(vote)
			}
			path := "/eth/v1/beacon/rewards/attestations/" + epochStr(epoch-1)
			status, want := dutiesSpecStatusRequest(t, h, http.MethodPost, path, "")
			require.Equal(t, http.StatusOK, status, want)
			var previousRow []byte
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				row, err := tx.GetOne(kv.ActiveValidatorIndicies, base_encoding.Encode64ToBytes4((epoch-1)*slots))
				if err != nil {
					return err
				}
				previousRow = bytes.Clone(row)
				return tx.Delete(kv.ActiveValidatorIndicies, base_encoding.Encode64ToBytes4(epoch*slots))
			}))
			status, got := dutiesSpecStatusRequest(t, h, http.MethodPost, path, "")
			require.Equal(t, http.StatusOK, status, got)
			require.Equal(t, want, got)
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				_, err := h.readHistoricalState(t.Context(), tx, head.Slot)
				requireStatus(t, err, http.StatusNotFound)
				return nil
			}))

			h.caplinStateSnapshots = snapshotsynctest.OpenShortStateSegment(t, kv.ActiveValidatorIndicies, epoch*slots, func(slot uint64) []byte {
				if slot == (epoch-1)*slots {
					return previousRow
				}
				return nil
			})
			status, got = dutiesSpecStatusRequest(t, h, http.MethodPost, path, "")
			require.Equal(t, http.StatusOK, status, got)
			require.Equal(t, want, got)
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				view := h.caplinStateSnapshots.View()
				defer view.Close()
				getter := state_accessors.GetValFnTxAndSnapshot(tx, view)
				_, _, err := h.stateReader.ReadParticipations(tx, getter, head.Slot)
				require.ErrorIs(t, err, snapshotsync.ErrMissingWord)
				_, err = h.stateReader.ReadCurrentParticipation(tx, getter, head.Slot)
				require.ErrorIs(t, err, snapshotsync.ErrMissingWord)
				return nil
			}))

			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				return tx.Delete(kv.EpochData, base_encoding.Encode64ToBytes4(epoch*slots))
			}))
			h.caplinStateSnapshots = snapshotsynctest.OpenShortStateSegment(t, kv.EpochData, epoch*slots, func(uint64) []byte { return nil })
			status, got = dutiesSpecStatusRequest(t, h, http.MethodPost, path, "")
			require.Equal(t, http.StatusOK, status, got)
			require.Equal(t, want, got)
		})
	}
}

// Epoch 257 has no blocks. The rewards of epoch 256 are read from its end.
func TestAttestationRewardsOfEpochWithoutBlocks(t *testing.T) {
	_, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.New(), true)
	fcu.HeadSlotVal = blocks[len(blocks)-1].Block.Slot
	for source, lowestAvailableSlot := range map[string]uint64{"historical states": math.MaxUint64, "fork choice": 0} {
		fcu.LowestAvailableSlotVal = new(lowestAvailableSlot)
		rec := postAttestationRewards(t, handler, 256)
		require.Equal(t, http.StatusNotFound, rec.Code, source)
		require.Contains(t, rec.Body.String(), "no block found for epoch 257", source)
	}
}
