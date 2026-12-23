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
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"

	mock_services2 "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
)

type proposerNextEpochFixture struct {
	handler   *ApiHandler
	fcu       *mock_services2.ForkChoiceStorageMock
	head      *state.CachingBeaconState
	headRoot  common.Hash
	headEpoch uint64
}

func newProposerNextEpochFixture(t *testing.T, gloasForkOffset uint64) proposerNextEpochFixture {
	t.Helper()
	_, _, _, _, postState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	cfg := handler.beaconChainCfg
	headEpoch := state.Epoch(postState)
	cfg.FuluForkEpoch = headEpoch
	if gloasForkOffset > 0 {
		cfg.GloasForkEpoch = headEpoch + gloasForkOffset
	}
	cfg.InitializeForkSchedule()

	head, err := handler.copyHeadStateForDuties(postState)
	require.NoError(t, err)
	require.NoError(t, head.UpgradeToFulu())
	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	headRoot := manager.HeadRoot()
	require.NoError(t, manager.OnHeadStateWithBlockRoot(head, headRoot))
	return proposerNextEpochFixture{handler: handler, fcu: fcu, head: head, headRoot: headRoot, headEpoch: headEpoch}
}

func advancedCopy(t *testing.T, s *state.CachingBeaconState, epoch uint64) *state.CachingBeaconState {
	t.Helper()
	advanced, err := s.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(advanced, epoch*s.BeaconConfig().SlotsPerEpoch))
	_, err = advanced.HashSSZ()
	require.NoError(t, err)
	return advanced
}

func (f proposerNextEpochFixture) setPrecomputed(parentRoot common.Hash, s *state.CachingBeaconState) {
	f.fcu.NextEpochStateParentRoot = parentRoot
	f.fcu.NextEpochState = s
}

func (f proposerNextEpochFixture) get(t *testing.T, version string, epoch uint64) proposerDutiesResponse {
	t.Helper()
	return getProposerDutiesForPath(t, f.handler, "/eth/"+version+"/validator/duties/proposer/"+strconv.FormatUint(epoch, 10))
}

// replaceLookaheadEntry changes the proposer of the lookahead entry and returns the new proposer.
func replaceLookaheadEntry(t *testing.T, s *state.CachingBeaconState, entry int) uint64 {
	t.Helper()
	lookahead := s.GetProposerLookahead()
	replaced := solid.NewUint64VectorSSZ(lookahead.Length())
	lookahead.CopyTo(replaced)
	active := s.GetActiveValidatorsIndices(state.Epoch(s))
	require.Greater(t, len(active), 1)
	sentinel := uint64(active[0])
	if sentinel == lookahead.Get(entry) {
		sentinel = uint64(active[1])
	}
	replaced.Set(entry, sentinel)
	s.SetProposerLookahead(replaced)
	return sentinel
}

func TestGetDutiesProposerNextEpochUsesPrecomputedState(t *testing.T) {
	fixture := newProposerNextEpochFixture(t, 0)
	cfg := fixture.handler.beaconChainCfg
	setDutiesClockEpoch(fixture.handler, fixture.headEpoch+1)
	requested := fixture.headEpoch + 2
	requestedSlot := requested * cfg.SlotsPerEpoch

	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			fixture.setPrecomputed(common.Hash{}, nil)
			want := fixture.get(t, version, requested)
			expected := advancedCopy(t, fixture.head, requested)
			requireProposerDuties(t, want.Data, expected, requestedSlot, firstEpochProposers(expected))

			t.Run("equivalent", func(t *testing.T) {
				fixture.setPrecomputed(fixture.headRoot, advancedCopy(t, fixture.head, fixture.headEpoch+1))
				got := fixture.get(t, version, requested)
				require.Equal(t, want, got)
				require.Equal(t, fixture.headRoot.String(), got.DependentRoot)
			})
			t.Run("used", func(t *testing.T) {
				precomputed := advancedCopy(t, fixture.head, fixture.headEpoch+1)
				sentinel := replaceLookaheadEntry(t, precomputed, int(cfg.SlotsPerEpoch))
				require.NotEqual(t, want.Data[0].ValidatorIndex, sentinel)
				fixture.setPrecomputed(fixture.headRoot, precomputed)
				got := fixture.get(t, version, requested)
				require.Equal(t, sentinel, got.Data[0].ValidatorIndex)
				require.Equal(t, want.DependentRoot, got.DependentRoot)
				require.Equal(t, fixture.headRoot.String(), got.DependentRoot)
			})
			t.Run("other_parent_root_ignored", func(t *testing.T) {
				precomputed := advancedCopy(t, fixture.head, fixture.headEpoch+1)
				replaceLookaheadEntry(t, precomputed, int(cfg.SlotsPerEpoch))
				fixture.setPrecomputed(common.Hash{0xff}, precomputed)
				require.Equal(t, want, fixture.get(t, version, requested))
			})
			t.Run("other_slot_ignored", func(t *testing.T) {
				precomputed := advancedCopy(t, fixture.head, fixture.headEpoch+2)
				replaceLookaheadEntry(t, precomputed, 0)
				fixture.setPrecomputed(fixture.headRoot, precomputed)
				require.Equal(t, want, fixture.get(t, version, requested))
			})
		})
	}

	t.Run("current_epoch_served_from_head", func(t *testing.T) {
		precomputed := advancedCopy(t, fixture.head, fixture.headEpoch+1)
		replaceLookaheadEntry(t, precomputed, 0)
		fixture.setPrecomputed(fixture.headRoot, precomputed)
		current := fixture.get(t, "v1", fixture.headEpoch+1)
		requireProposerDuties(t, current.Data, fixture.head, (fixture.headEpoch+1)*cfg.SlotsPerEpoch, func() []uint64 {
			expected := make([]uint64, cfg.SlotsPerEpoch)
			for i := range expected {
				expected[i] = fixture.head.GetProposerLookahead().Get(int(cfg.SlotsPerEpoch) + i)
			}
			return expected
		}())
	})
}

func TestGetDutiesProposerHeadTwoEpochsBehindSkipsNextEpochState(t *testing.T) {
	fixture := newProposerNextEpochFixture(t, 0)
	setDutiesClockEpoch(fixture.handler, fixture.headEpoch+2)
	fixture.fcu.StallObservedVal = true
	requested := fixture.headEpoch + 3
	fixture.fcu.ViewNextEpochStateFn = func(common.Hash, uint64, func(*state.CachingBeaconState) error) (bool, error) {
		t.Error("ViewNextEpochState called for an advance past the precomputed epoch")
		return false, nil
	}

	got := fixture.get(t, "v1", requested)
	expected := advancedCopy(t, fixture.head, requested)
	requireProposerDuties(t, got.Data, expected, requested*fixture.handler.beaconChainCfg.SlotsPerEpoch, firstEpochProposers(expected))
}

func TestGetDutiesProposerUsesPrecomputedStateAcrossGloasFork(t *testing.T) {
	fixture := newProposerNextEpochFixture(t, 1)
	cfg := fixture.handler.beaconChainCfg
	forkEpoch := fixture.headEpoch + 1
	setDutiesClockEpoch(fixture.handler, forkEpoch)

	for _, requested := range []uint64{forkEpoch, forkEpoch + 1} {
		t.Run(strconv.FormatUint(requested, 10), func(t *testing.T) {
			fixture.setPrecomputed(common.Hash{}, nil)
			want := fixture.get(t, "v1", requested)
			require.Equal(t, clparams.GloasVersion.String(), want.Version)
			expected := advancedCopy(t, fixture.head, requested)
			requireProposerDuties(t, want.Data, expected, requested*cfg.SlotsPerEpoch, firstEpochProposers(expected))

			precomputed := advancedCopy(t, fixture.head, forkEpoch)
			require.Equal(t, clparams.GloasVersion, precomputed.Version())
			fixture.setPrecomputed(fixture.headRoot, precomputed)
			got := fixture.get(t, "v1", requested)
			require.Equal(t, want, got)
			require.Equal(t, fixture.headRoot.String(), got.DependentRoot)

			entry := int((requested - forkEpoch) * cfg.SlotsPerEpoch)
			sentinelState := advancedCopy(t, fixture.head, forkEpoch)
			sentinel := replaceLookaheadEntry(t, sentinelState, entry)
			require.NotEqual(t, want.Data[0].ValidatorIndex, sentinel)
			fixture.setPrecomputed(fixture.headRoot, sentinelState)
			gotSentinel := fixture.get(t, "v1", requested)
			require.Equal(t, sentinel, gotSentinel.Data[0].ValidatorIndex)
			require.Equal(t, fixture.headRoot.String(), gotSentinel.DependentRoot)
		})
	}
}

type ptcPostResult struct {
	DependentRoot common.Hash       `json:"dependent_root"`
	Data          []ptcDutyResponse `json:"data"`
}

func postPtcDuties(t *testing.T, handler *ApiHandler, epoch uint64, validatorCount int) ptcPostResult {
	t.Helper()
	indices := make([]string, validatorCount)
	for i := range indices {
		indices[i] = fmt.Sprintf(`"%d"`, i)
	}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
		fmt.Sprintf("/eth/v1/validator/duties/ptc/%d", epoch), strings.NewReader("["+strings.Join(indices, ",")+"]"))
	recorder := httptest.NewRecorder()
	handler.mux.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var result ptcPostResult
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &result))
	return result
}

func ptcDutySet(duties []ptcDutyResponse) map[[2]uint64]struct{} {
	set := make(map[[2]uint64]struct{}, len(duties))
	for _, duty := range duties {
		set[[2]uint64{duty.ValidatorIndex, duty.Slot}] = struct{}{}
	}
	return set
}

// setPtcWindowSlot makes every PTC seat of the slot belong to one validator.
func setPtcWindowSlot(t *testing.T, s *state.CachingBeaconState, slot uint64, validator uint64) {
	t.Helper()
	cfg := s.BeaconConfig()
	index := int((slot/cfg.SlotsPerEpoch-state.Epoch(s)+1)*cfg.SlotsPerEpoch + slot%cfg.SlotsPerEpoch)
	window := s.GetPtcWindow()
	inner := window.Get(index)
	for i := range inner.Length() {
		inner.Set(i, validator)
	}
	window.Set(index, inner)
}

func requirePtcSentinelUsed(t *testing.T, result ptcPostResult, want ptcPostResult, slot, sentinel uint64) {
	t.Helper()
	require.Equal(t, want.DependentRoot, result.DependentRoot)
	var atSlot []uint64
	for _, duty := range result.Data {
		if duty.Slot == slot {
			atSlot = append(atSlot, duty.ValidatorIndex)
		}
	}
	require.Equal(t, []uint64{sentinel}, atSlot)
}

type ptcNextEpochFixture struct {
	handler    *ApiHandler
	fcu        *mock_services2.ForkChoiceStorageMock
	syncedData synced_data.SyncedData
	head       *state.CachingBeaconState
	headRoot   common.Hash
	headEpoch  uint64
	requested  uint64
	validators int
}

func newPtcNextEpochFixture(t *testing.T) ptcNextEpochFixture {
	t.Helper()
	_, _, _, _, headState, handler, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	previousStateForkEpoch := headState.BeaconConfig().GloasForkEpoch
	t.Cleanup(func() { headState.BeaconConfig().GloasForkEpoch = previousStateForkEpoch })
	handler.beaconChainCfg.GloasForkEpoch = 0
	headState.BeaconConfig().GloasForkEpoch = 0
	headState.SetVersion(clparams.GloasVersion)
	slotsPerEpoch := handler.beaconChainCfg.SlotsPerEpoch
	headEpoch := state.Epoch(headState)
	require.NoError(t, headState.SetSlot((headEpoch+1)*slotsPerEpoch-1))
	// The epoch transition drops the effective balance of the even validators to zero, so they leave the PTC.
	for i := 0; i < headState.ValidatorLength(); i += 2 {
		require.NoError(t, headState.SetValidatorBalance(i, 0))
	}
	require.NoError(t, headState.InitializePtcWindow())
	headRoot := common.Hash{0x51}
	publishPtcDutiesHead(t, syncedData, headState, headRoot)
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentEpoch().Return(headEpoch + 1).AnyTimes()
	handler.ethClock = clock
	return ptcNextEpochFixture{
		handler:    handler,
		fcu:        fcu,
		syncedData: syncedData,
		head:       headState,
		headRoot:   headRoot,
		headEpoch:  headEpoch,
		requested:  headEpoch + 2,
		validators: headState.ValidatorLength(),
	}
}

func TestPtcDutiesUsePQPrefixAtFork(t *testing.T) {
	f := newPtcNextEpochFixture(t)
	cfg := pqConfig()
	cfg.PQForkEpoch = f.headEpoch + 1
	f.handler.beaconChainCfg = cfg
	f.head.SetVersion(clparams.HezeVersion)
	start := cfg.PQForkEpoch * cfg.SlotsPerEpoch
	setPtcWindowSlot(t, f.head, start, 0)
	committee := f.head.GetPtcWindow().Get(int(2 * cfg.SlotsPerEpoch))
	committee.Set(31, 1)
	committee.Set(32, 2)
	publishPtcDutiesHead(t, f.syncedData, f.head, f.headRoot)
	got := postPtcDuties(t, f.handler, cfg.PQForkEpoch, 3)
	duties := ptcDutySet(got.Data)
	require.Contains(t, duties, [2]uint64{0, start})
	require.Contains(t, duties, [2]uint64{1, start})
	require.NotContains(t, duties, [2]uint64{2, start})
}

func (f ptcNextEpochFixture) post(t *testing.T) ptcPostResult {
	t.Helper()
	return postPtcDuties(t, f.handler, f.requested, f.validators)
}

// otherHead returns a head in the same slot with a different PTC for the requested epoch.
func (f ptcNextEpochFixture) otherHead(t *testing.T) *state.CachingBeaconState {
	t.Helper()
	other, err := f.head.Copy()
	require.NoError(t, err)
	for i := 0; i < f.validators-1; i += 2 {
		balance, err := f.head.ValidatorBalance(i + 1)
		require.NoError(t, err)
		require.NoError(t, other.SetValidatorBalance(i, balance))
		require.NoError(t, other.SetValidatorBalance(i+1, 0))
	}
	return other
}

func TestPostPtcDutiesNextEpochUsesPrecomputedState(t *testing.T) {
	fixture := newPtcNextEpochFixture(t)
	handler, fcu, headRoot, headEpoch, requested, validators := fixture.handler, fixture.fcu, fixture.headRoot, fixture.headEpoch, fixture.requested, fixture.validators
	want := postPtcDuties(t, handler, requested, validators)
	require.NotEmpty(t, want.Data)
	requestedSlot := want.Data[0].Slot
	sentinelValidator := func(result ptcPostResult) uint64 {
		return (result.Data[0].ValidatorIndex + 1) % uint64(validators)
	}

	t.Run("equivalent", func(t *testing.T) {
		fcu.NextEpochStateParentRoot, fcu.NextEpochState = headRoot, advancedCopy(t, fixture.head, headEpoch+1)
		got := postPtcDuties(t, handler, requested, validators)
		require.Equal(t, want.DependentRoot, got.DependentRoot)
		require.Equal(t, headRoot, got.DependentRoot)
		require.Equal(t, ptcDutySet(want.Data), ptcDutySet(got.Data))
	})
	t.Run("used", func(t *testing.T) {
		precomputed := advancedCopy(t, fixture.head, headEpoch+1)
		sentinel := sentinelValidator(want)
		setPtcWindowSlot(t, precomputed, requestedSlot, sentinel)
		fcu.NextEpochStateParentRoot, fcu.NextEpochState = headRoot, precomputed
		got := postPtcDuties(t, handler, requested, validators)
		requirePtcSentinelUsed(t, got, want, requestedSlot, sentinel)
		require.Equal(t, headRoot, got.DependentRoot)
	})
	t.Run("other_parent_root_ignored", func(t *testing.T) {
		precomputed := advancedCopy(t, fixture.head, headEpoch+1)
		setPtcWindowSlot(t, precomputed, requestedSlot, sentinelValidator(want))
		fcu.NextEpochStateParentRoot, fcu.NextEpochState = common.Hash{0xff}, precomputed
		got := postPtcDuties(t, handler, requested, validators)
		require.Equal(t, ptcDutySet(want.Data), ptcDutySet(got.Data))
	})
	t.Run("other_slot_ignored", func(t *testing.T) {
		precomputed := advancedCopy(t, fixture.head, headEpoch+2)
		setPtcWindowSlot(t, precomputed, requestedSlot, sentinelValidator(want))
		fcu.NextEpochStateParentRoot, fcu.NextEpochState = headRoot, precomputed
		got := postPtcDuties(t, handler, requested, validators)
		require.Equal(t, ptcDutySet(want.Data), ptcDutySet(got.Data))
	})
}

func TestPostPtcDutiesUsePrecomputedStateAcrossGloasFork(t *testing.T) {
	for _, headDistance := range []uint64{1, 2} {
		t.Run(fmt.Sprintf("head_distance_%d", headDistance), func(t *testing.T) {
			fixture := newPtcForkEpochDutiesFixtureAt(t, 2, headDistance)
			fcu, ok := fixture.handler.forkchoiceStore.(*mock_services2.ForkChoiceStorageMock)
			require.True(t, ok)
			var precomputed *state.CachingBeaconState
			require.NoError(t, fixture.syncedData.ViewHeadState(func(head *state.CachingBeaconState) error {
				precomputed = advancedCopy(t, head, fixture.forkEpoch)
				return nil
			}))
			validators := precomputed.ValidatorLength()
			wantDependentRoot := fixture.headRoot
			if headDistance == 2 {
				require.NotEqual(t, fixture.headRoot, fixture.lastPreForkRoot)
				wantDependentRoot = fixture.lastPreForkRoot
			}

			for _, requested := range []uint64{fixture.forkEpoch, fixture.forkEpoch + 1} {
				t.Run(strconv.FormatUint(requested, 10), func(t *testing.T) {
					fcu.NextEpochState = nil
					want := postPtcDuties(t, fixture.handler, requested, validators)
					require.NotEmpty(t, want.Data)

					fcu.NextEpochStateParentRoot, fcu.NextEpochState = fixture.headRoot, precomputed
					got := postPtcDuties(t, fixture.handler, requested, validators)
					require.Equal(t, want.DependentRoot, got.DependentRoot)
					require.Equal(t, wantDependentRoot, got.DependentRoot)
					require.Equal(t, ptcDutySet(want.Data), ptcDutySet(got.Data))
					if requested == fixture.forkEpoch {
						require.Equal(t, fixture.wantDuties, ptcDutySet(got.Data))
					}

					sentinelState, err := precomputed.Copy()
					require.NoError(t, err)
					slot := want.Data[0].Slot
					sentinel := (want.Data[0].ValidatorIndex + 1) % uint64(validators)
					setPtcWindowSlot(t, sentinelState, slot, sentinel)
					fcu.NextEpochState = sentinelState
					gotSentinel := postPtcDuties(t, fixture.handler, requested, validators)
					requirePtcSentinelUsed(t, gotSentinel, want, slot, sentinel)
					require.Equal(t, wantDependentRoot, gotSentinel.DependentRoot)
				})
			}
		})
	}
}

// moveHeadInNextEpochStateView makes ViewNextEpochState publish another head, as a head update between the two
// phases of a handler would, and then serve precomputed (a miss if nil). It restores the first head on cleanup.
func moveHeadInNextEpochStateView(
	t *testing.T,
	fcu *mock_services2.ForkChoiceStorageMock,
	syncedData synced_data.SyncedData,
	first *state.CachingBeaconState,
	firstRoot common.Hash,
	moved *state.CachingBeaconState,
	movedRoot common.Hash,
	precomputed *state.CachingBeaconState,
) *int {
	t.Helper()
	calls := new(int)
	fcu.ViewNextEpochStateFn = func(parentRoot common.Hash, _ uint64, fn func(*state.CachingBeaconState) error) (bool, error) {
		*calls++
		require.Equal(t, firstRoot, parentRoot)
		require.NoError(t, syncedData.OnHeadStateWithBlockRoot(moved, movedRoot))
		if precomputed == nil {
			return false, nil
		}
		return true, fn(precomputed)
	}
	t.Cleanup(func() {
		fcu.ViewNextEpochStateFn = nil
		require.NoError(t, syncedData.OnHeadStateWithBlockRoot(first, firstRoot))
	})
	return calls
}

func TestGetDutiesProposerHeadMovesBeforeNextEpochState(t *testing.T) {
	fixture := newProposerNextEpochFixture(t, 0)
	cfg := fixture.handler.beaconChainCfg
	setDutiesClockEpoch(fixture.handler, fixture.headEpoch+1)
	requested := fixture.headEpoch + 2
	syncedData := fixture.handler.syncedData

	moved, err := fixture.head.Copy()
	require.NoError(t, err)
	for i := range int(cfg.EpochsPerHistoricalVector) {
		require.NoError(t, moved.SetRandaoMixAt(i, common.Hash{0xaa, byte(i)}))
	}
	movedRoot := common.Hash{0x77}

	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			fixture.setPrecomputed(common.Hash{}, nil)
			wantFirst := fixture.get(t, version, requested)
			require.NoError(t, syncedData.OnHeadStateWithBlockRoot(moved, movedRoot))
			wantMoved := fixture.get(t, version, requested)
			require.NoError(t, syncedData.OnHeadStateWithBlockRoot(fixture.head, fixture.headRoot))
			require.NotEqual(t, wantFirst.Data, wantMoved.Data)
			require.Equal(t, movedRoot.String(), wantMoved.DependentRoot)

			t.Run("miss_serves_new_head", func(t *testing.T) {
				calls := moveHeadInNextEpochStateView(t, fixture.fcu, syncedData, fixture.head, fixture.headRoot, moved, movedRoot, nil)
				require.Equal(t, wantMoved, fixture.get(t, version, requested))
				require.Equal(t, 1, *calls)
			})
			t.Run("hit_serves_first_head", func(t *testing.T) {
				precomputed := advancedCopy(t, fixture.head, fixture.headEpoch+1)
				sentinel := replaceLookaheadEntry(t, precomputed, int(cfg.SlotsPerEpoch))
				fixture.setPrecomputed(fixture.headRoot, precomputed)
				wantHit := fixture.get(t, version, requested)
				require.Equal(t, sentinel, wantHit.Data[0].ValidatorIndex)
				require.Equal(t, fixture.headRoot.String(), wantHit.DependentRoot)

				calls := moveHeadInNextEpochStateView(t, fixture.fcu, syncedData, fixture.head, fixture.headRoot, moved, movedRoot, precomputed)
				require.Equal(t, wantHit, fixture.get(t, version, requested))
				require.Equal(t, 1, *calls)
			})
		})
	}
}

func TestPostPtcDutiesHeadMovesBeforeNextEpochState(t *testing.T) {
	fixture := newPtcNextEpochFixture(t)
	moved := fixture.otherHead(t)
	movedRoot := common.Hash{0x52}

	fixture.fcu.NextEpochState = nil
	wantFirst := fixture.post(t)
	require.NoError(t, fixture.syncedData.OnHeadStateWithBlockRoot(moved, movedRoot))
	wantMoved := fixture.post(t)
	require.NoError(t, fixture.syncedData.OnHeadStateWithBlockRoot(fixture.head, fixture.headRoot))
	require.NotEqual(t, ptcDutySet(wantFirst.Data), ptcDutySet(wantMoved.Data))
	require.Equal(t, movedRoot, wantMoved.DependentRoot)

	t.Run("miss_serves_new_head", func(t *testing.T) {
		calls := moveHeadInNextEpochStateView(t, fixture.fcu, fixture.syncedData, fixture.head, fixture.headRoot, moved, movedRoot, nil)
		got := fixture.post(t)
		require.Equal(t, movedRoot, got.DependentRoot)
		require.Equal(t, ptcDutySet(wantMoved.Data), ptcDutySet(got.Data))
		require.Equal(t, 1, *calls)
	})
	t.Run("hit_serves_first_head", func(t *testing.T) {
		precomputed := advancedCopy(t, fixture.head, fixture.headEpoch+1)
		sentinel := (wantFirst.Data[0].ValidatorIndex + 1) % uint64(fixture.validators)
		setPtcWindowSlot(t, precomputed, wantFirst.Data[0].Slot, sentinel)
		calls := moveHeadInNextEpochStateView(t, fixture.fcu, fixture.syncedData, fixture.head, fixture.headRoot, moved, movedRoot, precomputed)
		got := fixture.post(t)
		requirePtcSentinelUsed(t, got, wantFirst, wantFirst.Data[0].Slot, sentinel)
		require.Equal(t, fixture.headRoot, got.DependentRoot)
		require.Equal(t, 1, *calls)
	})
}
