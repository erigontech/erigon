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
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/aggregation"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	clgossip "github.com/erigontech/erigon/cl/gossip"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	gossip_mock "github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/phase1/network/subnets"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

type attesterDutiesFixture struct {
	h          *ApiHandler
	store      *forkchoice.ForkChoiceStore
	graph      fork_graph.ForkGraph
	manager    *synced_data.SyncedDataManager
	syncedData *gatedSyncedData
	head       *state.CachingBeaconState
	headRoot   common.Hash
}

// gatedSyncedData counts head reads and, once armed, holds the first one open inside the read lock
// so a test can queue a head publication behind it.
type gatedSyncedData struct {
	synced_data.SyncedData
	views   atomic.Int64
	hold    atomic.Bool
	entered chan struct{}
	release chan struct{}
	held    sync.Once
}

func newGatedSyncedData(sd synced_data.SyncedData) *gatedSyncedData {
	return &gatedSyncedData{SyncedData: sd, entered: make(chan struct{}), release: make(chan struct{})}
}

func (g *gatedSyncedData) ViewHeadStateWithIdentity(fn synced_data.ViewHeadStateWithIdentityFn) error {
	g.views.Add(1)
	return g.SyncedData.ViewHeadStateWithIdentity(func(s *state.CachingBeaconState, root common.Hash, slot uint64) error {
		if g.hold.Load() {
			g.held.Do(func() {
				close(g.entered)
				<-g.release
			})
		}
		return fn(s, root, slot)
	})
}

// newAttesterDutiesFixture serves one fixture head state from a handler, a fork graph and a
// fork-choice store that share one fork schedule, so head and target committees are computed from
// the same config.
func newAttesterDutiesFixture(t *testing.T, version clparams.StateVersion) *attesterDutiesFixture {
	return newAttesterDutiesFixtureWithHead(t, version, nil)
}

// newAttesterDutiesFixtureWithHead publishes the fixture head state after mutate adjusted it.
func newAttesterDutiesFixtureWithHead(t *testing.T, version clparams.StateVersion, mutate func(*state.CachingBeaconState)) *attesterDutiesFixture {
	t.Helper()
	_, _, _, _, postState, handler, _, syncedValue, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 1
	cfg.BellatrixForkEpoch = 1
	cfg.CapellaForkEpoch = 1
	cfg.DenebForkEpoch = 1
	cfg.ElectraForkEpoch = 1
	cfg.FuluForkEpoch = cfg.FarFutureEpoch
	cfg.GloasForkEpoch = cfg.FarFutureEpoch
	cfg.TargetCommitteeSize = 1 // several committees per slot, some of them not at index zero
	if version == clparams.FuluVersion {
		cfg.FuluForkEpoch = state.Epoch(postState) + 1
	}
	cfg.InitializeForkSchedule()

	encoded, err := postState.EncodeSSZ(nil)
	require.NoError(t, err)
	head := state.New(&cfg)
	require.NoError(t, head.DecodeSSZ(encoded, int(clparams.ElectraVersion)))
	if mutate != nil {
		mutate(head)
	}
	headRoot, err := head.BlockRoot()
	require.NoError(t, err)

	manager, ok := syncedValue.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	require.NoError(t, manager.OnHeadStateWithBlockRoot(head, headRoot))
	manager.OnSelectedHead(headRoot, head.Slot())
	synced := newGatedSyncedData(manager)
	graph, err := fork_graph.NewForkGraphDisk(head, synced, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	handler.beaconChainCfg = &cfg
	handler.syncedData = synced
	store, err := forkchoice.NewForkChoiceStore(
		handler.ethClock,
		head,
		nil,
		handler.operationsPool,
		graph,
		beaconevents.NewEventEmitter(),
		manager,
		nil,
		public_keys_registry.NewInMemoryPublicKeysRegistry(),
		handler.validatorParams,
		false,
		nil,
	)
	require.NoError(t, err)
	store.SetSynced(true)
	handler.forkchoiceStore = store
	return &attesterDutiesFixture{h: handler, store: store, graph: graph, manager: manager, syncedData: synced, head: head, headRoot: headRoot}
}

func TestGetAttesterDutiesAdvancesThroughStall(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.ElectraVersion, clparams.FuluVersion} {
		t.Run(version.String(), func(t *testing.T) {
			f := newAttesterDutiesFixture(t, version)
			require.Equal(t, clparams.ElectraVersion, f.head.Version())
			headEpoch := state.Epoch(f.head)
			targetEpoch := headEpoch + 3
			setDutiesClockEpoch(f.h, targetEpoch)
			f.store.MarkStallObserved(f.h.ethClock.GetCurrentSlot(), f.store.HighestSeen())

			expectedState, err := f.head.Copy()
			require.NoError(t, err)
			targetSlot := targetEpoch * f.h.beaconChainCfg.SlotsPerEpoch
			require.NoError(t, transition.DefaultMachine.ProcessSlots(expectedState, targetSlot))
			require.Equal(t, version, expectedState.Version())
			committeesAtSlot := expectedState.CommitteeCount(targetEpoch)
			require.Greater(t, committeesAtSlot, uint64(1), "the fixture must exercise more than one committee per slot")

			requested := make(map[uint64]struct{})
			for committeeIndex := uint64(0); committeeIndex < min(committeesAtSlot, 3); committeeIndex++ {
				committee, err := expectedState.GetBeaconCommitee(targetSlot, committeeIndex)
				require.NoError(t, err)
				require.NotEmpty(t, committee)
				for _, validatorIndex := range committee {
					requested[uint64(validatorIndex)] = struct{}{}
				}
			}
			requestedIndices := make([]uint64, 0, len(requested))
			for validatorIndex := range requested {
				requestedIndices = append(requestedIndices, validatorIndex)
			}
			slices.Sort(requestedIndices)
			body := make([]string, len(requestedIndices))
			for i, validatorIndex := range requestedIndices {
				body[i] = `"` + strconv.FormatUint(validatorIndex, 10) + `"`
			}

			path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(targetEpoch, 10)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader("["+strings.Join(body, ",")+"]"))
			req.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			f.h.mux.ServeHTTP(recorder, req)
			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

			var response struct {
				Data          []attesterDutyResponse `json:"data"`
				DependentRoot common.Hash            `json:"dependent_root"`
			}
			require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
			require.Equal(t, f.headRoot, response.DependentRoot)

			expected := make(map[[2]uint64]attesterDutyResponse)
			for slot := targetSlot; slot < targetSlot+f.h.beaconChainCfg.SlotsPerEpoch; slot++ {
				for committeeIndex := range committeesAtSlot {
					committee, err := expectedState.GetBeaconCommitee(slot, committeeIndex)
					require.NoError(t, err)
					for position, validatorIndex := range committee {
						if _, ok := requested[uint64(validatorIndex)]; !ok {
							continue
						}
						pubkey, err := expectedState.ValidatorPublicKey(int(validatorIndex))
						require.NoError(t, err)
						expected[[2]uint64{slot, uint64(validatorIndex)}] = attesterDutyResponse{
							Pubkey:                  pubkey,
							ValidatorIndex:          uint64(validatorIndex),
							CommitteeIndex:          committeeIndex,
							CommitteeLength:         uint64(len(committee)),
							ValidatorCommitteeIndex: uint64(position),
							CommitteesAtSlot:        committeesAtSlot,
							Slot:                    slot,
						}
					}
				}
			}

			require.Len(t, response.Data, len(expected))
			served := make(map[[2]uint64]attesterDutyResponse, len(response.Data))
			nonZeroCommittee := false
			for _, duty := range response.Data {
				key := [2]uint64{duty.Slot, duty.ValidatorIndex}
				_, duplicate := served[key]
				require.False(t, duplicate, "duplicate duty for slot %d and validator %d", duty.Slot, duty.ValidatorIndex)
				served[key] = duty
				nonZeroCommittee = nonZeroCommittee || duty.CommitteeIndex > 0
			}
			require.True(t, nonZeroCommittee, "the fixture must place a requested validator outside committee zero")
			require.Equal(t, expected, served)
		})
	}
}

func TestGetAttesterDutiesStallHorizon(t *testing.T) {
	f := newAttesterDutiesFixture(t, clparams.ElectraVersion)
	horizon := forkchoice.StallHorizonEpoch(state.Epoch(f.head))
	setDutiesClockEpoch(f.h, horizon+1)
	f.store.MarkStallObserved(f.h.ethClock.GetCurrentSlot(), f.store.HighestSeen())

	path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(horizon+1, 10)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`["0"]`))
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	f.h.mux.ServeHTTP(recorder, req)
	require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
}

func TestGetAttesterDutiesUnknownValidatorUsesStallGate(t *testing.T) {
	f := newAttesterDutiesFixture(t, clparams.ElectraVersion)
	targetEpoch := state.Epoch(f.head) + 3
	setDutiesClockEpoch(f.h, targetEpoch)

	path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(targetEpoch, 10)
	request := func() *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`["`+strconv.Itoa(f.head.ValidatorLength())+`"]`))
		req.Header.Set("Content-Type", "application/json")
		recorder := httptest.NewRecorder()
		f.h.mux.ServeHTTP(recorder, req)
		return recorder
	}

	recorder := request()
	require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())

	f.store.MarkStallObserved(f.h.ethClock.GetCurrentSlot(), f.store.HighestSeen())
	recorder = request()
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var response struct {
		Data          []attesterDutyResponse `json:"data"`
		DependentRoot common.Hash            `json:"dependent_root"`
	}
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
	require.Empty(t, response.Data)
	require.Equal(t, f.headRoot, response.DependentRoot)
}

func TestGetAttesterDutiesStallDoesNotDeadlockWithHeadPublication(t *testing.T) {
	f := newAttesterDutiesFixture(t, clparams.ElectraVersion)
	targetEpoch := state.Epoch(f.head) + 3
	setDutiesClockEpoch(f.h, targetEpoch)
	f.store.MarkStallObserved(f.h.ethClock.GetCurrentSlot(), f.store.HighestSeen())
	dropGraphCurrentState(t, f)

	nextState, err := f.head.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(nextState, f.head.Slot()+1))

	f.syncedData.hold.Store(true)
	viewsBefore := f.syncedData.views.Load()
	active := f.head.GetActiveValidatorsIndices(targetEpoch)
	require.NotEmpty(t, active)
	body := fmt.Sprintf(`["%d"]`, active[0])
	requestDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(targetEpoch, 10)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		recorder := httptest.NewRecorder()
		f.h.mux.ServeHTTP(recorder, req)
		requestDone <- recorder
	}()

	select {
	case <-f.syncedData.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("attester duties request did not enter the head view")
	}

	// A stall head is published under the head block root while the state itself advances.
	publishDone := make(chan error, 1)
	go func() { publishDone <- f.manager.OnHeadStateWithBlockRoot(nextState, f.headRoot) }()
	requireQueuedPublication(t, f, publishDone)
	close(f.syncedData.release)

	select {
	case recorder := <-requestDone:
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		var response struct {
			Data []attesterDutyResponse `json:"data"`
		}
		require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
		require.Len(t, response.Data, 1)
	case <-time.After(10 * time.Second):
		t.Fatal("attester duties request deadlocked against the waiting head publication")
	}
	select {
	case err := <-publishDone:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("head publication did not complete")
	}
	// The replay follows the initial head view. The last view reads the keys for the resolved duties.
	require.Equal(t, int64(3), f.syncedData.views.Load()-viewsBefore)
}

// dropGraphCurrentState adds an invalid child block to the fork graph. Its transition fails and
// leaves the graph without a current state while the head block header stays known, so resolving
// the head checkpoint replays the block and reads the head state again.
func dropGraphCurrentState(t *testing.T, f *attesterDutiesFixture) {
	t.Helper()
	child := cltypes.NewSignedBeaconBlock(f.h.beaconChainCfg, clparams.ElectraVersion)
	child.Block.Slot = f.head.Slot() + 1
	child.Block.ParentRoot = f.headRoot
	_, _, err := f.graph.AddChainSegment(child, false)
	require.Error(t, err)
	_, known := f.graph.GetHeader(f.headRoot)
	require.True(t, known)
}

// requireQueuedPublication waits until head reads cannot proceed, which is the observable effect of
// a publication queued behind the request's head read lock.
func requireQueuedPublication(t *testing.T, f *attesterDutiesFixture, publishDone <-chan error) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		probe := make(chan error, 1)
		go func() {
			probe <- f.manager.ViewHeadState(func(*state.CachingBeaconState) error { return nil })
		}()
		select {
		case err := <-probe:
			require.NoError(t, err)
		case err := <-publishDone:
			t.Fatalf("head publication finished before the request released the head read lock: %v", err)
		case <-time.After(10 * time.Millisecond):
			return
		}
	}
	t.Fatal("head publication never queued behind the request's head read lock")
}

func TestGetAttesterDutiesHeadSeedBounds(t *testing.T) {
	_, blocks, _, _, headState, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = headState.Slot()
	headEpoch := headState.Slot() / h.beaconChainCfg.SlotsPerEpoch
	horizon := forkchoice.StallHorizonEpoch(headEpoch)
	fcu.ResolveTargetCommitteesFn = func(target solid.Checkpoint, _ func() bool) (forkchoice.TargetCommitteeView, error) {
		if target.Epoch > horizon {
			return nil, fmt.Errorf("%w: target checkpoint block is too old", forkchoice.ErrTargetCheckpointUnavailable)
		}
		return func(uint64, uint64) ([]uint32, uint64) { return []uint32{0}, 1 }, nil
	}
	require.NotEqual(t, headState.GetRandaoMixes(headEpoch), headState.GetRandaoMixes(headEpoch+1))

	const validators = `["0","1","2"]`

	for _, tc := range []struct {
		name              string
		clockLead         uint64
		epochLead         uint64
		body              string
		code              int
		stallObserved     bool
		highestSeenOffset uint64
	}{
		{name: "clock_0_request_0", clockLead: 0, epochLead: 0, body: validators, code: http.StatusOK},
		{name: "clock_0_request_1", clockLead: 0, epochLead: 1, body: validators, code: http.StatusOK},
		{name: "clock_0_request_2", clockLead: 0, epochLead: 2, body: validators, code: http.StatusBadRequest},
		{name: "clock_1_request_1", clockLead: 1, epochLead: 1, body: validators, code: http.StatusOK},
		{name: "clock_1_request_2", clockLead: 1, epochLead: 2, body: validators, code: http.StatusOK},
		{name: "clock_1_request_3", clockLead: 1, epochLead: 3, body: validators, code: http.StatusBadRequest},
		{name: "clock_2_request_2", clockLead: 2, epochLead: 2, body: validators, code: http.StatusOK},
		{name: "clock_2_request_3", clockLead: 2, epochLead: 3, body: validators, code: http.StatusServiceUnavailable},
		{name: "clock_2_request_3_stall", clockLead: 2, epochLead: 3, body: validators, code: http.StatusOK, stallObserved: true},
		{name: "clock_2_request_3_imported_above_head", clockLead: 2, epochLead: 3, body: validators, code: http.StatusOK, stallObserved: true, highestSeenOffset: 1},
		{name: "clock_2_request_4", clockLead: 2, epochLead: 4, body: validators, code: http.StatusBadRequest},
		{name: "beyond_old_head_cap", clockLead: 32, epochLead: 33, body: `["0"]`, code: http.StatusServiceUnavailable},
		{name: "beyond_old_head_cap_stall", clockLead: 32, epochLead: 33, body: `["0"]`, code: http.StatusServiceUnavailable, stallObserved: true},
		{name: "clock_2_request_3_empty", clockLead: 2, epochLead: 3, body: `[]`, code: http.StatusBadRequest, stallObserved: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clockEpoch := headEpoch + tc.clockLead
			setDutiesClockEpoch(h, clockEpoch)
			fcu.StallObservedVal = tc.stallObserved
			fcu.HighestSeenVal = headState.Slot() + tc.highestSeenOffset
			require.Equal(t, clockEpoch, h.ethClock.GetCurrentEpoch())
			path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(headEpoch+tc.epochLead, 10)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			h.mux.ServeHTTP(recorder, req)
			require.Equal(t, tc.code, recorder.Code, recorder.Body.String())
		})
	}
}

func TestGetAttesterDutiesStallGateRequiresTheSelectedHead(t *testing.T) {
	_, _, _, _, headState, h, _, syncedValue, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	manager, ok := syncedValue.(*synced_data.SyncedDataManager)
	require.True(t, ok)
	fcu.StallObservedVal = true
	fcu.ResolveTargetCommitteesFn = func(solid.Checkpoint, func() bool) (forkchoice.TargetCommitteeView, error) {
		return func(uint64, uint64) ([]uint32, uint64) { return []uint32{0}, 1 }, nil
	}
	headEpoch := headState.Slot() / h.beaconChainCfg.SlotsPerEpoch
	epoch := headEpoch + 3
	setDutiesClockEpoch(h, epoch)
	manager.OnSelectedHead(common.Hash{0xaa}, headState.Slot())

	path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(epoch, 10)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`["0"]`))
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	h.mux.ServeHTTP(recorder, req)
	require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
}

func TestGetAttesterDutiesTargetCheckpointErrorStatus(t *testing.T) {
	_, blocks, _, _, headState, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = headState.Slot()
	fcu.StallObservedVal = true
	fcu.HighestSeenVal = headState.Slot()
	headEpoch := headState.Slot() / h.beaconChainCfg.SlotsPerEpoch
	epoch := headEpoch + 3
	setDutiesClockEpoch(h, epoch)

	for _, tc := range []struct {
		name string
		err  error
		code int
	}{
		{
			name: "unavailable target checkpoint",
			err:  fmt.Errorf("%w: target checkpoint block is too old", forkchoice.ErrTargetCheckpointUnavailable),
			code: http.StatusServiceUnavailable,
		},
		{
			name: "failed target state build",
			err:  errors.New("getCheckpointState: baseState not found in graph"),
			code: http.StatusInternalServerError,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcu.ResolveTargetCommitteesFn = func(solid.Checkpoint, func() bool) (forkchoice.TargetCommitteeView, error) {
				return nil, tc.err
			}
			path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(epoch, 10)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`["0"]`))
			req.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			h.mux.ServeHTTP(recorder, req)
			require.Equal(t, tc.code, recorder.Code, recorder.Body.String())
		})
	}
}

func TestGetAttesterDutiesUsesCurrentEpochAtCheckpointFloor(t *testing.T) {
	db, _, _, _, anchor, h, _, manager, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return state_accessors.SetStateProcessingProgress(tx, 0)
	}))

	const epoch = 2
	cfg := h.beaconChainCfg
	epochSlot := uint64(epoch) * cfg.SlotsPerEpoch
	floor := epochSlot + 1
	fcu.LowestAvailableSlotVal = &floor
	require.NoError(t, anchor.SetSlot(floor))
	dependentRoot := common.Hash{0x42}
	require.NoError(t, anchor.SetBlockRootAt(int(cfg.SlotsPerEpoch-1), dependentRoot))
	require.NoError(t, manager.OnHeadStateWithBlockRoot(anchor, common.Hash{0x43}))
	setDutiesClockEpoch(h, epoch)

	path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(epoch, 10)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`["0"]`))
	recorder := httptest.NewRecorder()
	h.mux.ServeHTTP(recorder, req)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var response struct {
		Data          []attesterDutyResponse `json:"data"`
		DependentRoot common.Hash            `json:"dependent_root"`
	}
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
	require.Equal(t, dependentRoot, response.DependentRoot)
	require.Len(t, response.Data, 1)
	require.Zero(t, response.Data[0].ValidatorIndex)
	require.GreaterOrEqual(t, response.Data[0].Slot, epochSlot)
	require.Less(t, response.Data[0].Slot, epochSlot+cfg.SlotsPerEpoch)
}

func setDutiesClockEpoch(h *ApiHandler, epoch uint64) {
	cfg := h.beaconChainCfg
	h.ethClock = eth_clock.NewEthereumClockWithNow(0, common.Hash{}, cfg, func() time.Time {
		return time.Unix(int64(epoch*cfg.SlotsPerEpoch*cfg.SecondsPerSlot), 0)
	})
}

func TestGetAttesterDutiesStallUnknownIndex(t *testing.T) {
	f := newAttesterDutiesFixture(t, clparams.ElectraVersion)
	headEpoch := state.Epoch(f.head)
	setDutiesClockEpoch(f.h, headEpoch+3)
	f.store.MarkStallObserved(f.h.ethClock.GetCurrentSlot(), f.store.HighestSeen())

	active := f.head.GetActiveValidatorsIndices(headEpoch + 2)
	require.NotEmpty(t, active)
	known := uint64(active[0])
	body := `["` + strconv.FormatUint(known, 10) + `","` + strconv.Itoa(f.head.ValidatorLength()) + `"]`
	for _, epoch := range []uint64{headEpoch + 2, headEpoch + 3} {
		path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(epoch, 10)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		f.h.mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("epoch %d, indices %s: want 200 with the known duty, got %d %s", epoch, body, rec.Code, rec.Body)
		}
		var response struct {
			Data []attesterDutyResponse `json:"data"`
		}
		require.NoError(t, json.NewDecoder(rec.Body).Decode(&response))
		require.Len(t, response.Data, 1)
		require.Equal(t, known, response.Data[0].ValidatorIndex)
	}
}

func TestGetAttesterDutiesResolvesTargetCommitteesOnce(t *testing.T) {
	_, blocks, _, _, headState, h, _, manager, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	headEpoch := headState.Slot() / h.beaconChainCfg.SlotsPerEpoch
	epoch := headEpoch + 3
	fcu.HeadVal = headRoot
	fcu.HeadSlotVal = headState.Slot()
	fcu.StallObservedVal = true
	fcu.HighestSeenVal = headState.Slot()
	setDutiesClockEpoch(h, epoch)

	resolves, committees := 0, 0
	fcu.ResolveTargetCommitteesFn = func(solid.Checkpoint, func() bool) (forkchoice.TargetCommitteeView, error) {
		resolves++
		return func(slot, committeeIndex uint64) ([]uint32, uint64) {
			committees++
			if slot == epoch*h.beaconChainCfg.SlotsPerEpoch && committeeIndex == 0 {
				return []uint32{0}, 8
			}
			return nil, 8
		}, nil
	}

	path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(epoch, 10)
	request := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		recorder := httptest.NewRecorder()
		h.mux.ServeHTTP(recorder, req)
		return recorder
	}

	t.Run("known index", func(t *testing.T) {
		recorder := request(`["0"]`)
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		require.Equal(t, 1, resolves)
		require.Equal(t, int(h.beaconChainCfg.SlotsPerEpoch)*8, committees)
	})
	t.Run("only unknown indices", func(t *testing.T) {
		resolves, committees = 0, 0
		recorder := request(fmt.Sprintf(`["%d","18446744073709551615"]`, headState.ValidatorLength()))
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		require.Equal(t, 1, resolves)
		require.Zero(t, committees)
	})
	t.Run("different state head after resolution starts", func(t *testing.T) {
		replacement := state.New(headState.BeaconConfig())
		require.NoError(t, replacement.SetSlot(headState.Slot()))
		validator := solid.NewValidator()
		validator.SetPublicKey([48]byte{0xee})
		require.NoError(t, replacement.AddValidator(validator, 32_000_000_000))
		originalKey, err := headState.ValidatorPublicKey(0)
		require.NoError(t, err)
		require.NotEqual(t, common.Bytes48{0xee}, originalKey)
		otherHead := headRoot
		otherHead[0] ^= 1
		resolve := fcu.ResolveTargetCommitteesFn
		fcu.ResolveTargetCommitteesFn = func(target solid.Checkpoint, claimBuild func() bool) (forkchoice.TargetCommitteeView, error) {
			require.Equal(t, common.Hash(headRoot), target.Root)
			require.NoError(t, manager.OnHeadStateWithBlockRoot(replacement, otherHead))
			return resolve(target, claimBuild)
		}
		recorder := request(`["0"]`)
		require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
	})
}

func attesterKey(t *testing.T, validatorIndex uint64) *bls.PrivateKey {
	t.Helper()
	keyBytes := new(big.Int).SetUint64(validatorIndex + 1).FillBytes(make([]byte, 32))
	key, err := bls.NewPrivateKeyFromBytes(keyBytes)
	require.NoError(t, err)
	return key
}

// pendingActivationHead signs every validator with a known key and queues validators the epoch processing
// leading to the target epoch can activate, so the target epoch's committee count differs from the head's.
func pendingActivationHead(t *testing.T, head *state.CachingBeaconState) {
	cfg := head.BeaconConfig()
	cfg.MaxSeedLookahead = 1
	for index := range head.ValidatorLength() {
		validator := head.ValidatorSet().Get(index).Clone()
		validator.SetPublicKey([48]byte(bls.CompressPublicKey(attesterKey(t, uint64(index)).PublicKey())))
		head.SetValidatorAtIndex(index, validator)
	}
	for range 12 {
		key := attesterKey(t, uint64(head.ValidatorLength()))
		validator := solid.NewValidatorFromParameters(
			[48]byte(bls.CompressPublicKey(key.PublicKey())),
			common.Hash{}, cfg.MaxEffectiveBalance, false, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch, cfg.FarFutureEpoch,
		)
		require.NoError(t, head.AddValidator(validator, cfg.MaxEffectiveBalance))
	}
}

// The duties endpoint and the pool endpoint both derive the committee count of the target epoch, so an
// attestation the pool publishes joins the subnet the duties report for its slot.
func TestAttesterDutiesAndPoolGossipUseTargetCommittee(t *testing.T) {
	for _, electra := range []bool{false, true} {
		name := map[bool]string{false: "v1", true: "v2"}[electra]
		t.Run(name, func(t *testing.T) {
			f := newAttesterDutiesFixtureWithHead(t, clparams.ElectraVersion, func(head *state.CachingBeaconState) {
				pendingActivationHead(t, head)
				if !electra {
					head.BeaconConfig().ElectraForkEpoch = head.BeaconConfig().FarFutureEpoch
					head.BeaconConfig().InitializeForkSchedule()
				}
			})
			cfg := f.h.beaconChainCfg
			headEpoch := state.Epoch(f.head)
			targetEpoch := headEpoch + 3
			targetSlot := targetEpoch * cfg.SlotsPerEpoch
			expectedState, err := f.head.Copy()
			require.NoError(t, err)
			require.NoError(t, transition.DefaultMachine.ProcessSlots(expectedState, targetSlot))
			targetCount := expectedState.CommitteeCount(targetEpoch)
			headCount := f.head.CommitteeCount(targetEpoch)
			require.NotEqual(t, headCount, targetCount)

			var (
				attestationSlot uint64
				committee       []uint32
			)
			for slot := targetSlot + 1; slot < targetSlot+cfg.SlotsPerEpoch && committee == nil; slot++ {
				if slot%cfg.SlotsPerEpoch == 0 {
					continue
				}
				committee, err = expectedState.GetBeaconCommitee(slot, 0)
				require.NoError(t, err)
				attestationSlot = slot
			}
			require.NotEmpty(t, committee)
			validatorIndex := uint64(committee[0])

			genesisTime, genesisRoot := testGenesisClock()
			f.h.ethClock = eth_clock.NewEthereumClockWithNow(genesisTime, genesisRoot, cfg, func() time.Time {
				return time.Unix(int64(genesisTime+attestationSlot*cfg.SecondsPerSlot), 0)
			})
			f.store.MarkStallObserved(f.h.ethClock.GetCurrentSlot(), f.store.HighestSeen())

			path := "/eth/v1/validator/duties/attester/" + strconv.FormatUint(targetEpoch, 10)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`["`+strconv.FormatUint(validatorIndex, 10)+`"]`))
			req.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			f.h.mux.ServeHTTP(recorder, req)
			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			var duties struct {
				Data []attesterDutyResponse `json:"data"`
			}
			require.NoError(t, json.NewDecoder(recorder.Body).Decode(&duties))
			require.Len(t, duties.Data, 1, recorder.Body.String())
			duty := duties.Data[0]
			require.Equal(t, targetCount, duty.CommitteesAtSlot)

			data := &solid.AttestationData{
				Slot:            duty.Slot,
				BeaconBlockRoot: f.headRoot,
				Source:          f.store.FinalizedCheckpoint(),
				Target:          solid.Checkpoint{Epoch: targetEpoch, Root: f.headRoot},
			}
			domain, err := fork.ComputeDomainAtEpoch(cfg, cfg.DomainBeaconAttester, targetEpoch, f.head.GenesisValidatorsRoot())
			require.NoError(t, err)
			signingRoot, err := fork.ComputeSigningRoot(data, domain)
			require.NoError(t, err)
			signature := attesterKey(t, validatorIndex).Sign(signingRoot[:]).Bytes()
			var (
				requestBody []byte
				requestPath = "/eth/v2/beacon/pool/attestations"
			)
			if !electra {
				data.CommitteeIndex = duty.CommitteeIndex
			}
			if electra {
				attestation := &solid.SingleAttestation{CommitteeIndex: duty.CommitteeIndex, AttesterIndex: validatorIndex, Data: data}
				copy(attestation.Signature[:], signature)
				requestBody, err = json.Marshal([]*solid.SingleAttestation{attestation})
			} else {
				attestation := &solid.Attestation{
					AggregationBits: solid.BitlistFromBytes(committeeBitlist(int(duty.CommitteeLength), int(duty.ValidatorCommitteeIndex)), int(cfg.MaxValidatorsPerCommittee)),
					Data:            data,
				}
				copy(attestation.Signature[:], signature)
				requestBody, err = json.Marshal([]*solid.Attestation{attestation})
				requestPath = "/eth/v1/beacon/pool/attestations"
			}
			require.NoError(t, err)

			netCfg := clparams.NetworkConfigs[chainspec.MainnetChainID]
			f.h.netConfig = &netCfg
			aggregationPool := aggregation.NewAggregationPool(t.Context(), cfg, &netCfg, f.h.ethClock)
			f.h.attestationService = services.NewAttestationService(
				t.Context(), f.store, aggregationPool, f.h.ethClock, f.h.syncedData, cfg,
				&netCfg, beaconevents.NewEventEmitter(), services.NewBatchSignatureVerifier(t.Context(), nil),
			)
			expectedSubnet := subnets.ComputeSubnetForAttestation(targetCount, duty.Slot, duty.CommitteeIndex, cfg.SlotsPerEpoch, netCfg.AttestationSubnetCount)
			require.NotEqual(t, subnets.ComputeSubnetForAttestation(headCount, duty.Slot, duty.CommitteeIndex, cfg.SlotsPerEpoch, netCfg.AttestationSubnetCount), expectedSubnet)
			gossipManager := gossip_mock.NewMockGossip(gomock.NewController(t))
			gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), clgossip.TopicNameBeaconAttestation(expectedSubnet), gomock.Any()).Return(nil).Times(1)
			f.h.gossipManager = gossipManager

			req = httptest.NewRequestWithContext(t.Context(), http.MethodPost, requestPath, bytes.NewReader(requestBody))
			req.Header.Set("Eth-Consensus-Version", clparams.ElectraVersion.String())
			recorder = httptest.NewRecorder()
			f.h.ServeHTTP(recorder, req)
			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			require.Empty(t, recorder.Body.String())
		})
	}
}

// committeeBitlist sets a single participant at position member of a committee of size members.
func committeeBitlist(members, member int) []byte {
	bits := make([]byte, members/8+1)
	bits[member/8] |= 1 << (member % 8)
	bits[members/8] |= 1 << (members % 8)
	return bits
}
