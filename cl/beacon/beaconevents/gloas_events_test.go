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

package beaconevents

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

func TestVersionedGloasOperationEventsJSONShape(t *testing.T) {
	emitter := NewEventEmitter()
	ch := make(chan *EventStream, 2)
	sub := emitter.Operation().Subscribe(ch)
	defer sub.Unsubscribe()

	emitter.Operation().SendPayloadAttestationMessage(&VersionedPayloadAttestationMessage{Version: "gloas", Data: &PayloadAttestationMessageData{}})
	emitter.Operation().SendExecutionPayloadBid(&VersionedSignedExecutionPayloadBid{Version: "gloas", Data: &SignedExecutionPayloadBidData{}})

	for range 2 {
		event := <-ch
		encoded, err := json.Marshal(event.Data)
		require.NoError(t, err)
		var shape map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(encoded, &shape))
		require.JSONEq(t, `"gloas"`, string(shape["version"]))
		require.Contains(t, shape, "data")
	}
}

func TestBuildHeadV2DataUsesGenesisRootInEpochZeroAndOne(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	genesisRoot := common.Hash{1}
	epochZeroEndRoot := common.Hash{2}
	headRoot := common.Hash{3}
	stateRoot := common.Hash{4}

	tests := []struct {
		name        string
		slot        uint64
		currentRoot common.Hash
		nextRoot    common.Hash
	}{
		{name: "epoch_zero", slot: 1, currentRoot: genesisRoot, nextRoot: genesisRoot},
		{name: "epoch_one", slot: cfg.SlotsPerEpoch + 1, currentRoot: genesisRoot, nextRoot: epochZeroEndRoot},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			headState := state.New(&cfg)
			headState.SetVersion(clparams.GloasVersion)
			require.NoError(t, headState.SetSlot(test.slot))
			require.NoError(t, headState.SetBlockRootAt(0, genesisRoot))
			require.NoError(t, headState.SetBlockRootAt(int(cfg.SlotsPerEpoch-1), epochZeroEndRoot))

			event, err := BuildHeadV2Data(&cfg, headState, test.slot, headRoot, stateRoot, "full", true)
			require.NoError(t, err)
			require.Equal(t, test.currentRoot, event.Data.CurrentEpochDependentRoot)
			require.Equal(t, test.nextRoot, event.Data.NextEpochDependentRoot)
			require.Equal(t, stateRoot, event.Data.State)
			require.Equal(t, "full", event.Data.PayloadStatus)
			require.True(t, event.Data.ExecutionOptimistic)
		})
	}
}

func TestBuildHeadV2DataDoesNotReadPrunedGenesisRoot(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 2
	cfg.SlotsPerHistoricalRoot = 8
	headState := state.New(&cfg)
	headState.SetVersion(clparams.GloasVersion)
	require.NoError(t, headState.SetSlot(10))
	currentRoot := common.Hash{1}
	nextRoot := common.Hash{2}
	require.NoError(t, headState.SetBlockRootAt(7, currentRoot))
	require.NoError(t, headState.SetBlockRootAt(1, nextRoot))

	event, err := BuildHeadV2Data(&cfg, headState, 10, common.Hash{3}, common.Hash{4}, "full", false)
	require.NoError(t, err)
	require.Equal(t, currentRoot, event.Data.CurrentEpochDependentRoot)
	require.Equal(t, nextRoot, event.Data.NextEpochDependentRoot)
}

func TestBuildHeadV2DataAroundIzarForkUsesTheLastBlockBeforeTheFork(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.IzarForkEpoch = 10
	spe := cfg.SlotsPerEpoch
	lastBeforeFork := cfg.IzarForkEpoch*spe - 1
	twoEpochsBack, oneEpochBack, forkRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}
	headRoot := common.Hash{4}

	tests := []struct {
		name                  string
		slot                  uint64
		currentRoot, nextRoot common.Hash
	}{
		{name: "epoch_before_fork", slot: lastBeforeFork - 3, currentRoot: twoEpochsBack, nextRoot: headRoot},
		{name: "fork_epoch", slot: lastBeforeFork + 4, currentRoot: forkRoot, nextRoot: forkRoot},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			headState := state.New(&cfg)
			headState.SetVersion(clparams.GloasVersion)
			require.NoError(t, headState.SetSlot(test.slot))
			require.NoError(t, headState.SetBlockRootAt(int((lastBeforeFork-2*spe)%cfg.SlotsPerHistoricalRoot), twoEpochsBack))
			require.NoError(t, headState.SetBlockRootAt(int((lastBeforeFork-spe)%cfg.SlotsPerHistoricalRoot), oneEpochBack))
			if test.slot > lastBeforeFork {
				require.NoError(t, headState.SetBlockRootAt(int(lastBeforeFork%cfg.SlotsPerHistoricalRoot), forkRoot))
			}

			event, err := BuildHeadV2Data(&cfg, headState, test.slot, headRoot, common.Hash{5}, "full", false)
			require.NoError(t, err)
			require.Equal(t, test.currentRoot, event.Data.CurrentEpochDependentRoot)
			require.Equal(t, test.nextRoot, event.Data.NextEpochDependentRoot)
		})
	}
}

func TestDutyDependentRootSlotNoUnderflow(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	tests := []struct {
		name                 string
		epoch                uint64
		usePreviousEpochRule bool
		wantSlot             uint64
	}{
		{"proposer_epoch0", 0, false, 0},
		{"attester_epoch0", 0, true, 0},
		{"attester_epoch1", 1, true, 0},
		{"proposer_epoch1", 1, false, 31},
		{"attester_epoch2", 2, true, 31},
		{"proposer_epoch2", 2, false, 63},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.wantSlot, DutyDependentRootSlot(&cfg, tc.epoch, tc.usePreviousEpochRule))
		})
	}
}

func TestDutyDependentRootSlotAtIzarForkEpoch(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.IzarForkEpoch = 10
	lastSlotBeforeFork := cfg.IzarForkEpoch*cfg.SlotsPerEpoch - 1
	require.Equal(t, lastSlotBeforeFork, DutyDependentRootSlot(&cfg, cfg.IzarForkEpoch, true))
	require.Equal(t, lastSlotBeforeFork, DutyDependentRootSlot(&cfg, cfg.IzarForkEpoch, false))
	require.Equal(t, lastSlotBeforeFork, DutyDependentRootSlot(&cfg, cfg.IzarForkEpoch+1, true))
	require.Equal(t, lastSlotBeforeFork-cfg.SlotsPerEpoch, DutyDependentRootSlot(&cfg, cfg.IzarForkEpoch-1, false))
	require.Equal(t, lastSlotBeforeFork-2*cfg.SlotsPerEpoch, DutyDependentRootSlot(&cfg, cfg.IzarForkEpoch-1, true))
}

func TestGloasEventFeedsDoNotBlockOnSlowSubscriber(t *testing.T) {
	tests := []struct {
		name      string
		subscribe func(*EventEmitter, chan *EventStream) func()
		send      func(*EventEmitter) int
	}{
		{
			name: "payload_attestation_message",
			subscribe: func(emitter *EventEmitter, ch chan *EventStream) func() {
				sub := emitter.Operation().Subscribe(ch)
				return sub.Unsubscribe
			},
			send: func(emitter *EventEmitter) int {
				return emitter.Operation().SendPayloadAttestationMessage(&VersionedPayloadAttestationMessage{Version: "gloas"})
			},
		},
		{
			name: "execution_payload_bid",
			subscribe: func(emitter *EventEmitter, ch chan *EventStream) func() {
				sub := emitter.Operation().Subscribe(ch)
				return sub.Unsubscribe
			},
			send: func(emitter *EventEmitter) int {
				return emitter.Operation().SendExecutionPayloadBid(&VersionedSignedExecutionPayloadBid{Version: "gloas"})
			},
		},
		{
			name: "execution_payload_available",
			subscribe: func(emitter *EventEmitter, ch chan *EventStream) func() {
				sub := emitter.Operation().Subscribe(ch)
				return sub.Unsubscribe
			},
			send: func(emitter *EventEmitter) int {
				return emitter.Operation().SendExecutionPayloadAvailable(&ExecutionPayloadAvailableData{})
			},
		},
		{
			name: "execution_payload",
			subscribe: func(emitter *EventEmitter, ch chan *EventStream) func() {
				sub := emitter.Operation().Subscribe(ch)
				return sub.Unsubscribe
			},
			send: func(emitter *EventEmitter) int {
				return emitter.Operation().SendExecutionPayload(&ExecutionPayloadData{})
			},
		},
		{
			name: "execution_payload_gossip",
			subscribe: func(emitter *EventEmitter, ch chan *EventStream) func() {
				sub := emitter.Operation().Subscribe(ch)
				return sub.Unsubscribe
			},
			send: func(emitter *EventEmitter) int {
				return emitter.Operation().SendExecutionPayloadGossip(&ExecutionPayloadGossipData{})
			},
		},
		{
			name: "proposer_preferences",
			subscribe: func(emitter *EventEmitter, ch chan *EventStream) func() {
				sub := emitter.Operation().Subscribe(ch)
				return sub.Unsubscribe
			},
			send: func(emitter *EventEmitter) int {
				return emitter.Operation().SendProposerPreferences(&VersionedSignedProposerPreferences{})
			},
		},
		{
			name: "head_v2",
			subscribe: func(emitter *EventEmitter, ch chan *EventStream) func() {
				sub := emitter.State().Subscribe(ch)
				return sub.Unsubscribe
			},
			send: func(emitter *EventEmitter) int { return emitter.State().SendHeadV2(&HeadV2Data{}) },
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			emitter := NewEventEmitter()
			unsubscribe := test.subscribe(emitter, make(chan *EventStream))
			defer unsubscribe()
			completed := make(chan int, 1)
			go func() { completed <- test.send(emitter) }()
			select {
			case delivered := <-completed:
				require.Zero(t, delivered)
			case <-time.After(time.Second):
				t.Fatal("Gloas event emission blocked on a slow subscriber")
			}
		})
	}
}

func TestHeadEventEmissionIsSerialized(t *testing.T) {
	emitter := NewEventEmitter()
	entered := make(chan struct{})
	release := make(chan struct{})
	second := make(chan struct{})
	go emitter.WithHeadEventLock(func() {
		close(entered)
		<-release
	})
	<-entered
	go emitter.WithHeadEventLock(func() { close(second) })
	select {
	case <-second:
		t.Fatal("second head event entered before the first completed")
	case <-time.After(10 * time.Millisecond):
	}
	close(release)
	select {
	case <-second:
	case <-time.After(time.Second):
		t.Fatal("second head event did not progress")
	}
}

func TestGloasEventFeeds(t *testing.T) {
	emitter := NewEventEmitter()
	stateEvents := make(chan *EventStream, 1)
	stateSubscription := emitter.State().Subscribe(stateEvents)
	defer stateSubscription.Unsubscribe()
	operationEvents := make(chan *EventStream, 3)
	operationSubscription := emitter.Operation().Subscribe(operationEvents)
	defer operationSubscription.Unsubscribe()

	head := &HeadV2Data{Version: "gloas", Data: HeadV2Content{Block: common.Hash{1}, PayloadStatus: "full"}}
	emitter.State().SendHeadV2(head)
	require.Equal(t, &EventStream{Event: StateHeadV2, Data: head}, <-stateEvents)

	payload := &ExecutionPayloadData{BlockRoot: common.Hash{2}}
	emitter.Operation().SendExecutionPayload(payload)
	require.Equal(t, &EventStream{Event: OpExecutionPayload, Data: payload}, <-operationEvents)
	payloadGossip := &ExecutionPayloadGossipData{BlockRoot: common.Hash{2}}
	emitter.Operation().SendExecutionPayloadGossip(payloadGossip)
	require.Equal(t, &EventStream{Event: OpExecutionPayloadGossip, Data: payloadGossip}, <-operationEvents)

	preferences := &VersionedSignedProposerPreferences{Version: "gloas", Data: &cltypes.SignedProposerPreferences{}}
	emitter.Operation().SendProposerPreferences(preferences)
	require.Equal(t, &EventStream{Event: OpProposerPreferences, Data: preferences}, <-operationEvents)
}
