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

package forkchoice

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

func newPendingVotesTestStore(gloas bool) *ForkChoiceStore {
	cfg := clparams.MainnetBeaconConfig
	if gloas {
		cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
		cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0
		cfg.InitializeForkSchedule()
	}
	f := newGloasWeightTreeTestStore()
	f.beaconCfg = &cfg
	f.proposerBoostRoot.Store(common.Hash{})
	return f
}

func (f *ForkChoiceStore) tickToSlot(slot uint64) {
	f.OnTick(slot * f.beaconCfg.SecondsPerSlot * 1000)
}

func TestPendingVotes(t *testing.T) {
	first, second := common.Hash{1}, common.Hash{2}
	for name, gloas := range map[string]bool{"pre-Gloas": false, "Gloas": true} {
		t.Run(name, func(t *testing.T) {
			f := newPendingVotesTestStore(gloas)
			vote := func(slot uint64, root common.Hash, indices ...uint64) {
				f.ProcessAttestingIndicies(&solid.Attestation{Data: &solid.AttestationData{Slot: slot, BeaconBlockRoot: root}}, indices)
			}
			requireVote := func(index uint64, root common.Hash) {
				t.Helper()
				message, _ := f.getLatestMessage(index)
				require.Equal(t, root, message.Root)
			}
			f.tickToSlot(3)

			vote(2, first, 0)
			requireVote(0, first) // the vote's slot has passed

			const cached = 0xbe
			f.headHash = common.Hash{cached}
			vote(3, first, 1, 2)
			vote(3, second, 1) // the first vote of a validator in a slot wins
			vote(4, second, 3) // gossip admits the next slot within the clock disparity
			for index := range uint64(3) {
				requireVote(index+1, common.Hash{})
			}
			require.Equal(t, common.Hash{cached}, f.headHash, "a pending vote must keep the cached head")
			f.setUnequivocating(2)

			f.tickToSlot(4)
			requireVote(1, first)
			requireVote(2, common.Hash{}) // equivocated while the vote was pending
			requireVote(3, common.Hash{})

			f.tickToSlot(7) // one tick can cross several slots
			requireVote(3, second)
			require.Empty(t, f.pendingVotes)
		})
	}
}

// A tick stores the time before its slot start runs. A vote that arrives in between must not count before that slot
// start either.
func TestVoteBeforeTheDeferredSlotStartIsPending(t *testing.T) {
	f := newPendingVotesTestStore(false)
	f.mu.Lock()
	f.OnTick(2 * f.beaconCfg.SecondsPerSlot * 1000)
	require.Equal(t, uint64(2), f.Slot())
	require.Zero(t, f.slotStartsRunThrough)
	f.updateLatestMessages(&solid.Attestation{Data: &solid.AttestationData{Slot: 1, BeaconBlockRoot: common.Hash{1}}}, []uint64{0})
	_, has := f.getLatestMessage(0)
	require.False(t, has)
	f.mu.Unlock()

	f.mu.Lock()
	defer f.mu.Unlock()
	f.runSlotStartsToStoreSlotLocked()
	message, has := f.getLatestMessage(0)
	require.True(t, has)
	require.Equal(t, common.Hash{1}, message.Root)
}

// The votes of the last pre-Gloas slot are applied at the first Gloas slot, with the Gloas rules.
func TestPendingVotesAcrossTheGloasFork(t *testing.T) {
	f := newPendingVotesTestStore(true)
	f.beaconCfg.GloasForkEpoch = 1
	f.beaconCfg.InitializeForkSchedule()
	last := f.beaconCfg.SlotsPerEpoch - 1
	f.tickToSlot(last)
	f.ProcessAttestingIndicies(&solid.Attestation{Data: &solid.AttestationData{Slot: last - 1, BeaconBlockRoot: common.Hash{1}}}, []uint64{0})
	f.ProcessAttestingIndicies(&solid.Attestation{Data: &solid.AttestationData{Slot: last, BeaconBlockRoot: common.Hash{2}}}, []uint64{0})

	f.mu.Lock()
	defer f.mu.Unlock()
	f.applyPendingVotes(last + 1)
	message, _ := f.getLatestMessage(0)
	require.Equal(t, LatestMessage{Slot: last, Root: common.Hash{2}}, message)
}

// The votes of a slot start from an empty queue, whatever an earlier slot queued.
func TestPendingVotesOfALaterSlot(t *testing.T) {
	f := newPendingVotesTestStore(true)
	vote := func(slot uint64, root common.Hash) {
		f.ProcessAttestingIndicies(&solid.Attestation{Data: &solid.AttestationData{Slot: slot, BeaconBlockRoot: root}}, []uint64{0})
	}
	f.tickToSlot(1)
	vote(1, common.Hash{1})
	f.tickToSlot(2)
	vote(2, common.Hash{2})
	f.tickToSlot(3)
	message, _ := f.getLatestMessage(0)
	require.Equal(t, common.Hash{2}, message.Root)
}

// Two queued slots never share the reused queue, so a slot start applies only the votes of its previous slot.
func TestPendingVotesOfTwoQueuedSlots(t *testing.T) {
	f := newPendingVotesTestStore(true)
	vote := func(slot uint64, root common.Hash, index uint64) {
		f.ProcessAttestingIndicies(&solid.Attestation{Data: &solid.AttestationData{Slot: slot, BeaconBlockRoot: root}}, []uint64{index})
	}
	f.tickToSlot(1)
	vote(1, common.Hash{1}, 0)
	f.tickToSlot(2)
	vote(2, common.Hash{2}, 1)
	vote(3, common.Hash{3}, 2)
	f.tickToSlot(3)
	message, _ := f.getLatestMessage(1)
	require.Equal(t, common.Hash{2}, message.Root)
	_, has := f.getLatestMessage(2)
	require.False(t, has, "a vote must not count before its slot has passed")
	f.tickToSlot(4)
	message, _ = f.getLatestMessage(2)
	require.Equal(t, common.Hash{3}, message.Root)
}

// The start of a slot keeps the applied queue for the next queued slot, so queueing does not allocate a queue.
func TestPendingVotesReuseTheAppliedQueue(t *testing.T) {
	f := newPendingVotesTestStore(false)
	f.mu.Lock()
	defer f.mu.Unlock()
	slot := uint64(0)
	require.Zero(t, testing.AllocsPerRun(10, func() {
		f.queueVotes(LatestMessage{Slot: slot}, []uint64{0})
		slot++
		f.applyPendingVotes(slot)
	}))
}

// Until the start of the first Gloas slot runs, a vote whose slot has passed counts with the pre-Gloas rules.
func TestVoteBeforeTheDeferredFirstGloasSlotStart(t *testing.T) {
	f := newPendingVotesTestStore(true)
	f.beaconCfg.GloasForkEpoch = 1
	f.beaconCfg.InitializeForkSchedule()
	last := f.beaconCfg.SlotsPerEpoch - 1
	f.setTimeWithSlotStartsRun(last * f.beaconCfg.SecondsPerSlot * 1000)
	f.timeMs.Store((last + 1) * f.beaconCfg.SecondsPerSlot * 1000)

	f.mu.Lock()
	defer f.mu.Unlock()
	f.updateLatestMessages(&solid.Attestation{Data: &solid.AttestationData{Slot: last - 1, BeaconBlockRoot: common.Hash{1}, CommitteeIndex: 1}}, []uint64{0})
	message, _ := f.getLatestMessage(0)
	require.Equal(t, LatestMessage{Slot: last - 1, Root: common.Hash{1}}, message)
}

func TestHezeVotesAtIzarFork(t *testing.T) {
	const first = 3 * 32
	for _, tc := range []struct {
		name       string
		slot       uint64
		beforeVote func(*ForkChoiceStore)
	}{
		{name: "pending", slot: first - 1, beforeVote: func(*ForkChoiceStore) {}},
		{name: "late", slot: first - 1, beforeVote: func(f *ForkChoiceStore) { f.tickToSlot(first) }},
		{name: "late, before the first Izar slot start runs", slot: first - 2, beforeVote: func(f *ForkChoiceStore) {
			f.timeMs.Store(first * f.beaconCfg.SecondsPerSlot * 1000)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPendingVotesTestStore(true)
			f.beaconCfg.HezeForkEpoch, f.beaconCfg.IzarForkEpoch = 0, 3
			f.beaconCfg.InitializeForkSchedule()
			require.Equal(t, uint64(first), f.beaconCfg.IzarForkEpoch*f.beaconCfg.SlotsPerEpoch)
			f.setTimeWithSlotStartsRun((first - 1) * f.beaconCfg.SecondsPerSlot * 1000)

			tc.beforeVote(f)
			f.ProcessAttestingIndicies(&solid.Attestation{Data: &solid.AttestationData{
				Slot: tc.slot, BeaconBlockRoot: common.Hash{1}, Target: solid.Checkpoint{Epoch: f.beaconCfg.IzarForkEpoch - 1},
			}}, []uint64{0})
			f.tickToSlot(first)

			require.Empty(t, f.pendingVotes)
			message, has := f.getLatestMessage(0)
			require.False(t, has, "counted Heze vote at Izar: %+v", message)
		})
	}
}

func TestVotesOfOneAttestationAreNotSplitAtTheIzarFork(t *testing.T) {
	const validators = 20_000
	indices := make([]uint64, validators)
	for i := range indices {
		indices[i] = uint64(i)
	}
	for round := range 40 {
		f := newPendingVotesTestStore(true)
		f.beaconCfg.HezeForkEpoch, f.beaconCfg.IzarForkEpoch = 0, 3
		f.beaconCfg.InitializeForkSchedule()
		first := f.beaconCfg.IzarForkEpoch * f.beaconCfg.SlotsPerEpoch
		f.setTimeWithSlotStartsRun((first - 1) * f.beaconCfg.SecondsPerSlot * 1000)

		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(time.Duration(round) * 50 * time.Microsecond)
			f.timeMs.Store(first * f.beaconCfg.SecondsPerSlot * 1000)
		})
		f.ProcessAttestingIndicies(&solid.Attestation{Data: &solid.AttestationData{
			Slot: first - 2, BeaconBlockRoot: common.Hash{1}, Target: solid.Checkpoint{Epoch: f.beaconCfg.IzarForkEpoch - 1},
		}}, indices)
		wg.Wait()

		counted := 0
		for _, index := range indices {
			if _, has := f.getLatestMessage(index); has {
				counted++
			}
		}
		require.Contains(t, []int{0, validators}, counted, "round %d", round)
	}
}
