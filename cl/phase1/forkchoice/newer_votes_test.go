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
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

func TestUpdateLatestMessagesMatchesSequentialApply(t *testing.T) {
	const validators, voters = 8000, 6000
	for _, gloasForkEpoch := range []uint64{0, clparams.MainnetBeaconConfig.FarFutureEpoch} {
		cfg := clparams.MainnetBeaconConfig
		cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
		cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0
		cfg.GloasForkEpoch = gloasForkEpoch

		rng := rand.New(rand.NewSource(1))
		// Older, equal and newer than the new vote, by slot and by epoch.
		previous := make([]LatestMessage, validators)
		for i := range previous {
			previous[i] = LatestMessage{Epoch: 9 + uint64(rng.Intn(3)), Slot: 319 + uint64(rng.Intn(3)), Root: common.Hash{1}}
		}
		equivocating := make(map[uint64]bool)
		for i := range validators {
			switch rng.Intn(10) {
			case 0:
				equivocating[uint64(i)] = true
			case 1:
				previous[i] = LatestMessage{} // never voted
			}
		}
		newStore := func() *ForkChoiceStore {
			f := &ForkChoiceStore{beaconCfg: &cfg, latestMessages: newLatestMessagesStore(validators / 2), slotStartsRunThrough: 400}
			for i, m := range previous {
				f.latestMessages.set(i, m)
			}
			for i := range equivocating {
				f.setUnequivocating(i)
			}
			return f
		}

		// Some indices are beyond the store.
		var indices []uint64
		for _, i := range rng.Perm(validators + 100)[:voters] {
			indices = append(indices, uint64(i))
		}
		data := &solid.AttestationData{Slot: 320, CommitteeIndex: 1, BeaconBlockRoot: common.Hash{2}, Target: solid.Checkpoint{Epoch: 10}}
		got, want := newStore(), newStore()

		message := LatestMessage{Epoch: 10, Slot: 320, Root: common.Hash{2}, PayloadPresent: true}
		gloas := want.prepareVoteUpdate(want.slotStartsRunThrough)
		require.Equal(t, gloasForkEpoch == 0, gloas)

		newer := make([]bool, len(indices))
		for i, index := range indices {
			switch {
			case equivocating[index]:
			case index >= validators || previous[index] == (LatestMessage{}):
				newer[i] = true
			case gloas:
				newer[i] = previous[index].Slot < message.Slot
			default:
				newer[i] = previous[index].Epoch < message.Epoch
			}
		}
		require.Equal(t, newer, got.findNewerVotes(message, indices, gloas))

		got.updateLatestMessages(&solid.Attestation{Data: data}, indices)
		for _, index := range indices {
			want.applyLatestMessage(index, message, gloas)
		}
		require.Equal(t, snapshotLatestMessages(want.latestMessages), snapshotLatestMessages(got.latestMessages))
	}
}

func TestUpdateLatestMessagesSmallVoteDoesNotAllocate(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	f := &ForkChoiceStore{beaconCfg: &cfg, latestMessages: newLatestMessagesStore(8), slotStartsRunThrough: 400}
	att := &solid.Attestation{Data: &solid.AttestationData{Slot: 320, BeaconBlockRoot: common.Hash{2}, Target: solid.Checkpoint{Epoch: 10}}}
	indices := []uint64{3}
	f.updateLatestMessages(att, indices)

	require.Zero(t, testing.AllocsPerRun(100, func() { f.updateLatestMessages(att, indices) }))
}
