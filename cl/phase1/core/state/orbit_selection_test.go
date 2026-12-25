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

package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/caches"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
)

func newW12IzarState(t *testing.T, cfg *clparams.BeaconChainConfig, core, orbit []uint64) *CachingBeaconState {
	t.Helper()
	const epoch = uint64(10)
	ebs := make([]uint64, 96)
	for i := range ebs {
		if i%2 == 0 {
			ebs[i] = 8192e9
		} else {
			ebs[i] = 4096e9
		}
	}
	s := newIzarTestState(t, cfg, epoch, ebs)
	require.NoError(t, s.SetValidatorSlashed(95, true))

	mix := crypto.Sha256([]byte("w12-mix-10"))
	mixIdx := int((epoch + cfg.EpochsPerHistoricalVector - cfg.MinSeedLookahead - 1) % cfg.EpochsPerHistoricalVector)
	require.NoError(t, s.SetRandaoMixAt(mixIdx, mix))

	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	sets.Set(int(epoch%cfg.AttestingSetEpochs), solid.NewAttestingSet(
		epoch,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), core...),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), orbit...),
		uint64(len(orbit)),
	))
	s.SetAttestingSets(sets)
	return s
}

func w12Sets() (core1, orbit1, core2, orbit2 []uint64) {
	for i := uint64(0); i < 64; i += 2 {
		core1 = append(core1, i)
	}
	for i := uint64(1); i < 32; i += 2 {
		orbit1 = append(orbit1, i)
	}
	for i := uint64(32); i < 96; i += 2 {
		core2 = append(core2, i)
	}
	for i := uint64(33); i < 64; i += 2 {
		orbit2 = append(orbit2, i)
	}
	return core1, orbit1, core2, orbit2
}

func TestGetActiveValidatorsIndicesIzar(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	core1, orbit1, _, _ := w12Sets()
	s := newW12IzarState(t, &cfg, core1, orbit1)

	want := []uint32{
		0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
		16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
		32, 34, 36, 38, 40, 42, 44, 46, 48, 50, 52, 54, 56, 58, 60, 62,
	}
	require.Equal(t, want, s.GetActiveValidatorsIndices(10))

	// Epoch not present in attesting_sets must not fall back to all active validators.
	require.Empty(t, s.GetActiveValidatorsIndices(9))
	require.Empty(t, s.GetActiveValidatorsIndices(13))

	uninit := newIzarTestState(t, &cfg, 10, []uint64{32e9, 32e9})
	require.Empty(t, uninit.GetActiveValidatorsIndices(10))
}

func TestGetBeaconProposerIndicesIzarDrawsFromCandidates(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	core1, orbit1, _, _ := w12Sets()
	s := newW12IzarState(t, &cfg, core1, orbit1)

	// Independent vector from /tmp/orb-ref/w12_orbit_selection.py.
	want := []uint64{
		89, 44, 79, 69, 51, 51, 5, 94, 33, 34, 78, 91, 60, 13, 60, 62,
		42, 79, 22, 6, 82, 17, 62, 83, 24, 18, 71, 94, 84, 28, 46, 70,
	}
	got, err := s.GetBeaconProposerIndices(10)
	require.NoError(t, err)
	require.Equal(t, want, got)

	// Validator 89 is active and unslashed, but outside core1+orbit1.
	active := make(map[uint32]struct{})
	for _, idx := range s.GetActiveValidatorsIndices(10) {
		active[idx] = struct{}{}
	}
	_, inSet := active[89]
	require.False(t, inSet)

	// Slot outside proposer_lookahead must also draw from candidates.
	require.NoError(t, s.SetSlot(12*cfg.SlotsPerEpoch))
	slotProposer, err := s.GetBeaconProposerIndexForSlot(10 * cfg.SlotsPerEpoch)
	require.NoError(t, err)
	require.Equal(t, uint64(89), slotProposer)
}

func TestCommitteeAndPtcUseAttestingSetIzar(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	core1, orbit1, _, _ := w12Sets()
	s := newW12IzarState(t, &cfg, core1, orbit1)

	// Independent vectors from /tmp/orb-ref/w12_orbit_selection.py.
	require.Equal(t, uint64(1), s.CommitteeCount(10))

	comm0, err := s.GetBeaconCommitee(323, 0)
	require.NoError(t, err)
	require.Equal(t, []uint32{2, 0}, comm0)

	commStart, err := s.GetBeaconCommitee(320, 0)
	require.NoError(t, err)
	require.Equal(t, []uint32{28}, commStart)

	ptc, err := s.ComputePTC(323)
	require.NoError(t, err)
	wantPtc := []uint64{
		2, 0, 2, 0, 2, 0, 2, 0, 2, 0, 2, 0, 2, 0, 2, 0,
		2, 0, 2, 0, 2, 0, 2, 0, 2, 0, 2, 0, 2, 0, 2, 0,
	}
	require.Equal(t, wantPtc, ptc)
}

func TestIzarCommitteeCacheIsolation(t *testing.T) {
	prevMain := caches.ShuffledIndiciesCacheGlobal
	prevLookahead := caches.LookaheadShuffledIndiciesCacheGlobal
	prevActive := caches.ActiveValidatorsCacheGlobal
	prevLookaheadActive := caches.LookaheadActiveValidatorsCacheGlobal
	caches.ShuffledIndiciesCacheGlobal = caches.NewShuffledIndiciesCache("shuffled_indicies", caches.MaxShuffledIndiciesCacheSize)
	caches.LookaheadShuffledIndiciesCacheGlobal = caches.NewShuffledIndiciesCache("lookahead_shuffled_indicies", caches.MaxLookaheadShuffledIndiciesCacheSize)
	caches.ActiveValidatorsCacheGlobal = caches.NewActiveValidatorsCache("active_validators", caches.MaxActiveValidatorsCacheSize)
	caches.LookaheadActiveValidatorsCacheGlobal = caches.NewActiveValidatorsCache("lookahead_active_validators", caches.MaxLookaheadActiveValidatorsCacheSize)
	t.Cleanup(func() {
		caches.ShuffledIndiciesCacheGlobal = prevMain
		caches.LookaheadShuffledIndiciesCacheGlobal = prevLookahead
		caches.ActiveValidatorsCacheGlobal = prevActive
		caches.LookaheadActiveValidatorsCacheGlobal = prevLookaheadActive
	})

	cfg := clparams.MainnetBeaconConfig
	cfg.IzarForkEpoch = 10
	core1, orbit1, core2, orbit2 := w12Sets()

	s1 := newW12IzarState(t, &cfg, core1, orbit1)
	s2 := newW12IzarState(t, &cfg, core2, orbit2)
	decisionSlot := 9*cfg.SlotsPerEpoch - 1
	decisionRoot := common.Hash{0xaa}
	require.NoError(t, s1.SetBlockRootAt(int(decisionSlot), decisionRoot))
	require.NoError(t, s2.SetBlockRootAt(int(decisionSlot), decisionRoot))

	// Poison global caches as if a Heze state with the same decision root populated them.
	poison := make([]uint32, 96)
	for i := range poison {
		poison[i] = uint32(95 - i)
	}
	caches.ActiveValidatorsCacheGlobal.Put(10, decisionRoot, poison)
	caches.ShuffledIndiciesCacheGlobal.Put(10, decisionRoot, poison)

	// Two Izar states with identical randao_mix and different attesting sets must not collide.
	comm1, err := s1.GetBeaconCommitee(323, 0)
	require.NoError(t, err)
	require.Equal(t, []uint32{2, 0}, comm1)

	comm2, err := s2.GetBeaconCommitee(323, 0)
	require.NoError(t, err)
	require.Equal(t, []uint32{34, 32}, comm2)

	// Mutating attesting_sets on the same state must not return stale cached committees.
	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	sets.Set(int(10%cfg.AttestingSetEpochs), solid.NewAttestingSet(
		10,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), core2...),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), orbit2...),
		uint64(len(orbit2)),
	))
	s1.SetAttestingSets(sets)
	comm1Updated, err := s1.GetBeaconCommitee(323, 0)
	require.NoError(t, err)
	require.Equal(t, []uint32{34, 32}, comm1Updated)

	// A Heze state and an Izar state with identical randao_mix and decision root must not collide.
	hezeCfg := clparams.MainnetBeaconConfig
	hezeCfg.IzarForkEpoch = 20
	heze := New(&hezeCfg)
	heze.SetVersion(clparams.HezeVersion)
	require.NoError(t, heze.SetSlot(10*hezeCfg.SlotsPerEpoch))
	for i := range 96 {
		v := solid.NewValidator()
		v.SetPublicKey(common.Bytes48{47: byte(i + 1)})
		v.SetEffectiveBalance(32e9)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(hezeCfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(hezeCfg.FarFutureEpoch)
		require.NoError(t, heze.AddValidator(v, 32e9))
	}
	mixIdx := int((10 + hezeCfg.EpochsPerHistoricalVector - hezeCfg.MinSeedLookahead - 1) % hezeCfg.EpochsPerHistoricalVector)
	require.NoError(t, heze.SetRandaoMixAt(mixIdx, crypto.Sha256([]byte("w12-mix-10"))))
	require.NoError(t, heze.SetBlockRootAt(int(decisionSlot), decisionRoot))
	require.Equal(t, poison, heze.GetActiveValidatorsIndices(10))
	hezeComm, err := heze.GetBeaconCommitee(323, 0)
	require.NoError(t, err)
	require.NotEqual(t, comm2, hezeComm)
	require.Equal(t, poison[9:12], hezeComm)
}

func TestUpgradeToIzarLookaheadAndPtcConsistentWithAttestingSets(t *testing.T) {
	s := New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(s, izarUpgradePre, int(clparams.HezeVersion)))
	require.NoError(t, s.UpgradeToIzar())

	cfg := s.BeaconConfig()
	epoch := Epoch(s)
	lookahead := s.GetProposerLookahead()
	for i := range cfg.MinSeedLookahead + 1 {
		want, err := s.GetBeaconProposerIndices(epoch + i)
		require.NoError(t, err)
		for j, w := range want {
			require.Equal(t, w, lookahead.Get(int(i*cfg.SlotsPerEpoch)+j))
		}
	}

	window := s.GetPtcWindow()
	for offset := int(cfg.SlotsPerEpoch); offset < window.Length(); offset++ {
		slot := epoch*cfg.SlotsPerEpoch + uint64(offset) - cfg.SlotsPerEpoch
		want, err := s.ComputePTC(slot)
		require.NoError(t, err)
		gotVec := window.Get(offset)
		require.Equal(t, len(want), gotVec.Length())
		for j, w := range want {
			require.Equal(t, w, gotVec.Get(j))
		}
	}
}
