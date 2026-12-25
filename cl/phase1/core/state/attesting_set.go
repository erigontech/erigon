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
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state/shuffling"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
)

type CoreRank struct {
	BalanceDeficit uint64
	Hash           uint64
	Index          uint64
}

func compareCoreRanks(a, b CoreRank) int {
	if c := cmp.Compare(a.BalanceDeficit, b.BalanceDeficit); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Hash, b.Hash); c != 0 {
		return c
	}
	return cmp.Compare(a.Index, b.Index)
}

func orbitSeed(s abstract.BeaconState, epoch uint64) common.Hash {
	cfg := s.BeaconConfig()
	mixPos := (epoch + cfg.EpochsPerHistoricalVector - cfg.MinSeedLookahead - 1) % cfg.EpochsPerHistoricalVector
	return shuffling.GetSeed(s.GetRandaoMix(int(mixPos)), epoch, cfg.DomainOrbit)
}

func GetAttestingSet(s abstract.BeaconState, epoch uint64) (*solid.AttestingSet, error) {
	cfg := s.BeaconConfig()
	sets := s.GetAttestingSets()
	if sets == nil || sets.Length() != int(cfg.AttestingSetEpochs) {
		return nil, errors.New("attesting sets not initialized")
	}
	set := sets.Get(int(epoch % cfg.AttestingSetEpochs))
	if set == nil || set.Epoch != epoch {
		var got uint64
		if set != nil {
			got = set.Epoch
		}
		return nil, fmt.Errorf("attesting set epoch mismatch: got %d, want %d", got, epoch)
	}
	return set, nil
}

func GetAttestingCandidates(s abstract.BeaconState, epoch uint64) []uint64 {
	var candidates []uint64
	s.ForEachValidator(func(v solid.ValidatorView, idx int, _ int) bool {
		if v.Active(epoch) && !v.Slashed() {
			candidates = append(candidates, uint64(idx))
		}
		return true
	})
	return candidates
}

func GetTotalActiveStake(s abstract.BeaconState) uint64 {
	epoch := Epoch(s)
	cfg := s.BeaconConfig()
	var total uint64
	s.ForEachValidator(func(v solid.ValidatorView, _ int, _ int) bool {
		if v.Active(epoch) {
			total += v.EffectiveBalance()
		}
		return true
	})
	return max(total, cfg.EffectiveBalanceIncrement)
}

func GetTotalCoreBalance(s abstract.BeaconState) (uint64, error) {
	set, err := GetAttestingSet(s, Epoch(s))
	if err != nil {
		return 0, err
	}
	var total uint64
	for i := range set.Core.Length() {
		eb, err := s.ValidatorEffectiveBalance(int(set.Core.Get(i)))
		if err != nil {
			return 0, err
		}
		total += eb
	}
	return max(total, s.BeaconConfig().EffectiveBalanceIncrement), nil
}

func GetCoreTargetBalance(s abstract.BeaconState, epoch uint64) (uint64, error) {
	currentEpoch := Epoch(s)
	previousEpoch := PreviousEpoch(s)
	if epoch != currentEpoch && epoch != previousEpoch {
		return 0, fmt.Errorf("epoch %d out of range [%d, %d]", epoch, previousEpoch, currentEpoch)
	}
	set, err := GetAttestingSet(s, epoch)
	if err != nil {
		return 0, err
	}
	cfg := s.BeaconConfig()
	targetFlag := int(cfg.TimelyTargetFlagIndex)
	participation := s.EpochParticipation(epoch == currentEpoch)
	var total uint64
	for i := range set.Core.Length() {
		index := set.Core.Get(i)
		v, err := s.ValidatorForValidatorIndex(int(index))
		if err != nil {
			return 0, err
		}
		if v.Slashed() {
			continue
		}
		if cltypes.ParticipationFlags(participation.Get(int(index))).HasFlag(targetFlag) {
			total += v.EffectiveBalance()
		}
	}
	return max(total, cfg.EffectiveBalanceIncrement), nil
}

func GetAttesterBaseReward(s abstract.BeaconState, index, epoch uint64) (uint64, error) {
	baseReward, err := s.BaseReward(index)
	if err != nil {
		return 0, err
	}
	set, err := GetAttestingSet(s, epoch)
	if err != nil {
		return 0, err
	}
	orbitLen := uint64(set.Orbit.Length())
	if orbitLen == 0 || !set.Orbit.Contains(index) {
		return baseReward, nil
	}
	return baseReward * set.OrbitCandidateCount / orbitLen, nil
}

func GetCoreEntryChurnLimit(s abstract.BeaconState) uint64 {
	return GetExitChurnLimit(s)
}

func coreRankWithSeed(s abstract.BeaconState, seed common.Hash, index uint64) (CoreRank, error) {
	eb, err := s.ValidatorEffectiveBalance(int(index))
	if err != nil {
		return CoreRank{}, err
	}
	maxEB := s.BeaconConfig().MaxEffectiveBalanceIzar
	if eb > maxEB {
		return CoreRank{}, fmt.Errorf("validator %d effective balance %d exceeds max %d", index, eb, maxEB)
	}
	var buf [40]byte
	copy(buf[:32], seed[:])
	binary.LittleEndian.PutUint64(buf[32:], index)
	digest := crypto.Sha256(buf[:])
	return CoreRank{
		BalanceDeficit: maxEB - eb,
		Hash:           binary.LittleEndian.Uint64(digest[:8]),
		Index:          index,
	}, nil
}

func GetCoreRank(s abstract.BeaconState, epoch, index uint64) (CoreRank, error) {
	return coreRankWithSeed(s, orbitSeed(s, epoch), index)
}

func sortByCoreRank(s abstract.BeaconState, epoch uint64, indices []uint64) ([]uint64, error) {
	return sortByCoreRankWithSeed(s, orbitSeed(s, epoch), indices)
}

func sortByCoreRankWithSeed(s abstract.BeaconState, seed common.Hash, indices []uint64) ([]uint64, error) {
	ranked := make([]CoreRank, len(indices))
	for i, index := range indices {
		rank, err := coreRankWithSeed(s, seed, index)
		if err != nil {
			return nil, err
		}
		ranked[i] = rank
	}
	slices.SortFunc(ranked, compareCoreRanks)
	out := make([]uint64, len(ranked))
	for i, rank := range ranked {
		out[i] = rank.Index
	}
	return out, nil
}

func ComputeCoreIndicesAndUpdateChurn(s abstract.BeaconState, epoch uint64) ([]uint64, error) {
	if epoch == 0 {
		return nil, errors.New("cannot compute core indices for genesis epoch")
	}
	cfg := s.BeaconConfig()
	previousSet, err := GetAttestingSet(s, epoch-1)
	if err != nil {
		return nil, err
	}
	previousCore := previousSet.Core.Values()
	coreSet := make(map[uint64]struct{}, len(previousCore))
	for _, index := range previousCore {
		v, err := s.ValidatorForValidatorIndex(int(index))
		if err != nil {
			return nil, err
		}
		if v.Active(epoch) {
			coreSet[index] = struct{}{}
		}
	}
	if InactivityLeaking(s) && len(coreSet) > 0 {
		kept := make([]uint64, 0, len(coreSet))
		for _, index := range previousCore {
			if _, ok := coreSet[index]; ok {
				kept = append(kept, index)
			}
		}
		return kept, nil
	}

	budget := s.GetCoreEntryBalance() + GetCoreEntryChurnLimit(s)
	seed := orbitSeed(s, epoch)

	eligibleSet := make(map[uint64]struct{}, len(coreSet))
	for index := range coreSet {
		eligibleSet[index] = struct{}{}
	}
	for _, index := range GetAttestingCandidates(s, epoch) {
		v, err := s.ValidatorForValidatorIndex(int(index))
		if err != nil {
			return nil, err
		}
		if v.ExitEpoch() == cfg.FarFutureEpoch {
			eligibleSet[index] = struct{}{}
		}
	}
	eligible := make([]uint64, 0, len(eligibleSet))
	for index := range eligibleSet {
		eligible = append(eligible, index)
	}
	target, err := sortByCoreRankWithSeed(s, seed, eligible)
	if err != nil {
		return nil, err
	}
	coreSize := int(cfg.CoreSize)
	if len(target) > coreSize {
		target = target[:coreSize]
	}

	var entrants []uint64
	for _, index := range target {
		if _, inCore := coreSet[index]; !inCore {
			entrants = append(entrants, index)
		}
	}
	coreIndices := make([]uint64, 0, len(coreSet))
	for index := range coreSet {
		coreIndices = append(coreIndices, index)
	}
	staying, err := sortByCoreRankWithSeed(s, seed, coreIndices)
	if err != nil {
		return nil, err
	}

	var admitted []uint64
	for _, index := range entrants {
		cost, err := s.ValidatorEffectiveBalance(int(index))
		if err != nil {
			return nil, err
		}
		displaces := len(staying)+len(admitted) >= coreSize
		if displaces {
			displacedEB, err := s.ValidatorEffectiveBalance(int(staying[len(staying)-1]))
			if err != nil {
				return nil, err
			}
			cost += 2 * displacedEB
		}
		if cost > budget {
			break
		}
		if displaces {
			staying = staying[:len(staying)-1]
		}
		admitted = append(admitted, index)
		budget -= cost
	}

	if len(admitted) < len(entrants) {
		s.SetCoreEntryBalance(budget)
	} else {
		s.SetCoreEntryBalance(0)
	}
	combined := make([]uint64, 0, len(staying)+len(admitted))
	combined = append(combined, staying...)
	combined = append(combined, admitted...)
	return sortByCoreRankWithSeed(s, seed, combined)
}

func ComputeOrbitIndices(s abstract.BeaconState, epoch uint64, orbitCandidates []uint64) ([]uint64, error) {
	cfg := s.BeaconConfig()
	seed := orbitSeed(s, epoch)
	total := uint64(len(orbitCandidates))
	orbitLen := min(cfg.OrbitSize, total)
	orbit := make([]uint64, orbitLen)
	if orbitLen > 0 {
		preInputs := shuffling.ComputeShuffledIndexPreInputs(cfg, seed)
		for i := range orbitLen {
			shuffled, err := shuffling.ComputeShuffledIndex(cfg, i, total, seed, preInputs, crypto.Sha256)
			if err != nil {
				return nil, err
			}
			orbit[i] = orbitCandidates[shuffled]
		}
	}
	slices.Sort(orbit)
	return orbit, nil
}

func InitializeAttestingSets(s abstract.BeaconState) error {
	cfg := s.BeaconConfig()
	epoch := Epoch(s)
	epochs := int(cfg.AttestingSetEpochs)
	limit := int(cfg.AttestingSetLimit)
	sets := solid.NewAttestingSets(epochs, limit)
	if epoch > 0 {
		prevEpoch := epoch - 1
		sets.Set(int(prevEpoch%cfg.AttestingSetEpochs), solid.NewAttestingSet(
			prevEpoch,
			solid.NewAttestingSetIndices(limit),
			solid.NewAttestingSetIndices(limit),
			0,
		))
	}

	var coreCandidates []uint64
	for _, index := range GetAttestingCandidates(s, epoch) {
		v, err := s.ValidatorForValidatorIndex(int(index))
		if err != nil {
			return err
		}
		if v.ExitEpoch() == cfg.FarFutureEpoch {
			coreCandidates = append(coreCandidates, index)
		}
	}
	ranked, err := sortByCoreRank(s, epoch, coreCandidates)
	if err != nil {
		return err
	}
	coreIndices := ranked[:min(int(cfg.CoreSize), len(ranked))]
	coreSet := make(map[uint64]struct{}, len(coreIndices))
	for _, index := range coreIndices {
		coreSet[index] = struct{}{}
	}

	for _, nextEpoch := range []uint64{epoch, epoch + 1} {
		var orbitCandidates []uint64
		for _, index := range GetAttestingCandidates(s, nextEpoch) {
			if _, inCore := coreSet[index]; !inCore {
				orbitCandidates = append(orbitCandidates, index)
			}
		}
		orbitIndices, err := ComputeOrbitIndices(s, nextEpoch, orbitCandidates)
		if err != nil {
			return err
		}
		sets.Set(int(nextEpoch%cfg.AttestingSetEpochs), solid.NewAttestingSet(
			nextEpoch,
			solid.NewAttestingSetIndices(limit, coreIndices...),
			solid.NewAttestingSetIndices(limit, orbitIndices...),
			uint64(len(orbitCandidates)),
		))
	}
	s.SetAttestingSets(sets)
	return nil
}
