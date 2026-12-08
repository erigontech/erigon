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

package raw

import (
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
)

// targetBalanceCache holds, for the state's current and previous epoch, the sum of the effective balance of
// every unslashed validator that is active in that epoch and has TIMELY_TARGET in that epoch's participation.
type targetBalanceCache struct {
	valid    bool
	epoch    uint64
	previous uint64
	current  uint64
}

func (b *BeaconState) epoch() uint64 {
	return b.slot / b.beaconConfig.SlotsPerEpoch
}

// CachedTargetBalances returns the cached sums, or false if they must be computed by a registry scan.
func (b *BeaconState) CachedTargetBalances() (previous, current uint64, ok bool) {
	if !b.targetCacheLive() {
		return 0, 0, false
	}
	return b.targetBalances.previous, b.targetBalances.current, true
}

// SetCachedTargetBalances stores sums computed for the state as it is now.
func (b *BeaconState) SetCachedTargetBalances(previous, current uint64) {
	b.targetBalances = targetBalanceCache{valid: true, epoch: b.epoch(), previous: previous, current: current}
}

func (b *BeaconState) invalidateTargetBalances() {
	b.targetBalances.valid = false
}

func (b *BeaconState) targetCacheLive() bool {
	if b.targetBalances.valid && (b.version < clparams.AltairVersion || b.targetBalances.epoch != b.epoch()) {
		b.targetBalances.valid = false
	}
	return b.targetBalances.valid
}

func (b *BeaconState) targetContribution(index int) (previous, current uint64) {
	v := b.validators.Get(index)
	if v.Slashed() {
		return 0, 0
	}
	flag := int(b.beaconConfig.TimelyTargetFlagIndex)
	currentEpoch := b.epoch()
	if v.Active(currentEpoch) && index < b.currentEpochParticipation.Length() &&
		cltypes.ParticipationFlags(b.currentEpochParticipation.Get(index)).HasFlag(flag) {
		current = v.EffectiveBalance()
	}
	previousEpoch := currentEpoch
	if previousEpoch > 0 {
		previousEpoch--
	}
	if v.Active(previousEpoch) && index < b.previousEpochParticipation.Length() &&
		cltypes.ParticipationFlags(b.previousEpochParticipation.Get(index)).HasFlag(flag) {
		previous = v.EffectiveBalance()
	}
	return previous, current
}

// updateTargetBalances applies change and keeps a live cache in sync with the one validator it touches.
func (b *BeaconState) updateTargetBalances(index int, change func()) {
	if !b.targetCacheLive() {
		change()
		return
	}
	oldPrevious, oldCurrent := b.targetContribution(index)
	change()
	newPrevious, newCurrent := b.targetContribution(index)
	b.targetBalances.previous += newPrevious - oldPrevious
	b.targetBalances.current += newCurrent - oldCurrent
}

// adjustTargetBalancesForParticipation is called before the participation of one validator changes from old to new.
func (b *BeaconState) adjustTargetBalancesForParticipation(isCurrentEpoch bool, index int, old, new cltypes.ParticipationFlags) {
	flag := int(b.beaconConfig.TimelyTargetFlagIndex)
	hadTarget, hasTarget := old.HasFlag(flag), new.HasFlag(flag)
	if hadTarget == hasTarget {
		return
	}
	v := b.validators.Get(index)
	epoch := b.epoch()
	total := &b.targetBalances.current
	if !isCurrentEpoch {
		total = &b.targetBalances.previous
		if epoch > 0 {
			epoch--
		}
	}
	if v.Slashed() || !v.Active(epoch) {
		return
	}
	if hasTarget {
		*total += v.EffectiveBalance()
	} else {
		*total -= v.EffectiveBalance()
	}
}
