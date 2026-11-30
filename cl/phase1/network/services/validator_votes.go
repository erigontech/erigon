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

package services

import (
	"sync"

	"github.com/erigontech/erigon/cl/clparams"
)

// validatorVotes records, per target epoch, the validators that already have a valid attestation on gossip. It keeps
// the newest epochs that the gossip slot window can still admit; a vote for an older epoch is never new.
type validatorVotes struct {
	mu       sync.RWMutex
	byEpoch  map[uint64][]uint64 // target epoch -> bitset by validator index
	maxEpoch uint64
	epochs   uint64
}

// validatorVoteEpochs is the most target epochs that the gossip window can admit at one instant. Before Deneb that is
// the slots of the propagation range plus one slot for MAXIMUM_GOSSIP_CLOCK_DISPARITY; the disparity is shorter than
// half a slot, so it widens the window at one end or the other, never both. From Deneb the window is the previous and
// the current epoch, and the disparity at an epoch boundary adds a third, whatever the range.
func validatorVoteEpochs(beaconCfg *clparams.BeaconChainConfig, netCfg *clparams.NetworkConfig) uint64 {
	return max(3, (netCfg.AttestationPropagationSlotRange+beaconCfg.SlotsPerEpoch)/beaconCfg.SlotsPerEpoch+1)
}

func newValidatorVotes(epochs uint64) *validatorVotes {
	return &validatorVotes{byEpoch: make(map[uint64][]uint64), epochs: epochs}
}

func (v *validatorVotes) seen(validatorIndex, epoch uint64) bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	bits := v.byEpoch[epoch]
	word := validatorIndex / 64
	return word < uint64(len(bits)) && bits[word]&(1<<(validatorIndex%64)) != 0
}

// claim records the vote and reports whether it is the validator's first one for the epoch.
func (v *validatorVotes) claim(validatorIndex, epoch uint64) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if epoch+v.epochs <= v.maxEpoch {
		return false
	}
	if epoch > v.maxEpoch {
		v.maxEpoch = epoch
		for e := range v.byEpoch {
			if e+v.epochs <= epoch {
				delete(v.byEpoch, e)
			}
		}
	}
	bits := v.byEpoch[epoch]
	word, mask := validatorIndex/64, uint64(1)<<(validatorIndex%64)
	if word >= uint64(len(bits)) {
		bits = append(bits, make([]uint64, word+1-uint64(len(bits)))...)
		v.byEpoch[epoch] = bits
	}
	if bits[word]&mask != 0 {
		return false
	}
	bits[word] |= mask
	return true
}
